/*
 * Copyright (c) 2026 NosFabrica
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy of
 * this software and associated documentation files (the "Software"), to deal in
 * the Software without restriction, including without limitation the rights to use,
 * copy, modify, merge, publish, distribute, sublicense, and/or sell copies of the
 * Software, and to permit persons to whom the Software is furnished to do so,
 * subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in all
 * copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, FITNESS
 * FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR
 * COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER IN
 * AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN CONNECTION
 * WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.
 */
package com.nosfabrica.vespa.relay.mcp

import com.nosfabrica.vespa.relay.server.NDJSON
import com.nosfabrica.vespa.relay.server.receiveBounded
import com.nosfabrica.vespa.relay.server.streaming
import com.vitorpamplona.quartz.utils.Hex
import io.ktor.http.ContentType
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpStatusCode
import io.ktor.http.Parameters
import io.ktor.server.application.ApplicationCall
import io.ktor.server.plugins.origin
import io.ktor.server.response.header
import io.ktor.server.response.respond
import io.ktor.server.response.respondBytes
import io.ktor.server.response.respondText
import io.ktor.server.routing.Route
import io.ktor.server.routing.delete
import io.ktor.server.routing.get
import io.ktor.server.routing.options
import io.ktor.server.routing.post
import io.ktor.server.routing.route
import kotlinx.coroutines.Deferred
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.async
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.withTimeout
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import kotlin.time.TimeSource

/** Where the Relay MCP is mounted on the relay's port. */
internal const val MCP_PATH = "/mcp"

/** A JSON-RPC message is a few hundred bytes; one still arriving past this is not coming. */
private const val BODY_WAIT_MILLIS = 10_000L

/** Far past any tools/call an agent writes: the query itself is capped at [AgentQuery.MAX_QUERY_CHARS]. */
private const val MAX_BODY_BYTES = 64 * 1024L

/** The server card (SEP-2127), at the place the extension reserves beside the endpoint. */
internal const val CARD_PATH = "$MCP_PATH/server-card"

private val CARD_TYPE = ContentType.parse(McpMetadata.CARD_MEDIA_TYPE)
private const val CARD_CACHE = "public, max-age=3600"
private const val CARD_METHODS = "GET, OPTIONS"

private const val PROTOCOL_HEADER = "MCP-Protocol-Version"
private const val METHOD_HEADER = "Mcp-Method"
private const val NAME_HEADER = "Mcp-Name"

/**
 * The Relay MCP on the relay's port: `POST /mcp`, `POST /mcp/{npub}` (ranked through that npub), `GET /mcp/export`
 * and `GET /mcp/server-card`. Any other method on an MCP URL is a 405. Public: nothing signs in and nothing writes.
 */
internal fun Route.relayMcp(mcp: RelayMcp) {
    // A constant segment outranks {npub}, and no npub holds a '-'.
    route(CARD_PATH) {
        get { call.serverCard(mcp.card) }
        options { call.cardOptions() }
        handle { call.cardMethodNotAllowed() }
    }
    post(MCP_PATH) { call.answerRpc(mcp, pathObserver = null) }
    post("$MCP_PATH/{npub}") {
        val hex = SearchBox.npubHex(call.parameters["npub"].orEmpty()) ?: return@post call.respondJson(HttpStatusCode.NotFound, notAnNpub())
        call.answerRpc(mcp, hex)
    }
    get("$MCP_PATH/export") { call.export(mcp) }
    for (path in listOf(MCP_PATH, "$MCP_PATH/{npub}")) {
        get(path) { call.postOnly() }
        delete(path) { call.postOnly() }
    }
}

/**
 * The server card, unauthenticated and slot-free: a static document built once, answered from memory like the stats
 * pages. A cross-origin request's `Access-Control-Allow-Origin` and exposed headers come from the site's CORS, once.
 */
private suspend fun ApplicationCall.serverCard(card: StaticDocument) {
    cardCors()
    response.header(HttpHeaders.CacheControl, CARD_CACHE)
    response.header(HttpHeaders.ETag, card.etag)
    if (card.matches(request.headers[HttpHeaders.IfNoneMatch])) return respond(HttpStatusCode.NotModified)
    respondBytes(card.bytes, CARD_TYPE)
}

/** A plain OPTIONS; a browser's preflight is answered by the site's CORS before it gets here. */
private suspend fun ApplicationCall.cardOptions() {
    cardCors()
    response.header(HttpHeaders.Allow, CARD_METHODS)
    respond(HttpStatusCode.NoContent)
}

private suspend fun ApplicationCall.cardMethodNotAllowed() {
    response.header(HttpHeaders.Allow, CARD_METHODS)
    respondJson(HttpStatusCode.MethodNotAllowed, buildJsonObject { put("error", "The server card takes GET only.") })
}

/** The extension's CORS headers; the site's CORS sets the origin and exposed headers itself when the request names an origin. */
private fun ApplicationCall.cardCors() {
    if (request.headers[HttpHeaders.Origin] == null) {
        response.header(HttpHeaders.AccessControlAllowOrigin, "*")
        response.header(HttpHeaders.AccessControlExposeHeaders, HttpHeaders.ETag)
    }
    response.header(HttpHeaders.AccessControlAllowMethods, "GET")
    response.header(HttpHeaders.AccessControlAllowHeaders, "${HttpHeaders.ContentType}, ${HttpHeaders.IfNoneMatch}")
}

/** Stateless Streamable HTTP: no session to open a stream on or to delete. */
private suspend fun ApplicationCall.postOnly() {
    response.header(HttpHeaders.Allow, "POST")
    respondJson(HttpStatusCode.MethodNotAllowed, buildJsonObject { put("error", "This MCP server takes POST only: one JSON-RPC message per request, answered as JSON.") })
}

private fun notAnNpub() = buildJsonObject { put("error", "Not an MCP URL: /mcp/<npub> takes an npub, the person whose web of trust ranks the searches.") }

private suspend fun ApplicationCall.answerRpc(
    mcp: RelayMcp,
    pathObserver: String?,
) {
    val headers = McpHeaders(request.headers[PROTOCOL_HEADER], request.headers[METHOD_HEADER], request.headers[NAME_HEADER])
    val body =
        try {
            withTimeout(BODY_WAIT_MILLIS) { receiveBounded(MAX_BODY_BYTES) }
                ?: return respondJson(HttpStatusCode.PayloadTooLarge, RelayMcp.failure(JsonNull, INVALID_REQUEST, "The request body is over $MAX_BODY_BYTES bytes."))
        } catch (_: TimeoutCancellationException) {
            response.header(HttpHeaders.Connection, "close")
            return respondJson(HttpStatusCode.RequestTimeout, RelayMcp.failure(JsonNull, INVALID_REQUEST, "The request body did not arrive."))
        }
    val message =
        runCatching { Json.parseToJsonElement(body.decodeToString()) }.getOrNull()
            ?: return respondJson(HttpStatusCode.BadRequest, RelayMcp.failure(JsonNull, PARSE_ERROR, "The request body is not valid JSON."))
    val reply = mcp.handle(message, CallContext(pathObserver, headers.protocolVersion, McpClient(clientOf(mcp.config.trustedProxyHops), pathObserver)), headers)
    val status = HttpStatusCode.fromValue(reply.status)
    when {
        reply.messages.isEmpty() -> respond(status)
        reply.stream -> respondEvents(status, reply.messages)
        else -> respondJson(status, reply.messages.single())
    }
}

/** [messages] as one SSE stream, each its own `message` event, which ends with the last. */
private suspend fun ApplicationCall.respondEvents(
    status: HttpStatusCode,
    messages: List<JsonObject>,
) {
    response.header(HttpHeaders.CacheControl, "no-store")
    response.header("X-Accel-Buffering", "no")
    respondText(messages.joinToString("") { "event: message\ndata: $it\n\n" }, ContentType.Text.EventStream, status)
}

private suspend fun ApplicationCall.respondJson(
    status: HttpStatusCode,
    body: JsonObject,
) {
    response.header(HttpHeaders.CacheControl, "no-store")
    respondText(body.toString(), ContentType.Application.Json, status)
}

/**
 * `GET /mcp/export`: a search's every event as NDJSON, one signed event per line, streamed with gzip when
 * accepted. Stateless, so it runs the search again under a call's own limits; an answer cut short after
 * its first line ends with a [truncation] line, which a whole one never carries.
 */
private suspend fun ApplicationCall.export(mcp: RelayMcp) {
    val q =
        try {
            exportQuery(mcp, request.queryParameters)
        } catch (e: AgentQuery.Refused) {
            return respondPlain(HttpStatusCode.BadRequest, e.message!!)
        } catch (_: AgentQuery.Empty) {
            return respondEmptyExport()
        }
    // The link of a call made on an npub URL carries that npub as its observer, so the export counts against the same allowance.
    val npub = request.queryParameters["observer"]?.let { observerHex(it) }
    val ran =
        mcp.inSlot(McpClient(clientOf(mcp.config.trustedProxyHops), npub), export = true) {
            mcp.inDeepSlot(q) { streamExport(mcp, q) }
        }
    val busy = (ran as? Slotted.Busy) ?: ((ran as? Slotted.Ran)?.value as? Slotted.Busy) ?: return
    response.header(HttpHeaders.RetryAfter, RelayMcp.RETRY_SECONDS.toString())
    respondPlain(HttpStatusCode.ServiceUnavailable, busy.reason)
}

/**
 * The client's address as this server can trust it, the key of its own slots: the socket's peer, or with [hops] trusted
 * proxies in front, the address the outermost of them saw, `X-Forwarded-For`'s entry [hops] from the right. Entries left
 * of it are the client's own word, so never read.
 */
internal fun ApplicationCall.clientOf(hops: Int): String {
    val peer = request.origin.remoteAddress
    if (hops <= 0) return peer
    val chain =
        request.headers
            .getAll(HttpHeaders.XForwardedFor)
            .orEmpty()
            .flatMap { it.split(',') }
            .map { it.trim() }
            .filter { it.isNotEmpty() }
    return chain.getOrNull(chain.size - hops) ?: peer
}

/** An export link's observer, hex or npub, as hex; null when it is neither. */
private fun observerHex(raw: String): String? = raw.lowercase().takeIf(Hex::isHexKey) ?: SearchBox.npubHex(raw)

/** The query an export link carries, compiled as the call that made the link compiled it. */
private fun exportQuery(
    mcp: RelayMcp,
    p: Parameters,
): AgentQuery {
    val text = p["q"] ?: throw AgentQuery.Refused("q is required: the search, as events_search took it.")
    val observer = p["observer"]?.let { raw -> observerHex(raw) ?: throw AgentQuery.Refused("observer is a 64-character hex key or an npub.") }
    val kinds =
        p["kinds"]?.takeIf { it.isNotBlank() }?.split(',')?.map { k ->
            k.trim().toIntOrNull()?.takeIf { it >= 0 } ?: throw AgentQuery.Refused("kinds is a comma-separated list of kind numbers.")
        }
    val limit = p["limit"]?.let { l -> l.toIntOrNull()?.takeIf { it >= 1 } ?: throw AgentQuery.Refused("limit is a whole number, 1 or more.") }
    return AgentQuery.compile(text, kinds, limit, p["since"], p["until"], pathObserver = observer, noLens = mcp.noLens, defaultLimit = mcp.defaultLimit, maxLimit = mcp.maxLimit)
}

/**
 * The export's lines: a newest-first search page by page ([ExportPages]), so a slow reader holds one page; any other
 * in one read (no cursor resumes a relevance order, and words expand on every page), held to [EXPORT_RANKED_BYTES].
 */
private suspend fun ApplicationCall.streamExport(
    mcp: RelayMcp,
    q: AgentQuery,
) = coroutineScope {
    val due = TimeSource.Monotonic.markNow() + mcp.exportDeadline
    val lines = Channel<String>(Channel.RENDEZVOUS)
    val read: Deferred<ReadEnd> =
        if (!q.pageable) {
            val seen = HashSet<String>()
            async {
                try {
                    // The engine's frames wait in the read's own buffer, up to the byte budget; these wait for the socket.
                    mcp.reads.req(q.filters, mcp.room(q), mcp.exportDeadline, EXPORT_RANKED_BYTES) { json ->
                        val id = ID.find(json)?.groupValues?.get(1)
                        if (id == null || seen.add(id)) lines.send(json)
                    }
                } finally {
                    lines.close()
                }
            }
        } else {
            async {
                try {
                    val pages = ExportPages(mcp.reads, q.filters, mcp.maxLimit, due)
                    while (true) lines.send(pages.next() ?: break)
                    pages.end ?: ReadEnd.Answered
                } finally {
                    lines.close()
                }
            }
        }
    val first = lines.receiveCatching().getOrNull()
    if (first == null) {
        when (val end = read.await()) {
            ReadEnd.Answered -> respondEmptyExport()
            is ReadEnd.Closed -> respondPlain(statusOf(end.reason), "The relay refused this export: ${end.reason}")
            ReadEnd.Deadline -> respondPlain(HttpStatusCode.ServiceUnavailable, "No answer within ${mcp.exportDeadline.inWholeSeconds} s; narrow the query.")
            ReadEnd.Cut -> respondPlain(HttpStatusCode.ServiceUnavailable, "The export was cut short; try again with a smaller limit.")
            ReadEnd.TooLarge -> respondPlain(HttpStatusCode.ServiceUnavailable, "The export's first events passed its size budget; narrow the query or lower limit.")
        }
        return@coroutineScope
    }
    exportHeaders()
    streaming { sink ->
        try {
            val pace = ReaderPace()
            var written = 0
            var next: String = first
            var slow = false
            while (true) {
                pace.timed(next.length) { sink.line(next) }
                written++
                if (pace.tooSlow()) {
                    slow = true
                    read.cancel()
                    break
                }
                next = lines.tryReceive().getOrNull() ?: run {
                    pace.timed(0) { sink.flush() }
                    lines.receiveCatching().getOrNull()
                } ?: break
            }
            val end = if (slow) null else read.await()
            if (slow || end != ReadEnd.Answered) {
                mcp.log("mcp: an export ended early (${if (slow) "SlowReader" else end!!::class.simpleName}) after $written event(s)")
                sink.line(truncation(end, written, mcp))
            }
            sink.finish()
        } finally {
            sink.release()
        }
    }
}

/**
 * How fast the reader takes an export: the time spent waiting on its socket and what was written meanwhile. A reader
 * that took less than [MIN_BYTES] over [WINDOW] of such waiting holds a slot for nothing.
 */
private class ReaderPace {
    private var nanos = 0L
    private var bytes = 0L
    private var slow = false

    suspend fun timed(
        size: Int,
        write: suspend () -> Unit,
    ) {
        val t0 = System.nanoTime()
        write()
        nanos += System.nanoTime() - t0
        bytes += size
        if (nanos >= WINDOW_NANOS) {
            slow = bytes < MIN_BYTES
            nanos = 0
            bytes = 0
        }
    }

    fun tooSlow() = slow

    companion object {
        private const val WINDOW_NANOS = 30_000_000_000L
        const val MIN_BYTES = 256L * 1024
    }
}

/** The most event JSON a ranked export holds: its page arrives whole, so this is what it can cost the heap. */
internal const val EXPORT_RANKED_BYTES = 64L * 1024 * 1024

/** The last line of an export cut short: no `id`, so it cannot be read as an event, and what stopped it. */
internal fun truncation(
    end: ReadEnd?,
    returned: Int,
    mcp: RelayMcp,
): String =
    buildJsonObject {
        put("truncated", true)
        put(
            "reason",
            when (end) {
                null -> "slow: the reader took less than ${ReaderPace.MIN_BYTES / 1024} KB in 30 s of waiting on it"
                ReadEnd.TooLarge -> "size: the export passed its budget of ${EXPORT_RANKED_BYTES / (1024 * 1024)} MB; narrow the query or lower limit"
                is ReadEnd.Closed -> end.reason
                ReadEnd.Deadline -> "deadline: the export did not finish within ${mcp.exportDeadline.inWholeSeconds} s; narrow the query or lower limit"
                ReadEnd.Cut -> "cut: the relay sent faster than the export could buffer; lower limit"
                ReadEnd.Answered -> "answered"
            },
        )
        put("returned", returned)
    }.toString()

private suspend fun ApplicationCall.respondEmptyExport() {
    exportHeaders()
    respondText("", NDJSON)
}

private fun ApplicationCall.exportHeaders() {
    response.header(HttpHeaders.ContentDisposition, "attachment; filename=\"events.ndjson\"")
}

private suspend fun ApplicationCall.respondPlain(
    status: HttpStatusCode,
    text: String,
) {
    response.header(HttpHeaders.CacheControl, "no-store")
    respondText(text + "\n", ContentType.Text.Plain, status)
}

/** A refusal's NIP-01 prefix as an HTTP status, as NIP-FE maps it. */
private fun statusOf(reason: String): HttpStatusCode =
    when (reason.substringBefore(':')) {
        "rate-limited" -> HttpStatusCode.TooManyRequests
        "invalid" -> HttpStatusCode.BadRequest
        "auth-required", "restricted", "blocked" -> HttpStatusCode.Forbidden
        else -> HttpStatusCode.ServiceUnavailable
    }

/** An event's id, read without parsing it: an event's JSON has no other key, and no nested object, named `id`. */
private val ID = Regex(""""id"\s*:\s*"([0-9a-f]{64})"""")

private const val INVALID_REQUEST = -32600
private const val PARSE_ERROR = -32700
