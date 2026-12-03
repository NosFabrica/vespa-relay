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
import io.ktor.server.response.header
import io.ktor.server.response.respond
import io.ktor.server.response.respondText
import io.ktor.server.routing.Route
import io.ktor.server.routing.delete
import io.ktor.server.routing.get
import io.ktor.server.routing.post
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.async
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.withTimeout
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put

/** Where the Events MCP is mounted on the relay's port. */
internal const val MCP_PATH = "/mcp"

/** A JSON-RPC message is a few hundred bytes; one still arriving past this is not coming. */
private const val BODY_WAIT_MILLIS = 10_000L

/** Far past any tools/call an agent writes: the query itself is capped at [AgentQuery.MAX_QUERY_CHARS]. */
private const val MAX_BODY_BYTES = 64 * 1024L

private const val PROTOCOL_HEADER = "MCP-Protocol-Version"

/**
 * The Events MCP on the relay's port: `POST /mcp`, `POST /mcp/{npub}` (ranked through that npub) and `GET
 * /mcp/export`. Any other method on an MCP URL is a 405. Public: nothing signs in and nothing writes.
 */
internal fun Route.eventsMcp(mcp: EventsMcp) {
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

/** Stateless Streamable HTTP: no session to open a stream on or to delete. */
private suspend fun ApplicationCall.postOnly() {
    response.header(HttpHeaders.Allow, "POST")
    respondJson(HttpStatusCode.MethodNotAllowed, buildJsonObject { put("error", "This MCP server takes POST only: one JSON-RPC message per request, answered as JSON.") })
}

private fun notAnNpub() = buildJsonObject { put("error", "Not an MCP URL: /mcp/<npub> takes an npub, the person whose web of trust ranks the searches.") }

private suspend fun ApplicationCall.answerRpc(
    mcp: EventsMcp,
    pathObserver: String?,
) {
    val version = request.headers[PROTOCOL_HEADER]
    if (version != null && version !in EventsMcp.PROTOCOL_VERSIONS) {
        return respondJson(
            HttpStatusCode.BadRequest,
            EventsMcp.failure(JsonNull, INVALID_REQUEST, "This server speaks MCP ${EventsMcp.PROTOCOL_VERSIONS.joinToString()}, not ${version.take(32)}."),
        )
    }
    val body =
        try {
            withTimeout(BODY_WAIT_MILLIS) { receiveBounded(MAX_BODY_BYTES) }
                ?: return respondJson(HttpStatusCode.PayloadTooLarge, EventsMcp.failure(JsonNull, INVALID_REQUEST, "The request body is over $MAX_BODY_BYTES bytes."))
        } catch (_: TimeoutCancellationException) {
            response.header(HttpHeaders.Connection, "close")
            return respondJson(HttpStatusCode.RequestTimeout, EventsMcp.failure(JsonNull, INVALID_REQUEST, "The request body did not arrive."))
        }
    val message =
        runCatching { Json.parseToJsonElement(body.decodeToString()) }.getOrNull()
            ?: return respondJson(HttpStatusCode.BadRequest, EventsMcp.failure(JsonNull, PARSE_ERROR, "The request body is not valid JSON."))
    val answer = mcp.handle(message, CallContext(pathObserver, version))
    if (answer == null) return respond(HttpStatusCode.Accepted)
    respondJson(if (message is JsonArray) HttpStatusCode.BadRequest else HttpStatusCode.OK, answer)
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
private suspend fun ApplicationCall.export(mcp: EventsMcp) {
    val q =
        try {
            exportQuery(mcp, request.queryParameters)
        } catch (e: AgentQuery.Refused) {
            return respondPlain(HttpStatusCode.BadRequest, e.message!!)
        } catch (_: AgentQuery.Empty) {
            return respondEmptyExport()
        }
    val outcome =
        mcp.inSlot {
            mcp.inDeepSlot(q) {
                streamExport(mcp, q)
                EXPORTED
            } ?: mcp.deepBusy()
        } ?: "busy: this server is running its limit of ${mcp.config.concurrency} calls and exports; retry in ${EventsMcp.RETRY_SECONDS} s."
    if (outcome != EXPORTED) {
        response.header(HttpHeaders.RetryAfter, EventsMcp.RETRY_SECONDS.toString())
        respondPlain(HttpStatusCode.ServiceUnavailable, outcome)
    }
}

/** What [export]'s slots answer when the export ran; anything else is the refusal its 503 carries. */
private const val EXPORTED = ""

/** The query an export link carries, compiled as the call that made the link compiled it. */
private fun exportQuery(
    mcp: EventsMcp,
    p: Parameters,
): AgentQuery {
    val text = p["q"] ?: throw AgentQuery.Refused("q is required: the search, as events_search took it.")
    val observer =
        p["observer"]?.let { raw ->
            raw.lowercase().takeIf(Hex::isHexKey) ?: SearchBox.npubHex(raw) ?: throw AgentQuery.Refused("observer is a 64-character hex key or an npub.")
        }
    val kinds =
        p["kinds"]?.takeIf { it.isNotBlank() }?.split(',')?.map { k ->
            k.trim().toIntOrNull()?.takeIf { it >= 0 } ?: throw AgentQuery.Refused("kinds is a comma-separated list of kind numbers.")
        }
    val limit = p["limit"]?.let { l -> l.toIntOrNull()?.takeIf { it >= 1 } ?: throw AgentQuery.Refused("limit is a whole number, 1 or more.") }
    return AgentQuery.compile(text, kinds, limit, p["since"], p["until"], observer, mcp.config.defaultObserver, mcp.defaultLimit, mcp.maxLimit)
}

private suspend fun ApplicationCall.streamExport(
    mcp: EventsMcp,
    q: AgentQuery,
) = coroutineScope {
    // Rendezvous: the socket's pace reaches the read, whose own buffer is bounded by the answer's size.
    val lines = Channel<String>(Channel.RENDEZVOUS)
    val seen = HashSet<String>()
    val read =
        async {
            try {
                mcp.reads.req(q.filters, mcp.room(q), mcp.exportDeadline) { json ->
                    val id = ID.find(json)?.groupValues?.get(1)
                    if (id == null || seen.add(id)) lines.send(json)
                }
            } finally {
                lines.close()
            }
        }
    val first = lines.receiveCatching().getOrNull()
    if (first == null) {
        when (val end = read.await()) {
            ReadEnd.Answered -> respondEmptyExport()
            is ReadEnd.Closed -> respondPlain(statusOf(end.reason), "The relay refused this export: ${end.reason}")
            ReadEnd.Deadline -> respondPlain(HttpStatusCode.ServiceUnavailable, "No answer within ${mcp.exportDeadline.inWholeSeconds} s; narrow the query.")
            ReadEnd.Cut -> respondPlain(HttpStatusCode.ServiceUnavailable, "The export was cut short; try again with a smaller limit.")
        }
        return@coroutineScope
    }
    exportHeaders()
    streaming { sink ->
        try {
            var written = 0
            var next: String = first
            while (true) {
                sink.line(next)
                written++
                next = lines.tryReceive().getOrNull() ?: run {
                    sink.flush()
                    lines.receiveCatching().getOrNull()
                } ?: break
            }
            val end = read.await()
            if (end != ReadEnd.Answered) {
                mcp.log("mcp: an export ended early (${end::class.simpleName}) after $written event(s)")
                sink.line(truncation(end, written, mcp))
            }
            sink.finish()
        } finally {
            sink.release()
        }
    }
}

/** The last line of an export cut short: no `id`, so it cannot be read as an event, and what stopped it. */
internal fun truncation(
    end: ReadEnd,
    returned: Int,
    mcp: EventsMcp,
): String =
    buildJsonObject {
        put("truncated", true)
        put(
            "reason",
            when (end) {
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
