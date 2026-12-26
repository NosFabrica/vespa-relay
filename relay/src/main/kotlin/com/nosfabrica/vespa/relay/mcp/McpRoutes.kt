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

import com.nosfabrica.vespa.relay.server.receiveBounded
import io.ktor.http.ContentType
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpStatusCode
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
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.withTimeout
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put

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
 * The Relay MCP on the relay's port: `POST /mcp`, `POST /mcp/{npub}` (ranked through that npub), `GET /mcp/search`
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
        val hex = Nip19.npubHex(call.parameters["npub"].orEmpty()) ?: return@post call.respondJson(HttpStatusCode.NotFound, notAnNpub())
        call.answerRpc(mcp, hex)
    }
    get("$MCP_PATH/search") { call.export(mcp) }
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
                ?: return respondJson(HttpStatusCode.PayloadTooLarge, McpProtocol.failure(JsonNull, McpProtocol.INVALID_REQUEST, "The request body is over $MAX_BODY_BYTES bytes."))
        } catch (_: TimeoutCancellationException) {
            response.header(HttpHeaders.Connection, "close")
            return respondJson(HttpStatusCode.RequestTimeout, McpProtocol.failure(JsonNull, McpProtocol.INVALID_REQUEST, "The request body did not arrive."))
        }
    val message =
        runCatching { Json.parseToJsonElement(body.decodeToString()) }.getOrNull()
            ?: return respondJson(HttpStatusCode.BadRequest, McpProtocol.failure(JsonNull, PARSE_ERROR, "The request body is not valid JSON."))
    val reply = mcp.protocol.handle(message, CallContext(pathObserver, headers.protocolVersion, McpClient(clientOf(mcp.config.trustedProxyHops), pathObserver)), headers)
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

private const val PARSE_ERROR = -32700
