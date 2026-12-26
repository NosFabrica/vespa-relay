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

import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonObjectBuilder
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import kotlinx.serialization.json.putJsonObject
import kotlin.time.Duration
import kotlin.time.Duration.Companion.hours

/**
 * The JSON-RPC envelope of `POST /mcp`: which era a message is served as, what each method answers, and the errors that
 * are the protocol's rather than a tool's. [call] runs a tool; everything here answers from memory.
 */
internal class McpProtocol(
    private val tools: List<McpTool>,
    private val instructions: String,
    private val call: suspend (McpTool, args: JsonElement?, CallContext) -> ToolResult,
) {
    /**
     * One JSON-RPC message and the [headers] it came with. A request naming a modern version is served statelessly as that
     * version; any other as the 2025 versions are, after its client's `initialize`.
     */
    suspend fun handle(
        message: JsonElement,
        ctx: CallContext,
        headers: McpHeaders = McpHeaders(ctx.protocolVersion),
    ): Reply {
        if (message is JsonArray) return Reply(listOf(failure(JsonNull, INVALID_REQUEST, "Send one JSON-RPC message per request; batches are not supported.")), Reply.BAD_REQUEST)
        val m = message as? JsonObject
        val method = (m?.get("method") as? JsonPrimitive)?.takeIf { it.isString }?.content
        if (m == null || (m["jsonrpc"] as? JsonPrimitive)?.content != "2.0" || method == null) {
            return Reply(listOf(failure(m?.get("id")?.takeIf(::isId) ?: JsonNull, INVALID_REQUEST, "Not a JSON-RPC 2.0 request.")))
        }
        val params = m["params"] as? JsonObject ?: JsonObject(emptyMap())
        val id = m["id"] ?: return headers.protocolVersion?.takeIf { it !in RelayMcp.PROTOCOL_VERSIONS }?.let { rejected(JsonNull, Era.unsupported(it)) } ?: Reply(emptyList(), Reply.ACCEPTED)
        // Every reply repeats the id, so only what a client may match on comes back.
        if (!isId(id)) return Reply(listOf(failure(JsonNull, INVALID_REQUEST, "A request's id is a string or a number.")))
        return when (val era = Era.of(method, params, headers)) {
            is Era.Rejected -> rejected(id, era)
            is Era.Legacy -> Reply(listOf(legacy(id, method, params, ctx)))
            is Era.Modern -> modern(id, method, params, ctx)
        }
    }

    private fun rejected(
        id: JsonElement,
        era: Era.Rejected,
    ) = Reply(listOf(failure(id, era.code, era.message, era.data)), Reply.BAD_REQUEST)

    /** A request as the 2025 versions serve it, answered `200` whatever it says. */
    private suspend fun legacy(
        id: JsonElement,
        method: String,
        params: JsonObject,
        ctx: CallContext,
    ): JsonObject =
        when (method) {
            "initialize" -> result(id, initialize(params))
            "ping" -> result(id, JsonObject(emptyMap()))
            "tools/list" -> result(id, toolList(ctx.structured))
            "tools/call" -> answer(params, ctx)?.let { result(id, it.json(ctx.structured)) } ?: noTool(id, params)
            else -> failure(id, METHOD_NOT_FOUND, "This server has no method $method; it serves initialize, ping, tools/list and tools/call.")
        }

    /** A request at a modern version: no session, no `ping`; every result says it is complete and who answered it. */
    private suspend fun modern(
        id: JsonElement,
        method: String,
        params: JsonObject,
        ctx: CallContext,
    ): Reply =
        when (method) {
            "server/discover" -> Reply(listOf(result(id, complete(discover()))))
            "tools/list" -> Reply(listOf(result(id, complete(toolList(withOutput = true), cacheable = true))))
            "tools/call" -> Reply(listOf(answer(params, ctx)?.let { result(id, complete(it.json(withStructured = true))) } ?: noTool(id, params)))
            "subscriptions/listen" -> Reply(listen(id), stream = true)
            else -> Reply(listOf(failure(id, METHOD_NOT_FOUND, "This server has no method $method at ${ctx.protocolVersion}; it serves $MODERN_METHODS.")), Reply.NOT_FOUND)
        }

    /** The 2025 handshake, which names a 2025 version whatever was asked: a modern client never sends it. */
    private fun initialize(params: JsonObject): JsonObject {
        val asked = (params["protocolVersion"] as? JsonPrimitive)?.content
        val negotiated = asked?.takeIf { it in RelayMcp.LEGACY_VERSIONS } ?: RelayMcp.LEGACY_VERSIONS.first()
        return buildJsonObject {
            put("protocolVersion", negotiated)
            putJsonObject("capabilities") { putJsonObject("tools") { put("listChanged", false) } }
            put("serverInfo", McpMetadata.serverInfo(negotiated))
            put("instructions", instructions)
        }
    }

    /** `server/discover`, which carries the [instructions] to a modern client as `initialize` does to a 2025 one. */
    private fun discover(): JsonObject =
        buildJsonObject {
            put("supportedVersions", JsonArray(RelayMcp.PROTOCOL_VERSIONS.map { JsonPrimitive(it) }))
            putJsonObject("capabilities") { putJsonObject("tools") { put("listChanged", false) } }
            put("instructions", instructions)
            putCacheHints()
        }

    private fun toolList(withOutput: Boolean): JsonObject = buildJsonObject { put("tools", JsonArray(tools.map { it.definition(withOutput) })) }

    /**
     * A `subscriptions/listen` stream: nothing here changes while it runs, so it acknowledges an empty set and ends at
     * once, gracefully, rather than hold a connection open for notifications that never come.
     */
    private fun listen(id: JsonElement): List<JsonObject> {
        val subscription = buildJsonObject { put(Era.SUBSCRIPTION_ID_KEY, id) }
        return listOf(
            buildJsonObject {
                put("jsonrpc", "2.0")
                put("method", "notifications/subscriptions/acknowledged")
                putJsonObject("params") {
                    put("_meta", subscription)
                    putJsonObject("notifications") {}
                }
            },
            result(id, complete(buildJsonObject { put("_meta", subscription) })),
        )
    }

    /** [result] as a modern result: `resultType`, this server's identity in its `_meta`, and on a list the cache hints. */
    private fun complete(
        result: JsonObject,
        cacheable: Boolean = false,
    ): JsonObject =
        buildJsonObject {
            put("resultType", "complete")
            result.forEach { (k, v) -> if (k != "_meta") put(k, v) }
            if (cacheable) putCacheHints()
            put("_meta", JsonObject(((result["_meta"] as? JsonObject).orEmpty()) + (Era.SERVER_INFO_KEY to modernServerInfo)))
        }

    /** The tools and the instructions change only with a deploy, and say the same to every caller. */
    private fun JsonObjectBuilder.putCacheHints() {
        put("ttlMs", CACHE_TTL.inWholeMilliseconds)
        put("cacheScope", "public")
    }

    /** Every modern version's `Implementation` has the description, website and icons. */
    private val modernServerInfo = McpMetadata.serverInfo(RelayMcp.MODERN_VERSIONS.first())

    /** The JSON-RPC error of a call naming no tool of this server; a tool's own refusals are results, which an agent reads and acts on. */
    private fun noTool(
        id: JsonElement,
        params: JsonObject,
    ): JsonObject = failure(id, Era.INVALID_PARAMS, "This server has no tool '${toolName(params).take(64)}'; it has ${ToolInput.list(tools.map { it.name })}.")

    /** The answer of the tool [params] name, or null when there is no such tool. */
    private suspend fun answer(
        params: JsonObject,
        ctx: CallContext,
    ): ToolResult? {
        val name = toolName(params)
        return tools.firstOrNull { it.name == name }?.let { call(it, params["arguments"], ctx) }
    }

    companion object {
        /** What a modern request may ask. */
        private const val MODERN_METHODS = "server/discover, tools/list, tools/call and subscriptions/listen"

        /** How long a client may hold `server/discover` and `tools/list`: they change only with a deploy. */
        val CACHE_TTL: Duration = 1.hours

        const val INVALID_REQUEST = -32600
        private const val METHOD_NOT_FOUND = -32601

        private val JSON_NUMBER = Regex("-?\\d+(\\.\\d+)?([eE][+-]?\\d+)?")

        /** What JSON-RPC lets a request's id be: a string or a number, and MCP no null. */
        private fun isId(id: JsonElement): Boolean = id is JsonPrimitive && (id.isString || JSON_NUMBER.matches(id.content))

        private fun toolName(params: JsonObject): String = (params["name"] as? JsonPrimitive)?.content.orEmpty()

        fun result(
            id: JsonElement,
            value: JsonObject,
        ): JsonObject =
            buildJsonObject {
                put("jsonrpc", "2.0")
                put("id", id)
                put("result", value)
            }

        fun failure(
            id: JsonElement,
            code: Int,
            message: String,
            data: JsonObject? = null,
        ): JsonObject =
            buildJsonObject {
                put("jsonrpc", "2.0")
                put("id", id)
                putJsonObject("error") {
                    put("code", code)
                    put("message", message)
                    data?.let { put("data", it) }
                }
            }
    }
}
