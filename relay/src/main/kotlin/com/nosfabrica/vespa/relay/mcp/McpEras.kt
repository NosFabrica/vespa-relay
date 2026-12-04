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

import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import kotlinx.serialization.json.putJsonArray
import java.util.Base64

/** The HTTP headers a POST mirrors its body into, as sent; null where absent. */
internal class McpHeaders(
    /** `MCP-Protocol-Version`. */
    val protocolVersion: String? = null,
    /** `Mcp-Method`. */
    val method: String? = null,
    /** `Mcp-Name`, possibly in its `=?base64?…?=` form. */
    val name: String? = null,
)

/** How one message is answered over HTTP: its JSON-RPC messages (none for a notification), the status, and whether they go as an SSE stream. */
internal class Reply(
    val messages: List<JsonObject>,
    val status: Int = OK,
    val stream: Boolean = false,
) {
    companion object {
        const val OK = 200
        const val ACCEPTED = 202
        const val BAD_REQUEST = 400
        const val NOT_FOUND = 404
    }
}

/**
 * Which protocol era serves a request: a modern version (2026-07-28 on) names itself, the client's capabilities and identity
 * in every request's `_meta`, a legacy one negotiated it at `initialize` and repeats it in the header alone, from 2025-06-18.
 */
internal sealed interface Era {
    /** Served as the 2025 versions are, at [version]; null for a client before `MCP-Protocol-Version`, read as 2025-03-26. */
    class Legacy(
        val version: String?,
    ) : Era

    class Modern(
        val version: String,
    ) : Era

    /** Refused before anything runs, as the 2026-07-28 transport says: a `400` and this JSON-RPC error. */
    class Rejected(
        val code: Int,
        val message: String,
        val data: JsonObject? = null,
    ) : Era

    companion object {
        /**
         * The era of a request for [method] with [params], its headers checked against its body. A header that disagrees
         * with the body is refused in either era; one that is absent is refused only where the modern era requires it.
         */
        fun of(
            method: String,
            params: JsonObject,
            headers: McpHeaders,
        ): Era {
            val header = headers.protocolVersion
            val meta = params["_meta"] as? JsonObject
            val named = meta?.get(PROTOCOL_VERSION_KEY).string()
            if (header != null && header !in EventsMcp.PROTOCOL_VERSIONS) return unsupported(header)
            if (named != null && named != header) {
                return mismatch(
                    if (header == null) "MCP-Protocol-Version header is missing; it must carry _meta's $PROTOCOL_VERSION_KEY, $named" else "MCP-Protocol-Version header '$header' does not match _meta's $PROTOCOL_VERSION_KEY '$named'",
                )
            }
            headers.method?.let { if (decoded(it) != method) return mismatch("Mcp-Method header '${it.take(64)}' does not match the body's method '${method.take(64)}'") }
            val name = if (method in NAMED_METHODS) params["name"].string() ?: params["uri"].string() else null
            if (name != null) headers.name?.let { if (decoded(it) != name) return mismatch("Mcp-Name header '${it.take(64)}' does not match the body's name '${name.take(64)}'") }
            if (header == null || header !in EventsMcp.MODERN_VERSIONS) return Legacy(header)
            if (named == null) return Rejected(INVALID_PARAMS, "A $header request carries its version in params._meta's $PROTOCOL_VERSION_KEY.")
            if (meta?.get(CLIENT_CAPABILITIES_KEY) !is JsonObject) return Rejected(INVALID_PARAMS, "A $header request carries its client's capabilities in params._meta's $CLIENT_CAPABILITIES_KEY, {} for none.")
            if (headers.method == null) return mismatch("Mcp-Method header is missing; it must carry the body's method, $method")
            if (method in NAMED_METHODS && headers.name == null) return mismatch("Mcp-Name header is missing; it must carry the body's name")
            return Modern(header)
        }

        /** What a request at a version this server does not speak is refused with: every version it does, and the one asked. */
        fun unsupported(requested: String): Rejected =
            Rejected(
                UNSUPPORTED_PROTOCOL_VERSION,
                "Unsupported protocol version: this server speaks MCP ${ToolInput.list(EventsMcp.PROTOCOL_VERSIONS)}, not ${requested.take(32)}.",
                buildJsonObject {
                    putJsonArray("supported") { EventsMcp.PROTOCOL_VERSIONS.forEach { add(JsonPrimitive(it)) } }
                    put("requested", requested.take(32))
                },
            )

        private fun mismatch(message: String) = Rejected(HEADER_MISMATCH, "Header mismatch: $message.")

        /** A header's value as its body field reads: decoded from the `=?base64?…?=` form, or null when it holds what no header may. */
        private fun decoded(raw: String): String? =
            if (raw.startsWith(BASE64_OPEN) && raw.endsWith(BASE64_CLOSE) && raw.length >= BASE64_OPEN.length + BASE64_CLOSE.length) {
                runCatching { Base64.getDecoder().decode(raw.substring(BASE64_OPEN.length, raw.length - BASE64_CLOSE.length)).decodeToString(throwOnInvalidSequence = true) }.getOrNull()
            } else {
                raw.takeIf { s -> s.all { it == '\t' || it in ' '..'~' } }
            }

        private fun JsonElement?.string(): String? = (this as? JsonPrimitive)?.takeIf { it.isString }?.content

        const val PROTOCOL_VERSION_KEY = "io.modelcontextprotocol/protocolVersion"
        const val CLIENT_CAPABILITIES_KEY = "io.modelcontextprotocol/clientCapabilities"
        const val SERVER_INFO_KEY = "io.modelcontextprotocol/serverInfo"
        const val SUBSCRIPTION_ID_KEY = "io.modelcontextprotocol/subscriptionId"

        /** The methods whose `Mcp-Name` header carries `params.name` (or `params.uri`). */
        private val NAMED_METHODS = setOf("tools/call", "resources/read", "prompts/get")
        private const val BASE64_OPEN = "=?base64?"
        private const val BASE64_CLOSE = "?="
        const val INVALID_PARAMS = -32602
        const val HEADER_MISMATCH = -32020
        const val UNSUPPORTED_PROTOCOL_VERSION = -32022
    }
}
