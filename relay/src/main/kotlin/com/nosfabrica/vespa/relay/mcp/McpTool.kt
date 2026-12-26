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
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import kotlinx.serialization.json.putJsonObject
import kotlin.time.Duration
import kotlin.time.TimeSource

/** What one call knows about who is calling: the URL's npub, the protocol version its client announced, and its address. */
internal class CallContext(
    val pathObserver: String? = null,
    val protocolVersion: String? = null,
    /** Who is calling, the key its own slots are counted by; null counts it with every unnamed one. */
    val client: McpClient? = null,
    /** When the call began, which an answer's `took_ms` counts from. */
    private val began: TimeSource.Monotonic.ValueTimeMark = TimeSource.Monotonic.markNow(),
    /** When the call must be answered by: every wait and read it makes comes out of the time to it. */
    val due: TimeSource.Monotonic.ValueTimeMark = TimeSource.Monotonic.markNow() + RelayMcp.CALL_DEADLINE,
) {
    /** What is left of the call's time, never negative. */
    fun left(): Duration = (-due.elapsedNow()).coerceAtLeast(Duration.ZERO)

    /** How long the call has run, its wait for a slot included. */
    fun took(): Duration = began.elapsedNow()

    /** Whether the client's version reads a tool's `outputSchema` and `structuredContent`. */
    val structured: Boolean get() = protocolVersion != null && protocolVersion >= RelayMcp.STRUCTURED_SINCE
}

/** A tool's answer to `tools/call`: content items, whether it is an error the agent should act on, and the answer as data. */
internal class ToolResult(
    val content: List<JsonObject>,
    val isError: Boolean = false,
    /** What the tool's `outputSchema` describes, sent as `structuredContent` to a client that reads it. */
    val structured: JsonObject? = null,
) {
    fun json(withStructured: Boolean): JsonObject =
        buildJsonObject {
            put("content", JsonArray(content))
            if (withStructured && structured != null) put("structuredContent", structured)
            if (isError) put("isError", true)
        }

    companion object {
        fun text(
            text: String,
            isError: Boolean = false,
        ) = ToolResult(listOf(textItem(text)), isError)

        /** [answer] as data, and serialized as the first text item for a client that reads only text; then [more]. */
        fun answer(
            answer: JsonObject,
            vararg more: JsonObject,
        ) = ToolResult(listOf(textItem(answer.toString())) + more, structured = answer)

        fun textItem(text: String): JsonObject =
            buildJsonObject {
                put("type", "text")
                put("text", text)
            }
    }
}

/** A tool: what `tools/list` shows of it, and what a call runs. */
internal class McpTool(
    val name: String,
    val title: String,
    val description: String,
    val input: ToolInput,
    /** The JSON Schema of every answer that is not an error, which a call returns as `structuredContent`; null for none. */
    val output: JsonObject? = null,
    val run: suspend (args: JsonObject, ctx: CallContext) -> ToolResult,
) {
    fun definition(withOutput: Boolean): JsonObject =
        buildJsonObject {
            put("name", name)
            put("title", title)
            put("description", description)
            put("inputSchema", input.json())
            if (withOutput) output?.let { put("outputSchema", it) }
            putJsonObject("annotations") {
                put("title", title)
                put("readOnlyHint", true)
                put("destructiveHint", false)
                put("idempotentHint", true)
                put("openWorldHint", true)
            }
        }
}
