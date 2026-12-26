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

import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.int
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlin.test.Test
import kotlin.test.assertEquals

/** What the envelope answers by itself, and what it hands the caller's tool. */
class McpProtocolTest {
    private val called = mutableListOf<String>()
    private val echo = McpTool("echo", "Echo", "Says it back.", ToolInput(emptyMap(), emptyList())) { _, _ -> error("run by the caller, not the envelope") }
    private val protocol =
        McpProtocol(listOf(echo), "instructions") { tool, args, _ ->
            called += "${tool.name} $args"
            ToolResult.text("answered")
        }

    private fun post(message: String): Reply = runBlocking { protocol.handle(Json.parseToJsonElement(message), CallContext()) }

    private fun Reply.error(): JsonObject = messages.single()["error"]!!.jsonObject

    @Test
    fun `a call reaches the named tool with its arguments as sent`() {
        val reply = post("""{"jsonrpc":"2.0","id":"a","method":"tools/call","params":{"name":"echo","arguments":{"x":1}}}""")
        assertEquals(listOf("""echo {"x":1}"""), called)
        assertEquals(JsonPrimitive("a"), reply.messages.single()["id"])
    }

    @Test
    fun `a message that names no tool or is no request runs nothing`() {
        assertEquals(Reply.OK, post("""{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"nope"}}""").status)
        assertEquals(Reply.ACCEPTED, post("""{"jsonrpc":"2.0","method":"notifications/initialized"}""").status)
        assertEquals(Reply.BAD_REQUEST, post("[]").status)
        val badId = post("""{"jsonrpc":"2.0","id":{"a":1},"method":"tools/call","params":{"name":"echo"}}""")
        assertEquals(McpProtocol.INVALID_REQUEST, badId.error()["code"]!!.jsonPrimitive.int)
        assertEquals(JsonNull, badId.messages.single()["id"])
        assertEquals(emptyList(), called)
    }
}
