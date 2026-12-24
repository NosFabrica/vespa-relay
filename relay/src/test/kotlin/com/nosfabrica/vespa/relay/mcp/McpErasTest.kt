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

import com.nosfabrica.vespa.eventstore.NostrSemanticsStore
import com.nosfabrica.vespa.eventstore.engine.memory.InMemoryEventIndex
import com.nosfabrica.vespa.relay.server.NostrRelayServer
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerSync
import io.ktor.client.HttpClient
import io.ktor.client.request.header
import io.ktor.client.request.post
import io.ktor.client.request.setBody
import io.ktor.client.statement.HttpResponse
import io.ktor.client.statement.bodyAsText
import io.ktor.http.ContentType
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpStatusCode
import io.ktor.http.contentType
import io.ktor.server.routing.routing
import io.ktor.server.testing.ApplicationTestBuilder
import io.ktor.server.testing.testApplication
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.int
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.long
import java.util.Base64
import java.util.Collections
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlin.test.fail

/**
 * The two eras one MCP URL serves: a 2026-07-28 client, which names its version, capabilities and identity on every
 * request and never sends `initialize`, and a 2025 client, which negotiated its version once and is served as before.
 */
class McpErasTest {
    private val relayUrl = RelayUrlNormalizer.normalize("ws://localhost:7777")
    private val relay = NostrRelayServer(NostrSemanticsStore(InMemoryEventIndex(), relay = relayUrl), relayUrl)
    private val alice = NostrSignerSync()

    @AfterTest
    fun tearDown() {
        relay.close()
    }

    private fun ApplicationTestBuilder.serving() {
        val mcp =
            RelayMcp(
                config = McpConfig(publicUrl = "https://search.example/mcp", brainstormUrl = "https://mcp.example"),
                relay = relay,
                defaultLimit = 50,
                maxLimit = 5_000,
                groupings = null,
                expansionPerRead = 1_000,
                log = {},
            )
        application { routing { relayMcp(mcp) } }
    }

    private fun publish(vararg events: Event) {
        val out = Collections.synchronizedList(mutableListOf<String>())
        val session = relay.connect { out.add(it) }
        try {
            runBlocking { events.forEach { session.receive("""["EVENT",${it.toJson()}]""") } }
            val deadline = System.currentTimeMillis() + 10_000
            while (synchronized(out) { out.count { it.startsWith("""["OK"""") } } < events.size) {
                if (System.currentTimeMillis() > deadline) fail("the events were never stored: $out")
                Thread.sleep(20)
            }
        } finally {
            session.close()
        }
    }

    /** A request as a 2026-07-28 client sends it: its `_meta` in the body, mirrored into the headers unless [headers] says otherwise. */
    private suspend fun HttpClient.modern(
        method: String,
        params: String = "{}",
        version: String = MODERN,
        meta: String = """{"$VERSION_KEY":"$version","$CAPABILITIES_KEY":{},"io.modelcontextprotocol/clientInfo":{"name":"test","version":"1"}}""",
        headers: Map<String, String?> = emptyMap(),
    ): HttpResponse {
        val p = Json.parseToJsonElement(params).jsonObject
        val body = JsonObject(p + ("_meta" to Json.parseToJsonElement(meta)))
        val sent =
            mapOf(
                "MCP-Protocol-Version" to version,
                "Mcp-Method" to method,
                "Mcp-Name" to p["name"]?.jsonPrimitive?.content,
            ) + headers
        return post("/mcp") {
            header(HttpHeaders.ContentType, "application/json")
            header(HttpHeaders.Accept, "application/json, text/event-stream")
            sent.forEach { (k, v) -> v?.let { header(k, it) } }
            setBody("""{"jsonrpc":"2.0","id":7,"method":"$method","params":$body}""")
        }
    }

    private suspend fun HttpClient.legacy(
        method: String,
        params: String = "{}",
        version: String? = null,
    ): JsonObject =
        post("/mcp") {
            header(HttpHeaders.ContentType, "application/json")
            version?.let { header("MCP-Protocol-Version", it) }
            setBody("""{"jsonrpc":"2.0","id":7,"method":"$method","params":$params}""")
        }.json()

    private suspend fun HttpResponse.json(): JsonObject = Json.parseToJsonElement(bodyAsText()).jsonObject

    private suspend fun HttpResponse.error(): Pair<Int, JsonObject> {
        val e = json()["error"]!!.jsonObject
        return e["code"]!!.jsonPrimitive.int to e
    }

    private fun JsonObject.result() = this["result"]!!.jsonObject

    private fun JsonObject.serverName() =
        this["_meta"]!!
            .jsonObject[SERVER_INFO_KEY]!!
            .jsonObject["name"]!!
            .jsonPrimitive.content

    @Test
    fun `a 2026-07-28 client is served with no initialize and every result says it is complete and who answered`(): Unit =
        testApplication {
            publish(alice.sign(1_764_000_000L, 1, emptyArray(), "permaculture"))
            serving()
            val tools =
                client
                    .modern("tools/list")
                    .also { assertEquals(HttpStatusCode.OK, it.status) }
                    .json()
                    .result()
            assertEquals("complete", tools["resultType"]!!.jsonPrimitive.content)
            assertEquals("brainstorm-relay", tools.serverName())
            assertEquals(listOf("events_search", "events_count", "events_get"), tools["tools"]!!.jsonArray.map { it.jsonObject["name"]!!.jsonPrimitive.content })
            assertTrue(tools["ttlMs"]!!.jsonPrimitive.long > 0, "$tools")
            assertEquals("public", tools["cacheScope"]!!.jsonPrimitive.content)
            assertEquals(tools["tools"], client.modern("tools/list").json().result()["tools"], "the list is the same on every request")
            val call = client.modern("tools/call", """{"name":"events_search","arguments":{"query":"include:spam"}}""").json().result()
            assertEquals("complete", call["resultType"]!!.jsonPrimitive.content)
            assertEquals("brainstorm-relay", call.serverName())
            assertEquals(1, call["structuredContent"]!!.jsonObject["returned"]!!.jsonPrimitive.int)
        }

    @Test
    fun `server discover names every version spoken and carries the instructions to a client that sends no initialize`(): Unit =
        testApplication {
            serving()
            val discover =
                client
                    .modern("server/discover")
                    .also { assertEquals(HttpStatusCode.OK, it.status) }
                    .json()
                    .result()
            assertEquals(RelayMcp.PROTOCOL_VERSIONS, discover["supportedVersions"]!!.jsonArray.map { it.jsonPrimitive.content })
            assertNotNull(discover["capabilities"]!!.jsonObject["tools"])
            val instructions = discover["instructions"]!!.jsonPrimitive.content
            assertContains(instructions, "observer:")
            assertContains(instructions, "include:spam")
            assertContains(instructions, "has no default")
            assertContains(instructions, "https://mcp.example")
            assertEquals("public", discover["cacheScope"]!!.jsonPrimitive.content)
            assertTrue(discover["ttlMs"]!!.jsonPrimitive.long > 0)
            assertEquals("brainstorm-relay", discover.serverName())
            assertEquals("complete", discover["resultType"]!!.jsonPrimitive.content)
        }

    @Test
    fun `a version this server does not speak is refused listing every version it does`(): Unit =
        testApplication {
            serving()
            for (response in listOf(
                client.modern("tools/list", version = "2099-01-01"),
                client.post("/mcp") {
                    header("MCP-Protocol-Version", "2024-11-05")
                    setBody("""{"jsonrpc":"2.0","id":7,"method":"tools/list"}""")
                },
            )) {
                assertEquals(HttpStatusCode.BadRequest, response.status)
                val (code, error) = response.error()
                assertEquals(-32022, code)
                assertEquals(RelayMcp.PROTOCOL_VERSIONS, error["data"]!!.jsonObject["supported"]!!.jsonArray.map { it.jsonPrimitive.content })
                assertNotNull(error["data"]!!.jsonObject["requested"])
                assertEquals(7, response.json()["id"]!!.jsonPrimitive.int, "the request's id is echoed")
            }
        }

    @Test
    fun `a request whose headers do not match its body is refused as a header mismatch`(): Unit =
        testApplication {
            serving()
            val call = """{"name":"events_search","arguments":{"query":"include:spam"}}"""
            val refused =
                listOf(
                    "no Mcp-Method" to client.modern("tools/list", headers = mapOf("Mcp-Method" to null)),
                    "another Mcp-Method" to client.modern("tools/list", headers = mapOf("Mcp-Method" to "tools/call")),
                    "no Mcp-Name" to client.modern("tools/call", call, headers = mapOf("Mcp-Name" to null)),
                    "another Mcp-Name" to client.modern("tools/call", call, headers = mapOf("Mcp-Name" to "events_count")),
                    "no version header" to client.modern("tools/list", headers = mapOf("MCP-Protocol-Version" to null)),
                    "another version in _meta" to client.modern("tools/list", meta = """{"$VERSION_KEY":"2025-11-25","$CAPABILITIES_KEY":{}}"""),
                    "a 2025 client naming another method" to
                        client.post("/mcp") {
                            header("Mcp-Method", "tools/list")
                            setBody("""{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{}}""")
                        },
                )
            for ((what, response) in refused) {
                assertEquals(HttpStatusCode.BadRequest, response.status, what)
                assertEquals(-32020, response.error().first, what)
            }
            val encoded = "=?base64?" + Base64.getEncoder().encodeToString("events_search".toByteArray()) + "?="
            assertEquals(HttpStatusCode.OK, client.modern("tools/call", call, headers = mapOf("Mcp-Name" to encoded)).status, "Mcp-Name is decoded before it is compared")
        }

    @Test
    fun `a 2026-07-28 request missing its required _meta fields is invalid params`(): Unit =
        testApplication {
            serving()
            for (meta in listOf("{}", """{"$VERSION_KEY":"$MODERN"}""")) {
                val response = client.modern("tools/list", meta = meta)
                assertEquals(HttpStatusCode.BadRequest, response.status, meta)
                assertEquals(-32602, response.error().first, meta)
            }
        }

    @Test
    fun `a 2026-07-28 client asking for a method it no longer has is a 404 method not found`(): Unit =
        testApplication {
            serving()
            for (method in listOf("ping", "resources/list")) {
                val response = client.modern(method)
                assertEquals(HttpStatusCode.NotFound, response.status, method)
                assertEquals(-32601, response.error().first, method)
            }
        }

    @Test
    fun `subscriptions listen acknowledges nothing and closes the stream gracefully`(): Unit =
        testApplication {
            serving()
            val response = client.modern("subscriptions/listen", """{"notifications":{"toolsListChanged":true}}""")
            assertEquals(HttpStatusCode.OK, response.status)
            assertTrue(response.contentType()!!.match(ContentType.Text.EventStream), "${response.contentType()}")
            val messages =
                response
                    .bodyAsText()
                    .lines()
                    .filter { it.startsWith("data: ") }
                    .map { Json.parseToJsonElement(it.removePrefix("data: ")).jsonObject }
            assertEquals(2, messages.size, "$messages")
            val ack = messages[0]
            assertEquals("notifications/subscriptions/acknowledged", ack["method"]!!.jsonPrimitive.content)
            assertEquals("{}", ack["params"]!!.jsonObject["notifications"].toString(), "no notification type is honoured")
            assertEquals(
                7,
                ack["params"]!!
                    .jsonObject["_meta"]!!
                    .jsonObject[SUBSCRIPTION_KEY]!!
                    .jsonPrimitive.int,
            )
            val end = messages[1]
            assertEquals(7, end["id"]!!.jsonPrimitive.int)
            assertEquals("complete", end.result()["resultType"]!!.jsonPrimitive.content)
            assertEquals(
                7,
                end
                    .result()["_meta"]!!
                    .jsonObject[SUBSCRIPTION_KEY]!!
                    .jsonPrimitive.int,
            )
        }

    @Test
    fun `a 2025 client is served as before, its results unmarked and its structured content by its version`(): Unit =
        testApplication {
            serving()
            val modernAsked = client.legacy("initialize", """{"protocolVersion":"$MODERN"}""").result()
            assertEquals("2025-11-25", modernAsked["protocolVersion"]!!.jsonPrimitive.content, "the handshake names a version it negotiates")
            assertEquals("{}", client.legacy("ping", version = "2025-11-25").result().toString(), "ping is still answered")
            for (version in listOf(null, "2025-06-18", "2025-11-25")) {
                val tools = client.legacy("tools/list", version = version).result()
                assertNull(tools["resultType"], "$version")
                assertNull(tools["ttlMs"], "$version")
                val call = client.legacy("tools/call", """{"name":"events_search","arguments":{"query":"include:spam"}}""", version).result()
                assertNull(call["resultType"], "$version")
                assertNull(call["_meta"], "$version")
                val schemas = tools["tools"]!!.jsonArray.map { it.jsonObject["outputSchema"] }
                if (version == null) {
                    assertTrue(schemas.all { it == null }, "2025-03-26 has no outputSchema")
                    assertNull(call["structuredContent"], "nor structuredContent")
                } else {
                    assertTrue(schemas.all { it != null }, "$version")
                    assertNotNull(call["structuredContent"], "$version")
                }
            }
        }

    private companion object {
        const val MODERN = "2026-07-28"
        const val VERSION_KEY = "io.modelcontextprotocol/protocolVersion"
        const val CAPABILITIES_KEY = "io.modelcontextprotocol/clientCapabilities"
        const val SERVER_INFO_KEY = "io.modelcontextprotocol/serverInfo"
        const val SUBSCRIPTION_KEY = "io.modelcontextprotocol/subscriptionId"
    }
}
