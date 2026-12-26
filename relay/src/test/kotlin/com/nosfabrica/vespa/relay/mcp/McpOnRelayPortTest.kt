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
import com.nosfabrica.vespa.relay.server.Nip11Info
import com.nosfabrica.vespa.relay.server.NostrRelayServer
import com.nosfabrica.vespa.relay.server.serveRelay
import com.nosfabrica.vespa.relay.server.stopNow
import com.nosfabrica.vespa.relay.web.HttpPatience
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerSync
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import com.vitorpamplona.quartz.nip01Core.store.RawEvent
import com.vitorpamplona.quartz.nip19Bech32.entities.NPub
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.boolean
import kotlinx.serialization.json.int
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import java.net.Socket
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.util.Collections
import java.util.concurrent.atomic.AtomicInteger
import java.util.zip.GZIPInputStream
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlin.test.fail
import kotlin.time.Duration.Companion.seconds

/** The MCP mounted by [serveRelay] on a real Netty port: what a remote agent and a download see on the wire. */
class McpOnRelayPortTest {
    private val relayUrl = RelayUrlNormalizer.normalize("ws://localhost:7777")

    /** Answers what it holds, then never finishes a read that asks for [TRICKLE_KIND]: a store mid-page. Counts what it served. */
    private class TrickleStore(
        private val inner: IEventStore,
    ) : IEventStore by inner {
        val served = AtomicInteger()

        override suspend fun rawQuery(
            filters: List<Filter>,
            onEach: (RawEvent) -> Unit,
        ) {
            inner.rawQuery(filters) { e ->
                served.incrementAndGet()
                onEach(e)
            }
            if (filters.any { it.kinds?.contains(TRICKLE_KIND) == true }) awaitCancellation()
        }
    }

    private val store = TrickleStore(NostrSemanticsStore(InMemoryEventIndex(), relay = relayUrl))
    private val relay = NostrRelayServer(store, relayUrl)
    private val alice = NostrSignerSync()
    private val client = HttpClient.newHttpClient()

    @AfterTest
    fun tearDown() {
        relay.close()
    }

    private fun serving(
        concurrency: Int = McpConfig.DEFAULT_CONCURRENCY,
        patience: HttpPatience = HttpPatience(),
        block: (base: String) -> Unit,
    ) {
        val mcp =
            RelayMcp(
                config = McpConfig(concurrency = concurrency, publicUrl = "https://search.example/mcp"),
                relay = relay,
                defaultLimit = 500,
                maxLimit = 5_000,
                groupings = null,
                expansionPerRead = 1_000,
                exportDeadline = 2.seconds,
                log = {},
            )
        val server = serveRelay(relay = relay, port = 0, nip11 = Nip11Info(), mcp = mcp, patience = patience, wait = false)
        try {
            val port =
                runBlocking {
                    server.engine
                        .resolvedConnectors()
                        .first()
                        .port
                }
            block("http://127.0.0.1:$port")
        } finally {
            server.stopNow()
        }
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

    private fun note(
        n: Int,
        kind: Int = 1,
    ) = alice.sign<Event>(1_764_000_000L + n, kind, emptyArray(), "note $n")

    @Test
    fun `the relay's own port answers the MCP beside the websocket`(): Unit =
        serving { base ->
            val response =
                client.send(
                    HttpRequest
                        .newBuilder(URI("$base/mcp"))
                        .POST(HttpRequest.BodyPublishers.ofString("""{"jsonrpc":"2.0","id":1,"method":"ping"}"""))
                        .header("Content-Type", "application/json")
                        .build(),
                    HttpResponse.BodyHandlers.ofString(),
                )
            assertEquals(200, response.statusCode())
            assertEquals("""{"jsonrpc":"2.0","id":1,"result":{}}""", response.body())
        }

    @Test
    fun `a 2026-07-28 client reads discover and a listen stream off the port with no initialize`(): Unit =
        serving { base ->
            fun modern(
                method: String,
                params: String,
            ): HttpResponse<String> =
                client.send(
                    HttpRequest
                        .newBuilder(URI("$base/mcp"))
                        .POST(
                            HttpRequest.BodyPublishers.ofString(
                                """{"jsonrpc":"2.0","id":"a","method":"$method","params":{$params"_meta":{"io.modelcontextprotocol/protocolVersion":"2026-07-28","io.modelcontextprotocol/clientCapabilities":{}}}}""",
                            ),
                        ).header("Content-Type", "application/json")
                        .header("Accept", "application/json, text/event-stream")
                        .header("MCP-Protocol-Version", "2026-07-28")
                        .header("Mcp-Method", method)
                        .build(),
                    HttpResponse.BodyHandlers.ofString(),
                )
            val discover = modern("server/discover", "")
            assertEquals(200, discover.statusCode())
            val result = Json.parseToJsonElement(discover.body()).jsonObject["result"]!!.jsonObject
            assertEquals("complete", result["resultType"]!!.jsonPrimitive.content)
            assertContains(result["instructions"]!!.jsonPrimitive.content, "observer:")
            val listen = modern("subscriptions/listen", """"notifications":{},""")
            assertEquals(200, listen.statusCode())
            assertTrue(
                listen
                    .headers()
                    .firstValue("Content-Type")
                    .get()
                    .startsWith("text/event-stream"),
                "${listen.headers().map()}",
            )
            assertEquals(2, listen.body().lines().count { it.startsWith("data: ") }, listen.body())
        }

    @Test
    fun `the server card is served on the port, revalidated by its tag`(): Unit =
        serving { base ->
            val card = client.send(HttpRequest.newBuilder(URI("$base/mcp/server-card")).build(), HttpResponse.BodyHandlers.ofString())
            assertEquals(200, card.statusCode())
            assertTrue(
                card
                    .headers()
                    .firstValue("Content-Type")
                    .get()
                    .startsWith("application/mcp-server-card+json"),
                "${card.headers().map()}",
            )
            assertEquals(
                "https://search.example/mcp/{npub}",
                Json
                    .parseToJsonElement(card.body())
                    .jsonObject["remotes"]
                    .toString()
                    .let { Regex(""""url":"([^"]+)"""").find(it)!!.groupValues[1] },
            )
            val etag = card.headers().firstValue("ETag").get()
            val again = client.send(HttpRequest.newBuilder(URI("$base/mcp/server-card")).header("If-None-Match", etag).build(), HttpResponse.BodyHandlers.ofString())
            assertEquals(304, again.statusCode())
        }

    @Test
    fun `an export is gzipped for a client that accepts it`() {
        publish(*(1..40).map { note(it) }.toTypedArray())
        serving { base ->
            val response =
                client.send(
                    HttpRequest.newBuilder(URI("$base/mcp/search?q=include%3Aspam&kinds=1")).header("Accept-Encoding", "gzip").build(),
                    HttpResponse.BodyHandlers.ofByteArray(),
                )
            assertEquals(200, response.statusCode())
            assertEquals("gzip", response.headers().firstValue("Content-Encoding").orElse(null))
            assertEquals(
                "application/x-ndjson",
                response
                    .headers()
                    .firstValue("Content-Type")
                    .orElse("")
                    .substringBefore(';'),
            )
            val lines =
                GZIPInputStream(response.body().inputStream())
                    .readBytes()
                    .decodeToString()
                    .lines()
                    .filter { it.isNotEmpty() }
            assertEquals(40, lines.size)
        }
    }

    @Test
    fun `an export that stops before its end says so on its last line and ends cleanly`() {
        publish(*(1..5).map { note(it, kind = TRICKLE_KIND) }.toTypedArray())
        serving { base ->
            for (gzip in listOf(false, true)) {
                val request = HttpRequest.newBuilder(URI("$base/mcp/search?q=include%3Aspam&kinds=$TRICKLE_KIND"))
                if (gzip) request.header("Accept-Encoding", "gzip")
                val response = client.send(request.build(), HttpResponse.BodyHandlers.ofByteArray())
                assertEquals(200, response.statusCode())
                val body = if (gzip) GZIPInputStream(response.body().inputStream()).readBytes() else response.body()
                val lines = body.decodeToString().lines().filter { it.isNotEmpty() }
                assertEquals(6, lines.size, "five events and the trailer: $lines")
                assertTrue(lines.dropLast(1).all { Event.fromJsonOrNull(it) != null }, "every line before the last is an event")
                val trailer = Json.parseToJsonElement(lines.last()).jsonObject
                assertEquals(true, trailer["truncated"]?.jsonPrimitive?.boolean)
                assertEquals(5, trailer["returned"]?.jsonPrimitive?.int)
                assertContains(trailer["reason"]!!.jsonPrimitive.content, "deadline")
                assertNull(trailer["id"], "the trailer can never be read as an event")
            }
        }
    }

    @Test
    fun `a slow reader of an export holds a page of it, not the whole answer`() {
        val wide = "w".repeat(20_000)
        publish(*(1..2_000).map { alice.sign<Event>(1_764_000_000L + it, 1, emptyArray(), "$it $wide") }.toTypedArray())
        serving { base ->
            Socket("127.0.0.1", URI(base).port).use { slow ->
                slow.receiveBufferSize = 4_096
                slow.getOutputStream().write("GET /mcp/search?q=include%3Aspam&limit=5000 HTTP/1.1\r\nHost: x\r\n\r\n".encodeToByteArray())
                slow.getOutputStream().flush()
                val got = slow.getInputStream().readNBytes(64 * 1024)
                assertTrue(got.size == 64 * 1024, "the export started")
                Thread.sleep(2_000)
                val served = store.served.get()
                assertTrue(served < 1_000, "the relay read $served of 2000 events for a reader that took about 3 of them")
            }
        }
    }

    @Test
    fun `an export whose reader stops reading is closed and frees its slot`() {
        val wide = "x".repeat(2_000)
        publish(*(1..4_000).map { alice.sign<Event>(1_764_000_000L + it, 1, emptyArray(), "$it $wide") }.toTypedArray())
        serving(concurrency = 1, patience = HttpPatience(reading = 2.seconds)) { base ->
            store.served.set(0)
            val port = URI(base).port
            Socket("127.0.0.1", port).use { stalled ->
                stalled.receiveBufferSize = 4_096
                stalled.getOutputStream().write("GET /mcp/search?q=include%3Aspam&limit=5000 HTTP/1.1\r\nHost: x\r\n\r\n".encodeToByteArray())
                stalled.getOutputStream().flush()
                val started = System.currentTimeMillis() + 10_000
                // The export holds its slot from its first read on.
                while (store.served.get() == 0) {
                    if (System.currentTimeMillis() > started) fail("the stalled export never started reading")
                    Thread.sleep(10)
                }
                val ping = """{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"events_search","arguments":{"query":"include:spam","limit":1}}}"""

                fun call() =
                    client
                        .send(
                            HttpRequest.newBuilder(URI("$base/mcp")).POST(HttpRequest.BodyPublishers.ofString(ping)).build(),
                            HttpResponse.BodyHandlers.ofString(),
                        ).body()
                assertContains(call(), "busy", message = "the stalled export holds the one slot")
                val deadline = System.currentTimeMillis() + 15_000
                while ("busy" in call()) {
                    if (System.currentTimeMillis() > deadline) fail("a reader that stopped reading kept its slot")
                }
            }
        }
    }

    @Test
    fun `a search on an npub URL reads the relay it is mounted on`() {
        publish(note(1))
        serving { base ->
            val body = """{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"events_search","arguments":{"query":"include:spam"}}}"""
            val response =
                client.send(
                    HttpRequest
                        .newBuilder(URI("$base/mcp/${NPub.create(alice.pubKey)}"))
                        .POST(HttpRequest.BodyPublishers.ofString(body))
                        .build(),
                    HttpResponse.BodyHandlers.ofString(),
                )
            assertEquals(200, response.statusCode())
            assertContains(response.body(), "note 1")
        }
    }

    private companion object {
        const val TRICKLE_KIND = 7_778
    }
}
