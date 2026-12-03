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
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerSync
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import com.vitorpamplona.quartz.nip01Core.store.RawEvent
import com.vitorpamplona.quartz.nip19Bech32.entities.NPub
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.runBlocking
import java.io.IOException
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.util.Collections
import java.util.zip.GZIPInputStream
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue
import kotlin.test.fail
import kotlin.time.Duration.Companion.seconds

/** The MCP mounted by [serveRelay] on a real Netty port: what a remote agent and a download see on the wire. */
class McpOnRelayPortTest {
    private val relayUrl = RelayUrlNormalizer.normalize("ws://localhost:7777")

    /** Answers what it holds, then never finishes a read that asks for [TRICKLE_KIND]: a store mid-page. */
    private class TrickleStore(
        private val inner: IEventStore,
    ) : IEventStore by inner {
        override suspend fun rawQuery(
            filters: List<Filter>,
            onEach: (RawEvent) -> Unit,
        ) {
            inner.rawQuery(filters, onEach)
            if (filters.any { it.kinds?.contains(TRICKLE_KIND) == true }) awaitCancellation()
        }
    }

    private val relay = NostrRelayServer(TrickleStore(NostrSemanticsStore(InMemoryEventIndex(), relay = relayUrl)), relayUrl)
    private val alice = NostrSignerSync()
    private val client = HttpClient.newHttpClient()

    @AfterTest
    fun tearDown() {
        relay.close()
    }

    private fun serving(block: (base: String) -> Unit) {
        val mcp =
            EventsMcp(
                config = McpConfig(defaultObserver = null, publicUrl = "https://search.example/mcp"),
                relay = relay,
                defaultLimit = 500,
                maxLimit = 5_000,
                groupings = null,
                expansionPerRead = 1_000,
                exportDeadline = 2.seconds,
                log = {},
            )
        val server = serveRelay(relay = relay, port = 0, nip11 = Nip11Info(), mcp = mcp, wait = false)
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
            server.stop(0, 0)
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
    fun `an export is gzipped for a client that accepts it`() {
        publish(*(1..40).map { note(it) }.toTypedArray())
        serving { base ->
            val response =
                client.send(
                    HttpRequest.newBuilder(URI("$base/mcp/export?q=include%3Aspam&kinds=1")).header("Accept-Encoding", "gzip").build(),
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
    fun `an export that stops before its end is cut off and never ended as if whole`() {
        publish(*(1..5).map { note(it, kind = TRICKLE_KIND) }.toTypedArray())
        serving { base ->
            val request = HttpRequest.newBuilder(URI("$base/mcp/export?q=include%3Aspam&kinds=$TRICKLE_KIND")).build()
            val failure = assertFailsWith<IOException> { client.send(request, HttpResponse.BodyHandlers.ofString()) }
            assertTrue(failure.message != null || failure.cause != null, "the transfer fails rather than ends: $failure")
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
