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
package com.nosfabrica.vespa.relay.server

import com.nosfabrica.vespa.eventstore.NostrSemanticsStore
import com.nosfabrica.vespa.eventstore.engine.memory.InMemoryEventIndex
import com.nosfabrica.vespa.relay.web.HttpPatience
import com.nosfabrica.vespa.relay.web.serveStatusSite
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerSync
import io.ktor.server.engine.EmbeddedServer
import io.ktor.server.netty.NettyApplicationEngine
import io.netty.buffer.ByteBufUtil
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import java.io.IOException
import java.net.InetSocketAddress
import java.net.Socket
import java.net.SocketTimeoutException
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.milliseconds

/** An HTTP connection whose client keeps it waiting is closed; one the server is still working for, or a websocket, is not. */
class StalledConnectionTest {
    private val url = RelayUrlNormalizer.normalize("ws://localhost:7777")

    private fun served(
        patience: HttpPatience = HttpPatience(request = SHORT, another = SHORT, reading = SHORT),
        events: List<Event> = emptyList(),
        document: suspend () -> JsonObject = { buildJsonObject { put("ok", true) } },
        block: (port: Int) -> Unit,
    ) {
        val store = NostrSemanticsStore(InMemoryEventIndex(), relay = url)
        runBlocking { events.forEach { store.insert(it) } }
        val relay = NostrRelayServer(store, url, requireReadLens = false)
        val server = serveRelay(relay = relay, port = 0, nip11 = Nip11Info(), reports = RelayReports(trust = document), patience = patience, wait = false)
        try {
            block(server.port())
        } finally {
            server.stopNow()
            relay.close()
        }
    }

    private fun EmbeddedServer<NettyApplicationEngine, *>.port() =
        runBlocking {
            engine
                .resolvedConnectors()
                .first()
                .port
        }

    private fun connected(
        port: Int,
        window: Int? = null,
    ) = Socket().apply {
        window?.let { receiveBufferSize = it }
        connect(InetSocketAddress("127.0.0.1", port), 5_000)
        soTimeout = 10_000
    }

    private fun Socket.say(text: String) = getOutputStream().run { write(text.encodeToByteArray()).also { flush() } }

    /** Whether the server ends this connection within ten seconds; what it still sends is read and dropped. */
    private fun Socket.ends(): Boolean =
        try {
            generateSequence { getInputStream().read().takeIf { it >= 0 } }.count() >= 0
        } catch (_: SocketTimeoutException) {
            false
        } catch (_: IOException) {
            true
        }

    /** Everything up to the end of the first answer whose body ends with [end]. */
    private fun Socket.readTo(end: String): String {
        val text = StringBuilder()
        while (!text.endsWith(end)) {
            val c = getInputStream().read()
            check(c >= 0) { "closed after: $text" }
            text.append(c.toChar())
        }
        return text.toString()
    }

    @Test
    fun `a client that sends nothing, or part of a request, is closed`() =
        served { port ->
            for (part in listOf("", "GET / HTTP/1.1\r\nHost: x", "POST / HTTP/1.1\r\nHost: x\r\nContent-Type: application/nostr+json+rpc\r\nContent-Length: 100\r\n\r\n{")) {
                connected(port).use { socket ->
                    if (part.isNotEmpty()) socket.say(part)
                    assertTrue(socket.ends(), "still open after: $part")
                }
            }
        }

    @Test
    fun `a head sent a byte at a time is no request`() =
        served { port ->
            connected(port).use { socket ->
                socket.say("GET / HTTP/1.1\r\nX: ")
                val closed =
                    runCatching {
                        repeat(100) {
                            socket.say("a")
                            Thread.sleep(SHORT.inWholeMilliseconds / 10)
                        }
                    }.isFailure
                assertTrue(closed, "ten times the wait, and still open")
            }
        }

    @Test
    fun `a connection is kept between requests that come in time, and closed when none does`() =
        served { port ->
            connected(port).use { socket ->
                repeat(6) {
                    socket.say(GET)
                    socket.readTo("""{"ok":true}""")
                    Thread.sleep(SHORT.inWholeMilliseconds / 2)
                }
                assertTrue(socket.ends())
            }
        }

    @Test
    fun `an answer the client does not read is given up`() =
        served(document = { LARGE }) { port ->
            connected(port, window = 4 * 1024).use { socket ->
                socket.say(GET)
                Thread.sleep(SHORT.inWholeMilliseconds * 4)
                val whole = runCatching { socket.readTo("""x"}""") }.isSuccess
                assertFalse(whole, "the whole document was still coming")
            }
        }

    @Test
    fun `an answer slow in the making, and one read slowly, both arrive whole`() =
        served(document = { LARGE.also { delay(SHORT * 4) } }) { port ->
            connected(port, window = 64 * 1024).use { socket ->
                socket.say(GET)
                val input = socket.getInputStream()
                val piece = ByteArray(256 * 1024)
                var read = 0
                val began = System.nanoTime()
                while (read < LARGE_BYTES) {
                    val n = input.read(piece)
                    assertTrue(n >= 0, "cut after $read bytes")
                    read += n
                    Thread.sleep(5)
                }
                assertTrue((System.nanoTime() - began) / 1_000_000 > 2 * SHORT.inWholeMilliseconds, "read too fast to tell")
            }
        }

    private fun Socket.upgrade() {
        say("GET / HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n")
        assertTrue("101" in readTo("\r\n\r\n"))
    }

    @Test
    fun `a quiet websocket outlives every wait`() =
        served { port ->
            connected(port).use { socket ->
                socket.upgrade()
                socket.soTimeout = (SHORT.inWholeMilliseconds * 5).toInt()
                assertFalse(socket.ends())
            }
        }

    @Test
    fun `a websocket that leaves its answer unread is held to the socket's own rules, not to these`() {
        // More than the kernel takes ahead of a reader, and less than a slow websocket is closed for.
        val signer = NostrSignerSync()
        val events = List(12) { signer.sign<Event>(1_700_000_000L + it, 1, emptyArray(), "x".repeat(1_000_000)) }
        served(events = events) { port ->
            connected(port, window = 4 * 1024).use { socket ->
                socket.upgrade()
                socket.getOutputStream().run {
                    write(ByteBufUtil.getBytes(clientFrame("""["REQ","s",{"kinds":[1]}]""".encodeToByteArray())))
                    flush()
                }
                Thread.sleep(SHORT.inWholeMilliseconds * 5)
                socket.receiveBufferSize = 1 shl 20
                val text = StringBuilder()
                val piece = ByteArray(256 * 1024)
                while ("""["EOSE","s"]""" !in text.takeLast(64)) {
                    val n = socket.getInputStream().read(piece)
                    assertTrue(n >= 0, "closed after ${text.length} bytes")
                    text.append(String(piece, 0, n, Charsets.ISO_8859_1))
                }
                assertTrue(text.length > 12_000_000)
            }
        }
    }

    @Test
    fun `a site on a port of its own listens as the relay does`() {
        val site = serveStatusSite(port = 0, page = "<html></html>", snapshot = null)
        try {
            assertEquals(2, site.engineConfig.runningLimit)
            val pipeline = site.engineConfig.channelPipelineConfig
            assertTrue(pipeline.javaClass.name.startsWith("com.nosfabrica.vespa.relay.web.HttpEngine"), pipeline.javaClass.name)
        } finally {
            site.stopNow()
        }
    }

    private companion object {
        val SHORT = 500.milliseconds
        const val GET = "GET /trust.json HTTP/1.1\r\nHost: x\r\n\r\n"
        const val LARGE_BYTES = 60_000_000
        val LARGE = buildJsonObject { put("filler", "x".repeat(LARGE_BYTES)) }
    }
}
