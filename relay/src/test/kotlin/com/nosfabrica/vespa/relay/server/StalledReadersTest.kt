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
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import io.netty.buffer.PooledByteBufAllocator
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import java.net.InetSocketAddress
import java.net.Socket
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.Test
import kotlin.test.assertTrue

/** What a client that asks for pages and never reads them can make the relay hold. */
class StalledReadersTest {
    private val url = RelayUrlNormalizer.normalize("ws://localhost:7777")
    private val asked = AtomicInteger()

    /** Runs [block] while one client has pipelined [asks] requests for a document [making] makes, and read no answer. */
    private fun stalled(
        asks: Int,
        making: suspend () -> Unit = {},
        block: () -> Unit,
    ) {
        val relay = NostrRelayServer(NostrSemanticsStore(InMemoryEventIndex(), relay = url), url)
        val large = buildJsonObject { put("filler", "x".repeat(1_000_000)) }
        val document =
            suspend {
                asked.incrementAndGet()
                making()
                large
            }
        val server = serveRelay(relay = relay, port = 0, nip11 = Nip11Info(), reports = RelayReports(trust = document), wait = false)
        try {
            val port =
                runBlocking {
                    server.engine
                        .resolvedConnectors()
                        .first()
                        .port
                }
            Socket().use { socket ->
                socket.receiveBufferSize = 4 * 1024
                socket.connect(InetSocketAddress("127.0.0.1", port), 5_000)
                socket.getOutputStream().apply { write("GET /trust.json HTTP/1.1\r\nHost: x\r\n\r\n".repeat(asks).encodeToByteArray()) }.flush()
                // Long enough for every answer the relay is going to start.
                val due = System.nanoTime() + 10_000_000_000
                while (asked.get() == 0 && System.nanoTime() < due) Thread.sleep(10)
                Thread.sleep(1_000)
                block()
            }
        } finally {
            server.stopNow()
            relay.close()
        }
    }

    @Test
    fun `one connection has two answers in the making at most however many requests it pipelines`() = stalled(asks = 30, making = { awaitCancellation() }) { assertTrue(asked.get() in 1..2, "${asked.get()} answers in the making") }

    /** Netty's default allocator keeps what a burst took, so memory once run out stayed run out. */
    @Test
    fun `an unread answer is held in pooled memory`() {
        val before = pooledBuffers()
        stalled(asks = 1) { assertTrue(pooledBuffers() > before, "nothing the relay is holding came from the pool") }
    }

    private fun pooledBuffers() =
        PooledByteBufAllocator.DEFAULT
            .metric()
            .directArenas()
            .sumOf { it.numActiveAllocations() }
}
