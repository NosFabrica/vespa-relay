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
package com.nosfabrica.vespa.relay.sync

import com.nosfabrica.vespa.relay.peers.TorSettings
import com.nosfabrica.vespa.relay.peers.TorTransport
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.PagedFetchResult
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import okhttp3.OkHttpClient
import java.util.concurrent.ConcurrentHashMap
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

/** The pool never holds more relays over Tor than the Tor client has sockets, and still reads every one. */
class TorSlotsTest {
    private val onions = (0 until 40).map { RelayUrlNormalizer.normalize("ws://${"abcdefgh".repeat(6)}abcdef${'a' + it / 10}${'a' + it % 10}.onion") }
    private val clearnet = RelayUrlNormalizer.normalize("wss://relay.example.com")

    private fun slots(
        max: Int,
        answering: () -> Boolean = { true },
    ) = TorSlots(max, routes = { it in onions }, answering = { answering() })

    @Test
    fun `no more relays are held than there are sockets, and clearnet is never refused`() =
        runBlocking {
            val slots = slots(max = 4)
            val held = onions.take(4).map { assertNotNull(slots.visit(it)) }
            assertNull(slots.visit(onions[4]))
            assertNotNull(slots.visit(clearnet))
            assertNotNull(slots.tail(clearnet))
            held.first().release()
            held.first().release()
            assertNotNull(slots.visit(onions[4]))
            assertNull(slots.visit(onions[5]), "a slot given back twice is one slot")
        }

    @Test
    fun `streams sharing one relay share its slot`() =
        runBlocking {
            val slots = slots(max = 1)
            val first = assertNotNull(slots.visit(onions[0]))
            val second = assertNotNull(slots.visit(onions[0]))
            first.release()
            assertNull(slots.visit(onions[1]), "the second stream is still on the socket")
            second.release()
            assertNotNull(slots.visit(onions[1]))
            Unit
        }

    @Test
    fun `tails never take the last slot a visit could use`() =
        runBlocking {
            for (max in listOf(1, 2, 32, 512)) {
                val slots = TorSlots(max, routes = { true })
                var tails = 0
                while (slots.tail(RelayUrlNormalizer.normalize("ws://r$tails.example")) != null) tails++
                assertTrue(tails < max, "$tails of $max slots went to tails")
                assertNotNull(slots.visit(clearnet))
            }
        }

    @Test
    fun `a proxy that is down refuses only what it carries`() =
        runBlocking {
            var up = false
            val slots = slots(max = 4) { up }
            assertNull(slots.visit(onions[0]))
            assertNull(withTimeout(5_000) { slots.awaitVisit(onions[0], 60_000) }, "a push does not wait for a proxy that is down")
            assertNotNull(slots.visit(clearnet))
            up = true
            assertNotNull(slots.visit(onions[0]))
            Unit
        }

    @Test
    fun `every relay is read when there are more of them than sockets`() =
        runBlocking {
            val scope = CoroutineScope(SupervisorJob())
            try {
                val stream = PoolFixture.stream("hidden", onions[0], Filter(kinds = listOf(1))).copy(urls = onions)
                val read = ConcurrentHashMap.newKeySet<NormalizedRelayUrl>()
                val fixture =
                    PoolFixture(scope, listOf(stream), answerAt = { url, _, _ ->
                        read += url
                        PagedFetchResult(0, PagedFetchResult.End.DRAINED)
                    })
                fixture.pool(workers = 16, torSlots = slots(max = 8)).start()
                val _ = withTimeoutOrNull(30_000) { while (read.size < onions.size) delay(20) }
                assertEquals(onions.size, read.size)
                assertTrue(fixture.tails.size < 8, "${fixture.tails.size} tails are held over 8 sockets")
            } finally {
                scope.cancel()
            }
        }

    @Test
    fun `a walk over Tor is given the circuit's connect budget on top of its silence window`() =
        runBlocking {
            val tor = TorTransport(TorSettings("127.0.0.1", 1, routeAll = false, connectTimeoutSec = 90, maxSockets = 4), OkHttpClient())
            val given = HashMap<NormalizedRelayUrl, Long>()
            val reads =
                TorPatientReads(
                    object : RelayReads {
                        override suspend fun page(
                            url: NormalizedRelayUrl,
                            filter: Filter,
                            idleTimeoutMs: Long,
                            onEvent: suspend (Event) -> Unit,
                        ): PagedFetchResult {
                            given[url] = idleTimeoutMs
                            return PagedFetchResult(0, PagedFetchResult.End.DRAINED)
                        }

                        override suspend fun tail(
                            subId: String,
                            url: NormalizedRelayUrl,
                            filters: List<Filter>,
                            onEvent: suspend (Event) -> Unit,
                        ) = Unit

                        override fun untail(subId: String) = Unit
                    },
                    tor,
                )
            for (url in listOf(onions[0], clearnet)) {
                val _ = reads.page(url, Filter(), 30_000) {}
            }
            assertEquals(mapOf(onions[0] to 120_000L, clearnet to 30_000L), given)
        }
}
