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
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import com.vitorpamplona.quartz.nip01Core.store.IdAndTime
import com.vitorpamplona.quartz.nip01Core.store.RawEvent
import kotlinx.coroutines.runBlocking
import java.net.ConnectException
import java.util.Collections
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/** A store out of reach fails every read, and no client is told where it is. */
class StoreOutageTest {
    private val address = "store.internal/10.0.0.7:8080"

    private fun down(): Nothing = throw ConnectException("Failed to connect to $address")

    @Test
    fun `a REQ, a COUNT and a NEG-OPEN the store never answered do not name its address`() {
        val relayUrl = RelayUrlNormalizer.normalize("ws://localhost:7777")
        val inner = NostrSemanticsStore(InMemoryEventIndex(), relay = relayUrl)
        val store =
            object : IEventStore by inner {
                override suspend fun rawQuery(
                    filters: List<Filter>,
                    onEach: (RawEvent) -> Unit,
                ) = down()

                override suspend fun count(filters: List<Filter>): Int = down()

                override suspend fun snapshotIdsForNegentropy(
                    filters: List<Filter>,
                    maxEntries: Int?,
                    onProgress: ((collected: Int) -> Unit)?,
                ): List<IdAndTime> = down()
            }
        val server = NostrRelayServer(store, relayUrl, requireReadLens = false)
        try {
            val out = Collections.synchronizedList(mutableListOf<String>())
            val session = server.connect { out.add(it) }
            runBlocking {
                session.receive("""["REQ","r",{"kinds":[1]}]""")
                session.receive("""["COUNT","c",{"kinds":[1]}]""")
                session.receive("""["NEG-OPEN","n",{"kinds":[1]},"6100"]""")
            }
            val deadline = System.currentTimeMillis() + 10_000
            while (System.currentTimeMillis() < deadline && listOf("r", "c", "n").any { id -> synchronized(out) { out.none { """","$id",""" in it } } }) Thread.sleep(20)
            val answers = synchronized(out) { out.filterNot { it.startsWith("[\"AUTH\"") } }
            assertTrue(answers.any { it == """["CLOSED","r","error: this relay cannot reach its store; try again shortly"]""" }, "$answers")
            assertTrue(answers.any { "\"c\"" in it } && answers.any { "\"n\"" in it }, "all three are answered: $answers")
            assertFalse(answers.any { "10.0.0.7" in it || "store.internal" in it }, "$answers")
        } finally {
            server.close()
        }
    }

    @Test
    fun `the log keeps the detail, once per interval`() =
        runBlocking {
            var now = 0L
            val said = mutableListOf<String>()
            val outage = StoreOutage(everyMillis = 1_000, now = { now }, log = said::add)
            repeat(3) { assertFailsWith<StoreUnreachable> { outage.unnamed { down() } } }
            assertEquals(1, said.size)
            assertTrue(address in said.single())
            now = 1_000
            assertFailsWith<StoreUnreachable> { outage.unnamed { down() } }
            assertTrue("4 read(s)" in said[1])
        }
}
