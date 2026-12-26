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
package com.nosfabrica.vespa.relay.maintenance

import com.nosfabrica.vespa.eventstore.NostrSemanticsStore
import com.nosfabrica.vespa.eventstore.engine.memory.InMemoryEventIndex
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerSync
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNull

class RelayExpirationTest {
    private val relayUrl = RelayUrlNormalizer.normalize("ws://localhost:7777")
    private val signer = NostrSignerSync()

    @Volatile private var now = 1_700_000_000L
    private val index = InMemoryEventIndex()
    private val store = NostrSemanticsStore(index, relayUrl, { now })

    /** [store], counting its sweeps; the first [failures] of them throw. */
    private inner class Counted(
        private val failures: List<Exception> = emptyList(),
    ) : IEventStore by store {
        val sweeps = AtomicInteger()

        override suspend fun deleteExpiredEvents() {
            failures.getOrNull(sweeps.getAndIncrement())?.let { throw it }
            store.deleteExpiredEvents()
        }
    }

    private fun note(
        content: String,
        expires: Long? = null,
    ) = signer.sign<Event>(now, 1, expires?.let { arrayOf(arrayOf("expiration", "$it")) } ?: emptyArray(), content)

    @Test
    fun `sweepOnce prunes what has expired and nothing else`(): Unit =
        runBlocking {
            // The store refuses an event already expired, so its clock moves instead.
            val expiring = note("goes", expires = now + 60)
            val later = note("stays for now", expires = now + 3_600)
            val kept = note("stays")
            store.batchInsert(listOf(expiring, later, kept))
            now += 120
            assertNotNull(index.get(expiring.id), "still in the index until a sweep")

            ExpirationSweeper(store, intervalSeconds = 3_600).sweepOnce()

            assertNull(index.get(expiring.id))
            assertNotNull(index.get(later.id))
            assertNotNull(index.get(kept.id))
        }

    @Test
    fun `the loop sweeps at once and again after a failed sweep or a stray cancellation`() =
        runBlocking {
            val counted = Counted(failures = listOf(CancellationException("a stray cancellation, not a shutdown"), IllegalStateException("vespa is away")))
            ExpirationSweeper(counted, intervalSeconds = 1).start().use {
                withTimeout(10_000) { while (counted.sweeps.get() < 3) delay(20) }
            }
            val stopped = counted.sweeps.get()
            delay(1_200)
            assertEquals(stopped, counted.sweeps.get(), "close ends it")
        }

    @Test
    fun `a non-positive interval never starts the loop`() =
        runBlocking {
            val counted = Counted()
            ExpirationSweeper(counted, intervalSeconds = 0).start().use { delay(200) }
            assertEquals(0, counted.sweeps.get(), "a started loop sweeps at once")
        }
}
