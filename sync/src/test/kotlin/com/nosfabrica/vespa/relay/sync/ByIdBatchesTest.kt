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

import com.nosfabrica.vespa.relay.ingest.approxHeapBytes
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.NegentropyLocalIndex
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** What an audit's downloads hold while ingest takes nothing. */
class ByIdBatchesTest {
    private val relay = RelayUrlNormalizer.normalize("wss://lists.example")

    private fun event(tags: Int) = Event("aa".repeat(32), "bb".repeat(32), 1, 1, follows(tags), "", "cc".repeat(32))

    private fun follows(n: Int) = Array(n) { arrayOf("p", "%064x".format(it)) }

    private fun ByIdBatches.Weight.weigh(
        tags: Int,
        times: Int = 1_000,
    ) = repeat(times) { delivered(event(tags)) }

    @Test
    fun `the answers of one audit weigh within its share, whatever its events do`() {
        for (tags in listOf(50, 200, 600, 2_000, 4_000)) {
            val weight = ByIdBatches().of(relay, null).apply { weigh(tags, 100) }
            val held = ByIdBatches.BY_ID_FETCHES * weight.batch() * approxHeapBytes(event(tags))
            assertTrue(held <= ByIdBatches.HELD_BYTES_PER_AUDIT, "$tags tags: $held bytes")
        }
    }

    @Test
    fun `a relay of notes is asked as widely as quartz would`() {
        assertEquals(ByIdBatches.MAX_BATCH, ByIdBatches().of(relay, listOf(1)).apply { weigh(tags = 3) }.batch())
    }

    @Test
    fun `an audit that reaches heavier events narrows`() {
        val weight = ByIdBatches().of(relay, null).apply { weigh(tags = 3) }
        weight.weigh(tags = 2_000)
        assertTrue(weight.batch() < 100, "${weight.batch()}")
    }

    @Test
    fun `what was learned of some kinds or one relay is not read as another's`() {
        val batches = ByIdBatches()
        batches.of(relay, listOf(1, 6)).weigh(tags = 3)
        assertEquals(ByIdBatches.MAX_BATCH, batches.of(relay, listOf(6, 1)).batch(), "the same kinds in another order are the same")
        assertEquals(ByIdBatches.UNWEIGHED, batches.of(relay, listOf(3)).batch(), "notes say nothing of contact lists")
        assertEquals(ByIdBatches.UNWEIGHED, batches.of(RelayUrlNormalizer.normalize("wss://other.example"), listOf(1, 6)).batch())
    }

    @Test
    fun `with ingest full, a reconcile stops asking for events once its share is held`() =
        runBlocking {
            val fleet = AuditFleet(10, listOf(PeerKind.HONEST to 20_000), AuditFleet.StoreCost(0, 0), tags = follows(200))
            val peer = fleet.fleet.single()
            val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
            try {
                val client = fleet.client(scope).apply { connect() }
                val sync = ClientWindowSync(client, FilterWidths(), idleTimeoutMs = 20_000)
                scope.launch {
                    sync.reconcile(peer.url, fleet.filter, NegentropyLocalIndex.of(emptyList()), 0, null, {}) { awaitCancellation() }
                }
                var served = -1
                while (peer.servedById.get() != served || served == 0) {
                    served = peer.servedById.get()
                    delay(500)
                }
                // Nothing weighed yet, so the narrow first batches, and quartz's own 256-event delivery buffer.
                val most = ByIdBatches.BY_ID_FETCHES * ByIdBatches.UNWEIGHED + 256 + ByIdBatches.UNWEIGHED
                assertTrue(served in 1..most, "$served events were asked for with none taken")
                assertTrue(peer.corpus.size > most, "the relay had more to give")
            } finally {
                scope.cancel()
            }
        }
}
