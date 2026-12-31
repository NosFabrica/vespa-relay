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

import com.nosfabrica.vespa.eventstore.NostrSemanticsStore
import com.nosfabrica.vespa.eventstore.engine.EventIndex
import com.nosfabrica.vespa.eventstore.engine.doc.EventDoc
import com.nosfabrica.vespa.eventstore.engine.memory.InMemoryEventIndex
import com.nosfabrica.vespa.relay.config.DeleteMissing
import com.nosfabrica.vespa.relay.config.SyncStream
import com.nosfabrica.vespa.relay.config.SyncTier
import com.nosfabrica.vespa.relay.ingest.IngestTuning
import com.nosfabrica.vespa.relay.ingest.pipelineOver
import com.nosfabrica.vespa.relay.sync.refused.RefusedIds
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.NegentropyIdDiff
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.NegentropyLocalIndex
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.NegentropySyncException
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.NegentropySyncResult
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import com.vitorpamplona.quartz.nip01Core.store.IdAndTime
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.runBlocking
import java.util.concurrent.CopyOnWriteArrayList
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

/** A visit's audit slot: which band it runs, when it runs none, and what it records. */
class AuditRunnerTest {
    private val url = RelayUrlNormalizer.normalize("wss://relay.example")
    private val notes = Filter(kinds = listOf(1), authors = listOf("a1".repeat(32)))
    private val now = System.currentTimeMillis() / 1000

    private val young = SyncTier(maxAgeSeconds = 30 * 86_400L, everySeconds = 604_800)
    private val old = SyncTier(maxAgeSeconds = null, everySeconds = 31_536_000)
    private val stream = PoolFixture.stream("s", url, notes).copy(trusted = true, negentropyTiers = listOf(young, old))

    /** Records the band each audit window belongs to, and serves [recovers] in it; [refusesYoung] leaves the young band unread. */
    private inner class Windows(
        val recovers: Event? = null,
        val refusesYoung: Boolean = false,
        val goesSilent: Boolean = false,
    ) : UnlistedSync {
        val bands = CopyOnWriteArrayList<SyncTier>()

        private fun isYoung(window: Filter) = window.until!! > now - 86_400

        override suspend fun reconcile(
            url: NormalizedRelayUrl,
            window: Filter,
            local: NegentropyLocalIndex,
            targetWindow: Int,
            onProgress: ((Int, Int) -> Unit)?,
            onUnreconcilable: suspend (Filter) -> Unit,
            onEvent: suspend (Event) -> Unit,
        ): NegentropySyncResult {
            bands += if (isYoung(window)) young else old
            if (goesSilent) {
                throw NegentropySyncException(url, window, NegentropySyncException.Reason.UNAVAILABLE, "went silent", failure = NegentropySyncException.Failure.SILENT)
            }
            if (refusesYoung && isYoung(window)) onUnreconcilable(window)
            recovers?.let { onEvent(it) }
            return NegentropySyncResult(0, 0, 0, 1, null)
        }

        override suspend fun page(
            url: NormalizedRelayUrl,
            window: Filter,
            onEvent: suspend (Event) -> Unit,
        ) = PagedWindow(0, refused = true)
    }

    /** Gives one ask's audit slot [visits] turns, one after another. */
    private fun audit(
        windows: Windows = Windows(),
        stream: SyncStream = this.stream,
        speaksNegentropy: Boolean? = null,
        visits: Int = 1,
        bands: SyncBands = SyncBands(null),
        index: EventIndex = InMemoryEventIndex(),
        retractionReads: RetractionReads? = null,
        stalledByUs: Boolean = false,
    ): PoolCounters =
        runBlocking {
            val scope = CoroutineScope(SupervisorJob())
            try {
                val store = NostrSemanticsStore(index)
                val ingest = pipelineOver(store, IngestTuning(concurrency = 1, batch = 16), scope)
                ingest.start()
                val counters = PoolCounters()
                val timing = VisitTiming()
                val retraction = retractionReads?.let { RetractionAudit(it, store, bands, ingest, RefusedIds.disabled()) }
                val runner =
                    AuditRunner(
                        AuditSchedule(listOf(stream), bands, retraction),
                        bands,
                        NegentropyPager(StoreWindowIndex(store), windows, SweepState(null), NegPageTuning(), stalledByUs = { stalledByUs }),
                        retraction,
                        PoolLimits(emptyMap()),
                        VisitIntake(ingest, counters, timing, credit = {}),
                        counters,
                        timing,
                    )
                repeat(visits) { runner.runIfDue(RosterBuilder.Ask(stream, notes), url, OngoingVisit(timing.nowMs()), emptySet(), speaksNegentropy) }
                counters
            } finally {
                scope.cancel()
            }
        }

    @Test
    fun `a relay measured as not speaking negentropy is never audited, an unmeasured one is`() {
        val refused = Windows()
        val counters = audit(refused, speaksNegentropy = false)
        assertEquals(emptyList(), refused.bands.toList())
        assertEquals(1L, counters.auditsSkipped.get())

        val unmeasured = Windows()
        val bands = SyncBands(null)
        audit(unmeasured, speaksNegentropy = null, bands = bands)
        assertEquals(listOf(young), unmeasured.bands.toList())
        assertNotNull(bands.asks.verifiedAt("s", url, notes, young.id), "and a clean audit is recorded")
    }

    @Test
    fun `one visit audits one band, youngest first`() {
        val windows = Windows()
        audit(windows, visits = 3)
        assertEquals(listOf(young, old), windows.bands.toList(), "then nothing is due")
    }

    @Test
    fun `an audit whose recovered event did not reach the store verifies nothing`() {
        val failing =
            object : EventIndex by InMemoryEventIndex() {
                override suspend fun put(doc: EventDoc) = error("the engine refused the write")

                override suspend fun putAll(docs: List<EventDoc>) = error("the engine refused the write")
            }
        val bands = SyncBands(null)
        audit(Windows(recovers = PoolFixture.event(1, now - 3_600)), bands = bands, index = failing)
        assertNull(bands.asks.verifiedAt("s", url, notes, young.id))
    }

    @Test
    fun `an audit our own full queue silenced is tried again at the next visit and marks nothing against the relay`() {
        val stalled = Windows(goesSilent = true)
        val bands = SyncBands(null)
        audit(stalled, visits = 2, bands = bands, stalledByUs = true)
        assertEquals(listOf(young, young), stalled.bands.toList())
        assertFalse(bands.asks.cannotReconcile("s", url, notes, young.id))

        val silent = Windows(goesSilent = true)
        audit(silent, visits = 2)
        assertEquals(listOf(young, old), silent.bands.toList(), "a relay silent by itself owes the attempt's spacing")
    }

    @Test
    fun `an audit with a refused window verifies nothing and waits longer to try again`() {
        val bands = SyncBands(null)
        audit(Windows(refusesYoung = true), bands = bands)
        assertNull(bands.asks.verifiedAt("s", url, notes, young.id))
        val spacing = AskLedger.attemptSpacingSeconds(young.everySeconds)
        val at = System.currentTimeMillis() / 1000 + spacing + 60
        assertFalse(bands.asks.claimAudit("s", url, notes, young.everySeconds, at, young.id), "past the plain spacing, inside the longer one")
    }

    @Test
    fun `a band that cannot complete gives its turn to the older ones`() {
        val windows = Windows(refusesYoung = true)
        val bands = SyncBands(null)
        audit(windows, visits = 2, bands = bands)
        assertEquals(listOf(young, old), windows.bands.toList())
        assertNotNull(bands.asks.verifiedAt("s", url, notes, old.id))
    }

    @Test
    fun `a band that is always due does not starve the older ones`() {
        val always = young.copy(everySeconds = 0)
        val bands = SyncBands(null)
        // Run half an hour ago, so its spacing is over and it is due again.
        assertTrue(bands.asks.claimAudit("s", url, notes, 0, now - 1_800, always.id))
        val windows = Windows()
        audit(windows, stream.copy(negentropyTiers = listOf(always, old)), bands = bands)
        assertEquals(listOf(old), windows.bands.toList())
    }

    @Test
    fun `a retracting stream runs its comparison in the audit slot, and only on a relay that speaks negentropy`() {
        val compared = CopyOnWriteArrayList<Filter>()
        val reads =
            object : RetractionReads {
                override suspend fun reconcileIds(
                    url: NormalizedRelayUrl,
                    filter: Filter,
                    local: List<IdAndTime>,
                ): NegentropyIdDiff {
                    compared += filter
                    return NegentropyIdDiff(haveIds = emptyList(), needIds = emptyList(), windows = 1)
                }

                override suspend fun fetchIds(
                    url: NormalizedRelayUrl,
                    ids: List<String>,
                    onEvent: suspend (Event) -> Unit,
                ) = true
            }
        val retracting = stream.copy(deleteMissing = DeleteMissing.DRY_RUN, ownedKinds = setOf(1), negentropyTiers = emptyList(), negentropySyncThePastSeconds = 604_800)
        audit(stream = retracting, retractionReads = reads, speaksNegentropy = false)
        assertEquals(0, compared.size)

        val windows = Windows()
        audit(windows, retracting, retractionReads = reads, visits = 2)
        assertEquals(1, compared.size, "claimed on its own clock, so the next visit does not repeat it")
        assertEquals(emptyList(), windows.bands.toList(), "in place of the sweep")
    }
}
