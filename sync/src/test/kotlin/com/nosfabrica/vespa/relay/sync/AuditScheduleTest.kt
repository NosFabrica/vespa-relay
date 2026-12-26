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
import com.nosfabrica.vespa.eventstore.engine.memory.InMemoryEventIndex
import com.nosfabrica.vespa.relay.config.DeleteMissing
import com.nosfabrica.vespa.relay.config.SyncDirection
import com.nosfabrica.vespa.relay.config.SyncStream
import com.nosfabrica.vespa.relay.config.SyncTier
import com.nosfabrica.vespa.relay.ingest.IngestPipeline
import com.nosfabrica.vespa.relay.ingest.IngestTuning
import com.nosfabrica.vespa.relay.ingest.refused.RefusedIds
import com.vitorpamplona.quartz.nip01Core.relay.client.NostrClient
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.SyncCoverage
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import com.vitorpamplona.quartz.nip01Core.relay.sockets.okhttp.BasicOkHttpWebSocket
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.SupervisorJob
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/** The schedule row: work leaves `waiting` only by its clock running out, and the row agrees with the engine's gate. */
class AuditScheduleTest {
    private val a = RelayUrlNormalizer.normalize("wss://a.example")
    private val b = RelayUrlNormalizer.normalize("wss://b.example")
    private val week = 604_800L
    private val now = 1_800_000_000L

    private fun stream(
        name: String,
        period: Long? = week,
        deleteMissing: DeleteMissing = DeleteMissing.OFF,
        ownedKinds: Set<Int> = emptySet(),
        kinds: List<Int> = listOf(1),
    ) = SyncStream(
        name = name,
        dir = SyncDirection.DOWN,
        filter = Filter(kinds = kinds),
        urls = emptyList(),
        trusted = false,
        negentropySyncThePastSeconds = period,
        deleteMissing = deleteMissing,
        ownedKinds = ownedKinds,
    )

    /** A roster of url -> stream -> asks, the shape the pool hands over. */
    private fun roster(vararg entries: Pair<NormalizedRelayUrl, RosterBuilder.Ask>) =
        entries
            .groupBy({ it.first }, { it.second })
            .mapValues { (_, asks) ->
                asks.groupBy { it.stream.name }.mapValues { (_, mine) ->
                    RosterBuilder.UnitAsks(mine, mine.mapTo(mutableSetOf()) { it.filter.toJson() })
                }
            }

    private fun ask(s: SyncStream) = RosterBuilder.Ask(s, s.filter)

    /** The retraction plane, for its owned-kind projection only; never dialled. */
    private fun retractionOver(bands: SyncBands): RetractionAudit {
        val scope = CoroutineScope(SupervisorJob())
        val store = NostrSemanticsStore(InMemoryEventIndex())
        return RetractionAudit(
            reads = ClientRetractionReads(NostrClient(BasicOkHttpWebSocket.Builder { okhttp3.OkHttpClient() }, scope)),
            store = store,
            bands = bands,
            ingest = IngestPipeline(store, IngestTuning(concurrency = 1, batch = 1), null, null, scope, "router", null, null),
            refusedIds = RefusedIds.disabled(),
        )
    }

    /**
     * THE ROW MUST READ THE KEY THE POOL WRITES.
     *
     * Coverage is keyed by `(stream, filter-json, relay)`. The re-fetch row used
     * to look it up under the BAND'S WINDOWED filter while `catchUpBand` records
     * under the stream's own — so every lookup missed and every re-fetch row on
     * every banded stream reported `neverRun`, including asks whose coverage was
     * sitting right there. On staging that read as "no re-fetch has ever
     * completed on any stream", which was not true and was alarming enough to
     * chase. A status page that asks a different question than the writer
     * answered reports a catastrophe it invented.
     */
    @Test
    fun `a banded re-fetch row sees coverage the pool actually recorded`() {
        val month = 30L * 86_400
        val tiers = listOf(SyncTier(maxAgeSeconds = month, everySeconds = week), SyncTier(maxAgeSeconds = null, everySeconds = week))
        val s =
            stream("content").copy(
                negentropySyncThePastSeconds = null,
                refetchTiers = tiers,
            )
        val bands = SyncBands(null, perStream = tiers.associate { SyncTier.keyFor(s.name, tiers, it) to it.everySeconds })
        // REAL CLOCK for the band data, not this class's fixed `now`, which is in
        // the future: quartz refuses to band an implausible timestamp and the
        // record is a silent no-op, so the row then reports exactly the bug this
        // test exists to catch and passes for the wrong reason.
        val walked = System.currentTimeMillis() / 1000
        bands.record(
            SyncTier.keyFor(s.name, tiers, tiers[0]),
            a,
            s.filter,
            walked - month,
            walked,
            paged = true,
            observedByKind = s.filter.kinds!!.associateWith { SyncCoverage.Span(walked - month, walked) },
        )

        val rows = AuditSchedule(listOf(s), bands, null).rows(roster(a to ask(s)), walked)
        val recent = rows["content"]!!.first { it.job.contains("tier:$month") }

        assertEquals(0, recent.neverRun, "the pass the pool recorded must be visible to the row that reports it")
        assertEquals(1, recent.waiting + recent.due, "and the ask counted as scheduled, not as never run")

        // The other band genuinely has nothing, and must still say so.
        val tail = rows["content"]!!.first { it.job.contains("tier:all") }
        assertEquals(1, tail.neverRun, "a band with no pass behind it is still neverRun")
    }

    /**
     * THE THIRD STATE. A relay that will not open a NEG-OPEN for this ask cannot be swept at
     * all — the band is neither verified nor outstanding. Counted as `neverRun` it reads as a
     * backlog waiting for a visit, and no visit of it can ever succeed, so the number never
     * falls and the stream looks like it is failing to keep up with work that does not exist.
     */
    @Test
    fun `a band no sweep can walk is counted apart from one still waiting for its first`() {
        val bands = SyncBands(null)
        val s = stream("content")
        val schedule = AuditSchedule(listOf(s), bands, retraction = null)
        // REAL CLOCK: this class's `now` is in the future, and a verdict stamped there would
        // read as lapsed the moment it is asked about.
        val at = System.currentTimeMillis() / 1000

        repeat(AskLedger.STRIKES_BEFORE_IMPOSSIBLE) { bands.asks.noteCannotReconcile(s.name, a, s.filter, "", "no NEG-OPEN", at) }

        val row = schedule.rows(roster(a to ask(s), b to ask(s)), at)["content"]!!.single { it.job == VisitPool.POOL_NEGENTROPY }
        assertEquals(1, row.cannotRun, "the band negentropy cannot walk must say so")
        assertEquals(1, row.neverRun, "only the other relay is genuinely waiting for a first pass")
        assertEquals(0, row.due, "an impossible band is never due; a visit would spend a slot to fail")
    }

    @Test
    fun `one refusal is not a verdict, and a reconciled window takes it back`() {
        val bands = SyncBands(null)
        val s = stream("content")
        val schedule = AuditSchedule(listOf(s), bands, retraction = null)
        val at = System.currentTimeMillis() / 1000

        // `UNAVAILABLE` is also what a failed dial looks like, so a run of them is the evidence.
        repeat(AskLedger.STRIKES_BEFORE_IMPOSSIBLE - 1) { bands.asks.noteCannotReconcile(s.name, a, s.filter, "", "silent", at) }
        assertEquals(
            0,
            schedule.rows(roster(a to ask(s)), at)["content"]!!.single { it.job == VisitPool.POOL_NEGENTROPY }.cannotRun,
            "gave up on ${AskLedger.STRIKES_BEFORE_IMPOSSIBLE - 1} refusal(s)",
        )

        bands.asks.noteCannotReconcile(s.name, a, s.filter, "", "silent", at)
        assertEquals(1, schedule.rows(roster(a to ask(s)), at)["content"]!!.single { it.job == VisitPool.POOL_NEGENTROPY }.cannotRun)

        bands.asks.clearCannotReconcile(s.name, a, s.filter, "")
        val back = schedule.rows(roster(a to ask(s)), at)["content"]!!.single { it.job == VisitPool.POOL_NEGENTROPY }
        assertEquals(0, back.cannotRun, "a band that reconciled is ordinary work again")
        assertEquals(1, back.neverRun)
    }

    @Test
    fun `the verdict lapses so a relay that gains NIP-77 is swept again`() {
        val bands = SyncBands(null)
        val s = stream("content")
        val schedule = AuditSchedule(listOf(s), bands, retraction = null)
        val at = System.currentTimeMillis() / 1000
        repeat(AskLedger.STRIKES_BEFORE_IMPOSSIBLE) { bands.asks.noteCannotReconcile(s.name, a, s.filter, "", "silent", at) }

        val justInside = schedule.rows(roster(a to ask(s)), at + AskLedger.CANNOT_RECONCILE_TTL_SECONDS - 1)
        assertEquals(1, justInside["content"]!!.single { it.job == VisitPool.POOL_NEGENTROPY }.cannotRun)

        val lapsed = schedule.rows(roster(a to ask(s)), at + AskLedger.CANNOT_RECONCILE_TTL_SECONDS)
        val row = lapsed["content"]!!.single { it.job == VisitPool.POOL_NEGENTROPY }
        assertEquals(0, row.cannotRun, "the verdict never expires, so a relay that gains NIP-77 is never asked again")
        assertEquals(1, row.neverRun, "and it goes back to being ordinary outstanding work")
    }

    @Test
    fun `an ask never audited is due, and counted apart from one whose period elapsed`() {
        val bands = SyncBands(null)
        val s = stream("content")
        val schedule = AuditSchedule(listOf(s), bands, retraction = null)

        val rows = schedule.rows(roster(a to ask(s), b to ask(s)), now)
        val row = rows["content"]!!.single { it.job == VisitPool.POOL_NEGENTROPY }
        assertEquals(week, row.everySec)
        assertEquals(2, row.neverRun, "nothing has been verified, so both are first passes")
        assertEquals(0, row.due)
        assertEquals(0, row.waiting)
        assertEquals(null, row.nextInSec, "nothing is counting down — everything is due now")

        // The engine's own gate agrees, which is what makes the row a certificate.
        assertTrue(schedule.isDue(ask(s), a, week, now))
    }

    @Test
    fun `a verified ask waits out its period, then comes due`() {
        val bands = SyncBands(null)
        val s = stream("content")
        val schedule = AuditSchedule(listOf(s), bands, retraction = null)
        bands.record(s.name, a, s.filter, null, null, paged = false, reconciledThrough = now - week / 2)
        bands.record(s.name, b, s.filter, null, null, paged = false, reconciledThrough = now - week)

        val row = schedule.rows(roster(a to ask(s), b to ask(s)), now)["content"]!!.single { it.job == VisitPool.POOL_NEGENTROPY }
        assertEquals(0, row.neverRun)
        assertEquals(1, row.due, "the one whose week ran out")
        assertEquals(1, row.waiting, "and the one still inside it")
        assertEquals(week / 2, row.nextInSec, "the countdown is to the SOONEST of the waiting, not an average")

        assertTrue(schedule.isDue(ask(s), b, week, now), "the elapsed one runs")
        assertFalse(schedule.isDue(ask(s), a, week, now), "the other does not, and that is the claim")
    }

    @Test
    fun `a deleteMissing stream is scheduled on the clock its comparison actually stamps`() {
        val bands = SyncBands(null)
        val s = stream("scores", deleteMissing = DeleteMissing.ON, ownedKinds = setOf(30382), kinds = listOf(30382, 10002))
        val schedule = AuditSchedule(listOf(s), bands, retractionOver(bands))

        // The owned projection is the only filter the comparison records.
        val owned = s.filter.copy(kinds = listOf(30382))
        bands.record(s.name, a, owned, null, null, paged = false, reconciledThrough = now)

        val row = schedule.rows(roster(a to ask(s)), now)["scores"]!!.single { it.job == VisitPool.POOL_NEGENTROPY }
        assertEquals(0, row.due, "it was just verified — read on the full filter this said 1 forever")
        assertEquals(0, row.neverRun)
        assertEquals(1, row.waiting)
        assertEquals(week, row.nextInSec)
        assertFalse(schedule.isDue(ask(s), a, week, now), "and the engine will not run it either")
    }

    @Test
    fun `an ask the stream owns no kind of is scheduled by nothing, not due forever`() {
        val bands = SyncBands(null)
        val s = stream("scores", deleteMissing = DeleteMissing.ON, ownedKinds = setOf(30382), kinds = listOf(10002))
        val schedule = AuditSchedule(listOf(s), bands, retractionOver(bands))

        val row = schedule.rows(roster(a to ask(s)), now)["scores"]!!.single { it.job == VisitPool.POOL_NEGENTROPY }
        assertEquals(0, row.due)
        assertEquals(0, row.neverRun)
        assertEquals(0, row.waiting)
        assertEquals(AuditClock.NOT_SCHEDULED, schedule.clockFor(ask(s), a, week))
        assertFalse(schedule.isDue(ask(s), a, week, now))

        // Also with no retraction plane at all.
        val blind = AuditSchedule(listOf(s), bands, retraction = null)
        assertEquals(AuditClock.NOT_SCHEDULED, blind.clockFor(ask(s), a, week))
    }

    @Test
    fun `a stream that schedules neither re-read gets no rows at all`() {
        // A row of zeroes would claim a schedule exists.
        val s = stream("forward", period = null)
        val rows = AuditSchedule(listOf(s), SyncBands(null), retraction = null).rows(roster(a to ask(s)), now)
        assertEquals(emptyList(), rows["forward"])
    }

    @Test
    fun `a stream riding nothing still gets its row, at zero`() {
        // A missing row would say the stream does not audit.
        val s = stream("content")
        val rows = AuditSchedule(listOf(s), SyncBands(null), retraction = null).rows(emptyMap(), now)
        val row = rows["content"]!!.single()
        assertEquals(VisitPool.POOL_NEGENTROPY, row.job)
        assertEquals(0, row.due)
        assertEquals(0, row.neverRun)
        assertEquals(0, row.waiting)
        assertEquals(null, row.nextInSec)
    }

    @Test
    fun `the three states partition the asks, whatever the mix`() {
        val bands = SyncBands(null)
        val s = stream("content")
        val schedule = AuditSchedule(listOf(s), bands, retraction = null)
        bands.record(s.name, a, s.filter, null, null, paged = false, reconciledThrough = now - week)
        val row = schedule.rows(roster(a to ask(s), b to ask(s)), now)["content"]!!.single()
        assertEquals(2, row.due + row.neverRun + row.waiting, "one verified-and-elapsed, one never run")
    }
}
