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
package com.nosfabrica.vespa.relay.monitor

import com.nosfabrica.vespa.relay.config.MonitorConfig
import com.nosfabrica.vespa.relay.fold.FoldReading
import com.nosfabrica.vespa.relay.fold.RelayAliases
import com.nosfabrica.vespa.relay.fold.ServerIndex
import com.nosfabrica.vespa.relay.peers.RelayVerdictRecord
import com.nosfabrica.vespa.relay.peers.Sockets
import com.nosfabrica.vespa.relay.peers.Verdict
import com.nosfabrica.vespa.relay.progress.Processors
import com.nosfabrica.vespa.relay.util.nowSeconds
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import java.util.concurrent.atomic.AtomicInteger

/**
 * The fitness certificate: one measured verdict per url, written as a NIP-32 label a stream can
 * select on. `prime` is a composite: reachable, answering, canonical, consistent, pageable,
 * compliant and readable by us. NIP-11 never decides anything; it is published beside the verdict.
 */
internal class FitnessPass(
    private val record: RelayVerdictRecord,
    /** The small-target ladder; [FITNESS_TARGET] events say "answers and pages" well enough. */
    private val probe: AliasProbe,
    private val negOpen: NegOpen,
    override val progress: Processors.Handle,
    /** The fold's standing verdicts over these candidates, off the batch's one read; never earned here. */
    private val foldedAway: (RelayVerdictRecord.Verdicts, List<NormalizedRelayUrl>) -> Map<NormalizedRelayUrl, NormalizedRelayUrl> =
        { held, urls -> FoldReading.foldsAmong(held, urls) },
    /** The urls the monitor knows, so a fast-lane batch sees the other urls on each candidate's server. */
    private val world: () -> ServerIndex = { ServerIndex.EMPTY },
    /** The relay's NIP-11 document. Null publishes the same verdicts with fewer facts. */
    private val document: RelayDocument? = null,
    private val route: DialRoute = DialRoute(),
    /** The monitor's one dial gate, shared with every other pass. */
    private val gate: DialGate = DialGate(MonitorConfig.DEFAULT_DIAL_CONCURRENCY),
    private val limits: WriteLimits = WriteLimits(),
    /** One sweep's period: how long a deferred url backs off, and the unit a deferring `prime` ages in. */
    private val sweepMs: Long = AliasMonitor.DEFAULT_INTERVAL_MS,
    /** How often the scheduler replays [flushPending], which the log lines promise. */
    private val retryMs: Long = AliasMonitor.DEFAULT_RETRY_MS,
    /** The socket refcount; without one every dial leaves a websocket behind. */
    private val sockets: Sockets = Sockets.NONE,
    /** How many dials are judged and written at a time, the least a guard's shares are taken over in a long pass. */
    private val sliceDials: Int = SLICE_DIALS,
    /** The relays the stability gate just waited out, which it leaves here. */
    private val silentWalks: SilentWalks = SilentWalks(),
) : AliasMonitor.Pass {
    private val dials = FitnessDial(probe, FitnessGrades(), progress, document, route, negOpen, sockets)

    private val writes = FitnessWrites(record, progress, route.tor, limits)

    private val backoff = DeferralBackoff(sweepMs)

    private val reports = FitnessReport(progress, writes, negOpen.deadlineMs, retryMs)

    /** Of [urls], those a dial within the last sweep got no grade from; the fast lane leaves them out before any pass dials. */
    fun leftToSweep(urls: Collection<NormalizedRelayUrl>): Set<NormalizedRelayUrl> = backoff.leftToSweep(urls)

    /**
     * Replay the writes the store did not take, under the same limits as a batch's own, dropping any
     * the record has since overtaken. Returns how many landed. Never runs beside [measure].
     */
    override suspend fun flushPending(): Int = writes.flush()

    /** The urls the guards kept a verdict from, those of slices never dialled, and once each the relays that went quiet. */
    private val owed = LinkedHashSet<NormalizedRelayUrl>()

    override fun owed(): Set<NormalizedRelayUrl> = owed.toSet()

    /** Measure [candidates] and write a verdict for each. Returns how many events the dials were served. */
    override suspend fun measure(
        kind: RunKind,
        candidates: List<NormalizedRelayUrl>,
    ): Int {
        val walked = silentWalks.take()
        if (candidates.isEmpty()) return 0
        val label = kind.label
        val sweep = kind == RunKind.SWEEP
        if (sweep) {
            // A url the sweep no longer names is not ours to grade; its queued write would land as a claim about it.
            val named = candidates.toHashSet()
            writes.retainOnly(named)
            backoff.retainOnly(named)
            owed.retainAll(named)
        }
        progress.begin("measuring fitness")
        val startedMs = System.currentTimeMillis()
        try {
            // The other urls on each candidate's server, read with it: a fast-lane batch holds only what is new.
            val mates = world().matesOf(candidates)
            // After the passes before this one wrote; without the standing folds an alias would be graded as its own relay.
            val held = readStanding("fitness", label) { record.load(candidates + mates) }
            val free = freeRefusals(held, candidates, foldedAway(held, candidates))
            val graded = candidates.filter { it !in free }
            // A url the fold has not decided waits behind its server's stand-in: grading it too would
            // put one server on the roster once per path.
            val heldBack = FoldReading.heldAmong(held, graded, mates)
            val backingOff = backoff.backingOff(graded.filter { it !in heldBack })
            val toDial = graded.filter { it !in heldBack && it !in backingOff }
            // Only on a server some url of which answered HTTP last time: one down there is down at every path.
            val answering = answeringServers(held)
            val toCheck = heldBack.keys.filterTo(HashSet()) { RelayAliases.authorityOf(it.url) in answering }
            // The free refusals are outside this count: they cost no socket.
            progress.measuring(toDial.size + toCheck.size, Processors.UNIT_URL)
            // A week back, so "events above the anchor" can only mean "ignored the cursor".
            val anchor = RelayConsistency.settledAnchor(nowSeconds())
            val slices = FitnessSlices.of(candidates, free, heldBack, backingOff, toDial, toCheck, sliceDials) { route.tor?.routes(it) == true }
            val run = Run(kind, held, anchor, walked.filterKeys(backoff::knownSilent))
            run.dialAll(slices)
            run.report(candidates, startedMs)
            return run.dialled.sumOf { it.batch.downloaded }
        } finally {
            progress.finish()
        }
    }

    /** One [measure]: its slices dialled one behind another through the one gate, each judged once its own dials are in and written behind the others. */
    private inner class Run(
        private val kind: RunKind,
        private val held: RelayVerdictRecord.Verdicts,
        private val anchor: Long,
        /** Silences the gate's walk proved moments ago, which no dial of this run waits out again. */
        private val walked: Map<NormalizedRelayUrl, SilentWalks.Word>,
    ) {
        /** What the guards let through of one slice, and what its writes need. */
        private inner class Believed(
            val outcomes: Map<NormalizedRelayUrl, FitnessOutcome>,
            val waiting: Map<NormalizedRelayUrl, NormalizedRelayUrl>,
            val stale: Set<NormalizedRelayUrl>,
            val missedOnce: Set<NormalizedRelayUrl>,
        )

        /** One slice judged: what the guards let through and how its writes went, or nothing where they refused it. */
        inner class Judged(
            val slice: FitnessSlice,
            val batch: FitnessBatch,
            val outcomes: Map<NormalizedRelayUrl, FitnessOutcome> = emptyMap(),
            val written: FitnessWrites.Written? = null,
            val missedOnce: Set<NormalizedRelayUrl> = emptySet(),
        )

        /** Every slice dialled, in the order they were written. */
        val dialled = ArrayList<Judged>()

        /** One site's share is of the whole run, not of each slice. */
        private val sites = SiteBudget(probe::deadlineMs)

        /** One slice is judged at a time: the backoff and [owed] are each one writer's. */
        private val judging = Mutex()

        /** One slice is written at a time, apart from [judging]: a slow store must not hold up the dials or the guards. */
        private val writing = Mutex()

        /** Slices in a row our own network failed. */
        private var failingInARow = 0

        /** When the store last stopped answering a slice's writes: the slices after it queue theirs for [retryMs] rather than each wait it out. */
        private var storeStoppedAtMs: Long? = null

        /** Slices whose dials are out, and whether more will follow; the row's position is the writes' only once neither. */
        private val out = AtomicInteger()

        @Volatile
        private var allOut = false

        /** Dial and judge [slices]; after [FAILING_IN_A_ROW] our network failed, the rest are owed instead, since an outage spoils every dial made in it. */
        suspend fun dialAll(slices: List<FitnessSlice>) =
            coroutineScope {
                for ((i, slice) in slices.withIndex()) {
                    if (judging.withLock { failingInARow >= FAILING_IN_A_ROW }) {
                        val left = slices.drop(i)
                        System.err.println("monitor: fitness [${kind.label}] — our own side is failing: ${left.sumOf { it.dials }} dial(s) not made, and left for a redial")
                        judging.withLock { left.forEach { owed += it.urls } }
                        break
                    }
                    out.incrementAndGet()
                    if (i == slices.lastIndex) allOut = true
                    val nearlyDone = CompletableDeferred<Unit>()
                    launch {
                        val batch = dial(slice, nearlyDone)
                        val believed = judging.withLock { judge(slice, batch) }
                        writing.withLock { dialled += write(slice, batch, believed, position = out.decrementAndGet() == 0 && allOut) }
                    }
                    // The next slice fills the permits this one's stragglers leave; the Tor one's few permits are its own.
                    if (!slice.overTor) nearlyDone.await()
                }
            }

        private suspend fun dial(
            slice: FitnessSlice,
            nearlyDone: CompletableDeferred<Unit>,
        ): FitnessBatch {
            val slots = (slice.toDial + slice.toCheck).map { DialSlot(it, held = it in slice.toCheck) }
            val left = AtomicInteger(slots.size)
            if (slots.size <= gate.clearnetPermits) nearlyDone.complete(Unit)
            // The documents are joined here, after the dials gave their permits back.
            coroutineScope {
                val documents = this
                dialEach(
                    slots.map { it.url },
                    gate,
                    probe::deadlineMs,
                    progress,
                    // A held url writes nothing when cut, so it is outside the batch guard's count.
                    cut = { i, _ -> if (!slots[i].held) slots[i].cut() },
                    before = { i, url -> slots[i].held || (dials.preProbe(url, slots[i]) && !takeWalked(url, slots[i], documents)) },
                    // A held url is asked only where its server answered.
                    heard = { i -> slots[i].held || slots[i].result.heard() },
                    setAside = { i -> if (!slots[i].held) slots[i].result = DialResult.Deferred(Deferral.SITE_SPENT) },
                    sites = sites,
                    done = { if (left.decrementAndGet() == gate.clearnetPermits) nearlyDone.complete(Unit) },
                ) { i, url ->
                    val slot = slots[i]
                    if (slot.held) dials.checkHeld(url, anchor, slot) else dials.measureOne(url, anchor, slot, documents)
                }
            }
            return FitnessBatch(slice.free, slots, slice.backingOff)
        }

        /** Whether the gate's walk settled [url], filed on [slot]. */
        private suspend fun takeWalked(
            url: NormalizedRelayUrl,
            slot: DialSlot,
            documents: CoroutineScope,
        ): Boolean {
            dials.takeWalked(url, walked[url] ?: return false, slot, documents)
            return true
        }

        /** The guards over one slice's dials; null where they refused it whole. */
        private fun judge(
            slice: FitnessSlice,
            batch: FitnessBatch,
        ): Believed? {
            val label = kind.label
            val toDial = slice.toDial
            val vouched = answeredAsBefore(label, toDial, held, batch, route.tor)
            val refused = !vouched && refusesToPublish(label, toDial, batch)
            if (refused) {
                // It still heard some relays ask us to come back later.
                backoff.backOff(batch, ourSide = true)
                failingInARow++
                owed += slice.urls
                return null
            }
            backoff.noteUnanswered(batch)
            val stale = if (kind == RunKind.SWEEP) backoff.staleWhileDeferring(held, batch.deferring()) else emptySet()
            val tlsDead = if (vouched) emptySet() else withheldTlsDead(label, toDial, batch.earned, route.tor)
            val trusted = batch.earned - tlsDead
            val unspoken = withheldUnspoken(label, toDial, trusted, batch, route.tor, clearnetVouched = vouched)
            val believed = trusted - unspoken
            backoff.backOff(batch, ourSide = unspoken.isNotEmpty())
            if (unspoken.isEmpty()) backoff.noteSilent(batch)
            // Last, so the guards count a relay found gone whether or not it is called so yet.
            val missedOnce = backoff.firstMisses(held, believed)
            val spoken = believed - missedOnce
            // Tor failing says nothing of the clearnet the slices after it dial, and a bad truststore spoils only the TLS verdicts.
            failingInARow = if (unspoken.any { route.tor?.routes(it) != true }) failingInARow + 1 else 0
            owed -= slice.urls
            owed += tlsDead
            // A dark network is our own side failing too, so the slice's silences are as much ours as its withheld verdicts.
            if (unspoken.isNotEmpty()) owed += unspoken + batch.unheard()
            // Once each: a drop of ours too short for the guards is over by the redial, and a relay still quiet then waits for the sweep.
            if (kind != RunKind.REDIAL) owed += missedOnce + batch.unheard().filter { held.fitness[it]?.value in ANSWERED_GRADES }
            // After the guards, so a held url inherits only the proof that survived them.
            val outcomes = spoken + inheritedSocketProof(slice.heldBack, spoken)
            // A held path graded here no longer waits; every other one still does.
            val waiting = slice.heldBack.filterKeys { it !in outcomes }
            return Believed(outcomes, waiting, stale, missedOnce)
        }

        /** One judged slice's writes, only queued while the store has just stopped answering this run's. */
        private suspend fun write(
            slice: FitnessSlice,
            batch: FitnessBatch,
            believed: Believed?,
            position: Boolean,
        ): Judged {
            if (believed == null) return Judged(slice, batch)
            val queueOnly = storeStoppedAtMs?.let { System.currentTimeMillis() - it < retryMs } == true
            val written = writes.write(kind.label, held, believed.waiting, believed.stale, believed.outcomes, batch.readings, position, queueOnly)
            if (!queueOnly) storeStoppedAtMs = written.tally.stoppedBy?.let { System.currentTimeMillis() }
            return Judged(slice, batch, believed.outcomes, written, believed.missedOnce)
        }

        /** The run's one report, over every slice the guards let through, or over them all where they let none. */
        fun report(
            candidates: List<NormalizedRelayUrl>,
            startedMs: Long,
        ) {
            val passed = dialled.filter { it.written != null }
            val outcomes = passed.flatMap { it.outcomes.entries }.associate { it.key to it.value }
            val written = passed.mapNotNull { it.written }.reduceOrNull(FitnessWrites.Written::plus)
            if (kind == RunKind.SWEEP && written != null) {
                // Over a sweep only: a fast-lane batch is a handful of urls, not the roster.
                val prime =
                    candidates.filterTo(HashSet()) { url ->
                        outcomes[url]?.let { it.verdict == Verdict.PRIME } ?: (url !in written.withdrawn && held.fitness[url]?.value == Verdict.PRIME.value)
                    }
                progress.sharedHosts(PrimeCensus.of(prime, held))
            }
            val batch = FitnessBatch.of(passed.ifEmpty { dialled }.map { it.batch })
            reports.report(kind.label, candidates.size, startedMs, batch, outcomes, written, passed.flatMapTo(HashSet()) { it.missedOnce }, owed.size)
        }
    }

    /**
     * The servers, by [RelayAliases.authorityOf], with a url whose standing grade says the server
     * answered HTTP: it spoke NIP-01, or refused the websocket upgrade in so many words.
     */
    private fun answeringServers(held: RelayVerdictRecord.Verdicts): Set<String> =
        held.fitness.entries
            .filter { (_, grade) -> grade.value in ANSWERED_GRADES || (grade.value == Verdict.DEAD.value && grade.evidence?.startsWith(Silence.UPGRADE.reason) == true) }
            .mapTo(HashSet()) { RelayAliases.authorityOf(it.key.url) }

    companion object {
        /** Events per fitness ask; the pass dials the whole corpus, so the target is its cost. */
        const val FITNESS_TARGET = 20

        /** A few minutes of a production sweep, and enough known relays in each for the guards to judge it by. */
        const val SLICE_DIALS = 1_000

        /** Slices in a row the guards refused, or found our network dark in, before a run stops dialling. */
        const val FAILING_IN_A_ROW = 2

        /** Grades a server earns only by answering a REQ or refusing one, whatever else they say. */
        val ANSWERED_GRADES =
            setOf(Verdict.PRIME, Verdict.RESTRICTED, Verdict.AUTH_REFUSED, Verdict.NONCOMPLIANT, Verdict.UNPAGEABLE).mapTo(HashSet()) { it.value }
    }
}
