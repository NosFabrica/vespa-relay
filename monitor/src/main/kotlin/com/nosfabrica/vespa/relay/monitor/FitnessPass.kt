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
import kotlinx.coroutines.coroutineScope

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

    /** Measure [candidates] and write a verdict for each. Returns how many events the dials were served. */
    override suspend fun measure(
        kind: RunKind,
        candidates: List<NormalizedRelayUrl>,
    ): Int {
        if (candidates.isEmpty()) return 0
        val label = kind.label
        val sweep = kind == RunKind.SWEEP
        if (sweep) {
            // A url the sweep no longer names is not ours to grade; its queued write would land as a claim about it.
            val named = candidates.toHashSet()
            writes.retainOnly(named)
            backoff.retainOnly(named)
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
            val slots = (toDial + toCheck).map { DialSlot(it, held = it in toCheck) }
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
                    before = { i, url -> slots[i].held || dials.preProbe(url, slots[i]) },
                    // A held url is asked only where its server answered.
                    heard = { i -> slots[i].held || slots[i].result.heard() },
                    setAside = { i -> if (!slots[i].held) slots[i].result = DialResult.Deferred(Deferral.SITE_SPENT) },
                ) { i, url ->
                    val slot = slots[i]
                    if (slot.held) dials.checkHeld(url, anchor, slot) else dials.measureOne(url, anchor, slot, documents)
                }
            }
            val batch = FitnessBatch(free, slots, backingOff)
            // Before the guard: a refused batch still heard each relay ask us to come back later.
            backoff.backOff(batch)

            val vouched = answeredAsBefore(label, toDial, held, batch, route.tor)
            if (!vouched && refusesToPublish(label, toDial, batch)) {
                reports.report(label, candidates.size, startedMs, batch, emptyMap(), written = null)
                return batch.downloaded
            }
            backoff.noteUnanswered(batch)
            val stale = if (sweep) backoff.staleWhileDeferring(held, batch.deferring()) else emptySet()
            val trusted = if (vouched) batch.earned else batch.earned - withheldTlsDead(label, toDial, batch.earned, route.tor)
            val believed = trusted - withheldUnspoken(label, toDial, trusted, batch, route.tor, clearnetVouched = vouched)
            // Last, so the guards count a relay found gone whether or not it is called so yet.
            val missedOnce = backoff.firstMisses(held, believed)
            val spoken = believed - missedOnce
            // After the guards, so a held url inherits only the proof that survived them.
            val outcomes = spoken + inheritedSocketProof(heldBack, spoken)
            // A held path graded here no longer waits; every other one still does.
            val waiting = heldBack.filterKeys { it !in outcomes }
            val written = writes.write(label, held, waiting, stale, outcomes, batch.readings)
            if (sweep) {
                // Over a sweep only: a fast-lane batch is a handful of urls, not the roster.
                val prime =
                    candidates.filterTo(HashSet()) { url ->
                        outcomes[url]?.let { it.verdict == Verdict.PRIME } ?: (url !in written.withdrawn && held.fitness[url]?.value == Verdict.PRIME.value)
                    }
                progress.sharedHosts(PrimeCensus.of(prime, held))
            }
            reports.report(label, candidates.size, startedMs, batch, outcomes, written, missedOnce)
            return batch.downloaded
        } finally {
            progress.finish()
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

        /** Grades a server earns only by answering a REQ or refusing one, whatever else they say. */
        val ANSWERED_GRADES =
            setOf(Verdict.PRIME, Verdict.RESTRICTED, Verdict.AUTH_REFUSED, Verdict.NONCOMPLIANT, Verdict.UNPAGEABLE).mapTo(HashSet()) { it.value }
    }
}
