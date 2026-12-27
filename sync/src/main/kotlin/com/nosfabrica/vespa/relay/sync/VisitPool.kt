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

import com.nosfabrica.vespa.relay.config.RouterConfig
import com.nosfabrica.vespa.relay.config.SyncDirection
import com.nosfabrica.vespa.relay.config.SyncStream
import com.nosfabrica.vespa.relay.ingest.IngestPipeline
import com.nosfabrica.vespa.relay.peers.PeerClient
import com.nosfabrica.vespa.relay.peers.Sockets
import com.nosfabrica.vespa.relay.progress.Processors
import com.nosfabrica.vespa.relay.status.InFlight
import com.nosfabrica.vespa.relay.status.RelayStatusReport
import com.nosfabrica.vespa.relay.status.StreamPhases
import com.nosfabrica.vespa.relay.sync.heal.Healer
import com.nosfabrica.vespa.relay.util.repeatEvery
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong

/**
 * The sync plane: a rotating queue of (relay, stream) units worked by a fixed set of workers.
 * A worker takes a unit, dials the relay, runs that stream's jobs in order (catch-up, audit
 * where due, heal drain, tail), and the unit re-enters the queue on a revisit delay.
 */
internal class VisitPool(
    private val asks: RelayAsks,
    private val bands: SyncBands,
    private val ingest: IngestPipeline,
    private val pager: NegentropyPager,
    private val healer: Healer,
    /** The deleteMissing comparison, run in a retracting stream's audit slot; null for the probes. */
    private val retraction: RetractionAudit? = null,
    private val sockets: Sockets,
    private val scope: CoroutineScope,
    /** Decides what to sync; the pool asks it to [RosterSource.rebuild] on the roster clock. */
    rosterBuilder: RosterSource,
    /** The visit-mode streams: every relaySource entry a kind-30166 verdict source. */
    private val streams: List<SyncStream>,
    private val progress: Processors.Handle,
    /** The streams' rows in the progress document; null for the probes. */
    private val phases: StreamPhases? = null,
    /** Worker count, the sum of the streams' dial widths. */
    private val workers: Int = DEFAULT_VISIT_CONCURRENCY,
    /** Per-stream caps on each of the pool's jobs; uncapped by default. */
    private val limits: PoolLimits = PoolLimits(emptyMap()),
    private val timing: VisitTiming = VisitTiming(),
    /** Which relays may have a socket over Tor now. */
    private val torSlots: TorSlots = TorSlots(),
    /** Whether a tailed relay's socket is up, and how to dial it again. */
    links: RelayLinks = RelayLinks.UP,
) {
    /** When each stream's audits and re-fetches come due. */
    private val schedule = AuditSchedule(streams, bands, retraction)

    private val feed = RosterFeed(rosterBuilder, streams)

    /**
     * The unit of work: one stream's asks against one relay. Two streams on one relay touch
     * disjoint bands and may run concurrently; one stream's jobs on a relay are serialised.
     */
    internal data class VisitKey(
        val url: NormalizedRelayUrl,
        val stream: String,
    )

    /** Offers, collisions and revisit timers. */
    private val queue = VisitQueue<VisitKey>(scope)

    /** The visits in progress, by unit; [status] reads them. */
    private val ongoing = ConcurrentHashMap<VisitKey, OngoingVisit>()

    /** The pool's running totals. */
    private val counters = PoolCounters()

    /** Why visits end early, counted by reason. */
    private val aborts = VisitAborts()

    /** Set when a stream's phase row is stale; the flush loop clears it. */
    private val phasesDirty = AtomicBoolean(false)

    private fun phasesChanged() {
        phasesDirty.set(true)
    }

    /** The live tails and the yields that rank them. */
    private val tails =
        TailBook(
            reads = asks.reads,
            sockets = sockets,
            limits = limits,
            torSlots = torSlots,
            widths = asks.widths,
            ingest = ingest,
            queue = queue,
            unreadable = { key, ask -> bands.asks.unreadable(key.stream, key.url, ask.filter) != null },
            roster = { feed.current },
            onArrived = { counters.poolReceived.incrementAndGet() },
            onChange = ::phasesChanged,
            nowMs = timing.nowMs,
        )

    private val redial =
        TailRedial(
            links = links,
            tailed = { tails.open().keys.mapTo(HashSet()) { it.url } },
            visit = { url -> tails.open().keys.forEach { if (it.url == url) queue.offer(it) } },
            nowMs = timing.nowMs,
        )

    private val intake = VisitIntake(ingest, counters, timing, credit = tails::credit)

    private val catchUp = CatchUp(asks, StallPager(asks.reads, ingest, counters, timing), bands, intake, limits, timing)

    private val audits = AuditRunner(schedule, bands, pager, retraction, limits, intake, counters, timing)

    /** The pool as the status page reads it. */
    private val status =
        PoolStatus(
            streams = streams,
            bands = bands,
            limits = limits,
            widths = asks.widths,
            waivers = asks.waivers,
            schedule = schedule,
            retraction = retraction,
            queue = queue,
            tails = tails,
            redial = redial,
            ongoing = ongoing,
            aborts = aborts,
            counters = counters,
            phases = phases,
            roster = { feed.current },
        )

    /** Where a unit's next visit starts, after one cut short; absent starts at the first ask. */
    private val resumeAt = ConcurrentHashMap<VisitKey, Int>()

    /** Units turned away before dialling: they retry after [VisitTiming.turnedAwayRetryMs], not a revisit's wait. */
    private val turnedAway = ConcurrentHashMap.newKeySet<VisitKey>()

    /** Every (relay, stream) unit on the roster, for the status page's per-relay table. */
    internal fun primeUnits(): List<RelayStatusReport.PrimeUnit> = status.primeUnits()

    internal fun primeUnitsFor(
        author: String,
        relays: Set<NormalizedRelayUrl>,
        kinds: Set<Int>,
    ): List<RelayStatusReport.PrimeUnit> = status.primeUnitsFor(author, relays, kinds)

    /** Every open tail subscription, quietest first. */
    internal fun livePool(): InFlight = status.livePool()

    /** The visits serving [stream] right now, as its in-flight rows publish them. */
    internal fun inFlightFor(stream: String): InFlight = status.inFlightFor(stream)

    fun start() {
        if (streams.isEmpty()) return
        warnOnSocketBudget(streams)
        progress.phase("rotating")
        progress.counts { status.counts() }
        status.registerPhases()
        status.flushPhases()
        scope.launch { feed.run(::applyRoster) }
        scope.launch {
            repeatEvery(PHASE_FLUSH_MS, "phase flush") { if (phasesDirty.getAndSet(false)) status.flushPhases() }
        }
        scope.launch { repeatEvery(TAIL_ADVANCE_MS, "tail advance") { advanceTails() } }
        scope.launch { repeatEvery(TAIL_REDIAL_CHECK_MS, "tail redial") { redialTails() } }
        scope.launch { repeatEvery(TAIL_SILENCE_CHECK_MS, "tail silence") { closeSilentTails() } }
        repeat(workers) { launchWorker() }
    }

    /** One pass of the loop that moves each tail's stored `since` up to its deliveries. */
    internal suspend fun advanceTails() = tails.advance()

    /** One pass of the loop that closes tails silent for [TailBook.SILENCE_CLOSE_MS]. */
    internal fun closeSilentTails() = tails.closeSilent()

    /** One pass of the loop that dials dropped tails and visits the relays that came back. */
    internal fun redialTails() = redial.check()

    /** Workers currently drawing units, and how many were replaced after dying. */
    internal fun workerHealth(): WorkerHealth = WorkerHealth(queue.workersAlive, workers, workersRespawned.get())

    internal data class WorkerHealth(
        val alive: Int,
        val configured: Int,
        val respawned: Long,
    )

    private val workersRespawned = AtomicLong()

    /** One worker, replaced if anything but shutdown ends its loop. */
    private fun launchWorker() {
        scope
            .launch {
                queue.visitLoop(
                    stillWanted = { key -> wantedBy(feed.current, key) },
                    // Read, never getOrPut: a finishing visit must not resurrect a pruned yield.
                    revisitDelayMs = { key ->
                        if (turnedAway.remove(key)) {
                            timing.turnedAwayRetryMs
                        } else {
                            timing.revisitDelayMs(tails.yieldScore(key.url) ?: 0.0, tails.has(key))
                        }
                    },
                    onEscape = ::recordFailure,
                    visit = ::visit,
                )
            }.invokeOnCompletion { cause ->
                if (cause == null || cause is CancellationException || !scope.isActive) return@invokeOnCompletion
                workersRespawned.incrementAndGet()
                System.err.println("router: a visit worker died (${cause.javaClass.simpleName}: ${cause.message?.take(80)}); starting a replacement")
                launchWorker()
            }
    }

    /** Drops what [built] no longer wants, queues what is news in it, then prunes the state kept per unit. */
    private suspend fun applyRoster(
        before: RosterBuilder.Roster,
        built: RosterBuilder.Roster,
    ) {
        val next = built.asks
        val previous = before.asks
        tails.retain(wanted = { wantedBy(built, it) }, goneUrls = previous.keys - next.keys)
        resumeAt.keys.removeIf { !wantedBy(built, it) }
        turnedAway.removeIf { !wantedBy(built, it) }
        var enqueued = 0
        for (url in next.keys) {
            // Queue a unit when its ask set is news: new to the roster, or its asks changed.
            for ((stream, unit) in built.asks[url].orEmpty()) {
                if (previous[url]?.get(stream)?.identity == unit.identity) continue
                if (queue.offer(VisitKey(url, stream))) enqueued++
            }
        }
        if (enqueued > 0 || previous.size != next.size) {
            System.err.println(
                "router: visit roster — ${next.size} prime relay(s) across ${streams.size} stream(s)" +
                    (if (enqueued > 0) ", $enqueued newly queued" else ""),
            )
        }
        phasesChanged()
        // Last, and on its own: a failed prune must not keep the new roster's units unqueued.
        try {
            bands.retain(ownedState(built))
            pager.retain(next.keys.mapTo(HashSet()) { it.url })
            asks.waivers.retain(next.keys)
            retraction?.retain { stream, url -> wantedBy(built, VisitKey(url, stream)) }
        } catch (e: Exception) {
            currentCoroutineContext().ensureActive()
            System.err.println("router: could not prune state off the roster: ${e.javaClass.simpleName}: ${e.message?.take(80)}")
        }
    }

    /** Everything a unit of [roster] files state under: its catch-up bands, its audit clocks, its retraction's ask. */
    private fun ownedState(roster: RosterBuilder.Roster): Set<SyncBands.Held> {
        val keysOf = streams.associate { it.name to (SyncBands.coverageKeys(it) + it.name).distinct() }
        val out = HashSet<SyncBands.Held>()
        for ((url, byStream) in roster.asks) {
            for ((name, unit) in byStream) {
                val keys = keysOf[name] ?: listOf(name)
                val filters = unit.identity + unit.asks.mapNotNull { retraction?.ownedAskOf(it.stream, it.filter)?.toJson() }
                for (key in keys) for (filter in filters) out += SyncBands.Held(key, filter, url.url)
            }
        }
        return out
    }

    /** A visit that threw, recorded as an abort; the worker carries on. */
    private fun recordFailure(
        key: VisitKey,
        e: Throwable,
    ) {
        aborts
            .record(
                key.stream,
                key.url,
                VisitAborts.Reason.FAILED,
                asked = "${e.javaClass.simpleName}: ${e.message?.take(80)}",
                said = null,
            )?.let(System.err::println)
    }

    private fun asksFor(
        snapshot: RosterBuilder.Roster,
        key: VisitKey,
    ): List<RosterBuilder.Ask> =
        snapshot.asks[key.url]
            ?.get(key.stream)
            ?.asks
            .orEmpty()

    private fun wantedBy(
        snapshot: RosterBuilder.Roster,
        key: VisitKey,
    ): Boolean = snapshot.asks[key.url]?.containsKey(key.stream) == true

    /**
     * One stream's turn on one relay: catch-up, the audit where due, the heal drain, then its
     * tail. Other streams may visit the same relay at the same time over the same socket.
     */
    private suspend fun visit(key: VisitKey) {
        val url = key.url
        // One roster generation for the whole visit.
        val snapshot = feed.current
        val wanted = asksFor(snapshot, key)
        // A download into a full queue parks its first event and silences the
        // socket; skipped like a refused permit, and retried shortly.
        if (ingest.isFull()) {
            counters.visitsHeldByIngest.incrementAndGet()
            turnAway(key)
            return
        }
        // Before the dial permit, so onion relays waiting for Tor never hold one a clearnet relay could use.
        val slot =
            torSlots.visit(url) ?: run {
                turnAway(key)
                return
            }
        // Taken before the socket claim, so `visitConcurrency` bounds simultaneous dials.
        // Workers are shared across streams, so a full share is routine and retried shortly.
        val permit =
            limits.tryHold(key.stream, JOB_VISITING) ?: run {
                slot.release()
                turnAway(key)
                return
            }
        counters.visitsRun.incrementAndGet()
        // A prompt requeue can reach here past an earlier turn-away; this visit's own wait applies.
        turnedAway.remove(key)
        val mayEvict = !tails.takeRequeued(key)
        val ongoingVisit = OngoingVisit(timing.nowMs())
        ongoing[key] = ongoingVisit
        sockets.claim(url)
        try {
            // A cut visit resumes where it stopped, so the asks behind the cut are not starved.
            val start = if (wanted.isEmpty()) 0 else (resumeAt.remove(key) ?: 0) % wanted.size
            for (step in wanted.indices) {
                val at = (start + step) % wanted.size
                val ask = wanted[at]
                // Before the quiet check: skipping costs the relay nothing, so it cannot be silence.
                if (bands.asks.unreadable(key.stream, url, ask.filter) != null) continue
                // Give up on silence, not on a deadline: a delivering visit is never cut.
                if (timing.nowMs() - ongoingVisit.lastActivityMs > timing.quietGiveUpMs) {
                    resumeAt[key] = at
                    aborts
                        .record(
                            key.stream,
                            url,
                            VisitAborts.Reason.GAVE_UP,
                            asked = "${timing.quietGiveUpMs / 60_000} quiet minute(s), ${VisitAborts.asked(ask.filter)}",
                            said = null,
                        )?.let(System.err::println)
                    return
                }
                // Reset per ask: an ask with no outstanding legs never reaches the code that would.
                ongoingVisit.pagingUntil = null
                ongoingVisit.stage = Stage.ASKING
                val refusal = catchUp.walk(ask, url, ongoingVisit)
                // A refusal ends this stream's visit; the monitor's next sweep decides re-admission.
                if (refusal != null) {
                    // A stall of ours is not the relay's answer to this ask, so the next visit starts at it.
                    resumeAt[key] = if (refusal.reason.ours) at else at + 1
                    val said = refusal.said?.let(RelayComplaints::kept)
                    aborts
                        .record(
                            key.stream,
                            url,
                            refusal.reason,
                            asked = VisitAborts.asked(refusal.filter),
                            said = said,
                            sent = refusal.sent,
                        )?.let(System.err::println)
                    if (!refusal.reason.ours && StandingRefusal.of(refusal.end, said)) noteUnreadable(key, ask, refusal, said)
                    return
                }
                bands.asks.clearUnreadable(key.stream, url, ask.filter)
                audits.runIfDue(
                    ask,
                    url,
                    ongoingVisit,
                    snapshot.sharedAuthors[ask.stream.name].orEmpty(),
                    snapshot.speaksNegentropy[url],
                )
            }
            // Before the tail: a tail budget turning us away is not the relay refusing us.
            aborts.cleared(key.stream, url)
            ongoingVisit.stage = Stage.FINISHING
            healer.drain(url)
            tails.open(key, mayEvict, walkedFrom = ongoingVisit.startedMs / 1000)
        } finally {
            ongoing.remove(key)
            sockets.release(url)
            slot.release()
            // The heal drain and the tail open still count as visiting.
            permit.release()
        }
    }

    /** One standing refusal of [ask]; the strike that makes it unreadable is said once. */
    private fun noteUnreadable(
        key: VisitKey,
        ask: RosterBuilder.Ask,
        refusal: CatchUp.Refusal,
        said: String?,
    ) {
        val strikes = bands.asks.noteUnreadable(key.stream, key.url, ask.filter, refusal.reason.says, said)
        if (strikes != AskLedger.STRIKES_BEFORE_UNREADABLE) return
        System.err.println(
            "router: visit ${key.stream} ${key.url.url} — the relay refused [${VisitAborts.asked(ask.filter)}] $strikes time(s) " +
                "as policy (${said ?: refusal.reason.says}); this ask is unreadable there, not outstanding, and is not " +
                "asked again for ${AskLedger.UNREADABLE_TTL_SECONDS / 3_600}h",
        )
    }

    /** Nothing was dialled, so the next try needs no revisit's wait; a standing timer would hold it to one. */
    private fun turnAway(key: VisitKey) {
        turnedAway += key
        queue.disarm(key)
    }

    companion object {
        /** Every down stream with declared urls or discovery sources rides the pool. */
        internal fun ridesThePool(stream: SyncStream): Boolean = stream.dir != SyncDirection.UP && (stream.urls.isNotEmpty() || stream.discovery?.sources?.isNotEmpty() == true)

        const val DEFAULT_VISIT_CONCURRENCY = RouterConfig.DEFAULT_VISIT_CONCURRENCY

        /** The pool's four workloads, as the `pool` word on every published row. */
        const val POOL_LIVE = "live"
        const val POOL_CATCHING_UP = "catching-up"
        const val POOL_REFETCHING = "re-fetching"
        const val POOL_NEGENTROPY = "negentropy"

        /** The fifth budgeted job: a stream's dial width. Appears in the limits, never on a row. */
        const val JOB_VISITING = "visiting"

        /**
         * The sum of the streams' dial widths: fewer workers would leave a configured share
         * unreachable, more could never get a permit.
         */
        internal fun workersFor(streams: List<SyncStream>): Int =
            streams
                .sumOf { it.visitConcurrency ?: RouterConfig.UNCAPPED_STREAM_VISITS }
                .coerceAtLeast(1)

        /**
         * Warns once at boot when the streams' dials and tails together could crowd the peer
         * client's dispatcher. An upper bound: a relay two streams want is one socket charged to both.
         */
        internal fun warnOnSocketBudget(streams: List<SyncStream>) {
            val dials = workersFor(streams)
            val tails = streams.sumOf { it.liveBudget }
            if (dials + tails <= SOCKET_HEADROOM) return
            System.err.println(
                "router: the streams together ask for up to $dials simultaneous dial(s) and $tails tail(s) — " +
                    "at most ${dials + tails} sockets against a dispatcher ceiling of ${PeerClient.MAX_CONCURRENT_SOCKETS}, which " +
                    "leaves little for the up streams' relays and the healer. An UPPER bound: " +
                    "one relay two streams both want is one socket charged to both budgets, so the real count is " +
                    "lower by however much their rosters overlap. Lower `visitConcurrency` or `maxLiveConcurrency` on the " +
                    "streams that need them least",
            )
        }

        /** What the visit pool may take of the dispatcher, leaving the up streams and the healer theirs. */
        internal const val SOCKET_HEADROOM = PeerClient.MAX_CONCURRENT_SOCKETS / 8 * 7

        /**
         * The revisit delay a relay has earned. A tailed relay's base is longer, since its
         * revisit only serves the audit clock; recent yield shrinks the wait.
         */
        internal fun revisitDelayMs(
            yieldScore: Double,
            tailed: Boolean,
        ): Long {
            val base = if (tailed) REVISIT_TAILED_MS else REVISIT_UNTAILED_MS
            return (base / (1.0 + yieldScore / YIELD_HALVES_THE_WAIT)).toLong().coerceAtLeast(REVISIT_FLOOR_MS)
        }

        const val REVISIT_TAILED_MS = 30L * 60 * 1000
        const val REVISIT_UNTAILED_MS = 5L * 60 * 1000
        const val REVISIT_FLOOR_MS = 60_000L

        const val YIELD_HALVES_THE_WAIT = 50.0

        const val PHASE_FLUSH_MS = 1_000L

        /** How often a tail's stored `since` follows its deliveries; at most this much more is re-asked on a reconnect. */
        const val TAIL_ADVANCE_MS = 60_000L

        /** How often the tailed relays' sockets are looked at; a shorter drop is the tail's own to recover. */
        const val TAIL_REDIAL_CHECK_MS = 5_000L

        /** How often the open tails are checked against [TAIL_SILENCE_CLOSE_MS]. */
        const val TAIL_SILENCE_CHECK_MS = 60_000L
    }
}
