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

import com.nosfabrica.vespa.relay.config.DeleteMissing
import com.nosfabrica.vespa.relay.config.RouterConfig
import com.nosfabrica.vespa.relay.config.SyncDirection
import com.nosfabrica.vespa.relay.config.SyncStream
import com.nosfabrica.vespa.relay.config.SyncTier
import com.nosfabrica.vespa.relay.ingest.IngestAcks
import com.nosfabrica.vespa.relay.ingest.IngestPipeline
import com.nosfabrica.vespa.relay.ingest.refused.IngestOrigin
import com.nosfabrica.vespa.relay.peers.PeerClient
import com.nosfabrica.vespa.relay.peers.Sockets
import com.nosfabrica.vespa.relay.progress.InFlight
import com.nosfabrica.vespa.relay.progress.Processors
import com.nosfabrica.vespa.relay.status.RelayStatusReport
import com.nosfabrica.vespa.relay.status.StreamPhases
import com.nosfabrica.vespa.relay.sync.heal.Healer
import com.nosfabrica.vespa.relay.util.nowSeconds
import com.nosfabrica.vespa.relay.util.repeatEvery
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.PagedFetchResult
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.SyncCoverage
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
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
    /** The reads this pool makes of a relay. */
    private val reads: RelayReads,
    /** What a relay said when it refused an ask; [RelayComplaints.DEAF] when nobody listens. */
    private val complaints: RelayComplaints = RelayComplaints.DEAF,
    /** What the socket carried across a refused ask; [RelayPages.DEAF] when nobody listens. */
    private val pages: RelayPages = RelayPages.DEAF,
    private val bands: SyncBands,
    private val ingest: IngestPipeline,
    private val pager: NegentropyPager,
    private val healer: Healer,
    /** The deleteMissing comparison, run in a retracting stream's audit slot; null for the probes. */
    private val retraction: RetractionAudit? = null,
    private val sockets: Sockets,
    private val scope: CoroutineScope,
    /** Decides what to sync; the pool asks it to [RosterSource.rebuild] on the roster clock. */
    private val rosterBuilder: RosterSource,
    /** The visit-mode streams: every relaySource entry a kind-30166 verdict source. */
    private val streams: List<SyncStream>,
    private val progress: Processors.Handle,
    /** The streams' rows in the progress document; null for the probes. */
    private val phases: StreamPhases? = null,
    /** Worker count, the sum of the streams' dial widths. */
    private val workers: Int = DEFAULT_VISIT_CONCURRENCY,
    /** Per-stream caps on each of the pool's jobs; uncapped by default. */
    private val limits: PoolLimits = PoolLimits(emptyMap()),
    /**
     * How many kinds each relay accepts in one filter, learned from its refusals.
     * Shared with the pager so the audit's fallback REQs are chunked the same way.
     */
    private val widths: FilterWidths = FilterWidths(),
    /**
     * Which relays take the lens waiver, learned here from their refusals and read by the same
     * reads that carry it to the wire.
     */
    private val waivers: LensWaivers = LensWaivers.none(),
    /** Silence between asks that ends a visit; a seam for tests. */
    private val quietGiveUpMs: Long = LEG_QUIET_GIVE_UP_MS,
    /** How long, in all, one walk our ingest queue stalled may wait for it to drain; a seam for tests. */
    private val pauseLimitMs: Long = LEG_QUIET_GIVE_UP_MS,
) {
    /** When each stream's audits and re-fetches come due. */
    private val schedule = AuditSchedule(streams, bands, retraction)

    /** The current roster, swapped as one reference so asks and shared authors never mix generations. */
    @Volatile
    private var currentRoster: RosterBuilder.Roster = RosterBuilder.Roster(asks = emptyMap(), sharedAuthors = emptyMap())

    /** url → stream → asks. */
    private val roster: Map<NormalizedRelayUrl, Map<String, RosterBuilder.UnitAsks>> get() = currentRoster.asks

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
            reads = reads,
            sockets = sockets,
            limits = limits,
            widths = widths,
            ingest = ingest,
            queue = queue,
            unreadable = { key, ask -> bands.asks.unreadable(key.stream, key.url, ask.filter) != null },
            roster = { currentRoster },
            onArrived = { counters.poolReceived.incrementAndGet() },
            onChange = ::phasesChanged,
        )

    /** The pool as the status page reads it. */
    private val status =
        PoolStatus(
            streams = streams,
            bands = bands,
            limits = limits,
            widths = widths,
            waivers = waivers,
            schedule = schedule,
            retraction = retraction,
            queue = queue,
            tails = tails,
            ongoing = ongoing,
            aborts = aborts,
            counters = counters,
            phases = phases,
            roster = { currentRoster },
        )

    /**
     * Is a producer of ours parked in the full ingest queue on this relay's events? A parked
     * hook silences every subscription on that socket.
     */
    private fun heldByUs(url: NormalizedRelayUrl): Boolean = ingest.parkedOn(url) > 0

    /** Where a unit's next visit starts, after one cut short; absent starts at the first ask. */
    private val resumeAt = ConcurrentHashMap<VisitKey, Int>()

    /** Units turned away before dialling: they retry after [TURNED_AWAY_RETRY_MS], not a revisit's wait. */
    private val turnedAway = ConcurrentHashMap.newKeySet<VisitKey>()

    /** Counts one event a visit delivered: the pool, the relay's yield, and the visit's own row. */
    private fun arrived(
        url: NormalizedRelayUrl,
        ongoingVisit: OngoingVisit,
    ) {
        counters.poolReceived.incrementAndGet()
        tails.credit(url)
        ongoingVisit.events.incrementAndGet()
        ongoingVisit.lastActivityMs = System.currentTimeMillis()
    }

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
        scope.launch { rosterLoop() }
        scope.launch {
            repeatEvery(PHASE_FLUSH_MS, "phase flush") { if (phasesDirty.getAndSet(false)) status.flushPhases() }
        }
        scope.launch { repeatEvery(TAIL_ADVANCE_MS, "tail advance") { advanceTails() } }
        scope.launch { repeatEvery(TAIL_SILENCE_CHECK_MS, "tail silence") { closeSilentTails() } }
        repeat(workers) { launchWorker() }
    }

    /** One pass of the loop that moves each tail's stored `since` up to its deliveries. */
    internal suspend fun advanceTails() = tails.advance()

    /** One pass of the loop that closes tails silent for [TAIL_SILENCE_CLOSE_MS]; [nowMs] is the test's clock. */
    internal fun closeSilentTails(nowMs: Long = System.currentTimeMillis()) = tails.closeSilent(nowMs)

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
                    stillWanted = { key -> wantedBy(currentRoster, key) },
                    // Read, never getOrPut: a finishing visit must not resurrect a pruned yield.
                    revisitDelayMs = { key ->
                        if (turnedAway.remove(key)) {
                            TURNED_AWAY_RETRY_MS
                        } else {
                            revisitDelayMs(tails.yieldScore(key.url, System.currentTimeMillis()) ?: 0.0, tails.has(key))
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

    /** Rebuilds the roster on the tightest `refreshSeconds` any source asks for, floored at a minute. */
    internal suspend fun rosterLoop() {
        val cadence =
            streams
                .flatMap { s -> s.discovery?.let { d -> (d.sources + d.gatedBy).map { it.refreshSeconds ?: d.refreshSeconds } }.orEmpty() }
                .minOrNull()
                ?.times(1000L)
                ?.coerceAtLeast(60_000L) ?: 300_000L
        while (scope.isActive) {
            try {
                rebuildRoster()
            } catch (e: Exception) {
                // Shutdown rethrows here; a stray CancellationException while still active is one failed rebuild.
                currentCoroutineContext().ensureActive()
                System.err.println("router: visit roster rebuild failed: ${e.javaClass.simpleName}: ${e.message?.take(80)}")
            }
            // An empty roster usually means the monitor has not published yet; retry sooner.
            delay(if (roster.isEmpty()) EMPTY_ROSTER_RETRY_MS else cadence)
        }
    }

    internal suspend fun rebuildRoster() {
        val built = rosterBuilder.rebuild()
        val next = built.asks
        val previous = currentRoster.asks
        currentRoster = built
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
            waivers.retain(next.keys)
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
    internal suspend fun visit(key: VisitKey) {
        val url = key.url
        // One roster generation for the whole visit.
        val snapshot = currentRoster
        val wanted = asksFor(snapshot, key)
        // A download into a full queue parks its first event and silences the
        // socket; skipped like a refused permit, and retried shortly.
        if (ingest.isFull()) {
            counters.visitsHeldByIngest.incrementAndGet()
            turnAway(key)
            return
        }
        // Taken before the socket claim, so `visitConcurrency` bounds simultaneous dials.
        // Workers are shared across streams, so a full share is routine and retried shortly.
        val permit =
            limits.tryHold(key.stream, JOB_VISITING) ?: run {
                turnAway(key)
                return
            }
        counters.visitsRun.incrementAndGet()
        // A prompt requeue can reach here past an earlier turn-away; this visit's own wait applies.
        turnedAway.remove(key)
        val mayEvict = !tails.takeRequeued(key)
        val ongoingVisit = OngoingVisit(System.currentTimeMillis())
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
                if (System.currentTimeMillis() - ongoingVisit.lastActivityMs > quietGiveUpMs) {
                    resumeAt[key] = at
                    aborts
                        .record(
                            key.stream,
                            url,
                            VisitAborts.Reason.GAVE_UP,
                            asked = "${quietGiveUpMs / 60_000} quiet minute(s), ${VisitAborts.asked(ask.filter)}",
                            said = null,
                        )?.let(System.err::println)
                    return
                }
                // Reset per ask: an ask with no outstanding legs never reaches the code that would.
                ongoingVisit.pagingUntil = null
                ongoingVisit.stage = ASKING
                val refusal = catchUp(ask, url, ongoingVisit)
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
                auditIfDue(
                    ask,
                    url,
                    ongoingVisit,
                    snapshot.sharedAuthors[ask.stream.name].orEmpty(),
                    snapshot.speaksNegentropy[url],
                )
            }
            // Before the tail: a tail budget turning us away is not the relay refusing us.
            aborts.cleared(key.stream, url)
            ongoingVisit.stage = FINISHING
            healer.drain(url)
            tails.open(key, mayEvict, walkedFrom = ongoingVisit.startedMs / 1000)
        } finally {
            ongoing.remove(key)
            sockets.release(url)
            // The heal drain and the tail open still count as visiting.
            permit.release()
        }
    }

    /** One standing refusal of [ask]; the strike that makes it unreadable is said once. */
    private fun noteUnreadable(
        key: VisitKey,
        ask: RosterBuilder.Ask,
        refusal: Refusal,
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

    /**
     * What the relay said about [refusal]: the walk's own result first, else what a listener heard,
     * which is the only way a NOTICE-only refusal is heard. A stall of ours has no sentence.
     */
    private suspend fun saidAbout(
        refusal: Refusal,
        url: NormalizedRelayUrl,
    ): String? {
        if (refusal.reason.ours) return null
        return refusal.said ?: complaints.awaitSince(url, refusal.askedAtMs)
    }

    /** Nothing was dialled, so the next try needs no revisit's wait; a standing timer would hold it to one. */
    private fun turnAway(key: VisitKey) {
        turnedAway += key
        queue.disarm(key)
    }

    /** One refused walk: the ending, the chunk the relay actually saw, and when it was asked. */
    data class Refusal(
        val end: PagedFetchResult.End,
        val filter: Filter,
        val askedAtMs: Long,
        /** What the socket carried while this ask was out. */
        val sent: String? = null,
        /** A hook of ours was parked in the ingest queue when the walk gave up. */
        val ours: Boolean = false,
        /** The walk was read, and the store had not answered all of its events within the quiet give-up. */
        val unstored: Boolean = false,
        /** The relay's own sentence, whole: off the walk's result, else what [saidAbout] heard. */
        val said: String? = null,
    ) {
        val reason: VisitAborts.Reason
            get() =
                when {
                    unstored -> VisitAborts.Reason.UNSTORED
                    ours -> VisitAborts.Reason.BACKPRESSURED
                    else -> VisitAborts.of(end)
                }
    }

    /**
     * Walks the band's outstanding legs. Returns the refusal that ended the walk with nothing
     * delivered, or null when every leg came back clean. A leg refused on width is narrowed
     * and re-walked, at most [MAX_NARROWINGS] times per leg.
     */
    private suspend fun catchUp(
        ask: RosterBuilder.Ask,
        url: NormalizedRelayUrl,
        ongoingVisit: OngoingVisit,
    ): Refusal? {
        val tiers = SyncBands.catchUpBands(ask.stream)
        val now = nowSeconds()
        // Oldest-last, so the catch-up of recent history is never queued behind a re-page of
        // the tail. Each band keeps its own coverage: a band expires, and only its legs re-open.
        for ((tier, olderEdge, newerEdge) in SyncTier.tile(tiers)) {
            val (since, until) = SyncTier.windowAt(now, olderEdge, newerEdge)
            val refusal = catchUpBand(ask, url, SyncTier.keyFor(ask.stream.name, tiers, tier), since, until, ongoingVisit)
            if (refusal != null) return refusal
        }
        return null
    }

    /**
     * One band's outstanding legs, under the coverage filed at [key]. The band bounds the legs,
     * never the key: a filter carrying the window would be re-keyed every time `now` moved it.
     */
    private suspend fun catchUpBand(
        ask: RosterBuilder.Ask,
        url: NormalizedRelayUrl,
        key: String,
        bandSince: Long?,
        bandUntil: Long?,
        ongoingVisit: OngoingVisit,
    ): Refusal? {
        val stream = ask.stream
        // Read before the first `record` below widens it; it tells a catch-up from a re-fetch.
        val covered = bands.band(key, url, ask.filter)
        val eventsBefore = ongoingVisit.events.get()
        val floor = ask.filter.bandFloor(bandSince)
        // The edge rises daily: a walk that passed yesterday's is owed nothing older, so settle it now.
        floor.since?.let { edge -> bands.settleAtFloor(key, url, ask.filter, edge, covered) }
        for (leg in bands.legs(key, url, ask.filter).mapNotNull { it.clampedTo(bandSince, bandUntil) }) {
            val stage = if (rewalksCovered(leg, covered)) REFETCHING else CATCHING_UP
            // Only a re-fetch pays a cap; a catch-up is already bounded by the dial width.
            // A refused permit skips the leg: it stays outstanding for the next visit.
            val hold =
                if (stage.pool == POOL_REFETCHING) {
                    limits.tryHold(stream.name, POOL_REFETCHING) ?: continue
                } else {
                    null
                }
            ongoingVisit.stage = stage
            val flooredLeg = leg.flooredForPaging()
            try {
                var narrowings = 0
                var waiverFlips = 0
                while (true) {
                    val askedWaived = waivers.waives(url)
                    val refusal = walkLeg(ask, url, key, flooredLeg, floor, ongoingVisit) ?: break
                    // A refusal of ours has no width or waiver to learn.
                    val said = saidAbout(refusal, url)
                    if (narrowings < MAX_NARROWINGS && widths.learn(url, said, refusal.filter.kinds?.size ?: 0)) {
                        narrowings++
                        System.err.println(
                            "router: visit ${stream.name} ${url.url} — the relay refused a " +
                                "${refusal.filter.kinds?.size}-kind filter; asking in chunks of ${widths.capFor(url)} from here",
                        )
                        continue
                    }
                    // A NOTICE-only refusal reaches `said` only as its head; the gate's listener heard it whole.
                    val learned = waivers.learn(url, said) || (!askedWaived && waivers.waives(url))
                    // The waiver changes at most twice per leg, so a relay alternating the two refusals cannot loop it.
                    if (waiverFlips < MAX_WAIVER_FLIPS && (learned || waivers.unlearn(url, said))) {
                        waiverFlips++
                        continue
                    }
                    return refusal.copy(said = said)
                }
            } finally {
                hold?.release()
            }
        }
        // Once per band, the visit that completed it: the abort lines' counterpart, bounded by the roster.
        if (covered?.complete != true && bands.band(key, url, ask.filter)?.complete == true) {
            System.err.println(
                "router: visit ${stream.name} ${url.url} settled [${VisitAborts.asked(floor)}] — " +
                    "${ongoingVisit.events.get() - eventsBefore} event(s), the past is walked to its floor",
            )
        }
        return null
    }

    /**
     * Whether every event a walk handed to ingest reached the store, waiting at most [quietGiveUpMs].
     * A band is recorded only when they all did ([IngestAcks]); otherwise the ground is walked again.
     */
    private suspend fun storedAll(
        acks: IngestAcks,
        stream: String,
        url: NormalizedRelayUrl,
        ongoingVisit: OngoingVisit,
    ): IngestAcks.Verdicts {
        val before = ongoingVisit.stage
        ongoingVisit.stage = Stage(before.pool, STAGE_AWAITING_STORE)
        val startedMs = System.currentTimeMillis()
        val verdicts =
            try {
                acks.awaitWithin(quietGiveUpMs)
            } finally {
                ongoingVisit.stage = before
                // The wait was ours: the quiet clock skips it, so the next ask does not read it as the relay's silence.
                val now = System.currentTimeMillis()
                ongoingVisit.lastActivityMs = minOf(now, ongoingVisit.lastActivityMs + (now - startedMs))
            }
        val why =
            when (verdicts) {
                IngestAcks.Verdicts.Stored -> {
                    return verdicts
                }

                is IngestAcks.Verdicts.Failed -> {
                    "${verdicts.count} event(s) of this walk did not reach the store"
                }

                is IngestAcks.Verdicts.Unanswered -> {
                    "${verdicts.count} event(s) of this walk had no verdict from the store after ${quietGiveUpMs / 1000}s " +
                        "(oldestBatchSec and the store call SLOW lines say where it is)"
                }
            }
        counters.bandsWithheld.incrementAndGet()
        System.err.println("router: $stream ${url.url} — $why; its band is not recorded, and the next visit walks the ground again")
        return verdicts
    }

    /**
     * Walks one leg as the REQs the relay will take: itself, or its kinds in chunks. Returns
     * the first refused chunk, or null. Each chunk records its own band, which is safe because
     * bands are per kind and chunking splits on kinds and nothing else.
     */
    private suspend fun walkLeg(
        ask: RosterBuilder.Ask,
        url: NormalizedRelayUrl,
        key: String,
        flooredLeg: Filter,
        /** The ask bounded below by its band, whose floor a drained chunk must reach to settle it. */
        floor: Filter,
        ongoingVisit: OngoingVisit,
    ): Refusal? {
        val stream = ask.stream
        for (chunk in widths.chunk(url, flooredLeg)) {
            var seenMin: Long? = null
            var seenMax: Long? = null
            val seenByKind = mutableMapOf<Int, SyncCoverage.Span>()
            // Per chunk: the depth only decreases, so a stale value would hide a shallower walk.
            ongoingVisit.pagingUntil = null
            // The band waits for the store: see [IngestAcks].
            val acks = IngestAcks()
            val onEvent: suspend (Event) -> Unit = { event ->
                arrived(url, ongoingVisit)
                // The walk is newest-first, so the oldest event seen is the cursor's depth.
                if (SyncCoverage.isPlausible(event.createdAt) && event.createdAt < (ongoingVisit.pagingUntil ?: Long.MAX_VALUE)) {
                    ongoingVisit.pagingUntil = event.createdAt
                }
                if (ask.filter.match(event)) {
                    if (SyncCoverage.isPlausible(event.createdAt)) {
                        seenMin = minOf(seenMin ?: event.createdAt, event.createdAt)
                        seenMax = maxOf(seenMax ?: event.createdAt, event.createdAt)
                    }
                    SyncCoverage.observe(seenByKind, event.kind, event.createdAt)
                    ingest.submit(event, stream.trusted, IngestOrigin(url, healContent = stream.healContent, healRetractions = stream.healRetractions), acks.track(event.createdAt.takeIf { SyncCoverage.isPlausible(it) }))
                }
            }
            // Stamped before the REQ goes out: a complaint older than this belongs to an earlier ask.
            val askedAtMs = System.currentTimeMillis()
            val sampling = pages.arm(url, chunk)
            val paged =
                try {
                    pageThroughStalls(url, chunk, ongoingVisit, onEvent)
                } finally {
                    pages.free(sampling)
                }
            val walked = paged.walked
            // OUR STALL ENDS THE VISIT, delivered events or not. The pause could not get the walk
            // going again, so every further chunk, leg and band would park against the same queue
            // — each another idle window and pause while holding this visit's permit and socket
            // claim. No band for the cut either: awaiting its acks would wait on that same queue
            // (the hook that parked is at its back), and a catch-up's cut keeps a band only where
            // it touches the one held, which is rarely. The ground is asked again next visit.
            if (paged.ours || refusedOutright(walked)) {
                // No band for a refused chunk: nothing was walked.
                return Refusal(
                    walked.end,
                    chunk,
                    askedAtMs,
                    pages.render(sampling, walked.downloaded),
                    ours = paged.ours,
                    said = RelayComplaints.wordsIn(walked),
                )
            }
            val verdicts = storedAll(acks, stream.name, url, ongoingVisit)
            val walkedTop = chunk.until ?: (askedAtMs / 1000)
            if (verdicts is IngestAcks.Verdicts.Unanswered) {
                recordAboveUnconfirmed(key, url, ask.filter, seenByKind, walkedTop, verdicts.newestUnconfirmed)
                // Every further chunk would wait on the same silent store.
                return Refusal(walked.end, chunk, askedAtMs, unstored = true)
            }
            if (verdicts is IngestAcks.Verdicts.Failed) {
                // Read to the end or not, ground whose events did not reach the store is not covered.
                ongoingVisit.lastActivityMs = System.currentTimeMillis()
                recordAboveUnconfirmed(key, url, ask.filter, seenByKind, walkedTop, verdicts.newestUnconfirmed)
            } else if (readToTheEnd(walked)) {
                // An answered ask is the relay responding, whether or not it had anything to send.
                ongoingVisit.lastActivityMs = System.currentTimeMillis()
                bands.record(
                    key,
                    url,
                    ask.filter,
                    seenMin,
                    seenMax,
                    paged = true,
                    observedByKind = withDrainedWindow(seenByKind, walked, chunk, ask.filter, askedAtMs / 1000),
                    drained = drainSettlesThePast(walked, chunk, floor),
                )
            } else {
                bands.recordCut(key, url, ask.filter, seenByKind, walkedTop = walkedTop)
            }
        }
        return null
    }

    /**
     * A walk the store did not answer in full, recorded as a cut above [newestUnconfirmed]: newest
     * first, the walk read all of that ground, and every event in it was stored or refused for
     * good. The next visit walks from there down. Nothing is recorded without a bound.
     */
    private fun recordAboveUnconfirmed(
        key: String,
        url: NormalizedRelayUrl,
        filter: Filter,
        seenByKind: Map<Int, SyncCoverage.Span>,
        walkedTop: Long,
        newestUnconfirmed: Long?,
    ) {
        newestUnconfirmed ?: return
        val confirmed =
            seenByKind
                .filterValues { it.max > newestUnconfirmed }
                .mapValues { (_, span) -> SyncCoverage.Span(maxOf(span.min, newestUnconfirmed + 1), span.max) }
        if (confirmed.isNotEmpty() && bands.recordCut(key, url, filter, confirmed, walkedTop)) {
            System.err.println("router: $key ${url.url} — the walk's ground above $newestUnconfirmed is recorded covered; the next visit walks from there down")
        }
    }

    /** A walk through [pageThroughStalls]: the pager's last answer, and whether our own queue ended it. */
    private class Paged(
        val walked: PagedFetchResult,
        /**
         * The walk stopped on a stall of OURS — a hook parked in the full ingest queue when it went
         * quiet — that the pause could not get past. Decided when each stall is seen, before any
         * waiting: by the time a pause gives up, the hook may have got in while the queue stayed
         * above half, and reading `heldByUs` then filed our own stall as the relay's silence.
         */
        val ours: Boolean,
    )

    /**
     * [RelayReads.page], paused rather than ended while our own ingest queue holds the socket:
     * the walk waits for the queue to drain, then re-asks from the oldest second it reached, so a
     * burst costs one page again instead of the whole walk.
     *
     * BOUNDED, both ways a resume can fail to help. Each resume must start OLDER than the last
     * (or be the first): a burst denser in one `created_at` second than half the queue re-stalls
     * inside that second, and a page whose events are all implausible never moves the cursor, so
     * without the rule both re-asked the same ground forever, refilling the queue with
     * duplicates. And every pause of ONE walk draws on the one [pauseLimitMs] budget, never a
     * fresh one per pause. Either way the walk then ends as ours ([Paged.ours]).
     *
     * The count is of DISTINCT events: the resume is inclusive at the second it starts from, so
     * the relay serves that second's delivered events again, and they are dropped here instead of
     * being counted, credited to the relay and submitted a second time.
     */
    private suspend fun pageThroughStalls(
        url: NormalizedRelayUrl,
        chunk: Filter,
        ongoingVisit: OngoingVisit,
        onEvent: suspend (Event) -> Unit,
    ): Paged {
        val floor = BoundarySecond()
        var resumedAt: Long? = null
        val distinct: suspend (Event) -> Unit = { event ->
            if (!floor.repeats(event, resumedAt)) {
                onEvent(event)
                floor.delivered(event)
            }
        }
        var ask = chunk
        var pausedMs = 0L
        var paused = false
        // The pager's own counts, summed over the asks, less the re-served copies dropped above
        // (the pager counted them: to it they were delivered).
        var downloaded = 0
        while (true) {
            val page = reads.page(url, ask, NEG_IDLE_MS, distinct)
            downloaded += page.downloaded
            val walked = page.copy(downloaded = downloaded - floor.dropped())
            // A fact of this instant: whether a hook of ours holds the socket right now.
            if (!(stalledByUs(walked.end) && heldByUs(url))) return Paged(walked, ours = false)
            val cursor = ongoingVisit.pagingUntil
            // A limit'd ask is not resumed: a re-ask from the cursor would count its limit again.
            val moved = cursor != null && (resumedAt == null || cursor < resumedAt)
            if (chunk.limit != null || !moved) return Paged(walked, ours = true)
            val before = ongoingVisit.stage
            ongoingVisit.stage = Stage(before.pool, STAGE_PAUSED)
            val waited =
                try {
                    awaitIngestRoom(pauseLimitMs - pausedMs)
                } finally {
                    ongoingVisit.stage = before
                }
            // The wait was ours, not the relay's silence, whichever way it ended: left stale, the
            // visit's next ask read it as the relay quiet past `quietGiveUpMs` (abortedGaveUp).
            ongoingVisit.lastActivityMs = System.currentTimeMillis()
            if (waited == null) return Paged(walked, ours = true)
            pausedMs += waited
            if (!paused) counters.walksPausedByIngest.incrementAndGet()
            paused = true
            resumedAt = cursor
            // Inclusive: the second the walk stopped in is asked again, and [distinct] drops its repeats.
            ask = chunk.copy(until = cursor)
        }
    }

    /**
     * The events a walk delivered in the OLDEST second it reached — enough to recognise a
     * resume's re-served copies, at O(one second) of ids — and how many such copies it dropped.
     * Only plausible seconds count, as for the walk's cursor (`pagingUntil`), so the two name the
     * same second.
     * Locked: a hook that was parked when its page ended returns on its own coroutine, while the
     * resumed page delivers.
     */
    private class BoundarySecond {
        private var second = Long.MAX_VALUE
        private val ids = HashSet<String>()
        private var dropped = 0

        @Synchronized
        fun repeats(
            event: Event,
            resumedAt: Long?,
        ): Boolean {
            val repeat = resumedAt != null && event.createdAt == resumedAt && event.createdAt == second && event.id in ids
            if (repeat) dropped++
            return repeat
        }

        @Synchronized
        fun delivered(event: Event) {
            if (!SyncCoverage.isPlausible(event.createdAt)) return
            if (event.createdAt < second) {
                second = event.createdAt
                ids.clear()
            }
            if (event.createdAt == second) ids += event.id
        }

        /** Re-served copies dropped so far. */
        @Synchronized
        fun dropped(): Int = dropped
    }

    /**
     * Waits until the queue has room for a page, so the re-ask does not park again at once — and
     * with it the parked hook has got in, since a hook parks only on a full queue. Returns how long
     * it waited, or null when that would take longer than [budgetMs].
     */
    private suspend fun awaitIngestRoom(budgetMs: Long): Long? {
        val start = System.currentTimeMillis()
        while (!ingest.hasHeadroom()) {
            if (System.currentTimeMillis() - start >= budgetMs) return null
            delay(PAUSE_POLL_MS)
        }
        return System.currentTimeMillis() - start
    }

    /**
     * Runs the audit this ask is due, if any: the deleteMissing comparison for a retracting
     * stream, the plain history sweep otherwise. A relay the monitor measured as not answering
     * NEG-OPEN is skipped; unmeasured relays are still tried.
     */
    private suspend fun auditIfDue(
        ask: RosterBuilder.Ask,
        url: NormalizedRelayUrl,
        ongoingVisit: OngoingVisit,
        sharedAuthors: Set<String>,
        speaksNegentropy: Boolean?,
    ) {
        val tiers = ask.stream.negentropySchedule
        if (tiers.isEmpty()) return
        if (speaksNegentropy == false) {
            counters.auditsSkipped.incrementAndGet()
            return
        }
        val now = nowSeconds()
        // Dueness (read-only), then the cap, then the claim: any other order spends a permit or an
        // attempt on work that never runs.
        val due =
            SyncTier
                .tile(tiers)
                .filter { (tier, _, _) -> schedule.isDue(ask, url, tier.everySeconds, now, SyncTier.bandIdOf(tiers, tier)) }
                // Longest unattempted first, youngest first between equals: a band always due must not starve the older ones.
                .sortedBy { (tier, _, _) -> schedule.attemptedAt(ask, url, SyncTier.bandIdOf(tiers, tier)) }
        if (due.isEmpty()) return
        val hold = limits.tryHold(ask.stream.name, POOL_NEGENTROPY) ?: return
        try {
            // One band per visit; a due band inside its attempt spacing gives its turn to the next.
            val (tier, olderEdge, newerEdge) = due.firstOrNull { (tier, _, _) -> claimAudit(ask, url, tier.everySeconds, now, SyncTier.bandIdOf(tiers, tier)) } ?: return
            val band = SyncTier.bandIdOf(tiers, tier)
            if (ask.stream.deleteMissing != DeleteMissing.OFF) {
                retract(ask, url, ongoingVisit, sharedAuthors)
            } else {
                sweepAudit(ask, url, olderEdge, newerEdge, band, now, ongoingVisit)
            }
        } finally {
            hold.release()
        }
    }

    /** Claims one attempt at this band's audit, on the clock its stream schedules it by; true commits the caller to running it. */
    private fun claimAudit(
        ask: RosterBuilder.Ask,
        url: NormalizedRelayUrl,
        everySeconds: Long,
        now: Long,
        band: String,
    ): Boolean =
        if (ask.stream.deleteMissing == DeleteMissing.OFF) {
            bands.asks.claimAudit(ask.stream.name, url, ask.filter, everySeconds, now, band)
        } else {
            retraction?.claimAudit(ask.stream, url, ask.filter, everySeconds) == true
        }

    /**
     * Reconciles the ask's whole past in windows and downloads only the diff. The filter goes
     * to the pager verbatim: a sweep narrowed to what the band does not cover could never find
     * what a relay back-filled behind a catch-up.
     */
    private suspend fun sweepAudit(
        ask: RosterBuilder.Ask,
        url: NormalizedRelayUrl,
        olderEdge: Long?,
        newerEdge: Long?,
        band: String,
        now: Long,
        ongoingVisit: OngoingVisit,
    ) {
        val stream = ask.stream
        val verifiedBefore = bands.asks.verifiedAt(stream.name, url, ask.filter, band)
        val auditStarted = now
        var received = 0
        ongoingVisit.stage = NEGENTROPY
        val window = ask.filter.windowed(olderEdge, newerEdge, now)
        val outcome =
            pager.sweep(
                // The cursor's identity. Band-qualified, or every band of a stream would resume
                // on one cursor: `SweepState.keyFor` strips `since`/`until`, which is all a band has.
                if (band.isEmpty()) stream.name else "${stream.name}#$band",
                url,
                // Shape stays the whole ask, so the cursor survives the window sliding with `now`.
                ask.filter,
                window,
                // A clean audit downloads nothing, so frames must count as activity.
                onProgress = { _, _ -> ongoingVisit.lastActivityMs = System.currentTimeMillis() },
                // The window's `since`: how far back the audit has got, like a paging cursor.
                onWindow = { since, _ ->
                    ongoingVisit.lastActivityMs = System.currentTimeMillis()
                    ongoingVisit.pagingUntil = since
                },
                awaitStored = { storedAll(it, stream.name, url, ongoingVisit) },
            ) { event ->
                received++
                arrived(url, ongoingVisit)
                if (ask.filter.match(event)) {
                    ingest.submit(event, stream.trusted, IngestOrigin(url, healContent = stream.healContent, healRetractions = stream.healRetractions), track())
                }
            }
        counters.auditsRun.incrementAndGet()
        counters.auditsRefusedWindows.addAndGet(outcome.refusedWindows.toLong())
        // The band's third state: no walk could start, so it is neither complete nor incomplete,
        // and recording that keeps it out of a backlog it could never leave.
        if (!outcome.negentropyUsable) {
            val why = outcome.failure?.detail ?: "the relay would not open negentropy"
            val strikes = bands.asks.noteCannotReconcile(stream.name, url, ask.filter, band, why, auditStarted)
            if (strikes == AskLedger.STRIKES_BEFORE_IMPOSSIBLE) {
                counters.auditsCannotRun.incrementAndGet()
                System.err.println(
                    "router: audit ${stream.name}${if (band.isEmpty()) "" else " [$band]"} ${url.url} — the relay refused" +
                        " to open negentropy $strikes time(s) in a row ($why); this band is neither verified nor" +
                        " outstanding — negentropy CANNOT do it. Re-fetching covers it; re-tried in" +
                        " ${AskLedger.CANNOT_RECONCILE_TTL_SECONDS / 86_400}d.",
                )
            }
        } else if (outcome.reconciledWindows > 0) {
            // A window did reconcile, so the band is ordinary work again whatever it looked like before.
            bands.asks.clearCannotReconcile(stream.name, url, ask.filter, band)
        }
        if (outcome.complete) {
            // The sweep stops `slackSeconds` short of its start, so the claim does too.
            bands.recordStreamAudit(stream, url, ask.filter, window, olderEdge, newerEdge, verifiedAt = auditStarted - pager.slackSeconds, band = band)
        } else if (outcome.negentropyUsable && outcome.refusedWindows > 0 && !outcome.advanced) {
            // Nothing new was read and the relay refused what is left: wait longer before asking again.
            bands.asks.noteIncompleteAudit(stream.name, url, ask.filter, band, auditStarted)
        }
        System.err.println(
            "router: audit ${stream.name}${if (band.isEmpty()) "" else " [$band]"} ${url.url} — $received event(s) recovered, " +
                (
                    if (outcome.complete) {
                        "history verified"
                    } else if (outcome.negentropyUsable) {
                        "incomplete"
                    } else {
                        "incomplete — the relay would not open negentropy (${outcome.failure?.detail?.take(80)})"
                    }
                ) +
                (if (outcome.refusedWindows > 0) ", ${outcome.refusedWindows} window(s) REFUSED and not claimed" else "") +
                (if (outcome.unstoredWindows > 0) ", ${outcome.unstoredWindows} window(s) read but not stored and not claimed" else "") +
                ", last verified ${verifiedBefore?.let { "${auditStarted - it}s ago" } ?: "never"}",
        )
    }

    /** [this] with the band's older edge as its floor: the ground below belongs to an older band. */
    private fun Filter.bandFloor(bandSince: Long?): Filter = if (bandSince == null) this else copy(since = maxOf(since ?: bandSince, bandSince))

    /** [this] intersected with a band's window, or null where nothing is left of it. */
    private fun Filter.clampedTo(
        bandSince: Long?,
        bandUntil: Long?,
    ): Filter? {
        val lo = listOfNotNull(since, bandSince).maxOrNull()
        val hi = listOfNotNull(until, bandUntil).minOrNull()
        if (lo != null && hi != null && lo > hi) return null
        return copy(since = lo, until = hi)
    }

    /**
     * This ask narrowed to one age band. The band's edges are intersected with whatever bounds
     * the ask already carries, so a band can only narrow a stream's window, never widen it past
     * what the stream asked for.
     */
    private fun Filter.windowed(
        olderEdge: Long?,
        newerEdge: Long?,
        now: Long,
    ): Filter = SyncTier.windowedFilter(this, now, olderEdge, newerEdge)

    /** The retraction audit for one ask whose attempt is claimed. */
    private suspend fun retract(
        ask: RosterBuilder.Ask,
        url: NormalizedRelayUrl,
        ongoingVisit: OngoingVisit,
        sharedAuthors: Set<String>,
    ) {
        val retraction = retraction ?: return
        ongoingVisit.stage = RETRACTING
        retraction.reconcileAndDelete(
            ask.stream,
            url,
            ask.filter,
            sharedAuthors,
            onActivity = { ongoingVisit.lastActivityMs = System.currentTimeMillis() },
            verdictWaitMs = quietGiveUpMs,
        ) { arrived(url, ongoingVisit) }
        counters.retractionsRun.incrementAndGet()
    }

    companion object {
        /** Every down stream with declared urls or discovery sources rides the pool. */
        internal fun ridesThePool(stream: SyncStream): Boolean = stream.dir != SyncDirection.UP && (stream.urls.isNotEmpty() || stream.discovery?.sources?.isNotEmpty() == true)

        /**
         * Whether a walk ended in a way that makes the next leg futile: nothing delivered, and
         * an ending that is the relay declining rather than an empty page or our own limit.
         */
        internal fun refusedOutright(walked: PagedFetchResult): Boolean = walked.downloaded == 0 && !readToTheEnd(walked)

        /**
         * Whether a walk read its filter to the end: the relay drained it, or the filter's own
         * limit stopped it. Any other ending leaves ground below the oldest event unread.
         */
        internal fun readToTheEnd(walked: PagedFetchResult): Boolean =
            when (walked.end) {
                PagedFetchResult.End.DRAINED, PagedFetchResult.End.LIMIT_REACHED -> true

                PagedFetchResult.End.IDLE, PagedFetchResult.End.CLOSED,
                PagedFetchResult.End.AUTH_REQUIRED, PagedFetchResult.End.CANNOT_CONNECT,
                PagedFetchResult.End.UNPAGEABLE,
                -> false
            }

        /**
         * The endings a socket parked in one of our hooks can manufacture: silence, and a first
         * page received but never counted as delivered.
         */
        internal fun stalledByUs(end: PagedFetchResult.End): Boolean =
            when (end) {
                PagedFetchResult.End.IDLE, PagedFetchResult.End.UNPAGEABLE -> true

                PagedFetchResult.End.DRAINED, PagedFetchResult.End.LIMIT_REACHED,
                PagedFetchResult.End.CLOSED, PagedFetchResult.End.AUTH_REQUIRED,
                PagedFetchResult.End.CANNOT_CONNECT,
                -> false
            }

        /**
         * The tail's filters: the asks merged by shape, single-author asks folded into one
         * filter naming all their authors. Safe for the tail alone, because trust and heal are
         * re-derived per event.
         */
        internal fun tailFilters(
            asks: List<RosterBuilder.Ask>,
            since: Long,
        ): List<Filter> {
            val byShape = LinkedHashMap<String, MutableList<Filter>>()
            for (ask in asks) byShape.getOrPut(ask.filter.copy(authors = null).toJson()) { mutableListOf() } += ask.filter
            return byShape.values.map { group ->
                val unbound = group.firstOrNull { it.authors.isNullOrEmpty() }
                val authors = if (unbound != null) null else group.flatMap { it.authors.orEmpty() }.distinct().sorted()
                (unbound ?: group.first()).copy(authors = authors, since = since)
            }
        }

        const val DEFAULT_VISIT_CONCURRENCY = RouterConfig.DEFAULT_VISIT_CONCURRENCY

        /** How often a paused walk looks at the ingest queue again. */
        const val PAUSE_POLL_MS = 250L

        /** The `doing` sentences. Each names what the visit is for and how, since neither implies the other. */
        const val STAGE_PAGING = "catching up (paging)"
        const val STAGE_REFETCHING = "re-fetching the past (paging)"

        /** How often one leg's walk may learn or forget the lens waiver inside one visit. */
        const val MAX_WAIVER_FLIPS = 2

        const val STAGE_NEGENTROPY = "negentropy sync of the past"
        const val STAGE_RETRACTING = "negentropy sync of the provider's own records"
        const val STAGE_TAILING = "holding a live tail"
        const val STAGE_CLAIMING = "claiming the socket"
        const val STAGE_ASKING = "checking what this ask still owes"
        const val STAGE_FINISHING = "draining queued heals, then the tail"
        const val STAGE_PAUSED = "paused: waiting for our ingest queue to drain"
        const val STAGE_AWAITING_STORE = "walk read, waiting for the store's verdicts on its events"

        /** The pool's four workloads, as the `pool` word on every published row. */
        const val POOL_LIVE = "live"
        const val POOL_CATCHING_UP = "catching-up"
        const val POOL_REFETCHING = "re-fetching"
        const val POOL_NEGENTROPY = "negentropy"

        /** The fifth budgeted job: a stream's dial width. Appears in the limits, never on a row. */
        const val JOB_VISITING = "visiting"

        internal val CLAIMING = Stage(null, STAGE_CLAIMING)
        internal val ASKING = Stage(null, STAGE_ASKING)
        internal val CATCHING_UP = Stage(POOL_CATCHING_UP, STAGE_PAGING)
        internal val REFETCHING = Stage(POOL_REFETCHING, STAGE_REFETCHING)
        internal val NEGENTROPY = Stage(POOL_NEGENTROPY, STAGE_NEGENTROPY)
        internal val RETRACTING = Stage(POOL_NEGENTROPY, STAGE_RETRACTING)
        internal val FINISHING = Stage(null, STAGE_FINISHING)
        internal val TAILING = Stage(POOL_LIVE, STAGE_TAILING)

        /**
         * Whether a leg walks time the band already covers (a re-fetch) rather than time
         * outside it (a catch-up). Judged against the leg's own kinds, because a band holds one
         * span per kind; strict on both edges, because ordinary legs touch the band at its edges.
         */
        internal fun rewalksCovered(
            leg: Filter,
            covered: SyncCoverage.Band?,
        ): Boolean {
            if (covered == null || covered.spans.isEmpty()) return false
            val mine = leg.kinds?.mapNotNull { covered.spans[it] } ?: covered.spans.values.toList()
            if (mine.isEmpty()) return false
            val from = leg.since ?: SyncCoverage.PLAUSIBLE_FLOOR
            val to = leg.until ?: Long.MAX_VALUE
            return from < mine.maxOf { it.max } && to > mine.minOf { it.min }
        }

        internal const val SCHEDULE_CACHE_MS = 60_000L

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

        /** A visit turned away before dialling retries this soon; it cost nothing, so it earns no wait. */
        const val TURNED_AWAY_RETRY_MS = 5_000L

        const val YIELD_HALVES_THE_WAIT = 50.0

        const val YIELD_HALF_LIFE_MS = 60L * 60 * 1000

        const val EMPTY_ROSTER_RETRY_MS = 60_000L

        const val PHASE_FLUSH_MS = 1_000L

        /** Events land at a relay after their `created_at`, so a tail opened at `now` would miss some. */
        const val TAIL_OVERLAP_SECONDS = 60L

        /** How often a tail's stored `since` follows its deliveries; at most this much more is re-asked on a reconnect. */
        const val TAIL_ADVANCE_MS = 60_000L

        /** A tail with no event for this long is closed and its unit revisited, whether or not the socket is up. */
        const val TAIL_SILENCE_CLOSE_MS = 15L * 60 * 1000

        /** How often the open tails are checked against [TAIL_SILENCE_CLOSE_MS]. */
        const val TAIL_SILENCE_CHECK_MS = 60_000L
    }
}
