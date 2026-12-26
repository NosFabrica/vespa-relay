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

import com.nosfabrica.vespa.relay.config.SyncTier
import com.nosfabrica.vespa.relay.ingest.IngestAcks
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.PagedFetchResult
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.SyncCoverage
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl

/**
 * Walks what an ask still owes at one relay, newest first, recording a band only over ground that
 * was read and stored. Learns from a refusal what the relay takes, and asks again as it takes it.
 */
internal class CatchUp(
    private val asks: RelayAsks,
    private val pager: StallPager,
    private val bands: SyncBands,
    private val intake: VisitIntake,
    private val limits: PoolLimits,
    private val timing: VisitTiming,
) {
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
    suspend fun walk(
        ask: RosterBuilder.Ask,
        url: NormalizedRelayUrl,
        ongoingVisit: OngoingVisit,
    ): Refusal? {
        val tiers = SyncBands.catchUpBands(ask.stream)
        val now = timing.nowMs() / 1000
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
            val stage = if (rewalksCovered(leg, covered)) Stage.REFETCHING else Stage.CATCHING_UP
            // Only a re-fetch pays a cap; a catch-up is already bounded by the dial width.
            // A refused permit skips the leg: it stays outstanding for the next visit.
            val hold =
                if (stage.pool == VisitPool.POOL_REFETCHING) {
                    limits.tryHold(stream.name, VisitPool.POOL_REFETCHING) ?: continue
                } else {
                    null
                }
            ongoingVisit.stage = stage
            val flooredLeg = leg.flooredForPaging()
            try {
                var narrowings = 0
                var waiverFlips = 0
                while (true) {
                    val askedWaived = asks.waivers.waives(url)
                    val refusal = walkLeg(ask, url, key, flooredLeg, floor, ongoingVisit) ?: break
                    // A refusal of ours has no width or waiver to learn.
                    val said = saidAbout(refusal, url)
                    if (narrowings < MAX_NARROWINGS && asks.widths.learn(url, said, refusal.filter.kinds?.size ?: 0)) {
                        narrowings++
                        System.err.println(
                            "router: visit ${stream.name} ${url.url} — the relay refused a " +
                                "${refusal.filter.kinds?.size}-kind filter; asking in chunks of ${asks.widths.capFor(url)} from here",
                        )
                        continue
                    }
                    // A NOTICE-only refusal reaches `said` only as its head; the gate's listener heard it whole.
                    val learned = asks.waivers.learn(url, said) || (!askedWaived && asks.waivers.waives(url))
                    // The waiver changes at most twice per leg, so a relay alternating the two refusals cannot loop it.
                    if (waiverFlips < MAX_WAIVER_FLIPS && (learned || asks.waivers.unlearn(url, said))) {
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
        for (chunk in asks.widths.chunk(url, flooredLeg)) {
            var seenMin: Long? = null
            var seenMax: Long? = null
            val seenByKind = mutableMapOf<Int, SyncCoverage.Span>()
            // Per chunk: the depth only decreases, so a stale value would hide a shallower walk.
            ongoingVisit.pagingUntil = null
            // The band waits for the store: see [IngestAcks].
            val acks = IngestAcks()
            val onEvent: suspend (Event) -> Unit = { event ->
                intake.arrived(url, ongoingVisit)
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
                    intake.submit(ask, url, event, acks.track(event.createdAt.takeIf { SyncCoverage.isPlausible(it) }))
                }
            }
            // Stamped before the REQ goes out: a complaint older than this belongs to an earlier ask.
            val askedAtMs = timing.nowMs()
            val sampling = asks.pages.arm(url, chunk)
            val paged =
                try {
                    pager.page(url, chunk, ongoingVisit, onEvent)
                } finally {
                    asks.pages.free(sampling)
                }
            val walked = paged.walked
            // OUR STALL ENDS THE VISIT, delivered events or not. The pause could not get the walk
            // going again, so every further chunk, leg and band would park against the same queue
            // — each another idle window and pause while holding this visit's permit and socket
            // claim. No band for the cut either: awaiting its acks would wait on that same queue
            // (the hook that parked is at its back), and a catch-up's cut keeps a band only where
            // it touches the one held, which is rarely. The ground is asked again next visit.
            if (paged.ours || WalkEnding.refusedOutright(walked)) {
                // No band for a refused chunk: nothing was walked.
                return Refusal(
                    walked.end,
                    chunk,
                    askedAtMs,
                    asks.pages.render(sampling, walked.downloaded),
                    ours = paged.ours,
                    said = RelayComplaints.wordsIn(walked),
                )
            }
            val verdicts = intake.storedAll(acks, stream.name, url, ongoingVisit)
            val walkedTop = chunk.until ?: (askedAtMs / 1000)
            if (verdicts is IngestAcks.Verdicts.Unanswered) {
                recordAboveUnconfirmed(key, url, ask.filter, seenByKind, walkedTop, verdicts.newestUnconfirmed)
                // Every further chunk would wait on the same silent store.
                return Refusal(walked.end, chunk, askedAtMs, unstored = true)
            }
            if (verdicts is IngestAcks.Verdicts.Failed) {
                // Read to the end or not, ground whose events did not reach the store is not covered.
                ongoingVisit.lastActivityMs = timing.nowMs()
                recordAboveUnconfirmed(key, url, ask.filter, seenByKind, walkedTop, verdicts.newestUnconfirmed)
            } else if (WalkEnding.readToTheEnd(walked)) {
                // An answered ask is the relay responding, whether or not it had anything to send.
                ongoingVisit.lastActivityMs = timing.nowMs()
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

    /**
     * What the relay said about [refusal]: the walk's own result first, else what a listener heard,
     * which is the only way a NOTICE-only refusal is heard. A stall of ours has no sentence.
     */
    private suspend fun saidAbout(
        refusal: Refusal,
        url: NormalizedRelayUrl,
    ): String? {
        if (refusal.reason.ours) return null
        return refusal.said ?: asks.complaints.awaitSince(url, refusal.askedAtMs)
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

    companion object {
        /** How often one leg's walk may learn or forget the lens waiver inside one visit. */
        const val MAX_WAIVER_FLIPS = 2

        /**
         * Whether a leg walks time the band already covers (a re-fetch) rather than time
         * outside it (a catch-up). Judged against the leg's own kinds, because a band holds one
         * span per kind; strict on both edges, because ordinary legs touch the band at its edges.
         */
        fun rewalksCovered(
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
    }
}
