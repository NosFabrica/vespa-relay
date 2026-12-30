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
import com.nosfabrica.vespa.relay.config.SyncTier
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl

/** A visit's audit slot: which band is due, the permit and the claim it runs on, and what its outcome records. */
internal class AuditRunner(
    private val schedule: AuditSchedule,
    private val bands: SyncBands,
    private val pager: NegentropyPager,
    /** The deleteMissing comparison, run in a retracting stream's slot; null for the probes. */
    private val retraction: RetractionAudit?,
    private val limits: PoolLimits,
    private val intake: VisitIntake,
    private val counters: PoolCounters,
    private val timing: VisitTiming,
) {
    /**
     * Runs the audit this ask is due, if any: the deleteMissing comparison for a retracting
     * stream, the plain history sweep otherwise. A relay the monitor measured as not answering
     * NEG-OPEN is skipped; unmeasured relays are still tried.
     */
    suspend fun runIfDue(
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
        val now = timing.nowMs() / 1000
        // Dueness (read-only), then the cap, then the claim: any other order spends a permit or an
        // attempt on work that never runs.
        val due =
            SyncTier
                .tile(tiers)
                .filter { (tier, _, _) -> schedule.isDue(ask, url, tier.everySeconds, now, SyncTier.bandIdOf(tiers, tier)) }
                // Longest unattempted first, youngest first between equals: a band always due must not starve the older ones.
                .sortedBy { (tier, _, _) -> schedule.attemptedAt(ask, url, SyncTier.bandIdOf(tiers, tier)) }
        if (due.isEmpty()) return
        val hold = limits.tryHold(ask.stream.name, VisitPool.POOL_NEGENTROPY) ?: return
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
        ongoingVisit.stage = Stage.NEGENTROPY
        val window = ask.filter.windowed(olderEdge, newerEdge, now)
        val turnedAway = limits.deferred(stream.name, VisitPool.POOL_NEGENTROPY)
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
                onProgress = { _, _ -> ongoingVisit.lastActivityMs = timing.nowMs() },
                // The window's `since`: how far back the audit has got, like a paging cursor.
                onWindow = { since, _ ->
                    ongoingVisit.lastActivityMs = timing.nowMs()
                    ongoingVisit.pagingUntil = since
                },
                awaitStored = { intake.storedAll(it, stream.name, url, ongoingVisit) },
                othersWait = { limits.deferred(stream.name, VisitPool.POOL_NEGENTROPY) > turnedAway },
            ) { event ->
                received++
                intake.arrived(url, ongoingVisit)
                if (ask.filter.match(event)) {
                    intake.submit(ask, url, event, track())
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
        } else if (outcome.stoppedByUs) {
            bands.asks.releaseAttempt(stream.name, url, ask.filter, band)
        } else if (outcome.negentropyUsable && outcome.refusedWindows > 0 && !outcome.advanced) {
            // Nothing new was read and the relay refused what is left: wait longer before asking again.
            bands.asks.noteIncompleteAudit(stream.name, url, ask.filter, band, auditStarted)
        }
        System.err.println(
            "router: audit ${stream.name}${if (band.isEmpty()) "" else " [$band]"} ${url.url} — $received event(s) recovered, " +
                (
                    if (outcome.complete) {
                        "history verified"
                    } else if (outcome.stoppedByUs) {
                        "stopped by us, resumes at the next visit"
                    } else if (outcome.negentropyUsable) {
                        "incomplete"
                    } else {
                        "incomplete — the relay would not open negentropy (${outcome.failure?.detail?.take(80)})"
                    }
                ) +
                (if (outcome.refusedWindows > 0) ", ${outcome.refusedWindows} window(s) REFUSED and not claimed" else "") +
                (if (outcome.unstoredWindows > 0) ", ${outcome.unstoredWindows} window(s) read but not stored and not claimed" else "") +
                ", ${outcome.reconciledWindows} window(s) reconciled (${outcome.listedWindows} by the relay's list) and ${outcome.pagedWindows} paged" +
                " in ${outcome.tookMs / 1_000}s, ${outcome.localMs / 1_000}s of it our own id reads" +
                ", last verified ${verifiedBefore?.let { "${auditStarted - it}s ago" } ?: "never"}",
        )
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
        ongoingVisit.stage = Stage.RETRACTING
        retraction.reconcileAndDelete(
            ask.stream,
            url,
            ask.filter,
            sharedAuthors,
            onActivity = { ongoingVisit.lastActivityMs = timing.nowMs() },
            verdictWaitMs = timing.quietGiveUpMs,
        ) { intake.arrived(url, ongoingVisit) }
        counters.retractionsRun.incrementAndGet()
    }
}
