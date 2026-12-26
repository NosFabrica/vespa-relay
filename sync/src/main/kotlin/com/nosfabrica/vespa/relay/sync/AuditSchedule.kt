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
import com.nosfabrica.vespa.relay.config.SyncStream
import com.nosfabrica.vespa.relay.config.SyncTier
import com.nosfabrica.vespa.relay.status.StreamPhases
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl

/**
 * When an ask's audit comes due, as one value: not scheduled, never run, a time, or cannot run,
 * the last meaning the relay will not open negentropy for it, so it is never counted as a backlog.
 */
@JvmInline
internal value class AuditClock private constructor(
    private val at: Long,
) {
    /** Whether this ask is audited at all. It still is when it [cannotRun]; that is the point. */
    val scheduled: Boolean get() = at != UNSCHEDULED

    /** Scheduled but never yet run, so always due. */
    val neverRun: Boolean get() = at == NEVER_RUN

    /** Scheduled, and no sweep of it can happen: the relay will not open negentropy for this ask. */
    val cannotRun: Boolean get() = at == CANNOT_RUN

    /** Due by [now]? Never for an unscheduled ask or one that cannot run; always for one never run. */
    fun dueBy(now: Long): Boolean = scheduled && !cannotRun && (neverRun || at <= now)

    /** The time it comes due, for a countdown; null where there is no one time to count down to. */
    val dueAt: Long? get() = if (!scheduled || neverRun || cannotRun) null else at

    companion object {
        private const val UNSCHEDULED = Long.MAX_VALUE
        private const val NEVER_RUN = Long.MIN_VALUE
        private const val CANNOT_RUN = Long.MIN_VALUE + 1

        /** Nothing audits this ask: never due, and never a backlog either. */
        val NOT_SCHEDULED = AuditClock(UNSCHEDULED)

        /** Scheduled and never run. */
        val NEVER_AUDITED = AuditClock(NEVER_RUN)

        /** Scheduled, and impossible: counted in its own column, never as a backlog. */
        val CANNOT_BE_RUN = AuditClock(CANNOT_RUN)

        /** A time, or [NEVER_AUDITED] where the band has no clock yet. */
        fun of(dueAt: Long?): AuditClock = if (dueAt == null) NEVER_AUDITED else AuditClock(dueAt)
    }
}

/**
 * When each stream's scheduled re-reads of the past come due, and how much is waiting behind
 * them. The one place `deleteMissing` decides which clock schedules an ask.
 */
internal class AuditSchedule(
    private val streams: List<SyncStream>,
    private val bands: SyncBands,
    private val retraction: RetractionAudit?,
) {
    /**
     * Which clock schedules this ask's audit. A `deleteMissing` stream stamps its clock on the
     * ask's owned-kind projection, so the full ask's band clock would never advance.
     */
    fun clockFor(
        ask: RosterBuilder.Ask,
        url: NormalizedRelayUrl,
        negentropySyncThePastSeconds: Long,
        band: String = "",
        /**
         * The instant the whole reading is taken at. Threaded rather than defaulted per call:
         * the impossible verdict lapses on a clock, and a page that computed dueness at one
         * instant and impossibility at another would report a state that never existed.
         */
        now: Long = System.currentTimeMillis() / 1000,
    ): AuditClock {
        // Before any clock: a band no sweep can walk has no due time to compute, and a due time
        // computed for it would read as a backlog that nothing will ever drain.
        if (bands.asks.cannotReconcile(ask.stream.name, url, ask.filter, band, now)) return AuditClock.CANNOT_BE_RUN
        // The pool skips an unreadable ask whole, its audit included.
        if (bands.asks.unreadable(ask.stream.name, url, ask.filter, now) != null) return AuditClock.CANNOT_BE_RUN
        if (ask.stream.deleteMissing == DeleteMissing.OFF) {
            return AuditClock.of(bands.asks.auditDueAt(ask.stream.name, url, ask.filter, negentropySyncThePastSeconds, band))
        }
        val r = retraction ?: return AuditClock.NOT_SCHEDULED
        return r.auditClock(ask.stream, url, ask.filter, negentropySyncThePastSeconds)
    }

    /**
     * Would an audit run for this ask now, without stamping anything? Ignores
     * `attemptSpacingSeconds`, so `claimAudit` may still turn the ask away a moment later.
     */
    fun isDue(
        ask: RosterBuilder.Ask,
        url: NormalizedRelayUrl,
        negentropySyncThePastSeconds: Long,
        now: Long,
        band: String = "",
    ): Boolean = clockFor(ask, url, negentropySyncThePastSeconds, band, now).dueBy(now)

    /** When this ask's audit of [band] was last attempted, on the filter its clock is kept under; 0 when never. */
    fun attemptedAt(
        ask: RosterBuilder.Ask,
        url: NormalizedRelayUrl,
        band: String,
    ): Long {
        val filter = if (ask.stream.deleteMissing == DeleteMissing.OFF) ask.filter else retraction?.ownedAskOf(ask.stream, ask.filter) ?: return 0L
        return bands.asks.auditAttemptedAt(ask.stream.name, url, filter, band)
    }

    /** One pass over the roster for every stream at once; the caller caches the result. */
    fun rows(
        roster: Map<NormalizedRelayUrl, Map<String, RosterBuilder.UnitAsks>>,
        nowSec: Long,
    ): Map<String, List<StreamPhases.Scheduled>> {
        // Keyed by stream and the band inside it: a banded stream gets a row per band, and its
        // bands are on different clocks, so one tally over all of them would report neither.
        val audits = HashMap<Pair<String, String>, Tally>()
        val refetches = HashMap<Pair<String, String>, Tally>()
        val byName = streams.associateBy { it.name }
        for ((url, byStream) in roster) {
            for ((name, unit) in byStream) {
                val stream = byName[name] ?: continue
                val auditTiers = stream.negentropySchedule
                val refetchTiers = refetchBandsOf(stream)
                for (ask in unit.asks) {
                    for (tier in auditTiers) {
                        val band = SyncTier.bandIdOf(auditTiers, tier)
                        // An ask nothing schedules is left out rather than counted due forever.
                        val clock = clockFor(ask, url, tier.everySeconds, band, nowSec)
                        if (clock.scheduled) audits.getOrPut(name to band) { Tally(nowSec) }.add(clock)
                    }
                    for (tier in refetchTiers) {
                        val key = SyncTier.keyFor(name, refetchTiers, tier)
                        // Per band, not per stream: the knob and the tally are the band's.
                        if (bands.refetchThePastSecondsFor(key) == SyncBands.NEVER) continue
                        // The stream's own filter, the key the pool records under; a windowed one finds nothing.
                        val clock =
                            if (bands.asks.unreadable(name, url, ask.filter, nowSec) != null) {
                                AuditClock.CANNOT_BE_RUN
                            } else {
                                AuditClock.of(bands.refetchDueAt(key, url, ask.filter))
                            }
                        refetches.getOrPut(name to tier.id) { Tally(nowSec) }.add(clock)
                    }
                }
            }
        }
        val rows = HashMap<String, List<StreamPhases.Scheduled>>()
        for (stream in streams) {
            val out = mutableListOf<StreamPhases.Scheduled>()
            val auditTiers = stream.negentropySchedule
            for (tier in auditTiers) {
                val band = SyncTier.bandIdOf(auditTiers, tier)
                out += (audits[stream.name to band] ?: Tally(nowSec)).row(jobOf(VisitPool.POOL_NEGENTROPY, band), tier.everySeconds)
            }
            val refetchTiers = refetchBandsOf(stream)
            for (tier in refetchTiers) {
                val key = SyncTier.keyFor(stream.name, refetchTiers, tier)
                val period = bands.refetchThePastSecondsFor(key)
                if (period == SyncBands.NEVER) continue
                val band = SyncTier.bandIdOf(refetchTiers, tier)
                out += (refetches[stream.name to tier.id] ?: Tally(nowSec)).row(jobOf(VisitPool.POOL_REFETCHING, band), period)
            }
            rows[stream.name] = out
        }
        return rows
    }

    /** The same bands `catchUp` walks, or the page reports on a coverage nothing writes. */
    private fun refetchBandsOf(stream: SyncStream): List<SyncTier> = SyncBands.catchUpBands(stream)

    /** The pool word, band-qualified where a stream has more than one. */
    private fun jobOf(
        pool: String,
        band: String,
    ): String = if (band.isEmpty()) pool else "$pool $band"

    /** One job's asks sorted into due, never run and waiting, with the soonest of the waiting. */
    private class Tally(
        private val nowSec: Long,
    ) {
        var due = 0
        var neverRun = 0
        var waiting = 0
        var cannotRun = 0
        var soonest: Long? = null

        fun add(clock: AuditClock) {
            val dueAt = clock.dueAt
            when {
                // Before the null check, which an impossible band would also pass: it is not
                // never-run, because no visit of it can succeed.
                clock.cannotRun -> {
                    cannotRun++
                }

                // Never audited: due by definition, and counted apart from the overdue.
                dueAt == null -> {
                    neverRun++
                }

                dueAt <= nowSec -> {
                    due++
                }

                else -> {
                    waiting++
                    soonest = minOf(soonest ?: dueAt, dueAt)
                }
            }
        }

        fun row(
            job: String,
            everySec: Long,
        ) = StreamPhases.Scheduled(
            job = job,
            everySec = everySec,
            due = due,
            neverRun = neverRun,
            waiting = waiting,
            cannotRun = cannotRun,
            // Absent when nothing is waiting; a 0 would read as "due now".
            nextInSec = soonest?.let { (it - nowSec).coerceAtLeast(0) },
        )
    }
}
