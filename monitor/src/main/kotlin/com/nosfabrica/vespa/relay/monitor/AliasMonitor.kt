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

import com.nosfabrica.vespa.relay.progress.Processors
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.selects.onTimeout
import kotlinx.coroutines.selects.select

/** Which run a pass is part of. [label] is published: charts and the status page read it. */
enum class RunKind(
    val label: String,
) {
    /** Every candidate, on the sweep's clock. */
    SWEEP("all streams"),

    /** Only the urls named since the lane last looked. */
    FAST_LANE("fast lane"),

    /** Only the urls an earlier run dialled, or was to, while our own side was failing. */
    REDIAL("redial"),
}

/**
 * The monitor's clock: a sweep of every [passes] entry over the candidate set, a fast lane over the
 * urls named since its last look, a replay of the writes the store did not take, and a redial of the urls an outage
 * of ours spoiled. All run on
 * one scheduler coroutine, so none overlaps another: the passes edit one record per url by read-modify-write.
 */
class AliasMonitor(
    /** Run over each sweep's urls in this order. */
    private val passes: List<Pass>,
    private val scope: CoroutineScope,
    private val intervalMs: Long = DEFAULT_INTERVAL_MS,
    private val startupDelayMs: Long = DEFAULT_STARTUP_DELAY_MS,
    private val emptyRetryMs: Long = DEFAULT_EMPTY_RETRY_MS,
    /** The wait after a sweep one of whose passes failed, doubled for each in a row and never past [intervalMs]. */
    private val failedRetryMs: Long = DEFAULT_FAILED_RETRY_MS,
    /** Where the candidate set comes from; null measures nothing. */
    private val source: CandidateSource? = null,
    /** How often the fast lane looks for newly named urls. Null, or an empty [fastLanePasses], turns it off. */
    private val fastLaneEveryMs: Long? = null,
    private val fastLanePasses: List<Pass> = emptyList(),
    /** How often a pass's writes the store did not take are replayed; null turns it off. */
    private val retryEveryMs: Long? = DEFAULT_RETRY_MS,
    /** Run over the urls [passes] are still owed a dial for; the first wait is [retryEveryMs], doubled by each redial until the next sweep. */
    private val redialPasses: List<Pass> = emptyList(),
    /** Brackets each sweep, so its reads of our own records come off one walk; the lane and the retry read the store. */
    private val sweepRecords: SweepRecords = SweepRecords.NONE,
    private val nowMs: () -> Long = System::currentTimeMillis,
) {
    /** Starts and ends what one sweep reads our own records from. */
    interface SweepRecords {
        fun begin()

        fun end()

        companion object {
            val NONE =
                object : SweepRecords {
                    override fun begin() = Unit

                    override fun end() = Unit
                }
        }
    }

    /** One pass over one run's urls, returning how many verdicts it learned. */
    fun interface Pass {
        suspend fun measure(
            kind: RunKind,
            candidates: List<NormalizedRelayUrl>,
        ): Int

        /**
         * The pass's progress row, or null. The monitor writes the clock to it and the pass writes
         * the work.
         */
        val progress: Processors.Handle? get() = null

        /** Replay the writes the store did not take; returns how many landed. Never dials. */
        suspend fun flushPending(): Int = 0

        /** The urls whose last run proved nothing because our own side was failing. Read between runs. */
        fun owed(): Set<NormalizedRelayUrl> = emptySet()
    }

    /** Where the candidate set comes from. */
    interface CandidateSource {
        /** Every url worth measuring, across every configured stream. */
        suspend fun candidates(): List<NormalizedRelayUrl>

        /** The derivation's own progress row, or null; [candidates] walks the whole store. */
        val progress: Processors.Handle? get() = null

        /**
         * Only the urls named by relay-list events whose `created_at` is at or after [since], so a list
         * arriving backdated is left to the sweep. Throws when the lists could not be read; the default is a no-op.
         */
        suspend fun candidatesSince(since: Long): List<NormalizedRelayUrl> = emptyList()

        /** When the last [candidates] that read every relay list began, in epoch seconds; null before one has. */
        val listsReadFromSec: Long? get() = null
    }

    /** How a sweep ended, which is what the next one's time turns on. */
    enum class Sweep {
        /** Nothing to measure: no source, a cold store, or a derivation that failed. */
        EMPTY,

        /** A pass threw or could not read its standing verdicts, so some urls went unmeasured. */
        FAILED,

        COMPLETED,
    }

    /** What the scheduler runs when its clock comes due. */
    private enum class Job { SWEEP, FAST_LANE, RETRY, REDIAL }

    /** When the next sweep is due, in epoch millis, or null while one runs. Read by the status page. */
    @Volatile
    private var dueAtMs: Long? = null

    /** When the last completed sweep began reading the relay lists; a failed one graded nothing the lane may skip. */
    private var gradedFromSec: Long? = null

    /** Start the scheduler. Calling it twice launches two, which would overlap. */
    fun start(): AliasMonitor {
        val firstSweepAt = nowMs() + startupDelayMs
        // Registered before the first sleep, so silence never reads as "not configured".
        dueAtMs = firstSweepAt
        source?.progress?.let { p ->
            p.nextPassAt { dueAtMs }
            p.phase(Processors.IDLE)
        }
        for (pass in passes) {
            pass.progress?.nextPassAt { dueAtMs }
            pass.progress?.phase(Processors.IDLE)
        }
        scope.launch { schedule(firstSweepAt) }
        return this
    }

    /**
     * Every sweep, lane tick and retry, one at a time, the earliest due first. A clock that comes due
     * while another job runs is one tick, run once afterwards, however many periods it missed.
     */
    @OptIn(ExperimentalCoroutinesApi::class)
    private suspend fun schedule(firstSweepAt: Long) {
        var sweepAt = firstSweepAt
        var failedInARow = 0
        val laneEveryMs = fastLaneEveryMs?.takeIf { fastLanePasses.isNotEmpty() && source != null }
        var laneAt = laneEveryMs?.let { firstSweepAt + it }
        // From the boot, not from zero: everything older is the sweep's.
        var lastLookSec = firstSweepAt / 1000
        // Off the sweep's clock: a store that recovers minutes after a batch failed should not wait hours.
        val retryMs = retryEveryMs
        var retryAt = retryMs?.let { nowMs() + it }
        val redial = retryMs?.takeIf { redialPasses.isNotEmpty() }?.let { RedialClock(it) }
        while (true) {
            // Biased to the first clause, so a sweep due beside a lane tick runs first.
            val job =
                select {
                    onTimeout(untilMs(sweepAt)) { Job.SWEEP }
                    laneAt?.let { onTimeout(untilMs(it)) { Job.FAST_LANE } }
                    retryAt?.let { onTimeout(untilMs(it)) { Job.RETRY } }
                    redial?.atMs?.let { onTimeout(untilMs(it)) { Job.REDIAL } }
                }
            when (job) {
                Job.SWEEP -> {
                    // Unset while it runs, so a running sweep does not read as a late one.
                    dueAtMs = null
                    val ended = guarded("sweep") { runPass() } ?: Sweep.EMPTY
                    failedInARow = if (ended == Sweep.FAILED) failedInARow + 1 else 0
                    sweepAt =
                        nowMs() +
                        when (ended) {
                            Sweep.EMPTY -> emptyRetryMs
                            Sweep.FAILED -> failedWaitMs(failedInARow)
                            Sweep.COMPLETED -> intervalMs
                        }
                    dueAtMs = sweepAt
                }

                Job.FAST_LANE -> {
                    // Taken before the read: a list created during it is in the next window, whether or not this one saw it.
                    val lookingAt = nowMs() / 1000
                    // Advanced only past a tick whose read and every pass completed, so a failed one's window is looked at again.
                    if (guarded("fast lane") { runFastLane(lastLookSec) } == true) lastLookSec = lookingAt
                    laneAt = laneEveryMs?.let { nowMs() + it }
                }

                Job.RETRY -> {
                    guarded("pending write retry") { flushPending() }
                    retryAt = retryMs?.let { nowMs() + it }
                }

                Job.REDIAL -> {
                    guarded("redial") { runRedial() }
                }
            }
            redial?.after(job)
        }
    }

    /** When the owed urls are dialled again. */
    private inner class RedialClock(
        private val firstWaitMs: Long,
    ) {
        private var waitMs = firstWaitMs

        /** Null while nothing is owed. */
        var atMs: Long? = null
            private set

        /** [job] has run: it may have paid what was owed, or owe more. */
        fun after(job: Job) {
            // Doubling, because each one dials every url owed, and an outage may last.
            waitMs =
                if (job == Job.REDIAL) {
                    minOf(waitMs * 2, intervalMs)
                } else if (job == Job.SWEEP) {
                    firstWaitMs
                } else {
                    waitMs
                }
            atMs =
                when {
                    owed().isEmpty() -> null
                    job == Job.REDIAL || job == Job.SWEEP -> nowMs() + waitMs
                    else -> atMs ?: (nowMs() + waitMs)
                }
        }
    }

    private fun owed(): Set<NormalizedRelayUrl> = passes.flatMapTo(LinkedHashSet()) { it.owed() }

    /** The owed urls through every [redialPasses] entry in order; what a pass could not dial this time either it owes again. */
    suspend fun runRedial(): Boolean {
        val urls = owed().toList()
        if (urls.isEmpty()) return true
        System.err.println("monitor: redial — ${urls.size} url(s) our own side failed on, or that went quiet, dialled again")
        return runEach(redialPasses, RunKind.REDIAL, urls)
    }

    private fun untilMs(atMs: Long): Long = atMs - nowMs()

    /** Doubling, because each retry dials every url the passes before the failed one still owe a verdict. */
    private fun failedWaitMs(inARow: Int): Long {
        var wait = failedRetryMs
        repeat(inARow - 1) { if (wait < intervalMs) wait *= 2 }
        return minOf(wait, intervalMs)
    }

    /**
     * Runs [work], logging anything it throws but a [StandingUnread], which its pass already said; null when it threw.
     * Only this coroutine's own cancellation propagates.
     */
    private suspend fun <T> guarded(
        what: String,
        work: suspend () -> T,
    ): T? =
        try {
            work()
        } catch (e: Exception) {
            // A CancellationException while this coroutine is still active is someone else's, so one failure.
            currentCoroutineContext().ensureActive()
            if (e !is StandingUnread) System.err.println("monitor: $what failed: ${e.javaClass.simpleName}: ${e.message?.take(80)}")
            null
        }

    /** Every pass's pending writes, one pass at a time and each guarded. */
    suspend fun flushPending(): Int {
        var landed = 0
        for (pass in (passes + fastLanePasses).distinct()) {
            landed += guarded("pending write retry") { pass.flushPending() } ?: 0
        }
        return landed
    }

    /** One lane tick: the urls named since [sinceSec], through every [fastLanePasses] entry in order. True when every pass completed. */
    suspend fun runFastLane(sinceSec: Long): Boolean {
        val src = source ?: return true
        // Never behind the last completed sweep's read: what it saw is graded, and a read outage must not grow the window without bound.
        val fresh = src.candidatesSince(maxOf(sinceSec, gradedFromSec ?: sinceSec))
        if (fresh.isEmpty()) return true
        System.err.println("monitor: fast lane — ${fresh.size} url(s) named since the last look")
        return runEach(fastLanePasses, RunKind.FAST_LANE, fresh)
    }

    /** One sweep: derive the candidate set, then run every pass over it in order. */
    suspend fun runPass(): Sweep {
        sweepRecords.begin()
        try {
            // Derived now, so no stream's discovery clock decides what this pass sees.
            val urls = source?.let { derive(it) }.orEmpty()
            val completed = runEach(passes, RunKind.SWEEP, urls)
            if (urls.isEmpty()) return Sweep.EMPTY
            if (!completed) return Sweep.FAILED
            gradedFromSec = source?.listsReadFromSec
            return Sweep.COMPLETED
        } finally {
            sweepRecords.end()
        }
    }

    /** The sweep's candidate set off [src], bracketed on its row; empty when the derivation failed. */
    private suspend fun derive(src: CandidateSource): List<NormalizedRelayUrl> {
        src.progress?.begin(Processors.COLLECTING)
        return try {
            src.candidates()
        } catch (e: Exception) {
            currentCoroutineContext().ensureActive()
            System.err.println("monitor: alias source failed to derive: ${e.message}")
            emptyList()
        } finally {
            src.progress?.finish()
        }
    }

    /**
     * [pass]es over [urls] in order, each guarded so one failing does not cost the passes after it; true when none failed.
     * Every row's clock is stamped, an empty sweep's included; only urls are measured.
     */
    private suspend fun runEach(
        passes: List<Pass>,
        kind: RunKind,
        urls: List<NormalizedRelayUrl>,
    ): Boolean {
        var completed = true
        for (pass in passes) {
            guarded("${kind.label} pass") {
                pass.progress?.begin()
                try {
                    // Empty, not "fewer than two": the per-url passes grade a lone url, and the fold refuses a world of one itself.
                    if (urls.isEmpty()) 0 else pass.measure(kind, urls)
                } finally {
                    // A cancelled or thrown pass still stamps its clock.
                    pass.progress?.finish()
                }
            } ?: run { completed = false }
        }
        return completed
    }

    companion object {
        /** Matches the default stream refresh. */
        const val DEFAULT_INTERVAL_MS = 6L * 60 * 60 * 1000

        /** So the first pass competes with downloads rather than every stream's opening burst. */
        const val DEFAULT_STARTUP_DELAY_MS = 2L * 60 * 1000

        /** The retry when a cold store has nothing to derive from yet. */
        const val DEFAULT_EMPTY_RETRY_MS = 60L * 1000

        /** The first retry of a sweep that failed; it dials, so it waits longer than an empty one's. */
        const val DEFAULT_FAILED_RETRY_MS = 5L * 60 * 1000

        /** How often unwritten verdicts are replayed: short against a sweep, long against a write's own deadline. */
        const val DEFAULT_RETRY_MS = 5L * 60 * 1000
    }
}
