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

import com.nosfabrica.vespa.relay.ingest.IngestPipeline
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.PagedFetchResult
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.SyncCoverage
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import kotlinx.coroutines.delay

/**
 * [RelayReads.page] for a walk our own full ingest queue may silence: a hook of ours parked in
 * that queue silences every subscription on its socket, so the relay is not to blame for the quiet.
 */
internal class StallPager(
    private val reads: RelayReads,
    private val ingest: IngestPipeline,
    private val counters: PoolCounters,
    private val timing: VisitTiming,
) {
    /** A walk through [page]: the pager's last answer, and whether our own queue ended it. */
    class Paged(
        val walked: PagedFetchResult,
        /**
         * The walk stopped on a stall of OURS — a hook parked in the full ingest queue when it went
         * quiet — that the pause could not get past. Decided when each stall is seen, before any
         * waiting: by the time a pause gives up, the hook may have got in while the queue stayed
         * above half, and asking again then filed our own stall as the relay's silence.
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
     * duplicates. And every pause of ONE walk draws on the one [VisitTiming.pauseLimitMs] budget, never a
     * fresh one per pause. Either way the walk then ends as ours ([Paged.ours]).
     *
     * The count is of DISTINCT events: the resume is inclusive at the second it starts from, so
     * the relay serves that second's delivered events again, and they are dropped here instead of
     * being counted, credited to the relay and submitted a second time.
     */
    suspend fun page(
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
            if (!(WalkEnding.stalledByUs(walked.end) && ingest.parkedOn(url) > 0)) return Paged(walked, ours = false)
            val cursor = ongoingVisit.pagingUntil
            // A limit'd ask is not resumed: a re-ask from the cursor would count its limit again.
            val moved = cursor != null && (resumedAt == null || cursor < resumedAt)
            if (chunk.limit != null || !moved) return Paged(walked, ours = true)
            val waited = ongoingVisit.waiting(Stage.PAUSED) { awaitIngestRoom(timing.pauseLimitMs - pausedMs) }
            // The wait was ours, not the relay's silence, whichever way it ended: left stale, the
            // visit's next ask read it as the relay quiet past `quietGiveUpMs` (abortedGaveUp).
            ongoingVisit.lastActivityMs = timing.nowMs()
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
        val start = timing.nowMs()
        while (!ingest.hasHeadroom()) {
            if (timing.nowMs() - start >= budgetMs) return null
            delay(PAUSE_POLL_MS)
        }
        return timing.nowMs() - start
    }

    private companion object {
        /** How often a paused walk looks at the ingest queue again. */
        const val PAUSE_POLL_MS = 250L
    }
}
