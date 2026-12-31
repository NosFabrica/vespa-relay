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

import com.nosfabrica.vespa.relay.store.StoreCalls
import com.nosfabrica.vespa.relay.store.storeCall
import com.nosfabrica.vespa.relay.util.fmtCount
import com.nosfabrica.vespa.relay.util.nowSeconds
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.NegentropyLocalIndex
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.NegentropySyncException
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.SyncCoverage
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import com.vitorpamplona.quartz.nip01Core.store.IdAndTime

/** Sizes for the window stack, all counts of events; the pager turns them into `created_at` boundaries. */
internal data class NegPageTuning(
    /** Where a peer never asked before starts. */
    val target: Int = 100_000,
    /** The floor the learned target may shrink to; a peer refusing this refuses negentropy. */
    val minTarget: Int = 1_000,
    /** The ceiling it may grow to. */
    val maxTarget: Int = 1_000_000,
    /** How far below `now` a sweep stops; a window must be immutable to be checkpointed. */
    val slackSeconds: Long = 60,
    /** The most a sweep re-reads over plain REQs for windows negentropy dropped; the cursor resumes the rest. */
    val pagedEventsPerSweep: Int = 1_000_000,
    /**
     * How long a relay's sweeps page without opening negentropy after it dropped
     * [NegentropyPager.DROPS_BEFORE_PAGING_ONLY] windows in a row; then they try it again.
     */
    val pagingOnlySeconds: Long = 86_400,
    /** A window we hold more than this in asks for the relay's list first; under it, reading ours is as cheap. */
    val listFrom: Int = 20_000,
    /** The longest list taken: past it, or past 1/[oursPerListed] of ours, reading our own side costs less. */
    val maxListed: Int = 100_000,
    val oursPerListed: Int = 16,
    /** How long a sweep keeps its slot while another audit waits for one; the cursor resumes the rest. */
    val sliceMs: Long = 15 * 60_000,
)

/**
 * Quartz's [NegentropyLocalIndex.of] this store, each read booked on the visit's [StoreCalls]. A
 * count quartz could not get stays null, and is booked as failed rather than as an answer.
 */
internal class StoreWindowIndex(
    store: IEventStore,
) : HeldIndex {
    private val inner = NegentropyLocalIndex.of(store)

    override suspend fun count(window: Filter): Int? =
        try {
            storeCall(StoreCalls.CALLER_VISIT_NEGENTROPY, StoreCalls.OP_COUNT, StoreCalls.summarise(window)) {
                inner.count(window) ?: throw CountUnanswered
            }
        } catch (_: CountUnanswered) {
            null
        }

    // Booked apart from the count: this materialises every id in the window.
    override suspend fun entriesFor(window: Filter): List<IdAndTime> =
        storeCall(StoreCalls.CALLER_VISIT_NEGENTROPY, StoreCalls.OP_SNAPSHOT_IDS, StoreCalls.summarise(window)) {
            inner.entriesFor(window)
        }

    override suspend fun heldAmong(
        window: Filter,
        ids: List<String>,
        // Once each: a relay may name an id in two parts of a split window, and a negentropy set refuses a repeat.
    ): List<IdAndTime> = ids.distinct().chunked(IDS_PER_LOOKUP).flatMap { entriesFor(window.copy(ids = it)) }

    /** Carries quartz's null through [storeCall] as the failure it was; never escapes [count]. */
    private object CountUnanswered : Exception()

    private companion object {
        /** Ids per lookup, a by-id fetch's own batch. */
        const val IDS_PER_LOOKUP = 500
    }
}

/** The count the pager already took, handed to quartz's own sizing check instead of a second query. */
internal class PrimedIndex(
    private val inner: NegentropyLocalIndex,
    private val window: Filter,
    private val known: Int?,
) : NegentropyLocalIndex {
    override suspend fun count(window: Filter): Int? =
        if (known != null && window.since == this.window.since && window.until == this.window.until) {
            known
        } else {
            inner.count(window)
        }

    override suspend fun entriesFor(window: Filter): List<IdAndTime> = inner.entriesFor(window)
}

/** What one [NegentropyPager.sweep] did with one leg of one peer. */
internal class SweepOutcome(
    val downloaded: Int,
    val reconciledWindows: Int,
    val pagedWindows: Int,
    /** Every window was read and its events are stored; the caller may record a band for the leg. */
    val complete: Boolean,
    /** False when the first window could not reconcile; the caller should page [outstanding]. */
    val negentropyUsable: Boolean,
    /** The part of the leg this sweep has not covered, when [negentropyUsable] is false. */
    val outstanding: Filter?,
    val failure: NegentropySyncException?,
    /** Windows the relay refused the last-resort REQ for, and so were not claimed. */
    val refusedWindows: Int = 0,
    /** Windows read in full whose events the store did not all take, and so were not claimed. */
    val unstoredWindows: Int = 0,
    /** The cursor reaches further down than when the sweep began. */
    val advanced: Boolean = false,
    /** Stopped before its end for a reason of ours, not the relay's: the next visit may resume it at once. */
    val stoppedByUs: Boolean = false,
    /** Of [reconciledWindows], the ones read off the relay's own list. */
    val listedWindows: Int = 0,
    val tookMs: Long = 0,
    /** Of [tookMs], what our own counts and id reads took. */
    val localMs: Long = 0,
)

/**
 * Negentropy paging that sizes itself: a stack of `created_at` windows, bisected by count and
 * checkpointed per window. Windows pop strictly newest-first, so the finished region is one
 * contiguous slice growing down from the ceiling and the cursor can be one timestamp.
 */
internal class NegentropyPager(
    private val local: HeldIndex,
    private val peer: WindowSync,
    private val state: SweepState,
    private val tuning: NegPageTuning,
    /** What each relay said when it refused. Deaf for probes and tests. */
    private val complaints: RelayComplaints = RelayComplaints.DEAF,
    /** Why each window that could not reconcile failed, and how often. */
    private val drops: NegentropyDrops = NegentropyDrops(),
    /** Whether a hook of ours, parked in our full ingest queue, holds this relay's socket right now. */
    private val stalledByUs: (NormalizedRelayUrl) -> Boolean = { false },
    /** How many times such a hook was parked so far: quartz reports a lost download only once the others are in. */
    private val stallsSoFar: (NormalizedRelayUrl) -> Long = { 0L },
) {
    private val dense = DenseDrain(local, peer, drops)

    /** How far below `now` a sweep stops. */
    internal val slackSeconds: Long get() = tuning.slackSeconds

    /** Lets the sweep state forget what no relay on [relays] can use; see [SweepState.retain]. */
    fun retain(relays: Set<String>) = state.retain(relays)

    /**
     * Reconcile [leg] against [url], one right-sized window at a time. [stream] and [shape]
     * are the cursor's identity. Only `since`/`until` vary across windows: strfry matches a
     * declared negentropy tree by canonical filter JSON, so any other split is capped.
     */
    suspend fun sweep(
        stream: String,
        url: NormalizedRelayUrl,
        shape: Filter,
        leg: Filter,
        onProgress: ((Int, Int) -> Unit)? = null,
        /** (since, until) of each window reconciled; `since` only descends. */
        onWindow: ((Long, Long) -> Unit)? = null,
        /** The bounded wait for one window's verdicts, asked only of a window answered or last in line. */
        awaitStored: suspend (IngestAcks) -> IngestAcks.Verdicts = { it.awaitWithin(LEG_QUIET_GIVE_UP_MS) },
        /** Whether another audit was turned away since this one began; it then ends after [NegPageTuning.sliceMs]. */
        othersWait: () -> Boolean = { false },
        /** Runs on the acks of the window that read the event: a submission is tracked there or the cursor outruns the store. */
        onEvent: suspend IngestAcks.(Event) -> Unit,
    ): SweepOutcome {
        val floor = leg.since ?: SyncCoverage.PLAUSIBLE_FLOOR
        // Nothing within `slackSeconds` of now is swept; the live tail owns the head.
        val head = nowSeconds() - tuning.slackSeconds
        val ceiling = minOf(leg.until ?: head, head)
        if (ceiling < floor) {
            // The whole leg is inside the live head: not an error and not complete.
            return SweepOutcome(0, 0, 0, complete = false, negentropyUsable = true, outstanding = null, failure = null, refusedWindows = 0)
        }
        return Sweep(url, shape, SweepState.keyFor(stream, url, shape), floor, ceiling, onProgress, onWindow, awaitStored, othersWait, onEvent).run()
    }

    /** One call of [sweep]: its window stack, the target it sizes them by, and what it has done so far. */
    private inner class Sweep(
        private val url: NormalizedRelayUrl,
        private val shape: Filter,
        private val cursor: SweepState.Cursor,
        private val floor: Long,
        private val ceiling: Long,
        private val onProgress: ((Int, Int) -> Unit)?,
        private val onWindow: ((Long, Long) -> Unit)?,
        private val awaitStored: suspend (IngestAcks) -> IngestAcks.Verdicts,
        private val othersWait: () -> Boolean,
        private val onEvent: suspend IngestAcks.(Event) -> Unit,
    ) {
        private val size = WindowSize(url, state, tuning)
        private val startedTarget = size.target
        private val stack = resumedStack()
        private val startedMs = System.currentTimeMillis()
        private val ours = TimedIndex(local)
        private val listing = ListingBackoff()
        private var listed = 0

        /** A cursor was earned by an earlier sweep, so a failed first window here is a drop, not a refusal. */
        private val resumedAt = state.reconciled(cursor)?.downTo

        /** The window being read: its acks, and the delivery that tracks on them. */
        private var acks = IngestAcks()
        private val deliver: suspend (Event) -> Unit = { event -> acks.onEvent(event) }

        /** Windows read to the end, newest first, whose events the store has yet to answer. */
        private val unconfirmed = ArrayDeque<Pair<LongRange, IngestAcks>>()
        private var unstoredWindows = 0

        private var downloaded = 0
        private var reconciled = 0
        private var paged = 0
        private var refusedWindows = 0

        /** Only a window left unread counts toward giving up; one the fallback read was still read. */
        private var unclaimedInARow = 0
        private var droppedInARow = 0

        /** Windows that reconciled and then brought none of what they named. */
        private var unservedInARow = 0

        /** Once negentropy keeps dropping, the rest of the sweep pages without opening it. */
        private var pagingOnly = rememberedPagingOnly()
        private var pagedEvents = 0L
        private var lastFailure: NegentropySyncException? = null

        /** A read of this relay went quiet because our own full queue held its socket. */
        private var heldUpByUs = false

        suspend fun run(): SweepOutcome {
            while (stack.isNotEmpty()) {
                // Newest first, the invariant the cursor rests on.
                val sweepWindow = stack.removeLast()
                val minimal = sweepWindow.last - sweepWindow.first <= MIN_WINDOW_SECONDS

                // Our side first: this sizes the checkpoint.
                val held = if (minimal) null else ours.count(windowFilter(sweepWindow))
                if (held != null && worthListing(sweepWindow, held)) {
                    val read = reconcileListed(sweepWindow, held)
                    if (read is Listed.Stopped) return read.outcome
                    if (read is Listed.Read) {
                        confirmStored(wait = false)
                        if (outOfTurn()) return yielded()
                        continue
                    }
                }
                if (held != null && held > size.target) {
                    bisect(sweepWindow)
                    continue
                }
                listing.skipped()
                // After the cut, so the reported depth only descends.
                onWindow?.invoke(sweepWindow.first, sweepWindow.last)
                acks = IngestAcks()

                // The floor for reading what the relay says about this window.
                val askedAtMs = System.currentTimeMillis()
                val stopped =
                    if (pagingOnly) {
                        pageWindow(sweepWindow, askedAtMs, "the page was refused or cut short")
                        stopAfterPaging(sweepWindow)
                    } else {
                        reconcileWindow(sweepWindow, held, askedAtMs)
                    }
                if (stopped != null) return stopped
                confirmStored(wait = false)
                if (outOfTurn()) return yielded()
            }
            return finished()
        }

        private fun worthListing(
            sweepWindow: LongRange,
            held: Int,
        ): Boolean = !pagingOnly && held > tuning.listFrom && sweepWindow.last - sweepWindow.first >= MIN_LISTED_SECONDS && listing.due()

        /**
         * Reads a window by the relay's list: its ids, then the ones of them we hold, then a reconcile
         * against those. What it costs follows what the relay holds, where [reconcileWindow] first reads
         * every id of ours in the window. A list too long, or one that does not come, leaves the window to that.
         */
        private suspend fun reconcileListed(
            sweepWindow: LongRange,
            held: Int,
        ): Listed {
            val window = windowFilter(sweepWindow)
            val askedAtMs = System.currentTimeMillis()
            acks = IngestAcks()
            var refusedHere = false
            var pagedHere = 0
            try {
                val bound = (held / tuning.oursPerListed).coerceAtMost(tuning.maxListed)
                val theirs = peer.list(url, window, bound) { onProgress?.invoke(it, downloaded) }
                if (theirs == null) {
                    listing.overran()
                    return Listed.Unread
                }
                onWindow?.invoke(sweepWindow.first, sweepWindow.last)
                if (theirs.isNotEmpty()) {
                    val base = downloaded
                    var got = 0
                    try {
                        val result =
                            peer.reconcile(
                                url = url,
                                window = window,
                                local = ListedIndex(ours.heldAmong(window, theirs)),
                                // Already bounded by the list; quartz is to split only what the relay refuses.
                                targetWindow = 0,
                                onProgress = onProgress?.let { report -> { need: Int, now: Int -> report(need, base + now) } },
                                onUnreconcilable = { slice ->
                                    val drained = dense.drain(url, shape, slice, size.target, deliver)
                                    downloaded += drained.downloaded
                                    if (drained.refused) refusedHere = true
                                    pagedHere++
                                },
                                onEvent = { event ->
                                    got++
                                    deliver(event)
                                },
                            )
                        result.peerCap?.let(size::refused)
                    } finally {
                        downloaded += got
                    }
                }
                paged += pagedHere
                landed()
                if (refusedHere) {
                    refusedWindows++
                    sayRefused(sweepWindow, "a dense slice was refused or cut short", askedAtMs)
                } else {
                    unconfirmed.addLast(sweepWindow to acks)
                }
                return Listed.Read
            } catch (e: ListedIndex.WalkedBack) {
                val reach = e.reach
                if (reach == null || reach !in sweepWindow || reach == sweepWindow.last) {
                    listing.failed()
                    return Listed.Unread
                }
                // Everything above the second it reached was compared; the rest is listed again from there.
                landed()
                unconfirmed.addLast((reach + 1)..sweepWindow.last to acks)
                stack.addLast(sweepWindow.first..reach)
                return Listed.Read
            } catch (e: NegentropySyncException) {
                lastFailure = e
                if (silencedByUs(e)) return Listed.Stopped(stoppedByUs())
                val refused = e.failure == NegentropySyncException.Failure.REFUSED || e.failure == NegentropySyncException.Failure.CONNECT_TIMEOUT
                if (refused && nothingReadYet()) return Listed.Stopped(unusable(e, sweepWindow, held))
                // A window this wide may be more than the relay builds in time: narrower ones decide.
                drops.record(url, held, e)
                listing.failed()
                return Listed.Unread
            }
        }

        /** The relay answered a window off its own list. */
        private fun landed() {
            reconciled++
            listed++
            listing.landed()
            unclaimedInARow = 0
            droppedInARow = 0
            unservedInARow = 0
            state.stopPagingOnly(url)
        }

        /** Silence while our own queue holds the socket says nothing about the relay. */
        private fun silencedByUs(e: NegentropySyncException): Boolean = (e.failure == NegentropySyncException.Failure.SILENT || e.failure == NegentropySyncException.Failure.DOWNLOADS_FAILED) && stalledByUs(url)

        /** Nothing was read on this sweep or an earlier one, so a failure here is the relay not doing negentropy. */
        private fun nothingReadYet(): Boolean = reconciled == 0 && paged == 0 && resumedAt == null

        private fun outOfTurn(): Boolean = stack.isNotEmpty() && System.currentTimeMillis() - startedMs >= tuning.sliceMs && othersWait()

        /** Ends the sweep's turn with ground left, so another audit gets the slot. */
        private suspend fun yielded(): SweepOutcome {
            confirmStored(wait = true)
            System.err.println(
                "router: sweep ${url.url} gives its slot up after ${tuning.sliceMs / 60_000} min, others wait" +
                    " — cursor holds at ${state.reconciled(cursor)?.downTo ?: "the top"} and the next visit resumes below it",
            )
            // Its attempt is handed back only if it got somewhere, or the slot would go round on one relay.
            val advanced = advanced()
            return outcome(complete = false, advanced, stoppedByUs = advanced)
        }

        private suspend fun stoppedByUs(): SweepOutcome {
            System.err.println("router: sweep ${url.url} stopped: our full ingest queue held its socket quiet — not counted against the relay")
            confirmStored(wait = true)
            return outcome(complete = false, advanced(), stoppedByUs = true)
        }

        /**
         * Paging-only carried over from an earlier sweep of this peer, while it is younger than
         * [NegPageTuning.pagingOnlySeconds]. Past that, negentropy is tried again.
         */
        private fun rememberedPagingOnly(): Boolean {
            val since = state.pagingOnlySince(url) ?: return false
            if (nowSeconds() - since >= tuning.pagingOnlySeconds) return false
            System.err.println(
                "router: sweep ${url.url} paging without negentropy since $since, when it kept dropping here" +
                    " — tried again ${tuning.pagingOnlySeconds}s after that",
            )
            return true
        }

        /** Reconciles one window; the outcome when the sweep stops here, else null. */
        private suspend fun reconcileWindow(
            sweepWindow: LongRange,
            held: Int?,
            askedAtMs: Long,
        ): SweepOutcome? {
            var pagedHere = 0
            // The cursor may only advance over ground that was read; a refused REQ read nothing.
            var refusedHere = false
            var servedHere = false
            val stallsBefore = stallsSoFar(url)
            try {
                // quartz counts from zero per NEG-OPEN; offset so the progress line never walks backwards.
                val base = downloaded
                val progress = onProgress?.let { report -> { need: Int, got: Int -> report(need, base + got) } }
                val result =
                    peer.reconcile(
                        url = url,
                        window = windowFilter(sweepWindow),
                        local = PrimedIndex(ours, windowFilter(sweepWindow), held),
                        targetWindow = size.target,
                        onProgress = progress,
                        // A second the peer will not reconcile at any size is drained inside the call.
                        onUnreconcilable = { slice ->
                            val drained = dense.drain(url, shape, slice, size.target, deliver)
                            downloaded += drained.downloaded
                            if (drained.refused) refusedHere = true
                            pagedHere++
                        },
                        onEvent = { event ->
                            servedHere = true
                            deliver(event)
                        },
                    )
                downloaded += result.downloaded
                reconciled++
                paged += pagedHere
                unclaimedInARow = 0
                droppedInARow = 0
                unservedInARow = 0
                state.stopPagingOnly(url)
                size.learn(result)
                if (refusedHere) {
                    refusedWindows++
                    sayRefused(sweepWindow, "a dense slice was refused or cut short", askedAtMs)
                } else {
                    unconfirmed.addLast(sweepWindow to acks)
                }
                return null
            } catch (e: NegentropySyncException) {
                lastFailure = e
                if (silencedByUs(e)) return stoppedByUs()
                return when (e.reason) {
                    NegentropySyncException.Reason.OVER_MAX_SYNC_EVENTS -> {
                        overCap(e, sweepWindow, askedAtMs)
                        null
                    }

                    NegentropySyncException.Reason.UNAVAILABLE -> {
                        if (e.failure == NegentropySyncException.Failure.DOWNLOADS_FAILED) {
                            unserved(e, sweepWindow, held, askedAtMs, countsAgainst = !servedHere && stallsSoFar(url) == stallsBefore)
                        } else {
                            dropped(e, sweepWindow, held, askedAtMs)
                        }
                    }
                }
            }
        }

        /** Defensive: quartz normally hands an unreconcilable window to the hook in [reconcileWindow]. */
        private suspend fun overCap(
            e: NegentropySyncException,
            sweepWindow: LongRange,
            askedAtMs: Long,
        ) {
            size.refused(e.cap)
            val badFrom = (e.window.since ?: sweepWindow.first).coerceIn(sweepWindow.first, sweepWindow.last)
            val badTo = (e.window.until ?: sweepWindow.last).coerceIn(badFrom, sweepWindow.last)
            val drained = dense.drain(url, shape, windowFilter(badFrom..badTo), size.target, deliver)
            downloaded += drained.downloaded
            paged++
            if (badFrom > sweepWindow.first) stack.addLast(sweepWindow.first..(badFrom - 1))
            if (badTo < sweepWindow.last) stack.addLast((badTo + 1)..sweepWindow.last)
            // Claimable only when the drained slice reaches the top of the window and the drain was served.
            if (drained.refused) {
                refusedWindows++
                sayRefused(badFrom..sweepWindow.last, "the dense slice was refused or cut short", askedAtMs)
            } else if (badTo >= sweepWindow.last) {
                unconfirmed.addLast(badFrom..sweepWindow.last to acks)
            }
            unclaimedInARow = 0
            droppedInARow = 0
        }

        /**
         * The window reconciled, and the relay did not send all it named: no failure of negentropy, so it is
         * paged and nothing is remembered. A relay that sends nothing by id, window after window, is paged for
         * the rest of this sweep: each one costs the wait for downloads that never come.
         */
        private suspend fun unserved(
            e: NegentropySyncException,
            sweepWindow: LongRange,
            held: Int?,
            askedAtMs: Long,
            countsAgainst: Boolean,
        ): SweepOutcome? {
            System.err.println(
                "router: sweep ${url.url} window [${sweepWindow.first}, ${sweepWindow.last}] reconciled but was not all sent" +
                    " (${drops.record(url, held, e)}) — paging this window",
            )
            droppedInARow = 0
            pageWindow(sweepWindow, askedAtMs, "the fallback page was refused or cut short too")
            unservedInARow = if (countsAgainst) unservedInARow + 1 else 0
            if (unservedInARow >= UNSERVED_BEFORE_PAGING && stack.isNotEmpty()) {
                pagingOnly = true
                System.err.println("router: sweep ${url.url} sent nothing by id for $unservedInARow window(s) in a row — paging the rest of this sweep")
            }
            return stopAfterPaging(sweepWindow)
        }

        /** Negentropy could not do this window: give up on it for the sweep, or page the window. */
        private suspend fun dropped(
            e: NegentropySyncException,
            sweepWindow: LongRange,
            held: Int?,
            askedAtMs: Long,
        ): SweepOutcome? {
            if (nothingReadYet()) return unusable(e, sweepWindow, held)
            val why = drops.record(url, held, e)
            // Mid-sweep: page this window so the sweep keeps its contiguity.
            System.err.println(
                "router: sweep ${url.url} window [${sweepWindow.first}, ${sweepWindow.last}] could not reconcile ($why) — paging this window",
            )
            pageWindow(sweepWindow, askedAtMs, "the fallback page was refused or cut short too")
            if (++droppedInARow >= DROPS_BEFORE_PAGING_ONLY) {
                // Remembered even when this was the last window, so the next audit starts paging.
                state.startPagingOnly(url, size.target, nowSeconds())
                if (stack.isNotEmpty()) {
                    pagingOnly = true
                    System.err.println(
                        "router: sweep ${url.url} negentropy failed $droppedInARow window(s) in a row — paging the rest of this" +
                            " sweep, and this relay's sweeps for the next ${tuning.pagingOnlySeconds}s",
                    )
                }
            }
            return stopAfterPaging(sweepWindow)
        }

        /** The first window never landed: this peer does not do negentropy for us. */
        private fun unusable(
            e: NegentropySyncException,
            sweepWindow: LongRange,
            held: Int?,
        ): SweepOutcome {
            System.err.println(
                "router: sweep ${url.url} window [${sweepWindow.first}, ${sweepWindow.last}] could not reconcile (${drops.record(url, held, e)})" +
                    " — the first window, so negentropy is not used on this sweep",
            )
            return SweepOutcome(
                downloaded,
                0,
                0,
                complete = false,
                negentropyUsable = false,
                outstanding = outstanding(),
                failure = e,
                refusedWindows = refusedWindows,
                tookMs = System.currentTimeMillis() - startedMs,
                localMs = ours.ms,
            )
        }

        /** Walks [sweepWindow] over plain REQs, claiming it only if it was served to the end. */
        private suspend fun pageWindow(
            sweepWindow: LongRange,
            askedAtMs: Long,
            why: String,
        ) {
            val walked = peer.page(url, windowFilter(sweepWindow), deliver)
            downloaded += walked.downloaded
            pagedEvents += walked.downloaded
            paged++
            if (walked.refused) {
                if (stalledByUs(url)) heldUpByUs = true
                refusedWindows++
                unclaimedInARow++
                sayRefused(sweepWindow, why, askedAtMs)
            } else {
                unclaimedInARow = 0
                unconfirmed.addLast(sweepWindow to acks)
            }
        }

        /**
         * Moves the cursor over the read windows the store has answered, in order, so it never claims
         * ground above an unanswered one. A window with a lost event is skipped: what follows it is
         * disjoint from the claim, which [SweepState.advance] does not merge. With [wait], waits for
         * each in turn and stops at the first the store does not answer in time.
         */
        private suspend fun confirmStored(wait: Boolean) {
            while (unconfirmed.isNotEmpty()) {
                val (window, answers) = unconfirmed.first()
                if (!wait && answers.awaitWithin(0) is IngestAcks.Verdicts.Unanswered) return
                val verdicts = awaitStored(answers)
                if (verdicts is IngestAcks.Verdicts.Unanswered) {
                    unstoredWindows += unconfirmed.size
                    unconfirmed.clear()
                    return
                }
                unconfirmed.removeFirst()
                if (verdicts == IngestAcks.Verdicts.Stored) state.advance(cursor, window.first, window.last) else unstoredWindows++
            }
        }

        private fun advanced(): Boolean = state.reconciled(cursor)?.downTo?.let { resumedAt == null || it < resumedAt } == true

        /** The outcome of a sweep stopped after a paged window, or null to keep going. */
        private suspend fun stopAfterPaging(sweepWindow: LongRange): SweepOutcome? {
            if (heldUpByUs) return stoppedByUs()
            val gaveUp = unclaimedInARow >= MAX_UNCLAIMED_IN_A_ROW
            if (!gaveUp && (pagedEvents < tuning.pagedEventsPerSweep || stack.isEmpty())) return null
            confirmStored(wait = true)
            val advanced = advanced()
            val holdsAt = state.reconciled(cursor)?.downTo ?: sweepWindow.first
            if (gaveUp) {
                state.hold(cursor)
                System.err.println(
                    "router: sweep ${url.url} gave up after $unclaimedInARow window(s) in a row went unread" +
                        " — ${fmtCount(downloaded)} event(s) kept, cursor holds at $holdsAt",
                )
            } else {
                System.err.println(
                    "router: sweep ${url.url} paged ${fmtCount(pagedEvents.toInt())} event(s), this sweep's bound" +
                        " — cursor holds at $holdsAt and the next audit resumes below it",
                )
            }
            return outcome(complete = false, advanced)
        }

        /** Every window was visited: the cursor goes only if every one was read and stored. */
        private suspend fun finished(): SweepOutcome {
            confirmStored(wait = true)
            val advanced = advanced()
            // An empty stack means every window was visited, not that every window was answered.
            val complete = refusedWindows == 0 && unstoredWindows == 0
            // The band the caller records is then the durable statement.
            if (complete) state.finish(cursor) else state.hold(cursor)
            if (size.target != startedTarget) {
                System.err.println(
                    "router: sweep ${url.url} window size ${fmtCount(startedTarget)} → ${fmtCount(size.target)} event(s)" +
                        (state.peer(url)?.cap?.let { " (their cap ${fmtCount(it)})" } ?: ""),
                )
            }
            return outcome(complete, advanced)
        }

        private fun outcome(
            complete: Boolean,
            advanced: Boolean,
            stoppedByUs: Boolean = false,
        ) = SweepOutcome(
            downloaded,
            reconciled,
            paged,
            complete = complete,
            negentropyUsable = true,
            outstanding = null,
            failure = lastFailure,
            refusedWindows = refusedWindows,
            unstoredWindows = unstoredWindows,
            advanced = advanced,
            stoppedByUs = stoppedByUs,
            listedWindows = listed,
            tookMs = System.currentTimeMillis() - startedMs,
            localMs = ours.ms,
        )

        /** The slice of the leg below what the cursor claims. */
        private fun outstanding(): Filter {
            val done = state.reconciled(cursor)
            val top = if (done != null && done.downTo > floor) done.downTo - 1 else ceiling
            return shape.copy(since = floor, until = minOf(top, ceiling), limit = null)
        }

        /** The stack's starting state: the leg minus what a previous run reconciled. Pushed low-then-high. */
        private fun resumedStack(): ArrayDeque<LongRange> {
            val stack = ArrayDeque<LongRange>()
            val done = state.reconciled(cursor)
            if (done == null || done.upTo < floor || done.downTo > ceiling) {
                stack.addLast(floor..ceiling)
                return stack
            }
            System.err.println(
                "router: sweep ${url.url} resuming — [${done.downTo}, ${done.upTo}] already reconciled",
            )
            if (done.downTo > floor) stack.addLast(floor..(done.downTo - 1))
            if (done.upTo < ceiling) stack.addLast((done.upTo + 1)..ceiling)
            return stack
        }

        /** Halve a window in time; the halves are pushed newest-last so they pop newest-first. */
        private fun bisect(sweepWindow: LongRange) {
            val mid = sweepWindow.first + (sweepWindow.last - sweepWindow.first) / 2
            stack.addLast(sweepWindow.first..mid)
            stack.addLast((mid + 1)..sweepWindow.last)
        }

        /** A window the sweep could not read, said once with the relay's own words. */
        private suspend fun sayRefused(
            sweepWindow: LongRange,
            why: String,
            /** When this window's own asks went out, so an older refusal is not printed as its cause. */
            askedAtMs: Long,
        ) {
            System.err.println(
                "router: sweep ${url.url} window [${sweepWindow.first}, ${sweepWindow.last}] NOT claimed — $why" +
                    (complaints.awaitSince(url, askedAtMs)?.let { "; the relay said: $it" } ?: "") +
                    " — the cursor holds and the next audit re-reads it",
            )
        }

        private fun windowFilter(sweepWindow: LongRange): Filter = shape.copy(since = sweepWindow.first, until = sweepWindow.last, limit = null)
    }

    /** How [Sweep.reconcileListed] left a window. */
    private sealed interface Listed {
        data object Read : Listed

        /** Not by a list: the window is still to be read from our side. */
        data object Unread : Listed

        class Stopped(
            val outcome: SweepOutcome,
        ) : Listed
    }

    /** [inner], adding up how long its reads take. One sweep's, read one at a time. */
    private class TimedIndex(
        private val inner: HeldIndex,
    ) : HeldIndex {
        var ms = 0L
            private set

        private inline fun <T> timed(read: () -> T): T {
            val from = System.currentTimeMillis()
            try {
                return read()
            } finally {
                ms += System.currentTimeMillis() - from
            }
        }

        override suspend fun count(window: Filter): Int? = timed { inner.count(window) }

        override suspend fun entriesFor(window: Filter): List<IdAndTime> = timed { inner.entriesFor(window) }

        override suspend fun heldAmong(
            window: Filter,
            ids: List<String>,
        ): List<IdAndTime> = timed { inner.heldAmong(window, ids) }
    }

    companion object {
        /** Narrower than this a window is read from our side: [ListedIndex] tells quartz's one-second probe by its width. */
        const val MIN_LISTED_SECONDS = 3_600L

        /** Where bisection bottoms out: NIP-01 timestamps are seconds. */
        const val MIN_WINDOW_SECONDS = 1L

        /** Windows that may go unread in a row before the sweep stops; the cursor keeps what was earned. */
        internal const val MAX_UNCLAIMED_IN_A_ROW = 3

        /** Negentropy failures in a row before the rest of a sweep pages without opening it. */
        internal const val DROPS_BEFORE_PAGING_ONLY = 2

        /** Windows in a row whose ids the relay named and sent none of, before the rest of this sweep pages. */
        internal const val UNSERVED_BEFORE_PAGING = 3
    }
}
