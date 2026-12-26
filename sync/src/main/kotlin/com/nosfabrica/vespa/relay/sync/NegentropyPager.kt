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

import com.nosfabrica.vespa.relay.ingest.IngestAcks
import com.nosfabrica.vespa.relay.ingest.refused.RefusedIds
import com.nosfabrica.vespa.relay.progress.StoreCalls
import com.nosfabrica.vespa.relay.progress.storeCall
import com.nosfabrica.vespa.relay.util.fmtCount
import com.nosfabrica.vespa.relay.util.nowSeconds
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.relay.client.NostrClient
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.DownloadPace
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.NegentropyLocalIndex
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.NegentropySyncException
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.NegentropySyncResult
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.SyncCoverage
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.fetchByIds
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.negentropySync
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import com.vitorpamplona.quartz.nip01Core.store.IdAndTime
import com.vitorpamplona.quartz.nip50Search.SearchQuery
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import java.util.Collections
import java.util.concurrent.atomic.AtomicInteger

/** Ids per by-id fetch of a waived window's reconcile, quartz's own batch. */
private const val ID_FETCH_BATCH = 500

/** By-id fetches of a waived window at once, quartz's `negentropySync` default. */
private const val BY_ID_FETCHES = 8

/** Quartz's own failure for ids a relay named and would not serve. Remove when quartz makes `downloadsGaveUp` public. */
private fun downloadsGaveUp(
    relay: NormalizedRelayUrl,
    filter: Filter,
) = NegentropySyncException(
    relay = relay,
    window = filter,
    reason = NegentropySyncException.Reason.UNAVAILABLE,
    detail = "by-id downloads kept failing (DownloadPace gave up: rounds in a row dropped or went silent)",
    failure = NegentropySyncException.Failure.DOWNLOADS_FAILED,
)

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
)

/** One window against one peer: reconcile it, or page it. */
internal interface WindowSync {
    /** @throws NegentropySyncException when NIP-77 cannot enumerate this window. */
    suspend fun reconcile(
        url: NormalizedRelayUrl,
        window: Filter,
        local: NegentropyLocalIndex,
        targetWindow: Int,
        onProgress: ((Int, Int) -> Unit)?,
        onUnreconcilable: suspend (Filter) -> Unit,
        onEvent: suspend (Event) -> Unit,
    ): NegentropySyncResult

    /**
     * The terminal fallback: walk this window over a plain REQ. Says whether it was refused as
     * its own fact, since a refusal delivers zero events exactly as an empty window does.
     */
    suspend fun page(
        url: NormalizedRelayUrl,
        window: Filter,
        onEvent: suspend (Event) -> Unit,
    ): PagedWindow
}

/** What one fallback walk delivered, and whether any part of it went unread. */
internal class PagedWindow(
    val downloaded: Int,
    /** The relay refused or cut short some chunk, so the window may not be claimed. */
    val refused: Boolean,
)

/**
 * Quartz's [NegentropyLocalIndex.of] this store, each read booked on the visit's [StoreCalls]. A
 * count quartz could not get stays null, and is booked as failed rather than as an answer.
 */
internal class StoreWindowIndex(
    store: IEventStore,
) : NegentropyLocalIndex {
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

    /** Carries quartz's null through [storeCall] as the failure it was; never escapes [count]. */
    private object CountUnanswered : Exception()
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

internal class ClientWindowSync(
    private val client: NostrClient,
    /** Per-relay kind caps, the same instance the pool learns into. */
    private val widths: FilterWidths,
    private val idleTimeoutMs: Long = NEG_IDLE_MS,
    /** The twice-refused ids, declined before the REQ that would fetch them. */
    private val refused: RefusedIds = RefusedIds.disabled(),
    /** Which relays take the lens waiver; the same instance the pool learns into. */
    private val waivers: LensWaivers = LensWaivers.none(),
    /** How a window is paged; quartz's own pager unless a test stands in for the relay. */
    private val reads: RelayReads = WaivedReads(ClientRelayReads(client), waivers),
) : WindowSync {
    /**
     * The predicate quartz consults for every id the reconcile names. Null when suppression is
     * off, since quartz skips the per-batch copy for an absent predicate.
     */
    private fun wantIdFor(window: Filter): ((String) -> Boolean)? =
        if (!refused.enabled) {
            null
        } else {
            { id -> !refused.suppressedInWindow(id, window.since, window.until) }
        }

    override suspend fun reconcile(
        url: NormalizedRelayUrl,
        window: Filter,
        local: NegentropyLocalIndex,
        targetWindow: Int,
        onProgress: ((Int, Int) -> Unit)?,
        onUnreconcilable: suspend (Filter) -> Unit,
        onEvent: suspend (Event) -> Unit,
    ): NegentropySyncResult {
        // The NEG-OPEN, the by-id fetches and the truncation probe all read through this filter.
        val wire = waivers.onWire(url, window)
        val gate = wantIdFor(window)
        if (!fetchesOwnIds(url, wire)) {
            return client.negentropySync(
                relay = url,
                filter = wire,
                idleTimeoutMs = idleTimeoutMs,
                localIndex = local,
                targetWindow = targetWindow,
                onUnreconcilableWindow = onUnreconcilable,
                wantId = gate,
                onProgress = onProgress,
                onEvent = onEvent,
            )
        }
        val named = Collections.synchronizedList(ArrayList<String>())
        val result =
            client.negentropySync(
                relay = url,
                filter = wire,
                idleTimeoutMs = idleTimeoutMs,
                localIndex = local,
                targetWindow = targetWindow,
                onUnreconcilableWindow = onUnreconcilable,
                wantId = { id ->
                    if (gate?.invoke(id) != false) named += id
                    false
                },
                onProgress = onProgress,
                onEvent = onEvent,
            )
        val fetched = fetchWaived(url, window, wire, named.toList(), onEvent)
        return NegentropySyncResult(result.needCount, result.haveCount, result.downloaded + fetched, result.windows, result.peerCap, result.skipped - named.size)
    }

    /**
     * Quartz fetches a reconcile's ids bare when its search has words, and re-asks with the search
     * once that is refused. A signed-in connection to a gated relay is not refused: it answers bare
     * ids through our key's lens, empty. There the ids are fetched here, with the waiver alone.
     */
    private fun fetchesOwnIds(
        url: NormalizedRelayUrl,
        wire: Filter,
    ): Boolean {
        val search = SearchQuery.parse(wire.search ?: return false)
        return search.includeSpam && search.hasText && waivers.mayAuthenticate(url)
    }

    /**
     * [ids] by batch, [BY_ID_FETCHES] at once over one [DownloadPace], as quartz's pipeline fetches
     * them; throws its `DOWNLOADS_FAILED` once the pace gives up, so the window is never claimed.
     */
    private suspend fun fetchWaived(
        url: NormalizedRelayUrl,
        window: Filter,
        wire: Filter,
        ids: List<String>,
        onEvent: suspend (Event) -> Unit,
    ): Int {
        val byId = window.copy(search = LensWaivers.TOKEN)
        val pace = DownloadPace()
        val fetched = AtomicInteger()
        // One caller's onEvent at a time, as quartz's single consumer delivers.
        val delivering = Mutex()
        coroutineScope {
            val batches = Channel<List<String>>(Channel.UNLIMITED)
            ids.chunked(ID_FETCH_BATCH).forEach(batches::trySend)
            batches.close()
            repeat(BY_ID_FETCHES) {
                launch {
                    for (batch in batches) {
                        for (event in client.fetchByIds(url, batch, idleTimeoutMs, byId, pace)) {
                            delivering.withLock { onEvent(event) }
                            fetched.incrementAndGet()
                        }
                        if (pace.gaveUp) throw downloadsGaveUp(url, wire)
                    }
                }
            }
        }
        return fetched.get()
    }

    /**
     * Pages a window in chunks of the width this relay takes. A page here is a sub-window of a
     * leg, so its drain settles nothing. The NEG-OPEN itself is not chunked: a width-refused
     * one throws `UNAVAILABLE` and lands here. A chunk cut short is unread, even if it delivered.
     */
    override suspend fun page(
        url: NormalizedRelayUrl,
        window: Filter,
        onEvent: suspend (Event) -> Unit,
    ): PagedWindow {
        var downloaded = 0
        for (chunk in widths.chunk(url, window)) {
            val walked = reads.page(url, chunk, idleTimeoutMs, onEvent)
            downloaded += walked.downloaded
            // The first unread chunk ends it; what was delivered is kept, and the window is not claimed.
            if (!VisitPool.readToTheEnd(walked)) return PagedWindow(downloaded, refused = true)
        }
        return PagedWindow(downloaded, refused = false)
    }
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
)

/**
 * Negentropy paging that sizes itself: a stack of `created_at` windows, bisected by count and
 * checkpointed per window. Windows pop strictly newest-first, so the finished region is one
 * contiguous slice growing down from the ceiling and the cursor can be one timestamp.
 */
internal class NegentropyPager(
    private val local: NegentropyLocalIndex,
    private val peer: WindowSync,
    private val state: SweepState,
    private val tuning: NegPageTuning,
    /** What each relay said when it refused. Deaf for probes and tests. */
    private val complaints: RelayComplaints = RelayComplaints.DEAF,
    /** Why each window that could not reconcile failed, and how often. */
    private val drops: NegentropyDrops = NegentropyDrops(),
) {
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
        return Sweep(url, shape, SweepState.keyFor(stream, url, shape), floor, ceiling, onProgress, onWindow, awaitStored, onEvent).run()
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
        private val onEvent: suspend IngestAcks.(Event) -> Unit,
    ) {
        private var target = state.target(url, tuning.target).coerceIn(tuning.minTarget, tuning.maxTarget)
        private val startedTarget = target
        private val stack = ArrayDeque<LongRange>().also { pushResumed(it, url, cursor, floor, ceiling) }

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

        /** Once negentropy keeps dropping, the rest of the sweep pages without opening it. */
        private var pagingOnly = rememberedPagingOnly()
        private var pagedEvents = 0L
        private var lastFailure: NegentropySyncException? = null

        suspend fun run(): SweepOutcome {
            while (stack.isNotEmpty()) {
                // Newest first, the invariant the cursor rests on.
                val sweepWindow = stack.removeLast()
                val minimal = sweepWindow.last - sweepWindow.first <= MIN_WINDOW_SECONDS

                // Our side first: this sizes the checkpoint.
                val ours = if (minimal) null else local.count(windowFilter(shape, sweepWindow))
                if (ours != null && ours > target) {
                    bisect(stack, sweepWindow)
                    continue
                }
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
                        reconcileWindow(sweepWindow, ours, askedAtMs)
                    }
                if (stopped != null) return stopped
                confirmStored(wait = false)
            }
            return finished()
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
            ours: Int?,
            askedAtMs: Long,
        ): SweepOutcome? {
            var pagedHere = 0
            // The cursor may only advance over ground that was read; a refused REQ read nothing.
            var refusedHere = false
            try {
                // quartz counts from zero per NEG-OPEN; offset so the progress line never walks backwards.
                val base = downloaded
                val progress = onProgress?.let { report -> { need: Int, got: Int -> report(need, base + got) } }
                val result =
                    peer.reconcile(
                        url = url,
                        window = windowFilter(shape, sweepWindow),
                        local = PrimedIndex(local, windowFilter(shape, sweepWindow), ours),
                        targetWindow = target,
                        onProgress = progress,
                        // A second the peer will not reconcile at any size is drained inside the call.
                        onUnreconcilable = { dense ->
                            val drained = drainDense(url, shape, dense, target, deliver)
                            downloaded += drained.downloaded
                            if (drained.refused) refusedHere = true
                            pagedHere++
                        },
                        onEvent = deliver,
                    )
                downloaded += result.downloaded
                reconciled++
                paged += pagedHere
                unclaimedInARow = 0
                droppedInARow = 0
                state.stopPagingOnly(url)
                // Their side: a stated cap fits in one step, a split shrinks, anything else grows.
                target =
                    when {
                        result.peerCap != null -> fitToCap(url, result.peerCap!!)
                        result.windows > 1 -> shrink(url, target)
                        else -> grow(url, target)
                    }
                if (refusedHere) {
                    refusedWindows++
                    sayRefused(url, sweepWindow, "a dense slice was refused or cut short", askedAtMs)
                } else {
                    unconfirmed.addLast(sweepWindow to acks)
                }
                return null
            } catch (e: NegentropySyncException) {
                lastFailure = e
                return when (e.reason) {
                    NegentropySyncException.Reason.OVER_MAX_SYNC_EVENTS -> {
                        overCap(e, sweepWindow, askedAtMs)
                        null
                    }

                    NegentropySyncException.Reason.UNAVAILABLE -> {
                        dropped(e, sweepWindow, ours, askedAtMs)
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
            e.cap?.let { fitToCap(url, it) } ?: shrink(url, target)
            target = state.target(url, tuning.target)
            val badFrom = (e.window.since ?: sweepWindow.first).coerceIn(sweepWindow.first, sweepWindow.last)
            val badTo = (e.window.until ?: sweepWindow.last).coerceIn(badFrom, sweepWindow.last)
            val drained = drainDense(url, shape, windowFilter(shape, badFrom..badTo), target, deliver)
            downloaded += drained.downloaded
            paged++
            if (badFrom > sweepWindow.first) stack.addLast(sweepWindow.first..(badFrom - 1))
            if (badTo < sweepWindow.last) stack.addLast((badTo + 1)..sweepWindow.last)
            // Claimable only when the drained slice reaches the top of the window and the drain was served.
            if (drained.refused) {
                refusedWindows++
                sayRefused(url, badFrom..sweepWindow.last, "the dense slice was refused or cut short", askedAtMs)
            } else if (badTo >= sweepWindow.last) {
                unconfirmed.addLast(badFrom..sweepWindow.last to acks)
            }
            unclaimedInARow = 0
            droppedInARow = 0
        }

        /** Negentropy could not do this window: give up on it for the sweep, or page the window. */
        private suspend fun dropped(
            e: NegentropySyncException,
            sweepWindow: LongRange,
            ours: Int?,
            askedAtMs: Long,
        ): SweepOutcome? {
            val why = drops.record(url, ours, e)
            if (reconciled == 0 && paged == 0 && resumedAt == null) {
                System.err.println(
                    "router: sweep ${url.url} window [${sweepWindow.first}, ${sweepWindow.last}] could not reconcile ($why) — the first window, so negentropy is not used on this sweep",
                )
                // The first window never landed: this peer does not do negentropy for us.
                return SweepOutcome(
                    downloaded,
                    0,
                    0,
                    complete = false,
                    negentropyUsable = false,
                    outstanding = outstanding(shape, floor, ceiling, cursor),
                    failure = e,
                    refusedWindows = refusedWindows,
                )
            }
            // Mid-sweep: page this window so the sweep keeps its contiguity.
            System.err.println(
                "router: sweep ${url.url} window [${sweepWindow.first}, ${sweepWindow.last}] could not reconcile ($why) — paging this window",
            )
            pageWindow(sweepWindow, askedAtMs, "the fallback page was refused or cut short too")
            if (++droppedInARow >= DROPS_BEFORE_PAGING_ONLY) {
                // Remembered even when this was the last window, so the next audit starts paging.
                state.startPagingOnly(url, target, nowSeconds())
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

        /** Walks [sweepWindow] over plain REQs, claiming it only if it was served to the end. */
        private suspend fun pageWindow(
            sweepWindow: LongRange,
            askedAtMs: Long,
            why: String,
        ) {
            val walked = peer.page(url, windowFilter(shape, sweepWindow), deliver)
            downloaded += walked.downloaded
            pagedEvents += walked.downloaded
            paged++
            if (walked.refused) {
                refusedWindows++
                unclaimedInARow++
                sayRefused(url, sweepWindow, why, askedAtMs)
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
            if (target != startedTarget) {
                System.err.println(
                    "router: sweep ${url.url} window size ${fmtCount(startedTarget)} → ${fmtCount(target)} event(s)" +
                        (state.peer(url)?.cap?.let { " (their cap ${fmtCount(it)})" } ?: ""),
                )
            }
            return outcome(complete, advanced)
        }

        private fun outcome(
            complete: Boolean,
            advanced: Boolean,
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
        )
    }

    /** The peer stated its `max_sync_events`: fit the target to it now. Never raises the target. */
    private fun fitToCap(
        url: NormalizedRelayUrl,
        cap: Long,
    ): Int {
        val fitted =
            (cap * CAP_MARGIN)
                .coerceIn(tuning.minTarget.toDouble(), tuning.maxTarget.toDouble())
                .toInt()
        val next = minOf(state.target(url, tuning.target), fitted)
        state.learnCap(url, cap.coerceAtMost(Int.MAX_VALUE.toLong()).toInt(), next)
        return next
    }

    /** The slice of the leg below what the cursor claims. */
    private fun outstanding(
        shape: Filter,
        floor: Long,
        ceiling: Long,
        cursor: SweepState.Cursor,
    ): Filter {
        val done = state.reconciled(cursor)
        val top = if (done != null && done.downTo > floor) done.downTo - 1 else ceiling
        return shape.copy(since = floor, until = minOf(top, ceiling), limit = null)
    }

    /** The stack's starting state: the leg minus what a previous run reconciled. Pushed low-then-high. */
    private fun pushResumed(
        stack: ArrayDeque<LongRange>,
        url: NormalizedRelayUrl,
        cursor: SweepState.Cursor,
        floor: Long,
        ceiling: Long,
    ) {
        val done = state.reconciled(cursor)
        if (done == null || done.upTo < floor || done.downTo > ceiling) {
            stack.addLast(floor..ceiling)
            return
        }
        System.err.println(
            "router: sweep ${url.url} resuming — [${done.downTo}, ${done.upTo}] already reconciled",
        )
        if (done.downTo > floor) stack.addLast(floor..(done.downTo - 1))
        if (done.upTo < ceiling) stack.addLast((done.upTo + 1)..ceiling)
    }

    /** Halve a window in time; the halves are pushed newest-last so they pop newest-first. */
    private fun bisect(
        stack: ArrayDeque<LongRange>,
        sweepWindow: LongRange,
    ) {
        val mid = sweepWindow.first + (sweepWindow.last - sweepWindow.first) / 2
        stack.addLast(sweepWindow.first..mid)
        stack.addLast((mid + 1)..sweepWindow.last)
    }

    /** What one fallback drain delivered, and whether the relay turned any of it away. */
    private class Paged(
        val downloaded: Int,
        val refused: Boolean,
    )

    /**
     * A slice the peer will not reconcile at any window size: one second can hold more than a
     * relay's cap. Split by kind where the filter allows, else page it over REQ.
     */
    private suspend fun drainDense(
        url: NormalizedRelayUrl,
        shape: Filter,
        dense: Filter,
        target: Int,
        onEvent: suspend (Event) -> Unit,
    ): Paged {
        var downloaded = 0
        var refused = false
        val kinds = shape.kinds
        val span = (dense.until ?: 0L) - (dense.since ?: 0L) + 1

        suspend fun pageSlice(slice: Filter) {
            val walked = peer.page(url, slice, onEvent)
            downloaded += walked.downloaded
            if (walked.refused) refused = true
        }
        if (kinds != null && kinds.size > 1) {
            var stillOver = 0
            for (kind in kinds) {
                val perKind = dense.copy(kinds = listOf(kind), limit = null)
                // Over the target or uncountable, paging is the only bounded move left.
                val mine = local.count(perKind)
                if (mine == null || mine > target) {
                    stillOver++
                    pageSlice(perKind)
                    continue
                }
                try {
                    // A slice the peer still refuses inside the per-kind reconcile lands on this hook.
                    var pagedSlices = 0
                    val result =
                        peer.reconcile(url, perKind, PrimedIndex(local, perKind, mine), target, null, { slice ->
                            pagedSlices++
                            pageSlice(slice)
                        }, onEvent)
                    // Added after the call: `+=` on it would read the total before the hook's own additions.
                    downloaded += result.downloaded
                    if (pagedSlices > 0) stillOver++
                } catch (e: NegentropySyncException) {
                    stillOver++
                    if (e.reason == NegentropySyncException.Reason.UNAVAILABLE) {
                        System.err.println(
                            "router: sweep ${url.url} [${perKind.since}, ${perKind.until}] kind $kind could not reconcile (${drops.record(url, mine, e)}) — paging it",
                        )
                    }
                    pageSlice(perKind)
                }
            }
            System.err.println(
                "router: sweep ${url.url} [${dense.since}, ${dense.until}] over the peer's cap at ${span}s" +
                    " — split by kind${if (stillOver > 0) ", $stillOver kind(s) still over and paged" else ""}",
            )
        } else {
            System.err.println(
                "router: sweep ${url.url} [${dense.since}, ${dense.until}] over the peer's cap and un-splittable" +
                    " (single kind, ${span}s) — paging it",
            )
            pageSlice(dense)
        }
        return Paged(downloaded, refused)
    }

    /** A window the sweep could not read, said once with the relay's own words. */
    private suspend fun sayRefused(
        url: NormalizedRelayUrl,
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

    /** Shrink toward what the peer will take: their number if stated, else halving. */
    private fun shrink(
        url: NormalizedRelayUrl,
        target: Int,
    ): Int {
        val cap = state.peer(url)?.cap
        val next =
            if (cap != null) {
                minOf(target, (cap * CAP_MARGIN).toInt())
            } else {
                target / 2
            }
        return next.coerceIn(tuning.minTarget, tuning.maxTarget).also { state.setTarget(url, it) }
    }

    /** Grow after a clean single-window reconcile, never past a cap the peer has stated. */
    private fun grow(
        url: NormalizedRelayUrl,
        target: Int,
    ): Int {
        val cap = state.peer(url)?.cap?.let { (it * CAP_MARGIN).toInt() } ?: tuning.maxTarget
        val next = (target * GROWTH).toInt().coerceAtMost(minOf(cap, tuning.maxTarget)).coerceAtLeast(tuning.minTarget)
        if (next != target) state.setTarget(url, next)
        return next
    }

    private fun windowFilter(
        shape: Filter,
        sweepWindow: LongRange,
    ): Filter = shape.copy(since = sweepWindow.first, until = sweepWindow.last, limit = null)

    companion object {
        /** Where bisection bottoms out: NIP-01 timestamps are seconds. */
        const val MIN_WINDOW_SECONDS = 1L

        /** How much of a peer's stated cap we ask for, leaving room for the set to grow. */
        private const val CAP_MARGIN = 0.8

        private const val GROWTH = 1.25

        /** Windows that may go unread in a row before the sweep stops; the cursor keeps what was earned. */
        internal const val MAX_UNCLAIMED_IN_A_ROW = 3

        /** Negentropy failures in a row before the rest of a sweep pages without opening it. */
        internal const val DROPS_BEFORE_PAGING_ONLY = 2
    }
}
