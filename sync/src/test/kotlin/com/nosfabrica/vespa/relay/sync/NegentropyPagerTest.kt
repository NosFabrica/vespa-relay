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

import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.NegentropyLocalIndex
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.NegentropySyncException
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.NegentropySyncResult
import com.vitorpamplona.quartz.nip01Core.relay.client.single.RelayDisconnect
import com.vitorpamplona.quartz.nip01Core.relay.client.single.SentFrames
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import com.vitorpamplona.quartz.nip01Core.store.IdAndTime
import kotlinx.coroutines.runBlocking
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * The chunker's contract. The peer models a relay with a `max_sync_events`,
 * including the halving quartz does on its behalf before refusing.
 */
class NegentropyPagerTest {
    private val relay = RelayUrlNormalizer.normalize("wss://relay.example")
    private val notes = Filter(kinds = listOf(1))
    private val mirror = "notes"

    /** Events per second on one side of the wire, plus optional dense seconds. */
    private class Density(
        val perSecond: Int,
        val spikes: Map<Long, Int> = emptyMap(),
    ) {
        fun count(range: LongRange): Int {
            val seconds = range.last - range.first + 1
            val base = seconds * perSecond
            val extra = spikes.entries.filter { it.key in range }.sumOf { it.value.toLong() }
            return (base + extra).coerceAtMost(Int.MAX_VALUE.toLong()).toInt()
        }
    }

    private class FakeIndex(
        val density: Density,
    ) : WholeReadIndex {
        val counted = mutableListOf<LongRange>()
        val read = mutableListOf<LongRange>()
        var answersCount = true

        override suspend fun count(window: Filter): Int? {
            val range = window.since!!..window.until!!
            counted += range
            return if (answersCount) density.count(range) else null
        }

        override suspend fun entriesFor(window: Filter): List<IdAndTime> {
            val range = window.since!!..window.until!!
            read += range
            return List(density.count(range)) { IdAndTime(range.first, it.toString().padStart(64, '0')) }
        }
    }

    /** A relay with a cap, behind a quartz that splits an over-cap window and hands the rest to the hook. */
    private class FakePeer(
        val density: Density,
        val cap: Int = Int.MAX_VALUE,
        // Windows (in call order) the relay drops instead of answering.
        val failAt: Set<Int> = emptySet(),
        val throwsOverMax: Boolean = false,
        val statesCap: Boolean = true,
        // Every window from this call on is dropped as well.
        val failFrom: Int = Int.MAX_VALUE,
        /** The drops are by-id downloads left unanswered, not NEG-OPENs. */
        val unserved: Boolean = false,
        val whenUnserved: () -> Unit = {},
    ) : UnlistedSync {
        val asked = mutableListOf<LongRange>()
        val reconciled = mutableListOf<LongRange>()
        val pagedRanges = mutableListOf<LongRange>()
        val kindsAsked = mutableListOf<List<Int>?>()
        val targetsSeen = mutableListOf<Int>()
        var calls = 0

        override suspend fun reconcile(
            url: NormalizedRelayUrl,
            window: Filter,
            local: NegentropyLocalIndex,
            targetWindow: Int,
            onProgress: ((Int, Int) -> Unit)?,
            onUnreconcilable: suspend (Filter) -> Unit,
            onEvent: suspend (Event) -> Unit,
        ): NegentropySyncResult {
            val range = window.since!!..window.until!!
            asked += range
            kindsAsked += window.kinds
            targetsSeen += targetWindow
            val call = calls++
            if (call in failAt || call >= failFrom) {
                if (unserved) {
                    whenUnserved()
                    throw NegentropySyncException(url, window, NegentropySyncException.Reason.UNAVAILABLE, "never answered", failure = NegentropySyncException.Failure.DOWNLOADS_FAILED)
                }
                throw NegentropySyncException(url, window, NegentropySyncException.Reason.UNAVAILABLE, "relay disconnected")
            }
            val done = mutableListOf<LongRange>()
            var refused = false

            // quartz's own loop: split what does not fit, hand over what cannot be.
            suspend fun walk(r: LongRange) {
                if (density.count(r) <= cap) {
                    done += r
                    return
                }
                refused = true
                if (r.last - r.first <= NegentropyPager.MIN_WINDOW_SECONDS) {
                    if (throwsOverMax) {
                        throw NegentropySyncException(
                            url,
                            window.copy(since = r.first, until = r.last),
                            NegentropySyncException.Reason.OVER_MAX_SYNC_EVENTS,
                            "created_at window [${r.first}, ${r.last}] still exceeds the relay's max_sync_events",
                            cap.toLong(),
                        )
                    }
                    onUnreconcilable(window.copy(since = r.first, until = r.last))
                    return
                }
                val mid = r.first + (r.last - r.first) / 2
                walk(r.first..mid)
                walk((mid + 1)..r.last)
            }
            walk(range)
            reconciled += done
            val downloaded = done.sumOf { density.count(it) }
            return NegentropySyncResult(
                needCount = downloaded,
                haveCount = 0,
                downloaded = downloaded,
                windows = done.size.coerceAtLeast(1),
                peerCap = if (refused && statesCap) cap.toLong() else null,
            )
        }

        /** Whether the fallback page is refused: a `CLOSED` with nothing delivered. */
        var refusesPages = false

        /** Events a refused page still delivered: a chunked page can serve one chunk and lose the next. */
        var refusedPagesStillDeliver = 0

        /** Which fallback pages, by call order, are refused; overrides [refusesPages] when set. */
        var refusesPageAt: ((Int) -> Boolean)? = null

        override suspend fun page(
            url: NormalizedRelayUrl,
            window: Filter,
            onEvent: suspend (Event) -> Unit,
        ): PagedWindow {
            val range = window.since!!..window.until!!
            val call = pagedRanges.size
            pagedRanges += range
            kindsAsked += window.kinds
            if (refusesPageAt?.invoke(call) ?: refusesPages) return PagedWindow(refusedPagesStillDeliver, refused = true)
            return PagedWindow(density.count(range), refused = false)
        }
    }

    private fun pager(
        index: HeldIndex,
        peer: WindowSync,
        state: SweepState = SweepState(null),
        tuning: NegPageTuning = NegPageTuning(target = 1_000, minTarget = 10, maxTarget = 100_000, slackSeconds = 60),
    ) = NegentropyPager(index, peer, state, tuning)

    private fun leg(
        since: Long,
        until: Long,
    ) = notes.copy(since = since, until = until)

    /** Windows must tile the leg exactly: no gap, no overlap. */
    private fun assertTiles(
        covered: List<LongRange>,
        since: Long,
        until: Long,
    ) {
        val sorted = covered.sortedBy { it.first }
        assertEquals(since, sorted.first().first, "sweep starts at the leg's floor")
        assertEquals(until, sorted.last().last, "sweep ends at the leg's ceiling")
        val _ = sorted.zipWithNext { a, b -> assertEquals(a.last + 1, b.first, "windows must be contiguous: $a then $b") }
    }

    // ---- (1) our side --------------------------------------------------------

    @Test
    fun `a store denser than the target is cut before any round trip`() =
        runBlocking {
            val index = FakeIndex(Density(perSecond = 100))
            val peer = FakePeer(Density(perSecond = 100))
            val out = pager(index, peer).sweep(mirror, relay, notes, leg(1_000, 1_999)) {}

            assertTrue(out.complete)
            // Only the first window must fit the starting target; clean ones grow it.
            assertTrue(peer.asked.size > 1, "a leg 100x the target must be cut")
            assertTrue(
                index.density.count(peer.asked.first()) <= 1_000,
                "first window holds ${index.density.count(peer.asked.first())} local events, over the starting target",
            )
            peer.asked.forEach { assertTrue(it in index.counted, "window $it was asked for without being counted first") }
            assertTiles(peer.reconciled, 1_000, 1_999)
            assertEquals(peer.asked.size, peer.reconciled.size)
        }

    @Test
    fun `a store that cannot be counted lets the peer decide`() =
        runBlocking {
            val index = FakeIndex(Density(perSecond = 100)).apply { answersCount = false }
            val peer = FakePeer(Density(perSecond = 100), cap = 5_000)
            val out = pager(index, peer).sweep(mirror, relay, notes, leg(1_000, 1_999)) {}

            assertTrue(out.complete)
            assertTiles(peer.reconciled, 1_000, 1_999)
            peer.reconciled.forEach { assertTrue(peer.density.count(it) <= 5_000) }
        }

    // `: Unit` is load-bearing below: `zipWithNext` returns a list and JUnit 5 skips a non-void @Test.
    @Test
    fun `windows are walked newest first`(): Unit =
        runBlocking {
            val index = FakeIndex(Density(perSecond = 100))
            val peer = FakePeer(Density(perSecond = 1))
            pager(index, peer).sweep(mirror, relay, notes, leg(1_000, 1_999)) {}

            val _ =
                peer.asked.zipWithNext { a, b ->
                    assertTrue(b.last < a.first, "windows must descend: asked $a then $b")
                }
        }

    @Test
    fun `the window cursor is the older edge, announced after the cut, and only descends`(): Unit =
        runBlocking {
            val index = FakeIndex(Density(perSecond = 100))
            val peer = FakePeer(Density(perSecond = 1))
            val announced = mutableListOf<LongRange>()
            pager(index, peer)
                .sweep(mirror, relay, notes, leg(1_000, 1_999), onWindow = { since, until -> announced += since..until }) {}

            assertEquals(peer.asked, announced.toList(), "only the windows actually reconciled are announced")
            assertTrue(announced.size > 1, "a leg 100x the target must be cut, or this test proves nothing")
            assertEquals(1_999L, announced.first().last, "the first window announced is the newest")
            assertEquals(1_000L, announced.last().first, "the last one reaches the leg's floor")
            val _ =
                announced.zipWithNext { a, b ->
                    assertTrue(b.first < a.first, "the cursor must only go back: announced $a then $b")
                }
        }

    @Test
    fun `a store that cannot count still hands the peer a bound`() =
        runBlocking {
            val index = FakeIndex(Density(perSecond = 100)).apply { answersCount = false }
            val peer = FakePeer(Density(perSecond = 100))
            val out = pager(index, peer).sweep(mirror, relay, notes, leg(1_000, 1_999)) {}

            assertTrue(out.complete)
            assertTrue(peer.targetsSeen.isNotEmpty())
            peer.targetsSeen.forEach { assertTrue(it in 10..100_000, "target $it is outside the configured bounds") }
            assertTrue(index.read.isEmpty(), "the pager must not materialise ids itself any more")
        }

    @Test
    fun `the count the pager took is not asked for twice`() =
        runBlocking {
            val index = FakeIndex(Density(perSecond = 1))
            val peer =
                object : WindowSync by FakePeer(Density(perSecond = 1)) {
                    var seen: Int? = null

                    override suspend fun reconcile(
                        url: NormalizedRelayUrl,
                        window: Filter,
                        local: NegentropyLocalIndex,
                        targetWindow: Int,
                        onProgress: ((Int, Int) -> Unit)?,
                        onUnreconcilable: suspend (Filter) -> Unit,
                        onEvent: suspend (Event) -> Unit,
                    ): NegentropySyncResult {
                        // What quartz does first for the window it is given.
                        seen = local.count(window)
                        return NegentropySyncResult(0, 0, 0, 1, null)
                    }
                }
            pager(index, peer).sweep(mirror, relay, notes, leg(1_000, 1_999)) {}

            assertEquals(1_000, peer.seen, "the primed count must come back without another query")
            assertEquals(1, index.counted.size, "one count for the window, not two")
        }

    // ---- (2) their side ------------------------------------------------------

    @Test
    fun `a cap below the target pulls it down, a cap above it does not`() =
        runBlocking {
            val tight = SweepState(null)
            pager(FakeIndex(Density(perSecond = 0)), FakePeer(Density(perSecond = 100), cap = 500), tight)
                .sweep(mirror, relay, notes, leg(1_000, 1_999)) {}
            assertEquals(400, tight.target(relay, 1_000), "the target must come down to the cap, with margin")

            val roomy = SweepState(null)
            pager(FakeIndex(Density(perSecond = 0)), FakePeer(Density(perSecond = 100), cap = 50_000), roomy)
                .sweep(mirror, relay, notes, leg(1_000, 1_999)) {}
            assertTrue(roomy.target(relay, 1_000) >= 1_000, "a cap above the target is not a reason to shrink")
        }

    @Test
    fun `a refusal with no number leaves us halving`() =
        runBlocking {
            val state = SweepState(null)
            val peer = FakePeer(Density(perSecond = 100), cap = 5_000, statesCap = false)
            pager(FakeIndex(Density(perSecond = 0)), peer, state).sweep(mirror, relay, notes, leg(1_000, 1_999)) {}

            assertTrue(state.target(relay, 1_000) < 1_000, "a split we cannot explain must still shrink the ask")
            assertNull(state.peer(relay)?.cap, "and it must not invent a cap it was never told")
        }

    @Test
    fun `a clean sweep grows the window back`() =
        runBlocking {
            val state = SweepState(null)
            state.setTarget(relay, 100)
            val index = FakeIndex(Density(perSecond = 0))
            val peer = FakePeer(Density(perSecond = 0))
            pager(index, peer, state).sweep(mirror, relay, notes, leg(1_000, 1_999)) {}

            assertTrue(state.target(relay, 1_000) > 100, "clean windows must grow the learned size")
        }

    @Test
    fun `a stated cap sizes the window in one step and is remembered`() =
        runBlocking {
            val state = SweepState(null)
            val peer = FakePeer(Density(perSecond = 100), cap = 1_000)
            pager(FakeIndex(Density(perSecond = 0)), peer, state).sweep(mirror, relay, notes, leg(1_000, 1_999)) {}

            assertEquals(1_000, state.peer(relay)?.cap, "the cap outlives the sweep that learned it")
            assertTrue(state.target(relay, 999_999) <= 800, "the target must fit under the cap with margin")
            pager(FakeIndex(Density(perSecond = 0)), FakePeer(Density(perSecond = 0)), state)
                .sweep(mirror, relay, notes, leg(2_000, 2_999)) {}
            assertTrue(state.target(relay, 999_999) <= 800)
        }

    // ---- the cursor ----------------------------------------------------------

    @Test
    fun `the cursor tracks the contiguous finished region and a completed sweep clears it`() =
        runBlocking {
            val state = SweepState(null)
            val peer = FakePeer(Density(perSecond = 1), failAt = setOf(2))
            // The failed window falls to paging, so the sweep still completes.
            val index = FakeIndex(Density(perSecond = 100))
            val out = pager(index, peer, state).sweep(mirror, relay, notes, leg(1_000, 1_999)) {}

            assertTrue(out.complete)
            assertNull(state.reconciled(SweepState.keyFor(mirror, relay, notes)), "a completed sweep leaves no cursor behind")
        }

    @Test
    fun `a stopped sweep keeps its cursor and a resume skips what it covers`() =
        runBlocking {
            val state = SweepState(null)
            // Three unread windows in a row stop the sweep, with everything above still done.
            val stopping = FakePeer(Density(perSecond = 1), failAt = setOf(1, 2, 3, 4, 5, 6)).apply { refusesPages = true }
            val index = FakeIndex(Density(perSecond = 100))
            val first = pager(index, stopping, state).sweep(mirror, relay, notes, leg(1_000, 1_999)) {}

            assertFalse(first.complete)
            val mark = assertNotNull(state.reconciled(SweepState.keyFor(mirror, relay, notes)), "a stopped sweep must leave a cursor")
            assertEquals(1_999, mark.upTo, "the finished region starts at the leg's ceiling")

            val second = FakePeer(Density(perSecond = 1))
            pager(FakeIndex(Density(perSecond = 100)), second, state).sweep(mirror, relay, notes, leg(1_000, 1_999)) {}

            second.asked.forEach {
                assertTrue(it.last < mark.downTo, "resumed windows must stay below the cursor, asked $it against $mark")
            }
        }

    @Test
    fun `a cursor from a different filter shape is not reused`() =
        runBlocking {
            val state = SweepState(null)
            state.advance(SweepState.keyFor(mirror, relay, notes), 1_500, 1_999)
            val profiles = Filter(kinds = listOf(0))
            val peer = FakePeer(Density(perSecond = 1))
            pager(FakeIndex(Density(perSecond = 0)), peer, state).sweep(mirror, relay, profiles, profiles.copy(since = 1_000, until = 1_999)) {}

            assertTiles(peer.reconciled, 1_000, 1_999)
        }

    // ---- the escape hatch ----------------------------------------------------

    @Test
    fun `a second the peer will not reconcile is split by kind`() =
        runBlocking {
            val shape = Filter(kinds = listOf(1, 7))
            // One second holds more than the cap all by itself.
            val hot = Density(perSecond = 1, spikes = mapOf(1_500L to 10_000))
            val peer = FakePeer(hot, cap = 5_000)
            val out = pager(FakeIndex(Density(perSecond = 0)), peer).sweep(mirror, relay, shape, shape.copy(since = 1_000, until = 1_999)) {}

            assertTrue(out.complete, "one un-splittable second must not cost the sweep")
            assertTrue(
                peer.kindsAsked.any { it == listOf(1) } && peer.kindsAsked.any { it == listOf(7) },
                "the dense second must be retried per kind",
            )
        }

    @Test
    fun `a per-kind slice the peer still refuses falls to paging, never to the floor`() =
        runBlocking {
            // Our side of the second is thin, so each per-kind reconcile hands the slice straight back.
            val shape = Filter(kinds = listOf(1, 7))
            val hot = Density(perSecond = 1, spikes = mapOf(1_500L to 10_000))
            val peer = FakePeer(hot, cap = 5_000)
            val out = pager(FakeIndex(Density(perSecond = 0)), peer).sweep(mirror, relay, shape, shape.copy(since = 1_000, until = 1_999)) {}

            assertTrue(out.complete)
            assertTrue(
                peer.pagedRanges.any { 1_500L in it },
                "a per-kind slice refused at any window size must be paged over REQ: ${peer.pagedRanges}",
            )
        }

    @Test
    fun `a per-kind reconcile the relay drops is counted with the sweep's own drops`() =
        runBlocking {
            val shape = Filter(kinds = listOf(1, 7))
            val hot = Density(perSecond = 1, spikes = mapOf(1_500L to 10_000))
            // Call 0 is the window; 1 and 2 are the dense second's per-kind reconciles.
            val peer = FakePeer(hot, cap = 5_000, failAt = setOf(1, 2))
            val drops = NegentropyDrops()
            val out =
                NegentropyPager(FakeIndex(Density(perSecond = 0)), peer, SweepState(null), NegPageTuning(target = 1_000, minTarget = 10, maxTarget = 100_000), drops = drops)
                    .sweep(mirror, relay, shape, shape.copy(since = 1_000, until = 1_999)) {}

            assertTrue(out.complete, "the dropped kinds were paged")
            assertEquals("2", drops.document()?.get("windows")?.toString(), "both per-kind drops are counted")
        }

    @Test
    fun `a per-kind drop that also fails its enclosing window is one socket end, counted once`() =
        runBlocking {
            val shape = Filter(kinds = listOf(1, 7))
            val end = RelayDisconnect(RelayDisconnect.Side.RELAY, 1009, "too big", null, 2_000, 1_000, SentFrames(4, 900_000, "NEG-MSG", 900, "NEG-MSG"))

            fun dropped(window: Filter) =
                NegentropySyncException(
                    relay,
                    window,
                    NegentropySyncException.Reason.UNAVAILABLE,
                    "closed: relay disconnected",
                    failure = NegentropySyncException.Failure.DISCONNECTED,
                    disconnect = end,
                )
            // quartz's shape: the hook runs inside the enclosing reconcile, on its socket, so the
            // per-kind drop ends the enclosing session too, with the same end.
            val peer =
                object : UnlistedSync {
                    override suspend fun reconcile(
                        url: NormalizedRelayUrl,
                        window: Filter,
                        local: NegentropyLocalIndex,
                        targetWindow: Int,
                        onProgress: ((Int, Int) -> Unit)?,
                        onUnreconcilable: suspend (Filter) -> Unit,
                        onEvent: suspend (Event) -> Unit,
                    ): NegentropySyncResult {
                        if (window.kinds == listOf(1)) throw dropped(window)
                        if (window.kinds == shape.kinds) {
                            onUnreconcilable(window.copy(since = 1_500, until = 1_500))
                            throw dropped(window)
                        }
                        return NegentropySyncResult(0, 0, 0, 1, null)
                    }

                    override suspend fun page(
                        url: NormalizedRelayUrl,
                        window: Filter,
                        onEvent: suspend (Event) -> Unit,
                    ) = PagedWindow(0, refused = false)
                }
            val drops = NegentropyDrops()
            NegentropyPager(FakeIndex(Density(perSecond = 0)), peer, SweepState(null), NegPageTuning(target = 1_000, minTarget = 10, maxTarget = 100_000), drops = drops)
                .sweep(mirror, relay, shape, shape.copy(since = 1_000, until = 1_999)) {}

            val doc = assertNotNull(drops.document())
            assertEquals("1", doc["windows"].toString(), "the enclosing window failed on the end the kind was counted for")
        }

    @Test
    fun `a single-kind second the peer will not reconcile is paged`() =
        runBlocking {
            val hot = Density(perSecond = 1, spikes = mapOf(1_500L to 10_000))
            val peer = FakePeer(hot, cap = 5_000)
            val out = pager(FakeIndex(Density(perSecond = 0)), peer).sweep(mirror, relay, notes, leg(1_000, 1_999)) {}

            assertTrue(out.complete)
            assertEquals(1, out.pagedWindows)
            assertTrue(peer.pagedRanges.any { 1_500L in it }, "the dense second must be paged: ${peer.pagedRanges}")
            assertTiles(peer.reconciled + peer.pagedRanges, 1_000, 1_999)
        }

    @Test
    fun `the cursor never reaches past a window that is still pending`() =
        runBlocking {
            // Checked at every count: the cursor must stay strictly above the window about to be
            // asked, and the escape hatch leaves a piece of a window pending above the slice it took.
            val state = SweepState(null)
            val shape = notes
            val hot = Density(perSecond = 10, spikes = mapOf(1_500L to 100_000))
            val peer = FakePeer(hot, cap = 20_000)
            val checking =
                object : WholeReadIndex {
                    val inner = FakeIndex(Density(perSecond = 10))

                    override suspend fun count(window: Filter): Int? {
                        val claimed = state.reconciled(SweepState.keyFor(mirror, relay, shape))
                        if (claimed != null) {
                            assertTrue(
                                claimed.downTo > window.until!!,
                                "cursor claims down to ${claimed.downTo} while ${window.since}..${window.until} is still pending",
                            )
                        }
                        return inner.count(window)
                    }

                    override suspend fun entriesFor(window: Filter): List<IdAndTime> = inner.entriesFor(window)
                }
            val out = pager(checking, peer, state).sweep(mirror, relay, shape, leg(1_000, 1_999)) {}

            assertTrue(out.complete)
            assertEquals(1, out.pagedWindows)
        }

    // ---- when negentropy is not on offer at all -------------------------------

    @Test
    fun `a peer that fails the first window is reported unusable`() =
        runBlocking {
            val peer = FakePeer(Density(perSecond = 1), failAt = setOf(0))
            val out = pager(FakeIndex(Density(perSecond = 0)), peer).sweep(mirror, relay, notes, leg(1_000, 1_999)) {}

            assertFalse(out.negentropyUsable)
            assertFalse(out.complete)
            assertEquals(1, peer.asked.size, "a relay that cannot reconcile must not be asked window after window")
            assertTrue(peer.pagedRanges.isEmpty(), "paging the whole leg is the caller's decision, not the pager's")
        }

    @Test
    fun `a resumed sweep whose first window drops pages on from its cursor`() =
        runBlocking {
            val state = SweepState(null)
            // The cursor an earlier sweep earned, stopped by its paging bound.
            state.advance(SweepState.keyFor(mirror, relay, notes), 1_500, 1_999)
            val peer = FakePeer(Density(perSecond = 1), failAt = setOf(0))
            val out = pager(FakeIndex(Density(perSecond = 0)), peer, state).sweep(mirror, relay, notes, leg(1_000, 1_999)) {}

            assertTrue(out.negentropyUsable, "a relay that reconciled before is not one that refuses negentropy")
            assertTrue(out.complete, "the dropped window was paged and the sweep went on")
            assertEquals(listOf(1_000L..1_499L), peer.pagedRanges, "only what the cursor does not claim is paged")
        }

    @Test
    fun `a fresh sweep that cannot reconcile hands back the whole leg`() =
        runBlocking {
            val peer = FakePeer(Density(perSecond = 1), failAt = setOf(0))
            val out = pager(FakeIndex(Density(perSecond = 0)), peer).sweep(mirror, relay, notes, leg(1_000, 1_999)) {}

            val rest = assertNotNull(out.outstanding)
            assertEquals(1_000, rest.since)
            assertEquals(1_999, rest.until)
        }

    // ---- when the fallback page is refused too --------------------------------

    @Test
    fun `a window whose fallback page was refused is NOT claimed by the cursor`() =
        runBlocking {
            val state = SweepState(null)
            // Dense enough to cut the leg into several windows, so the second can fall to a refused page.
            val peer = FakePeer(Density(perSecond = 100), failAt = setOf(1)).apply { refusesPages = true }
            val out = pager(FakeIndex(Density(perSecond = 100)), peer, state).sweep(mirror, relay, notes, leg(1_000, 1_999)) {}

            assertTrue(peer.pagedRanges.isNotEmpty(), "the fallback page was attempted")
            assertEquals(1, out.refusedWindows, "…and counted as a window this sweep could not read")
            assertFalse(out.complete, "a sweep holding an unread window has not verified the history")
            // The cursor is the durable half: it may only cover ground that was read.
            val held = state.reconciled(SweepState.keyFor(mirror, relay, notes))
            assertTrue(
                held == null || held.downTo > peer.pagedRanges.first().first,
                "the cursor claimed ${held?.downTo} but the window at ${peer.pagedRanges.first()} was refused",
            )
        }

    @Test
    fun `a fallback page that delivered SOME events and was still refused is not claimed`() =
        runBlocking {
            val state = SweepState(null)
            val peer =
                FakePeer(Density(perSecond = 100), failAt = setOf(1)).apply {
                    refusesPages = true
                    refusedPagesStillDeliver = 25
                }
            val out = pager(FakeIndex(Density(perSecond = 100)), peer, state).sweep(mirror, relay, notes, leg(1_000, 1_999)) {}

            assertTrue(out.downloaded >= 25, "what the served chunk delivered is kept")
            assertEquals(1, out.refusedWindows, "…and the refusal is still seen")
            assertFalse(out.complete, "so the leg cannot claim its history was verified")
        }

    @Test
    fun `a window whose fallback page was SERVED is claimed exactly as before`() =
        runBlocking {
            val state = SweepState(null)
            val peer = FakePeer(Density(perSecond = 100), failAt = setOf(1))
            val out = pager(FakeIndex(Density(perSecond = 100)), peer, state).sweep(mirror, relay, notes, leg(1_000, 1_999)) {}

            assertTrue(peer.pagedRanges.isNotEmpty(), "the fallback page was attempted")
            assertEquals(0, out.refusedWindows)
            assertTrue(out.complete, "every window was read, one way or the other")
        }

    // ---- when negentropy keeps dropping mid-sweep -----------------------------

    private val unbounded = NegPageTuning(target = 1_000, minTarget = 10, maxTarget = 100_000, slackSeconds = 60, pagedEventsPerSweep = Int.MAX_VALUE)

    @Test
    fun `a relay that drops every NEG-OPEN but serves REQs completes the sweep by paging`() =
        runBlocking {
            val state = SweepState(null)
            // The first window reconciles, so the sweep is under way when the drops start.
            val peer = FakePeer(Density(perSecond = 100), failFrom = 1)
            val out = pager(FakeIndex(Density(perSecond = 100)), peer, state, unbounded).sweep(mirror, relay, notes, leg(1_000, 1_999)) {}

            assertTrue(out.complete, "every window was read, by negentropy or by paging")
            assertEquals(0, out.refusedWindows)
            assertTrue(peer.pagedRanges.size > NegentropyPager.MAX_UNCLAIMED_IN_A_ROW, "more windows were paged than the old give-up allowed")
            assertTiles(peer.reconciled + peer.pagedRanges, 1_000, 1_999)
            assertNull(state.reconciled(SweepState.keyFor(mirror, relay, notes)), "a completed sweep leaves no cursor behind")
        }

    @Test
    fun `a relay that keeps dropping negentropy is paged without opening it on every window`() =
        runBlocking {
            val peer = FakePeer(Density(perSecond = 100), failFrom = 1)
            pager(FakeIndex(Density(perSecond = 100)), peer, tuning = unbounded).sweep(mirror, relay, notes, leg(1_000, 1_999)) {}

            assertTrue(peer.pagedRanges.size > 10, "the leg is many windows wide")
            assertEquals(1 + NegentropyPager.DROPS_BEFORE_PAGING_ONLY, peer.asked.size, "NEG-OPEN stops after a run of drops")
        }

    @Test
    fun `a relay that drops NEG-OPEN and refuses REQs stops after three unread windows and claims none of them`() =
        runBlocking {
            val state = SweepState(null)
            val peer = FakePeer(Density(perSecond = 100), failFrom = 1).apply { refusesPages = true }
            val out = pager(FakeIndex(Density(perSecond = 100)), peer, state, unbounded).sweep(mirror, relay, notes, leg(1_000, 1_999)) {}

            assertFalse(out.complete)
            assertTrue(out.negentropyUsable)
            assertEquals(NegentropyPager.MAX_UNCLAIMED_IN_A_ROW, out.refusedWindows, "reported refused, as before")
            assertEquals(NegentropyPager.MAX_UNCLAIMED_IN_A_ROW, peer.pagedRanges.size, "and stopped there")
            val held = assertNotNull(state.reconciled(SweepState.keyFor(mirror, relay, notes)))
            peer.pagedRanges.forEach { assertTrue(it.last < held.downTo, "the refused window $it was claimed by $held") }
        }

    @Test
    fun `a window the fallback read breaks the run of unread windows`() =
        runBlocking {
            // Refused, refused, served, then refused from there on.
            val peer = FakePeer(Density(perSecond = 100), failFrom = 1).apply { refusesPageAt = { it != 2 } }
            val out = pager(FakeIndex(Density(perSecond = 100)), peer, tuning = unbounded).sweep(mirror, relay, notes, leg(1_000, 1_999)) {}

            assertFalse(out.complete)
            assertEquals(2 + 1 + NegentropyPager.MAX_UNCLAIMED_IN_A_ROW, peer.pagedRanges.size, "the served page reset the count")
            assertEquals(2 + NegentropyPager.MAX_UNCLAIMED_IN_A_ROW, out.refusedWindows)
        }

    @Test
    fun `paging is bounded per sweep and the next sweep resumes below the cursor`() =
        runBlocking {
            val state = SweepState(null)
            val density = Density(perSecond = 100)
            val budget = 4_000
            // Paging-only is not carried over here, so the second sweep reconciles and shows where it resumes.
            val tuning = NegPageTuning(target = 1_000, minTarget = 10, maxTarget = 100_000, slackSeconds = 60, pagedEventsPerSweep = budget, pagingOnlySeconds = 0)
            val dropping = FakePeer(density, failFrom = 1)
            val first = pager(FakeIndex(density), dropping, state, tuning).sweep(mirror, relay, notes, leg(1_000, 1_999)) {}

            assertFalse(first.complete, "the bound stopped the sweep before the leg was done")
            assertEquals(0, first.refusedWindows, "a bound is not a refusal")
            val pagedEvents = dropping.pagedRanges.sumOf { density.count(it) }
            assertTrue(pagedEvents >= budget, "paged $pagedEvents, stopped short of the bound")
            assertTrue(pagedEvents - density.count(dropping.pagedRanges.last()) < budget, "paged $pagedEvents, a window past the bound")
            assertTrue(dropping.pagedRanges.size > NegentropyPager.MAX_UNCLAIMED_IN_A_ROW, "every window below the bound was read")

            val mark = assertNotNull(state.reconciled(SweepState.keyFor(mirror, relay, notes)), "the paged windows were claimed")
            val healthy = FakePeer(density)
            val second = pager(FakeIndex(density), healthy, state, tuning).sweep(mirror, relay, notes, leg(1_000, 1_999)) {}
            assertTrue(second.complete)
            healthy.asked.forEach { assertTrue(it.last < mark.downTo, "resumed windows must stay below the cursor, asked $it against $mark") }
        }

    @Test
    fun `a first window whose downloads go unanswered is paged and the sweep goes on`() =
        runBlocking {
            val peer = FakePeer(Density(perSecond = 100), failAt = setOf(0), unserved = true)
            val out = pager(FakeIndex(Density(perSecond = 100)), peer, tuning = unbounded).sweep(mirror, relay, notes, leg(1_000, 1_999)) {}

            assertTrue(out.complete)
            assertTrue(out.negentropyUsable)
            assertEquals(1, peer.pagedRanges.size)
            assertTiles(peer.reconciled + peer.pagedRanges, 1_000, 1_999)
        }

    @Test
    fun `unanswered downloads in two windows running do not switch the relay to paging`() =
        runBlocking {
            val state = SweepState(null)
            val peer = FakePeer(Density(perSecond = 100), failAt = setOf(1, 2), unserved = true)
            val out = pager(FakeIndex(Density(perSecond = 100)), peer, state, unbounded).sweep(mirror, relay, notes, leg(1_000, 1_999)) {}

            assertTrue(out.complete)
            assertEquals(2, peer.pagedRanges.size, "only the two windows")
            assertNull(state.pagingOnlySince(relay))
        }

    @Test
    fun `a relay that never sends an id is paged for the rest of the sweep and not after it, unless our queue was full`() =
        runBlocking {
            val state = SweepState(null)
            val peer = FakePeer(Density(perSecond = 100), failFrom = 0, unserved = true)
            assertTrue(pager(FakeIndex(Density(perSecond = 100)), peer, state, unbounded).sweep(mirror, relay, notes, leg(1_000, 1_999)) {}.complete)
            assertEquals(NegentropyPager.UNSERVED_BEFORE_PAGING, peer.asked.size)
            assertNull(state.pagingOnlySince(relay))

            // Parked during each window, and in again by the time it fails.
            var stalls = 0L
            val stalled = FakePeer(Density(perSecond = 100), failFrom = 0, unserved = true, whenUnserved = { stalls++ })
            NegentropyPager(FakeIndex(Density(perSecond = 100)), stalled, SweepState(null), unbounded, stallsSoFar = { stalls })
                .sweep(mirror, relay, notes, leg(1_000, 1_999)) {}
            assertTrue(stalled.asked.size > NegentropyPager.UNSERVED_BEFORE_PAGING, "silence of ours is not counted")
        }

    // ---- paging-only, remembered per relay -------------------------------------

    @Test
    fun `the next sweep of a relay that kept dropping negentropy pages without opening it`() =
        runBlocking {
            val state = SweepState(null)
            val dropping = FakePeer(Density(perSecond = 100), failFrom = 1)
            pager(FakeIndex(Density(perSecond = 100)), dropping, state, unbounded).sweep(mirror, relay, notes, leg(1_000, 1_999)) {}
            assertNotNull(state.pagingOnlySince(relay), "the switch to paging is kept for the relay")

            // Another ask on the same relay, an audit later: no NEG-OPEN at all.
            val next = FakePeer(Density(perSecond = 100))
            val profiles = Filter(kinds = listOf(0))
            val out = pager(FakeIndex(Density(perSecond = 100)), next, state, unbounded).sweep("profiles", relay, profiles, profiles.copy(since = 1_000, until = 1_999)) {}

            assertTrue(out.complete, "paging read every window")
            assertTrue(out.negentropyUsable, "paging-only is not 'negentropy cannot do it'")
            assertTrue(next.asked.isEmpty(), "opened negentropy on ${next.asked}")
            assertTiles(next.pagedRanges, 1_000, 1_999)
        }

    @Test
    fun `a relay that drops on the sweep's last window still has its sweeps page next time`() =
        runBlocking<Unit> {
            val state = SweepState(null)
            // Resumed, so a first window that drops is paged; what is left is two windows, and both drop.
            state.advance(SweepState.keyFor(mirror, relay, notes), 2_500, 2_999)
            val peer = FakePeer(Density(perSecond = 1), failAt = setOf(0, 1))
            val tuning = NegPageTuning(target = 1_000, minTarget = 10, maxTarget = 1_000, slackSeconds = 60, pagedEventsPerSweep = Int.MAX_VALUE)
            val out = pager(FakeIndex(Density(perSecond = 1)), peer, state, tuning).sweep(mirror, relay, notes, leg(1_000, 2_999)) {}

            assertTrue(out.complete)
            assertEquals(2, peer.pagedRanges.size, "both windows dropped and were paged")
            assertNotNull(state.pagingOnlySince(relay), "remembered though no window was left to page in this sweep")
        }

    @Test
    fun `paging-only expires, and a window that reconciles clears it`() =
        runBlocking {
            val state = SweepState(null)
            val tuning = NegPageTuning(target = 1_000, minTarget = 10, maxTarget = 100_000, slackSeconds = 60, pagingOnlySeconds = 3_600)
            state.startPagingOnly(relay, 1_000, System.currentTimeMillis() / 1000 - 3_600)
            val peer = FakePeer(Density(perSecond = 100))
            val out = pager(FakeIndex(Density(perSecond = 100)), peer, state, tuning).sweep(mirror, relay, notes, leg(1_000, 1_999)) {}

            assertTrue(out.complete)
            assertTrue(peer.pagedRanges.isEmpty(), "an hour on, negentropy is tried again")
            assertNull(state.pagingOnlySince(relay), "and once it reconciles, the relay is no longer paged")
        }

    // ---- the live head -------------------------------------------------------

    @Test
    fun `nothing inside the slack window is swept`() =
        runBlocking {
            val now = System.currentTimeMillis() / 1000
            val peer = FakePeer(Density(perSecond = 1))
            val out = pager(FakeIndex(Density(perSecond = 0)), peer).sweep(mirror, relay, notes, notes.copy(since = now - 3_600, until = now)) {}

            assertTrue(out.complete)
            peer.asked.forEach {
                assertTrue(it.last <= now - 60, "swept $it, which reaches into the live head at ${now - 60}")
            }
        }

    @Test
    fun `a leg entirely inside the live head does nothing and claims nothing`() =
        runBlocking {
            val now = System.currentTimeMillis() / 1000
            val peer = FakePeer(Density(perSecond = 1))
            val out = pager(FakeIndex(Density(perSecond = 0)), peer).sweep(mirror, relay, notes, notes.copy(since = now - 10, until = now)) {}

            assertFalse(out.complete, "the live tail owns that range; a sweep must not claim it")
            assertTrue(peer.asked.isEmpty())
        }
}
