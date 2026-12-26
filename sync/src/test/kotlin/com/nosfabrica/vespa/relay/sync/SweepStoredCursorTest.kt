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
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.NegentropySyncResult
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import com.vitorpamplona.quartz.nip01Core.store.IdAndTime
import com.vitorpamplona.quartz.nip01Core.store.RejectionReason
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import java.io.File
import java.util.concurrent.CopyOnWriteArrayList
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * The persisted sweep cursor claims only windows whose events the store took: a restart resumes
 * at it, so ground claimed on a submission alone would never be read again.
 */
class SweepStoredCursorTest {
    private val relay = RelayUrlNormalizer.normalize("wss://relay.example")
    private val notes = Filter(kinds = listOf(1))
    private val leg = notes.copy(since = 1_000, until = 1_999)
    private val key = SweepState.keyFor("notes", relay, notes)

    /** A store holding ten events a second, so a target of 2,500 cuts the leg into four windows. */
    private val index =
        object : NegentropyLocalIndex {
            override suspend fun count(window: Filter): Int = ((window.until!! - window.since!! + 1) * 10).toInt()

            override suspend fun entriesFor(window: Filter): List<IdAndTime> = emptyList()
        }

    /** Serves one event at the top of every window; [refuses] windows it will neither reconcile nor page. */
    private class OnePerWindow(
        val refuses: (LongRange) -> Boolean = { false },
        val before: suspend (Int) -> Unit = {},
    ) : WindowSync {
        val asked = CopyOnWriteArrayList<LongRange>()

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
            before(asked.size)
            asked += range
            if (refuses(range)) {
                onUnreconcilable(window)
                return NegentropySyncResult(0, 0, 0, 1, null)
            }
            onEvent(PoolFixture.event(range.last.toInt(), range.last))
            return NegentropySyncResult(1, 0, 1, 1, null)
        }

        override suspend fun page(
            url: NormalizedRelayUrl,
            window: Filter,
            onEvent: suspend (Event) -> Unit,
        ) = PagedWindow(0, refused = true)
    }

    private fun pager(
        peer: WindowSync,
        state: SweepState,
    ) = NegentropyPager(index, peer, state, NegPageTuning(target = 2_500, minTarget = 2_500, maxTarget = 2_500, slackSeconds = 60))

    private val stored = IEventStore.InsertOutcome.Accepted
    private val failed = IEventStore.InsertOutcome.Failed(RejectionReason.INSERT_FAILED)

    @Test
    fun `a sweep stopped with events still queued resumes at them after a restart`() =
        runBlocking {
            val file = File.createTempFile("sweep", ".json").also { it.delete() }
            val atThird = CompletableDeferred<Unit>()
            SweepState(file).use { state ->
                // The first window is stored, the second still queued when the process stops in the third.
                val peer =
                    OnePerWindow(before = { n ->
                        if (n == 2) {
                            atThird.complete(Unit)
                            awaitCancellation()
                        }
                    })
                val sweep =
                    launch {
                        pager(peer, state).sweep("notes", relay, notes, leg) { event ->
                            val answer = track()
                            if (event.createdAt == 1_999L) answer(stored)
                        }
                    }
                withTimeout(10_000) { atThird.await() }
                sweep.cancelAndJoin()
            }

            SweepState(file).use { state ->
                assertEquals(1_750L, state.reconciled(key)?.downTo, "only the stored window is claimed")
                val peer = OnePerWindow()
                val out = pager(peer, state).sweep("notes", relay, notes, leg) { track()(stored) }
                assertEquals(1_749L, peer.asked.first().last, "the queued window is read again")
                assertTrue(out.complete)
            }
        }

    @Test
    fun `a window the store failed is not claimed and the sweep is not complete`() =
        runBlocking {
            val state = SweepState(null)
            val out = pager(OnePerWindow(), state).sweep("notes", relay, notes, leg) { track()(if (it.createdAt == 1_749L) failed else stored) }

            assertFalse(out.complete, "an event of this sweep is not in the store")
            assertEquals(1, out.unstoredWindows)
            assertEquals(1_750L, state.reconciled(key)?.downTo, "the cursor holds above the lost event")

            val again = OnePerWindow()
            val second = pager(again, state).sweep("notes", relay, notes, leg) { track()(stored) }
            assertEquals(1_749L, again.asked.first().last, "the next sweep starts at the window that lost one")
            assertTrue(second.complete)
            assertNull(state.reconciled(key), "and a complete sweep drops its cursor")
        }

    @Test
    fun `a slow store does not hold up the next window, and a store that never answers ends the wait`() =
        runBlocking {
            val state = SweepState(null)
            val peer = OnePerWindow()
            var waits = 0
            val out =
                withTimeout(10_000) {
                    pager(peer, state).sweep(
                        "notes",
                        relay,
                        notes,
                        leg,
                        awaitStored = {
                            waits++
                            assertEquals(4, peer.asked.size, "nothing waits on the store until every window is read")
                            it.awaitWithin(50)
                        },
                    ) { track() }
                }
            assertEquals(1, waits, "one silent wait answers for every window behind it")
            assertFalse(out.complete)
            assertEquals(4, out.unstoredWindows)
            assertNull(state.reconciled(key), "nothing is claimed")
        }

    @Test
    fun `a refused window keeps the cursor, and the next sweep resumes at it`() =
        runBlocking {
            val state = SweepState(null)
            val first = pager(OnePerWindow(refuses = { it.last == 1_499L }), state).sweep("notes", relay, notes, leg) { track()(stored) }
            assertFalse(first.complete)
            assertTrue(first.advanced)
            assertEquals(1_500L, state.reconciled(key)?.downTo, "the ground above the refused window is kept")

            val again = OnePerWindow(refuses = { it.last == 1_499L })
            val second = pager(again, state).sweep("notes", relay, notes, leg) { track()(stored) }
            assertEquals(1_499L, again.asked.first().last, "not the whole leg again")
            assertFalse(second.advanced, "and a relay still refusing it moved nothing")
        }

    @Test
    fun `a cursor held behind an unread window is dropped once its first window is stale`() {
        val file = File.createTempFile("sweep", ".json").also { it.delete() }
        SweepState(file, staleAfterSeconds = 100).use { state ->
            state.advance(key, 1_500, 1_999)
            state.advance(key, 2_000, 2_010)
        }
        SweepState(file, staleAfterSeconds = 100).use { state ->
            val begun = assertNotNull(state.reconciled(key)).begunAt
            state.hold(key, now = begun + 100)
            assertNotNull(state.reconciled(key), "still young enough to resume from")
            state.hold(key, now = begun + 101)
            assertNull(state.reconciled(key), "or the ground above the window would never be compared again")
        }
    }

    @Test
    fun `a dense slice's fallback pages are counted beside the reconcile they came from`() =
        runBlocking {
            // The whole window is dense; split by kind, each kind reconciles 5 and hands one slice of 7 to the page.
            var top = true
            val peer =
                object : WindowSync {
                    override suspend fun reconcile(
                        url: NormalizedRelayUrl,
                        window: Filter,
                        local: NegentropyLocalIndex,
                        targetWindow: Int,
                        onProgress: ((Int, Int) -> Unit)?,
                        onUnreconcilable: suspend (Filter) -> Unit,
                        onEvent: suspend (Event) -> Unit,
                    ): NegentropySyncResult {
                        val downloaded = if (top) 0 else 5
                        top = false
                        onUnreconcilable(window)
                        return NegentropySyncResult(downloaded, 0, downloaded, 1, null)
                    }

                    override suspend fun page(
                        url: NormalizedRelayUrl,
                        window: Filter,
                        onEvent: suspend (Event) -> Unit,
                    ) = PagedWindow(7, refused = false)
                }
            val two = Filter(kinds = listOf(1, 7))
            val out = pager(peer, SweepState(null)).sweep("notes", relay, two, two.copy(since = 1_000, until = 1_001)) {}
            assertEquals(2 * (5 + 7), out.downloaded)
        }
}
