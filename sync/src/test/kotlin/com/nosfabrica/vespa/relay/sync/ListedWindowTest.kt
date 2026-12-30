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
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import com.vitorpamplona.quartz.nip01Core.store.IdAndTime
import kotlinx.coroutines.runBlocking
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

/** Windows read by the relay's own list, and what a sweep does when that list, or our own side, gets in the way. */
class ListedWindowTest {
    private val relay = RelayUrlNormalizer.normalize("wss://listed.example")
    private val notes = Filter(kinds = listOf(1))
    private val since = 1_000_000L
    private val until = since + 64 * 3_600
    private val leg = notes.copy(since = since, until = until)

    /** One of ours every second. */
    private inner class Ours : HeldIndex {
        val read = mutableListOf<LongRange>()
        val lookups = mutableListOf<List<String>>()

        override suspend fun count(window: Filter): Int = (window.until!! - window.since!! + 1).toInt()

        override suspend fun entriesFor(window: Filter): List<IdAndTime> {
            read += window.since!!..window.until!!
            return emptyList()
        }

        override suspend fun heldAmong(
            window: Filter,
            ids: List<String>,
        ): List<IdAndTime> {
            lookups += ids
            return emptyList()
        }
    }

    /** Lists by [answer], and records the windows it was asked to list and to reconcile. */
    private inner class Peer(
        val answer: (LongRange) -> List<String>?,
        val reconciles: (NegentropyLocalIndex, Filter) -> Unit = { _, _ -> },
    ) : WindowSync {
        val listed = mutableListOf<LongRange>()
        val reconciled = mutableListOf<LongRange>()

        override suspend fun list(
            url: NormalizedRelayUrl,
            window: Filter,
            limit: Int,
            onListed: (Int) -> Unit,
        ): List<String>? {
            listed += window.since!!..window.until!!
            return answer(listed.last())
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
            reconciles(local, window)
            if (local !is ListedIndex) local.entriesFor(window)
            reconciled += window.since!!..window.until!!
            return NegentropySyncResult(0, 0, 0, 1)
        }

        override suspend fun page(
            url: NormalizedRelayUrl,
            window: Filter,
            onEvent: suspend (Event) -> Unit,
        ) = PagedWindow(0, refused = false)
    }

    private fun silent(range: LongRange) =
        NegentropySyncException(
            relay,
            notes.copy(since = range.first, until = range.last),
            NegentropySyncException.Reason.UNAVAILABLE,
            "went silent for 30000ms mid-reconcile",
            failure = NegentropySyncException.Failure.SILENT,
        )

    private fun pager(
        ours: Ours,
        peer: Peer,
        tuning: NegPageTuning = NegPageTuning(target = 10_000, minTarget = 10, listFrom = 10_000),
        state: SweepState = SweepState(null),
        stalledByUs: () -> Boolean = { false },
    ) = NegentropyPager(ours, peer, state, tuning, stalledByUs = { stalledByUs() })

    private fun NegentropyPager.sweepAll(othersWait: () -> Boolean = { false }) =
        runBlocking {
            sweep("s", relay, notes, leg, othersWait = othersWait) { _: Event -> }
        }

    @Test
    fun `a relay with little in a wide leg is read in one window, off a lookup of its own ids`() {
        val ours = Ours()
        val peer = Peer({ listOf("a", "b") })
        val out = pager(ours, peer).sweepAll()

        assertTrue(out.complete)
        assertEquals(listOf(since..until), peer.reconciled)
        assertEquals(listOf(listOf("a", "b")), ours.lookups)
        assertEquals(emptyList(), ours.read, "our own window is never read")
        assertEquals(1, out.listedWindows)
    }

    @Test
    fun `an empty list settles the window with nothing more asked`() {
        val ours = Ours()
        val peer = Peer({ emptyList() })
        assertTrue(pager(ours, peer).sweepAll().complete)
        assertEquals(emptyList(), peer.reconciled)
        assertEquals(emptyList(), ours.lookups)
    }

    @Test
    fun `a list that runs over falls back to our own side, and is asked for ever less often`() {
        val ours = Ours()
        val peer = Peer({ null })
        val out = pager(ours, peer, NegPageTuning(target = 4_000, minTarget = 10, maxTarget = 4_000, listFrom = 3_700)).sweepAll()

        assertTrue(out.complete)
        assertEquals(until - since + 1, ours.read.sumOf { it.last - it.first + 1 }, "every second was read from our side")
        assertTrue(peer.listed.size < ours.read.size / 4, "${peer.listed.size} lists for ${ours.read.size} windows")
    }

    @Test
    fun `a relay silent on its list is not asked for one at every width on the way down`() {
        val ours = Ours()
        val peer = Peer({ throw silent(it) }, { _, window -> throw silent(window.since!!..window.until!!) })
        val out = pager(ours, peer).sweepAll()

        assertFalse(out.negentropyUsable)
        assertEquals(1, peer.listed.size)
    }

    @Test
    fun `silence while our own queue holds the socket is neither struck nor paged`() {
        val state = SweepState(null)
        val out = pager(Ours(), Peer({ throw silent(it) }), state = state, stalledByUs = { true }).sweepAll()

        assertFalse(out.complete)
        assertTrue(out.negentropyUsable, "the relay is not marked as unable to reconcile")
        assertTrue(out.stoppedByUs)
        assertNull(state.pagingOnlySince(relay))
    }

    @Test
    fun `a relay that reconciles only its newest part is listed again from the second it reached`() {
        val reach = since + 10_000
        var walked = false
        val peer =
            Peer({ listOf("a") }, { local, window ->
                if (!walked) {
                    walked = true
                    runBlocking {
                        local.entriesFor(window)
                        local.entriesFor(window.copy(since = reach, until = reach))
                        local.entriesFor(window.copy(until = reach))
                    }
                }
            })
        val out = pager(Ours(), peer).sweepAll()

        assertTrue(out.complete)
        assertEquals(listOf(since..until, since..reach), peer.listed.take(2))
    }

    @Test
    fun `a sweep out of time gives its slot up only while others wait, and the next one resumes below it`() {
        val state = SweepState(null)
        val tuning = NegPageTuning(target = 4_000, minTarget = 10, maxTarget = 4_000, listFrom = Int.MAX_VALUE, sliceMs = 0)

        val yielded = pager(Ours(), Peer({ null }), tuning, state).sweepAll { true }
        assertFalse(yielded.complete)
        assertTrue(yielded.stoppedByUs)
        assertEquals(1, yielded.reconciledWindows)

        val rest = Ours()
        assertTrue(pager(rest, Peer({ null }), tuning, state).sweepAll().complete)
        assertTrue(rest.read.maxOf { it.last } < until - 60, "the part already read is not read again")
    }
}
