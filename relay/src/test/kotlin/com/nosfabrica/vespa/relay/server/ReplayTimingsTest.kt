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
package com.nosfabrica.vespa.relay.server

import com.nosfabrica.vespa.eventstore.NostrSemanticsStore
import com.nosfabrica.vespa.eventstore.engine.memory.InMemoryEventIndex
import com.nosfabrica.vespa.relay.server.ReplayTimings.Shape
import com.nosfabrica.vespa.relay.server.ReplayTimings.Stage
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerSync
import kotlinx.coroutines.runBlocking
import java.util.Collections
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlin.test.fail

/** A replay's stages add up to what its client waited for, and only reads that reach their EOSE are timed. */
class ReplayTimingsTest {
    private var nowNanos = 0L
    private val logged = mutableListOf<String>()

    private fun timings(
        slowMs: Long = 0,
        linesPerMinute: Int = ReplayTimings.SLOW_LINES_PER_MINUTE,
    ) = ReplayTimings(slowMs, linesPerMinute, { nowNanos }, { logged += it })

    private fun at(ms: Long) {
        nowNanos = ms * 1_000_000
    }

    private val plain = listOf(Filter(kinds = listOf(1), limit = 10))

    /** The stage's single sample, read back within a bucket's width. */
    private fun ReplayTimings.Window.onlyMs(stage: Stage): Double {
        val reading = stages.getValue(stage)
        assertEquals(1L, reading.count, "one sample of $stage")
        return reading.quantileMicros(0.5) / 1_000.0
    }

    private fun assertNear(
        expectedMs: Double,
        actualMs: Double,
        what: String,
    ) = assertTrue(actualMs >= expectedMs && actualMs <= expectedMs * 1.25 + 0.001, "$what: expected ~$expectedMs ms, read $actualMs")

    @Test
    fun `every bucket edge lies above its value and within a quarter of it`() {
        var micros = 0L
        while (micros < 1L shl 39) {
            val upper = LatencyBuckets.upperMicros(LatencyBuckets.indexOf(micros))
            assertTrue(upper > micros, "$micros µs lies below its edge $upper")
            assertTrue(upper <= micros + 1 + micros / 4, "$micros µs read as $upper")
            micros = micros * 9 / 8 + 1
        }
    }

    @Test
    fun `a read with rows splits its first answer into admission, gate and store, and sends to its EOSE`() {
        val t = timings()
        at(0)
        val trace = t.begin(plain)
        at(2)
        trace.passed(Stage.LANE)
        at(30)
        trace.passed(Stage.PERMIT)
        at(31)
        trace.passed(Stage.GATE)
        at(80)
        trace.row()
        at(81)
        trace.row()
        at(90)
        trace.eose()

        val w = t.drainWindows().getValue(Shape.FEED)
        assertEquals(1L, w.reads)
        assertNear(2.0, w.onlyMs(Stage.LANE), "lane")
        assertNear(28.0, w.onlyMs(Stage.PERMIT), "permit")
        assertNear(1.0, w.onlyMs(Stage.GATE), "gate")
        assertNear(49.0, w.onlyMs(Stage.STORE), "store, gate to first row")
        assertNear(80.0, w.onlyMs(Stage.FIRST), "first answer")
        assertNear(10.0, w.onlyMs(Stage.SEND), "first row to EOSE")
        assertNear(90.0, w.onlyMs(Stage.EOSE), "eose")
        assertTrue(t.drainWindows().isEmpty(), "a drained window starts empty")
    }

    @Test
    fun `an empty read answers first with its EOSE, so the store runs to it and nothing is sent`() {
        val t = timings()
        at(0)
        val trace = t.begin(plain)
        Stage.entries.take(3).forEach { trace.passed(it) }
        at(12)
        trace.eose()

        val w = t.drainWindows().getValue(Shape.FEED)
        assertNear(12.0, w.onlyMs(Stage.STORE), "store")
        assertNear(12.0, w.onlyMs(Stage.FIRST), "first")
        assertNear(12.0, w.onlyMs(Stage.EOSE), "eose")
        assertTrue(w.onlyMs(Stage.SEND) <= 0.001, "nothing to send")
    }

    @Test
    fun `a read that ends without its EOSE is counted and never timed`() {
        val t = timings()
        at(0)
        val trace = t.begin(plain)
        at(5_000)
        trace.abandon()
        trace.eose()

        val w = t.drainWindows().getValue(Shape.FEED)
        assertEquals(0L, w.reads)
        assertEquals(1L, w.abandoned)
    }

    @Test
    fun `a read is a feed, several filters, or a search when any filter ranks`() {
        val t = timings()
        assertEquals(Shape.FEED, t.begin(plain).shape)
        assertEquals(Shape.MULTI, t.begin(plain + Filter(kinds = listOf(0), limit = 1)).shape)
        assertEquals(Shape.SEARCH, t.begin(plain + Filter(kinds = listOf(1), search = "bitcoin include:spam")).shape)
        assertEquals(Shape.FEED, t.begin(listOf(Filter(kinds = listOf(1), search = "include:spam"))).shape, "a lens alone is plain recall")
    }

    @Test
    fun `slow reads are logged by shape alone, a few a minute, and the rest are counted`() {
        val t = timings(slowMs = 100, linesPerMinute = 2)
        repeat(5) {
            at(it * 1_000L)
            val trace = t.begin(listOf(Filter(kinds = listOf(1), search = "secret words include:spam")))
            at(it * 1_000L + 150)
            trace.eose()
        }
        assertEquals(2, logged.size, "two lines in the first minute: $logged")
        assertTrue(logged.all { it.startsWith("replay SLOW first") && "search, 1 filter" in it })
        assertTrue(logged.none { "secret" in it }, "no filter content reaches the log")

        at(61_000)
        t.begin(plain).also { at(61_200) }.eose()
        assertTrue(logged.any { it == "replay SLOW: 3 more in an earlier minute, not logged" }, "$logged")
        assertEquals(4, logged.size)
    }

    @Test
    fun `the window line names each shape that had a read, and nothing when none did`() {
        val t = timings()
        assertNull(t.drain(60))
        t.begin(plain).eose()
        val line = t.drain(60) ?: fail("a read ended")
        assertTrue(line.startsWith("replay-timing[60s] (p50/p90/p99 ms) feed n=1 abandoned=0 lane "), line)
        assertTrue("search" !in line, line)
    }

    @Test
    fun `a REQ through the relay is timed from its arrival to its EOSE`(): Unit =
        runBlocking {
            val relayUrl = RelayUrlNormalizer.normalize("ws://localhost:7777")
            val store = NostrSemanticsStore(InMemoryEventIndex(), relay = relayUrl)
            val signer = NostrSignerSync()
            store.batchInsert((1..5).map { signer.sign<Event>(1_000L + it, 1, emptyArray(), "note $it") })
            val t = ReplayTimings(slowMs = 0)
            val server = NostrRelayServer(store, relayUrl, requireReadLens = false, replayTimings = t)
            val out = Collections.synchronizedList(mutableListOf<String>())
            val session = server.connect { out.add(it) }
            try {
                session.receive("""["REQ","f",{"kinds":[1],"limit":3}]""")
                awaitMessage(out) { it.startsWith("""["EOSE","f"]""") }
                session.receive("""["REQ","m",{"kinds":[1],"limit":1},{"kinds":[0],"limit":1}]""")
                awaitMessage(out) { it.startsWith("""["EOSE","m"]""") }
            } finally {
                session.close()
                server.close()
            }
            val windows = t.drainWindows()
            val feed = windows.getValue(Shape.FEED)
            assertEquals(1L, feed.reads)
            assertEquals(1L, windows.getValue(Shape.MULTI).reads)
            val first = feed.stages.getValue(Stage.FIRST).quantileMicros(0.5)
            val eose = feed.stages.getValue(Stage.EOSE).quantileMicros(0.5)
            assertTrue(first in 1..eose, "the first answer comes before the EOSE: $first µs, $eose µs")
        }

    private fun awaitMessage(
        out: List<String>,
        match: (String) -> Boolean,
    ): String {
        val deadline = System.currentTimeMillis() + 10_000
        while (System.currentTimeMillis() < deadline) {
            synchronized(out) { out.firstOrNull(match) }?.let { return it }
            Thread.sleep(20)
        }
        fail("no matching message; got ${synchronized(out) { out.toList() }}")
    }
}
