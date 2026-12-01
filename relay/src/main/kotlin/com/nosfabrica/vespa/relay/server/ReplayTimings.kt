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

import com.nosfabrica.vespa.eventstore.ReadShape
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import java.util.Locale
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.AtomicLongArray
import kotlin.math.ceil

/**
 * Where a stored replay spends the time before its first answer, per read shape: the permits it
 * waited for, the live gate, the store call to its first row, and the send to its EOSE. Only reads
 * that reach their EOSE are timed; [drain] reads the window and starts the next.
 */
class ReplayTimings(
    /** A read whose first answer takes this long is logged on its own; 0 logs none. */
    private val slowMs: Long = DEFAULT_SLOW_MS,
    private val slowLinesPerMinute: Int = SLOW_LINES_PER_MINUTE,
    private val clockNanos: () -> Long = System::nanoTime,
    private val log: (String) -> Unit = System.err::println,
) {
    /** A plain recall of one filter, of several, or any filter the store ranks by relevance. */
    enum class Shape { FEED, MULTI, SEARCH }

    /** Each span, in the order a read passes them; [FIRST] and [EOSE] run from the start. */
    enum class Stage { LANE, PERMIT, GATE, STORE, SEND, FIRST, EOSE }

    private val spans = Array(Shape.entries.size) { Array(Stage.entries.size) { LatencyBuckets() } }
    private val abandoned = Array(Shape.entries.size) { AtomicLong() }
    private val slowMinute = AtomicLong(Long.MIN_VALUE)
    private val slowLogged = AtomicInteger()
    private val slowUnlogged = AtomicLong()

    fun begin(filters: List<Filter>): Trace = Trace(shapeOf(filters), filters.size, clockNanos())

    /** One read's clock. Its stages are marked in order by the replay that owns it. */
    inner class Trace internal constructor(
        val shape: Shape,
        private val filters: Int,
        private val startNanos: Long,
    ) {
        private val nanos = LongArray(Stage.entries.size)
        private val ended = AtomicBoolean(false)

        @Volatile private var markNanos = startNanos

        @Volatile private var firstRowNanos = 0L

        @Volatile private var rows = 0

        /** Ends [stage], which ran since the previous mark. */
        fun passed(stage: Stage) {
            val now = clockNanos()
            nanos[stage.ordinal] = now - markNanos
            markNanos = now
        }

        /** A stored row handed to the session; the first ends the store stage. */
        fun row() {
            if (ended.get() || rows++ != 0) return
            val now = clockNanos()
            nanos[Stage.STORE.ordinal] = now - markNanos
            nanos[Stage.FIRST.ordinal] = now - startNanos
            firstRowNanos = now
        }

        /** The read's EOSE; a read with no rows answered first with it. */
        fun eose() {
            if (!ended.compareAndSet(false, true)) return
            val now = clockNanos()
            if (rows == 0) {
                nanos[Stage.STORE.ordinal] = now - markNanos
                nanos[Stage.FIRST.ordinal] = now - startNanos
            } else {
                nanos[Stage.SEND.ordinal] = now - firstRowNanos
            }
            nanos[Stage.EOSE.ordinal] = now - startNanos
            commit()
        }

        /** Ended without an EOSE: counted, not timed, so a cancelled read cannot pose as a fast one. */
        fun abandon() {
            if (ended.compareAndSet(false, true)) abandoned[shape.ordinal].incrementAndGet()
        }

        private fun commit() {
            val row = spans[shape.ordinal]
            Stage.entries.forEach { row[it.ordinal].record(nanos[it.ordinal]) }
            if (slowMs > 0 && nanos[Stage.FIRST.ordinal] >= slowMs * 1_000_000) slow()
        }

        private fun slow() {
            val minute = clockNanos() / NANOS_PER_MINUTE
            if (slowMinute.getAndSet(minute) != minute) {
                slowLogged.set(0)
                slowUnlogged.getAndSet(0).takeIf { it > 0 }?.let { log("replay SLOW: $it more in an earlier minute, not logged") }
            }
            if (slowLogged.incrementAndGet() > slowLinesPerMinute) {
                slowUnlogged.incrementAndGet()
                return
            }
            val split = SPLIT.joinToString(" ") { "${it.label} ${ms(nanos[it.ordinal])}" }
            log(
                "replay SLOW first ${ms(nanos[Stage.FIRST.ordinal])}ms eose ${ms(nanos[Stage.EOSE.ordinal])}ms: " +
                    "${shape.label}, $filters filter${if (filters == 1) "" else "s"}, $rows rows | $split ms",
            )
        }
    }

    /** One shape's reads in a window: those that reached their EOSE, those that did not, and each stage's spread. */
    class Window(
        val reads: Long,
        val abandoned: Long,
        val stages: Map<Stage, LatencyBuckets.Reading>,
    )

    /** The window since the last call, per shape that had a read end in it, and starts the next. */
    fun drainWindows(): Map<Shape, Window> =
        Shape.entries
            .associateWith { shape ->
                val stages = Stage.entries.associateWith { spans[shape.ordinal][it.ordinal].drain() }
                Window(stages.getValue(Stage.EOSE).count, abandoned[shape.ordinal].getAndSet(0), stages)
            }.filterValues { it.reads > 0 || it.abandoned > 0 }

    /** [drainWindows] as one log line, or null when no read ended: p50/p90/p99 of every stage in milliseconds, each a bucket's upper edge. */
    fun drain(windowSeconds: Long): String? {
        val windows = drainWindows()
        if (windows.isEmpty()) return null
        val parts =
            windows.map { (shape, w) ->
                "${shape.label} n=${w.reads} abandoned=${w.abandoned} " +
                    Stage.entries.joinToString(" ") { "${it.label} ${w.stages.getValue(it).percentiles()}" }
            }
        return "replay-timing[${windowSeconds}s] (p50/p90/p99 ms) " + parts.joinToString(" || ")
    }

    companion object {
        const val DEFAULT_SLOW_MS = 1_000L
        const val DEFAULT_LOG_SECONDS = 60
        const val SLOW_LINES_PER_MINUTE = 20
        private const val NANOS_PER_MINUTE = 60_000_000_000L

        private val SPLIT = listOf(Stage.LANE, Stage.PERMIT, Stage.GATE, Stage.STORE, Stage.SEND)

        fun shapeOf(filters: List<Filter>): Shape =
            when {
                filters.any { ReadShape.of(it).ranked } -> Shape.SEARCH
                filters.size > 1 -> Shape.MULTI
                else -> Shape.FEED
            }

        fun ms(nanos: Long): String = String.format(Locale.ROOT, if (nanos < 10_000_000) "%.1f" else "%.0f", nanos / 1e6)
    }
}

private val ReplayTimings.Shape.label: String get() = name.lowercase()

private val ReplayTimings.Stage.label: String get() = name.lowercase()

/**
 * A latency distribution in log-scale buckets, four to each power of two of microseconds, so an
 * edge is within a quarter of any value it stands for. Lock-free; [drain] resets it.
 */
class LatencyBuckets {
    private val counts = AtomicLongArray(BUCKETS)

    fun record(nanos: Long) {
        counts.incrementAndGet(indexOf(nanos / 1_000))
    }

    fun drain(): Reading = Reading(LongArray(BUCKETS) { counts.getAndSet(it, 0) })

    class Reading internal constructor(
        private val counts: LongArray,
    ) {
        val count: Long = counts.sum()

        /** The upper edge, in microseconds, of the bucket holding the [q] quantile; 0 when empty. */
        fun quantileMicros(q: Double): Long {
            if (count == 0L) return 0
            val rank = ceil(q * count).toLong().coerceIn(1, count)
            var seen = 0L
            for (i in counts.indices) {
                seen += counts[i]
                if (seen >= rank) return upperMicros(i)
            }
            return upperMicros(counts.lastIndex)
        }

        fun percentiles(): String = QUANTILES.joinToString("/") { ReplayTimings.ms(quantileMicros(it) * 1_000) }
    }

    companion object {
        /** Up to 2^40 microseconds, about twelve days; anything longer shares the last bucket. */
        private const val TOP_POWER = 40
        const val BUCKETS = (TOP_POWER - 1) * 4 + 4

        private val QUANTILES = listOf(0.5, 0.9, 0.99)

        fun indexOf(micros: Long): Int {
            if (micros < 4) return micros.coerceAtLeast(0).toInt()
            val power = 63 - micros.countLeadingZeroBits()
            if (power > TOP_POWER) return BUCKETS - 1
            val quarter = ((micros shr (power - 2)) and 3).toInt()
            return ((power - 1) * 4 + quarter).coerceAtMost(BUCKETS - 1)
        }

        /** The smallest value past bucket [index], in microseconds. */
        fun upperMicros(index: Int): Long {
            if (index < 4) return index + 1L
            val power = index / 4 + 1
            val quarter = index % 4
            return (5L + quarter) shl (power - 2)
        }
    }
}
