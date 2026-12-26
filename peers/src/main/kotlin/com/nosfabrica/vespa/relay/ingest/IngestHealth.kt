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
package com.nosfabrica.vespa.relay.ingest

import com.nosfabrica.vespa.relay.progress.StoreCalls

/** One reading of a pipeline's counters: what either process says of its ingest, read before it is worded. */
data class IngestReading(
    val queueDepth: Int,
    val queueCapacity: Int,
    /** [bottleneckOf]'s answer, read once so a line and a document cannot disagree. */
    val bottleneck: String,
    val arrivingPerSec: Int,
    val eventsPerSec: Int,
    val workers: Int,
    val workersRunning: Int,
    val lostToStore: Long,
    /** Workers inside a batch and the oldest batch's age, which tell a held pass from a busy one. */
    val inBatch: Int,
    val oldestBatchSec: Long,
    /** The longest outstanding store call, worded; null when none is. */
    val oldestStoreCall: String?,
)

/** This pipeline now, its rates since [rates] was last read. */
fun IngestPipeline.reading(
    rates: IngestRates,
    storeCalls: StoreCalls,
    nowMs: Long = System.currentTimeMillis(),
): IngestReading {
    val (rate, arriving) = rates.next(accepted.get() + rejected.get(), submitted.get(), nowMs)
    val depth = queued.get()
    return IngestReading(
        queueDepth = depth,
        queueCapacity = capacity,
        bottleneck = bottleneckOf(wedged(), depth, capacity, rate),
        arrivingPerSec = arriving,
        eventsPerSec = rate,
        workers = workerCount,
        workersRunning = workersRunning(),
        lostToStore = lostToStore.get(),
        inBatch = inBatch(),
        oldestBatchSec = oldestBatchMs() / 1000,
        oldestStoreCall = storeCalls.describeOldest(),
    )
}

/**
 * Where the constraint is. A full queue is `ingest` only while it drains; a worker held inside
 * one batch for minutes is `wedged`.
 */
fun bottleneckOf(
    wedged: Boolean,
    depth: Int,
    capacity: Int,
    rate: Int,
): String =
    when {
        wedged -> "wedged"
        depth >= capacity -> "ingest"
        depth == 0 && rate == 0 -> "upstream"
        depth == 0 -> "downloads"
        else -> "mixed"
    }

/** What the queue's depth means, by [IngestReading.bottleneck]. */
fun queueClause(r: IngestReading): String =
    when (r.bottleneck) {
        "wedged" -> {
            if (r.workersRunning < r.workers) stoppedWedge(r) else heldWedge(r)
        }

        "ingest" -> {
            " FULL (ingest is the limit — downloads are backpressured)"
        }

        "upstream" -> {
            " empty (nothing is arriving — the limit is upstream of ingest)"
        }

        "downloads" -> {
            " drained (ingest is keeping up; downloads are the limit)"
        }

        else -> {
            ""
        }
    }

/** Every worker held in one pass: the store, or whatever the pass waits on, stopped answering. */
private fun heldWedge(r: IngestReading): String =
    " FULL and NOT DRAINING — ingest is wedged, not backpressured: " +
        "${r.inBatch}/${r.workers} worker(s) in a batch, the oldest for ${r.oldestBatchSec}s. " +
        "The store stopped answering; look there" +
        (
            r.oldestStoreCall?.let { ". Longest store call: $it" }
                ?: ". No store call is outstanding — the workers are held somewhere other than the store"
        )

/** A worker an error ended: nothing restarts it, so the process must be. */
private fun stoppedWedge(r: IngestReading): String =
    " NOT DRAINING — ${r.workers - r.workersRunning} of ${r.workers} worker(s) stopped on an error " +
        "(the `ingest worker … STOPPED` line) and nothing restarts one; restart the process"

fun stoppedWorkersClause(r: IngestReading): String {
    val stopped = r.workers - r.workersRunning
    return if (stopped > 0) ", $stopped of ${r.workers} ingest worker(s) HAVE STOPPED — that share of the queue has no drain" else ""
}

/**
 * Per-second rates of two running totals between successive readings: what left a batch and
 * what went in. Only the pair tells a full queue at 0 ev/s from a fan-out gone quiet.
 */
class IngestRates(
    private var lastAtMs: Long,
) {
    private var lastEvents = 0L
    private var lastSubmitted = 0L

    /** Out and in, per second, since the previous call. */
    fun next(
        events: Long,
        submitted: Long,
        nowMs: Long,
    ): Pair<Int, Int> {
        val windowMs = (nowMs - lastAtMs).coerceAtLeast(1)
        val out = ((events - lastEvents) * 1000.0 / windowMs).toInt()
        val arriving = ((submitted - lastSubmitted) * 1000.0 / windowMs).toInt()
        lastEvents = events
        lastSubmitted = submitted
        lastAtMs = nowMs
        return out to arriving
    }
}
