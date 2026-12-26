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

import com.nosfabrica.vespa.relay.ingest.IngestPipeline
import com.nosfabrica.vespa.relay.ingest.IngestRates
import com.nosfabrica.vespa.relay.ingest.IngestReading
import com.nosfabrica.vespa.relay.ingest.queueClause
import com.nosfabrica.vespa.relay.ingest.reading
import com.nosfabrica.vespa.relay.ingest.stoppedWorkersClause
import com.nosfabrica.vespa.relay.progress.StoreCalls

/**
 * What the relay's log says of one write lane, read every [LANE_HEALTH_INTERVAL_MS]: nothing while it
 * writes, and a line per reading while a pass is held, a worker is gone or the store is losing events.
 */
class LaneHealth(
    private val lane: String,
    private val pipeline: IngestPipeline,
    private val storeCalls: StoreCalls,
    startedAtMs: Long = System.currentTimeMillis(),
    /** A pass older than this is named, well before the pipeline calls itself wedged. */
    private val heldAfterSec: Long = LANE_HEALTH_INTERVAL_MS / 1000,
) {
    private val rates = IngestRates(startedAtMs)
    private var lostBefore = 0L

    /** This reading's lines; empty when there is nothing wrong. For one caller. */
    fun lines(nowMs: Long = System.currentTimeMillis()): List<String> {
        val r = pipeline.reading(rates, storeCalls, nowMs)
        val lost = r.lostToStore - lostBefore
        lostBefore = r.lostToStore
        val held = r.oldestBatchSec >= heldAfterSec
        if (r.bottleneck != WEDGED && r.workersRunning == r.workers && lost == 0L && !held) return emptyList()
        return listOfNotNull(line(r, lost, held), pipeline.probeStatus().takeIf { it.isNotEmpty() })
    }

    private fun line(
        r: IngestReading,
        lost: Long,
        held: Boolean,
    ): String =
        "relay: $lane ingest queue ${r.queueDepth}/${r.queueCapacity}" +
            (if (r.bottleneck == WEDGED) queueClause(r) else "") +
            ", ${r.arrivingPerSec} ev/s in, ${r.eventsPerSec} ev/s out" +
            stoppedWorkersClause(r) +
            (if (held && r.bottleneck != WEDGED) ", a batch HELD for ${r.oldestBatchSec}s" + (r.oldestStoreCall?.let { " (longest store call: $it)" } ?: "") else "") +
            (if (lost > 0) ", $lost event(s) FAILED to reach the store since the last reading (${r.lostToStore} since boot); their senders were answered `error:`" else "")

    companion object {
        const val LANE_HEALTH_INTERVAL_MS = 60_000L

        private const val WEDGED = "wedged"
    }
}
