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

import com.nosfabrica.vespa.relay.ingest.IngestReading
import com.nosfabrica.vespa.relay.ingest.queueClause
import com.nosfabrica.vespa.relay.ingest.stoppedWorkersClause

/** One minute's reading of the process: everything the health line says, read before it is worded. */
internal data class HealthReading(
    val heapUsedMb: Long,
    val heapMaxMb: Long,
    val gc: HeapCollections.Reading,
    val ingest: IngestReading,
    val connected: Int,
    val fatals: Long,
    val retracted: Long,
    /** The serving relay's pressure, already worded; null when repairs are not yielding to it. */
    val pressure: String?,
) {
    val heapPct: Long get() = if (heapMaxMb > 0) heapUsedMb * 100 / heapMaxMb else 0

    /** Whether the heap is short: judged on what a collection left, since one that is merely due is full of garbage. */
    val atCeiling: Boolean get() = heapMaxMb > 0 && (gc.afterGcMb ?: heapUsedMb) * 100 / heapMaxMb >= 90
}

/** The once-a-minute health line, worded from one [HealthReading]. */
internal fun healthLine(r: HealthReading): String =
    "router: health heap ${r.heapUsedMb}/${r.heapMaxMb}MB (${r.heapPct}%)" +
        (r.gc.afterGcMb?.let { ", $it after the last of ${r.gc.count} GC(s) (${r.gc.pausedMs}ms)" } ?: "") +
        (if (r.atCeiling) " !! AT THE CEILING" else "") +
        ", ingest queue ${r.ingest.queueDepth}/${r.ingest.queueCapacity}" + queueClause(r.ingest) +
        ", ${r.ingest.arrivingPerSec} ev/s in, ${r.ingest.eventsPerSec} ev/s out" +
        ", ${r.connected} connected" +
        (if (r.fatals > 0) ", ${r.fatals} FATAL error(s) — threads were killed" else "") +
        (if (r.retracted > 0) ", ${r.retracted} record(s) DELETED as retracted upstream" else "") +
        (r.pressure?.let { ", $it" } ?: "") +
        stoppedWorkersClause(r.ingest) +
        (
            if (r.ingest.lostToStore > 0) {
                ", ${r.ingest.lostToStore} event(s) FAILED to reach the store (walks fetch them again, see bandsWithheld; " +
                    "a count that keeps climbing is a store that keeps failing — check the schema)"
            } else {
                ""
            }
        )
