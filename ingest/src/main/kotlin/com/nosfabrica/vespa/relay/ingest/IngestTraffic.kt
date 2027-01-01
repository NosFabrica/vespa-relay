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

import com.nosfabrica.vespa.relay.pulse.StoreTraffic
import com.nosfabrica.vespa.relay.pulse.Volume

/** What these pipelines took in and what became of it, for the pulse page; [served] is the serving side's own count. */
fun List<IngestPipeline>.traffic(served: Volume? = null): StoreTraffic {
    // Outcomes before arrivals, so an event in between reads as waiting rather than as an outcome nobody submitted.
    val stored = fold(Volume.NONE) { sum, lane -> sum + lane.stored() }
    val ephemeral = sumOf { it.acceptedEphemeral() }
    val refused = HashMap<String, Long>()
    for (lane in this) lane.allRejectionReasons().forEach { (reason, n) -> refused.merge(reason, n, Long::plus) }
    return StoreTraffic(
        submitted = fold(Volume.NONE) { sum, lane -> sum + Volume(lane.submitted.get(), lane.submittedBytes()) },
        stored = stored,
        ephemeral = ephemeral,
        refused = refused,
        served = served,
    )
}
