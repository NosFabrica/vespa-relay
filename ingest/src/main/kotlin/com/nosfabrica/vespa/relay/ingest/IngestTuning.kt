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

import com.nosfabrica.vespa.eventstore.EngineTuning

/** `SYNC_INGEST_CONCURRENCY`, `SYNC_INGEST_BATCH` and `VESPA_DEDUP_CHUNK` (the relay's `RELAY_*INGEST_*`), read at boot. A type so a caller cannot swap them. */
data class IngestTuning(
    val concurrency: Int,
    val batch: Int,
    /** Ids per dedup probe query: the store's own knob (`EngineTuning.dedupChunk`), so a widened stage B is matched here. */
    val dedupChunk: Int = EngineTuning.DEFAULT_DEDUP_CHUNK,
    /**
     * Events that may wait in the channel; null is the mirror's sizing (four batches, at least
     * 4,096), deep enough to ride out a download's bursts. A relay's publishes are already
     * buffered by their senders, so it asks for one batch per worker: every event waiting here
     * holds a parsed copy in the heap, up to the relay's frame limit each.
     */
    val queue: Int? = null,
    /**
     * Parsed bytes the events taken in and not yet written may hold, waiting in the channel or in
     * a worker's pass, estimated by [approxHeapBytes]; null is no bound beyond [queue]'s count. A
     * relay sets one: its publishes may each be as large as its frame limit, and a count alone lets
     * a flood of such events take the heap. One event over the budget is still admitted alone.
     */
    val queueBytes: Long? = null,
    /**
     * How long a narrow batch may wait for more while events keep arriving ([BatchFill]); 0 writes
     * whatever is waiting at once. The relay's publishes set it, since a trickle of them otherwise
     * makes one narrow write each.
     */
    val lingerMs: Long = 0,
    /** Nobody awaits an answer here, as on the mirror's lanes, so every narrow batch waits out [lingerMs], a lone event too. */
    val patient: Boolean = false,
    /**
     * Threads a batch's signature checks may spread over, the worker's own among them; 1 checks them on the worker,
     * in turn. Only the first candidate of each contest is checked ahead, so no answer or outcome moves.
     */
    val verifyThreads: Int = 1,
)
