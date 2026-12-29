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

import com.nosfabrica.vespa.relay.config.RouterConfig
import com.nosfabrica.vespa.relay.ingest.IngestTuning

/**
 * The mirror's pipeline as the router config sizes it; [IngestTuning]'s own defaults for the rest.
 *
 * A byte budget and a shallow queue, as the serving relay's own publish and mirror lanes carry: without
 * [IngestTuning.queueBytes] the pipeline bounds only the COUNT of waiting events, and a flood of
 * frame-sized events pulled from upstream could hold far more than the heap allows before back-pressure.
 */
internal fun RouterConfig.ingestTuning(): IngestTuning =
    IngestTuning(
        ingestConcurrency,
        ingestBatch,
        ingestDedupChunk,
        lingerMs = ingestLingerMs,
        patient = true,
        queue = ingestConcurrency * ingestBatch,
        queueBytes = ingestQueueMb * 1_048_576L,
    )
