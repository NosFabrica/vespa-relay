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
import kotlin.test.Test
import kotlin.test.assertEquals

class RouterIngestTuningTest {
    @Test
    fun `the router's ingest sizing reaches the pipeline, each number in its own place`() {
        val config =
            RouterConfig(
                connectionTimeoutSec = 10,
                streams = emptyList(),
                ingestConcurrency = 3,
                ingestBatch = 700,
                ingestDedupChunk = 2_000,
                ingestLingerMs = 40,
                ingestQueueMb = 256,
            )

        assertEquals(
            // The byte budget and the shallow queue, as the serving relay's own lanes carry.
            IngestTuning(concurrency = 3, batch = 700, dedupChunk = 2_000, lingerMs = 40, patient = true, queue = 2_100, queueBytes = 256L * 1_048_576),
            config.ingestTuning(),
        )
    }
}
