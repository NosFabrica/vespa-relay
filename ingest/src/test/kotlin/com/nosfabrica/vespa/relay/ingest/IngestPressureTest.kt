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

import com.nosfabrica.vespa.eventstore.NostrSemanticsStore
import com.nosfabrica.vespa.eventstore.engine.memory.InMemoryEventIndex
import com.nosfabrica.vespa.relay.pressure.ServingPressure
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerSync
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import java.util.Collections
import kotlin.test.Test
import kotlin.test.assertTrue

/** A pipeline that yields to slow reads is slowed by them and never stopped. */
class IngestPressureTest {
    /** Reads far past the threshold, on a clock that never lets the mean fade. */
    private val slowReads =
        ServingPressure(thresholdMs = 1_000, maxBackoffMs = 50, clockMs = { 0 }).apply {
            repeat(ServingPressure.MIN_SAMPLES) { record(60_000) }
        }

    @Test
    fun `every publish is answered while the reads stay slow`() =
        runBlocking<Unit> {
            val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
            val pipeline =
                IngestPipeline(
                    NostrSemanticsStore(InMemoryEventIndex()),
                    IngestTuning(concurrency = 2, batch = 10, queue = 20),
                    audit = null,
                    servingPressure = slowReads,
                    scope = scope,
                    logPrefix = "test",
                )
            pipeline.start()
            try {
                val signer = NostrSignerSync()
                val answered = Collections.synchronizedList(mutableListOf<IEventStore.InsertOutcome>())
                withTimeout(30_000) {
                    repeat(50) { n -> pipeline.submit(signer.note(n), skipVerify = false) { answered += it } }
                    while (answered.size < 50) delay(10)
                }
                assertTrue(answered.all { it is IEventStore.InsertOutcome.Accepted }, "$answered")
            } finally {
                scope.cancel()
                pipeline.close()
            }
        }
}
