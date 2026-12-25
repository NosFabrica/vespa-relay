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
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerSync
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse

/** While the store holds writes, ingest leaves its queue where it is and loses none of it. Fails without the wait. */
class IngestHeldTest {
    private val signer = NostrSignerSync()

    private fun note(n: Int): Event = signer.sign(1_700_000_000L + n, 1, emptyArray(), "note $n")

    @Test
    fun `a held store is sent no batch, and the queue is written when it resumes`() =
        runBlocking {
            val writable = MutableStateFlow(false)
            val scope = CoroutineScope(Job())
            val pipeline =
                IngestPipeline(
                    NostrSemanticsStore(InMemoryEventIndex()),
                    IngestTuning(concurrency = 1, batch = 10),
                    audit = null,
                    servingPressure = null,
                    scope = scope,
                    wedgeAfterMs = 50,
                    awaitWritable = { writable.first { it } },
                )
            pipeline.start()
            (0 until 5).forEach { pipeline.submit(note(it), skipVerify = true) }
            delay(300)
            assertEquals(5, pipeline.queued.get())
            assertEquals(0, pipeline.accepted.get())
            assertFalse(pipeline.wedged(), "a hold is not a wedge")

            writable.value = true
            withTimeout(10_000) { while (pipeline.accepted.get() < 5) delay(5) }
            scope.cancel()
            pipeline.close()
        }
}
