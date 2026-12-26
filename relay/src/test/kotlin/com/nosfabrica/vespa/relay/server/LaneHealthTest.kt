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

import com.nosfabrica.vespa.eventstore.NostrSemanticsStore
import com.nosfabrica.vespa.eventstore.engine.memory.InMemoryEventIndex
import com.nosfabrica.vespa.relay.ingest.IngestPipeline
import com.nosfabrica.vespa.relay.ingest.IngestTuning
import com.nosfabrica.vespa.relay.progress.StoreCalls
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerSync
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** The relay's log names a write lane that is in trouble, and says nothing of one that works. */
class LaneHealthTest {
    private val signer = NostrSignerSync()
    private val calls = StoreCalls("relay")

    private fun note(n: Int): Event = signer.sign(1_700_000_000L + n, 1, emptyArray(), "note $n")

    private suspend fun until(ready: () -> Boolean) = withTimeout(10_000) { while (!ready()) delay(5) }

    /** A lane over a store that writes with [write], and its health. */
    private fun lane(
        heldAfterSec: Long = 60,
        wedgeAfterMs: Long = IngestPipeline.WEDGE_AFTER_MS,
        write: suspend (IEventStore, List<Event>) -> List<IEventStore.InsertOutcome>,
        check: suspend (IngestPipeline, LaneHealth) -> Unit,
    ) = runBlocking {
        val scope = CoroutineScope(SupervisorJob() + calls)
        val real = NostrSemanticsStore(InMemoryEventIndex())
        val store =
            object : IEventStore by real {
                override suspend fun batchInsert(events: List<Event>) = write(real, events)
            }
        val pipeline = IngestPipeline(store, IngestTuning(concurrency = 1, batch = 8), null, null, scope, "relay: publishes", wedgeAfterMs = wedgeAfterMs)
        pipeline.start()
        until { pipeline.workersRunning() == 1 }
        try {
            check(pipeline, LaneHealth("publish", pipeline, calls, heldAfterSec = heldAfterSec))
        } finally {
            scope.cancel()
            pipeline.close()
        }
    }

    @Test
    fun `a lane that writes, or has nothing to write, says nothing`() =
        lane(write = { real, events -> real.batchInsert(events) }) { pipeline, health ->
            assertEquals(emptyList(), health.lines())
            repeat(5) { pipeline.submit(note(it), skipVerify = true) }
            until { pipeline.accepted.get() == 5L }
            assertEquals(emptyList(), health.lines())
        }

    @Test
    fun `events the store fails are said once, not on every reading after`() =
        lane(write = { _, events -> events.map { IEventStore.InsertOutcome.Failed("error: no") } }) { pipeline, health ->
            pipeline.submit(note(1), skipVerify = true)
            until { pipeline.lostToStore.get() == 1L }
            val line = health.lines().first()
            assertTrue(line.startsWith("relay: publish ingest") && "1 event(s) FAILED to reach the store" in line, line)
            assertEquals(emptyList(), health.lines())
        }

    @Test
    fun `a held batch is named with the store call it waits on, before it counts as wedged`() =
        lane(heldAfterSec = 0, write = { _, _ -> awaitCancellation() }) { pipeline, health ->
            pipeline.submit(note(1), skipVerify = true)
            until { calls.snapshot().outstanding == 1 }
            val line = health.lines().first()
            assertTrue("a batch HELD" in line && "${StoreCalls.CALLER_INGEST_WRITE} ${StoreCalls.OP_BATCH_INSERT}" in line, line)
        }

    @Test
    fun `a wedged lane is named on every reading`() =
        lane(wedgeAfterMs = 1, write = { _, _ -> awaitCancellation() }) { pipeline, health ->
            pipeline.submit(note(1), skipVerify = true)
            until { pipeline.wedged() }
            repeat(2) { assertTrue(health.lines().first().contains("NOT DRAINING")) }
        }
}
