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
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import java.util.Collections
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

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
                    logPrefix = "test",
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

    @Test
    fun `a worker that was waiting on an empty queue when the hold began writes nothing into it`() =
        runBlocking {
            val writable = MutableStateFlow(true)
            val scope = CoroutineScope(Job())
            val pipeline =
                IngestPipeline(
                    NostrSemanticsStore(InMemoryEventIndex()),
                    IngestTuning(concurrency = 1, batch = 10),
                    audit = null,
                    servingPressure = null,
                    scope = scope,
                    logPrefix = "test",
                    awaitWritable = { writable.first { it } },
                )
            pipeline.start()
            delay(200)
            writable.value = false
            pipeline.submit(note(1), skipVerify = true)
            delay(300)
            assertEquals(0, pipeline.accepted.get())
            assertEquals(1, pipeline.queued.get())

            writable.value = true
            withTimeout(10_000) { while (pipeline.accepted.get() < 1) delay(5) }
            scope.cancel()
            pipeline.close()
        }

    /** The relay's own gate may still be closed when the sync's opens. */
    @Test
    fun `what the relay refuses because its store is held is sent again, and only that`() =
        runBlocking {
            val store = NostrSemanticsStore(InMemoryEventIndex())
            val local = StoreWriter.local(store)
            val sent = Collections.synchronizedList(mutableListOf<Int>())
            val relay =
                object : StoreWriter by local {
                    override suspend fun batchInsert(events: List<Event>): List<IEventStore.InsertOutcome> {
                        sent += events.size
                        val taken = if (sent.size < 3) 1 else events.size
                        return local.batchInsert(events.take(taken)) + events.drop(taken).map { IngestPipeline.STORE_REFUSING_WRITES }
                    }
                }
            val scope = CoroutineScope(Job())
            val pipeline = IngestPipeline(store, IngestTuning(concurrency = 1, batch = 10), audit = null, servingPressure = null, scope = scope, logPrefix = "test", writer = relay, awaitWritable = {}, resendMs = 10)
            val answers = Collections.synchronizedList(mutableListOf<IEventStore.InsertOutcome>())
            (0 until 4).forEach { pipeline.submit(note(it), skipVerify = true) { answers += it } }
            pipeline.start()
            withTimeout(10_000) { while (answers.size < 4) delay(5) }
            assertEquals(listOf(4, 3, 2), sent)
            assertEquals(4, answers.count { it is IEventStore.InsertOutcome.Accepted })
            assertEquals(0, pipeline.lostToStore.get())
            scope.cancel()
            pipeline.close()
        }

    @Test
    fun `a batch the relay refused is not a wedge while the hold that follows lasts`() =
        runBlocking {
            val store = NostrSemanticsStore(InMemoryEventIndex())
            val local = StoreWriter.local(store)
            val writable = MutableStateFlow(true)
            var refused = false
            val relay =
                object : StoreWriter by local {
                    // The relay sees the hold first; this side's own gate closes a moment later.
                    override suspend fun batchInsert(events: List<Event>): List<IEventStore.InsertOutcome> {
                        if (refused) return local.batchInsert(events)
                        refused = true
                        writable.value = false
                        return events.map { IngestPipeline.STORE_REFUSING_WRITES }
                    }
                }
            val scope = CoroutineScope(Job())
            val pipeline =
                IngestPipeline(store, IngestTuning(concurrency = 1, batch = 10), audit = null, servingPressure = null, scope = scope, logPrefix = "test", wedgeAfterMs = 50, writer = relay, awaitWritable = { writable.first { it } }, resendMs = 5)
            pipeline.start()
            pipeline.submit(note(1), skipVerify = true)
            withTimeout(10_000) { while (writable.value) delay(5) }
            delay(300)
            assertFalse(pipeline.wedged(), "a hold is not a wedge")
            assertEquals(0, pipeline.oldestBatchMs())
            assertTrue(pipeline.hasBacklog(), "what is held is still to be written")

            writable.value = true
            withTimeout(10_000) { while (pipeline.accepted.get() < 1) delay(5) }
            scope.cancel()
            pipeline.close()
        }
}
