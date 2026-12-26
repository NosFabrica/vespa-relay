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
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import java.util.Collections
import java.util.concurrent.ConcurrentLinkedQueue
import kotlin.coroutines.CoroutineContext
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** A submitter cancelled while it hands an event over: the queue counts that event once, whoever ends up holding it. */
class IngestHandoffTest {
    private val signer = NostrSignerSync()

    private fun note(n: Int): Event = signer.sign(1_700_000_000L + n, 1, emptyArray(), "note $n")

    /** Runs a coroutine only when told, so a cancel can land between its resume and its next step. */
    private class ByHand : CoroutineDispatcher() {
        val waiting = ConcurrentLinkedQueue<Runnable>()

        override fun dispatch(
            context: CoroutineContext,
            block: Runnable,
        ) {
            waiting += block
        }

        fun runWaiting() {
            while (true) (waiting.poll() ?: return).run()
        }
    }

    private class GatedStore(
        val real: IEventStore,
        val gate: CompletableDeferred<Unit> = CompletableDeferred(),
        val writing: CompletableDeferred<Unit> = CompletableDeferred(),
    ) : IEventStore by real {
        override suspend fun batchInsert(events: List<Event>): List<IEventStore.InsertOutcome> {
            writing.complete(Unit)
            gate.await()
            return real.batchInsert(events)
        }
    }

    private suspend fun until(ready: () -> Boolean) = withTimeout(10_000) { while (!ready()) delay(5) }

    /** One event being written, one filling the queue, and one parked in its send on [hand]. */
    private suspend fun parked(
        pipeline: IngestPipeline,
        store: GatedStore,
        hand: ByHand,
        outcomes: MutableList<IEventStore.InsertOutcome>,
    ): Job {
        pipeline.start()
        pipeline.submit(note(1), skipVerify = true) { outcomes += it }
        store.writing.await()
        pipeline.submit(note(2), skipVerify = true) { outcomes += it }
        val submitter = CoroutineScope(hand).launch { pipeline.submit(note(3), skipVerify = true) { outcomes += it } }
        hand.runWaiting()
        assertEquals(2, pipeline.queued.get(), "one in the queue and one parked in front of it")
        return submitter
    }

    @Test
    fun `a submit cancelled after its event was taken gives nothing back twice`() =
        runBlocking {
            val scope = CoroutineScope(Job())
            val store = GatedStore(NostrSemanticsStore(InMemoryEventIndex()))
            val pipeline = IngestPipeline(store, IngestTuning(concurrency = 1, batch = 1, queue = 1), null, null, scope, "router")
            val hand = ByHand()
            val outcomes = Collections.synchronizedList(ArrayList<IEventStore.InsertOutcome>())
            val submitter = parked(pipeline, store, hand, outcomes)

            // The worker drains the queue, which hands the parked event over and resumes its submitter.
            store.gate.complete(Unit)
            until { hand.waiting.isNotEmpty() }
            submitter.cancel()
            hand.runWaiting()
            until { outcomes.size == 3 && pipeline.inBatch() == 0 }

            assertTrue(outcomes.all { it is IEventStore.InsertOutcome.Accepted }, "$outcomes")
            assertEquals(0, pipeline.queued.get(), "the queue lost count of an event that was delivered")
            assertEquals(3, pipeline.submitted.get())
            scope.cancel()
            pipeline.close()
        }

    @Test
    fun `a submit cancelled while still parked leaves no trace in the queue and is answered once`() =
        runBlocking {
            val scope = CoroutineScope(Job())
            val store = GatedStore(NostrSemanticsStore(InMemoryEventIndex()))
            val pipeline = IngestPipeline(store, IngestTuning(concurrency = 1, batch = 1, queue = 1), null, null, scope, "router")
            val hand = ByHand()
            val outcomes = Collections.synchronizedList(ArrayList<IEventStore.InsertOutcome>())
            val submitter = parked(pipeline, store, hand, outcomes)

            submitter.cancel()
            hand.runWaiting()
            assertEquals(1, pipeline.queued.get())
            assertTrue(outcomes.single() is IEventStore.InsertOutcome.Failed, "$outcomes")

            store.gate.complete(Unit)
            until { outcomes.size == 3 && pipeline.inBatch() == 0 }
            assertEquals(0, pipeline.queued.get())
            assertEquals(2, pipeline.submitted.get(), "an event that never went in was counted as submitted")
            scope.cancel()
            pipeline.close()
        }
}
