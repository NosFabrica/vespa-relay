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
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.coroutines.yield
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicIntegerArray
import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertEquals

/** Publishers dropped while parked in a full queue, under a store that also fails: the queue's accounts still settle to zero. */
class IngestCancelledSubmitTest {
    private fun note(n: Int): Event = Event("%064x".format(n), "a".repeat(64), 1_700_000_000L + n, 1, emptyArray(), "note $n", "b".repeat(128))

    /** Answers every write in one of the ways a store can. */
    private class FlakyStore(
        inner: IEventStore,
    ) : IEventStore by inner {
        override suspend fun batchInsert(events: List<Event>): List<IEventStore.InsertOutcome> {
            if (Random.nextInt(4) == 0) yield()
            return when (Random.nextInt(8)) {
                0 -> throw IllegalStateException("store down")
                1 -> events.drop(1).map { IEventStore.InsertOutcome.Accepted }
                2 -> events.map { IEventStore.InsertOutcome.Failed("error: later") }
                else -> events.map { IEventStore.InsertOutcome.Accepted }
            }
        }
    }

    @Test
    fun `cancelled submits leave the queue and its byte budget at zero, and the rest hear exactly once`() =
        runBlocking {
            val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
            val budget = 8 * approxHeapBytes(note(1))
            val pipeline =
                IngestPipeline(FlakyStore(NostrSemanticsStore(InMemoryEventIndex())), IngestTuning(concurrency = 2, batch = 2, queue = 4, queueBytes = budget), null, null, scope, "test")
            pipeline.start()
            val heard = AtomicIntegerArray(SUBMITS)
            val cancelled = AtomicIntegerArray(SUBMITS)
            val next = AtomicInteger()
            val publishers =
                List(32) {
                    scope.launch {
                        while (true) {
                            val n = next.getAndIncrement()
                            if (n >= SUBMITS) break
                            val submit = launch { pipeline.submit(note(n), skipVerify = true) { heard.incrementAndGet(n) } }
                            if (n % 2 == 0) {
                                repeat(Random.nextInt(4)) { yield() }
                                submit.cancel()
                                cancelled.set(n, 1)
                            }
                            submit.join()
                        }
                    }
                }
            publishers.forEach { it.join() }
            withTimeoutOrNull(10_000) { while (pipeline.hasBacklog() || pipeline.queued.get() != 0) delay(5) }

            assertEquals(0, pipeline.queued.get(), "events still counted as queued")
            assertEquals(0L, pipeline.heldBytes(), "bytes still counted as held")
            for (n in 0 until SUBMITS) {
                if (cancelled.get(n) == 0) assertEquals(1, heard.get(n), "submission $n") else assertEquals(true, heard.get(n) <= 1, "submission $n heard twice")
            }
            pipeline.closeIntake()
            scope.cancel()
            pipeline.close()
        }

    private companion object {
        const val SUBMITS = 60_000
    }
}
