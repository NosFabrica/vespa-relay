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
import com.nosfabrica.vespa.relay.ingest.refused.IngestOrigin
import com.nosfabrica.vespa.relay.ingest.refused.RefusalSink
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerSync
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import java.util.Collections
import java.util.concurrent.atomic.AtomicBoolean
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * A wedged pipeline must not read as a busy one: a worker held inside a pass is
 * visible from outside the process, and every worker held reads as `wedged`.
 */
class IngestWedgeTest {
    private val relayUrl = RelayUrlNormalizer.normalize("wss://here.example")
    private val signer = NostrSignerSync()

    /** Waits for [ready] or fails the test; never a fixed sleep. */
    private suspend fun settle(
        what: String,
        ready: () -> Boolean,
    ) {
        var waitedMs = 0
        while (!ready() && waitedMs < SETTLE_TIMEOUT_MS) {
            delay(5)
            waitedMs += 5
        }
        assertTrue(ready(), "timed out waiting for $what")
    }

    @Test
    fun `every worker held past the threshold is a wedge, whatever the queue depth`() =
        runBlocking {
            val scope = CoroutineScope(Job())
            val pipeline =
                IngestPipeline(
                    WedgedStore(),
                    IngestTuning(concurrency = 1, batch = 1000),
                    audit = null,
                    servingPressure = null,
                    scope = scope,
                    logPrefix = "router",
                    wedgeAfterMs = 50,
                )
            // Behind a slow upstream every worker can be held with the queue nearly empty.
            (0 until 10).map { signer.note(it) }.forEach { pipeline.submit(it, skipVerify = true) }
            pipeline.start()
            settle("the worker to enter the wedged pass") { pipeline.inBatch() == 1 }
            settle("the held pass to age past the threshold") { pipeline.wedged() }

            assertTrue(pipeline.queued.get() < pipeline.capacity, "the queue must NOT be full for this to mean anything")
            assertEquals(1, pipeline.workersRunning(), "a wedge is workers held, not workers gone")
            scope.cancel()
            pipeline.close()
        }

    @Test
    fun `a worker still waiting on the channel means ingest is moving`() =
        runBlocking {
            val scope = CoroutineScope(Job())
            val pipeline =
                IngestPipeline(
                    WedgedStore(),
                    IngestTuning(concurrency = 2, batch = 1000),
                    audit = null,
                    servingPressure = null,
                    scope = scope,
                    logPrefix = "router",
                    wedgeAfterMs = 50,
                )
            // One event for two workers: one is held, the other sits on the channel.
            pipeline.submit(signer.note(0), skipVerify = true)
            pipeline.start()
            settle("one worker to enter the wedged pass") { pipeline.inBatch() == 1 }
            settle("the held pass to age well past the threshold") { pipeline.oldestBatchMs() >= 200 }

            assertEquals(false, pipeline.wedged(), "one worker on the channel is ingest still moving")
            scope.cancel()
            pipeline.close()
        }

    @Test
    fun `a batch pass that throws costs its batch, never the worker`() =
        runBlocking {
            val scope = CoroutineScope(Job())
            val pipeline =
                IngestPipeline(
                    NostrSemanticsStore(InMemoryEventIndex(), relayUrl),
                    IngestTuning(concurrency = 1, batch = 1000),
                    audit = null,
                    servingPressure = null,
                    scope = scope,
                    logPrefix = "router",
                    refusals = FailsOnce(),
                )
            pipeline.start()
            pipeline.submit(signer.note(0), skipVerify = true)
            settle("the failed batch to be counted") { pipeline.rejected.get() == 1L }
            pipeline.submit(signer.note(1), skipVerify = true)
            settle("the next batch to be written") { pipeline.accepted.get() == 1L }

            assertEquals(1, pipeline.workersRunning(), "the worker must outlive the fault")
            assertTrue(pipeline.rejectionBreakdown().contains("ingest fault"), pipeline.rejectionBreakdown())
            scope.cancel()
            pipeline.close()
        }

    /** A timeout inside the store's client throws the same type a shutdown does; only the worker's own cancellation ends it. */
    @Test
    fun `a write cancelled from inside the store costs its events, never the worker`() =
        runBlocking {
            val scope = CoroutineScope(SupervisorJob())
            val real = NostrSemanticsStore(InMemoryEventIndex(), relayUrl)
            val cancelling = AtomicBoolean(true)
            val store =
                object : IEventStore by real {
                    override suspend fun batchInsert(events: List<Event>): List<IEventStore.InsertOutcome> = if (cancelling.get()) throw CancellationException("the client's own timeout") else real.batchInsert(events)
                }
            val pipeline = pipelineOver(store, IngestTuning(concurrency = 1, batch = 8), scope)
            pipeline.start()
            val outcomes = Collections.synchronizedList(ArrayList<IEventStore.InsertOutcome>())
            pipeline.submit(signer.note(0), skipVerify = true) { outcomes += it }
            settle("the cancelled write to be answered") { outcomes.size == 1 }
            cancelling.set(false)
            pipeline.submit(signer.note(1), skipVerify = true) { outcomes += it }
            settle("the next event to be written") { outcomes.size == 2 }

            assertTrue(outcomes[0] is IEventStore.InsertOutcome.Failed, "${outcomes[0]}")
            assertEquals(IEventStore.InsertOutcome.Accepted, outcomes[1])
            assertEquals(1, pipeline.workersRunning())
            assertEquals(pipeline.submitted.get(), pipeline.accepted.get() + pipeline.rejected.get(), "an event was lost from the counts")
            scope.cancel()
            pipeline.close()
        }

    @Test
    fun `a callback that throws a cancellation costs its own delivery, never the worker`() =
        runBlocking {
            val scope = CoroutineScope(SupervisorJob())
            val pipeline = pipelineOver(NostrSemanticsStore(InMemoryEventIndex(), relayUrl), IngestTuning(concurrency = 1, batch = 8), scope)
            pipeline.start()
            pipeline.submit(signer.note(0), skipVerify = true) { throw CancellationException("the publisher's session is gone") }
            settle("the first event to be written") { pipeline.accepted.get() == 1L }
            pipeline.submit(signer.note(1), skipVerify = true)
            settle("the next event to be written") { pipeline.accepted.get() == 2L }
            scope.cancel()
            pipeline.close()
        }

    /** Nothing restarts a worker an Error ended, so the pipeline says so to its owner and reads as stopped. */
    @Test
    fun `a worker an Error ends is reported to the owner and reads as wedged`() =
        runBlocking {
            val scope = CoroutineScope(SupervisorJob())
            val stopped = CompletableDeferred<Pair<Int, Throwable>>()
            val pipeline =
                IngestPipeline(
                    NostrSemanticsStore(InMemoryEventIndex(), relayUrl),
                    IngestTuning(concurrency = 2, batch = 1000),
                    audit = null,
                    servingPressure = null,
                    scope = scope,
                    logPrefix = "router",
                    refusals = BreaksWorker(),
                    onWorkerStopped = { worker, cause -> stopped.complete(worker to cause) },
                )
            pipeline.start()
            val outcomes = Collections.synchronizedList(ArrayList<IEventStore.InsertOutcome>())
            pipeline.submit(signer.note(0), skipVerify = true) { outcomes += it }
            val (_, cause) = withTimeout(SETTLE_TIMEOUT_MS.toLong()) { stopped.await() }

            assertTrue(cause is LinkageError, "the hook hears the Error itself: $cause")
            settle("the dead worker's loop to end") { pipeline.workersRunning() == 1 }
            assertTrue(pipeline.wedged(), "a worker gone for good is not a healthy pipeline, even with another on the channel")
            assertEquals(1, outcomes.size, "the batch it held still hears once: $outcomes")
            assertTrue(outcomes.single() is IEventStore.InsertOutcome.Failed, "${outcomes.single()}")
            scope.cancel()
            pipeline.close()
        }

    /** A sink whose look at a batch ends its worker the way a missing class does. */
    private class BreaksWorker : RefusalSink {
        override val tracksOrigins: Boolean get() = throw NoClassDefFoundError("simulated")

        override fun isSuppressed(
            event: Event,
            origin: IngestOrigin,
        ) = false

        override fun onRefused(
            event: Event,
            origin: IngestOrigin,
            reason: String,
        ) = Unit
    }

    /** A sink whose first look at a batch overflows the stack, as a pathologically nested event can. */
    private class FailsOnce : RefusalSink {
        private val failed = AtomicBoolean(false)

        override val tracksOrigins: Boolean
            get() = if (failed.compareAndSet(false, true)) throw StackOverflowError() else false

        override fun isSuppressed(
            event: Event,
            origin: IngestOrigin,
        ) = false

        override fun onRefused(
            event: Event,
            origin: IngestOrigin,
            reason: String,
        ) = Unit
    }

    /** A store whose write suspends forever. */
    private class WedgedStore : IEventStore by NostrSemanticsStore(InMemoryEventIndex(), RelayUrlNormalizer.normalize("wss://here.example")) {
        override suspend fun batchInsert(events: List<Event>): List<IEventStore.InsertOutcome> = awaitCancellation()
    }

    private companion object {
        const val SETTLE_TIMEOUT_MS = 10_000
    }
}
