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

import com.nosfabrica.vespa.relay.ingest.refused.IngestOrigin
import com.nosfabrica.vespa.relay.ingest.refused.RefusalSink
import com.nosfabrica.vespa.relay.pressure.ServingPressure
import com.nosfabrica.vespa.relay.pulse.Volume
import com.nosfabrica.vespa.relay.util.BootClock
import com.nosfabrica.vespa.relay.util.jsonBytes
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.relay.server.backend.EventIngest
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import com.vitorpamplona.quartz.nip01Core.store.RejectionReason
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.asCoroutineDispatcher
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.channels.ClosedSendChannelException
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicIntegerArray
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.AtomicLongArray

/**
 * The pipeline every event this deployment stores funnels through, mirrored or published: a
 * bounded channel and a pool of workers draining it in batches through [IEventStore.batchInsert].
 * Only a verified event may shadow another, in batch or in the store. A full channel suspends
 * [submit]. As an [EventIngest] it is the relay's writer too, answering each publish's OK.
 */
class IngestPipeline(
    store: IEventStore,
    tuning: IngestTuning,
    private val audit: ParseAudit?,
    // Clients first: ingest yields when their reads slow down.
    private val servingPressure: ServingPressure?,
    private val scope: CoroutineScope,
    /** The owning process and lane, on every line this logs: `router`, `relay: publishes`. */
    private val logPrefix: String,
    private val probes: DropProbes = DropProbes.None,
    private val refusals: RefusalSink = RefusalSink.None,
    /** How long a batch pass runs before the pipeline reads as wedged rather than backpressured. */
    private val wedgeAfterMs: Long = WEDGE_AFTER_MS,
    /** Where a batch is written: the store, or the serving relay ([RelayWriter]). [DropProbes] read the store either way. */
    private val writer: StoreWriter = StoreWriter.local(store),
    /** Names the first event submitted and the first stored as `boot:` lines ([BootClock]); null prints neither. */
    private val bootName: String? = null,
    /** Told once per worker whose loop an uncaught throwable ended; nothing restarts it, so its owner decides what follows. */
    private val onWorkerStopped: ((worker: Int, cause: Throwable) -> Unit)? = null,
    /**
     * Suspends while the store holds writes; for a pipeline whose events can wait, where the full queue is what
     * pauses the walks. Such a pipeline also keeps what the relay it writes to refuses for the same reason, and
     * sends it again: the two watch the store apart, so either may hold first. Null where a publisher awaits its OK.
     */
    private val awaitWritable: (suspend () -> Unit)? = null,
    /** The first pause before a refused batch is sent again; doubled up to [HeldWrites.RESEND_MAX_MS]. */
    resendMs: Long = HeldWrites.RESEND_MS,
    /** What the store lately said it holds, where many upstreams offer the same events; null asks the store about every copy. */
    private val settled: SettledIds? = null,
) : EventIngest {
    private val workers = tuning.concurrency
    private val configuredBatch = tuning.batch

    /** How many downloaded events may wait for ingest. */
    val capacity = tuning.queue?.coerceIn(1, MAX_INBOUND_QUEUE) ?: (tuning.batch * 4).coerceIn(4_096, MAX_INBOUND_QUEUE)

    /** Parsed bytes the events taken in and not yet written may hold, when [IngestTuning.queueBytes] asks for a bound. */
    private val intakeBudget = tuning.queueBytes?.let { ByteBudget(it) }

    /** How many events one worker takes per pass, capped to its fair share of the channel. */
    private val batchSize = tuning.batch.coerceAtMost((capacity / workers).coerceAtLeast(1))

    private val inbound = Channel<Inbound>(capacity, onUndeliveredElement = ::undelivered)

    private val fill = BatchFill(batchSize, tuning.lingerMs, patient = tuning.patient)

    /** One worker fills at a time while batches linger, or an idle worker would take the events a lingering one waits for. */
    private val fillTurn = if (workers > 1 && tuning.lingerMs > 0) Mutex() else null

    /** Threads the ingest workers own outright, so batch work stays off the shared pool. */
    private val pool =
        Executors
            .newFixedThreadPool(workers) { r ->
                Thread(r, "vespa-relay-ingest").apply { isDaemon = true }
            }.asCoroutineDispatcher()

    private val tally = IngestTally()

    private val faults = IngestFaults(logPrefix)

    private val admission = BatchAdmission(probes, tuning.dedupChunk, tuning.verifyThreads, writer, tally, logPrefix)

    private val write = BatchWrite(writer, probes.knownIds, tuning.dedupChunk, tally, faults, bootName, awaitWritable?.let { HeldWrites(it, resendMs, logPrefix) })

    val accepted: AtomicLong get() = tally.accepted
    val rejected: AtomicLong get() = tally.rejected
    val submitted: AtomicLong get() = tally.submitted
    val lostToStore: AtomicLong get() = tally.lostToStore
    val suppressed: AtomicLong get() = tally.suppressed

    fun submittedBytes(): Long = tally.submittedBytes.get()

    fun stored(): Volume = tally.stored.read()

    /** Ephemeral events this pipeline accepted without a write. */
    fun acceptedEphemeral(): Long = tally.ephemeral.get()

    fun allRejectionReasons(): List<Pair<String, Long>> = tally.rejectionReasons(Int.MAX_VALUE)

    fun suppressionBreakdown(): String = tally.suppressionBreakdown()

    fun rejectionReasons(): List<Pair<String, Long>> = tally.rejectionReasons()

    fun rejectionBreakdown(): String = tally.rejectionBreakdown()

    /** Which relays sent the copies whose id or signature did not check. */
    val badSignatures: BadSignatures get() = tally.badSignatureOrigins

    /** What each drop-probe is currently doing, for the stats line. Empty until a gate has judged anything. */
    fun probeStatus(): String = admission.probeStatus()

    /** How full [inbound] is; Channel does not expose its depth. */
    val queued = AtomicInteger()

    /** Producers suspended in a full queue, per relay, counted only while the send actually suspends. */
    private val parked = ConcurrentHashMap<NormalizedRelayUrl, Parking>()

    private class Parking {
        val now = AtomicInteger()
        val ever = AtomicLong()

        fun enter() {
            ever.incrementAndGet()
            now.incrementAndGet()
        }

        fun leave() = now.decrementAndGet()
    }

    /** How many producers are suspended in a full queue on this relay's events right now. */
    fun parkedOn(url: NormalizedRelayUrl): Int = parked[url]?.now?.get() ?: 0

    /** How many times a producer was suspended on this relay's events so far, over or not. */
    fun parksOn(url: NormalizedRelayUrl): Long = parked[url]?.ever?.get() ?: 0L

    /** At capacity: the next [submit] would suspend its caller, and with it that caller's socket. */
    fun isFull(): Boolean = queued.get() >= capacity

    /**
     * At most half full, by count AND by bytes when [IngestTuning.queueBytes] bounds them: room for
     * a resumed download's page without parking its socket again. A spent byte budget parks a
     * submit as surely as a full channel does, before it is ever counted as queued.
     */
    fun hasHeadroom(): Boolean = queued.get() <= capacity / 2 && (intakeBudget?.let { it.heldBytes <= it.limit / 2 } ?: true)

    /** Room in the byte budget: while it is spent, submits park and a lingering batch waits for nothing. */
    private fun budgetOpen(): Boolean = intakeBudget?.let { it.heldBytes < it.limit } ?: true

    /** Parsed bytes held against [IngestTuning.queueBytes] right now; zero without a bound. */
    internal fun heldBytes(): Long = intakeBudget?.heldBytes ?: 0L

    /** When each worker entered its current batch pass, or 0 while it waits on the channel. */
    private val busySince = AtomicLongArray(workers)

    /** 1 for each worker whose batch waits for the store to take writes again. */
    private val holding = AtomicIntegerArray(workers)

    /** Worker loops still running. Below [workers] means one exited and nothing drains its share. */
    private val loopsRunning = AtomicInteger()

    /** Worker loops an uncaught throwable ended, as opposed to a closed channel. */
    private val workersStopped = AtomicInteger()

    fun start() {
        if (batchSize < configuredBatch) {
            System.err.println(
                "$logPrefix: ingest batch $configuredBatch capped to $batchSize — $workers worker(s) share a " +
                    "$capacity-event queue. Fewer, wider workers ingest faster: each write takes the store's one lock",
            )
        }
        if (probes.knownIds != null && batchSize < BatchAdmission.PROBE_MIN_VERIFIABLE) {
            System.err.println(
                "$logPrefix: ingest batch $batchSize is under the ${BatchAdmission.PROBE_MIN_VERIFIABLE}-event width the dedup " +
                    "probe needs — duplicates will be verified before the store rejects them",
            )
        }
        repeat(workers) { worker -> scope.launch(pool) { loop(worker) } }
    }

    /** After a delete made around this pipeline: a deleted event offered again must reach the store. */
    fun forgetSettled() {
        settled?.forgetAll()
    }

    /**
     * Hand an event to the pool, suspending the caller if the buffer is full. Never blocks:
     * producers and the store share the coroutine pool.
     */
    suspend fun submit(
        event: Event,
        skipVerify: Boolean,
        origin: IngestOrigin = IngestOrigin.Local,
        onOutcome: ((IEventStore.InsertOutcome) -> Unit)? = null,
    ) {
        // Checked after the caller's SyncCoverage.observe, so the leg keeps its per-kind evidence.
        if (refusals.isSuppressed(event, origin)) {
            tally.suppressed.incrementAndGet()
            deliver(onOutcome, SUPPRESSED, faults)
            return
        }
        // Ahead of the queue, so ground other relays already covered passes at the speed of the wire.
        if (settled?.holds(event) == true) {
            tally.submitted.incrementAndGet()
            tally.submittedBytes.addAndGet(event.jsonBytes())
            tally.reject(RejectionReason.DUPLICATE.take(48), 1L)
            deliver(onOutcome, DUPLICATE, faults)
            return
        }
        // Before it is counted as queued: a publish waiting here is the connection's backpressure,
        // like a full channel, and holds nothing of the pipeline yet. Counted as PARKED while it
        // actually waits, as a suspended send is: either way the caller's socket stops reading, and
        // a walk that sees silence must be able to tell it was ours.
        val weight =
            intakeBudget?.let { budget ->
                approxHeapBytes(event).also { bytes ->
                    if (!budget.tryAcquire(bytes)) {
                        val held = origin.url?.let { parked.computeIfAbsent(it) { Parking() } }
                        held?.enter()
                        try {
                            budget.acquire(bytes)
                        } finally {
                            held?.leave()
                        }
                    }
                }
            } ?: 0L
        // Counted before the send, or a fast worker decrements first; [undelivered] takes it back.
        queued.incrementAndGet()
        tally.submitted.incrementAndGet()
        val jsonBytes = event.jsonBytes()
        tally.submittedBytes.addAndGet(jsonBytes)
        try {
            val inbound = Inbound(event, skipVerify, origin, onOutcome, weight, jsonBytes)
            // The fast path first, so `parked` counts only a send that suspends.
            if (!this.inbound.trySend(inbound).isSuccess) {
                val held = origin.url?.let { parked.computeIfAbsent(it) { Parking() } }
                held?.enter()
                try {
                    this.inbound.send(inbound)
                } finally {
                    held?.leave()
                }
            }
            bootName?.let { BootClock.once("$it: first event submitted") }
        } catch (_: ClosedSendChannelException) {
            // Shutdown raced this event in; [undelivered] answered it.
        }
    }

    /**
     * Takes back what [submit] counted for an event no worker will take, and answers it. Called by the
     * channel, the only one that knows: a cancelled `send` throws whether or not its event was delivered.
     */
    private fun undelivered(inbound: Inbound) {
        queued.decrementAndGet()
        tally.submitted.decrementAndGet()
        tally.submittedBytes.addAndGet(-inbound.jsonBytes)
        intakeBudget?.release(inbound.weight)
        deliver(inbound.onOutcome, SHUTTING_DOWN, faults)
    }

    /** A publish: answered once with its outcome, from a worker thread. */
    override suspend fun submit(
        event: Event,
        skipVerify: Boolean,
        onComplete: (IEventStore.InsertOutcome) -> Unit,
    ) = submit(event, skipVerify, IngestOrigin.Local, onComplete)

    override fun hasBacklog(): Boolean = queued.get() > 0 || inBatch() > 0

    /**
     * One worker: take a batch off the channel, run it through the store, repeat. The exit is
     * reported because the scope's SupervisorJob lets one worker die while the others run on.
     */
    private suspend fun loop(worker: Int) {
        loopsRunning.incrementAndGet()
        try {
            drain(worker)
        } catch (e: Throwable) {
            if (e is CancellationException) currentCoroutineContext().ensureActive()
            System.err.println(
                "$logPrefix: ingest worker $worker STOPPED on ${e.javaClass.simpleName}: ${e.message} — " +
                    "${loopsRunning.get() - 1} of $workers worker(s) left to drain the queue",
            )
            workersStopped.incrementAndGet()
            val _ = onWorkerStopped?.let { hook -> runCatching { hook(worker, e) } }
            throw e
        } finally {
            loopsRunning.decrementAndGet()
        }
    }

    private suspend fun drain(worker: Int) {
        val batch = ArrayList<Inbound>(batchSize)
        val source = inbound.asBatchSource()
        while (scope.isActive) {
            servingPressure?.backoffMs()?.takeIf { it > 0 }?.let { delay(it) }
            val open = fillTurn?.withLock { fill.fill(source, batch, ::budgetOpen) } ?: fill.fill(source, batch, ::budgetOpen)
            if (!open) break
            // After the fill, which may have waited on an empty queue since before the hold began.
            holdOut(batch)
            // Around the whole pass: the only record that a worker is inside a store round trip.
            // Marked before the batch leaves [queued], so hasBacklog() never reads an event that
            // is out of the channel and not yet answered as no backlog at all.
            busySince.set(worker, System.currentTimeMillis())
            queued.addAndGet(-batch.size)
            // Events of this pass no counter has taken yet; what a fault loses.
            var untallied = batch.size
            val answers = Answers(batch, refusals, tally, faults, settled)
            try {
                val admitted = admission.admit(batch, answers)
                untallied = admitted.size
                if (admitted.isEmpty()) continue
                // Before the batch write, where a report raised in parallel has no single event.
                audit?.let { for (i in admitted) it.inspect(batch[i].event) }
                val valid = if (writer.acceptsEphemeralUnwritten) write.acceptEphemeral(admitted, batch, answers) else admitted
                untallied = valid.size
                if (valid.isEmpty()) continue
                val origins =
                    if (refusals.tracksOrigins) valid.associateTo(HashMap(valid.size)) { batch[it].event.id to batch[it].origin } else emptyMap()
                // The write tallies every event it is handed, through its own callbacks.
                untallied = 0
                // A hold is not a wedge, however long it lasts, and each resend is a pass begun anew; its events still count as backlog.
                write.insertIsolating(valid, batch, answers, origins) { held ->
                    if (!held) busySince.set(worker, System.currentTimeMillis())
                    holding.set(worker, if (held) 1 else 0)
                }
            } catch (e: Exception) {
                // Our own cancellation ends the worker; a stray one costs the batch, like any fault.
                currentCoroutineContext().ensureActive()
                lostToFault(untallied, e)
            } catch (e: StackOverflowError) {
                // A pathological event costs its batch, never the worker; other Errors still end it.
                lostToFault(untallied, e)
            } finally {
                // Whatever the pass did not answer, a fault took: every submission hears exactly once.
                answers.rest(IEventStore.InsertOutcome.Failed(RejectionReason.INSERT_FAILED))
                intakeBudget?.let { budget -> budget.release(batch.sumOf { it.weight }) }
                busySince.set(worker, 0)
            }
        }
    }

    /** Waits until the store takes writes, with [batch] still counted as queued; a shutdown meanwhile answers it. */
    private suspend fun holdOut(batch: List<Inbound>) {
        val wait = awaitWritable ?: return
        try {
            wait()
        } catch (e: CancellationException) {
            queued.addAndGet(-batch.size)
            Answers(batch, refusals, tally, faults).rest(SHUTTING_DOWN)
            intakeBudget?.release(batch.sumOf { it.weight })
            throw e
        }
    }

    /** A batch pass threw; its untallied events are counted lost and the worker carries on. */
    private fun lostToFault(
        untallied: Int,
        e: Throwable,
    ) {
        if (untallied > 0) tally.reject("ingest fault: ${e.javaClass.simpleName}", untallied.toLong())
        faults.passFailed(untallied, e)
    }

    /** Workers inside a batch pass right now; with [oldestBatchMs], what tells backpressure from a wedge. */
    fun inBatch(): Int = (0 until workers).count { busySince.get(it) != 0L }

    fun oldestBatchMs(): Long {
        val now = System.currentTimeMillis()
        var oldest = 0L
        for (i in 0 until workers) {
            busySince.get(i).takeIf { it != 0L && holding.get(i) == 0 }?.let { oldest = maxOf(oldest, now - it) }
        }
        return oldest
    }

    val workerCount: Int get() = workers

    /** How many workers are still looping. Below [workerCount] means a worker exited. */
    fun workersRunning(): Int = loopsRunning.get()

    /** Worker loops an uncaught throwable ended; nothing restarts one, so above zero ingest is short a drain for good. */
    fun workersStopped(): Int = workersStopped.get()

    /**
     * Whether ingest has stopped: a worker died ([workersStopped]), or no worker is waiting on the channel and
     * none has started a batch within [wedgeAfterMs]. Defined by the workers, not the queue depth. Reports, never ends.
     */
    fun wedged(): Boolean {
        // The loop below is vacuously true over no workers.
        if (workers == 0) return false
        if (workersStopped.get() > 0) return true
        val now = System.currentTimeMillis()
        for (i in 0 until workers) {
            val since = busySince.get(i)
            if (since == 0L || holding.get(i) != 0 || now - since < wedgeAfterMs) return false
        }
        return true
    }

    /** Stop accepting events; parked producers are released. */
    fun closeIntake() {
        inbound.close()
    }

    /** After [closeIntake]: true once every worker has written what it held and exited, false at [deadlineNanos]. */
    fun awaitDrained(deadlineNanos: Long): Boolean {
        while (loopsRunning.get() > 0) {
            if (System.nanoTime() - deadlineNanos >= 0) return false
            Thread.sleep(DRAIN_POLL_MS)
        }
        return true
    }

    /**
     * Called after the scope is cancelled, so a worker mid-batch is cancelled rather than stranded. What no
     * worker took is answered as shutting down: every submission hears exactly once.
     */
    override fun close() {
        val _ = runCatching { pool.close() }
        while (true) {
            val left = inbound.tryReceive().getOrNull() ?: break
            queued.decrementAndGet()
            intakeBudget?.release(left.weight)
            deliver(left.onOutcome, SHUTTING_DOWN, faults)
        }
    }

    companion object {
        /** What a publisher hears while the store's engine refuses every write (a feed block): try later. */
        val STORE_REFUSING_WRITES = IEventStore.InsertOutcome.Failed("error: the relay's storage is not accepting writes right now; try again later")

        private const val MAX_INBOUND_QUEUE = 16_384

        private const val DRAIN_POLL_MS = 10L

        /** A false `wedged` is worse than a late one. Nothing here stops the pass. */
        const val WEDGE_AFTER_MS = 600_000L
    }
}
