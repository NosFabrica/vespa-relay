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

import com.nosfabrica.vespa.eventstore.isStoreRefusingWrites
import com.nosfabrica.vespa.relay.ingest.refused.IngestOrigin
import com.nosfabrica.vespa.relay.store.StoreCalls
import com.nosfabrica.vespa.relay.store.storeCall
import com.nosfabrica.vespa.relay.util.BootClock
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.core.isEphemeral
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import java.util.IdentityHashMap

/** The write of what [BatchAdmission] let through, every event of it tallied and answered: ephemerals without the store, the rest by bisection. */
internal class BatchWrite(
    private val writer: StoreWriter,
    /** [DropProbes.knownIds], to tell what a refused write stored after all. */
    private val knownIds: (suspend (List<String>) -> Set<String>)?,
    private val dedupChunk: Int,
    private val tally: IngestTally,
    private val faults: IngestFaults,
    private val bootName: String?,
    /** Sends again what a held store refused; null answers it refused. */
    private val held: HeldWrites?,
) {
    /**
     * Answers [admitted]'s ephemeral events Accepted, the store's verdict on them without a write, so neither their OK
     * nor their fan-out waits on or fails with the write of the rest, which is returned.
     */
    fun acceptEphemeral(
        admitted: List<Int>,
        batch: List<Inbound>,
        answers: Answers,
    ): List<Int> {
        if (admitted.none { batch[it].event.kind.isEphemeral() }) return admitted
        val storable = ArrayList<Int>(admitted.size)
        for (i in admitted) {
            if (!batch[i].event.kind.isEphemeral()) {
                storable.add(i)
                continue
            }
            // Counted before the answer, which a caller may wait on to read the count.
            tally.ephemeral.incrementAndGet()
            tally.accepted.incrementAndGet()
            bootName?.let { BootClock.once("$it: first event stored") }
            answers.answer(i, IEventStore.InsertOutcome.Accepted)
        }
        return storable
    }

    /** Write a batch through the store's bulk path; if it throws, bisect so one bad event does not cost the batch. */
    suspend fun insertIsolating(
        valid: List<Int>,
        batch: List<Inbound>,
        answers: Answers,
        origins: Map<String, IngestOrigin>,
        onHold: (Boolean) -> Unit,
    ) {
        suspend fun send(part: List<Event>) = storeCall(StoreCalls.CALLER_INGEST_WRITE, StoreCalls.OP_BATCH_INSERT, StoreCalls.events(part.size)) { writer.batchInsert(part) }
        val events = valid.map { batch[it].event }
        // By identity: the bisection hands back sublists of [events], and copies of one id are separate submissions.
        val indexOf = IdentityHashMap<Event, Int>(events.size).apply { events.forEachIndexed { k, e -> put(e, valid[k]) } }
        // Outcomes of the current write not yet in a counter; the bisection writes one half at a time.
        var owed = 0
        insertBisecting(
            events = events,
            // Booked apart from the probes: this waits on the writer mutex, they wait on the query path.
            write = { part -> strayAsFault { held?.write(part, ::send, onHold) ?: send(part) } },
            onOutcomes = { written, outcomes ->
                owed = outcomes.size
                // A misattributed rejection would suppress a wanted id, so only attribution is withheld.
                val aligned = outcomes.size == written.size
                if (!aligned) faults.misaligned(written.size, outcomes.size)
                for ((i, outcome) in outcomes.withIndex()) {
                    // Ahead of the branch, whose first statement counts the outcome.
                    owed--
                    // Before the answer, like every count a caller may read on hearing it.
                    if (outcome is IEventStore.InsertOutcome.Accepted) tally.stored.add(indexOf[written.getOrNull(i)]?.let { batch[it].jsonBytes } ?: 0L)
                    if (aligned) indexOf[written[i]]?.let { answers.answer(it, outcome) }
                    when (outcome) {
                        is IEventStore.InsertOutcome.Accepted -> {
                            tally.accepted.incrementAndGet()
                            bootName?.let { BootClock.once("$it: first event stored") }
                        }

                        is IEventStore.InsertOutcome.Rejected -> {
                            if (outcome.reason == BAD_SIGNATURE.reason) {
                                // The relay's verdict on an event left to its check, booked as our own would be.
                                if (aligned) indexOf[written[i]]?.let { noteBadSignature(batch[it]) }
                                tally.badSignatures(1)
                            } else {
                                tally.reject(outcome.reason.take(48), 1L)
                            }
                            // Only the Rejected branch reports: a Failed outcome is the store's fault.
                            if (aligned) {
                                written.getOrNull(i)?.let { event ->
                                    answers.reportRefusal(event, origins[event.id] ?: IngestOrigin.Local, outcome.reason)
                                }
                            }
                        }

                        is IEventStore.InsertOutcome.Failed -> {
                            tally.reject("store failed: ${outcome.reason.take(40)}", 1L)
                            tally.lostToStore.incrementAndGet()
                        }
                    }
                }
            },
            onOutcomesFailed = { _, e ->
                if (owed > 0) {
                    tally.reject("ingest fault: ${e.javaClass.simpleName}", owed.toLong())
                }
                faults.bookkeeping("outcome bookkeeping", e, "$owed uncounted outcome(s) tallied as lost, their refusal records lost")
            },
            onPoison = { event, e ->
                indexOf[event]?.let { answers.answer(it, IEventStore.InsertOutcome.Failed("error: the store could not take this event")) }
                tally.reject("store ${e.javaClass.simpleName}: ${e.message?.take(40)}", 1L)
                faults.poison(event, e)
            },
            onGaveUp = { gaveUp, e ->
                var lost = gaveUp
                if (e.isStoreRefusingWrites()) {
                    // A feed block can begin in the middle of a write, so part of it may have landed. Those
                    // are stored, and answered so (which also hands them to live subscriptions); the rest
                    // hear, in words that say so, that it is the relay's storage and not their event.
                    val stored = storedDespite(gaveUp)
                    if (stored.isNotEmpty()) {
                        lost = gaveUp.filter { it.id !in stored }
                        tally.accepted.addAndGet((gaveUp.size - lost.size).toLong())
                        gaveUp.forEach { event -> if (event.id in stored) tally.stored.add(indexOf[event]?.let { batch[it].jsonBytes } ?: 0L) }
                    }
                    gaveUp.forEach { event -> indexOf[event]?.let { answers.answer(it, if (event.id in stored) IEventStore.InsertOutcome.Accepted else IngestPipeline.STORE_REFUSING_WRITES) } }
                }
                // Anything else is answered by the pass's own catch-all. Tallied apart from the isolated
                // ones: "could not say which" is not "this event is bad".
                if (lost.isNotEmpty()) {
                    tally.reject("store ${e.javaClass.simpleName} (batch, unisolated)", lost.size.toLong())
                    tally.lostToStore.addAndGet(lost.size.toLong())
                }
            },
        )
    }

    /** An untrusted event's id was checked before it was sent, so only its signature is left to have failed. */
    private fun noteBadSignature(msg: Inbound) = tally.badSignatureOrigins.note(msg.event, msg.origin, BadSignatures.Check.SIGNATURE.takeIf { !msg.skipVerify })

    /**
     * Which of [events] the store holds after a write it refused whole: reads still answer while the
     * engine refuses writes, so the id probe ([knownIds]) tells. Empty without a probe, or when it fails:
     * then every one is answered refused, as before, and a publisher's retry hears `duplicate:`.
     */
    private suspend fun storedDespite(events: List<Event>): Set<String> {
        val probe = knownIds ?: return emptySet()
        return try {
            storeCall(StoreCalls.CALLER_INGEST_DEDUP, StoreCalls.OP_EXISTING_IDS, StoreCalls.ids(events.size)) {
                events
                    .map { it.id }
                    .distinct()
                    .chunked(dedupChunk)
                    .flatMapTo(HashSet()) { probe(it) }
            }
        } catch (e: Exception) {
            currentCoroutineContext().ensureActive()
            faults.bookkeeping("stored-despite probe", e, "the refused batch is answered refused whole")
            emptySet()
        }
    }

    /** [block], where a cancellation that is not this worker's own is a failure like any other, never the end of the worker. */
    private suspend fun <T> strayAsFault(block: suspend () -> T): T =
        try {
            block()
        } catch (e: CancellationException) {
            currentCoroutineContext().ensureActive()
            throw IllegalStateException("cancelled from inside the call: ${e.message}", e)
        }
}
