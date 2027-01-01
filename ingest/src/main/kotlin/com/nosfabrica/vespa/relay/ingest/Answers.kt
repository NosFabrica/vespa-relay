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
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.crypto.verifyId
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import com.vitorpamplona.quartz.nip01Core.store.RejectionReason

// What a publisher hears, in the store's own words, for the verdicts reached before the store.
internal val DUPLICATE = IEventStore.InsertOutcome.Rejected(RejectionReason.DUPLICATE)
internal val REPLACED = IEventStore.InsertOutcome.Rejected(RejectionReason.REPLACED)
internal val BAD_SIGNATURE = IEventStore.InsertOutcome.Rejected("invalid: bad signature or id")
internal val SUPPRESSED = IEventStore.InsertOutcome.Rejected("blocked: refused twice before")
internal val SHUTTING_DOWN = IEventStore.InsertOutcome.Failed("error: relay shutting down")
private val UNSEATED = IEventStore.InsertOutcome.Failed("error: a newer version in the same batch was not stored")

/** One submission as the channel carries it. */
internal class Inbound(
    val event: Event,
    val skipVerify: Boolean,
    val origin: IngestOrigin,
    val onOutcome: ((IEventStore.InsertOutcome) -> Unit)?,
    /** What it holds of the pipeline's byte budget, returned once its pass is over. */
    val weight: Long,
    /** Its size as JSON, for the tally. */
    val jsonBytes: Long = 0L,
)

/** Tells a submitter its [outcome]; a callback that throws costs its own delivery alone. */
internal fun deliver(
    onOutcome: ((IEventStore.InsertOutcome) -> Unit)?,
    outcome: IEventStore.InsertOutcome,
    faults: IngestFaults,
) {
    if (onOutcome == null) return
    try {
        onOutcome(outcome)
    } catch (e: Exception) {
        faults.bookkeeping("outcome callback", e, "that submission's answer is lost")
    }
}

/**
 * Each submission's one answer for a pass, by batch index. A copy that [follow]s the copy
 * written in its place hears that copy's verdict, as a duplicate when it was accepted. A
 * callback that throws costs nothing but its own delivery.
 */
internal class Answers(
    private val batch: List<Inbound>,
    private val refusals: RefusalSink,
    private val tally: IngestTally,
    private val faults: IngestFaults,
    /** Told every verdict, so a later copy of a held event need not ask. */
    private val settled: SettledIds? = null,
) {
    private val answered = BooleanArray(batch.size)
    private var followers: HashMap<Int, MutableList<Int>>? = null
    private var beaten: HashMap<Int, MutableList<List<Int>>>? = null

    /** [copies] lost to [winner]'s version in this batch; they hear `replaced:` only if [winner] is stored. */
    fun supersede(
        winner: Int,
        copies: List<Int>,
    ) {
        (beaten ?: HashMap<Int, MutableList<List<Int>>>().also { beaten = it }).getOrPut(winner) { ArrayList(1) }.add(copies)
    }

    fun follow(
        copy: Int,
        leader: Int,
    ) {
        (followers ?: HashMap<Int, MutableList<Int>>().also { followers = it }).getOrPut(leader) { ArrayList(1) }.add(copy)
    }

    fun answer(
        i: Int,
        outcome: IEventStore.InsertOutcome,
    ) {
        if (answered[i]) return
        answered[i] = true
        // Before the submitter hears: a copy sent on the answer's heels is already known.
        settled?.settle(batch[i].event, outcome)
        deliver(batch[i].onOutcome, outcome, faults)
        followers?.remove(i)?.forEach { answer(it, if (outcome is IEventStore.InsertOutcome.Accepted) DUPLICATE else outcome) }
        beaten?.remove(i)?.let { versions -> if (outcome.storesTheAddress()) reportSuperseded(versions) else unseated(versions) }
    }

    /** Winners first, so a version beaten in the batch is judged by its winner's answer, not by this one. */
    fun rest(outcome: IEventStore.InsertOutcome) {
        beaten?.keys?.toList()?.forEach { answer(it, outcome) }
        for (i in batch.indices) answer(i, outcome)
    }

    /**
     * Tally versions a verified one beats as `replaced:` and report each to the sink, since the
     * store never sees them. Each is reported by its leader, and only once its id is bound to its
     * content: an unchecked id would be attacker-chosen.
     */
    fun reportSuperseded(versions: List<List<Int>>) {
        for (copies in versions) copies.forEach { answer(it, REPLACED) }
        val dropped = versions.sumOf { it.size }.toLong()
        tally.reject(RejectionReason.REPLACED.take(48), dropped)
        for (copies in versions) {
            val msg = batch[copies[0]]
            // A trusted leader skipped the id check every other leader passed.
            if (msg.skipVerify && !runCatching { msg.event.verifyId() }.getOrDefault(false)) continue
            reportRefusal(msg.event, msg.origin, RejectionReason.REPLACED)
        }
    }

    /** Versions beaten in the batch by one that was not stored: nothing replaced them, so each may be offered again. */
    private fun unseated(versions: List<List<Int>>) {
        for (copies in versions) copies.forEach { answer(it, UNSEATED) }
        tally.reject(UNSEATED.reason.take(48), versions.sumOf { it.size }.toLong())
    }

    /** A verdict that leaves a version at or above this one stored, so everything it beat is replaced. */
    private fun IEventStore.InsertOutcome.storesTheAddress(): Boolean =
        this is IEventStore.InsertOutcome.Accepted ||
            (this is IEventStore.InsertOutcome.Rejected && (reason.startsWith(RejectionReason.PREFIX_DUPLICATE) || reason.startsWith(RejectionReason.PREFIX_REPLACED)))

    /** One permanent refusal, reported to the filter and the healer, from the store's verdict or the pass that found it beaten. */
    fun reportRefusal(
        event: Event,
        origin: IngestOrigin,
        reason: String,
    ) {
        if (reason.startsWith(RejectionReason.PREFIX_REPLACED)) tally.replacedRejects.incrementAndGet()
        // Bookkeeping: a sink that throws must not cost the event's batch, which is already tallied.
        try {
            refusals.onRefused(event, origin, reason)
        } catch (e: Exception) {
            faults.bookkeeping("refusal sink", e, "the counts stand, the refusal record is lost")
        }
    }
}
