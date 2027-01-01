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

import com.nosfabrica.vespa.relay.pulse.VolumeCounter
import com.vitorpamplona.quartz.nip01Core.core.isEphemeral
import com.vitorpamplona.quartz.nip01Core.store.RejectionReason
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong

/** What became of every event a pipeline took in: the counters behind the health line, the stats line and the page. */
class IngestTally {
    val accepted = AtomicLong()
    val rejected = AtomicLong()

    /** Events handed to the queue since boot, the arrival side of [accepted] + [rejected]. */
    val submitted = AtomicLong()

    /** The JSON bytes of [submitted]. */
    val submittedBytes = AtomicLong()

    /** What the store accepted, and its JSON bytes: [accepted] without [ephemeral]. */
    val stored = VolumeCounter()

    /** Ephemeral events accepted, here or by the relay a sync forwards to; nothing stores them. */
    val ephemeral = AtomicLong()

    /** Books [msg], which the far side accepted, under [stored] or [ephemeral]. */
    internal fun accepted(msg: Inbound) {
        if (msg.event.kind.isEphemeral()) ephemeral.incrementAndGet() else stored.add(msg.jsonBytes)
    }

    /**
     * Good events the store failed to write: a store error, not a refusal. Not a loss by itself in
     * the sync, where a walk or retraction audit that has one records no band (its `IngestAcks`) and
     * fetches its events again; a count that keeps climbing is a store that keeps failing.
     */
    val lostToStore = AtomicLong()

    private val badSignatureCount = AtomicLong()

    /** Who sent the copies [badSignatures] counts. */
    val badSignatureOrigins = BadSignatures()

    /** Rejections by reason. Only ever written through [noteRejection], which bounds it. */
    private val rejectReasons = ConcurrentHashMap<String, Long>()

    /** Events dropped before the store because we have twice refused them, or their author is blocked. */
    val suppressed = AtomicLong()

    /** `REPLACED` refusals on their own: the loop the refused-id filter exists for. */
    val replacedRejects = AtomicLong()

    /** [count] copies whose signature or id did not check, in their own counter and the total. */
    fun badSignatures(count: Int) {
        if (count == 0) return
        // The reason first, then the total: see [reject].
        badSignatureCount.addAndGet(count.toLong())
        rejected.addAndGet(count.toLong())
    }

    /**
     * Count [count] rejections under [reason]: the REASON FIRST, then the total. Whoever reads
     * them reads the total first — [rejectionBreakdown] returns "" while it is 0, and a test or a
     * stats line waits on [rejected] — so with the total bumped first a reader could see a
     * rejection with no reason behind it yet. IngestDedupTest did, intermittently on a loaded
     * machine: one rejected, an empty breakdown. The atomic's write publishes the map's.
     */
    fun reject(
        reason: String,
        count: Long,
    ) {
        noteRejection(reason, count)
        rejected.addAndGet(count)
    }

    /**
     * Tally [count] rejections under [reason], keeping at most [REASON_LIMIT] distinct reasons:
     * the store's throws embed per-event content, so a failing store would mint a key per event.
     * So does the relay's refusal of a date or a kind, whose number is left out of the key.
     */
    private fun noteRejection(
        named: String,
        count: Long,
    ) {
        val reason = OWN_NUMBER.replace(named, "$1 …")
        if (rejectReasons.size >= REASON_LIMIT && !rejectReasons.containsKey(reason)) {
            rejectReasons.merge(OVERFLOW_REASON, count, Long::plus)
        } else {
            rejectReasons.merge(reason, count, Long::plus)
        }
    }

    /** The refused-id figures for the health line. */
    fun suppressionBreakdown(): String =
        if (suppressed.get() == 0L && replacedRejects.get() == 0L) {
            ""
        } else {
            " [replaced x${replacedRejects.get()}; suppressed x${suppressed.get()}]"
        }

    /** Why events were rejected, as counts, biggest first. The overflow bucket is one of the reasons. */
    fun rejectionReasons(limit: Int = REJECTION_ROWS): List<Pair<String, Long>> =
        (
            rejectReasons.entries.map { it.key to it.value } +
                listOfNotNull(badSignatureCount.get().takeIf { it > 0 }?.let { "bad signature" to it })
        ).sortedByDescending { it.second }
            .take(limit)

    /** The stats line's reasons: the two every mirror is full of, then the top two of the rest, which they would hide. */
    fun rejectionBreakdown(): String {
        if (rejected.get() == 0L) return ""
        val (routine, rest) =
            rejectReasons.entries
                .sortedByDescending { it.value }
                .partition { it.key.startsWith(RejectionReason.PREFIX_DUPLICATE) || it.key.startsWith(RejectionReason.PREFIX_REPLACED) }
        val why = (routine.take(2) + rest.take(2)).joinToString { "${it.key} x${it.value}" }
        val bad = if (badSignatureCount.get() > 0) "bad signature x${badSignatureCount.get()}" else ""
        val parts = listOf(bad, why).filter { it.isNotEmpty() }
        return if (parts.isEmpty()) "" else " [${parts.joinToString("; ")}]"
    }

    companion object {
        const val REJECTION_ROWS = 4

        /** Distinct rejection reasons kept before [noteRejection] folds the rest into one. */
        private const val REASON_LIMIT = 64

        private const val OVERFLOW_REASON = "other reasons"

        /** The event's own number in `created_at is 1200 seconds in the future` and `kind 70000 is not between`. */
        private val OWN_NUMBER = Regex("""^(invalid: (?:created_at is|kind)) -?\d+""")
    }
}
