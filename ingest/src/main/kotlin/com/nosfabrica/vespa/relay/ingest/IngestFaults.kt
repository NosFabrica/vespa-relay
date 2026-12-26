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

import com.vitorpamplona.quartz.nip01Core.core.Event
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicBoolean

/** A pipeline's failures in its log, each distinct one once and [POISON_SAMPLE_LIMIT] in all: a failing store throws per event. */
internal class IngestFaults(
    private val logPrefix: String,
) {
    /** Store failures already reported in full. */
    private val poisonSeen = ConcurrentHashMap.newKeySet<String>()

    /** A batch pass threw: [lost] of its events had no counter yet. */
    fun passFailed(
        lost: Int,
        e: Throwable,
    ) {
        val signature = "fault ${e.javaClass.name}: ${e.message?.take(200)}"
        if (poisonSeen.size < POISON_SAMPLE_LIMIT && poisonSeen.add(signature)) {
            System.err.println("$logPrefix: ingest batch pass FAILED, $lost event(s) lost — ${e.javaClass.simpleName}: ${e.message}")
            e.printStackTrace()
        }
    }

    /** A failure in the refusal bookkeeping, logged once per distinct failure. */
    fun bookkeeping(
        where: String,
        e: Throwable,
        consequence: String,
    ) {
        val signature = "$where ${e.javaClass.name}: ${e.message?.take(200)}"
        if (poisonSeen.size >= POISON_SAMPLE_LIMIT || !poisonSeen.add(signature)) return
        System.err.println("$logPrefix: ingest $where FAILED — ${e.javaClass.simpleName}: ${e.message}; $consequence")
        e.printStackTrace()
    }

    /** Log an event the store threw on, once per distinct failure, with the raw JSON. */
    fun poison(
        event: Event,
        error: Throwable,
    ) {
        // Size checked before add: messages embed event content, so the set must stop growing.
        if (poisonSeen.size >= POISON_SAMPLE_LIMIT) return
        val signature = "${error.javaClass.name}: ${error.message}"
        if (!poisonSeen.add(signature)) return
        System.err.println(
            "$logPrefix: store rejected event ${event.id} (kind ${event.kind}, pubkey ${event.pubKey}) — " +
                "${error.javaClass.simpleName}: ${error.message}\n" +
                "$logPrefix: the event, verbatim: ${event.toJson().take(POISON_JSON_CHARS)}",
        )
    }

    /** The store returned a different number of outcomes than it was handed. Reported once. */
    fun misaligned(
        sent: Int,
        got: Int,
    ) {
        if (misalignmentReported.compareAndSet(false, true)) {
            System.err.println(
                "$logPrefix: BUG — batchInsert returned $got outcome(s) for $sent event(s). Rejections cannot be " +
                    "attributed to the events that earned them, so refused-id recording is suppressed for " +
                    "these batches. Counters remain correct.",
            )
        }
    }

    private val misalignmentReported = AtomicBoolean(false)

    private companion object {
        const val POISON_SAMPLE_LIMIT = 20

        const val POISON_JSON_CHARS = 4_000
    }
}
