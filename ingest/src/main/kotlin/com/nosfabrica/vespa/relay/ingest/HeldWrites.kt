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
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import kotlinx.coroutines.delay

/** For a pipeline whose events can wait: what the relay refuses because its store takes no writes is sent until it does. */
internal class HeldWrites(
    private val awaitWritable: suspend () -> Unit,
    private val firstPauseMs: Long,
    private val logPrefix: String,
) {
    /** [events] through [send], then again only what was refused for the store; [onHold] when a wait for the store begins (true) and ends. */
    suspend fun write(
        events: List<Event>,
        send: suspend (List<Event>) -> List<IEventStore.InsertOutcome>,
        onHold: (Boolean) -> Unit,
    ): List<IEventStore.InsertOutcome> {
        val outcomes = send(events)
        if (outcomes.size != events.size) return outcomes
        val merged = outcomes.toMutableList()
        var pause = firstPauseMs
        while (true) {
            val refused = merged.indices.filter { (merged[it] as? IEventStore.InsertOutcome.Failed)?.reason == IngestPipeline.STORE_REFUSING_WRITES.reason }
            if (refused.isEmpty()) return merged
            if (pause == firstPauseMs) System.err.println("$logPrefix: the relay's storage takes no writes; ${refused.size} event(s) are kept and sent again until it does")
            delay(pause)
            pause = (pause * 2).coerceAtMost(maxOf(RESEND_MAX_MS, firstPauseMs))
            onHold(true)
            try {
                awaitWritable()
            } finally {
                onHold(false)
            }
            val again = send(refused.map { events[it] })
            if (again.size != refused.size) return merged
            refused.forEachIndexed { k, i -> merged[i] = again[k] }
        }
    }

    companion object {
        const val RESEND_MS = 5_000L

        const val RESEND_MAX_MS = 30_000L
    }
}
