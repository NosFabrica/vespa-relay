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
package com.nosfabrica.vespa.relay.sync

import com.nosfabrica.vespa.relay.ingest.IngestAcks
import com.nosfabrica.vespa.relay.ingest.IngestPipeline
import com.nosfabrica.vespa.relay.ingest.refused.IngestOrigin
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.store.IEventStore

/**
 * What a visit hands to ingest: each event counted as it arrives, and no ground claimed before the
 * store has answered for what was read on it.
 */
internal class VisitIntake(
    private val ingest: IngestPipeline,
    private val counters: PoolCounters,
    private val timing: VisitTiming,
    /** One event more on this relay's yield. */
    private val credit: (NormalizedRelayUrl) -> Unit,
) {
    /** Counts one event a visit delivered: the pool, the relay's yield, and the visit's own row. */
    fun arrived(
        url: NormalizedRelayUrl,
        ongoingVisit: OngoingVisit,
    ) {
        counters.poolReceived.incrementAndGet()
        credit(url)
        ongoingVisit.events.incrementAndGet()
        ongoingVisit.lastActivityMs = timing.nowMs()
    }

    /** Queues [event], on the trust and repairs of [ask]'s stream; the store's answer goes to [onOutcome]. */
    suspend fun submit(
        ask: RosterBuilder.Ask,
        url: NormalizedRelayUrl,
        event: Event,
        onOutcome: (IEventStore.InsertOutcome) -> Unit,
    ) {
        val stream = ask.stream
        ingest.submit(event, stream.trusted, IngestOrigin(url, healContent = stream.healContent, healRetractions = stream.healRetractions), onOutcome)
    }

    /**
     * Whether every event a walk handed to ingest reached the store, waiting at most [VisitTiming.quietGiveUpMs].
     * A band is recorded only when they all did ([IngestAcks]); otherwise the ground is walked again.
     */
    suspend fun storedAll(
        acks: IngestAcks,
        stream: String,
        url: NormalizedRelayUrl,
        ongoingVisit: OngoingVisit,
    ): IngestAcks.Verdicts {
        val startedMs = timing.nowMs()
        val verdicts =
            try {
                ongoingVisit.waiting(Stage.AWAITING_STORE) { acks.awaitWithin(timing.quietGiveUpMs) }
            } finally {
                // The wait was ours: the quiet clock skips it, so the next ask does not read it as the relay's silence.
                val now = timing.nowMs()
                ongoingVisit.lastActivityMs = minOf(now, ongoingVisit.lastActivityMs + (now - startedMs))
            }
        val why =
            when (verdicts) {
                IngestAcks.Verdicts.Stored -> {
                    return verdicts
                }

                is IngestAcks.Verdicts.Failed -> {
                    "${verdicts.count} event(s) of this walk did not reach the store"
                }

                is IngestAcks.Verdicts.Unanswered -> {
                    "${verdicts.count} event(s) of this walk had no verdict from the store after ${timing.quietGiveUpMs / 1000}s " +
                        "(oldestBatchSec and the store call SLOW lines say where it is)"
                }
            }
        counters.bandsWithheld.incrementAndGet()
        System.err.println("router: $stream ${url.url} — $why; its band is not recorded, and the next visit walks the ground again")
        return verdicts
    }
}
