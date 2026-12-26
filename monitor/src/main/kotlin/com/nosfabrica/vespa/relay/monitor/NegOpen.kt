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
package com.nosfabrica.vespa.relay.monitor

import com.nosfabrica.vespa.relay.peers.Fact
import com.nosfabrica.vespa.relay.peers.Refusal
import com.vitorpamplona.quartz.nip01Core.relay.client.INostrClient
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.NegentropySyncException
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.negentropyReconcileIds
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.withTimeoutOrNull

/** Whether a relay speaks NIP-77: one NEG-OPEN over a sliver of the window, and what its failing proves. */
internal class NegOpen(
    /** The wall clock on the whole exchange. */
    val deadlineMs: Long = DEADLINE_MS,
    /** Reconciles the filter against nothing held; returns once the relay has answered, throws why it did not. */
    private val reconcile: suspend (NormalizedRelayUrl, Filter) -> Unit,
) {
    /** The `nip77` fact, or null where nothing was proved; [cut] when our own clock ended it. */
    class Answer(
        val fact: Fact?,
        val cut: Boolean = false,
    )

    /** Asks [url] for the last [WINDOW_SECONDS] below [anchor], through the [shape] it answered a REQ in. */
    suspend fun ask(
        url: NormalizedRelayUrl,
        anchor: Long,
        shape: List<Int>?,
    ): Answer =
        withTimeoutOrNull(deadlineMs) {
            Answer(
                try {
                    reconcile(url, Filter(kinds = shape, since = anchor - WINDOW_SECONDS, until = anchor))
                    Fact(true, "answered a NEG-OPEN over a ${WINDOW_SECONDS / 3600}h window")
                } catch (e: CancellationException) {
                    throw e
                } catch (e: NegentropySyncException) {
                    unreconciled(e)
                } catch (_: Exception) {
                    // No fact: the failure was ours or the moment's, not the relay's.
                    null
                },
            )
        } ?: Answer(null, cut = true)

    /**
     * What a failed NEG-OPEN proves: a refusal for a standing reason, or no answer at all from a relay that
     * had just answered a REQ, is NIP-77 not spoken to us. A lost socket, a throttle or an overflow proves nothing.
     */
    private fun unreconciled(e: NegentropySyncException): Fact? {
        val said = e.detail.take(FitnessGrades.REFUSAL_QUOTE)
        return when (e.failure) {
            NegentropySyncException.Failure.REFUSED -> {
                val notice = e.detail.removePrefix(NOTICE)
                val refusal = if (notice != e.detail) Refusal.ofNotice(notice) else Refusal.ofAsk(e.detail.removePrefix(CLOSED))
                if (refusal == Refusal.TRANSIENT) null else Fact(false, "declined the NEG-OPEN: $said")
            }

            // A round completed is the verb spoken, so a silence after one is the moment's.
            NegentropySyncException.Failure.SILENT -> {
                if ((e.rounds ?: 0) > 0) null else Fact(false, "left the NEG-OPEN unanswered: $said")
            }

            NegentropySyncException.Failure.DISCONNECTED, NegentropySyncException.Failure.CONNECT_TIMEOUT,
            NegentropySyncException.Failure.NOT_CONVERGING, NegentropySyncException.Failure.DOWNLOADS_FAILED, null,
            -> {
                null
            }
        }
    }

    companion object {
        /** Asks through [client]. */
        fun over(client: INostrClient) =
            NegOpen { url, sliver ->
                client.negentropyReconcileIds(url, sliver, emptyList(), idleTimeoutMs = IDLE_MS)
            }

        /** The sliver asked for; enough to prove the verb. */
        const val WINDOW_SECONDS = 3600L

        /** The idle window, shorter than a transfer's. */
        const val IDLE_MS = 10_000L

        /**
         * The default wall clock. Each round re-arms the idle window, so a relay that
         * keeps answering slowly never trips [IDLE_MS].
         */
        const val DEADLINE_MS = 3 * IDLE_MS

        /** How quartz's `detail` opens for the frame a NEG-OPEN was refused in; a NEG-ERR's reason is bare. */
        private const val NOTICE = "notice: "
        private const val CLOSED = "closed: "
    }
}
