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
package com.nosfabrica.vespa.relay.mcp

import com.nosfabrica.vespa.eventstore.ReadDeadline
import com.nosfabrica.vespa.eventstore.TrustChain
import com.vitorpamplona.quartz.nip19Bech32.entities.NPub
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

/** Says why an observer ranks nothing here, from [chainOf], the store's view of an observer's trust chain; null where there is none. */
internal class TrustGap(
    private val chainOf: (suspend (String) -> TrustChain?)?,
    private val log: (String) -> Unit,
) {
    /**
     * Why a read ranked through [lens] came back empty, when the store cannot follow that observer's trust chain: an
     * agent sent to `/mcp/<npub>` for a person Brainstorm has not ranked would otherwise read an empty answer as "there
     * is nothing". Null when the chain is whole, the read was unranked, or the check failed or outlasted [within].
     */
    suspend fun note(
        lens: Lens,
        within: Duration,
    ): String? {
        val observer = lens.observer ?: return null
        val ask = chainOf ?: return null
        val time = minOf(TRUST_CHECK, within)
        if (!time.isPositive()) return null
        val chain =
            try {
                withTimeoutOrNull(time) { withContext(ReadDeadline(time + RelayMcp.ENGINE_SLACK)) { ask(observer) } }
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                log("mcp: a trust-chain check failed (${e::class.simpleName})")
                null
            } ?: return null
        val who = NPub.create(observer)
        val why =
            when (chain.gap ?: return null) {
                TrustChain.Gap.NO_PROVIDER_LIST -> {
                    "$who has no kind 10040 on this relay (the list naming who computes their web of trust)"
                }

                TrustChain.Gap.NO_RANK_SERVICE -> {
                    "the kind 10040 of $who names no 30382:rank service this relay can use"
                }

                TrustChain.Gap.NO_RANK_CARDS -> {
                    "the rank service the kind 10040 of $who names" + ((chain.storedRankService ?: chain.rankService)?.let { " (${NPub.create(it)})" } ?: "") +
                        " has no scores on this relay yet"
                }
            }
        return "Nothing can be ranked through $who here yet: $why, so every search ranked through them comes back empty, whatever it asks. " +
            "To read events anyway, name another observer:<npub> in the query; or add include:spam to read every event unranked."
    }

    private companion object {
        /** The trust-chain check behind an empty answer: a few small store reads, and only a note rides on it. */
        val TRUST_CHECK: Duration = 5.seconds
    }
}
