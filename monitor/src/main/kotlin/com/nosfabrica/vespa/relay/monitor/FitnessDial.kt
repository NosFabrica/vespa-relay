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

import com.nosfabrica.vespa.relay.fold.RelayAliases
import com.nosfabrica.vespa.relay.peers.Sockets
import com.nosfabrica.vespa.relay.peers.TorTransport
import com.nosfabrica.vespa.relay.peers.Verdict
import com.nosfabrica.vespa.relay.peers.claimed
import com.nosfabrica.vespa.relay.progress.Processors
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeoutOrNull

/** How a dial leaves this box: the proxy some urls take, and the two direct checks made around the dials that do not. */
internal class DialRoute(
    /** The proxy, where there is one; the `n` tag must name what carried the measurement. */
    val tor: TorTransport? = null,
    /** The pre-probe: whether this process can reach a url at all, and whose side a refusal is on. */
    val reach: suspend (NormalizedRelayUrl) -> Reach = { Reach.REACHABLE },
    /** A direct handshake to a url whose dial failed TLS, on the pre-probe's route; the default checks nothing. */
    val tlsCheck: suspend (NormalizedRelayUrl) -> TlsAnswer = { TlsAnswer.UNCHECKED },
)

/** One url's dial for the fitness pass: the pre-probe, the ask ladder, the second page and the NEG-OPEN, filed on its [DialSlot]. */
internal class FitnessDial(
    private val probe: AliasProbe,
    private val grades: FitnessGrades,
    private val progress: Processors.Handle,
    private val document: RelayDocument?,
    private val route: DialRoute,
    private val negOpen: NegOpen,
    private val sockets: Sockets,
) {
    /** What the second page came back with, boxed so `withTimeoutOrNull` can tell null from the clock firing. */
    private class Paged(
        val window: AliasProbe.Compliance?,
    )

    /** The pre-probe, before any dial permit: true when the url is dialled, else its result is filed on [slot]. */
    suspend fun preProbe(
        url: NormalizedRelayUrl,
        slot: DialSlot,
    ): Boolean {
        progress.holding(url.url, STAGE_REACHABILITY)
        val reached =
            try {
                route.reach(url)
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                // The pre-probe throwing is this box failing to ask, not evidence about the server.
                slot.result = DialResult.Unmeasured("the reachability probe itself threw ${e.javaClass.simpleName}")
                return false
            }
        when (reached) {
            // Dialled all the same: `silent` is the dial's word to say, on the dial's own window.
            Reach.REACHABLE, Reach.UNANSWERED -> {
                return true
            }

            Reach.PROVED_UNREACHABLE -> {
                slot.result = DialResult.Graded(FitnessOutcome(Verdict.DEAD, "no TCP answer at the pre-probe", preProbe = true))
            }

            // Our proxy not answering says nothing about the relay behind it, nor about our clearnet dials.
            Reach.TRANSPORT_DOWN -> {
                slot.result = if (route.tor?.routes(url) == true) DialResult.Deferred(Deferral.TOR_DOWN) else DialResult.Unmeasured("our own transport is not answering")
            }

            Reach.UNEXPLAINED -> {
                slot.result = DialResult.Deferred(Deferral.LOOKUP_UNEXPLAINED)
            }
        }
        return false
    }

    /**
     * One url's dial, with its document asked beside it on [documents], which the batch joins once the
     * permit is back. Only the dial claims a socket; the document is bounded by its own clock.
     */
    suspend fun measureOne(
        url: NormalizedRelayUrl,
        anchor: Long,
        slot: DialSlot,
        documents: CoroutineScope,
    ) {
        // Beside the dial, not before it: the two fail independently, and a host that hangs one hangs both.
        document?.let { doc -> documents.launch { slot.reading = doc.read(url) } }
        progress.holding(url.url, STAGE_LADDER)
        dial(url, anchor, slot)
    }

    /** [url]'s result off the stability gate's walk of it moments ago instead of a dial; its document is still read. */
    suspend fun takeWalked(
        url: NormalizedRelayUrl,
        walked: SilentWalks.Word,
        slot: DialSlot,
        documents: CoroutineScope,
    ) {
        document?.let { doc -> documents.launch { slot.reading = doc.read(url) } }
        slot.walked = true
        slot.result = grades.silenced(walked.raw) { TlsAnswer.UNCHECKED } ?: DialResult.Unmeasured(NOTHING_SAID)
    }

    /**
     * A url waiting on the fold on a server that answered HTTP, asked once: the fold cannot fingerprint
     * a path its server will not upgrade, so that path would wait forever. Graded only when the refusal
     * earns `dead`; an answer of any other kind, or none, leaves it waiting and writes nothing.
     */
    suspend fun checkHeld(
        url: NormalizedRelayUrl,
        anchor: Long,
        slot: DialSlot,
    ) {
        progress.holding(url.url, STAGE_HELD)
        try {
            val window = sockets.claimed(url) { probe.window(url, anchor, null) }
            slot.downloaded += window.compliance.seen
            val reason = window.reason
            if (window.ids == null && Silence.of(reason) == Silence.UPGRADE) {
                (grades.upgradeRefused(reason) as? DialResult.Graded)?.takeIf { it.outcome.verdict == Verdict.DEAD }?.let { slot.result = it }
            }
        } catch (e: CancellationException) {
            throw e
        } catch (_: Exception) {
            // Our instrument failing on a url that writes nothing either way: it simply goes on waiting.
        }
    }

    /** The ladder on a claimed socket, its outcome or the reason it has none filed on [slot]. */
    private suspend fun dial(
        url: NormalizedRelayUrl,
        anchor: Long,
        slot: DialSlot,
    ) {
        try {
            val outcome = sockets.claimed(url) { dialVerdict(url, anchor, slot) }
            if (outcome != null) {
                slot.result = DialResult.Graded(outcome)
            } else if (slot.result == null) {
                slot.result = DialResult.Unmeasured(NOTHING_SAID)
            }
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            // Our instrument giving up, unless the ladder already settled a verdict or a deferral.
            if (slot.result !is DialResult.Graded && slot.result !is DialResult.Deferred) {
                slot.result = DialResult.Unmeasured("the dial threw ${e.javaClass.simpleName} before the relay said anything")
            }
        }
    }

    /**
     * The dial itself: the ask ladder for "answers", the anchored events for "honours `until`",
     * one NEG-OPEN for "reconciles". Null leaves what it filed on [slot], or nothing, to stand.
     */
    private suspend fun dialVerdict(
        url: NormalizedRelayUrl,
        anchor: Long,
        slot: DialSlot,
    ): FitnessOutcome? {
        val ladder = ShapeLadder.climb(probe, url) { shape -> listOf(probe.window(url, anchor, shape).also { slot.downloaded += it.compliance.seen }) }
        val answered =
            grades.answered(ladder) ?: return when (val earned = grades.unserved(ladder) { handshake(url) }) {
                is DialResult.Graded -> earned.outcome
                else -> null.also { if (earned != null) slot.result = earned }
            }
        val onPageOne = grades.onFirstPage(answered)
        if (onPageOne.verdict == Verdict.UNPAGEABLE) return onPageOne

        // Handed over before any further dial, so the per-url deadline cannot leave the url with no
        // verdict, and already graded on page one so a cut cannot publish a grade page one refutes.
        slot.result = DialResult.Graded(onPageOne)

        val second = secondPage(url, answered, slot)
        val outcome = grades.onBothPages(answered, second)
        if (outcome.verdict != Verdict.PRIME) return outcome

        // Re-handed with the facts earned so far, in case the NEG-OPEN outlives the url's clock.
        slot.result = DialResult.Graded(outcome)

        progress.holding(url.url, STAGE_NIP77)
        val nip77 = negOpen.ask(url, anchor, answered.shape)
        if (nip77.cut) slot.negOpenCut = true
        return grades.onBothPages(answered, second, nip77.fact)
    }

    /** Our own direct handshake to [url], checking a dial's TLS failure. */
    private suspend fun handshake(url: NormalizedRelayUrl): TlsAnswer {
        progress.holding(url.url, STAGE_TLS_CHECK)
        return try {
            route.tlsCheck(url)
        } catch (e: CancellationException) {
            throw e
        } catch (_: Exception) {
            TlsAnswer.UNCHECKED
        }
    }

    /**
     * The second page, through the rung that answered and under its own clock; a cut claims nothing.
     * Null when it was not asked, was cut, or never answered.
     */
    private suspend fun secondPage(
        url: NormalizedRelayUrl,
        answered: Rung,
        slot: DialSlot,
    ): FitnessGrades.SecondPage? {
        val shape = answered.shape
        // A group host's metadata is its whole list of groups, whatever the cursor: there is no page two.
        val floor =
            answered.windows
                .single()
                .oldestAt
                .takeIf { shape != RelayAliases.GROUP_METADATA_KINDS }
        val asked =
            if (floor == null) {
                null
            } else {
                progress.holding(url.url, STAGE_COMPLIANCE)
                withTimeoutOrNull(probe.deadlineMs(url) / COMPLIANCE_BUDGET_DIVISOR) {
                    Paged(probe.pageBelow(url, floor - 1, shape)?.also { slot.downloaded += it.seen })
                }
            }
        // Boxed, so only the clock firing is counted.
        if (floor != null && asked == null) slot.secondPageCut = true
        val second = asked?.window
        // An empty first page proves the relay answers, not that it can be walked; no claim is published.
        if (second == null) slot.pageUnproven = true
        return second?.let { FitnessGrades.SecondPage(checkNotNull(floor), it) }
    }

    companion object {
        private const val NOTHING_SAID = "no EOSE, no CLOSED and no transport reason on any rung"

        /** The share of a url's budget the second page may spend, scaling with the transport. */
        const val COMPLIANCE_BUDGET_DIVISOR = 4

        /** A held leg's `stage`, in the pass's own words. */
        const val STAGE_REACHABILITY = "pre-probe"

        const val STAGE_LADDER = "ask ladder"

        /** The one ask a url waiting on the fold gets. */
        const val STAGE_HELD = "held for the fold"

        const val STAGE_NIP77 = "neg-open"

        /** Our own handshake, checking a dial's TLS failure. */
        const val STAGE_TLS_CHECK = "tls check"

        /** The one ask below the ladder's window, a REQ and not a rung of it. */
        const val STAGE_COMPLIANCE = "second page"
    }
}
