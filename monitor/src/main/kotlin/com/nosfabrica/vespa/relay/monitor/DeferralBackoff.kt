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

import com.nosfabrica.vespa.relay.peers.RelayVerdictRecord
import com.nosfabrica.vespa.relay.peers.Verdict
import com.nosfabrica.vespa.relay.util.nowSeconds
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl

/** What earlier dials of a url say about this one: when a deferred url may be dialled again, which standing `prime`s a run of deferrals withdraws, and which `dead` or `silent` is a first miss. */
internal class DeferralBackoff(
    /** One sweep's period: how long a deferred url backs off, and the unit a deferring `prime` ages in. */
    private val sweepMs: Long,
) {
    /**
     * When each url a deferral set aside may be dialled again. In memory, not signed: a 429 is a fact
     * about our dialling, and the sweep and the fast lane both wait it out. Read and written on the scheduler alone.
     */
    private val backoffUntil = HashMap<NormalizedRelayUrl, Long>()

    /** Full sweeps in a row that deferred each url, a wait included; any outcome clears it. */
    private val deferredSweeps = HashMap<NormalizedRelayUrl, Int>()

    /** When each url last answered a dial with nothing at all. */
    private val unanswered = HashMap<NormalizedRelayUrl, Long>()

    /** When fitness's own dial last found each url silent; anything else it finds clears it. */
    private val foundSilent = HashMap<NormalizedRelayUrl, Long>()

    /** When each url that had answered us was first found gone; any other outcome clears it. */
    private val firstMissed = HashMap<NormalizedRelayUrl, Long>()

    /** Of [urls], those the fast lane leaves to the sweep: backing off, or asked within a sweep's period for no answer. */
    fun leftToSweep(urls: Collection<NormalizedRelayUrl>): Set<NormalizedRelayUrl> {
        val since = System.currentTimeMillis() - sweepMs
        return backingOff(urls) + urls.filter { url -> unanswered[url]?.let { it > since } == true }
    }

    /** Note who answered [batch] with nothing. Only of a batch the guard let through: in a refused one the silence is ours. */
    fun noteUnanswered(batch: FitnessBatch) {
        val nowMs = System.currentTimeMillis()
        for (url in batch.unmeasured.keys + batch.abandoned) unanswered[url] = nowMs
    }

    /** Note which of [batch]'s own dials ended in silence. Only of a batch our network was up for. */
    fun noteSilent(batch: FitnessBatch) {
        val nowMs = System.currentTimeMillis()
        for ((url, silent) in batch.dialledForSilence) if (silent) foundSilent[url] = nowMs else foundSilent.remove(url)
    }

    /**
     * Whether another pass's silence may stand for a dial of [url]: only while fitness's own is under [OWN_LOOK_SWEEPS]
     * periods old, so a relay new to us, or one only the other pass's ask fails on, still gets a dial of its own.
     */
    fun knownSilent(url: NormalizedRelayUrl): Boolean = foundSilent[url]?.let { System.currentTimeMillis() - it < OWN_LOOK_SWEEPS * sweepMs } == true

    /**
     * The `dead`s and `silent`s among [outcomes] not to be signed yet: a relay whose standing grade says it answered is
     * called gone once a dial half a sweep or more after the first miss finds it so, since a restart, or a drop of our
     * own network too short for the guards, takes a minute. A grade older than [DEFERRED_SWEEPS] periods buys no second look.
     */
    fun firstMisses(
        held: RelayVerdictRecord.Verdicts,
        outcomes: Map<NormalizedRelayUrl, FitnessOutcome>,
    ): Set<NormalizedRelayUrl> {
        val nowMs = System.currentTimeMillis()
        val floor = nowSeconds() - DEFERRED_SWEEPS * sweepMs / 1000
        return outcomes.entries.mapNotNullTo(HashSet()) { (url, outcome) ->
            val standing = held.fitness[url]?.takeIf { it.value in FitnessPass.ANSWERED_GRADES && (it.measuredAt ?: 0L) >= floor }
            if ((outcome.verdict != Verdict.DEAD && outcome.verdict != Verdict.SILENT) || standing == null) {
                firstMissed.remove(url)
                return@mapNotNullTo null
            }
            url.takeIf { nowMs - firstMissed.getOrPut(url) { nowMs } < sweepMs / 2 }
        }
    }

    /** Of [urls], those still backing off from a deferral. */
    fun backingOff(urls: Collection<NormalizedRelayUrl>): Set<NormalizedRelayUrl> {
        val nowMs = System.currentTimeMillis()
        return urls.filterTo(HashSet()) { url -> backoffUntil[url]?.let { it > nowMs } == true }
    }

    /** Drop the state of every url outside [named]. */
    fun retainOnly(named: Set<NormalizedRelayUrl>) {
        backoffUntil.keys.retainAll(named)
        deferredSweeps.keys.retainAll(named)
        unanswered.keys.retainAll(named)
        foundSilent.keys.retainAll(named)
        firstMissed.keys.retainAll(named)
    }

    /** Start each backing-off deferral's wait: one sweep, or as long as the relay asked, up to [MAX_RETRY_AFTER_MS]. Where [ourSide] was failing only a server's own answer earns one. */
    fun backOff(
        batch: FitnessBatch,
        ourSide: Boolean,
    ) {
        val nowMs = System.currentTimeMillis()
        for ((url, why) in batch.deferred) {
            if (!why.backsOff || (ourSide && !why.serverAnswered)) continue
            val asked = batch.retryAfterMs[url]?.coerceAtMost(MAX_RETRY_AFTER_MS) ?: 0L
            backoffUntil[url] = nowMs + maxOf(sweepMs, asked)
        }
        // A url with an outcome is not deferring, whatever it did before.
        for (url in batch.earned.keys) {
            backoffUntil.remove(url)
            deferredSweeps.remove(url)
        }
    }

    /**
     * The standing `prime`s among [deferring] that a sweep withdraws: deferred [DEFERRED_SWEEPS] sweeps
     * in a row, or graded longer ago than that many periods. Counts this sweep first.
     */
    fun staleWhileDeferring(
        held: RelayVerdictRecord.Verdicts,
        deferring: Set<NormalizedRelayUrl>,
    ): Set<NormalizedRelayUrl> {
        for (url in deferring) deferredSweeps.merge(url, 1, Int::plus)
        val floor = nowSeconds() - DEFERRED_SWEEPS * sweepMs / 1000
        return deferring.filterTo(HashSet()) { url ->
            val standing = held.fitness[url]
            standing?.value == Verdict.PRIME.value &&
                ((deferredSweeps[url] ?: 0) >= DEFERRED_SWEEPS || (standing.measuredAt?.let { it < floor } == true))
        }
    }

    companion object {
        /** Periods fitness's own look at a silent relay stands for: a day of the default sweep. */
        const val OWN_LOOK_SWEEPS = 4

        /** Sweeps a url may defer in a row, or periods its `prime` may age while deferring, before it is withdrawn. */
        const val DEFERRED_SWEEPS = 2

        /** The longest wait a relay's own `Retry-After` may buy it, past the sweep's own backoff. */
        const val MAX_RETRY_AFTER_MS = 24L * 60 * 60 * 1000
    }
}
