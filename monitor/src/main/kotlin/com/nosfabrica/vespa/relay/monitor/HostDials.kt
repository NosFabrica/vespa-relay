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

import com.nosfabrica.vespa.relay.fold.Fingerprint
import com.nosfabrica.vespa.relay.monitor.DialGate
import com.nosfabrica.vespa.relay.peers.Sockets
import com.nosfabrica.vespa.relay.peers.claimed
import com.nosfabrica.vespa.relay.progress.Processors
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withPermit
import kotlinx.coroutines.withTimeoutOrNull
import java.util.concurrent.atomic.AtomicInteger

/** One host's share of a fold pass's dials: how its urls are asked, how many at once, and how many it took. */
internal class HostDials(
    private val probe: AliasProbe,
    /** The monitor's one dial gate, shared with every other pass. */
    private val gate: DialGate,
    private val sockets: Sockets,
    private val progress: Processors.Handle?,
    /** Whether the pre-probe lets a url be fingerprinted. */
    private val canDial: suspend (NormalizedRelayUrl) -> Boolean,
    /** True once nothing a dial proved would be written, so none is taken. */
    private val stopped: () -> Boolean,
    /** What each site's unheard dials have cost the pass, shared by its hosts. */
    private val sites: SiteBudget = SiteBudget(probe::deadlineMs),
) {
    private val permits = Semaphore(DIALS_PER_HOST)
    private val dialled = AtomicInteger()

    /** A url was left undialled because the host's site had spent its share. */
    @Volatile
    var siteSpent = false
        private set

    /** Dials this host took. */
    val taken: Int get() = dialled.get()

    /** One url's answer, or [asked] false when our transport declined to dial it. */
    class Asked<T>(
        val asked: Boolean,
        val answer: T?,
    )

    /** The ask ladder at [url]: the window a group could be measured against, and the filter that served it. */
    suspend fun leaderPrint(
        url: NormalizedRelayUrl,
        anchor: Long,
    ): Asked<AliasProbe.Attempt> = ask(url, heard = { it.spoke }) { probe.leaderPrint(url, anchor) }

    /** [url]'s window below [anchor] through [kinds], as it came. */
    suspend fun window(
        url: NormalizedRelayUrl,
        anchor: Long,
        kinds: List<Int>?,
    ): AliasProbe.Window? = ask(url, heard = { it.ids != null || it.authRefused }) { probe.window(url, anchor, kinds) }.answer

    /** The same, held as a [Fingerprint] from the moment it lands rather than as its ids; null where it served nothing. */
    suspend fun fingerprint(
        url: NormalizedRelayUrl,
        anchor: Long,
        kinds: List<Int>?,
    ): Fingerprint? = ask(url) { probe.fingerprint(url, anchor, kinds)?.let(Fingerprint::of) }.answer

    /** [urls] asked at once through [ask]: the ones that answered, in [urls]' order. */
    suspend fun <T : Any> each(
        urls: List<NormalizedRelayUrl>,
        ask: suspend (NormalizedRelayUrl) -> T?,
    ): Map<NormalizedRelayUrl, T> =
        coroutineScope { urls.map { url -> async { url to ask(url) } }.awaitAll() }
            .mapNotNull { (url, answer) -> answer?.let { url to it } }
            .toMap()

    /**
     * One answer from [url] through [walk], dialled under its permits and the url's deadline. The
     * pre-probe runs before either permit: it needs no socket, and bounds itself.
     */
    private suspend fun <T> ask(
        url: NormalizedRelayUrl,
        heard: (T & Any) -> Boolean = { true },
        walk: suspend () -> T,
    ): Asked<T> {
        if (stopped() || !canDial(url)) return Asked(false, null)
        // The host's permit before the pass's: a server's queue must not hold a permit another server could use.
        return permits.withPermit {
            gate.withPermit(url) {
                if (stopped()) return@withPermit Asked(false, null)
                if (sites.spent(url)) {
                    siteSpent = true
                    return@withPermit Asked(false, null)
                }
                dialled.incrementAndGet()
                val startedNs = System.nanoTime()
                val answer = dial(url, walk)
                if (answer == null || !heard(answer)) sites.charge(url, (System.nanoTime() - startedNs) / 1_000_000)
                Asked(true, answer)
            }
        }
    }

    /**
     * One dial, bounded by [AliasProbe.deadlineMs], refcounted and named. Called inside
     * `gate.withPermit`, never around it, so the wait for a permit is not charged to the relay.
     * Null is "we did not get an answer", and no verdict is published off it.
     */
    private suspend fun <T> dial(
        url: NormalizedRelayUrl,
        walk: suspend () -> T,
    ): T? =
        withTimeoutOrNull(probe.deadlineMs(url)) {
            progress?.holding(url.url, STAGE_FINGERPRINT)
            try {
                sockets.claimed(url) { walk() }
            } finally {
                progress?.released(url.url)
            }
        }

    companion object {
        /** What a held url of this pass is doing. */
        const val STAGE_FINGERPRINT = "fingerprint"

        /**
         * A host's dials in flight at once. A server asked for every path together answers the
         * overflow with 429s and 502s, and a member it refused is a member the fold cannot fold.
         */
        const val DIALS_PER_HOST = 4
    }
}
