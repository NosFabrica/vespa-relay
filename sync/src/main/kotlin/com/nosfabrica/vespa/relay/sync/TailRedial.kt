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

import com.vitorpamplona.quartz.nip01Core.relay.client.INostrClient
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import java.util.concurrent.atomic.AtomicLong

/** A relay's socket, as [TailRedial] needs it. */
internal interface RelayLinks {
    fun isConnected(url: NormalizedRelayUrl): Boolean

    /** Dials now, whatever the client's back-off says; a dial already in flight is left to finish. */
    fun redial(url: NormalizedRelayUrl)

    companion object {
        /** Never down: for the probes, and any pool built without a client to dial with. */
        val UP: RelayLinks =
            object : RelayLinks {
                override fun isConnected(url: NormalizedRelayUrl) = true

                override fun redial(url: NormalizedRelayUrl) = Unit
            }
    }
}

internal class ClientRelayLinks(
    private val client: INostrClient,
) : RelayLinks {
    override fun isConnected(url: NormalizedRelayUrl): Boolean = client.getOrCreateRelay(url).isConnected()

    override fun redial(url: NormalizedRelayUrl) = client.getOrCreateRelay(url).connectAndSyncFiltersIfDisconnected(ignoreRetryDelays = true)
}

/**
 * Brings a tail back after its relay's socket ended. The client waits five minutes after any refused
 * upgrade, a proxy's 502 during a restart among them, so a dropped tail is dialled on [WAITS_MS] first
 * and left to the client after that. A relay that comes back is visited: its tail's REQ is answered
 * with one page, and the outage may have held more.
 */
internal class TailRedial(
    private val links: RelayLinks,
    /** The relays with an open tail. */
    private val tailed: () -> Set<NormalizedRelayUrl>,
    /** Queues a visit for every tailed unit of a relay. */
    private val visit: (NormalizedRelayUrl) -> Unit,
    private val nowMs: () -> Long,
) {
    private class Outage(
        var nextDialMs: Long,
        var dials: Int = 0,
    )

    private val outages = HashMap<NormalizedRelayUrl, Outage>()

    /** Dials made ahead of the client's own, since boot. */
    val redials = AtomicLong()

    /** Tailed relays that came back after an outage, since boot. */
    val returns = AtomicLong()

    /** One look at every tailed relay. Called by one loop only. */
    fun check() {
        val now = nowMs()
        val urls = tailed()
        outages.keys.retainAll(urls)
        for (url in urls) {
            if (links.isConnected(url)) {
                if (outages.remove(url) != null) {
                    returns.incrementAndGet()
                    visit(url)
                }
                continue
            }
            val outage = outages.getOrPut(url) { Outage(now + WAITS_MS[0]) }
            if (outage.dials >= WAITS_MS.size || now < outage.nextDialMs) continue
            outage.dials++
            WAITS_MS.getOrNull(outage.dials)?.let { outage.nextDialMs = now + it }
            redials.incrementAndGet()
            links.redial(url)
        }
    }

    companion object {
        /** The waits before each dial of one outage, together about the client's own five minutes. */
        val WAITS_MS = longArrayOf(10_000, 20_000, 40_000, 80_000, 160_000)
    }
}
