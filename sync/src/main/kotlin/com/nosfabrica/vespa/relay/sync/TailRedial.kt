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

import com.nosfabrica.vespa.relay.peers.RelaySockets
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

/** The client's sockets, touched only while [sockets] holds them: `getOrCreateRelay` would put a released relay back for good. */
internal class ClientRelayLinks(
    private val client: INostrClient,
    private val sockets: RelaySockets,
) : RelayLinks {
    /** A relay nobody holds is not down, only gone. */
    override fun isConnected(url: NormalizedRelayUrl): Boolean = sockets.whileHeld(url) { client.getOrCreateRelay(url).isConnected() } ?: true

    override fun redial(url: NormalizedRelayUrl) {
        sockets.whileHeld(url) { client.getOrCreateRelay(url).connectAndSyncFiltersIfDisconnected(ignoreRetryDelays = true) }
    }
}

/**
 * Brings a tail back after its relay's socket ended: dialled on [WAITS_MS], then left to the client's own
 * back-off, and visited on its return, since the tail's REQ is answered with one page. A relay that
 * keeps dropping earns no new dials until it has stayed up for [STABLE_MS], and one visit per [VISIT_GAP_MS].
 */
internal class TailRedial(
    private val links: RelayLinks,
    /** The relays with an open tail. */
    private val tailed: () -> Set<NormalizedRelayUrl>,
    /** Queues a visit for every tailed unit of a relay. */
    private val visit: (NormalizedRelayUrl) -> Unit,
    private val nowMs: () -> Long,
) {
    /** A tailed relay that went down, kept until it is stable again and owed nothing. */
    private class Dropped {
        var down = false
        var dials = 0
        var nextDialMs = 0L
        var upSinceMs = 0L
        var visitedMs: Long? = null
        var visitOwed = false
    }

    private val dropped = HashMap<NormalizedRelayUrl, Dropped>()

    /** Dials made ahead of the client's own, since boot. */
    val redials = AtomicLong()

    /** Tailed relays that came back after an outage, since boot. */
    val returns = AtomicLong()

    /** One look at every tailed relay. Called by one loop only. */
    fun check() {
        val now = nowMs()
        val urls = tailed()
        dropped.keys.retainAll(urls)
        for (url in urls) {
            if (links.isConnected(url)) dropped[url]?.let { up(url, it, now) } else down(url, dropped.getOrPut(url) { Dropped() }, now)
        }
    }

    private fun up(
        url: NormalizedRelayUrl,
        relay: Dropped,
        now: Long,
    ) {
        if (relay.down) {
            relay.down = false
            relay.upSinceMs = now
            relay.visitOwed = true
            returns.incrementAndGet()
        }
        val visitable = relay.visitedMs.let { it == null || now - it >= VISIT_GAP_MS }
        if (relay.visitOwed && visitable) {
            relay.visitOwed = false
            relay.visitedMs = now
            visit(url)
        } else if (visitable && now - relay.upSinceMs >= STABLE_MS) {
            dropped.remove(url)
        }
    }

    private fun down(
        url: NormalizedRelayUrl,
        relay: Dropped,
        now: Long,
    ) {
        if (!relay.down) {
            relay.down = true
            if (now - relay.upSinceMs >= STABLE_MS) relay.dials = 0
            relay.nextDialMs = now + (WAITS_MS.getOrNull(relay.dials) ?: 0)
        }
        if (relay.dials >= WAITS_MS.size || now < relay.nextDialMs) return
        relay.dials++
        relay.nextDialMs = now + (WAITS_MS.getOrNull(relay.dials) ?: 0)
        redials.incrementAndGet()
        links.redial(url)
    }

    companion object {
        /** The waits before each dial of one outage, together about the client's own five minutes. */
        val WAITS_MS = longArrayOf(10_000, 20_000, 40_000, 80_000, 160_000)

        /** Up this long, a relay's next drop is a new outage; the client resets its own back-off after as long. */
        const val STABLE_MS = 60_000L

        /** A return sooner than this after the last one's visit waits for it: one walk covers every gap since. */
        const val VISIT_GAP_MS = VisitPool.REVISIT_UNTAILED_MS
    }
}
