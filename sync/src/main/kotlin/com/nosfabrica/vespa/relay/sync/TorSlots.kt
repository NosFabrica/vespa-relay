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

import com.nosfabrica.vespa.relay.peers.TorTransport
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.delay
import kotlinx.coroutines.withContext
import java.util.concurrent.atomic.AtomicBoolean

/**
 * Which relays may have a socket over Tor. An open websocket keeps its slot of the Tor dispatcher
 * for life, so a dial past [max] would queue there on its walk's silence clock, and a tail past it
 * would never connect. Counted per relay, as streams share its socket. Clearnet is never refused.
 */
internal class TorSlots(
    private val max: Int = 0,
    val routes: (NormalizedRelayUrl) -> Boolean = { false },
    /** Whether the proxy is up; a dial while it is not would be blamed on the relay. */
    private val answering: suspend () -> Boolean = { true },
) {
    /** One share of a relay's slot, given back at most once. */
    class Slot(
        private val giveBack: () -> Unit,
    ) {
        private val spent = AtomicBoolean(false)

        fun release() {
            if (spent.compareAndSet(false, true)) giveBack()
        }
    }

    /** The rest is kept for visits, which are how a relay without a tail is read. */
    private val maxTails = max - (max / VISIT_SHARE).coerceAtLeast(1)

    private val held = HashMap<NormalizedRelayUrl, Int>()
    private val tailed = HashMap<NormalizedRelayUrl, Int>()

    /** Callers inside [awaitVisit]: the next slots to come free are theirs, or visits retrying more often would take every one. */
    private var waiting = 0

    /** A slot to dial [url] with, or null while they are all taken or the proxy is down. */
    suspend fun visit(url: NormalizedRelayUrl): Slot? =
        when {
            !routes(url) -> FREE
            !answering() -> null
            else -> take(url)
        }

    /** [visit] for a caller with no queue to go back to: waits up to [waitMs] for a slot, never for the proxy. */
    suspend fun awaitVisit(
        url: NormalizedRelayUrl,
        waitMs: Long,
    ): Slot? {
        visit(url)?.let { return it }
        val deadline = System.nanoTime() + waitMs * 1_000_000
        synchronized(this) { waiting++ }
        try {
            while (true) {
                if (!answering()) return null
                take(url, reserved = true)?.let { return it }
                // Not a coroutine timeout, which could drop a slot it had just been handed.
                if (System.nanoTime() - deadline >= 0) return null
                delay(RETRY_MS)
            }
        } finally {
            synchronized(this) { waiting-- }
        }
    }

    /** A slot to keep a tail on [url] with, or null when the tails' share is taken. */
    fun tail(url: NormalizedRelayUrl): Slot? = if (routes(url)) take(url, tail = true) else FREE

    @Synchronized
    private fun take(
        url: NormalizedRelayUrl,
        tail: Boolean = false,
        reserved: Boolean = false,
    ): Slot? {
        if (url !in held && held.size + (if (reserved) 0 else waiting) >= max) return null
        if (tail && url !in tailed && tailed.size >= maxTails) return null
        held.merge(url, 1, Int::plus)
        if (tail) tailed.merge(url, 1, Int::plus)
        return Slot { giveBack(url, tail) }
    }

    @Synchronized
    private fun giveBack(
        url: NormalizedRelayUrl,
        tail: Boolean,
    ) {
        held.computeIfPresent(url) { _, n -> (n - 1).takeIf { it > 0 } }
        if (tail) tailed.computeIfPresent(url) { _, n -> (n - 1).takeIf { it > 0 } }
    }

    companion object {
        private val FREE = Slot {}

        /** One slot in this many is never given to a tail. */
        private const val VISIT_SHARE = 4

        private const val RETRY_MS = 1_000L

        fun over(tor: TorTransport?): TorSlots =
            if (tor == null) {
                TorSlots()
            } else {
                TorSlots(tor.settings.maxSockets, tor::routes) { withContext(Dispatchers.IO) { tor.socksAnswers() } }
            }
    }
}
