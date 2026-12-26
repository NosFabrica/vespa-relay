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
package com.nosfabrica.vespa.relay.server

import com.nosfabrica.vespa.eventstore.ReadShape
import com.nosfabrica.vespa.relay.server.config.defaultRelayLimits
import com.vitorpamplona.quartz.nip01Core.core.isReplaceable
import com.vitorpamplona.quartz.nip01Core.relay.commands.toRelay.ReqCmd
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.server.policies.PassThroughPolicy
import com.vitorpamplona.quartz.nip01Core.relay.server.policies.PolicyResult
import com.vitorpamplona.quartz.nip01Core.relay.server.policies.RelayLimits
import com.vitorpamplona.quartz.nip77Negentropy.NegOpenCmd
import kotlinx.coroutines.sync.Semaphore
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong

/**
 * How many plain REQ replays the whole relay runs against the store at once; the rest wait their turn in
 * arrival order, and past [maxWaiting] waiting a new one is refused ([refuses]). A replay that could return
 * over [LARGE_ROWS] takes one of [largePermits] first, so large pages never hold every permit. Ranked reads are
 * [SearchGate]'s, per connection. The permit covers the store call to EOSE, never the live tail.
 */
class ReplayGate(
    /** Replays in flight across the relay. 0 turns the gate off. */
    val permits: Int,
    /** Replays that may wait for a permit before a new REQ is refused; large ones and the rest are counted apart. */
    val maxWaiting: Int = DEFAULT_WAITING,
    /** Large replays among [permits]. 0, or no fewer than [permits], caps none: then every replay is alike. */
    val largePermits: Int = defaultLargePermits(permits),
    /** What a filter's `limit`, or the lack of one, comes to. */
    private val limits: RelayLimits? = defaultRelayLimits(),
) {
    private val slots = if (permits > 0) Semaphore(permits) else null
    private val largeSlots = if (largePermits in 1 until permits) Semaphore(largePermits) else null
    private val runningNow = AtomicInteger()
    private val waitingNow = AtomicInteger()
    private val largeWaitingNow = AtomicInteger()
    private val waitedTotal = AtomicLong()
    private val refusedTotal = AtomicLong()

    /** Replays holding a permit, and waiting for one, right now. */
    val running: Int get() = runningNow.get()
    val waiting: Int get() = waitingNow.get() + largeWaitingNow.get()

    /** Since boot: replays that had to wait for a permit, and REQs refused because too many were waiting. */
    val waited: Long get() = waitedTotal.get()
    val refused: Long get() = refusedTotal.get()

    /** Whether [filters] replay under this gate: none ranks, since a ranked read waits on its connection's lane instead. */
    fun gates(filters: List<Filter>): Boolean = slots != null && filters.none { ReadShape.of(it).ranked }

    /** The cap [filters] replay under besides the relay-wide one; null when they could not return over [LARGE_ROWS]. */
    private fun largeSlotsFor(filters: List<Filter>): Semaphore? = largeSlots?.takeIf { filters.sumOf(::mostRows) > LARGE_ROWS }

    /** The most rows [filter] can return: its limit as this relay serves it, or fewer where its ids or its authors' replaceable kinds are. */
    private fun mostRows(filter: Filter): Long {
        val served = minOf(filter.limit ?: limits?.defaultLimit ?: Int.MAX_VALUE, limits?.maxLimit ?: Int.MAX_VALUE).toLong()
        // An empty list is not read as a small one: a filter that names nothing may match everything.
        val ids =
            filter.ids
                ?.size
                ?.takeIf { it > 0 }
                ?.toLong() ?: Long.MAX_VALUE
        val authors = filter.authors.orEmpty()
        val kinds = filter.kinds.orEmpty()
        val newest = if (authors.isNotEmpty() && kinds.isNotEmpty() && kinds.all { it.isReplaceable() }) authors.size.toLong() * kinds.size else Long.MAX_VALUE
        return minOf(served, ids, newest)
    }

    /** True, counted, when a REQ over [filters] would find no permit free and [maxWaiting] of its own size already waiting. */
    fun refuses(filters: List<Filter>): Boolean {
        if (!gates(filters)) return false
        val large = largeSlotsFor(filters)
        val queued = if (large == null) waitingNow else largeWaitingNow
        if (queued.get() < maxWaiting || (slots!!.availablePermits > 0 && (large == null || large.availablePermits > 0))) return false
        refusedTotal.incrementAndGet()
        return true
    }

    /** A permit taken at once, or null when [filters] are not gated or none is free: then [through] waits for one. */
    fun tryEnter(filters: List<Filter>): Permit? {
        val slots = slots ?: return null
        if (!gates(filters)) return null
        val large = largeSlotsFor(filters)
        if (large != null && !large.tryAcquire()) return null
        if (!slots.tryAcquire()) {
            large?.release()
            return null
        }
        return Permit(slots, large)
    }

    /**
     * Runs [block] holding a permit: [held] if [tryEnter] took one, else one waited for here. Released at the
     * first of the wrapped [onEose] firing or [block] leaving; a cancel while waiting leaves nothing held.
     */
    suspend fun <T> through(
        filters: List<Filter>,
        held: Permit?,
        onEose: () -> Unit,
        block: suspend (onEose: () -> Unit) -> T,
    ): T {
        val slots = slots
        if (slots == null || !gates(filters)) return block(onEose)
        val permit = held ?: waitFor(slots, largeSlotsFor(filters))
        try {
            return block {
                permit.release()
                onEose()
            }
        } finally {
            permit.release()
        }
    }

    /** The [large] permit first: taken second, a large replay would hold a relay-wide one while it waits. */
    private suspend fun waitFor(
        slots: Semaphore,
        large: Semaphore?,
    ): Permit {
        val queued = if (large == null) waitingNow else largeWaitingNow
        queued.incrementAndGet()
        waitedTotal.incrementAndGet()
        try {
            large?.acquire()
            try {
                slots.acquire()
            } catch (e: Throwable) {
                large?.release()
                throw e
            }
        } finally {
            queued.decrementAndGet()
        }
        return Permit(slots, large)
    }

    /** One replay's hold on the gate, released once however many times it is asked. */
    inner class Permit internal constructor(
        private val slots: Semaphore,
        private val large: Semaphore?,
    ) {
        private val held = AtomicBoolean(true)

        init {
            runningNow.incrementAndGet()
        }

        fun release() {
            if (!held.compareAndSet(true, false)) return
            runningNow.decrementAndGet()
            slots.release()
            large?.release()
        }
    }

    /** A per-connection policy that refuses a REQ the gate [refuses], so the client hears `rate-limited:` and when to try again. */
    fun policy(): PassThroughPolicy = Refusing()

    private inner class Refusing : PassThroughPolicy() {
        override fun accept(cmd: ReqCmd): PolicyResult<ReqCmd> = if (refuses(cmd.filters)) PolicyResult.Rejected.rateLimited(BUSY, RETRY_AFTER_MS) else PolicyResult.Accepted(cmd)

        // A reconcile is not a replay; quartz would otherwise judge it as the REQ it reads like.
        override fun accept(cmd: NegOpenCmd): PolicyResult<NegOpenCmd> = PolicyResult.Accepted(cmd)
    }

    companion object {
        /** Unmeasured: a ceiling well above a calm relay's replays in flight and below the store client's 1,024 streams. */
        const val DEFAULT_PERMITS = 128

        /** Unmeasured: a reconnect wave of this many sockets each opening a feed queues whole. */
        const val DEFAULT_WAITING = 8_192

        /** Rows a replay may return and still be small: the page a REQ naming no `limit` gets by default. */
        const val LARGE_ROWS = 500L

        /** Measured on four cores against 128 pages of 5,000 rows asked at once (docs/decisions/relay-server.md). */
        const val DEFAULT_LARGE_PERMITS = 8

        /** The large cap of a gate given none: at most half of [permits], so a small gate keeps room for small reads. */
        fun defaultLargePermits(permits: Int): Int = minOf(DEFAULT_LARGE_PERMITS, permits / 2)

        /** What a refused REQ is told to wait before it asks again. */
        const val RETRY_AFTER_MS = 5_000L

        internal const val BUSY = "this relay is answering as many stored reads as it can; send the REQ again shortly"
    }
}
