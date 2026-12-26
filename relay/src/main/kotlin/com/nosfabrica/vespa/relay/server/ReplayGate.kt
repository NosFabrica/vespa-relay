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

import com.nosfabrica.vespa.eventstore.AbandonedReads
import com.nosfabrica.vespa.eventstore.ReadShape
import com.nosfabrica.vespa.relay.server.config.defaultRelayLimits
import com.vitorpamplona.quartz.nip01Core.core.isReplaceable
import com.vitorpamplona.quartz.nip01Core.relay.commands.toRelay.ReqCmd
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.server.policies.PassThroughPolicy
import com.vitorpamplona.quartz.nip01Core.relay.server.policies.PolicyResult
import com.vitorpamplona.quartz.nip01Core.relay.server.policies.RelayLimits
import com.vitorpamplona.quartz.nip77Negentropy.NegOpenCmd
import kotlinx.coroutines.withContext
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong

/**
 * How many REQ replays the whole relay runs against the store at once. The rest wait, and each permit freed goes to
 * the next connection in turn ([Turns]), so one with many REQs waiting delays another by one of them; past
 * [maxWaiting] waiting a new REQ is refused ([refuses]). Ranked replays have [rankedPermits] of their own, taken
 * inside their connection's lane ([SearchGate]). In either, the two larger of three sizes, by the rows a
 * replay could return, have a cap each and take its permit first, so large pages never hold every one. A permit
 * covers the store call to EOSE, never the live tail; when the client leaves first, it covers what the engine still
 * does for it ([AbandonedReads]).
 */
class ReplayGate(
    /** Plain replays in flight across the relay. 0 bounds none. */
    val permits: Int,
    /** Replays that may wait for a permit before a new REQ is refused; plain and ranked, large and not, are counted apart. */
    val maxWaiting: Int = DEFAULT_WAITING,
    /** Replays of each of the two larger sizes among [permits]. 0, or no fewer than [permits], caps none: then every replay is alike. */
    val largePermits: Int = defaultLargePermits(permits),
    /** What a filter's `limit`, or the lack of one, comes to. */
    private val limits: RelayLimits? = defaultRelayLimits(),
    /** Ranked replays in flight across the relay, beside the plain ones. 0 bounds them per connection alone. */
    val rankedPermits: Int = defaultRankedPermits(permits),
) {
    /** Rows the page of a REQ that names no limit may hold, and still be small. */
    private val smallRows = (limits?.defaultLimit ?: 0).toLong().coerceIn(SMALL_ROWS, MOST_SMALL_ROWS)

    private val plain = poolOf(permits, largePermits, smallRows, smallRows * MIDDLE_PAGES)

    // Scored rows cost the engine more, so each size starts lower; a page naming no limit is the middle one.
    private val ranked = poolOf(rankedPermits, (rankedPermits / 4).coerceAtLeast(1), SMALL_RANKED_ROWS, smallRows)
    private val runningNow = AtomicInteger()
    private val waitedTotal = AtomicLong()
    private val refusedTotal = AtomicLong()

    /** Replays holding a permit, and waiting for one, right now. */
    val running: Int get() = runningNow.get()
    val waiting: Int get() = (plain?.waiting ?: 0) + (ranked?.waiting ?: 0)

    /** Since boot: replays that had to wait for a permit, and REQs refused because too many were waiting. */
    val waited: Long get() = waitedTotal.get()
    val refused: Long get() = refusedTotal.get()

    /** Replays of one size: the permits they share besides the pool's, null for none, and how many wait. */
    internal class Size(
        val cap: Turns?,
    ) {
        val waiting = AtomicInteger()
    }

    /** The permits of one sort of replay, and its sizes: small, over [middleOver] rows, and over [largeOver]. */
    internal class Pool(
        val slots: Turns,
        private val middleOver: Long,
        private val largeOver: Long,
        val small: Size,
        private val middle: Size,
        private val large: Size,
    ) {
        val waiting: Int get() = setOf(small, middle, large).sumOf { it.waiting.get() }

        fun sizeOf(rows: Long): Size =
            when {
                rows > largeOver -> large
                rows > middleOver -> middle
                else -> small
            }
    }

    /** The two larger sizes get [large] permits each, less where that would leave the small one none; a pool too small for both has them share. */
    private fun poolOf(
        permits: Int,
        large: Int,
        middleOver: Long,
        largeOver: Long,
    ): Pool? {
        if (permits <= 0) return null
        val small = Size(null)
        if (large !in 1 until permits) return Pool(Turns(permits), middleOver, largeOver, small, small, small)
        val largest = Size(Turns(large))
        val between = minOf(large, permits - large - 1)
        return Pool(Turns(permits), middleOver, largeOver, small, if (between > 0) Size(Turns(between)) else largest, largest)
    }

    /** What one replay needs: a permit of its [size] first, when that is capped, and one of [pool]. */
    internal class Need(
        val pool: Pool,
        val size: Size,
    ) {
        /** Both permits if both are free now, else neither. */
        fun takeNow(): Boolean {
            val cap = size.cap
            if (cap != null && !cap.tryAcquire()) return false
            return pool.slots.tryAcquire().also { if (!it) cap?.release() }
        }
    }

    private fun poolFor(filters: List<Filter>): Pool? = if (filters.any { ReadShape.of(it).ranked }) ranked else plain

    /** What a replay of [filters] needs, or null when this gate does not hold it. Judged once and passed on: it parses every search. */
    internal fun needOf(filters: List<Filter>): Need? = poolFor(filters)?.let { Need(it, it.sizeOf(filters.sumOf(::mostRows))) }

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

    /** True, counted, when a REQ over [filters] would find no permit free and [maxWaiting] of its own sort and size already waiting. */
    fun refuses(filters: List<Filter>): Boolean {
        val need = needOf(filters) ?: return false
        if (need.size.waiting.get() < maxWaiting || (need.pool.slots.available > 0 && (need.size.cap?.available ?: 1) > 0)) return false
        refusedTotal.incrementAndGet()
        return true
    }

    /**
     * A permit taken at once, or null when [need] is or none is free: then [through] waits for one.
     * Null for a ranked read too, which may yet wait on its own connection's lane and must hold nothing there.
     */
    internal fun tryEnter(need: Need?): Permit? = if (need != null && need.pool === plain && need.takeNow()) Permit(need) else null

    /**
     * Runs [block] holding a permit: [held] if [tryEnter] took one, else one waited for here in [connection]'s turn.
     * Released at the first of the wrapped [onEose] firing or [block] leaving with nothing left at the engine; a cancel while waiting leaves nothing held.
     */
    internal suspend fun <T> through(
        connection: Long,
        need: Need?,
        held: Permit?,
        onEose: () -> Unit,
        block: suspend (onEose: () -> Unit) -> T,
    ): T {
        val permit = held ?: waitFor(connection, need ?: return block(onEose))
        return holding(permit, onEose, block)
    }

    /** [through] for a COUNT over [filters]: never large, as it returns no rows. */
    suspend fun <T> throughCount(
        connection: Long,
        filters: List<Filter>,
        block: suspend () -> T,
    ): T {
        val pool = poolFor(filters) ?: return block()
        return holding(waitFor(connection, Need(pool, pool.small)), {}) { block() }
    }

    private suspend fun <T> holding(
        permit: Permit,
        onEose: () -> Unit,
        block: suspend (onEose: () -> Unit) -> T,
    ): T {
        val abandoned = AbandonedReads()
        try {
            return withContext(abandoned) {
                block {
                    permit.release()
                    onEose()
                }
            }
        } finally {
            abandoned.whenSettled(permit::release)
        }
    }

    /** The size's permit first: taken second, a large replay would hold an ordinary one while it waits. */
    private suspend fun waitFor(
        connection: Long,
        need: Need,
    ): Permit {
        if (!need.takeNow()) {
            need.size.waiting.incrementAndGet()
            waitedTotal.incrementAndGet()
            try {
                need.size.cap?.acquire(connection)
                try {
                    need.pool.slots.acquire(connection)
                } catch (e: Throwable) {
                    need.size.cap?.release()
                    throw e
                }
            } finally {
                need.size.waiting.decrementAndGet()
            }
        }
        return Permit(need)
    }

    /** One replay's hold on the gate, released once however many times it is asked. */
    inner class Permit internal constructor(
        private val need: Need,
    ) {
        private val held = AtomicBoolean(true)

        init {
            runningNow.incrementAndGet()
        }

        fun release() {
            if (!held.compareAndSet(true, false)) return
            runningNow.decrementAndGet()
            need.pool.slots.release()
            need.size.cap?.release()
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
        /** The plain replays of a relay given no number: 32 on the four cores it was measured on, more on more (docs/decisions/relay-server.md). */
        val DEFAULT_PERMITS = defaultPermits(Runtime.getRuntime().availableProcessors())

        /** Eight a core, for an engine about as large as the relay's machine; never under 32, nor over the 128 it was before. */
        fun defaultPermits(cores: Int): Int = (8L * cores).coerceIn(32, 128).toInt()

        /** Unmeasured: a reconnect wave of this many sockets each opening a feed queues whole. */
        const val DEFAULT_WAITING = 8_192

        /** Rows a replay may return and still be small, unless DEFAULT_LIMIT raises it, to [MOST_SMALL_ROWS] at most. */
        const val SMALL_ROWS = 500L
        const val MOST_SMALL_ROWS = 1_000L

        /** Small pages a middle replay may come to: a client's few filters that name no limit, not a flood's twenty. */
        const val MIDDLE_PAGES = 4

        /** A ranked replay is small up to about what a page of search results shows. */
        const val SMALL_RANKED_ROWS = 100L

        /** Measured on four cores against 128 pages of 5,000 rows asked at once (docs/decisions/relay-server.md). */
        const val DEFAULT_LARGE_PERMITS = 8

        /** The large cap of a gate given none: at most half of [permits], so a small gate keeps room for small reads. */
        fun defaultLargePermits(permits: Int): Int = minOf(DEFAULT_LARGE_PERMITS, permits / 2)

        /** The ranked replays of a gate given no number: half its plain ones, 16 where that was measured. */
        fun defaultRankedPermits(permits: Int): Int = (permits + 1) / 2

        /** What a refused REQ is told to wait before it asks again. */
        const val RETRY_AFTER_MS = 5_000L

        internal const val BUSY = "this relay is answering as many stored reads as it can; send the REQ again shortly"
    }
}
