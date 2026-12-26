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

import com.nosfabrica.vespa.relay.ingest.IngestPipeline
import com.nosfabrica.vespa.relay.ingest.refused.IngestOrigin
import com.nosfabrica.vespa.relay.peers.Sockets
import com.nosfabrica.vespa.relay.sync.VisitPool.VisitKey
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import kotlinx.coroutines.CancellationException
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong

/**
 * The pool's live tails: one subscription per unit with its socket claim and live permit, and the
 * yield scores that decide which relays keep a tail when a stream's live budget is short.
 */
internal class TailBook(
    private val reads: RelayReads,
    private val sockets: Sockets,
    private val limits: PoolLimits,
    private val torSlots: TorSlots,
    private val widths: FilterWidths,
    private val ingest: IngestPipeline,
    private val queue: VisitQueue<VisitKey>,
    /** The asks a relay refuses as policy; a tail carrying one would be refused the same way. */
    private val unreadable: (VisitKey, RosterBuilder.Ask) -> Boolean = { _, _ -> false },
    /** The live roster, read per event so a relay cannot widen ingest past what it is asked. */
    private val roster: () -> RosterBuilder.Roster,
    /** One event a tail delivered, counted on the pool's own total. */
    private val onArrived: () -> Unit,
    /** The set of tails changed, so the phase rows are stale. */
    private val onChange: () -> Unit,
    private val nowMs: () -> Long = System::currentTimeMillis,
) {
    /** One held live subscription and the socket claim that rides with it. */
    class Tail(
        val subId: String,
        /** The roster's ask identity when the tail was opened; a change re-opens the tail. */
        val wantsAtOpen: Set<String>,
        /** The kind cap the tail was opened at; a newly learned cap re-opens the tail. */
        val capAtOpen: Int? = null,
        val openedMs: Long,
        /** The live permit, held for the tail's life and released by [drop]. */
        val hold: PoolLimits.Hold,
        /** Its share of the relay's Tor socket, released with [hold]. */
        val slot: TorSlots.Slot,
        /** The asks the tail carries, rebuilt at a later `since` by [advance]. */
        val asks: List<RosterBuilder.Ask> = emptyList(),
        /** The `since` the stored filters carry: what a reconnect asks from. */
        @Volatile var sinceAsked: Long = 0L,
    ) {
        val events = AtomicLong()

        @Volatile var lastEventMs: Long = openedMs

        /** The one delivery path, handed back to quartz unchanged when the filters are re-stored. */
        @Volatile var deliver: (suspend (Event) -> Unit)? = null
    }

    /** Re-stored filters, since boot: each one shortened what a reconnect of that tail asks again. */
    val advances = AtomicLong()

    private val tails = ConcurrentHashMap<VisitKey, Tail>()
    private val tailSeq = AtomicInteger()

    /**
     * What a relay has delivered lately: a score that halves every [YIELD_HALF_LIFE_MS].
     * Decides which relays keep tails when the budget is short and how soon a relay is revisited.
     */
    private class Yield(
        @Volatile var foldedAtMs: Long,
    ) {
        val arrived = AtomicLong()

        @Volatile var score: Double = 0.0

        /** Folds what arrived into the decayed score and returns it. Racy by design: a priority hint. */
        fun foldedScore(nowMs: Long): Double {
            val fresh = arrived.getAndSet(0)
            val dtMs = (nowMs - foldedAtMs).coerceAtLeast(0)
            if (fresh > 0 || dtMs > YIELD_HALF_LIFE_MS / 8) {
                score = score * Math.pow(0.5, dtMs.toDouble() / YIELD_HALF_LIFE_MS) + fresh
                foldedAtMs = nowMs
            }
            return score
        }
    }

    private val yields = ConcurrentHashMap<NormalizedRelayUrl, Yield>()

    private fun yieldOf(url: NormalizedRelayUrl): Yield = yields.getOrPut(url) { Yield(nowMs()) }

    /** Units whose tail the book just closed and requeued: the prompt visit catches up and does not evict in turn. */
    private val requeued = ConcurrentHashMap.newKeySet<VisitKey>()

    /** Tails closed to hand their permit to a unit with more yield, since boot. */
    val evictions = AtomicLong()

    /** Tails closed after [SILENCE_CLOSE_MS] without an event, since boot. */
    val silenced = AtomicLong()

    val size: Int get() = tails.size

    fun has(key: VisitKey): Boolean = tails.containsKey(key)

    /** Every open tail, for the status rows. */
    fun open(): Map<VisitKey, Tail> = tails

    /** Credits [url]'s yield with one arrived event. */
    fun credit(url: NormalizedRelayUrl) {
        yieldOf(url).arrived.incrementAndGet()
    }

    /** [url]'s decayed yield, or null for a relay with none. Never creates one, so a pruned yield stays pruned. */
    fun yieldScore(url: NormalizedRelayUrl): Double? = yields[url]?.foldedScore(nowMs())

    /** Whether [key]'s tail was just closed and requeued, consuming the mark: its prompt visit must not evict in turn. */
    fun takeRequeued(key: VisitKey): Boolean = requeued.remove(key)

    /** Drops the tails and marks of units [wanted] no longer holds, and the yields of [goneUrls]. */
    fun retain(
        wanted: (VisitKey) -> Boolean,
        goneUrls: Set<NormalizedRelayUrl>,
    ) {
        // Per unit: a relay can leave one stream's roster and stay on another's.
        for (key in tails.keys.filter { !wanted(it) }) drop(key)
        for (url in goneUrls) yields.remove(url)
        requeued.removeIf { !wanted(it) }
    }

    /**
     * Opens this unit's live tail from [OVERLAP_SECONDS] before [walkedFrom], the
     * second its visit began, so what was published while a long visit walked arrives here. A
     * sitting tail whose asks or kind cap changed is re-opened. Without [mayEvict] it takes only a
     * spare permit: a unit just evicted would evict back.
     */
    suspend fun open(
        key: VisitKey,
        mayEvict: Boolean,
        walkedFrom: Long,
    ) {
        val url = key.url
        val unit = roster().asks[url]?.get(key.stream) ?: return
        if (unit.asks.isEmpty()) return
        val since = walkedFrom - OVERLAP_SECONDS
        // An ask bounded in the past matches nothing live, and an unreadable one is refused; a tail of only those holds a permit for nothing.
        val live = unit.asks.filter { ask -> ask.filter.until.let { it == null || it >= since } && !unreadable(key, ask) }
        if (live.isEmpty()) {
            drop(key)
            return
        }
        // What this tail carries, so a tail opened before an ask was dropped from it is re-opened without it.
        val wantsNow = if (live.size == unit.asks.size) unit.identity else live.mapTo(HashSet()) { it.filter.toJson() }
        val capNow = widths.capFor(url)
        val sitting = tails[key]
        if (sitting != null) {
            if (sitting.wantsAtOpen == wantsNow && sitting.capAtOpen == capNow) return
            drop(key)
        }
        // Without one the relay is read by its visits alone.
        var earned: PoolLimits.Hold? = null
        val slot =
            torSlots.tail(url) ?: run {
                earned = (if (mayEvict) earn(key, ::freesTorSlot) else null) ?: return
                torSlots.tail(url)
            } ?: run {
                earned?.release()
                return
            }
        // A spare permit within the stream's budget, or one earned by evicting its weakest tail.
        // `trySpare` does not count a deferral: a full live budget is normal, not refused work.
        val hold =
            earned ?: limits.trySpare(key.stream, VisitPool.POOL_LIVE) ?: (if (mayEvict) earn(key) else null) ?: run {
                slot.release()
                return
            }
        val subId = "visit-tail-${tailSeq.incrementAndGet()}"
        // Built before the listener closes over it, so the first burst lands on the counters.
        val tail = Tail(subId, wantsNow, capAtOpen = capNow, openedMs = nowMs(), hold = hold, slot = slot, asks = live, sinceAsked = since)

        // Every way out before the publish hands back exactly what was taken.
        fun abandon(untail: Boolean = false) {
            if (untail) reads.untail(subId)
            sockets.release(url)
            slot.release()
            hold.release()
        }
        // Claim and subscribe before publishing, so a concurrent drop meets a fully formed tail.
        sockets.claim(url)
        try {
            val filters = filtersFor(live, since)
            val deliver: suspend (Event) -> Unit = { event ->
                onArrived()
                credit(url)
                tail.events.incrementAndGet()
                tail.lastEventMs = nowMs()
                // Scope is re-checked per event against the live roster, so a relay cannot widen ingest.
                var any = false
                var allTrusted = true
                var healContent = false
                var healRetractions = false
                roster().asks[url]?.get(key.stream)?.forEachCandidate(event.pubKey) { ask ->
                    if (!ask.filter.match(event)) return@forEachCandidate
                    any = true
                    allTrusted = allTrusted && ask.stream.trusted
                    healContent = healContent || ask.stream.healContent
                    healRetractions = healRetractions || ask.stream.healRetractions
                }
                if (any) ingest.submit(event, allTrusted, IngestOrigin(url, healContent, healRetractions))
            }
            tail.deliver = deliver
            reads.tail(subId, url, widths.chunkAll(url, filters), deliver)
        } catch (e: CancellationException) {
            abandon()
            throw e
        } catch (e: Exception) {
            abandon()
            System.err.println("router: tail ${key.stream} ${url.url} failed to open: ${e.javaClass.simpleName}: ${e.message?.take(80)}")
            return
        }
        if (tails.putIfAbsent(key, tail) != null) {
            abandon(untail = true)
            return
        }
        // The roster may have dropped this unit between the read above and the publish.
        if (!wanted(key)) {
            drop(key)
            return
        }
        onChange()
    }

    /**
     * Moves each tail's stored `since` up to its last delivered event, less the overlap, so a
     * reconnect asks from there instead of from the open. quartz re-sends nothing for a `since`
     * that only moved forward. Only a delivered event moves it: a socket that died quietly
     * delivers nothing, and its reconnect still asks from before the silence.
     */
    suspend fun advance() {
        for ((key, tail) in tails) {
            val deliver = tail.deliver ?: continue
            if (tail.events.get() == 0L) continue
            val since = tail.lastEventMs / 1000 - OVERLAP_SECONDS
            if (since <= tail.sinceAsked) continue
            // A changed cap re-opens the tail at its next visit; the old chunking stays until then.
            if (widths.capFor(key.url) != tail.capAtOpen) continue
            reads.tail(tail.subId, key.url, widths.chunkAll(key.url, filtersFor(tail.asks, since)), deliver)
            tail.sinceAsked = since
            advances.incrementAndGet()
            // Dropped while re-stored: the drop's unsubscribe may have run first, so run it again.
            if (tails[key] !== tail) reads.untail(tail.subId)
        }
    }

    /**
     * Earns [candidate] a live permit by evicting the same stream's weakest tail, or returns null.
     * The candidate must win on yield, not tie, so a pool of equals does not churn. The evicted
     * tail's permit is handed over, never released, so no other worker can take it between.
     */
    private fun earn(
        candidate: VisitKey,
        from: (VisitKey) -> Boolean = { true },
    ): PoolLimits.Hold? {
        val now = nowMs()
        val mine = yieldOf(candidate.url).foldedScore(now)
        // One fold per tail: `foldedScore` drains what arrived, so a second read differs.
        var weakest: VisitKey? = null
        var weakestScore = Double.MAX_VALUE
        for (key in tails.keys) {
            if (key == candidate || key.stream != candidate.stream || !from(key)) continue
            val score = yieldOf(key.url).foldedScore(now)
            if (score < weakestScore) {
                weakest = key
                weakestScore = score
            }
        }
        if (weakest == null || weakestScore >= mine) return null
        // Another path dropped it first and released its permit; ask for one like anyone else.
        val handedOver = detach(weakest) ?: return limits.tryHold(candidate.stream, VisitPool.POOL_LIVE)
        evictions.incrementAndGet()
        requeue(weakest)
        return handedOver
    }

    /** Does closing [key]'s tail free a Tor slot: a relay another stream tails keeps its own. */
    private fun freesTorSlot(key: VisitKey): Boolean = torSlots.routes(key.url) && tails.keys.none { it.url == key.url && it != key }

    /**
     * Closes every tail that has delivered nothing for [SILENCE_CLOSE_MS], so a relay
     * that keeps the socket up and sends nothing cannot hold a live permit for hours. Each unit is
     * requeued: its visit pages over the silence, in case the subscription died, and opens a fresh tail.
     */
    fun closeSilent() {
        val now = nowMs()
        for ((key, tail) in tails) {
            if (now - tail.lastEventMs < SILENCE_CLOSE_MS) continue
            // Our own full ingest queue silences the socket; that tail is backpressure, not a quiet relay.
            if (ingest.parkedOn(key.url) > 0) continue
            // Only this tail: one re-opened since the read is fresh.
            val hold = detach(key, tail) ?: continue
            hold.release()
            silenced.incrementAndGet()
            requeue(key)
        }
    }

    private fun requeue(key: VisitKey) {
        if (!wanted(key)) return
        requeued += key
        queue.offer(key)
    }

    fun drop(key: VisitKey) {
        detach(key)?.release()
    }

    /** Takes [key]'s tail down, or only [expected] when given, and returns its live permit unreleased, or null when none was. */
    private fun detach(
        key: VisitKey,
        expected: Tail? = null,
    ): PoolLimits.Hold? {
        val tail =
            if (expected == null) {
                tails.remove(key) ?: return null
            } else {
                if (!tails.remove(key, expected)) return null
                expected
            }
        reads.untail(tail.subId)
        sockets.release(key.url)
        tail.slot.release()
        // The revisit timer was armed on the tailed cadence; let the next visit arm the untailed one.
        queue.disarm(key)
        onChange()
        return tail.hold
    }

    private fun wanted(key: VisitKey): Boolean = roster().asks[key.url]?.containsKey(key.stream) == true

    companion object {
        /**
         * The tail's filters: the asks merged by shape, single-author asks folded into one
         * filter naming all their authors. Safe for the tail alone, because trust and heal are
         * re-derived per event.
         */
        fun filtersFor(
            asks: List<RosterBuilder.Ask>,
            since: Long,
        ): List<Filter> {
            val byShape = LinkedHashMap<String, MutableList<Filter>>()
            for (ask in asks) byShape.getOrPut(ask.filter.copy(authors = null).toJson()) { mutableListOf() } += ask.filter
            return byShape.values.map { group ->
                val unbound = group.firstOrNull { it.authors.isNullOrEmpty() }
                val authors = if (unbound != null) null else group.flatMap { it.authors.orEmpty() }.distinct().sorted()
                (unbound ?: group.first()).copy(authors = authors, since = since)
            }
        }

        const val YIELD_HALF_LIFE_MS = 60L * 60 * 1000

        /** Events land at a relay after their `created_at`, so a tail opened at `now` would miss some. */
        const val OVERLAP_SECONDS = 60L

        /** A tail with no event for this long is closed and its unit revisited, whether or not the socket is up. */
        const val SILENCE_CLOSE_MS = 15L * 60 * 1000
    }
}
