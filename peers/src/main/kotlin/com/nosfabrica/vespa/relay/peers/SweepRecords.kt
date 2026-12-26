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
package com.nosfabrica.vespa.relay.peers

import com.nosfabrica.vespa.relay.store.StoreCalls
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import com.vitorpamplona.quartz.nip66RelayMonitor.discovery.RelayDiscoveryEvent
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Deferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.cancel
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference
import kotlin.coroutines.EmptyCoroutineContext

/**
 * Our own records during one sweep: read by one paged walk, kept current through every edit since, and
 * served to the sweep's reads in place of the store. Outside a sweep it holds nothing.
 */
internal class SweepRecords(
    private val store: IEventStore,
    /** Whose records: the monitor's own key. */
    private val self: String,
    /** The wall clock on each page of the walk. */
    private val readDeadlineMs: Long,
) {
    /** One sweep's [OwnRecords], walked on first use. */
    private class Sweep {
        /** Where the walk runs, so no reader's cancellation or deadline is the walk's; cancelled at [end]. */
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)

        /** The one walk under way or done, installed by the first reader; cleared again if it fails. */
        val walk = AtomicReference<Deferred<OwnRecords>?>(null)

        /** The walk's records once it has answered. */
        @Volatile
        var records: OwnRecords? = null

        /** Walks that failed; at [SWEEP_WALKS] the sweep stops walking and its reads go to the store. */
        val failed = AtomicInteger()

        /** Urls an edit settled before [records] was set: a walk under way may have read them before the edit landed. */
        val settledEarly: MutableSet<String> = ConcurrentHashMap.newKeySet()
    }

    @Volatile
    private var sweep: Sweep? = null

    /**
     * Serve the reads of our own records from one paged walk, taken on the first read, until [end].
     * Called around one sweep, or the boot retirement before any sweep, so nothing else writes our records meanwhile.
     */
    fun begin() = replace(Sweep())

    /**
     * [begin] over a walk of our records the caller already took, so the sweep takes none of its own.
     * A url [walked] lacks costs its edit one `#d` read, never its other tags.
     */
    fun begin(walked: Collection<Event>) {
        val byD = ConcurrentHashMap<String, Event>()
        for (event in walked) if (event.pubKey == self) byD.takeNewest(event)
        val own = OwnRecords(byD)
        replace(
            Sweep().also {
                it.records = own
                it.walk.set(CompletableDeferred(own))
            },
        )
    }

    fun end() = replace(null)

    private fun replace(next: Sweep?) {
        val ended = sweep
        sweep = next
        ended?.scope?.cancel()
    }

    /**
     * The sweep's records, walked now if this is the first read; null outside a sweep, or once its walks
     * have failed [SWEEP_WALKS] times. Every reader awaits the one walk under its own deadline; a failed
     * walk fails its waiters, and the next read walks again.
     */
    suspend fun records(): OwnRecords? {
        val s = sweep ?: return null
        s.records?.let { return it }
        if (s.failed.get() >= SWEEP_WALKS) return null
        val walk = s.walk.get() ?: startWalk(s)
        try {
            return walk.await()
        } catch (e: Exception) {
            // Our own cancellation ends the read and leaves the walk running; the walk's failure is not kept.
            currentCoroutineContext().ensureActive()
            if (s.walk.compareAndSet(walk, null)) s.failed.incrementAndGet()
            if (e is CancellationException) throw IllegalStateException("the sweep's walk was cancelled", e)
            throw e
        }
    }

    /** Installs a walk in [s]'s own scope, or returns the one another reader installed first. */
    private suspend fun startWalk(s: Sweep): Deferred<OwnRecords> {
        // The reader's store-call book, so the walk's pages are booked where a reader's own read would be.
        val calls = currentCoroutineContext()[StoreCalls] ?: EmptyCoroutineContext
        while (true) {
            s.walk.get()?.let { return it }
            val mine = s.scope.async(calls, start = CoroutineStart.LAZY) { walkOwn().also { install(s, it) } }
            if (s.walk.compareAndSet(null, mine)) return mine.also { it.start() }
            mine.cancel()
        }
    }

    private suspend fun walkOwn(): OwnRecords {
        val byD = ConcurrentHashMap<String, Event>()
        RelayDiscovery.scan(
            store,
            Filter(kinds = listOf(RelayDiscoveryEvent.KIND), authors = listOf(self)),
            RelayVerdictRecord.RECORD_PAGE,
            caller = StoreCalls.CALLER_MONITOR_VERDICTS,
            pageDeadlineMs = readDeadlineMs,
            logPrefix = RelayVerdictRecord.MONITOR_LOG,
        ) { event -> byD.takeNewest(event) }
        return OwnRecords(byD)
    }

    /**
     * Makes [own] the sweep's records, every url settled while it was walked read afresh. Set before the
     * early urls are read, so an edit settling meanwhile is caught here or finds [Sweep.records] set.
     */
    private fun install(
        s: Sweep,
        own: OwnRecords,
    ) {
        s.records = own
        own.unknown += s.settledEarly
    }

    /** What an edit of [url] did to the sweep's records: its signed record, or null when the store may not hold it. */
    fun settled(
        url: NormalizedRelayUrl,
        event: Event?,
    ) {
        val s = sweep ?: return
        // Before [records] is read, so a walk installing meanwhile still sees it: see [install].
        if (s.records == null) s.settledEarly += url.url
        val own = s.records ?: return
        if (event == null) {
            own.unknown += url.url
        } else {
            own.byD[url.url] = event
            own.unknown -= url.url
        }
    }

    private companion object {
        /** Walks one sweep tries before its reads go to the store: the first, and one retry. */
        const val SWEEP_WALKS = 2
    }
}

/**
 * Our own records as one paged walk read them, with every edit since folded in: what a sweep reads
 * in place of the store. A url whose edit failed is [unknown], since the store may or may not hold it.
 */
internal class OwnRecords(
    /** Raw `d` value -> our newest record for it. */
    val byD: ConcurrentHashMap<String, Event>,
) {
    val unknown: MutableSet<String> = ConcurrentHashMap.newKeySet()

    /** Urls a `#d` read since the walk found no record of ours for: absent from the walk, and from the store too. */
    val absent: MutableSet<String> = ConcurrentHashMap.newKeySet()

    /**
     * Of [subjects] (null for all), the ones to read afresh, and the records held for the rest. A subject the
     * walk did not see is read afresh too: a record superseded between the walk's pages is in neither.
     */
    fun split(subjects: Collection<String>?): Pair<List<String>, List<Event>> {
        val asked = ArrayList<String>()
        val held = ArrayList<Event>()
        if (subjects == null) {
            asked += unknown
            for ((d, event) in byD) if (d !in unknown) held += event
        } else {
            for (d in subjects) {
                if (d in unknown) {
                    asked += d
                } else {
                    val event = byD[d]
                    if (event != null) {
                        held += event
                    } else if (d !in absent) {
                        asked += d
                    }
                }
            }
        }
        return asked to held
    }

    /**
     * Folds a `#d` read of [asked] in, so the sweep's later reads of them are served from it. A url an
     * edit failed on stays unknown; one an edit landed on keeps the newer record, ours being stamped strictly newer.
     */
    fun learn(
        asked: List<String>,
        pages: List<Collection<Event>>,
    ) {
        val found = HashSet<String>()
        for (page in pages) {
            for (event in page) {
                val d = VerdictCodec.subjectOf(event) ?: continue
                found += d
                byD.takeNewest(event)
            }
        }
        for (d in asked) if (d !in found) absent += d
    }
}

/** Holds [event] under its `d` if it is the newest seen there, as a `#d` read of one url takes it. */
private fun ConcurrentHashMap<String, Event>.takeNewest(event: Event) {
    val d = VerdictCodec.subjectOf(event) ?: return
    merge(d, event) { held, next -> if (next.createdAt > held.createdAt) next else held }
}
