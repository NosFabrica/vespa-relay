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

import com.nosfabrica.vespa.relay.config.DeleteMissing
import com.nosfabrica.vespa.relay.config.RelayDiscoveryConfig
import com.nosfabrica.vespa.relay.config.RelayExcludes
import com.nosfabrica.vespa.relay.config.RelaySource
import com.nosfabrica.vespa.relay.config.SyncStream
import com.nosfabrica.vespa.relay.peers.DiscoveredRelay
import com.nosfabrica.vespa.relay.peers.RelayDiscovery
import com.nosfabrica.vespa.relay.peers.RelayVerdictRecord
import com.nosfabrica.vespa.relay.peers.TorTransport
import com.nosfabrica.vespa.relay.util.OurRelay
import com.nosfabrica.vespa.relay.util.nowSeconds
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import kotlinx.coroutines.CancellationException
import java.util.concurrent.ConcurrentHashMap

/** Where the pool's roster comes from: [RosterBuilder], or a fixed roster in a test. */
internal fun interface RosterSource {
    suspend fun rebuild(): RosterBuilder.Roster
}

/**
 * What the pool should be syncing: one [rebuild] reads every stream's sources out of the
 * store, intersects them with the stream's gate, and answers url → stream → asks. Store reads
 * only, never a socket.
 */
internal class RosterBuilder(
    private val store: IEventStore,
    /** The visit-mode streams, every one carrying at least one relaySource. */
    private val streams: List<SyncStream>,
    private val bands: SyncBands,
    /** The duplicate-url fold, read-only: url → the survivor standing in for it. */
    private val foldedAway: suspend (List<NormalizedRelayUrl>) -> Map<NormalizedRelayUrl, NormalizedRelayUrl> = { emptyMap() },
    /** Urls a static subscription holds; their bands are never dropped. */
    private val keepBands: Set<NormalizedRelayUrl> = emptySet(),
    private val tor: TorTransport? = null,
    /**
     * What our own monitor stands behind, per url: the NIP-77 answer each ask paces on, and which
     * urls it has measured at all. Empty (every ask keeps trying) for probes and unsigned routers.
     */
    private val verdicts: suspend (List<NormalizedRelayUrl>) -> RelayVerdictRecord.Verdicts = { RelayVerdictRecord.Verdicts() },
    /**
     * Whether this deployment measures anything at all: it signs verdicts and its `monitor { }`
     * block names a source. False makes [Roster.measured] meaningless rather than empty — a
     * router that runs no monitor is not a router whose every relay is ungraded.
     */
    private val watching: Boolean = false,
    /**
     * One rebuild's reads of the verdicts, so every stream's fold and the roster's own verdicts come off
     * one load. Null reads through [foldedAway] and [verdicts] call by call.
     */
    private val reads: (() -> VerdictReads)? = null,
    /** Other urls that reach this relay (`RELAY_ALIASES`), never asked, like the store's own: it is not mirrored into itself. */
    aliases: Set<NormalizedRelayUrl> = emptySet(),
    /** The streams whose own `urls` named this relay before it was taken out of them. */
    private val pinnedHere: Set<String> = emptySet(),
    private val clock: () -> Long = ::nowSeconds,
) : RosterSource {
    /** This relay under every name it answers at, matched by host; no stream dials any of them. */
    private val ourselves = OurRelay(setOfNotNull(store.relay) + aliases)

    /** The one name this relay is counted under as an author's sibling, so two of its names are not two relays. */
    private val here = ourselves.urls.firstOrNull()

    /** What one rebuild reads the verdicts through. */
    interface VerdictReads {
        /** Read [urls] in one go, ahead of the calls below; never throws, a failure is met again by them. */
        suspend fun prefetch(urls: List<NormalizedRelayUrl>)

        suspend fun foldedAway(urls: List<NormalizedRelayUrl>): Map<NormalizedRelayUrl, NormalizedRelayUrl>

        suspend fun verdicts(urls: List<NormalizedRelayUrl>): RelayVerdictRecord.Verdicts
    }

    /** This rebuild's reads: [reads]', or the per-call lambdas with nothing to prefetch. */
    private fun newReads(): VerdictReads =
        reads?.invoke() ?: object : VerdictReads {
            override suspend fun prefetch(urls: List<NormalizedRelayUrl>) = Unit

            override suspend fun foldedAway(urls: List<NormalizedRelayUrl>) = this@RosterBuilder.foldedAway(urls)

            override suspend fun verdicts(urls: List<NormalizedRelayUrl>) = this@RosterBuilder.verdicts(urls)
        }

    /** One unit of work against one relay: the stream asking and the exact filter. Bands, audits and tails key on it. */
    internal data class Ask(
        val stream: SyncStream,
        val filter: Filter,
    )

    /** What one stream asks of one relay, and the identity of that ask set. */
    internal class UnitAsks(
        val asks: List<Ask>,
        /** Each ask's filter as JSON, for change detection across rebuilds; [Filter] compares by reference. */
        val identity: Set<String>,
    ) {
        /** The asks binding each author; built on the first tail event, once per roster generation. */
        @PublishedApi internal val byAuthor: Map<String, List<Ask>> by lazy {
            val out = HashMap<String, MutableList<Ask>>()
            for (ask in asks) {
                ask.filter.authors
                    ?.distinct()
                    ?.forEach { out.getOrPut(it) { ArrayList(1) } += ask }
            }
            out
        }

        @PublishedApi internal val unbound: List<Ask> by lazy { asks.filter { it.filter.authors.isNullOrEmpty() } }

        /**
         * Visits the asks an event by [pubKey] could match: those naming it, then those naming no
         * author. Every other ask's `authors` excludes the event. Allocates nothing per call.
         */
        inline fun forEachCandidate(
            pubKey: String,
            action: (Ask) -> Unit,
        ) {
            val bound = byAuthor[pubKey]
            if (bound != null) for (i in bound.indices) action(bound[i])
            val free = unbound
            for (i in free.indices) action(free[i])
        }
    }

    /** One rebuild's whole answer. */
    internal class Roster(
        /** url → stream → that unit's asks. */
        val asks: Map<NormalizedRelayUrl, Map<String, UnitAsks>>,
        /**
         * Per retracting stream: authors its sources and urls name at more than one relay, gated out or not.
         * The retraction audit never judges their asks.
         */
        val sharedAuthors: Map<String, Set<String>>,
        /** url → whether the monitor measured it answering a NEG-OPEN; absent where unmeasured. */
        val speaksNegentropy: Map<NormalizedRelayUrl, Boolean> = emptyMap(),
        /**
         * The urls here our monitor holds any record about, whatever its label: membership, not
         * freshness, so a re-measure that empties the labels for a pass does not read as drift.
         */
        val measured: Set<NormalizedRelayUrl> = emptySet(),
        /** Whether [measured] means anything; false on a deployment that measures nothing on purpose. */
        val watching: Boolean = false,
        /**
         * Stream name → the urls it names in its own `urls`. No verdict is owed for one, but only
         * on the stream that pins it: another stream discovering the same url is still owed one.
         */
        val declared: Map<String, Set<NormalizedRelayUrl>> = emptyMap(),
    ) {
        /**
         * Whether a verdict of ours stands behind [url] on [stream], or none was ever owed: a
         * router that measures nothing, one that holds no record at all, or a url the stream pins.
         */
        fun watches(
            url: NormalizedRelayUrl,
            stream: String,
        ): Boolean = !watching || measured.isEmpty() || url in declared[stream].orEmpty() || url in measured
    }

    /** One source's discovery, held for its own `refreshSeconds`. */
    private class ScannedList(
        val expiresAtMs: Long,
        val relays: List<DiscoveredRelay>,
    )

    private val scans = ConcurrentHashMap<String, ScannedList>()

    /** The relays named for each author of a retracting stream, and when each last was. In memory: a restart starts it over. */
    private val namedAt = HashMap<String, MutableMap<String, MutableMap<NormalizedRelayUrl, Long>>>()

    override suspend fun rebuild(): Roster {
        val reads = newReads()
        // Every url any stream's fold or this roster asks about, read once; the fold's survivors outside it are read as they come.
        val named = LinkedHashSet<NormalizedRelayUrl>()
        for (stream in streams) {
            named += stream.urls
            stream.discovery?.let { discovery -> cached(stream.name, "source", discovery.sources, discovery).mapNotNullTo(named) { r -> r.url.takeIf { it !in ourselves } } }
        }
        // This relay's own names too: the fold below needs them present to fold anything onto us.
        if (streams.any { it.discovery != null }) named += ourselves.urls
        reads.prefetch(named.toList())
        // Two halves, sealed into [UnitAsks] at the end: the identity dedups `want()` while it grows.
        val asksByUrl = HashMap<NormalizedRelayUrl, HashMap<String, MutableList<Ask>>>()
        val wantsByUrl = HashMap<NormalizedRelayUrl, HashMap<String, MutableSet<String>>>()

        fun want(
            url: NormalizedRelayUrl,
            ask: Ask,
        ) {
            val mine = wantsByUrl.getOrPut(url) { HashMap() }.getOrPut(ask.stream.name) { LinkedHashSet() }
            if (mine.add(ask.filter.toJson())) {
                asksByUrl.getOrPut(url) { HashMap() }.getOrPut(ask.stream.name) { mutableListOf() } += ask
            }
        }
        val nowSec = clock()
        val shared = HashMap<String, Set<String>>()
        for (stream in streams) {
            // Declared urls skip discovery, the gate and the fold.
            for (url in stream.urls) {
                for (filter in asksOf(stream.filter, DiscoveredRelay(url))) want(url, Ask(stream, filter))
            }
            val everywhere = stream.discovery?.let { discovered(stream, it, reads) }.orEmpty()
            if (stream.deleteMissing != DeleteMissing.OFF) shared[stream.name] = sharedAuthors(stream, everywhere, nowSec)
            val discovery = stream.discovery ?: continue
            // Never this relay, which is counted above and asked nothing.
            for (relay in permitted(stream, discovery, everywhere.filter { it.url !in ourselves })) {
                for (filter in asksOf(stream.filter, relay)) want(relay.url, Ask(stream, filter))
            }
        }
        val standing =
            try {
                reads.verdicts(asksByUrl.keys.toList())
            } catch (e: CancellationException) {
                // A rebuild cancelled at shutdown is not a store that could not answer.
                throw e
            } catch (e: Exception) {
                // An unread verdict is unmeasured, so every ask keeps trying. `measured` stays
                // empty with it, which reads as "not watched" rather than inventing coverage.
                System.err.println("router: could not read the NIP-77 verdicts (${e.message?.take(120)}) — audits will try every relay this rebuild")
                RelayVerdictRecord.Verdicts()
            }
        val units =
            asksByUrl.mapValues { (url, byStream) ->
                byStream.mapValues { (stream, asks) -> UnitAsks(asks, wantsByUrl[url]?.get(stream).orEmpty()) }
            }
        return Roster(
            asks = units,
            sharedAuthors = shared,
            speaksNegentropy = standing.speaksNegentropy,
            measured = standing.recorded,
            watching = watching,
            declared = streams.filter { it.urls.isNotEmpty() }.associate { it.name to it.urls.toSet() },
        )
    }

    /**
     * The authors [stream]'s urls and [found], its discovery before the gate, name at more than one relay. This relay
     * counts as one: what was published here directly is not another's to retract. A relay the gate holds out may
     * still serve what a sibling dropped, and one a source stops naming counts for [NAMED_FOR_SECONDS] more, since a
     * short store read looks the same as a list that was edited.
     */
    private fun sharedAuthors(
        stream: SyncStream,
        found: List<DiscoveredRelay>,
        nowSec: Long,
    ): Set<String> {
        val byAuthor = namedAt.getOrPut(stream.name) { HashMap() }
        val declared = stream.urls + listOfNotNull(here.takeIf { stream.name in pinnedHere })
        for (relay in declared.map { DiscoveredRelay(it) } + found) {
            for (author in relay.bindings["authors"] ?: stream.filter.authors.orEmpty()) {
                byAuthor.getOrPut(author) { HashMap() }[relay.url] = nowSec
            }
        }
        byAuthor.values.removeIf { urls ->
            urls.values.removeIf { nowSec - it >= NAMED_FOR_SECONDS }
            urls.isEmpty()
        }
        return byAuthor.filterValues { it.size > 1 }.keys.toSet()
    }

    /** One stream's diallable relays: what its sources [found], intersected with what its `gatedBy` vouches for. */
    private suspend fun permitted(
        stream: SyncStream,
        discovery: RelayDiscoveryConfig,
        found: List<DiscoveredRelay>,
    ): List<DiscoveredRelay> {
        if (discovery.gatedBy.isEmpty()) return found
        // Cached on the same per-source clock the sources use.
        val vouched = cached(stream.name, "gate", discovery.gatedBy, discovery).mapTo(HashSet()) { it.url }
        val kept = found.filter { it.url in vouched }
        if (kept.size != found.size) {
            System.err.println(
                "router: ${stream.name} — ${found.size - kept.size} of ${found.size} discovered relay(s) held out " +
                    "by `gatedBy`; an ungated url waits like any new relay, for the monitor's fast lane and its " +
                    "first verdict",
            )
        }
        return kept
    }

    /**
     * A stream's discovery, cached per source for that source's own `refreshSeconds`, with the fold
     * applied: a folded url's bindings move onto the url standing in for it, which the gate then judges.
     * This relay is in the answer, under [here] alone, for [sharedAuthors] to count; the caller never asks it.
     */
    private suspend fun discovered(
        stream: SyncStream,
        discovery: RelayDiscoveryConfig,
        reads: VerdictReads,
    ): List<DiscoveredRelay> {
        val perSource = cached(stream.name, "source", discovery.sources, discovery)
        // Over the whole discovered universe: `dropFolded` diffs against last time, and a missing url un-hides.
        val (ours, all) = perSource.partition { it.url in ourselves }
        // This relay's own names ride along: the fold re-keys a url only onto a survivor among its
        // candidates, and without them nothing folds onto us.
        val named = all.map { it.url }.distinct()
        val fold = if (named.isEmpty()) emptyMap() else reads.foldedAway(named + ourselves.urls.filterNot { it in named }).filterKeys { it !in ourselves }
        // A url measured as the same server as this relay IS this relay, under a name the roster does not
        // know: counted as us, never kept under its own name, or it would mirror us into ourselves.
        val isUs = fold.filterValues { it in ourselves }.keys
        // Never onto a url this stream forbids: the survivor may come from the monitor's set, not ours.
        val folded = fold.filterValues { it !in discovery.exclude && it !in ourselves }
        bands.dropFolded(stream.name, folded.keys + isUs, keep = keepBands)
        // Entry by entry, never merged: two sources naming one url are two sets of asks, and stay so.
        return (all + ours).map { relay ->
            val under = if (relay.url in isUs || relay.url in ourselves) here else folded[relay.url]
            under?.let { DiscoveredRelay(it, relay.bindings) } ?: relay
        }
    }

    /** [sources] read out of the store, each held for its own `refreshSeconds`; [what] keeps a gate's cache apart. */
    private suspend fun cached(
        streamName: String,
        what: String,
        sources: List<RelaySource>,
        discovery: RelayDiscoveryConfig,
    ): List<DiscoveredRelay> {
        val nowMs = clock() * 1000
        return sources.flatMapIndexed { index, source ->
            val key = "$streamName#$what$index"
            scans[key]?.takeIf { it.expiresAtMs > nowMs }?.relays ?: run {
                val relays = urlsFound(listOf(source), discovery)
                val ttl = source.refreshSeconds ?: discovery.refreshSeconds
                // An empty result is held only briefly: the next ingested event ends "no lists yet".
                val holdMs = if (relays.all { it.url in ourselves }) VisitPool.EMPTY_ROSTER_RETRY_MS else ttl * 1000L
                scans[key] = ScannedList(nowMs + holdMs, relays)
                relays
            }
        }
    }

    /** Every relay [sources] name, unioned, with the stream's excludes dropped. This relay is kept even when excluded, to be counted. */
    private suspend fun urlsFound(
        sources: List<RelaySource>,
        discovery: RelayDiscoveryConfig,
    ): List<DiscoveredRelay> =
        RelayDiscovery
            .discover(
                store,
                discovery.copy(sources = sources, gatedBy = emptyList(), exclude = RelayExcludes.NONE),
                allowOnion = tor != null,
            ).filter { it.url in ourselves || it.url !in discovery.exclude }

    companion object {
        /** How long a relay no source names any more still counts as an author's sibling: two of the shipped daily audits. */
        internal const val NAMED_FOR_SECONDS = 2 * 86_400L

        /**
         * The ask filters one discovered relay contributes: one per bound author, so a new
         * provider naming the relay is a new band beside the old ones rather than an
         * invalidation. Sorted, since a band is keyed on the filter's serialised form.
         */
        internal fun asksOf(
            base: Filter,
            discovered: DiscoveredRelay,
        ): List<Filter> {
            val authors = discovered.bindings["authors"]
            if (authors.isNullOrEmpty()) return listOf(discovered.narrowed(base))
            return authors.sorted().map { author ->
                DiscoveredRelay(discovered.url, discovered.bindings + ("authors" to setOf(author))).narrowed(base)
            }
        }
    }
}
