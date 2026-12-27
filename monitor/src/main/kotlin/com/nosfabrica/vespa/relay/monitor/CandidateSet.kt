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

import com.nosfabrica.vespa.relay.config.RelayDiscoveryConfig
import com.nosfabrica.vespa.relay.config.RelayExcludes
import com.nosfabrica.vespa.relay.fold.ServerIndex
import com.nosfabrica.vespa.relay.peers.RelayDiscovery
import com.nosfabrica.vespa.relay.peers.RelayVerdictRecord
import com.nosfabrica.vespa.relay.peers.TorTransport
import com.nosfabrica.vespa.relay.progress.Processors
import com.nosfabrica.vespa.relay.util.OurRelay
import com.nosfabrica.vespa.relay.util.nowSeconds
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope

/**
 * Every url the monitor measures, derived from the store when a pass runs rather than taken from
 * a cache. The corpus is the union of what [sources] name and what this monitor already holds
 * records about; [sources] is the monitor's own declaration, never a stream's. Touched only on the
 * monitor's scheduler, except [lastDerivation], which the status page reads.
 */
internal class CandidateSet(
    private val store: IEventStore,
    /** The relay lists to scan, from `RouterConfig.monitorSources`. Null measures nothing. */
    private val sources: RelayDiscoveryConfig?,
    private val probe: ReachabilityProbe,
    /** Whose `dead` verdicts may hold a url out; never unscoped, because a hold-out forecloses. */
    private val monitorAuthors: List<String>,
    /** This monitor's own signing identity; the scope of [ownRecords]. */
    private val self: String?,
    private val tor: TorTransport?,
    /** Where this derivation reports. Null in a test asserting the numbers rather than the row. */
    override val progress: Processors.Handle? = null,
    /** Of these urls, the ones holding a fitness grade younger than a sweep; the fast lane skips them. */
    private val recentlyGraded: suspend (Collection<NormalizedRelayUrl>) -> Set<NormalizedRelayUrl> = { emptySet() },
    /** Of these urls, the ones a dial within the last sweep got no grade from; the fast lane skips them too. */
    private val leftToSweep: (Collection<NormalizedRelayUrl>) -> Set<NormalizedRelayUrl> = { emptySet() },
    /** Our own records stamped at or after a second; the monitor's record serves them off the sweep's walk. */
    private val ownRecordsSince: suspend (Long) -> List<Event> = { since ->
        if (self == null) emptyList() else RelayVerdictRecord.ownRecordsIn(store, self, since)
    },
    /** Other urls that reach this relay (`RELAY_ALIASES`), never measured, like the store's own. */
    aliases: Set<NormalizedRelayUrl> = emptySet(),
) : AliasMonitor.CandidateSource {
    /** This relay under every name it answers at, matched by host: no verdict is ever ours to sign about it. */
    private val ourselves = OurRelay(setOfNotNull(store.relay) + aliases)

    /** What the last derivation started from and dropped; null until one has run. */
    @Volatile
    var lastDerivation: Derivation? = null
        private set

    /** The last sweep's candidate set and what the fast lane has handed over since; empty until a sweep derives. */
    var known: ServerIndex = ServerIndex.EMPTY
        private set

    override var listsReadFromSec: Long? = null
        private set

    /**
     * One derivation's arithmetic: `sourced = excluded + heldOutDead + candidates`, with
     * [recordedOnly] beside it.
     */
    data class Derivation(
        /** Every url the relay lists yielded, before anything was dropped. */
        val sourced: Int = 0,
        /** Dropped by an operator's instruction: a stream's `exclude` list, or this relay's own url. */
        val excluded: Int = 0,
        /** Dropped by a current `dead` verdict of ours. */
        val heldOutDead: Int = 0,
        /** Urls this monitor holds a record about that no relay list named this round; outside [sourced]. */
        val recordedOnly: Int = 0,
        /** What the relay lists named the round before, or null on a process's first round. */
        val sourcedLastRound: Int? = null,
        /** What was left for the passes; every number on the pass rows is a share of it. */
        val candidates: Int = 0,
    )

    /**
     * One row's share of the last derivation, read once so a sweep publishing meanwhile cannot tear
     * `sourced = excluded + heldOutDead + candidates`. Nothing before the first: zeros would read as a measurement.
     */
    fun counts(withCandidates: Boolean): List<Processors.Count> {
        val d = lastDerivation ?: return emptyList()
        return listOfNotNull(
            Processors.Count("sourced", d.sourced.toLong()),
            Processors.Count("excluded", d.excluded.toLong()),
            Processors.Count("heldOutDead", d.heldOutDead.toLong()),
            Processors.Count("candidates", d.candidates.toLong()).takeIf { withCandidates },
            Processors.Count("recordedOnly", d.recordedOnly.toLong()),
        )
    }

    /** The author-scoped dead set, read from our own `dead` verdicts; [among] null reads the whole hold-out. */
    private suspend fun ownDead(among: Collection<NormalizedRelayUrl>? = null): Set<NormalizedRelayUrl> =
        RelayDiscovery.undialable(
            store,
            monitorAuthors = monitorAuthors,
            maxAgeSeconds = DEAD_TTL_SECONDS,
            allowOnion = tor != null,
            among = among,
        )

    /** Every url one of our own records is about, on the verdict TTL. */
    private suspend fun ownRecords(): Set<NormalizedRelayUrl> = RelayDiscovery.recordedIn(ownRecordsSince(nowSeconds() - RelayVerdictRecord.DEFAULT_TTL_SECONDS), allowOnion = tor != null)

    /**
     * The sweep's candidate set. Urls a signed record calls dead are held out here rather than
     * declined in [reach], where the fold would report them as declined by our own transport.
     */
    override suspend fun candidates(): List<NormalizedRelayUrl> {
        // One unit per configured source.
        progress?.measuring(sources?.sources?.size ?: 0, Processors.UNIT_SOURCE)
        val all = LinkedHashSet<NormalizedRelayUrl>()
        val excluded = LinkedHashSet<NormalizedRelayUrl>()
        var readingFromSec = 0L
        // Three independent reads at once. A failed dead-set read fails the derivation before the lists'
        // clock moves; a failed walk of our records, after it.
        val (dead, read, recorded) =
            coroutineScope {
                val dead = async { attempt { ownDead() } }
                val lists =
                    async {
                        readingFromSec = nowSeconds()
                        // Only the sweep ticks the position; the fast lane runs the same `derive` and must not move it.
                        derive("alias source", { it }, onSource = { progress?.attempted() }) { url, kept ->
                            if (kept) all += url else excluded += url
                        }
                    }
                val recorded = async { attempt { ownRecords() } }
                Triple(dead.await(), lists.await(), recorded.await())
            }
        val held = dead.getOrThrow()
        if (read) listsReadFromSec = readingFromSec
        // The two sets cannot overlap: one `exclude` covers the whole monitor now, so whether a
        // url is kept is a function of the url, however many sources found it.
        val ours = recorded.getOrThrow()
        // A record about this relay predates its name joining [ourselves]; measuring it again would renew it forever.
        val recordedOnly = ours.filterNot { it in all || it in excluded || it in ourselves }
        val known = all + recordedOnly
        val live = known.filterNot { it in held }
        lastDerivation =
            Derivation(
                sourced = all.size + excluded.size,
                excluded = excluded.size,
                heldOutDead = known.size - live.size,
                recordedOnly = recordedOnly.size,
                candidates = live.size,
                sourcedLastRound = lastSourced,
            )
        this.known = ServerIndex(live.toHashSet())
        // A read that failed or collapsed is a fault in the read, not a new baseline. A collapse is
        // said each round it holds; nothing is retried.
        val previous = lastSourced
        val shrunk = previous != null && previous >= SHRINK_FLOOR && all.size < previous * SHRINK_SHARE
        if (shrunk) {
            System.err.println(
                "monitor: alias source DERIVED ${all.size} url(s) WHERE THE LAST ROUND DERIVED $previous — " +
                    "a drop of ${(100 - 100 * all.size / previous)}%. The relay lists in the store do not change that " +
                    "fast; suspect the read (a loading content node, a degraded search) before believing the network. " +
                    "The passes still walk ${live.size} url(s), because the corpus is our own records too.",
            )
        }
        if (read && !shrunk) lastSourced = all.size
        System.err.println(
            "monitor: alias source derived ${live.size} url(s) across ${sources?.sources?.size ?: 0} declared source(s)" +
                "; ${all.size} named by a relay list this round" +
                (if (known.size > live.size) "; ${known.size - live.size} held out as known dead" else "") +
                (
                    recordedOnly.size
                        .takeIf { it > 0 }
                        ?.let { "; $it more from our own records that nothing named this round" }
                        .orEmpty()
                ),
        )
        return live
    }

    /** [read]'s value or its failure, a cancellation excepted. */
    private suspend fun <T> attempt(read: suspend () -> T): Result<T> =
        try {
            Result.success(read())
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            Result.failure(e)
        }

    /** What the last round's relay lists named; null until a round has run. */
    private var lastSourced: Int? = null

    /**
     * One walk over every derivation, [bound] applied to each config first; false when the store
     * could not be read, which is logged. `kept` applies the exclude list and the self check here.
     */
    private suspend fun derive(
        what: String,
        bound: (RelayDiscoveryConfig) -> RelayDiscoveryConfig,
        onSource: () -> Unit = {},
        onUrl: (NormalizedRelayUrl, kept: Boolean) -> Unit,
    ): Boolean {
        val discovery = sources ?: return true
        // Topped up after a throw: a source we could not read is still behind us.
        var ticked = 0
        val found =
            try {
                RelayDiscovery.discover(
                    store,
                    bound(discovery).copy(exclude = RelayExcludes.NONE),
                    allowOnion = tor != null,
                    onSource = {
                        ticked++
                        onSource()
                    },
                    logPrefix = "monitor",
                )
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                System.err.println("monitor: $what could not derive the monitor's sources: ${e.message}")
                null
            }
        repeat(discovery.sources.size - ticked) { onSource() }
        found?.forEach { onUrl(it.url, it.url !in discovery.exclude && it.url !in ourselves) }
        return found != null
    }

    /**
     * The fast lane's derivation: the same sources, bounded to relay-list events created at or after
     * [since] and no later than now: one dated ahead would be new at every look until its date came. Throws when the lists could not be read, so the lane looks at the window again.
     */
    override suspend fun candidatesSince(since: Long): List<NormalizedRelayUrl> {
        val fresh = LinkedHashSet<NormalizedRelayUrl>()
        val now = nowSeconds()
        val read =
            derive("fast lane", { discovery ->
                discovery.copy(sources = discovery.sources.map { it.copy(filter = it.filter.copy(since = since, until = minOf(now, it.filter.until ?: now))) })
            }) { url, kept -> if (kept) fresh += url }
        check(read) { "the relay lists could not be read" }
        // Derive first, then ask the hold-out about what was found; most ticks find nothing.
        if (fresh.isEmpty()) return emptyList()
        val dead = ownDead(among = fresh)
        val live = fresh.filterNot { it in dead }
        // A hub named in nearly every list is not new; the sweep re-grades it on its own period.
        val graded =
            try {
                recentlyGraded(live)
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                emptySet()
            }
        // A relay that just asked us to come back later, or said nothing at all, is not dialled again by the next tick.
        val waiting = leftToSweep(live)
        val handed = live.filterNot { it in graded || it in waiting }
        // Known from now on, so the roster elects a server's stand-in among the urls fitness may grade.
        if (handed.isNotEmpty()) known += handed
        return handed
    }

    /** Whether this process can reach that url at all, and whose side a refusal is on: transport, not policy. */
    suspend fun reach(url: NormalizedRelayUrl): Reach = probe.reach(url)

    companion object {
        const val DEAD_TTL_SECONDS = RelayVerdictRecord.DEAD_TTL_SECONDS

        /** Of [urls], those [record] holds a current fitness grade for, measured at or after [floor]. */
        internal suspend fun gradedSince(
            record: RelayVerdictRecord,
            urls: Collection<NormalizedRelayUrl>,
            floor: Long,
        ): Set<NormalizedRelayUrl> = record.fitnessGrades(urls).filterValues { (it.measuredAt ?: Long.MIN_VALUE) >= floor }.keys

        /** How far a derivation may fall against the round before without being called out. */
        const val SHRINK_SHARE = 0.5

        /** The size below which the shrink comparison is not made. */
        const val SHRINK_FLOOR = 100
    }
}
