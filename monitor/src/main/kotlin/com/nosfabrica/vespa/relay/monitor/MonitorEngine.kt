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

import com.nosfabrica.vespa.relay.config.MonitorConfig
import com.nosfabrica.vespa.relay.config.RelayDiscoveryConfig
import com.nosfabrica.vespa.relay.fold.RelayAliases
import com.nosfabrica.vespa.relay.ingest.StoreWriter
import com.nosfabrica.vespa.relay.peers.PeerClient
import com.nosfabrica.vespa.relay.peers.RelayVerdictRecord
import com.nosfabrica.vespa.relay.peers.Sockets
import com.nosfabrica.vespa.relay.peers.probeIdleMs
import com.nosfabrica.vespa.relay.progress.Processors
import com.nosfabrica.vespa.relay.store.StoreCalls
import com.nosfabrica.vespa.relay.util.BootClock
import com.nosfabrica.vespa.relay.util.OurRelay
import com.nosfabrica.vespa.relay.util.nowSeconds
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.signers.NostrSigner
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.async
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.launch

/**
 * The monitor plane: three passes over one candidate set, on their own clock. The fold decides
 * which urls are one server, consistency which cannot answer twice, and fitness grades what
 * survives and signs the NIP-66 record per url that the mirror's roster selects on.
 */
class MonitorEngine(
    private val store: IEventStore,
    /** `monitor.conf`. */
    private val settings: MonitorConfig,
    /**
     * The relay lists this plane scans, from the monitor's own config. Every url they name becomes
     * a signed public claim, so the set is declared here and never inferred from a stream.
     */
    private val sources: RelayDiscoveryConfig?,
    /** The dial budget a probe starts with, before Tor's own slack. */
    private val connectionTimeoutMs: Long,
    private val peers: PeerClient,
    /** The identity every verdict is signed under. */
    private val signer: NostrSigner,
    /** This plane's own report. */
    private val processors: Processors = Processors(),
    /** The socket refcount the passes share, so one pass never closes a socket another is on. */
    private val sockets: Sockets,
    private val scope: CoroutineScope,
    /** Where a verdict is written; [store] is opened read-only, and is only where it is read back from. */
    private val writer: StoreWriter,
    /** Other urls that reach this relay (`RELAY_ALIASES`): never measured, like the store's own. */
    private val relayAliases: Set<NormalizedRelayUrl> = emptySet(),
    /** How long the first sweep waits after the boot. */
    startupDelayMs: Long = AliasMonitor.DEFAULT_STARTUP_DELAY_MS,
    /** The wall clock on one verdict write, in every pass. */
    publishDeadlineMs: Long = WriteLimits.PUBLISH_DEADLINE_MS,
    /** How often a pass's unwritten verdicts are replayed, for the scheduler and the lines that promise it. */
    private val retryMs: Long = AliasMonitor.DEFAULT_RETRY_MS,
    /** The wait after a sweep that failed, doubled for each in a row. */
    failedRetryMs: Long = AliasMonitor.DEFAULT_FAILED_RETRY_MS,
    /** How many dials the fitness pass judges and writes at a time. */
    sliceDials: Int = FitnessPass.SLICE_DIALS,
) {
    private val client = peers.client
    private val tor = peers.tor

    /** Decided once for the start gate and the `off` rows, so they cannot disagree. */
    private val hasSources = sources != null

    private val sweepMs = settings.sweepSeconds * 1000L

    /** Every pass dials through this one gate, so `dialConcurrency` bounds the plane rather than each pass. */
    private val gate = DialGate.over(settings.dialConcurrency, tor)

    /** The one record every pass and the retirement edit: only one instance can see two edits of a url overlap. */
    private val record = RelayVerdictRecord(store, signer, writer = writer)

    // The rows, in the order the document draws them: [Processors.of] registers in call order.
    private val sourceRow = processors.of(SOURCE_PROCESSOR)
    private val foldRow = processors.of(FOLD_PROCESSOR)
    private val stabilityRow = processors.of(STABILITY_PROCESSOR)
    private val fitnessRow = processors.of(FITNESS_PROCESSOR)

    /** The guard in front of every dial, asked by name before a socket opens. */
    private val reachability =
        ReachabilityProbe(
            tor,
            threads = settings.dialConcurrency,
            // A stranger's list can name a private address: neither dialled nor claimed about, unless the operator named it too.
            resolve = ReachabilityProbe::publicAddresses,
            anywhere = settings.privateRelays,
            reuseMs = minOf(ReachabilityProbe.REUSE_MS, sweepMs),
        )

    /** The three passes' probe: same transport and timeout budget, only the target depth differs. */
    private fun probeOver(target: Int) =
        AliasProbe.over(client, target, retriesTimeouts = { tor?.routes(it) == true }) { url ->
            probeIdleMs(url, tor, connectionTimeoutMs)
        }

    /** What the passes measure. */
    private val world =
        CandidateSet(
            store,
            sources,
            reachability,
            monitorAuthors = deadVerdictSigners(signer.pubKey, sources),
            self = signer.pubKey,
            tor = tor,
            progress = sourceRow,
            recentlyGraded = ::recentlyGraded,
            leftToSweep = ::leftToSweep,
            ownRecordsSince = record::ownRecordsSince,
            aliases = relayAliases,
        )

    /** The duplicate-url fold. One instance for the reader and the prober. */
    private val folding =
        AliasFolding(
            record = record,
            // The idle budget is per url: a `.onion` on the clearnet budget times out mid-circuit.
            probe = probeOver(RelayAliases.DEFAULT_PROBE_TARGET),
            gate = gate,
            progress = foldRow,
            world = { world.known },
            canDial = { foldDials(world.reach(it)) },
            publishDeadlineMs = publishDeadlineMs,
            sockets = sockets,
        )

    /** What the gate waited out, left for the fitness pass behind it. */
    private val silentWalks = SilentWalks()

    /** The stability gate. Its probe is separate from the fold's; they walk to different depths. */
    private val consistencyPass =
        ConsistencyPass(
            consistency = RelayConsistency(),
            record = record,
            probe = probeOver(RelayAliases.DEFAULT_PROBE_TARGET),
            gate = gate,
            progress = stabilityRow,
            world = { world.known },
            canDial = { gateDials(world.reach(it)) },
            publishDeadlineMs = publishDeadlineMs,
            sockets = sockets,
            silentWalks = silentWalks,
        )

    /**
     * The grade the mirror's roster selects on plus the facts a visit reads back. Third in pass order:
     * it turns the fold's and the consistency pass's standing verdicts into refusals without re-dialling.
     */
    private val fitness =
        FitnessPass(
            record = record,
            probe = probeOver(FitnessPass.FITNESS_TARGET),
            negOpen = NegOpen.over(client),
            progress = fitnessRow,
            // The per-url transport, so a `.onion` document is fetched inside the circuit; one per dial the gate admits.
            document = RelayDocument(peers::httpFor, concurrency = gate.permits),
            route = DialRoute(tor, reach = world::reach, tlsCheck = reachability::tls),
            gate = gate,
            world = { world.known },
            limits = WriteLimits(deadlineMs = publishDeadlineMs),
            sweepMs = sweepMs,
            retryMs = retryMs,
            sockets = sockets,
            sliceDials = sliceDials,
            silentWalks = silentWalks,
        )

    private val aliasMonitor =
        AliasMonitor(
            listOf(folding, consistencyPass, fitness),
            scope,
            startupDelayMs = startupDelayMs,
            intervalMs = sweepMs,
            source = world,
            retryEveryMs = retryMs,
            failedRetryMs = failedRetryMs,
            // Stability then fitness, so a first `prime` waits on the stability answer; the fold
            // needs a host's whole group and rides the sweep.
            fastLaneEveryMs = settings.fastLaneSeconds?.times(1000L),
            fastLanePasses = listOf(consistencyPass, fitness),
            redialPasses = listOf(consistencyPass, fitness),
            sweepRecords =
                object : AliasMonitor.SweepRecords {
                    override fun begin() = record.beginSweep()

                    override fun end() = record.endSweep()
                },
        )

    init {
        // The derivation's numbers on every row that shares it, as suppliers rather than copies.
        sourceRow.counts { world.counts(withCandidates = true) }
        foldRow.counts { world.counts(withCandidates = false) }
        stabilityRow.counts { world.counts(withCandidates = false) }
    }

    /** How many candidate urls a current `dead` verdict of ours holds out of the passes. */
    fun heldOutDead(): Int = world.lastDerivation?.heldOutDead ?: 0

    /** This plane's own status document, over its own [Processors]. */
    fun status(
        everySeconds: Long,
        relayUrl: String?,
        storeCalls: StoreCalls? = null,
    ): MonitorStatus = MonitorStatus(processors, everySeconds, relayUrl, storeCalls)

    /** Runs the passes if there is anything for them to work on; returns whether they were started. */
    fun start(): Boolean {
        // Runs with or without sources, off the boot path; the passes wait for it.
        val retired = scope.async { retireOwnStaleVerdicts() }
        if (!hasSources) {
            // Every row, fitness included: one left at `starting` reads as a pass about to run.
            for (row in listOf(sourceRow, foldRow, stabilityRow, fitnessRow)) row.phase(Processors.OFF)
            BootClock.mark("monitor: off (no sources)")
            return false
        }
        System.err.println("monitor: monitor passes gated at ${gate.describe()}")
        // The passes sign on what they read, so they start after the retraction.
        BootClock.mark("monitor: retiring its own stale verdicts before the passes")
        scope.launch {
            try {
                retired.await()
            } catch (e: Exception) {
                // The passes start after a retirement that failed, as after one that did nothing; only shutdown stops them.
                currentCoroutineContext().ensureActive()
                System.err.println("monitor: the boot retirement ended without finishing (${e.javaClass.simpleName}); starting the passes")
            }
            aliasMonitor.start()
            BootClock.mark("monitor: passes started")
        }
        return true
    }

    /** Of [urls], those carrying a fitness grade of ours taken within the last sweep period. */
    private suspend fun recentlyGraded(urls: Collection<NormalizedRelayUrl>): Set<NormalizedRelayUrl> = CandidateSet.gradedSince(record, urls, nowSeconds() - settings.sweepSeconds)

    /** Of [urls], those fitness dialled lately for no grade. */
    private fun leftToSweep(urls: Collection<NormalizedRelayUrl>): Set<NormalizedRelayUrl> = fitness.leftToSweep(urls)

    /**
     * Retires the verdicts this monitor signed that it would no longer sign: stale epochs and
     * legacy `s` grades. A paged walk of the whole graded corpus, so it runs off the boot path.
     */
    private suspend fun retireOwnStaleVerdicts() {
        // On the fitness row, since every pass waits on it and a long one otherwise reads as `starting`;
        // never on a row that is `off`, which this runs beside.
        val row = fitnessRow.takeIf { hasSources }
        row?.phase(Processors.RETIRING)
        try {
            FitnessRetirement.retireStale(store, record, signer.pubKey, row, ourselves = OurRelay(setOfNotNull(store.relay) + relayAliases))
        } catch (e: Exception) {
            // Contained: only this coroutine's own cancellation ends the boot.
            currentCoroutineContext().ensureActive()
            System.err.println("monitor: could not retire stale-epoch verdicts, legacy `s` grades and grades about ourselves: ${e.javaClass.simpleName}: ${e.message}")
        }
        row?.clearMeasuring()
        row?.phase(Processors.STARTING)
    }

    companion object {
        /**
         * Whose `dead` verdicts hold a url out: our key plus every monitor our sources name. A source
         * with no `authors` adds nothing, since an unscoped `dead` would starve a relay out for good.
         */
        fun deadVerdictSigners(
            self: String?,
            sources: RelayDiscoveryConfig?,
        ): List<String> = (listOfNotNull(self) + sources?.sources.orEmpty().flatMap { it.filter.authors.orEmpty() }).distinct()

        /** What the fold dials: a host that took a connect, since it says nothing about one that did not. */
        internal fun foldDials(reach: Reach): Boolean = reach == Reach.REACHABLE

        /** What the stability gate walks: an unanswered host too, since fitness's longer dial may grade it `prime`. */
        internal fun gateDials(reach: Reach): Boolean = reach == Reach.REACHABLE || reach == Reach.UNANSWERED

        /** The published names of the monitor's jobs; a rename changes a chart. */
        const val FOLD_PROCESSOR = "aliasFold"

        const val SOURCE_PROCESSOR = "aliasSource"

        // `consistency`, the word the class, the state and the published tag share.
        const val STABILITY_PROCESSOR = "consistency"

        const val FITNESS_PROCESSOR = "fitness"
    }
}
