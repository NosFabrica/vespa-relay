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
package com.nosfabrica.vespa.relay

import com.nosfabrica.vespa.eventstore.VespaEventStore
import com.nosfabrica.vespa.relay.blocked.LedgerCopy
import com.nosfabrica.vespa.relay.identity.adminPubkeysFromEnv
import com.nosfabrica.vespa.relay.ingest.ParseAudit
import com.nosfabrica.vespa.relay.ingest.dropProbes
import com.nosfabrica.vespa.relay.peers.BlockedIdsPoller
import com.nosfabrica.vespa.relay.peers.RelayWriter
import com.nosfabrica.vespa.relay.peers.refuseAnotherRelayKey
import com.nosfabrica.vespa.relay.pressure.ServingPressure
import com.nosfabrica.vespa.relay.progress.StatusVocabulary
import com.nosfabrica.vespa.relay.pulse.PulseDocument
import com.nosfabrica.vespa.relay.pulse.StoreMetricsLog
import com.nosfabrica.vespa.relay.pulse.StoreTraffic
import com.nosfabrica.vespa.relay.status.AuthorCoverage
import com.nosfabrica.vespa.relay.status.SyncProgress
import com.nosfabrica.vespa.relay.status.SyncStatus
import com.nosfabrica.vespa.relay.store.ReadOnlyStore
import com.nosfabrica.vespa.relay.store.StoreCalls
import com.nosfabrica.vespa.relay.store.awaitWholeCorpus
import com.nosfabrica.vespa.relay.store.gateAlarmMillis
import com.nosfabrica.vespa.relay.store.logStoreGate
import com.nosfabrica.vespa.relay.sync.PressurePoller
import com.nosfabrica.vespa.relay.sync.PulsePageSettings
import com.nosfabrica.vespa.relay.sync.SweepState
import com.nosfabrica.vespa.relay.sync.SyncBands
import com.nosfabrica.vespa.relay.sync.SyncEngine
import com.nosfabrica.vespa.relay.sync.SyncSettings
import com.nosfabrica.vespa.relay.sync.blockedLedgerFromEnv
import com.nosfabrica.vespa.relay.sync.refused.RefusedIds
import com.nosfabrica.vespa.relay.util.BootClock
import com.nosfabrica.vespa.relay.util.BootTask
import com.nosfabrica.vespa.relay.util.OurRelay
import com.nosfabrica.vespa.relay.util.StatusRollup
import com.nosfabrica.vespa.relay.util.cacheDnsBriefly
import com.nosfabrica.vespa.relay.util.exitOnBootFailure
import com.nosfabrica.vespa.relay.util.loadTimeZoneRules
import com.nosfabrica.vespa.relay.util.removedSettingsNote
import com.nosfabrica.vespa.relay.util.shutdownStep
import com.nosfabrica.vespa.relay.util.stopPageStep
import com.nosfabrica.vespa.relay.util.strictChoice
import com.nosfabrica.vespa.relay.util.strictInt
import com.nosfabrica.vespa.relay.util.strictLong
import com.nosfabrica.vespa.relay.web.PulseGuard
import com.nosfabrica.vespa.relay.web.StatsSnapshot
import com.nosfabrica.vespa.relay.web.bundledPage
import com.nosfabrica.vespa.relay.web.pubkeyDocument
import com.nosfabrica.vespa.relay.web.servePulseSite
import com.nosfabrica.vespa.relay.web.serveStatusSite
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.SyncCoverage
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import java.util.concurrent.atomic.AtomicReference
import kotlin.system.exitProcess

/** How long the engine's start waits for a first copy of the relay's ban ledger; reconciles fail until there is one. */
private const val BLOCKED_IDS_WAIT_SECONDS = 60L

/**
 * Run the sync engine as its own process against the Vespa the serving relay uses, so the
 * mirror can be restarted or lost to an OOM without the relay dropping a client. The monitor is
 * a process of its own too (MonitorMain); this one only reads the verdicts it signs. Configured
 * entirely from the environment; `docs/configuration.md` documents every variable.
 */
fun main() {
    cacheDnsBriefly()
    loadTimeZoneRules()
    BootClock.main("sync")
    exitOnBootFailure()
    StatusVocabulary.load()
    val env = System.getenv()

    val settings = SyncSettings.fromEnv(env)
    BootClock.mark("sync: settings read")

    // Beside the boot, and awaited before the writer, the first thing that dials the relay as its
    // key, which is what the check is for. Compose starts the relay with this process, so the
    // answer is the relay's whole boot away, and nothing up to the writer needs it: this process
    // waited it out before opening its store, then bound its pages after both. A refusal still
    // stops the boot the moment it is heard (BootTask).
    val keyChecked =
        BootTask("relay key check") {
            refuseAnotherRelayKey(settings.dial, settings.identity.pubKey, process = "sync") { exitProcess(1) }
            BootClock.mark("sync: the relay's key checked")
        }
    // The pages bind beside the boot too, so a boot that stalls anywhere past here is on them. Until
    // the engine first publishes they answer "not computed yet": the document lives in memory only,
    // rebuilt from what this process holds within one status interval.
    val statusSnapshot = if (settings.statusPort > 0) StatsSnapshot() else null
    env.removedSettingsNote("sync", listOf("SYNC_STATUS_FILE"), "the status page is rebuilt within one interval of boot")?.let(System.err::println)
    // Filled once the engine exists; until then the route answers that the mirror is starting.
    val coverage = AtomicReference<AuthorCoverage?>(null)
    val pageBound = startStatusPage(settings, statusSnapshot, coverage)
    System.err.println("sync: writes go to the relay at ${settings.dial.url}; the store is opened read-only")

    // The relay owns the schema: this process waits for it rather than deploying one.
    val configUrl = ReadOnlyStore.awaitSchema(env, settings.vespaUrl, settings.storeTuning, process = "sync")

    val pulse = PulsePageSettings.fromEnv(env)
    val store =
        ReadOnlyStore.open(
            env,
            settings.vespaUrl,
            settings.relayUrl,
            configUrl,
            settings.storeTuning,
            process = "sync",
            slowQueryThresholdMillis = pulse.slowReadMillis,
        )
    logStoreGate("sync", store, gateAlarmMillis(env), CoroutineScope(Dispatchers.IO + SupervisorJob()))
    // When the counters start; the page states every total as cumulative over this window.
    val storeOpenedAt = System.currentTimeMillis()

    val parseAudit = ParseAudit.installFromEnv(env)

    // From the parsed streams too: a stream may set its own `refetchThePastSeconds`.
    val bands = SyncBands.fromEnv(env, settings.config.streams)

    // The relay read this file to publish the mirror's kinds; the search page asks this process instead.
    env.removedSettingsNote("sync", listOf("SYNC_MANIFEST_FILE"), "the search page asks this process at /coverage/<pubkey>")?.let(System.err::println)

    SyncProgress.refuseRemovedEnv(env)
    val progress = SyncProgress()

    val storeCalls = StoreCalls.fromEnv(env)

    val sweepState = SweepState.fromEnv(env)
    // Nothing walks below a stream's own `since`, nor below the plausible floor without one.
    val refusedFloor =
        settings.config.streams
            .mapNotNull { it.filter.since }
            .fold(SyncCoverage.PLAUSIBLE_FLOOR, ::minOf)
    val refusedIds = RefusedIds.fromEnv(env, refusedFloor)

    val ledgerCopy = settings.blockedIdsUrl?.let { LedgerCopy() }
    val blockedIds = blockedLedgerFromEnv(env, ledgerCopy)
    val pressure = startPressure(env)

    keyChecked.await()
    // Not before the key check, which waits for the relay to be up.
    val blockedIdsPoller = settings.blockedIdsUrl?.let { BlockedIdsPoller(it, blockedIds!!, ledgerCopy!!, settings.identity).start() }
    // Its own scope: the writer outlives the engine's, which is cancelled first at shutdown.
    // One batch per ingest worker at once, all on this socket.
    val writer = RelayWriter(settings.dial, settings.relayUrl, settings.identity, CoroutineScope(Dispatchers.IO + SupervisorJob()), concurrentBatches = settings.config.ingestConcurrency)
    val engine =
        SyncEngine(
            store,
            settings.config,
            audit = parseAudit,
            bands = bands,
            sweepState = sweepState,
            refusedIds = refusedIds,
            signer = settings.identity,
            wireLogMode = env.strictChoice("SYNC_WIRE_LOG", setOf("sent", "full")) ?: "",
            servingPressure = pressure?.signal,
            torSettings = settings.torSettings,
            progress = progress,
            storeCalls = storeCalls,
            dropProbes = store.dropProbes(),
            writer = writer,
            relayAliases = settings.relayAliases,
            blockedIds = blockedIds,
            awaitWritable = { store.awaitWritable() },
        )
    coverage.set(AuthorCoverage(bands, engine::primeUnitsFor, here = OurRelay(setOf(settings.relayUrl) + settings.relayAliases)))
    // Not started yet: the pages get their first documents, and are bound, first, so a boot that
    // stalls in `start()` is exactly the state they exist to show.
    if (settings.statusPort <= 0) {
        System.err.println("router: SYNC_STATUS_PORT=${settings.statusPort} — no status page; what this mirror is doing will be visible only in this log")
    }
    // `engine::primeUnits`, not a copy: the pool rebuilds the roster on the discovery clock.
    val statusRollup = statusSnapshot?.let { startRollup(SyncStatus(bands, sweepState, progress, it, settings.statusEverySeconds, engine::primeUnits), settings.statusEverySeconds) }
    val statusServer = pageBound.await()
    val statusSite = statusRollup?.let { rollup -> statusServer?.let { rollup to it } }
    if (statusSite != null) {
        println("vespa-sync status page on http://localhost:${settings.statusPort}/ (refreshed every ${settings.statusEverySeconds}s)")
    }

    if (blockedIdsPoller?.awaitWhole(BLOCKED_IDS_WAIT_SECONDS) == false) {
        System.err.println("router: no whole copy of the relay's ban ledger after ${BLOCKED_IDS_WAIT_SECONDS}s; starting without reconciles until there is one")
    }
    BootClock.mark("sync: status page published, starting the engine")
    awaitWholeCorpus("sync", store)
    engine.start()
    BootClock.mark("sync: engine started (streams and visits launched)")

    // Both processes log this, so load can be attributed to a role without scaling one to zero.
    StoreMetricsLog.startLogging("sync", store, env.strictInt("STORE_METRICS_LOG_SECONDS") ?: 300)

    val pulseSite = pulse.guard?.let { startPulsePage(settings, pulse, it, store, storeOpenedAt, adminKeys = adminPubkeysFromEnv(env).size, traffic = engine::traffic) }

    Runtime.getRuntime().addShutdownHook(
        Thread {
            // Each step guarded: one that throws must not keep the state files from their last write.
            // Pages before the engine: they read state the engine is about to stop updating.
            stopPageStep("stop the pulse page") { pulseSite?.stop(0, 0) }
            statusSite?.let { (rollup, server) ->
                shutdownStep("stop the status rollup") { rollup.close() }
                stopPageStep("stop the status page") { server.stop(1_000, 2_000) }
            }
            // Engine before the store it writes to; the audit after the engine, so its final
            // report includes the last batch.
            shutdownStep("close the engine") { engine.close() }
            shutdownStep("close the parse audit") { parseAudit?.close() }
            shutdownStep("close the refused ids") { refusedIds.close() }
            shutdownStep("close the pressure poller") { pressure?.poller?.close() }
            shutdownStep("close the ban ledger poller") { blockedIdsPoller?.close() }
            shutdownStep("close the bands") { bands.close() }
            shutdownStep("close the sweep state") { sweepState.close() }
            shutdownStep("close the store") { store.close() }
        },
    )

    println(
        "vespa-sync mirroring ${engine.upstreamCount()} relay(s)" +
            (if (engine.dynamicStreamCount() > 0) " + ${engine.dynamicStreamCount()} dynamic stream(s)" else "") +
            "  (vespa ${settings.vespaUrl}, as ${settings.relayUrl})",
    )
    // Everything runs on the engine's own scopes and daemon threads.
    Thread.currentThread().join()
}

/** The status page on its port, bound beside the boot; the task answers null when there is no port. */
private fun startStatusPage(
    settings: SyncSettings,
    snapshot: StatsSnapshot?,
    coverage: AtomicReference<AuthorCoverage?>,
) = BootTask("status page") {
    snapshot
        ?.let {
            serveStatusSite(
                port = settings.statusPort,
                page = bundledPage(),
                snapshot = it,
                icon = settings.icon,
                routes = { pubkeyDocument("/coverage/{pubkey}", AuthorCoverage.CACHE_SECONDS, coverage::get) },
            )
        }.also { BootClock.mark("sync: status page bound") }
}

/** The engine's documents now, and again on every status interval. */
private fun startRollup(
    status: SyncStatus,
    everySeconds: Long,
): StatusRollup {
    status.publish()
    return StatusRollup("sync", everySeconds, status::publish).start()
}

/** What repairs yield to, and the poll that feeds it. */
private class PressureWatch(
    val signal: ServingPressure,
    val poller: PressurePoller,
)

/** Opt-in: null when `SYNC_PRESSURE_URL` is unset, since a sync running without a relay has no readers to yield to. */
private fun startPressure(env: Map<String, String>): PressureWatch? {
    val url = env["SYNC_PRESSURE_URL"]?.trim()?.takeIf { it.isNotEmpty() }
    if (url == null) {
        System.err.println("router: SYNC_PRESSURE_URL unset — repairs will not yield to relay reads")
        return null
    }
    val signal = ServingPressure(thresholdMs = env.strictLong("SERVING_PRESSURE_THRESHOLD_MS", 100L..Long.MAX_VALUE) ?: ServingPressure.DEFAULT_THRESHOLD_MS)
    return PressureWatch(signal, PressurePoller(url, signal).start())
}

/** The pulse page, behind [guard]: administrators only, against the same RELAY_ADMIN_PUBKEYS the relay's NIP-86 RPC uses, unless it is public. */
private fun startPulsePage(
    settings: SyncSettings,
    pulse: PulsePageSettings,
    guard: PulseGuard,
    store: VespaEventStore,
    storeOpenedAt: Long,
    adminKeys: Int,
    traffic: () -> StoreTraffic,
) = servePulseSite(
    port = pulse.port,
    page = bundledPage("/pulse.html"),
    guard = guard,
    public = pulse.public,
    document =
        PulseDocument.reader(
            store,
            startedAtMillis = storeOpenedAt,
            title = "Eventstore pulse — mirror",
            scope = "The mirror's own store: what ingest costs, what it admitted, and what the write path is waiting behind.",
            clientDerived = pulse.clientDetail,
            traffic = traffic,
        ),
    icon = settings.icon,
).also {
    println("vespa-sync pulse page on http://localhost:${pulse.port}/  [$adminKeys admin key(s)" + (if (pulse.clientDetail) ", client detail ON" else "") + "]")
}
