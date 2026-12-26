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

import com.nosfabrica.vespa.eventstore.AcceptPartial
import com.nosfabrica.vespa.eventstore.EngineTuning
import com.nosfabrica.vespa.eventstore.SchemaDeploy
import com.nosfabrica.vespa.eventstore.StoreGateSettings
import com.nosfabrica.vespa.eventstore.VespaEventStore
import com.nosfabrica.vespa.eventstore.search.SearchExpansionLimits
import com.nosfabrica.vespa.relay.blocked.BlockedLedger
import com.nosfabrica.vespa.relay.identity.RelayIdentity
import com.nosfabrica.vespa.relay.identity.adminPubkeysFromEnv
import com.nosfabrica.vespa.relay.ingest.IngestPipeline
import com.nosfabrica.vespa.relay.ingest.IngestTuning
import com.nosfabrica.vespa.relay.ingest.probedIngestPipeline
import com.nosfabrica.vespa.relay.ingest.shutDownIngest
import com.nosfabrica.vespa.relay.maintenance.BanSweeper
import com.nosfabrica.vespa.relay.maintenance.ExpirationSweeper
import com.nosfabrica.vespa.relay.maintenance.RelayProfile
import com.nosfabrica.vespa.relay.maintenance.RelayProfilePublisher
import com.nosfabrica.vespa.relay.maintenance.StatsRollup
import com.nosfabrica.vespa.relay.maintenance.StatsVespa
import com.nosfabrica.vespa.relay.maintenance.launchFtsReindex
import com.nosfabrica.vespa.relay.maintenance.launchOrphanScoreSweep
import com.nosfabrica.vespa.relay.maintenance.launchStatsRollup
import com.nosfabrica.vespa.relay.maintenance.orphanSweepDryRun
import com.nosfabrica.vespa.relay.maintenance.parseReindexKinds
import com.nosfabrica.vespa.relay.maintenance.reconcileTrustWithRetry
import com.nosfabrica.vespa.relay.maintenance.trustVerifyRepair
import com.nosfabrica.vespa.relay.maintenance.verifyTrustOnStart
import com.nosfabrica.vespa.relay.mcp.EventGroupings
import com.nosfabrica.vespa.relay.mcp.McpConfig
import com.nosfabrica.vespa.relay.mcp.RelayMcp
import com.nosfabrica.vespa.relay.pressure.ServingPressure
import com.nosfabrica.vespa.relay.pulse.PulseDocument
import com.nosfabrica.vespa.relay.pulse.StoreMetricsLog
import com.nosfabrica.vespa.relay.pulse.TrustDocument
import com.nosfabrica.vespa.relay.pulse.pulseAdmins
import com.nosfabrica.vespa.relay.pulse.pulsePublic
import com.nosfabrica.vespa.relay.pulse.pulsePublicUrl
import com.nosfabrica.vespa.relay.pulse.pulseSlowReadMs
import com.nosfabrica.vespa.relay.server.ConnectionCountListener
import com.nosfabrica.vespa.relay.server.HttpRelay
import com.nosfabrica.vespa.relay.server.MirrorDeleteHandler
import com.nosfabrica.vespa.relay.server.MirrorLane
import com.nosfabrica.vespa.relay.server.Nip11Info
import com.nosfabrica.vespa.relay.server.Nip86Admin
import com.nosfabrica.vespa.relay.server.NostrRelayServer
import com.nosfabrica.vespa.relay.server.OpenRanking
import com.nosfabrica.vespa.relay.server.OpenRankingConfig
import com.nosfabrica.vespa.relay.server.PublishSlots
import com.nosfabrica.vespa.relay.server.ReplayGate
import com.nosfabrica.vespa.relay.server.TrustNotice
import com.nosfabrica.vespa.relay.server.blockedIdsPortFromEnv
import com.nosfabrica.vespa.relay.server.config.MaintenanceSwitches
import com.nosfabrica.vespa.relay.server.config.REMOVED_MANIFEST_SETTINGS
import com.nosfabrica.vespa.relay.server.config.REMOVED_STATS_FILE
import com.nosfabrica.vespa.relay.server.config.RelayAddresses
import com.nosfabrica.vespa.relay.server.config.RelayEndpoint
import com.nosfabrica.vespa.relay.server.config.RelayFiles
import com.nosfabrica.vespa.relay.server.config.RelayIngest
import com.nosfabrica.vespa.relay.server.config.StatsIntervals
import com.nosfabrica.vespa.relay.server.config.allowKindsFromEnv
import com.nosfabrica.vespa.relay.server.config.allowPubkeysFromEnv
import com.nosfabrica.vespa.relay.server.config.denyKindsFromEnv
import com.nosfabrica.vespa.relay.server.config.denyPubkeysFromEnv
import com.nosfabrica.vespa.relay.server.config.expirationSweepSecondsFromEnv
import com.nosfabrica.vespa.relay.server.config.httpFromWs
import com.nosfabrica.vespa.relay.server.config.httpRelayFromEnv
import com.nosfabrica.vespa.relay.server.config.maintenanceSwitchesFromEnv
import com.nosfabrica.vespa.relay.server.config.maxFrameBytesFromEnv
import com.nosfabrica.vespa.relay.server.config.mcpFromEnv
import com.nosfabrica.vespa.relay.server.config.mirrorIngestFromEnv
import com.nosfabrica.vespa.relay.server.config.negentropySettingsFromEnv
import com.nosfabrica.vespa.relay.server.config.nip11FromEnv
import com.nosfabrica.vespa.relay.server.config.openRankingFromEnv
import com.nosfabrica.vespa.relay.server.config.publishSlotsFromEnv
import com.nosfabrica.vespa.relay.server.config.readOnlyEnv
import com.nosfabrica.vespa.relay.server.config.readOnlyFromEnv
import com.nosfabrica.vespa.relay.server.config.readOnlyInertSettings
import com.nosfabrica.vespa.relay.server.config.refuseSyncConfig
import com.nosfabrica.vespa.relay.server.config.rejectFutureSecondsFromEnv
import com.nosfabrica.vespa.relay.server.config.relayAddressesFromEnv
import com.nosfabrica.vespa.relay.server.config.relayEndpointFromEnv
import com.nosfabrica.vespa.relay.server.config.relayFilesFromEnv
import com.nosfabrica.vespa.relay.server.config.relayIngestFromEnv
import com.nosfabrica.vespa.relay.server.config.relayLimitsFromEnv
import com.nosfabrica.vespa.relay.server.config.replayGateFromEnv
import com.nosfabrica.vespa.relay.server.config.requireReadLensFromEnv
import com.nosfabrica.vespa.relay.server.config.searchConcurrencyPerConnectionFromEnv
import com.nosfabrica.vespa.relay.server.config.searchExpansionFromEnv
import com.nosfabrica.vespa.relay.server.config.setUnder
import com.nosfabrica.vespa.relay.server.config.statsIntervalsFromEnv
import com.nosfabrica.vespa.relay.server.config.syncPublicUrlFromEnv
import com.nosfabrica.vespa.relay.server.config.syncSettingsIgnored
import com.nosfabrica.vespa.relay.server.config.withRestrictedWrites
import com.nosfabrica.vespa.relay.server.openBanStore
import com.nosfabrica.vespa.relay.server.serveBlockedIds
import com.nosfabrica.vespa.relay.server.serveRelay
import com.nosfabrica.vespa.relay.store.STORE_WRITERS
import com.nosfabrica.vespa.relay.store.VespaEndpoints
import com.nosfabrica.vespa.relay.store.awaitFirstLook
import com.nosfabrica.vespa.relay.store.deployBundledSchema
import com.nosfabrica.vespa.relay.store.gateAlarmMillis
import com.nosfabrica.vespa.relay.store.gateDocument
import com.nosfabrica.vespa.relay.store.logStoreGate
import com.nosfabrica.vespa.relay.store.providerRefreshSeconds
import com.nosfabrica.vespa.relay.store.storeGateFromEnv
import com.nosfabrica.vespa.relay.store.vespaEndpoints
import com.nosfabrica.vespa.relay.util.BootClock
import com.nosfabrica.vespa.relay.util.BootTask
import com.nosfabrica.vespa.relay.util.applyQuartzLogLevel
import com.nosfabrica.vespa.relay.util.cacheDnsBriefly
import com.nosfabrica.vespa.relay.util.exitOnBootFailure
import com.nosfabrica.vespa.relay.util.loadTimeZoneRules
import com.nosfabrica.vespa.relay.util.removedSettingsNote
import com.nosfabrica.vespa.relay.util.stopPageStep
import com.nosfabrica.vespa.relay.util.strictFlag
import com.nosfabrica.vespa.relay.util.strictInt
import com.nosfabrica.vespa.relay.util.strictLong
import com.nosfabrica.vespa.relay.web.Nip98AdminGate
import com.nosfabrica.vespa.relay.web.PulseGuard
import com.nosfabrica.vespa.relay.web.StatsSnapshot
import com.nosfabrica.vespa.relay.web.pageWithSyncUrl
import com.nosfabrica.vespa.relay.web.servePulseSite
import com.vitorpamplona.quartz.nip01Core.relay.server.RelayServerListener
import com.vitorpamplona.quartz.nip01Core.relay.server.policies.RelayLimits
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerInternal
import com.vitorpamplona.quartz.nip11RelayInfo.Nip11RelayInformation
import com.vitorpamplona.quartz.nip77Negentropy.NegentropySettings
import com.vitorpamplona.quartz.nip86RelayManagement.server.BanStore
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import java.io.IOException
import java.util.concurrent.atomic.AtomicReference
import kotlin.system.exitProcess

/**
 * The relay process: open the store, serve the NIP-50 relay and the NIP-11 doc, and block.
 * Configured from the environment (`docs/configuration.md` lists every variable); `RELAY_URL`
 * is required. Mirroring into the same store is the sync process's job.
 */
fun main() {
    cacheDnsBriefly()
    loadTimeZoneRules()
    BootClock.main("relay")
    exitOnBootFailure()
    val env = System.getenv()
    val boot = readSettings(env)
    BootClock.mark("relay: settings read")
    val converging = deploySchema(boot)
    BootClock.mark("relay: Vespa serves the application")
    val store = openStore(boot)
    BootClock.mark("relay: store open")
    // Before the first write, the maintenance's included: see deployBundledSchema.
    if (converging?.await() == true) BootClock.mark("relay: every Vespa service runs the package")
    // The pulse page states its totals over this window, which opens with the store, not the process.
    val storeOpenedAt = System.currentTimeMillis()
    // Runs behind the server and is awaited nowhere; blocking the port on it makes a restart an outage.
    val maintenance = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    logStoreGate("relay", store, boot.gateAlarmMs, maintenance)
    if (!awaitFirstLook(store)) BootClock.mark("relay: serving with writes held — ${store.gate?.value?.writes?.detail}")
    startMaintenance(boot, store, maintenance)
    val statsSnapshot = startStats(boot, store, maintenance)
    val profile = startProfile(boot, store, maintenance)
    val servingPressure = ServingPressure(thresholdMs = boot.pressureThresholdMs)
    // Its own scope: shutdown stops the writers after the connections, never before.
    val ingestScope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
    val ingest = if (boot.readOnly) null else startIngest(boot, store, ingestScope)
    val mirror = if (boot.readOnly) null else startMirrorLane(boot, store, ingestScope, servingPressure)
    if (!boot.readOnly) BootClock.mark("relay: ingest started (publishes, mirror lane)")
    val relay = buildRelay(boot, store, servingPressure, TrustNotice(store, maintenance), ingest, mirror)
    // The retraction audit's deletes, from a sync that forwards here; see MirrorDelete.
    if (!boot.readOnly) boot.identity?.let { relay.eventCommandHandler = MirrorDeleteHandler(it.pubKey, purge = { filter -> store.delete(filter) }) }
    val sweeper = ExpirationSweeper(store, boot.expirationSweepSeconds, ready = { store.awaitCorpus(heavy = true) }).start()
    val banSweeper = startBanSweeper(boot, store)
    val blockedIdsSite = startBlockedIdsSite(boot)
    applyQuartzLogLevel(env)
    val pulseSite = startPulseSite(boot, store, storeOpenedAt)

    Runtime.getRuntime().addShutdownHook(
        Thread {
            // Cancelled and not waited for: an unfinished reconcile costs what it costs anyway.
            maintenance.cancel()
            // Before the store: the page reads counters the store is about to stop keeping.
            pulseSite?.let { stopPageStep("stop the pulse page", "relay") { it.stop(0, 0) } }
            blockedIdsSite?.let { stopPageStep("stop the ban ledger site", "relay") { it.stop(0, 0) } }
            sweeper.close()
            banSweeper?.close()
            relay.close()
            if (!shutDownIngest(listOfNotNull(ingest, mirror), ingestScope, INGEST_DRAIN_MS)) {
                System.err.println("relay: ingest was still writing ${INGEST_DRAIN_MS / 1000}s into shutdown; the rest was cancelled")
            }
            store.close()
        },
    )
    BootClock.mark("relay: built, starting the server")
    serve(boot, relay, store, servingPressure, statsSnapshot, profile, banSweeper)
}

/** How long shutdown waits for the publish and mirror-lane workers to write what they hold; inside compose's stop grace. */
private const val INGEST_DRAIN_MS = 15_000L

/** Everything the process reads from its environment, parsed before anything touches the network. */
private class Boot(
    val vespaUrl: String,
    val vespa: VespaEndpoints,
    val storeTuning: EngineTuning,
    val configUrl: String,
    val autoDeploy: Boolean,
    val port: Int,
    val endpoint: RelayEndpoint,
    val identity: NostrSignerInternal?,
    val addresses: RelayAddresses,
    val limits: RelayLimits,
    val maxFrameBytes: Int,
    val negentropy: NegentropySettings,
    val rejectFutureSeconds: Int,
    val providerRefreshSeconds: Long,
    val reindexKinds: List<Int>?,
    val requireReadLens: Boolean,
    val openRanking: OpenRankingConfig?,
    val httpRelay: HttpRelay?,
    val nativeWebSocket: Boolean,
    val websocketCompression: Boolean,
    val searchExpansion: SearchExpansionLimits,
    val nip11: Nip11Info,
    val adminPubkeys: Set<String>,
    val banStore: BanStore?,
    /** The ledger of blocked authors shared with the sync; null keeps none. */
    val blockedIds: BlockedLedger?,
    /** Where that ledger is served to a sync that shares no disk with this process; null serves it nowhere. */
    val blockedIdsPort: Int?,
    val files: RelayFiles,
    val stats: StatsIntervals,
    /** Where readers' browsers ask the sync about their own posts; null names none, and the page skips the question. */
    val syncPublicUrl: String?,
    val switches: MaintenanceSwitches,
    val orphanSweepDryRun: Boolean?,
    val trustVerifyRepair: Boolean?,
    val pubkeyAllow: Set<String>,
    val pubkeyDeny: Set<String>,
    val kindAllow: Set<Int>,
    val kindDeny: Set<Int>,
    val searchConcurrency: Int,
    val replays: ReplayGate,
    val publishSlots: PublishSlots,
    val ingest: RelayIngest,
    val mirrorIngest: IngestTuning,
    /** Where the mirror lane starts yielding to client reads; the sync process reads the same setting. */
    val pressureThresholdMs: Long,
    val expirationSweepSeconds: Long,
    val pulse: Pulse,
    /** RELAY_READ_ONLY: the store opens read-only, every EVENT is refused, and nothing that writes is started. */
    val readOnly: Boolean,
    val mcp: McpConfig?,
    /** What is held off a Vespa that is reloading or short of memory; null holds nothing. */
    val storeGate: StoreGateSettings?,
    val gateAlarmMs: Long,
)

/** The pulse site's settings, resolved with the rest so a port with no administrator stops the boot early. */
private class Pulse(
    val port: Int,
    val clientDetail: Boolean,
    val public: Boolean,
    val slowReadMs: Long?,
    val guard: PulseGuard?,
    val icon: String?,
)

/** The per-address cap's settings, gone with it (docs/upgrading.md); set, the boot names them as doing nothing. */
private val REMOVED_HTTP_RELAY_SETTINGS = listOf("HTTP_RELAY_PER_CLIENT", "HTTP_RELAY_CLIENT_HEADER", "HTTP_RELAY_TRUSTED_PROXIES")

/** Reads and checks every setting, saying what is set but inert; a bad value stops the boot here. */
private fun readSettings(given: Map<String, String>): Boot {
    refuseSyncConfig(given)
    val readOnly = readOnlyFromEnv(given)
    // Before anything reads a default: a read-only relay's defaults write nothing.
    val env = if (readOnly) readOnlyEnv(given) else given
    if (readOnly) {
        System.err.println(
            "relay: RELAY_READ_ONLY — the store opens read-only and every EVENT is refused; no schema deploy, trust reconcile, " +
                "stats rollup, expiration sweep, ingest, mirror lane, delete hook or profile publish runs here",
        )
        readOnlyInertSettings(env).takeIf { it.isNotEmpty() }?.let { System.err.println("relay: RELAY_READ_ONLY — ${it.joinToString()} configure the write path and do nothing") }
    }
    syncSettingsIgnored(env).takeIf { it.isNotEmpty() }?.let {
        System.err.println("relay: ${it.joinToString()} — read by the sync process, not the relay; set them on that service or they do nothing")
    }
    val vespaUrl = env["VESPA_URL"]?.trim()?.takeIf { it.isNotEmpty() } ?: "http://localhost:8080"
    val vespa = vespaEndpoints(env)
    vespa.describe()?.let { System.err.println("relay: the store sends its $it") }
    // Strict, and every bad VESPA_* setting named in one refusal; the store would read them leniently.
    val storeTuning = EngineTuning.fromEnv(env)
    val endpoint = relayEndpointFromEnv(env)
    // Read first so a malformed key stops the boot here. Unset is an anonymous relay.
    val identity = RelayIdentity.fromEnv { env[it] }
    identity?.let { System.err.println("relay identity: ${it.pubKey.take(12)}… (NIP-11 self, NIP-42 auth, NIP-66 monitor)") }
    // The eager alternates() names an already published .onion in the boot log.
    val addresses = relayAddressesFromEnv(env).also { it.alternates() }

    val requireReadLens = requireReadLensFromEnv(env)
    if (!requireReadLens) System.err.println("relay: REQUIRE_READ_LENS=false — anonymous reads are answered unranked, over the whole corpus")
    val openRanking = openRankingFromEnv(env)
    if (openRanking == null) {
        (env.setUnder("ORE_") - "ORE_ENABLED").takeIf { it.isNotEmpty() }?.let { System.err.println("relay: ORE_ENABLED is off — ${it.joinToString()} do nothing") }
    }
    val mcp = mcpFromEnv(env, endpoint.http)
    if (mcp == null) {
        (env.setUnder("MCP_") - "MCP_ENABLED").takeIf { it.isNotEmpty() }?.let { System.err.println("relay: MCP_ENABLED is off — ${it.joinToString()} do nothing") }
    }
    // Every address the relay answers at is an origin a NIP-98 token may name.
    val httpRelay = httpRelayFromEnv(env) { listOf(endpoint.http) + addresses.alternates().map { it.url.httpFromWs() } }
    if (httpRelay == null) {
        env.setUnder("HTTP_RELAY_").takeIf { it.isNotEmpty() }?.let { System.err.println("relay: HTTP_RELAY=false — ${it.joinToString()} do nothing") }
    }
    val nativeWebSocket = env.strictFlag("NATIVE_WEBSOCKET") ?: true
    val websocketCompression = env.strictFlag("WEBSOCKET_COMPRESSION")
    if (!nativeWebSocket && websocketCompression != null) System.err.println("relay: NATIVE_WEBSOCKET=false — WEBSOCKET_COMPRESSION does nothing")
    env
        .removedSettingsNote("relay", REMOVED_HTTP_RELAY_SETTINGS, "HTTP commands have no per-address cap, only HTTP_RELAY_TOTAL")
        ?.let(System.err::println)
    env
        .removedSettingsNote(
            "relay",
            REMOVED_MANIFEST_SETTINGS,
            "the search page asks the sync how far it has got with a reader's posts, at SYNC_PUBLIC_URL, and the relay reads nothing the sync writes",
        )?.let(System.err::println)
    env
        .removedSettingsNote(
            "relay",
            listOf(REMOVED_STATS_FILE),
            "/stats.json is held in memory, so a restart answers 503 until its first rollup; the file it names can be deleted",
        )?.let(System.err::println)
    val searchExpansion = searchExpansionFromEnv(env)
    if (!searchExpansion.enabled) {
        System.err.println("relay: SEARCH_EXPAND_REFERENCES=false — a search answers with its own hits only")
    } else if (searchExpansion.maxPerEvent == 0 || searchExpansion.maxPerRequest == 0) {
        System.err.println("relay: search reference expansion is on but capped at 0 — it will add nothing")
    }

    val reindexKinds = parseReindexKinds(env["REINDEX_FTS_KINDS"])
    val switches = maintenanceSwitchesFromEnv(env)
    if (!switches.reindexFts && reindexKinds != null) {
        System.err.println("relay: REINDEX_FTS_KINDS is set but REINDEX_FTS_ON_START is not true — no reindex runs")
    }
    val files = relayFilesFromEnv(env)
    val adminPubkeys = adminPubkeysFromEnv(env)
    if (readOnly && adminPubkeys.isNotEmpty()) {
        System.err.println("relay: RELAY_READ_ONLY — no NIP-86 admin rpc here (it bans and deletes); RELAY_ADMIN_PUBKEYS gates only the pulse page")
    }
    val blockedIds = BlockedLedger.fromEnv(env, "relay")
    val limits = relayLimitsFromEnv(env).let { if (readOnly) it.withRestrictedWrites() else it }
    storeTuning.feedBatch?.let { n ->
        System.err.println("relay: the store writes " + (if (n > 1) "$n documents per request through the batch handler" else "one document per request (VESPA_FEED_BATCH=$n)"))
    }
    return Boot(
        vespaUrl = vespaUrl,
        vespa = vespa,
        storeTuning = storeTuning,
        configUrl = env["VESPA_CONFIG_URL"]?.trim()?.takeIf { it.isNotEmpty() } ?: VespaEventStore.deriveConfigUrl(vespaUrl),
        autoDeploy = env.strictFlag("AUTO_DEPLOY") ?: true,
        port = env.strictInt("RELAY_PORT", 1..65_535) ?: 7777,
        endpoint = endpoint,
        identity = identity,
        addresses = addresses,
        limits = limits,
        maxFrameBytes = maxFrameBytesFromEnv(env, limits),
        negentropy = negentropySettingsFromEnv(env),
        rejectFutureSeconds = rejectFutureSecondsFromEnv(env),
        providerRefreshSeconds = providerRefreshSeconds(env),
        reindexKinds = reindexKinds,
        requireReadLens = requireReadLens,
        openRanking = openRanking,
        httpRelay = httpRelay,
        nativeWebSocket = nativeWebSocket,
        websocketCompression = nativeWebSocket && websocketCompression != false,
        searchExpansion = searchExpansion,
        nip11 = nip11FromEnv(env, identity?.pubKey, endpoint.selfIconUrl),
        adminPubkeys = adminPubkeys,
        // Opened here: a ban file that cannot be read stops the boot before the schema deploy.
        banStore = if (adminPubkeys.isNotEmpty()) openBanStore(files.banState) else null,
        blockedIds = blockedIds,
        blockedIdsPort = if (readOnly) null else blockedIdsPortFromEnv(env, blockedIds, identity?.pubKey),
        files = files,
        stats = statsIntervalsFromEnv(env),
        syncPublicUrl = syncPublicUrlFromEnv(env),
        switches = switches,
        orphanSweepDryRun = orphanSweepDryRun(env["SWEEP_ORPHAN_SCORES_ON_START"]),
        trustVerifyRepair = trustVerifyRepair(env["VERIFY_TRUST_ON_START"]),
        pubkeyAllow = allowPubkeysFromEnv(env),
        pubkeyDeny = denyPubkeysFromEnv(env),
        kindAllow = allowKindsFromEnv(env),
        kindDeny = denyKindsFromEnv(env),
        searchConcurrency = searchConcurrencyPerConnectionFromEnv(env),
        replays = replayGateFromEnv(env),
        publishSlots = publishSlotsFromEnv(env),
        ingest = relayIngestFromEnv(env, storeTuning),
        mirrorIngest = mirrorIngestFromEnv(env, storeTuning),
        pressureThresholdMs = env.strictLong("SERVING_PRESSURE_THRESHOLD_MS", 100L..Long.MAX_VALUE) ?: ServingPressure.DEFAULT_THRESHOLD_MS,
        expirationSweepSeconds = expirationSweepSecondsFromEnv(env),
        pulse = pulseFromEnv(env, adminPubkeys),
        readOnly = readOnly,
        mcp = mcp,
        storeGate = storeGateFromEnv(env),
        gateAlarmMs = gateAlarmMillis(env),
    )
}

/** `PULSE_*`: a port with no administrator named refuses the boot, and a public pulse must be the operational half only. */
private fun pulseFromEnv(
    env: Map<String, String>,
    adminPubkeys: Set<String>,
): Pulse {
    val port = env.strictInt("PULSE_PORT", 0..65_535) ?: 0
    val clientDetail = env.strictFlag("PULSE_CLIENT_DETAIL") ?: false
    val public = pulsePublic(env, clientDetail)
    return Pulse(
        port = port,
        clientDetail = clientDetail,
        public = public,
        slowReadMs = pulseSlowReadMs(env, "PULSE_SLOW_READ_MS", clientDetail, "PULSE_CLIENT_DETAIL"),
        guard = if (port <= 0) null else PulseGuard(Nip98AdminGate(pulseAdmins(adminPubkeys, "PULSE_PORT", public = public), pulsePublicUrl(env, "PULSE_PUBLIC_URL", port))),
        icon = env["RELAY_ICON"]?.trim()?.takeIf { it.isNotEmpty() },
    )
}

/** The convergence check still running for an unchanged package, if any; see [deployBundledSchema]. */
private fun deploySchema(boot: Boot): BootTask<Boolean>? {
    if (boot.readOnly) {
        System.err.println("schema: RELAY_READ_ONLY — not deploying; waiting until an application serves at ${boot.vespaUrl} (the writing relay deploys it)")
        VespaEventStore.deploySchema(boot.vespaUrl, boot.configUrl, SchemaDeploy.AWAIT, boot.storeTuning)
        return null
    }
    if (!boot.autoDeploy) {
        System.err.println("schema: AUTO_DEPLOY=false — not deploying; Vespa serves the application package it already has")
        return null
    }
    return deployBundledSchema(boot.vespaUrl, boot.configUrl, boot.storeTuning)
}

private fun openStore(boot: Boot): VespaEventStore =
    VespaEventStore.open(
        boot.vespaUrl,
        relay = boot.endpoint.ws,
        // NIP-62: a vanish naming any name this relay answers at (RELAY_ALIASES, the onion) reached this relay.
        // An onion Tor mints after boot joins at the next restart.
        relayAliases = boot.addresses.alternates(),
        // Deployed, or deliberately not, by deploySchema above.
        schema = if (boot.readOnly) SchemaDeploy.AWAIT else SchemaDeploy.NEVER,
        readOnly = boot.readOnly,
        feedEndpoints = boot.vespa.feed,
        queryEndpoints = boot.vespa.query,
        configUrl = boot.configUrl,
        writers = STORE_WRITERS,
        providerRefreshSeconds = boot.providerRefreshSeconds,
        searchExpansion = boot.searchExpansion,
        slowQueryThresholdMillis = boot.pulse.slowReadMs,
        tuning = boot.storeTuning,
        gate = boot.storeGate,
    )

/** The background repairs and the metrics line, each only when switched on. */
private fun startMaintenance(
    boot: Boot,
    store: VespaEventStore,
    scope: CoroutineScope,
) {
    scope.launch {
        store.awaitCorpus(heavy = true)
        if (boot.switches.reindexFts) launchFtsReindex(scope, store, boot.files.ftsCursor.path, boot.reindexKinds, ready = { store.awaitWritable(heavy = true) })
        boot.orphanSweepDryRun?.let { dryRun -> launchOrphanScoreSweep(scope, store, dryRun) }
    }
    // On by default: the page is gated, these counters are not, and a diagnostic nobody enables is missing.
    StoreMetricsLog.startLogging("relay", store, boot.switches.storeMetricsLogSeconds)
    val verifyRepair = boot.trustVerifyRepair
    if (boot.switches.trustReconcile || verifyRepair != null) {
        scope.launch {
            store.awaitWritable(heavy = true)
            if (boot.switches.trustReconcile) {
                println("trust: reconciling in the background — ranked search may return less until this finishes")
                val startedMs = System.currentTimeMillis()
                reconcileTrustWithRetry(store)
                println("trust: background reconcile finished in ${(System.currentTimeMillis() - startedMs) / 1000}s")
                BootClock.mark("relay: trust reconciled (ranked search complete)")
            }
            // After the reconcile, not beside it: a service it is still walking would read as drift.
            verifyRepair?.let { repair -> verifyTrustOnStart(store, repair) }
        }
    }
}

/** The `/stats.json` rollup, or a snapshot that says it is off. */
private fun startStats(
    boot: Boot,
    store: VespaEventStore,
    scope: CoroutineScope,
): StatsSnapshot {
    val charts = boot.stats.chartsSeconds
    val gate = { store.gate?.value?.let { gateDocument(it, boot.gateAlarmMs) } }
    if (boot.readOnly) {
        println("stats: RELAY_READ_ONLY — no rollup; /stats.json answers 503 and says so")
        return StatsSnapshot(gateNow = gate, offBecause = "This is a read-only instance of the relay; its corpus statistics are served by the relay that writes the store.")
    }
    if (charts == 0L) {
        println("stats: STATS_INTERVAL_SECONDS=0 — no rollup; /stats.json answers 503 and says so")
        return StatsSnapshot(gateNow = gate, offBecause = "This relay's operator has turned the corpus statistics off (STATS_INTERVAL_SECONDS=0).")
    }
    val snapshot = StatsSnapshot(gateNow = gate)
    val rollup = StatsRollup(StatsVespa(store.engine), relayUrl = boot.endpoint.ws.url)
    launchStatsRollup(scope, rollup, snapshot, charts, ready = { store.awaitCorpus(heavy = true) })
    return snapshot
}

/** The relay's own kind 0 and 10002 when it has an identity: published at boot and on every NIP-86 rewrite. */
private class Profile(
    private val base: Nip11Info,
    publisher: (source: () -> Nip11Info) -> RelayProfilePublisher?,
) {
    // Read by the publisher when it runs, so the newest rewrite is what gets signed.
    private val current = AtomicReference(base)
    private val publisher = publisher(current::get)

    fun publish() {
        publisher?.request()
    }

    fun rewritten(doc: Nip11RelayInformation) {
        current.set(base.copy(name = doc.name ?: base.name, description = doc.description, icon = doc.icon, banner = doc.banner))
        publish()
    }
}

private fun startProfile(
    boot: Boot,
    store: VespaEventStore,
    scope: CoroutineScope,
): Profile =
    Profile(boot.nip11) { source ->
        // A read-only relay publishes nothing, its own profile included: the writing relay's is the one.
        boot.identity?.takeUnless { boot.readOnly }?.let { RelayProfilePublisher(scope, RelayProfile(store, it, boot.endpoint.ws), source, ready = { store.awaitWritable() }) }
    }.also { it.publish() }

private fun buildRelay(
    boot: Boot,
    store: VespaEventStore,
    pressure: ServingPressure,
    trustNotice: TrustNotice,
    ingest: IngestPipeline?,
    mirror: IngestPipeline?,
): NostrRelayServer =
    NostrRelayServer(
        store = store,
        servingPressure = pressure,
        relayUrl = boot.endpoint.ws,
        onAuthenticated = trustNotice::check,
        alsoServedAt = boot.addresses::alternates,
        listener = if (boot.switches.logConnections) ConnectionCountListener() else RelayServerListener.None,
        limits = boot.limits,
        negentropySettings = boot.negentropy,
        banStore = boot.banStore,
        pubkeyAllow = boot.pubkeyAllow,
        pubkeyDeny = boot.pubkeyDeny,
        kindAllow = boot.kindAllow,
        kindDeny = boot.kindDeny,
        rejectFutureSeconds = boot.rejectFutureSeconds,
        requireReadLens = boot.requireReadLens,
        searchConcurrencyPerConnection = boot.searchConcurrency,
        replays = boot.replays,
        ingestBatch = boot.ingest.batch,
        ingest = ingest,
        mirrorLane = mirror?.let { pipeline -> boot.identity?.let { MirrorLane(it.pubKey, pipeline) } },
        publishSlots = boot.publishSlots,
        readOnly = boot.readOnly,
        storeGate = store.gate?.let { gate -> { gate.value } },
    )

/**
 * The sync process's write lane ([MirrorLane]): its own pipeline, yielding to the clients' reads.
 * Only with an identity, since the lane is chosen by a connection signing in as it. Without one
 * the relay runs no lane and no delete hook, and a sync refuses to boot against it.
 */
private fun startMirrorLane(
    boot: Boot,
    store: VespaEventStore,
    scope: CoroutineScope,
    pressure: ServingPressure,
): IngestPipeline? {
    if (boot.identity == null) {
        println("relay: no RELAY_NSEC, so no mirror lane and no delete hook — a sync cannot write through this relay")
        return null
    }
    val tuning = boot.mirrorIngest
    println("relay: the mirror lane writes what the sync forwards, ${tuning.concurrency} worker(s) of up to ${tuning.batch} event(s)")
    return probedIngestPipeline(store, tuning, scope, servingPressure = pressure, bootName = "relay: mirror lane", onWorkerStopped = exitOnStoppedWorker("mirror lane"))
        .also(IngestPipeline::start)
}

/** The publish path: the mirror's pipeline, or quartz's single-writer queue when `RELAY_INGEST=queue`. */
private fun startIngest(
    boot: Boot,
    store: VespaEventStore,
    scope: CoroutineScope,
): IngestPipeline? {
    val tuning = boot.ingest.tuning
    println(
        "relay: publishes write through " +
            (tuning?.let { "the ingest pipeline, ${it.concurrency} worker(s) of up to ${it.batch} event(s), a narrow batch waiting up to ${it.lingerMs}ms for more" } ?: "quartz's ingest queue, batches of up to ${boot.ingest.batch}"),
    )
    return tuning?.let { probedIngestPipeline(store, it, scope, bootName = "relay: publishes", onWorkerStopped = exitOnStoppedWorker("publish")).also(IngestPipeline::start) }
}

/**
 * Nothing restarts an ingest worker, and every write it would have taken waits on it unanswered, so
 * the process ends non-zero and compose's restart policy brings it back.
 */
private fun exitOnStoppedWorker(lane: String): (Int, Throwable) -> Unit =
    { worker, cause ->
        System.err.println("relay: $lane ingest worker $worker stopped on ${cause.javaClass.simpleName}; exiting so the relay restarts")
        cause.printStackTrace()
        // From a thread of its own: exitProcess blocks its caller while the shutdown hook runs, and that hook
        // waits for every worker loop to end (shutDownIngest) — this one included, whose loop ends only once
        // the hook returns. Called inline, every worker death cost the whole drain bound before the exit.
        Thread({ exitProcess(1) }, "relay-exit").start()
    }

/** Administrators only, on its own port: the pulse names the lenses and terms driving the load. */
private fun startPulseSite(
    boot: Boot,
    store: VespaEventStore,
    storeOpenedAt: Long,
) = boot.pulse.guard?.let { guard ->
    val pulse = boot.pulse
    val page = resourceText("/pulse.html") ?: error("pulse.html is missing from the :web jar — no pulse page can be served.")
    servePulseSite(
        port = pulse.port,
        page = page,
        guard = guard,
        public = pulse.public,
        document =
            PulseDocument.reader(
                store,
                startedAtMillis = storeOpenedAt,
                title = "Eventstore pulse — relay",
                scope = "The serving relay's own store: what reads cost, what the engine did, and what the write path is waiting on.",
                clientDerived = pulse.clientDetail,
                gateAlarmMillis = boot.gateAlarmMs,
            ),
        icon = pulse.icon,
    ).also {
        println(
            "vespa-relay pulse page on http://localhost:${pulse.port}/  [${boot.adminPubkeys.size} admin key(s)" +
                (if (pulse.clientDetail) ", client detail ON" else "") + "]",
        )
    }
}

/** The background half of a NIP-86 pubkey ban; null where this process keeps no ban list or writes nothing. */
private fun startBanSweeper(
    boot: Boot,
    store: VespaEventStore,
): BanSweeper? {
    if (boot.readOnly) return null
    boot.blockedIds?.let {
        try {
            it.markRelay()
        } catch (e: IOException) {
            System.err.println("relay: BLOCKED_IDS_DIR cannot be written (${e::class.simpleName}: ${e.message}), so a NIP-86 pubkey ban will erase nothing")
        }
    }
    val bans = boot.banStore
    if (bans == null) {
        boot.blockedIds?.blocked()?.takeIf { it.isNotEmpty() }?.let {
            System.err.println("relay: ${it.size} author(s) are blocked in BLOCKED_IDS_DIR and RELAY_ADMIN_PUBKEYS is unset — the relay accepts them and the sync still drops them")
        }
        return null
    }
    if (boot.blockedIds != null && boot.files.banState == null) {
        System.err.println("relay: RELAY_STATE_FILE is unset, so a restart lifts every NIP-86 ban here while the sync still drops those authors")
    }
    return BanSweeper(
        banned = { bans.listBannedPubkeys().mapTo(HashSet()) { it.first } },
        erase = { author, onErased ->
            store.awaitCorpus(heavy = true)
            store.eraseAuthor(author, onErased)
        },
        ledger = boot.blockedIds,
    ).start()
}

/** After [startBanSweeper], which marks the ledger: unmarked, it is refused rather than served as nobody blocked. */
private fun startBlockedIdsSite(boot: Boot) =
    boot.blockedIdsPort?.let { port ->
        serveBlockedIds(port, boot.blockedIds!!, boot.identity!!.pubKey).also {
            println("vespa-relay ban ledger on http://localhost:$port/blocked  [the relay's own key only]")
        }
    }

/** Serves the relay on its port and blocks. */
private fun serve(
    boot: Boot,
    relay: NostrRelayServer,
    store: VespaEventStore,
    pressure: ServingPressure,
    statsSnapshot: StatsSnapshot,
    profile: Profile,
    banSweeper: BanSweeper?,
) {
    val admin =
        boot.banStore?.takeUnless { boot.readOnly }?.let {
            Nip86Admin(
                banStore = it,
                adminPubkeys = boot.adminPubkeys,
                relayHttpUrl = boot.endpoint.http,
                // Banning a source also drops what it already published.
                purge = { filter -> if (banSweeper != null) banSweeper.purge(filter) { store.delete(it) } else store.delete(filter) },
            )
        }
    serveRelay(
        relay = relay,
        port = boot.port,
        nip11 = boot.nip11,
        limits = boot.limits,
        maxFrameBytes = boot.maxFrameBytes,
        admin = admin,
        pressure = pressure,
        // The doc is the kind 0's source: a NIP-86 rewrite republishes it, clearing what the doc dropped.
        onInfoChanged = profile::rewritten,
        onionLocation = boot.addresses::onionLocation,
        landingPage = resourceText("/index.html")?.let { pageWithSyncUrl(it, boot.syncPublicUrl) },
        observerStatsPage = resourceText("/observer_stats.html"),
        statsPage = resourceText("/stats.html"),
        // Public on purpose (docs/decisions/relay-server.md); the pulse's gate is for what people searched for.
        trustPage = resourceText("/trust.html"),
        trustJson = TrustDocument.reader(store, "This relay's trust projection"),
        trustExplain = { key -> TrustDocument.explain(store, key) },
        openRanking = boot.openRanking?.let { config -> OpenRanking({ q, observer, limit -> withContext(AcceptPartial) { store.scoredProfileSearch(q, observer, limit) } }, config, pressure = pressure) },
        mcp = boot.mcp?.let { config -> relayMcp(boot, config, relay, store) },
        statsJson = statsSnapshot,
        selfIconUrl = boot.endpoint.selfIconUrl,
        httpRelay = boot.httpRelay,
        nativeWebSocket = boot.nativeWebSocket,
        websocketCompression = boot.websocketCompression,
        // Once the port is bound: printed before the server started, this line claimed a port that
        // refused connections for another second or more.
        onReady = {
            BootClock.mark("relay: accepting connections (REQ, EVENT, NIP-11)")
            println(
                "vespa-relay listening on :${boot.port}  (vespa ${boot.vespaUrl}, relay ${boot.endpoint.ws})" +
                    (if (admin != null) "  [NIP-86 admin: ${boot.adminPubkeys.size} key(s)]" else ""),
            )
        },
    )
}

/** The Relay MCP over [relay]'s sessions, its groupings through the store's metered seam under their own time limit. */
private fun relayMcp(
    boot: Boot,
    config: McpConfig,
    relay: NostrRelayServer,
    store: VespaEventStore,
): RelayMcp =
    RelayMcp(
        config = config,
        relay = relay,
        defaultLimit = boot.limits.defaultLimit ?: boot.limits.maxLimit ?: DEFAULT_PAGE,
        maxLimit = boot.limits.maxLimit ?: Int.MAX_VALUE,
        // The 20 s is EventGroupings' answer; the engine stops just past it, so a grouping nobody waits for holds its slots no longer.
        groupings = StatsVespa(store.engine, requestTimeout = EventGroupings.LINGER, logDetail = false, engineTimeout = EventGroupings.ENGINE_LIMIT),
        expansionPerRead = boot.searchExpansion.takeIf { it.enabled }?.maxPerRequest ?: 0,
        // What TrustNotice tells a websocket reader at sign-in, asked here only behind an empty ranked answer.
        trustChain = { observer -> store.lensOf(observer) },
        profiles = { q, observer, limit -> withContext(AcceptPartial) { store.scoredProfileSearch(q, observer, limit) } },
    ).also {
        println("vespa-relay MCP at ${config.publicUrl}  [${config.concurrency} slot(s)]")
    }

/** A REQ's page when the limits name none, as the engine serves one. */
private const val DEFAULT_PAGE = 500

/** A bundled classpath resource, or null if it isn't there. */
private fun resourceText(path: String): String? = object {}.javaClass.getResource(path)?.readText()
