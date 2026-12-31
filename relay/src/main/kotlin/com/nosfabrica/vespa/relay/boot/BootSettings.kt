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
package com.nosfabrica.vespa.relay.boot

import com.nosfabrica.vespa.eventstore.EngineTuning
import com.nosfabrica.vespa.eventstore.StoreGateSettings
import com.nosfabrica.vespa.eventstore.VespaEventStore
import com.nosfabrica.vespa.eventstore.search.SearchExpansionLimits
import com.nosfabrica.vespa.relay.blocked.BlockedLedger
import com.nosfabrica.vespa.relay.identity.RelayIdentity
import com.nosfabrica.vespa.relay.identity.adminPubkeysFromEnv
import com.nosfabrica.vespa.relay.ingest.IngestTuning
import com.nosfabrica.vespa.relay.maintenance.orphanSweepDryRun
import com.nosfabrica.vespa.relay.maintenance.parseReindexKinds
import com.nosfabrica.vespa.relay.maintenance.trustVerifyRepair
import com.nosfabrica.vespa.relay.mcp.McpConfig
import com.nosfabrica.vespa.relay.pressure.ServingPressure
import com.nosfabrica.vespa.relay.pulse.pulseAdmins
import com.nosfabrica.vespa.relay.pulse.pulsePublic
import com.nosfabrica.vespa.relay.pulse.pulsePublicUrl
import com.nosfabrica.vespa.relay.pulse.pulseSlowReadMs
import com.nosfabrica.vespa.relay.server.HttpRelay
import com.nosfabrica.vespa.relay.server.Nip11Info
import com.nosfabrica.vespa.relay.server.OpenRankingConfig
import com.nosfabrica.vespa.relay.server.PublishSlots
import com.nosfabrica.vespa.relay.server.ReplayGate
import com.nosfabrica.vespa.relay.server.blockedIdsPortFromEnv
import com.nosfabrica.vespa.relay.server.config.MaintenanceSwitches
import com.nosfabrica.vespa.relay.server.config.PublisherIngest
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
import com.nosfabrica.vespa.relay.server.config.publisherIngestFromEnv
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
import com.nosfabrica.vespa.relay.store.VespaEndpoints
import com.nosfabrica.vespa.relay.store.gateAlarmMillis
import com.nosfabrica.vespa.relay.store.providerRefreshSeconds
import com.nosfabrica.vespa.relay.store.storeGateFromEnv
import com.nosfabrica.vespa.relay.store.vespaEndpoints
import com.nosfabrica.vespa.relay.util.removedSettingsNote
import com.nosfabrica.vespa.relay.util.setting
import com.nosfabrica.vespa.relay.util.strictFlag
import com.nosfabrica.vespa.relay.util.strictInt
import com.nosfabrica.vespa.relay.util.strictLong
import com.nosfabrica.vespa.relay.web.Nip98AdminGate
import com.nosfabrica.vespa.relay.web.PulseGuard
import com.vitorpamplona.quartz.nip01Core.relay.server.policies.RelayLimits
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerInternal
import com.vitorpamplona.quartz.nip77Negentropy.NegentropySettings
import com.vitorpamplona.quartz.nip86RelayManagement.server.BanStore

/** Everything the process reads from its environment, parsed before anything touches the network. */
internal class Boot(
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
    /** The operator's bulk publishers and their lane; null runs none. */
    val publisherIngest: PublisherIngest?,
    /** Where the mirror and publisher lanes start yielding to client reads; the sync process reads the same setting. */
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
internal class Pulse(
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
internal fun readSettings(given: Map<String, String>): Boot {
    refuseSyncConfig(given)
    val readOnly = readOnlyFromEnv(given)
    // Before anything reads a default: a read-only relay's defaults write nothing.
    val env = if (readOnly) readOnlyEnv(given) else given
    if (readOnly) {
        System.err.println(
            "relay: RELAY_READ_ONLY — the store opens read-only and every EVENT is refused; no schema deploy, trust reconcile, " +
                "stats rollup, expiration sweep, ingest, mirror or publisher lane, delete hook or profile publish runs here",
        )
        readOnlyInertSettings(env).takeIf { it.isNotEmpty() }?.let { System.err.println("relay: RELAY_READ_ONLY — ${it.joinToString()} configure the write path and do nothing") }
    }
    syncSettingsIgnored(env).takeIf { it.isNotEmpty() }?.let {
        System.err.println("relay: ${it.joinToString()} — read by the sync process, not the relay; set them on that service or they do nothing")
    }
    val vespaUrl = env.setting("VESPA_URL") ?: "http://localhost:8080"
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
    env
        .removedSettingsNote("relay", listOf("NATIVE_WEBSOCKET"), "every websocket is served on Netty directly")
        ?.let(System.err::println)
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

    val publisherIngest = publisherIngestFromEnv(env, identity?.pubKey, storeTuning)
    if (publisherIngest == null && !readOnly) {
        env.setUnder("RELAY_PUBLISHER_INGEST_").takeIf { it.isNotEmpty() }?.let { System.err.println("relay: RELAY_PUBLISHER_PUBKEYS names nobody — ${it.joinToString()} do nothing") }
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
        configUrl = env.setting("VESPA_CONFIG_URL") ?: VespaEventStore.deriveConfigUrl(vespaUrl),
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
        websocketCompression = env.strictFlag("WEBSOCKET_COMPRESSION") ?: true,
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
        publisherIngest = publisherIngest,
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
        icon = env.setting("RELAY_ICON"),
    )
}
