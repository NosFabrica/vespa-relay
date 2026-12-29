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
package com.nosfabrica.vespa.relay.config

import com.nosfabrica.vespa.eventstore.EngineTuning
import com.nosfabrica.vespa.relay.identity.PubKeys
import com.nosfabrica.vespa.relay.util.MAX_SECONDS
import com.nosfabrica.vespa.relay.util.strictInt
import com.nosfabrica.vespa.relay.util.strictLong
import com.typesafe.config.Config
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import java.io.File

/**
 * Every pre-rename `ROUTER_*` spelling, against the `SYNC_*` name that replaced it — or null where
 * the setting is gone rather than renamed. They were read for a release with a nudge on stderr;
 * every deployment is on the new names now, so they are REFUSED rather than ignored. A name that
 * is merely dropped leaves the mirror running on a default nobody chose, which is the failure the
 * rest of this file refuses everywhere else.
 *
 * NAMED ONE BY ONE, never matched on the `ROUTER_` prefix: Kubernetes injects `ROUTER_SERVICE_HOST`
 * and friends into every pod in a namespace holding a Service called `router`, and this subsystem
 * is what operators call the router. A prefix test would refuse to boot over a name the operator
 * never set, blaming a setting they have never heard of.
 */
private val RENAMED_ROUTER_ENV =
    mapOf(
        "ROUTER_CONFIG" to "SYNC_CONFIG",
        "ROUTER_CONFIG_FILE" to "SYNC_CONFIG_FILE",
        "ROUTER_UP_INTERVAL_SECONDS" to "SYNC_UP_INTERVAL_SECONDS",
        "ROUTER_INGEST_CONCURRENCY" to "SYNC_INGEST_CONCURRENCY",
        "ROUTER_INGEST_BATCH" to "SYNC_INGEST_BATCH",
        "ROUTER_STREAMS" to "SYNC_STREAMS",
        "ROUTER_DYNAMIC_REFRESH_SECONDS" to "SYNC_DYNAMIC_REFRESH_SECONDS",
        "ROUTER_NEG_PAGE_TARGET" to "SYNC_NEG_PAGE_TARGET",
        "ROUTER_NEG_PAGE_MIN" to "SYNC_NEG_PAGE_MIN",
        "ROUTER_NEG_PAGE_MAX" to "SYNC_NEG_PAGE_MAX",
        "ROUTER_NEG_PAGE_SLACK_SECONDS" to "SYNC_NEG_PAGE_SLACK_SECONDS",
        "ROUTER_PRESSURE_URL" to "SYNC_PRESSURE_URL",
        "ROUTER_WIRE_LOG" to "SYNC_WIRE_LOG",
        "ROUTER_SYNC_STATE_FILE" to "SYNC_STATE_FILE",
        "ROUTER_SWEEP_STATE_FILE" to "SYNC_SWEEP_STATE_FILE",
        // Compose-only: it picks the file bind-mounted at SYNC_CONFIG_FILE, and never reaches a
        // container on its own. The sync service passes it in purely so this guard can see it.
        "ROUTER_CONFIG_LOCAL" to "SYNC_CONFIG_LOCAL",
        // Removed outright rather than renamed. The SYNC_ spelling of each keeps its own message.
        "ROUTER_NEG_MIN_EVENTS" to null,
        "ROUTER_FULL_RESYNC_SECONDS" to null,
    )

/** Refuse any [RENAMED_ROUTER_ENV] name still set, saying what replaced it. Blank is somebody's unset placeholder. */
fun refuseRenamedRouterEnv(env: Map<String, String>) {
    val stale = RENAMED_ROUTER_ENV.keys.filter { !env[it].isNullOrBlank() }.sorted()
    require(stale.isEmpty()) {
        val detail =
            stale.joinToString(", ") { name -> RENAMED_ROUTER_ENV[name]?.let { "$name is now $it" } ?: "$name is gone" }
        "router: the ROUTER_* names were renamed to SYNC_* and the old spellings are no longer read — " +
            "$detail. Rename them where this process gets its environment; left set, they would do nothing " +
            "while reading as configuration"
    }
}

/**
 * Loads [RouterConfig] from the environment: `SYNC_CONFIG` holds the HOCON inline,
 * `SYNC_CONFIG_FILE` points at a file. Neither set is null. `SYNC_STREAMS` narrows the run.
 */
object RouterConfigLoader {
    /** [engine] is the store's tuning, which the ingest's dedup width follows; a boot passes the one it opens the store with. */
    fun fromEnv(
        env: Map<String, String>,
        engine: EngineTuning = EngineTuning.fromEnv(env),
    ): RouterConfig? {
        refuseRenamedRouterEnv(env)
        refuseMonitorEnv(env)
        val inline = env["SYNC_CONFIG"]?.takeIf { it.isNotBlank() }
        val syncFile = env["SYNC_CONFIG_FILE"]?.takeIf { it.isNotBlank() }?.let(::File)
        if (inline == null && syncFile == null) return null
        // Only where the text did not come inline: an `include` resolves against the including
        // document's own directory, and a string-parsed one has no directory to resolve against.
        val syncOrigin = syncFile.takeIf { inline == null }
        require(syncOrigin == null || syncOrigin.isFile) {
            "router: SYNC_CONFIG_FILE points at ${syncOrigin?.path}, which is not a readable file"
        }
        val upInterval = env.strictLong("SYNC_UP_INTERVAL_SECONDS", 10L..MAX_SECONDS) ?: 300L
        val ingestConcurrency = env.strictInt("SYNC_INGEST_CONCURRENCY", 1..64) ?: 2
        val ingestBatch = env.strictInt("SYNC_INGEST_BATCH", 1..20_000) ?: RouterConfig.DEFAULT_INGEST_BATCH
        val ingestLingerMs = env.strictLong("SYNC_INGEST_LINGER_MS", 0L..10_000L) ?: RouterConfig.DEFAULT_INGEST_LINGER_MS
        val ingestQueueMb = env.strictInt("SYNC_INGEST_QUEUE_MB", 16..65_536) ?: RouterConfig.DEFAULT_INGEST_QUEUE_MB
        // Removed settings are refused, never ignored.
        require(env["SYNC_NEG_MIN_EVENTS"].isNullOrBlank()) {
            "router: SYNC_NEG_MIN_EVENTS is set — it sized the `auto` transport choice, and there is no transport " +
                "choice any more: the pool pages forward and reconciles the past on its own clock. Unset it"
        }
        val fallback = RelaySourceDefaults()
        val only = env["SYNC_STREAMS"]?.trim()?.takeIf { it.isNotBlank() }
        val relaySourceDefaults =
            RelaySourceDefaults(
                refreshSeconds = env.strictLong("SYNC_DYNAMIC_REFRESH_SECONDS", 60L..MAX_SECONDS) ?: fallback.refreshSeconds,
            )
        val pageTarget = env.strictInt("SYNC_NEG_PAGE_TARGET", 0..Int.MAX_VALUE) ?: 100_000
        val pageMin = env.strictInt("SYNC_NEG_PAGE_MIN", 1..Int.MAX_VALUE) ?: 1_000
        val pageMax = env.strictInt("SYNC_NEG_PAGE_MAX", pageMin..Int.MAX_VALUE) ?: maxOf(DEFAULT_NEG_PAGE_MAX, pageMin)
        val pageSlack = env.strictLong("SYNC_NEG_PAGE_SLACK_SECONDS", 0L..MAX_SECONDS) ?: 60L
        return parse(
            inline,
            upInterval,
            ingestConcurrency,
            ingestBatch,
            relaySourceDefaults,
            syncOrigin = syncOrigin,
        ).also { refuseMonitorBlock(it) }
            .copy(
                ingestDedupChunk = engine.dedupChunk ?: EngineTuning.DEFAULT_DEDUP_CHUNK,
                ingestLingerMs = ingestLingerMs,
                ingestQueueMb = ingestQueueMb,
                negPageTarget = pageTarget,
                negPageMin = pageMin,
                negPageMax = pageMax,
                negPageSlackSec = pageSlack,
            ).let {
                if (only == null) it else it.copy(streams = narrowToStreams(it.streams, only))
            }
    }

    /** The monitor's variables, which configure its own process and never this one. */
    val MONITOR_ENV = listOf("MONITOR_CONFIG", "MONITOR_CONFIG_FILE", "MONITOR_STATUS_PORT")

    /** A monitor variable on the sync process: the monitor is its own process, so it would configure nothing. */
    fun refuseMonitorEnv(env: Map<String, String>) {
        val set = MONITOR_ENV.filter { !env[it].isNullOrBlank() }
        require(set.isEmpty()) {
            "router: ${set.joinToString()} set on the sync process, which no longer runs the monitor. The monitor is its own " +
                "process (vespa-monitor, the `monitor` compose service): move these to it and unset them here"
        }
    }

    /**
     * The sync's own `connectionTimeout` when it is not the default, said once at boot: the monitor read it
     * while it shared this process, and now reads monitor.conf's instead.
     */
    fun connectionTimeoutNote(config: RouterConfig): String? =
        config.connectionTimeoutSec.takeIf { it != MonitorConfig.DEFAULT_CONNECTION_TIMEOUT_SECONDS }?.let {
            "router: connectionTimeout = $it in the sync config sizes the mirror's dials only; the monitor's probes " +
                "take `connectionTimeout` from monitor.conf (default ${MonitorConfig.DEFAULT_CONNECTION_TIMEOUT_SECONDS})"
        }

    /** A `monitor { }` block in the sync config, which the sync no longer reads. */
    private fun refuseMonitorBlock(config: RouterConfig) {
        require(config.monitor == null) {
            "router: the sync config has a `monitor { }` block, and the monitor is its own process now. Move the block's " +
                "contents to monitor.conf (MONITOR_CONFIG_FILE on the monitor service) and delete it here"
        }
    }

    /** Run only the streams `SYNC_STREAMS` names. A name that matches nothing is a hard error. */
    fun narrowToStreams(
        streams: List<SyncStream>,
        only: String,
    ): List<SyncStream> {
        val wanted =
            only
                .split(',')
                .map { it.trim() }
                .filter { it.isNotEmpty() }
                .toSet()
        val known = streams.map { it.name }.toSet()
        val unknown = wanted - known
        require(unknown.isEmpty()) {
            "router: SYNC_STREAMS names ${unknown.joinToString()}, which the config does not define (has: ${known.joinToString()})"
        }
        val (on, off) = streams.partition { it.name in wanted }
        // Said every startup: a stream switched off must never look like one that is failing.
        System.err.println(
            "router: SYNC_STREAMS is set — running ${on.joinToString { it.name }};" +
                " NOT running ${off.joinToString { it.name }.ifEmpty { "nothing else" }}",
        )
        return on
    }

    /**
     * `sync.conf` into the model, as text OR as the file to read it from, never both: a file is
     * parsed in place so its `include` resolves against its own directory. A `monitor { }` block is
     * parsed so that [fromEnv] can refuse it; `monitor.conf` itself is [MonitorConfigLoader]'s.
     */
    fun parse(
        hocon: String? = null,
        upIntervalSec: Long = 300L,
        ingestConcurrency: Int = 2,
        ingestBatch: Int = RouterConfig.DEFAULT_INGEST_BATCH,
        relaySourceDefaults: RelaySourceDefaults = RelaySourceDefaults(),
        syncOrigin: File? = null,
    ): RouterConfig {
        val cfg = document(hocon, syncOrigin)
        refuseRetired(cfg, SYNC_CONFIG, RETIRED_ROOT_KEYS)
        // Zero is no timeout at all to OkHttp, never a short one.
        val connTimeout = cfg.longAtLeast(SYNC_CONFIG, "connectionTimeout", 1L) ?: 20L
        require(cfg.hasPath("streams")) { "router: config has no `streams { }` block" }
        val streamsCfg = cfg.getConfig("streams")
        val streams = streamsCfg.root().keys.map { name -> StreamParser.parse(name, streamsCfg.getConfig(quote(name)), relaySourceDefaults) }
        StreamParser.warnRetractionOverlaps(streams)
        refuseUnknownKeys(cfg, SYNC_CONFIG, ROOT_KEYS)
        val monitor = if (cfg.hasPath("monitor")) MonitorConfigLoader.from(cfg.getConfig("monitor")) else null
        val verdictsFrom = if (cfg.hasPath("verdictsFrom")) cfg.getStringList("verdictsFrom").map { PubKeys.decode(it, "$SYNC_CONFIG `verdictsFrom`") }.distinct() else null
        return RouterConfig(
            connTimeout,
            streams,
            upIntervalSec,
            ingestConcurrency,
            ingestBatch,
            monitor = monitor,
            verdictsFrom = verdictsFrom,
            peers = if (cfg.hasPath("peers")) parsePeers(cfg.getConfigList("peers")) else emptyMap(),
        )
    }

    /** `peers = [ { url = "wss://…", includeSpam = "always" } ]`: one entry per relay, each setting something. */
    private fun parsePeers(entries: List<Config>): Map<NormalizedRelayUrl, PeerSettings> {
        val out = LinkedHashMap<NormalizedRelayUrl, PeerSettings>()
        for ((at, p) in entries.withIndex()) {
            val where = "$SYNC_CONFIG `peers` entry $at"
            refuseUnknownKeys(p, where, PEER_KEYS)
            require(p.hasPath("url")) { "router: $where has no `url`" }
            val raw = p.getString("url")
            val url = requireNotNull(RelayUrlNormalizer.normalizeOrNull(raw)) { "router: $where has url '$raw', which is not a relay url" }
            require(PEER_SETTINGS.any { p.hasPath(it) }) {
                "router: $where (${url.url}) sets nothing but its url — name a setting (${PEER_SETTINGS.joinToString { "`$it`" }}) or remove it"
            }
            val includeSpam =
                if (p.hasPath("includeSpam")) {
                    val said = p.getString("includeSpam")
                    requireNotNull(IncludeSpam.parse(said)) {
                        "router: $where (${url.url}) has includeSpam = '$said' — expected ${IncludeSpam.entries.joinToString(" / ") { "\"${it.wire}\"" }}"
                    }
                } else {
                    IncludeSpam.AUTO
                }
            require(out.put(url, PeerSettings(includeSpam)) == null) {
                "router: $SYNC_CONFIG `peers` names ${url.url} twice — keep one entry per relay"
            }
        }
        return out
    }

    private const val SYNC_CONFIG = "the sync config"

    /** The widest negentropy page by default; raised to `SYNC_NEG_PAGE_MIN` when that is set higher. */
    private const val DEFAULT_NEG_PAGE_MAX = 1_000_000

    private val RETIRED_ROOT_KEYS =
        mapOf(
            "visitConcurrency" to
                "moved inside each stream, beside the jobs a visit is budgeted for; the pool's worker count is the " +
                "sum of the streams' own `visitConcurrency`",
            "tailBudget" to
                "moved inside each stream and renamed `maxLiveConcurrency`; their sum bounds the live subscriptions " +
                "this process holds",
        )

    private val ROOT_KEYS = setOf("connectionTimeout", "streams", "monitor", "verdictsFrom", "peers")

    /** What a `peers` entry may set beside its `url`. */
    private val PEER_SETTINGS = setOf("includeSpam")

    private val PEER_KEYS = PEER_SETTINGS + "url"
}
