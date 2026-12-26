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

import com.typesafe.config.Config
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import java.io.File

/** Loads [MonitorConfig], the monitor process's whole config, from its environment. */
object MonitorConfigLoader {
    /**
     * The monitor process's config, from `MONITOR_CONFIG` or `MONITOR_CONFIG_FILE`. Refuses a config
     * that never says what to measure: every url it derives becomes a signed public claim, so the
     * corpus is declared, and `sources = []` is how a deployment measures nothing on purpose.
     */
    fun fromEnv(env: Map<String, String>): MonitorConfig {
        val inline = env["MONITOR_CONFIG"]?.takeIf { it.isNotBlank() }
        val file = env["MONITOR_CONFIG_FILE"]?.takeIf { it.isNotBlank() }?.let(::File)
        require(inline == null || file == null) {
            "monitor: MONITOR_CONFIG and MONITOR_CONFIG_FILE are both set — one monitor declaration, not two. Unset whichever is stale"
        }
        require(inline != null || file != null) {
            "monitor: MONITOR_CONFIG or MONITOR_CONFIG_FILE is required — the monitor measures what its own config names and " +
                "nothing else. Point MONITOR_CONFIG_FILE at a monitor.conf (start from monitor.conf.example)"
        }
        // A file is parsed as a file, so its `include` resolves against its own directory.
        val origin = file.takeIf { inline == null }
        require(origin == null || origin.isFile) { "monitor: MONITOR_CONFIG_FILE points at ${origin?.path}, which is not a readable file" }
        val monitor = parse(inline, origin)
        refuseUndeclaredSources(monitor)
        return monitor
    }

    /** A monitor config with no `sources`: it only tuned the clocks, and would run the passes over nothing. */
    fun refuseUndeclaredSources(monitor: MonitorConfig) {
        require(monitor.sources != null) {
            "monitor: the monitor config names no `sources`, so it never said what to measure. Name the relay lists to scan " +
                "(start from monitor.conf.example), or declare `sources = []` to measure nothing on purpose"
        }
    }

    /** The mirror's config variables, which configure the sync process and never the monitor. */
    val SYNC_ENV = listOf("SYNC_CONFIG", "SYNC_CONFIG_FILE")

    /** A sync config on the monitor process: the mirror is its own process, so it would configure nothing. */
    fun refuseSyncEnv(env: Map<String, String>) {
        val set = SYNC_ENV.filter { !env[it].isNullOrBlank() }
        require(set.isEmpty()) {
            "monitor: ${set.joinToString()} set on the monitor process, which does not mirror. The mirror is its own process " +
                "(vespa-sync, the `sync` compose service): move these to it and unset them here"
        }
    }

    /**
     * `monitor.conf`, as text OR as the file to read it from: the monitor process's whole config,
     * the block's contents at the top level. It does not refuse a config with no `sources`;
     * [fromEnv] does, at boot.
     */
    fun parse(
        hocon: String? = null,
        origin: File? = null,
    ): MonitorConfig = from(monitorDocument(hocon, origin))

    /** One monitor declaration's keys. A monitor source is a relay source, so it reuses the stream-side parsers. */
    internal fun from(m: Config): MonitorConfig {
        refuseRetired(m, MONITOR_CONFIG, RETIRED_MONITOR_KEYS)
        // Absent and empty are different answers: one never said what to measure, the other said
        // "nothing". Only the first is refused at boot.
        val sources = if (m.hasPath("sources")) m.getConfigList("sources").map { RelaySourceParser.parseRelaySource("monitor", it) } else null
        refuseUnknownKeys(m, MONITOR_CONFIG, MONITOR_KEYS)
        return MonitorConfig(
            sources = sources,
            exclude = if (m.hasPath("exclude")) RelaySourceParser.parseExcludes(MONITOR_CONFIG, m.getStringList("exclude")) else RelayExcludes.NONE,
            sweepSeconds = m.longAtLeast(MONITOR_CONFIG, "sweepSeconds", 300L) ?: MonitorConfig.DEFAULT_SWEEP_SECONDS,
            fastLaneSeconds = parseFastLane(m),
            dialConcurrency = m.intAtLeast(MONITOR_CONFIG, "dialConcurrency", 1) ?: MonitorConfig.DEFAULT_DIAL_CONCURRENCY,
            connectionTimeoutSec = m.longAtLeast(MONITOR_CONFIG, "connectionTimeout", 1L) ?: MonitorConfig.DEFAULT_CONNECTION_TIMEOUT_SECONDS,
            privateRelays = if (m.hasPath("privateRelays")) parsePrivateRelays(m.getStringList("privateRelays")) else emptySet(),
        )
    }

    /** `privateRelays`; an entry that does not parse refuses the config, since skipping it leaves its relay unmeasured. */
    private fun parsePrivateRelays(raw: List<String>): Set<NormalizedRelayUrl> {
        val (relays, invalid) = raw.map { it to RelayUrlNormalizer.normalizeOrNull(it) }.partition { it.second != null }
        require(invalid.isEmpty()) {
            "monitor: $MONITOR_CONFIG has `privateRelays` entries that are not relay urls: ${invalid.joinToString { "'${it.first}'" }}"
        }
        return relays.mapNotNullTo(LinkedHashSet()) { it.second }
    }

    /** `fastLaneSeconds`: absent is the default, 0 the documented off switch, anything else at least 30. */
    private fun parseFastLane(m: Config): Long? {
        if (!m.hasPath("fastLaneSeconds")) return MonitorConfig.DEFAULT_FAST_LANE_SECONDS
        val value = m.getLong("fastLaneSeconds")
        if (value == 0L) return null
        require(value >= 30L) {
            "monitor: $MONITOR_CONFIG has `fastLaneSeconds = $value` — it must be at least 30, or 0 to turn the fast lane off"
        }
        return notPastMax(MONITOR_CONFIG, "fastLaneSeconds", value)
    }

    /**
     * `monitor.conf` is the block's CONTENTS, not the block: the file is already named for it.
     * A pasted-in wrapper would parse to a monitor with no sources — measuring nothing, quietly —
     * so it is refused rather than read past.
     */
    private fun monitorDocument(
        hocon: String?,
        origin: File?,
    ): Config {
        val parsed = document(hocon, origin)
        require(!parsed.hasPath("monitor")) {
            "monitor: the monitor config has a `monitor { }` block wrapped around it. The file IS the block — " +
                "unwrap it, so `sources`, `exclude` and the clocks sit at the top level"
        }
        return parsed
    }

    private const val MONITOR_CONFIG = "the monitor config"

    private val RETIRED_MONITOR_KEYS =
        mapOf(
            "newUrlSeconds" to "renamed to fastLaneSeconds. Rename the key",
            "concurrency" to "renamed to dialConcurrency (it bounds the probe passes' dials). Rename the key",
        )

    private val MONITOR_KEYS = setOf("sources", "exclude", "sweepSeconds", "fastLaneSeconds", "dialConcurrency", "connectionTimeout", "privateRelays")
}
