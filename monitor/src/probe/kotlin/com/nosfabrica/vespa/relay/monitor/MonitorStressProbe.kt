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

import com.nosfabrica.vespa.eventstore.NostrSemanticsStore
import com.nosfabrica.vespa.eventstore.engine.memory.InMemoryEventIndex
import com.nosfabrica.vespa.relay.config.MonitorConfigLoader
import com.nosfabrica.vespa.relay.fold.RelayAliases
import com.nosfabrica.vespa.relay.ingest.StoreWriter
import com.nosfabrica.vespa.relay.peers.PeerClient
import com.nosfabrica.vespa.relay.peers.RelaySockets
import com.nosfabrica.vespa.relay.peers.VerdictCodec
import com.nosfabrica.vespa.relay.progress.Processors
import com.sun.management.OperatingSystemMXBean
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.crypto.KeyPair
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerInternal
import com.vitorpamplona.quartz.nip66RelayMonitor.discovery.RelayDiscoveryEvent
import com.vitorpamplona.quartz.utils.Log
import com.vitorpamplona.quartz.utils.LogLevel
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import okhttp3.Dns
import org.junit.jupiter.api.Assumptions.assumeTrue
import java.io.File
import java.lang.management.ManagementFactory
import java.net.InetAddress
import java.net.ServerSocket
import java.util.TreeMap
import kotlin.test.Test

/**
 * One cold sweep of the whole [MonitorEngine] over a fleet of make-believe relays on loopback
 * (`relay/tools/relay-fleet.mjs`), honest and hostile: how long each pass took, who held its permits, what it
 * cost in CPU and heap, and whether each relay earned the grade its behaviour deserves.
 * `-DstressProbe=true -DstressMix=prime:300,wide:20:30,drip:50`, a behaviour, its hosts and paths,
 * and `one` where the hosts share one domain. `-DstressSweeps=2` measures the second sweep instead.
 */
class MonitorStressProbe {
    private class Host(
        val role: String,
        val urls: List<String>,
    )

    @Test
    fun aSweepOverAFleet() {
        assumeTrue(System.getProperty("stressProbe") == "true", "set -DstressProbe=true to sweep a loopback fleet")
        Log.minLevel = LogLevel.ERROR
        val permits = System.getProperty("stressConcurrency")?.toInt() ?: 100
        val connectSec = System.getProperty("stressConnectSeconds")?.toLong() ?: 2L
        val (port, hostilePort, closedPort) = List(3) { ServerSocket(0, 1, InetAddress.getLoopbackAddress()) }.map { it.use(ServerSocket::getLocalPort) }
        val hosts =
            fleetOf(System.getProperty("stressMix") ?: DEFAULT_MIX) { role ->
                if (role == "refused") {
                    closedPort
                } else if (role in HOSTILE) {
                    hostilePort
                } else {
                    port
                }
            }
        // Two processes, so a hostile relay slows an honest one only through the monitor.
        val fleet = listOf(port, hostilePort).map { startFleet(it, dripMs = connectSec * 600) }
        try {
            sweep(hosts, permits, connectSec)
        } finally {
            fleet.forEach(Process::destroy)
        }
    }

    private fun fleetOf(
        mix: String,
        portOf: (String) -> Int,
    ): List<Host> =
        mix.split(',').flatMap { entry ->
            val parts = entry.trim().split(':')
            val role = parts[0]
            val paths = parts.getOrNull(2)?.toInt() ?: 1
            // `one` puts every host of the entry under one domain, as a wildcard name does.
            val shared = if (parts.getOrNull(3) == "one") ".$role-all" else ""
            List(parts[1].toInt()) { i ->
                val name = "$role-$i$shared${LoopbackNames.STRESS}"
                Host(role, List(paths) { p -> "ws://$name:${portOf(role)}/" + if (p == 0) "" else "p$p" })
            }
        }

    private fun startFleet(
        port: Int,
        dripMs: Long,
    ): Process {
        val script = generateSequence(File("").absoluteFile) { it.parentFile }.map { File(it, "relay/tools/relay-fleet.mjs") }.first { it.exists() }
        val fleet = ProcessBuilder("node", script.path, "$port", "40", "$dripMs").redirectError(ProcessBuilder.Redirect.INHERIT).start()
        check(fleet.inputReader().readLine() == "ready") { "the fleet did not start" }
        return fleet
    }

    private fun sweep(
        hosts: List<Host>,
        permits: Int,
        connectSec: Long,
    ) = runBlocking {
        val signer = NostrSignerInternal(KeyPair())
        val store = NostrSemanticsStore(InMemoryEventIndex(), relay = null)
        val urls = hosts.flatMap { it.urls }
        for (some in urls.chunked(URLS_PER_LIST)) {
            store.insert(NostrSignerInternal(KeyPair()).sign<Event>(1_700_000_000L, RELAY_LIST, some.map { arrayOf("r", it) }.toTypedArray(), ""))
        }
        val normalized = urls.map(RelayUrlNormalizer::normalize).toSet()
        val scope = CoroutineScope(Dispatchers.IO + SupervisorJob())
        val peers = PeerClient(scope, signer, connectionTimeoutSec = connectSec, configured = normalized, dns = Dns.SYSTEM)
        val processors = Processors()
        // The sweep measured is the last one: what an earlier sweep taught the monitor is only seen behind it.
        val sweeps = System.getProperty("stressSweeps")?.toLong() ?: 1L

        val config =
            MonitorConfigLoader
                .parse(
                    """
                    sources = [ { select = [ { kind = $RELAY_LIST, tag = "r" } ], filter = { "kinds": [$RELAY_LIST] } } ]
                    dialConcurrency = $permits
                    fastLaneSeconds = 0
                    """.trimIndent(),
                ).copy(privateRelays = normalized)
                .let { if (sweeps > 1) it.copy(sweepSeconds = SWEEP_SECONDS) else it }

        fun passes() = processors.snapshot().firstOrNull { it.name == MonitorEngine.FITNESS_PROCESSOR }?.passes ?: 0L
        try {
            peers.connect()
            MonitorEngine(
                store = store,
                settings = config,
                sources = config.asDiscovery(),
                connectionTimeoutMs = connectSec * 1000,
                peers = peers,
                signer = signer,
                processors = processors,
                sockets = RelaySockets(peers.client, emptySet(), "stress"),
                scope = scope,
                writer = StoreWriter.local(store),
                startupDelayMs = 0L,
            ).start()
            while (passes() < sweeps - 1) delay(SAMPLE_MS)
            val meter = Meter(processors, permits)
            while (passes() < sweeps) {
                delay(SAMPLE_MS)
                meter.sample()
            }
            System.err.println(meter.report(urls.size, hosts.size))
            System.err.println(gradesByRole(hosts, store))
            delay(2_000)
            System.err.println("stress: ${peers.socketLoad().running} socket(s) still open two seconds after the sweep")
        } finally {
            scope.cancel()
            peers.close()
        }
    }

    /** What each behaviour earned, against what it should have. */
    private suspend fun gradesByRole(
        hosts: List<Host>,
        store: NostrSemanticsStore,
    ): String {
        val grades =
            store.query<Event>(Filter(kinds = listOf(RelayDiscoveryEvent.KIND))).associate { e ->
                e.tags.first { it[0] == "d" }[1] to e.tags.firstOrNull(VerdictCodec::isFitnessLabel)?.let { "${it[1]} (${it.getOrNull(3).orEmpty().replace(Regex("[0-9]+"), "N").replace(Regex("wss?://\\S+"), "…").take(60)})" }
            }
        return buildString {
            appendLine("stress: grades by behaviour")
            for ((role, of) in hosts.groupBy { it.role }) {
                val counts = TreeMap<String, Int>()
                for (url in of.flatMap { it.urls }) counts.merge(grades[RelayUrlNormalizer.normalize(url).url] ?: "ungraded", 1, Int::plus)
                appendLine("  %-12s %s".format(role, counts.entries.sortedByDescending { it.value }.joinToString("; ") { "${it.value} ${it.key}" }))
            }
        }
    }

    /** What the sweep held and cost, sampled off the progress rows and the JVM's own beans. */
    private class Meter(
        private val processors: Processors,
        private val permits: Int,
    ) {
        private val os = ManagementFactory.getOperatingSystemMXBean() as OperatingSystemMXBean
        private val pools = ManagementFactory.getMemoryPoolMXBeans()
        private val startedNs = System.nanoTime()
        private val startedCpuNs = os.processCpuTime
        private var lastNs = startedNs
        private var peakLiveBytes = 0L
        private var peakHeapBytes = 0L

        /** pass -> wall ms it was at work; pass to (stage, role) -> held ms; pass -> wall ms spent with under a tenth of the permits held. */
        private val wall = LinkedHashMap<String, Long>()
        private val held = HashMap<String, TreeMap<String, Long>>()
        private val tail = HashMap<String, Long>()

        fun sample() {
            val nowNs = System.nanoTime()
            val dt = (nowNs - lastNs) / 1_000_000
            lastNs = nowNs
            peakLiveBytes = maxOf(peakLiveBytes, pools.sumOf { it.collectionUsage?.used ?: 0L })
            peakHeapBytes = maxOf(peakHeapBytes, Runtime.getRuntime().let { it.totalMemory() - it.freeMemory() })
            for (p in processors.snapshot()) {
                if (p.phase in RESTING) continue
                wall.merge(p.name, dt, Long::plus)
                val relays = p.inFlight?.relays.orEmpty()
                val dials = relays.count { it.stage != ConsistencyPass.STAGE_REACHABILITY }
                if (dials < permits / 10) tail.merge(p.name, dt, Long::plus)
                val by = held.getOrPut(p.name) { TreeMap() }
                for (r in relays) by.merge("${r.stage} ${RelayAliases.hostOf(r.relay).substringBefore('-')}", dt, Long::plus)
            }
        }

        fun report(
            urls: Int,
            hosts: Int,
        ): String =
            buildString {
                appendLine("stress: sweep of $urls url(s) on $hosts host(s) at $permits permit(s): %.1fs wall, %.1fs cpu, peak heap %dMB, %dMB live after a collection".format((lastNs - startedNs) / 1e9, (os.processCpuTime - startedCpuNs) / 1e9, peakHeapBytes shr 20, peakLiveBytes shr 20))
                for ((pass, ms) in wall) {
                    appendLine("  %-12s %6.1fs, of which %.1fs with under a tenth of the permits in use".format(pass, ms / 1e3, (tail[pass] ?: 0L) / 1e3))
                    held[pass]
                        .orEmpty()
                        .entries
                        .sortedByDescending { it.value }
                        .take(TOP)
                        .forEach { (k, v) -> appendLine("      %-36s %8.1f permit-s".format(k, v / 1e3)) }
                }
            }
    }

    private companion object {
        const val RELAY_LIST = 10002
        const val URLS_PER_LIST = 200

/** Between two sweeps, short to wait for and long enough for the first to be remembered. */
        const val SWEEP_SECONDS = 40L

        const val SAMPLE_MS = 25L
        const val TOP = 8
        val RESTING = setOf(Processors.IDLE, Processors.STARTING, Processors.OFF, Processors.RETIRING)

        /** The behaviours served from the second process. */
        val HOSTILE = setOf("drip", "slow", "slowupgrade", "notices", "churn", "flood", "huge")

        /** Roughly the shares of production's corpus, an eighth of its servers. */
        const val DEFAULT_MIX = "gone:600,refused:120,http404:150,http503:20,silent:100,mute:80,prime:120,auth:50,restricted:50,wide:60:12,pathed:10:6"
    }
}
