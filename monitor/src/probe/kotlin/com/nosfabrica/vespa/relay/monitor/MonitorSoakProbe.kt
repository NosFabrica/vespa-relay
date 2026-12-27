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
import com.nosfabrica.vespa.relay.ingest.StoreWriter
import com.nosfabrica.vespa.relay.peers.PeerClient
import com.nosfabrica.vespa.relay.peers.RelaySockets
import com.nosfabrica.vespa.relay.peers.VerdictCodec
import com.nosfabrica.vespa.relay.progress.Processors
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
import java.net.InetAddress
import java.net.ServerSocket
import java.security.Security
import java.util.TreeMap
import kotlin.test.Test

/**
 * Three sweeps of one [MonitorEngine], with the fast lane between them, over loopback relays that change: some
 * restart during the second sweep, some stop serving behind a document no record can carry, and some are named by a
 * relay list dated in the future. Says what each kind's grade was after each sweep, and how often each was dialled.
 * `-DsoakProbe=true`; the writer refuses what the serving relay refuses.
 */
class MonitorSoakProbe {
    private class Kind(
        val role: String,
        val hosts: Int,
        /** The year ahead of now its relay list is dated. */
        val future: Boolean = false,
    )

    private val kinds =
        listOf(
            Kind("prime", 60),
            Kind("restarts", 10),
            Kind("turncoat", 5),
            Kind("turncoatnips", 5),
            Kind("turncoattext", 5),
            Kind("turncoatwords", 5),
            Kind("silent", 30),
            Kind("silentfuture", 30, future = true),
        )

    @Test
    fun threeSweepsOverAChangingFleet() {
        assumeTrue(System.getProperty("soakProbe") == "true", "set -DsoakProbe=true to soak the monitor over a loopback fleet")
        Log.minLevel = LogLevel.ERROR
        // A relay's restart is a name that changes address here, so no lookup may be remembered.
        Security.setProperty("networkaddress.cache.ttl", "0")
        val port = ServerSocket(0, 1, InetAddress.getLoopbackAddress()).use(ServerSocket::getLocalPort)
        val script = generateSequence(File("").absoluteFile) { it.parentFile }.map { File(it, "relay/tools/relay-fleet.mjs") }.first { it.exists() }
        val fleet = ProcessBuilder("node", script.path, "$port").redirectError(ProcessBuilder.Redirect.INHERIT).start()
        try {
            check(fleet.inputReader().readLine() == "ready") { "the fleet did not start" }
            soak(port, fleet)
        } finally {
            LoopbackNames.down = { false }
            fleet.destroy()
        }
    }

    private fun urlsOf(
        kind: Kind,
        port: Int,
    ) = List(kind.hosts) { RelayUrlNormalizer.normalize("ws://${kind.role}-$it${LoopbackNames.STRESS}:$port/") }

    private fun soak(
        port: Int,
        fleet: Process,
    ) = runBlocking {
        val signer = NostrSignerInternal(KeyPair())
        val store = NostrSemanticsStore(InMemoryEventIndex(), relay = null)
        val now = System.currentTimeMillis() / 1000
        val urls = kinds.associateWith { urlsOf(it, port) }
        for ((kind, named) in urls) {
            val dated = if (kind.future) now + 365 * 86_400 else now - 86_400
            store.insert(NostrSignerInternal(KeyPair()).sign<Event>(dated, RELAY_LIST, named.map { arrayOf("r", it.url) }.toTypedArray(), ""))
        }
        val all = urls.values.flatten().toSet()
        val scope = CoroutineScope(Dispatchers.IO + SupervisorJob())
        val peers = PeerClient(scope, signer, connectionTimeoutSec = 1, configured = all, dns = Dns.SYSTEM)
        val processors = Processors()
        val config =
            MonitorConfigLoader
                .parse(
                    """
                    sources = [ { select = [ { kind = $RELAY_LIST, tag = "r" } ], filter = { "kinds": [$RELAY_LIST] } } ]
                    dialConcurrency = 100
                    """.trimIndent(),
                ).copy(privateRelays = all, sweepSeconds = SWEEP_SECONDS, fastLaneSeconds = LANE_SECONDS)
        val local = StoreWriter.local(store)
        val asRelay =
            object : StoreWriter by local {
                override suspend fun insert(event: Event) {
                    check(event.tags.size <= MAX_EVENT_TAGS) { "invalid: too many tags" }
                    local.insert(event)
                }
            }

        fun row(name: String) = processors.snapshot().firstOrNull { it.name == name }

        /** Waits out the [n]th sweep, whose end is its fitness row coming to rest. */
        suspend fun sweep(n: Long) {
            while ((row(MonitorEngine.SOURCE_PROCESSOR)?.passes ?: 0L) < n) delay(20)
            delay(200)
            while (row(MonitorEngine.FITNESS_PROCESSOR)?.phase != Processors.IDLE || row(MonitorEngine.STABILITY_PROCESSOR)?.phase != Processors.IDLE) delay(20)
        }

        fun dialled(): String {
            fleet.outputWriter().apply { write("next\n") }.flush()
            return fleet.inputReader().readLine()
        }
        try {
            peers.connect()
            MonitorEngine(
                store = store,
                settings = config,
                sources = config.asDiscovery(),
                connectionTimeoutMs = 1_000,
                peers = peers,
                signer = signer,
                processors = processors,
                sockets = RelaySockets(peers.client, emptySet(), "soak"),
                scope = scope,
                writer = asRelay,
                startupDelayMs = 0L,
            ).start()
            sweep(1)
            System.err.println(grades("after the first sweep", urls.mapValues { (_, v) -> v.map { it.url } }, store))
            System.err.println("soak: sockets opened in the first sweep ${dialled()}")
            LoopbackNames.down = { it.startsWith("restarts-") }
            sweep(2)
            LoopbackNames.down = { false }
            System.err.println(grades("after the second, ten relays restarting during it and twenty no longer serving us", urls.mapValues { (_, v) -> v.map { it.url } }, store))
            System.err.println("soak: sockets opened by the lane and the second sweep ${dialled()}")
            sweep(3)
            System.err.println(grades("after the third, the ten back up", urls.mapValues { (_, v) -> v.map { it.url } }, store))
            System.err.println("soak: sockets opened by the lane and the third sweep ${dialled()}")
        } finally {
            scope.cancel()
            peers.close()
        }
    }

    private suspend fun grades(
        whenever: String,
        urls: Map<Kind, List<String>>,
        store: NostrSemanticsStore,
    ): String {
        val records = store.query<Event>(Filter(kinds = listOf(RelayDiscoveryEvent.KIND))).associateBy { VerdictCodec.subjectOf(it) }
        return buildString {
            appendLine("soak: grades $whenever")
            for ((kind, of) in urls) {
                val counts = TreeMap<String, Int>()
                for (url in of) counts.merge(records[url]?.tags?.firstOrNull(VerdictCodec::isFitnessLabel)?.get(1) ?: "ungraded", 1, Int::plus)
                appendLine("  %-15s %s; widest record %d tags".format(kind.role, counts.entries.joinToString { "${it.value} ${it.key}" }, of.maxOf { records[it]?.tags?.size ?: 0 }))
            }
        }
    }

    private companion object {
        const val RELAY_LIST = 10002
        const val SWEEP_SECONDS = 14L
        const val LANE_SECONDS = 3L

        /** The shipped `.env.example`'s. */
        const val MAX_EVENT_TAGS = 20_000
    }
}
