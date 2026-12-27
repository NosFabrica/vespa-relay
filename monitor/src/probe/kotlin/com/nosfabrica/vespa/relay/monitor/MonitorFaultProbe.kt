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
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import com.vitorpamplona.quartz.nip66RelayMonitor.discovery.RelayDiscoveryEvent
import com.vitorpamplona.quartz.utils.Log
import com.vitorpamplona.quartz.utils.LogLevel
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeoutOrNull
import okhttp3.Dns
import org.junit.jupiter.api.Assumptions.assumeTrue
import java.io.File
import java.io.IOException
import java.net.InetAddress
import java.net.ServerSocket
import java.security.Security
import java.util.TreeMap
import kotlin.test.Test

/**
 * What a fault on our own side costs a sweep: the process restarted, the store hanging or refusing, our network gone,
 * each in the middle of a pass over honest loopback relays a clean sweep graded `prime`. Says how many
 * grades that sweep renewed, how many it got wrong, and how long until every one was right and fresh.
 * `-DfaultProbe=true -DfaultScenarios=restart,store-hangs,store-refuses,network-drops,network-lies,network-out,gate-drops,fold-drops`.
 */
class MonitorFaultProbe {
    /** What the store does with a call. */
    private enum class Store { ANSWERS, HANGS, REFUSES }

    @Volatile
    private var storeNow = Store.ANSWERS

    private suspend fun stored() {
        when (storeNow) {
            Store.ANSWERS -> Unit
            Store.HANGS -> awaitCancellation()
            Store.REFUSES -> throw IOException("the store is down")
        }
    }

    @Test
    fun faultsInTheMiddleOfASweep() {
        assumeTrue(System.getProperty("faultProbe") == "true", "set -DfaultProbe=true to break things under a sweep")
        Log.minLevel = LogLevel.ERROR
        Security.setProperty("networkaddress.cache.ttl", "0")
        Security.setProperty("networkaddress.cache.negative.ttl", "0")
        val script = generateSequence(File("").absoluteFile) { it.parentFile }.map { File(it, "relay/tools/relay-fleet.mjs") }.first { it.exists() }
        val port = ServerSocket(0, 1, InetAddress.getLoopbackAddress()).use(ServerSocket::getLocalPort)
        val fleet = ProcessBuilder("node", script.path, "$port", "$ANSWER_MS").redirectError(ProcessBuilder.Redirect.INHERIT).start()
        try {
            check(fleet.inputReader().readLine() == "ready") { "the fleet did not start" }
            for (scenario in listOf(CLEAN) + (System.getProperty("faultScenarios") ?: ALL).split(',')) {
                run(scenario, port, fleet)
                heal(fleet)
            }
        } finally {
            heal(fleet)
            fleet.destroy()
        }
    }

    /** The network goes: nothing we dial answers, and names stop resolving ([lies]: are said not to exist). */
    private fun drop(
        fleet: Process,
        lies: Boolean = false,
    ) {
        if (lies) LoopbackNames.missing = { true } else LoopbackNames.unresolved = { true }
        signal(fleet, "STOP")
    }

    private fun heal(fleet: Process) {
        storeNow = Store.ANSWERS
        LoopbackNames.missing = { false }
        LoopbackNames.unresolved = { false }
        signal(fleet, "CONT")
    }

    private fun signal(
        fleet: Process,
        name: String,
    ) = check(ProcessBuilder("kill", "-$name", "${fleet.pid()}").start().waitFor() == 0)

    private val signer = NostrSignerInternal(KeyPair())

    /** What the clean sweep left in its store; every scenario starts from a copy. */
    private var swept: List<Event> = emptyList()

    private fun run(
        scenario: String,
        port: Int,
        fleet: Process,
    ) = runBlocking {
        val inner = NostrSemanticsStore(InMemoryEventIndex(), relay = null)
        for (event in swept) inner.insert(event)
        val store =
            object : IEventStore by inner {
                override suspend fun <T : Event> query(filter: Filter): List<T> {
                    stored()
                    return inner.query(filter)
                }
            }
        val local = StoreWriter.local(inner)
        val writer =
            object : StoreWriter by local {
                override suspend fun insert(event: Event) {
                    stored()
                    // A store across a wire, so the writes of a sweep take a while too.
                    delay(WRITE_MS)
                    local.insert(event)
                }
            }
        // Two paths on some, so the fold has something to dial.
        val primes = (0 until PRIMES).map { "ws://prime-$it${LoopbackNames.STRESS}:$port/" }
        val paths = (0 until FOLDED).map { "ws://prime-$it${LoopbackNames.STRESS}:$port/late" }

        suspend fun list(urls: List<String>) {
            for (some in urls.chunked(500)) {
                inner.insert(NostrSignerInternal(KeyPair()).sign<Event>(System.currentTimeMillis() / 1000 - 86_400, RELAY_LIST, some.map { arrayOf("r", RelayUrlNormalizer.normalize(it).url) }.toTypedArray(), ""))
            }
        }
        if (scenario == CLEAN) list(primes)
        val everyone = (primes + paths).map(RelayUrlNormalizer::normalize).toSet() + (0 until NEWCOMERS).map { RelayUrlNormalizer.normalize("ws://prime-new$it${LoopbackNames.STRESS}:$port/") }
        val config =
            MonitorConfigLoader
                .parse(
                    """
                    sources = [ { select = [ { kind = $RELAY_LIST, tag = "r" } ], filter = { "kinds": [$RELAY_LIST] } } ]
                    dialConcurrency = 100
                    fastLaneSeconds = 0
                    """.trimIndent(),
                ).copy(privateRelays = everyone, sweepSeconds = SWEEP_SECONDS)

        class Monitor {
            val scope = CoroutineScope(Dispatchers.IO + SupervisorJob())
            val peers = PeerClient(scope, signer, connectionTimeoutSec = 1, configured = everyone, dns = Dns.SYSTEM)
            val processors = Processors()

            init {
                peers.connect()
                MonitorEngine(
                    store = store,
                    settings = config,
                    sources = config.asDiscovery(),
                    connectionTimeoutMs = 1_000,
                    peers = peers,
                    signer = signer,
                    processors = processors,
                    sockets = RelaySockets(peers.client, emptySet(), "fault"),
                    scope = scope,
                    writer = writer,
                    startupDelayMs = 0L,
                    publishDeadlineMs = 2_000L,
                    retryMs = 4_000L,
                    failedRetryMs = 3_000L,
                    sliceDials = 300,
                ).start()
            }

            fun row(name: String) = processors.snapshot().firstOrNull { it.name == name }

            suspend fun passes(
                name: String,
                n: Long,
            ) {
                while ((row(name)?.passes ?: 0L) < n) delay(10)
            }

            /** Until [name] has [share] of its dials behind it. */
            suspend fun partWay(
                name: String,
                share: Double,
            ) {
                while (true) {
                    val m = row(name)?.measuring
                    if (m != null && m.unit == Processors.UNIT_URL && m.toProbe > 100 && m.attempted >= m.toProbe * share) return
                    delay(5)
                }
            }

            fun stop() {
                scope.cancel()
                peers.close()
            }
        }

        /** Every prime's grade, and how many were measured since [sinceSec]. */
        suspend fun grades(sinceSec: Long): Pair<Int, Map<String, Int>> {
            val records = inner.query<Event>(Filter(kinds = listOf(RelayDiscoveryEvent.KIND))).associateBy { VerdictCodec.subjectOf(it) }
            val labels = primes.map { records[RelayUrlNormalizer.normalize(it).url]?.tags?.firstOrNull(VerdictCodec::isFitnessLabel) }
            val fresh = labels.count { it?.get(1) == "prime" && it[VerdictCodec.LABEL_MEASURED_AT_INDEX].toLong() >= sinceSec }
            return fresh to labels.groupingBy { it?.get(1) ?: "ungraded" }.eachCountTo(TreeMap())
        }

        fun say(
            what: String,
            of: Pair<Int, Map<String, Int>>,
        ) = System.err.println("fault: [$scenario] $what: ${of.first} of $PRIMES renewed; standing ${of.second}")

        /** What the urls first named in this scenario are graded; each is honest, so all but `prime` or nothing is wrong. */
        suspend fun newcomers(): Map<String, Int> {
            val records = inner.query<Event>(Filter(kinds = listOf(RelayDiscoveryEvent.KIND))).associateBy { VerdictCodec.subjectOf(it) }
            return (0 until NEWCOMERS)
                .map { records[RelayUrlNormalizer.normalize("ws://prime-new$it${LoopbackNames.STRESS}:$port/").url]?.tags?.firstOrNull(VerdictCodec::isFitnessLabel)?.get(1) ?: "ungraded" }
                .groupingBy { it }
                .eachCountTo(TreeMap())
        }

        // Whole seconds are what a grade is stamped in.
        delay(1_100)
        val since = System.currentTimeMillis() / 1000
        if (scenario != CLEAN) list(paths + (0 until NEWCOMERS).map { "ws://prime-new$it${LoopbackNames.STRESS}:$port/" })
        var monitor = Monitor()
        try {
            val brokeMs: Long
            when (scenario) {
                CLEAN -> {
                    val startedMs = System.currentTimeMillis()
                    monitor.passes(MonitorEngine.FITNESS_PROCESSOR, 1)
                    say("swept in ${(System.currentTimeMillis() - startedMs) / 1000}s", grades(since))
                    swept = inner.query(Filter())
                    return@runBlocking
                }

                "restart" -> {
                    monitor.partWay(MonitorEngine.FITNESS_PROCESSOR, 0.8)
                    brokeMs = System.currentTimeMillis()
                    monitor.stop()
                    delay(200)
                    say("restarted at 80%", grades(since))
                    monitor = Monitor()
                }

                else -> {
                    val pass =
                        when (scenario) {
                            "gate-drops" -> MonitorEngine.STABILITY_PROCESSOR
                            "fold-drops" -> MonitorEngine.FOLD_PROCESSOR
                            else -> MonitorEngine.FITNESS_PROCESSOR
                        }
                    if (scenario == "fold-drops") {
                        while (monitor.row(pass)?.inFlight == null) delay(5)
                    } else {
                        monitor.partWay(pass, if (scenario == "network-out") 0.0 else 0.4)
                    }
                    brokeMs = System.currentTimeMillis()
                    when (scenario) {
                        "store-hangs" -> storeNow = Store.HANGS
                        "store-refuses" -> storeNow = Store.REFUSES
                        else -> drop(fleet, lies = scenario == "network-lies")
                    }
                    delay(if (scenario == "network-out") LONG_FAULT_MS else FAULT_MS)
                    heal(fleet)
                    monitor.passes(MonitorEngine.FITNESS_PROCESSOR, 1)
                    say("its sweep over, after ${(System.currentTimeMillis() - brokeMs) / 1000}s", grades(since))
                }
            }
            val healed =
                withTimeoutOrNull(HEAL_MS) {
                    while (grades(since).first < PRIMES || newcomers()["prime"] != NEWCOMERS) delay(100)
                }
            say(if (healed == null) "NOT whole ${HEAL_MS / 1000}s later" else "whole ${(System.currentTimeMillis() - brokeMs) / 1000}s after the fault", grades(since))
            System.err.println("fault: [$scenario] newcomers ${newcomers()}")
        } finally {
            monitor.stop()
        }
    }

    private companion object {
        /** Always first: the sweep the others start from. */
        const val CLEAN = "clean"
        const val ALL = "restart,store-hangs,store-refuses,network-drops,network-lies,network-out,gate-drops,fold-drops"
        const val RELAY_LIST = 10002
        const val PRIMES = 2_400
        const val FOLDED = 300
        const val NEWCOMERS = 300
        const val ANSWER_MS = 150
        const val WRITE_MS = 10L
        const val FAULT_MS = 5_000L
        const val LONG_FAULT_MS = 45_000L

        /** Past the end of a run, so a grade is renewed by the faulted sweep and what the monitor does about it, never by the next. */
        const val SWEEP_SECONDS = 3_600L
        const val HEAL_MS = 75_000L
    }
}
