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
import com.nosfabrica.vespa.relay.peers.Sockets
import com.nosfabrica.vespa.relay.peers.Verdict
import com.nosfabrica.vespa.relay.peers.VerdictCodec
import com.nosfabrica.vespa.relay.progress.Processors
import com.nosfabrica.vespa.relay.util.nowSeconds
import com.sun.net.httpserver.HttpServer
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.crypto.KeyPair
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import com.vitorpamplona.quartz.nip01Core.signers.EventTemplate
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerInternal
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerSync
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import com.vitorpamplona.quartz.nip66RelayMonitor.discovery.RelayDiscoveryEvent
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import okhttp3.Dns
import java.net.InetAddress
import java.net.InetSocketAddress
import java.net.ServerSocket
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicInteger
import kotlin.concurrent.thread
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

/** The plane as [MonitorEngine] wires it, started over an in-memory store. */
class MonitorEngineTest {
    private val signer = NostrSignerInternal(KeyPair())
    private val inner = NostrSemanticsStore(InMemoryEventIndex(), relay = RelayUrlNormalizer.normalize("wss://ours.example"))

    /** What the engine did to its store, in order: `lists` for a read of the relay lists, `write` for a verdict. */
    private val calls = CopyOnWriteArrayList<String>()

    private val store =
        object : IEventStore by inner {
            override suspend fun <T : Event> query(filter: Filter): List<T> {
                if (filter.kinds == listOf(RELAY_LIST)) calls += "lists"
                return inner.query(filter)
            }
        }

    private val writer =
        object : StoreWriter by StoreWriter.local(inner) {
            override suspend fun insert(event: Event) {
                // Slow, so a sweep that did not wait for the retirement reads its lists first.
                delay(200)
                calls += "write"
                inner.insert(event)
            }
        }

    /** Runs [check] against a started engine; the client dials [configured] wherever it resolves, and [privateRelays], as the process wires it. */
    private fun withEngine(
        sources: Boolean = true,
        configured: Set<NormalizedRelayUrl> = emptySet(),
        privateRelays: Set<NormalizedRelayUrl> = emptySet(),
        check: suspend (Processors) -> Unit,
    ) = runBlocking {
        val scope = CoroutineScope(Dispatchers.IO + SupervisorJob())
        val peers = PeerClient(scope, signer, connectionTimeoutSec = 2, configured = configured + privateRelays, dns = Dns.SYSTEM)
        val processors = Processors()
        val config =
            MonitorConfigLoader.parse(
                """
                sources = [ { select = [ { kind = $RELAY_LIST, tag = "r", marker = "write" } ], filter = { "kinds": [$RELAY_LIST] } } ]
                privateRelays = [ ${privateRelays.joinToString { "\"${it.url}\"" }} ]
                """.trimIndent(),
            )
        try {
            MonitorEngine(
                store = store,
                settings = config,
                sources = config.asDiscovery().takeIf { sources },
                connectionTimeoutMs = 2_000L,
                peers = peers,
                signer = signer,
                processors = processors,
                sockets = Sockets.NONE,
                scope = scope,
                writer = writer,
                startupDelayMs = 0L,
            ).start()
            withTimeout(60_000) { check(processors) }
        } finally {
            scope.cancel()
            peers.close()
        }
    }

    private suspend fun awaitSweep(processors: Processors) {
        while (processors.snapshot().first { it.name == MonitorEngine.FITNESS_PROCESSOR }.let { (it.passes ?: 0L) == 0L }) delay(20)
    }

    /** Our standing record on [url], or null. */
    private suspend fun recordOf(url: NormalizedRelayUrl): RelayDiscoveryEvent? =
        inner
            .query<Event>(Filter(kinds = listOf(RelayDiscoveryEvent.KIND), authors = listOf(signer.pubKey), tags = mapOf("d" to listOf(url.url))))
            .firstOrNull() as? RelayDiscoveryEvent

    private fun gradeOf(record: RelayDiscoveryEvent?): String? = record?.tags?.firstOrNull(VerdictCodec::isFitnessLabel)?.get(1)

    /** A `prime` of ours on [url], signed under [epoch]. */
    private suspend fun primeUnder(
        url: NormalizedRelayUrl,
        epoch: String,
    ) = inner.insert(
        signer.sign(
            EventTemplate<Event>(
                nowSeconds() - 60,
                RelayDiscoveryEvent.KIND,
                arrayOf(
                    arrayOf("d", url.url),
                    arrayOf("l", Verdict.PRIME.value, VerdictCodec.FITNESS_NAMESPACE, "graded before", (nowSeconds() - 60).toString(), epoch),
                    arrayOf("L", VerdictCodec.FITNESS_NAMESPACE),
                ),
                "",
            ),
        ),
    )

    @Test
    fun `a listed name that resolves to a private address is not dialled and no claim is signed about it`() {
        val connects = AtomicInteger()
        val listening = ServerSocket(0, 50, InetAddress.getLoopbackAddress())
        thread(isDaemon = true) {
            val _ =
                runCatching {
                    while (true) {
                        listening.accept().close()
                        connects.incrementAndGet()
                    }
                }
        }
        val closedPort = ServerSocket(0, 1, InetAddress.getLoopbackAddress()).use { it.localPort }
        // The dead-network guard signs nothing until some server answers. This one's `_` keeps the
        // name out of the pre-probe, and being configured it is dialled wherever it resolves.
        val web = HttpServer.create(InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0)
        web.createContext("/") { it.use { call -> call.sendResponseHeaders(404, -1) } }
        web.start()

        val open = RelayUrlNormalizer.normalize("ws://open${LoopbackNames.SUFFIX}:${listening.localPort}")
        val closed = RelayUrlNormalizer.normalize("ws://closed${LoopbackNames.SUFFIX}:$closedPort")
        val answering = RelayUrlNormalizer.normalize("ws://not_a_relay${LoopbackNames.SUFFIX}:${web.address.port}")
        try {
            runBlocking { inner.insert(NostrSignerSync().sign(1_700_000_000L, RELAY_LIST, listOf(open, closed, answering).map { arrayOf("r", it.url, "write") }.toTypedArray(), "")) }
            withEngine(configured = setOf(answering)) { processors ->
                awaitSweep(processors)
                assertEquals(Verdict.DEAD.value, gradeOf(recordOf(answering)), "the sweep signed what it could prove")
                assertEquals(0, connects.get(), "a private address was dialled off a stranger's relay list")
                assertNull(recordOf(open), "a claim was signed about a name on a private address")
                assertNull(recordOf(closed), "a claim was signed about a name on a private address")
            }
        } finally {
            web.stop(0)
            listening.close()
        }
    }

    @Test
    fun `a relay named in privateRelays is measured on a private address`() {
        val closedPort = ServerSocket(0, 1, InetAddress.getLoopbackAddress()).use { it.localPort }
        val web = HttpServer.create(InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0)
        web.createContext("/") { it.use { call -> call.sendResponseHeaders(404, -1) } }
        web.start()
        val named = RelayUrlNormalizer.normalize("ws://named${LoopbackNames.SUFFIX}:${web.address.port}")
        val listed = RelayUrlNormalizer.normalize("ws://listed${LoopbackNames.SUFFIX}:$closedPort")
        try {
            runBlocking { inner.insert(NostrSignerSync().sign(1_700_000_000L, RELAY_LIST, listOf(named, listed).map { arrayOf("r", it.url, "write") }.toTypedArray(), "")) }
            withEngine(privateRelays = setOf(named)) { processors ->
                awaitSweep(processors)
                assertEquals(Verdict.DEAD.value, gradeOf(recordOf(named)), "the relay the operator named earned no verdict")
                assertNull(recordOf(listed), "a claim was signed about a name on a private address")
            }
        } finally {
            web.stop(0)
        }
    }

    @Test
    fun `a grade under older rules is retired at boot before the first pass reads anything`() {
        val url = RelayUrlNormalizer.normalize("wss://graded${LoopbackNames.SUFFIX}")
        runBlocking { primeUnder(url, epoch = "0") }
        withEngine { processors ->
            awaitSweep(processors)
            assertNull(gradeOf(recordOf(url)), "a grade under older rules outlived the boot")
            assertEquals("write", calls.first(), "the sweep read its lists before the retirement had landed: $calls")
            assertTrue("lists" in calls)
        }
    }

    @Test
    fun `a monitor with no sources still retires at boot and leaves a current grade standing`() {
        val stale = RelayUrlNormalizer.normalize("wss://stale${LoopbackNames.SUFFIX}")
        val current = RelayUrlNormalizer.normalize("wss://current${LoopbackNames.SUFFIX}")
        runBlocking {
            primeUnder(stale, epoch = "0")
            primeUnder(current, epoch = VerdictCodec.FITNESS_EPOCH)
        }
        withEngine(sources = false) {
            while (gradeOf(recordOf(stale)) != null) delay(20)
            assertNotNull(gradeOf(recordOf(current)))
            assertTrue("lists" !in calls, "a monitor with no sources ran a pass")
        }
    }

    private companion object {
        const val RELAY_LIST = 10002
    }
}
