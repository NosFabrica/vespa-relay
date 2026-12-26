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
package com.nosfabrica.vespa.relay.server

import com.nosfabrica.vespa.eventstore.AbandonedReads
import com.nosfabrica.vespa.eventstore.NostrSemanticsStore
import com.nosfabrica.vespa.eventstore.engine.memory.InMemoryEventIndex
import com.nosfabrica.vespa.relay.pressure.ServingPressure
import com.nosfabrica.vespa.relay.server.config.replayGateFromEnv
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import com.vitorpamplona.quartz.nip01Core.relay.server.RelaySession
import com.vitorpamplona.quartz.nip01Core.relay.server.backend.IngestQueue
import com.vitorpamplona.quartz.nip01Core.relay.server.backend.LiveEventStore
import com.vitorpamplona.quartz.nip01Core.relay.server.backend.LiveListener
import com.vitorpamplona.quartz.nip01Core.relay.server.backend.RequestContext
import com.vitorpamplona.quartz.nip01Core.relay.server.policies.IRelayPolicy
import com.vitorpamplona.quartz.nip01Core.relay.server.policies.PolicyResult
import com.vitorpamplona.quartz.nip01Core.relay.server.policies.RelayLimits
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerSync
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import com.vitorpamplona.quartz.nip01Core.store.RawEvent
import com.vitorpamplona.quartz.nip77Negentropy.NegOpenCmd
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.long
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.util.Collections
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue
import kotlin.test.fail

/**
 * The relay runs at most so many plain REQ replays against the store at once, whoever sends them; the rest wait
 * their connection's turn, past a bound a new one is refused `rate-limited:`, and ranked reads have permits of their own.
 */
class ReplayGateTest {
    private val relayUrl = RelayUrlNormalizer.normalize("ws://localhost:7777")
    private val inner = NostrSemanticsStore(InMemoryEventIndex(), relay = relayUrl)

    /** Replays whose filter carries a `#t` tag wait here, by tag, until the test releases them. */
    private val holds = ConcurrentHashMap<String, CompletableDeferred<Unit>>()
    private val started: MutableList<String> = Collections.synchronizedList(mutableListOf())

    private val store =
        object : IEventStore by inner {
            override suspend fun rawQuery(
                filters: List<Filter>,
                onEach: (RawEvent) -> Unit,
            ) {
                filters.firstNotNullOfOrNull { it.tags?.get("t")?.firstOrNull() }?.let { tag ->
                    started += tag
                    holds.computeIfAbsent(tag) { CompletableDeferred() }.await()
                }
                inner.rawQuery(filters, onEach)
            }
        }

    private var server: NostrRelayServer? = null

    @AfterTest
    fun tearDown() {
        holds.values.forEach { it.complete(Unit) }
        server?.close()
    }

    private fun server(gate: ReplayGate) = NostrRelayServer(store, relayUrl, requireReadLens = false, replays = gate).also { server = it }

    private fun NostrRelayServer.open(): Pair<RelaySession, MutableList<String>> {
        val out = Collections.synchronizedList(mutableListOf<String>())
        return connect { out.add(it) } to out
    }

    private fun Pair<RelaySession, MutableList<String>>.req(tag: String) = runBlocking { first.receive("""["REQ","$tag",{"kinds":[1],"#t":["$tag"]}]""") }

    private fun release(tag: String) = holds.computeIfAbsent(tag) { CompletableDeferred() }.complete(Unit)

    @Test
    fun `replays past the bound wait for a permit relay-wide, and run in arrival order as each EOSE frees one`() {
        val gate = ReplayGate(permits = 2, maxWaiting = 10)
        val server = server(gate)
        val sockets = List(4) { server.open() }
        sockets.forEachIndexed { i, s -> s.req("r$i") }
        awaitTrue { started.size == 2 && gate.waiting == 2 }
        assertEquals(listOf("r0", "r1"), started.toList(), "two permits, so two replays reach the store, the first two sent")
        assertEquals(2, gate.running)
        assertEquals(2, gate.waiting, "the other two connections wait, though each sent only one REQ")

        release("r1")
        awaitMessage(sockets[1].second) { it.startsWith("""["EOSE","r1"]""") }
        awaitTrue { started.size == 3 }
        assertEquals("r2", started[2], "the first waiting is the next admitted")
        release("r0")
        awaitTrue { started.size == 4 }
        assertEquals(listOf("r0", "r1", "r2", "r3"), started.toList())
        release("r2")
        release("r3")
        sockets.forEachIndexed { i, s -> awaitMessage(s.second) { it.startsWith("""["EOSE","r$i"]""") } }
        awaitTrue { gate.running == 0 }
        assertEquals(2, gate.waited)
    }

    @Test
    fun `a REQ past a full queue is refused rate-limited with a retry-after, and a CLOSE while waiting frees its place`() {
        val gate = ReplayGate(permits = 1, maxWaiting = 1)
        val server = server(gate)
        val (a, b, c) = List(3) { server.open() }
        a.req("held")
        awaitTrue { started == listOf("held") }
        b.req("waiting")
        awaitTrue { gate.waiting == 1 }

        c.req("refused")
        val closed = awaitMessage(c.second) { it.startsWith("""["CLOSED","refused"""") }
        assertTrue(""""rate-limited:""" in closed, closed)
        assertTrue(closed.endsWith(""","${ReplayGate.RETRY_AFTER_MS}"]"""), "the client is told when to ask again: $closed")
        assertEquals(1, gate.refused)

        runBlocking { b.first.receive("""["CLOSE","waiting"]""") }
        awaitTrue { gate.waiting == 0 }
        c.req("after")
        awaitTrue { gate.waiting == 1 }
        release("held")
        awaitTrue { started.size == 2 }
        assertEquals(listOf("held", "after"), started.toList(), "the closed REQ never reached the store")
        release("after")
        awaitMessage(c.second) { it.startsWith("""["EOSE","after"]""") }
    }

    @Test
    fun `a ranked read takes no plain replay's permit, and a full queue does not refuse it or a reconcile`() {
        val gate = ReplayGate(permits = 1, maxWaiting = 1)
        val server = server(gate)
        val (a, b, c) = List(3) { server.open() }
        a.req("held")
        b.req("waiting")
        awaitTrue { gate.waiting == 1 }
        runBlocking { c.first.receive("""["REQ","ranked",{"kinds":[1],"search":"alpha"}]""") }
        awaitMessage(c.second) { it.startsWith("""["EOSE","ranked"]""") }
        assertFalse(c.second.any { it.startsWith("""["CLOSED","ranked"""") })

        val reconcile = NegOpenCmd("neg", Filter(kinds = listOf(1)), "")
        assertTrue(gate.policy().accept(reconcile) is PolicyResult.Accepted, "a NEG-OPEN is not a replay of this gate")
    }

    @Test
    fun `live events past the bound end a replay still waiting for a relay-wide permit`(): Unit =
        runBlocking(Dispatchers.Default) {
            val ingest = IngestQueue(store, SupervisorJob())
            val gate = ReplayGate(permits = 1)
            val backend = ObserverBackend(LiveEventStore(store, ingest), replays = gate)
            val first = backend.openSubscription(context(1), listOf(Filter(kinds = listOf(1), tags = mapOf("t" to listOf("held")))), LiveListener { _, _ -> })
            val delivered = AtomicInteger()
            val second = backend.openSubscription(context(2), listOf(Filter(kinds = listOf(1))), LiveListener { _, _ -> delivered.incrementAndGet() })
            try {
                launch { first.replayRaw({}, {}) }
                withTimeout(10_000) { while (started.isEmpty()) delay(10) }
                val waiting = async { runCatching { second.replayRaw({}, {}) } }
                withTimeout(10_000) { while (gate.waiting == 0) delay(10) }
                val signer = NostrSignerSync()
                val now = System.currentTimeMillis() / 1000
                repeat(LIVE_EVENTS) { i -> backend.submit(signer.sign<Event>(now, 1, emptyArray(), "live $i")) {} }
                val outcome = withTimeout(30_000) { waiting.await() }

                assertTrue(outcome.isFailure, "the waiting replay must end, not hold every live event until its turn")
                assertTrue("live" in outcome.exceptionOrNull()?.message.orEmpty())
                assertEquals(0, delivered.get(), "nothing it held was sent ungated")
                assertEquals(0, gate.waiting, "and it left the queue")
            } finally {
                release("held")
                first.cancel()
                second.cancel()
                ingest.close()
            }
        }

    @Test
    fun `REPLAY_CONCURRENCY and REPLAY_QUEUE size the gate, and a malformed one stops the boot`() {
        val defaults = replayGateFromEnv(emptyMap())
        assertEquals(listOf(32, 32, 64, 128, 128), listOf(1, 4, 8, 16, 64).map(ReplayGate::defaultPermits), "eight a core, within bounds")
        assertEquals(ReplayGate.DEFAULT_PERMITS to ReplayGate.DEFAULT_WAITING, defaults.permits to defaults.maxWaiting)
        val set = replayGateFromEnv(mapOf("REPLAY_CONCURRENCY" to "32", "REPLAY_QUEUE" to "0"))
        assertEquals(32 to 0, set.permits to set.maxWaiting)
        val off = replayGateFromEnv(mapOf("REPLAY_CONCURRENCY" to "0"))
        assertFalse(off.needOf(listOf(Filter(kinds = listOf(1)))) != null, "0 turns the gate off")
        for (bad in listOf("REPLAY_CONCURRENCY" to "-1", "REPLAY_QUEUE" to "many")) {
            assertFailsWith<IllegalStateException>(bad.toString()) { replayGateFromEnv(mapOf(bad)) }
        }
    }

    @Test
    fun `with no queue a REQ is refused only when no permit is free`() {
        val gate = ReplayGate(permits = 1, maxWaiting = 0)
        val plain = listOf(Filter(kinds = listOf(1)))
        assertFalse(gate.refuses(plain), "a free permit admits it")
        val permit = gate.enter(plain)
        assertTrue(gate.refuses(plain), "none free and nowhere to wait")
        permit!!.release()
        assertFalse(gate.refuses(plain))
        assertEquals(1, gate.refused)
    }

    private fun ReplayGate.enter(filters: List<Filter>) = tryEnter(needOf(filters))

    /** Asks for more rows than a small replay may return, by its limit. */
    private fun Pair<RelaySession, MutableList<String>>.page(tag: String) = runBlocking { first.receive("""["REQ","$tag",{"kinds":[1],"#t":["$tag"],"limit":5000}]""") }

    @Test
    fun `large pages leave room for small reads, and run in arrival order among themselves`() {
        val gate = ReplayGate(permits = 3, maxWaiting = 10, largePermits = 1)
        val server = server(gate)
        val sockets = List(5) { server.open() }
        sockets.take(3).forEachIndexed { i, s -> s.page("big$i") }
        awaitTrue { gate.waiting == 2 }
        sockets[3].req("small0")
        sockets[4].req("small1")
        awaitTrue { started.size == 3 }
        // Long enough for a replay that was going to reach the store to have reached it.
        Thread.sleep(200)
        assertEquals(listOf("big0", "small0", "small1"), started.toList().sorted(), "one page and both small reads, with two pages waiting")
        assertEquals(3, gate.running)

        release("big0")
        awaitTrue { started.size == 4 }
        assertEquals("big1", started[3], "the first page waiting is the next one admitted")
        listOf("big1", "big2", "small0", "small1").forEach(::release)
        awaitMessage(sockets[2].second) { it.startsWith("""["EOSE","big2"]""") }
        awaitTrue { gate.running == 0 && gate.waiting == 0 }
        assertEquals(2, gate.waited)
    }

    @Test
    fun `a queue full of large pages refuses the next page and no small read`() {
        val gate = ReplayGate(permits = 2, maxWaiting = 1, largePermits = 1)
        val server = server(gate)
        val (a, b, c, d) = List(4) { server.open() }
        a.page("big")
        b.page("bigWaiting")
        awaitTrue { gate.waiting == 1 }
        c.page("bigRefused")
        assertTrue(""""rate-limited:""" in awaitMessage(c.second) { it.startsWith("""["CLOSED","bigRefused"""") })
        c.req("small")
        awaitTrue { "small" in started }
        // Every permit is held now: the small read's own queue is still empty, so it waits rather than being refused.
        d.req("smallWaiting")
        awaitTrue { gate.waiting == 2 }
        assertEquals(1, gate.refused)
        listOf("big", "bigWaiting", "small", "smallWaiting").forEach(::release)
        awaitMessage(d.second) { it.startsWith("""["EOSE","smallWaiting"]""") }
    }

    @Test
    fun `a large page closed while waiting for either permit holds neither`() {
        val gate = ReplayGate(permits = 2, maxWaiting = 10, largePermits = 1)
        val server = server(gate)
        val (a, b, c) = List(3) { server.open() }
        a.req("small0")
        b.req("small1")
        awaitTrue { gate.running == 2 }
        // The first takes the large permit and waits for an ordinary one; the second waits for the large one.
        c.page("big0")
        awaitTrue { gate.waiting == 1 }
        c.page("big1")
        awaitTrue { gate.waiting == 2 }
        runBlocking { c.first.receive("""["CLOSE","big1"]""") }
        awaitTrue { gate.waiting == 1 }
        runBlocking { c.first.receive("""["CLOSE","big0"]""") }
        awaitTrue { gate.waiting == 0 }

        listOf("small0", "small1").forEach(::release)
        awaitTrue { gate.running == 0 }
        c.page("after")
        awaitTrue { "after" in started }
        a.req("small2")
        awaitTrue { gate.running == 2 }
        listOf("after", "small2").forEach(::release)
        awaitTrue { gate.running == 0 }
        assertFalse("big0" in started || "big1" in started)
    }

    /** The size [filters] count as, told by whose permit they wait for once each larger size's one is taken. */
    private fun ReplayGate.sizeOf(filters: List<Filter>): String {
        val large = enter(listOf(Filter(limit = 5_000)))!!
        val fits = enter(filters)
        fits?.release()
        val middle = enter(listOf(Filter(limit = 1_500)))!!
        val small = enter(filters)
        listOfNotNull(large, middle, small).forEach { it.release() }
        return if (small != null) {
            "small"
        } else if (fits != null) {
            "middle"
        } else {
            "large"
        }
    }

    @Test
    fun `a replay's size is the most rows it could return as this relay serves it`() {
        val gate = ReplayGate(permits = 4, largePermits = 1, limits = RelayLimits(maxLimit = 5_000, defaultLimit = 500))
        val ids = List(2_500) { "%064x".format(it) }

        fun size(vararg filters: Filter) = gate.sizeOf(filters.toList())
        assertEquals("small", size(Filter(kinds = listOf(1))), "no limit is served the default one")
        assertEquals("middle", size(Filter(limit = 501)))
        assertEquals("middle", size(Filter(kinds = listOf(1)), Filter(kinds = listOf(7))), "a client's two plain filters do not wait behind 5,000-row pages")
        assertEquals("large", size(*Array(20) { Filter(kinds = listOf(1)) }), "twenty of them are one large page")
        assertEquals("large", size(Filter(limit = 2_001)))
        assertEquals("small", size(Filter(ids = ids.take(500), limit = 5_000)))
        assertEquals("large", size(Filter(ids = ids, limit = 5_000)))
        assertEquals("small", size(Filter(authors = ids.take(250), kinds = listOf(0, 10002), limit = 5_000)), "one event per author and replaceable kind")
        assertEquals("large", size(Filter(authors = ids.take(250), kinds = listOf(0, 1), limit = 5_000)))
        assertEquals("large", size(Filter(ids = emptyList(), authors = emptyList(), kinds = emptyList(), limit = 5_000)), "an empty list bounds nothing")
        assertEquals("small", ReplayGate(permits = 4, largePermits = 1, limits = RelayLimits(maxLimit = 5_000, defaultLimit = 1_000)).sizeOf(listOf(Filter())), "a larger DEFAULT_LIMIT is still the ordinary REQ")
        val capped = ReplayGate(permits = 4, largePermits = 1, limits = RelayLimits(maxLimit = 100))
        assertEquals(4, generateSequence { capped.enter(listOf(Filter(limit = 5_000))) }.take(10).count(), "MAX_LIMIT bounds it")
    }

    @Test
    fun `a gate too small for both larger sizes has them share, and keeps a permit for the small`() {
        for (permits in 2..12) {
            for (large in 1 until permits) {
                val gate = ReplayGate(permits = permits, largePermits = large)
                val taken = generateSequence { gate.enter(listOf(Filter(limit = 5_000))) ?: gate.enter(listOf(Filter(limit = 1_000))) }.take(100).count()
                assertTrue(taken in large until permits, "$taken of $permits held by larger replays, $large allowed each")
                assertTrue(gate.enter(listOf(Filter(limit = 1))) != null)
            }
        }
    }

    @Test
    fun `a connection with many REQs waiting delays another by one of them`() {
        val gate = ReplayGate(permits = 1, maxWaiting = 100)
        val server = server(gate)
        val (busy, other) = List(2) { server.open() }
        repeat(4) { i ->
            busy.req("busy$i")
            awaitTrue { gate.running + gate.waiting == i + 1 }
        }
        other.req("other")
        awaitTrue { gate.waiting == 4 }
        val order = listOf("busy0", "busy1", "other", "busy2", "busy3")
        order.forEachIndexed { i, tag ->
            awaitTrue { started.size == i + 1 }
            assertEquals(tag, started[i])
            release(tag)
        }
        awaitTrue { gate.running == 0 }
    }

    @Test
    fun `ranked reads of every connection together have a bound of their own`() {
        val gate = ReplayGate(permits = 2, rankedPermits = 1)
        val server = server(gate)
        val (a, b, c) = List(3) { server.open() }
        listOf(a to "one", b to "two").forEach { (socket, tag) -> runBlocking { socket.first.receive("""["REQ","$tag",{"kinds":[1],"#t":["$tag"],"search":"alpha","limit":20}]""") } }
        awaitTrue { gate.waiting == 1 }
        c.req("plain")
        awaitTrue { "plain" in started }
        assertEquals(2, started.size, "the second connection's search waits, a plain read does not")
        listOf("one", "two", "plain").forEach(::release)
        awaitMessage(b.second) { it.startsWith("""["EOSE","two"]""") }
        assertEquals(1, replayGateFromEnv(mapOf("SEARCH_CONCURRENCY" to "1")).rankedPermits)
        assertEquals(5, replayGateFromEnv(mapOf("REPLAY_CONCURRENCY" to "10")).rankedPermits, "unset, half the plain ones")
        assertEquals(0, replayGateFromEnv(mapOf("REPLAY_CONCURRENCY" to "0")).rankedPermits)
    }

    /** Every read leaves [answer] behind at the engine when its caller goes, and none is answered before that. */
    private fun abandoning(
        answer: Job,
        reading: CompletableDeferred<Unit>,
    ): IEventStore {
        suspend fun read(): Nothing {
            currentCoroutineContext()[AbandonedReads]!!.add(answer)
            reading.complete(Unit)
            awaitCancellation()
        }
        return object : IEventStore by inner {
            override suspend fun rawQuery(
                filters: List<Filter>,
                onEach: (RawEvent) -> Unit,
            ) = read()

            override suspend fun count(filters: List<Filter>): Int = read()
        }
    }

    @Test
    fun `a client that left keeps its permit until the engine is done, and neither its lane nor the pressure sample`(): Unit =
        runBlocking(Dispatchers.Default) {
            val search = listOf(Filter(kinds = listOf(1), search = "alpha"))
            for (count in listOf(false, true)) {
                val answer = Job()
                val reading = CompletableDeferred<Unit>()
                val store = abandoning(answer, reading)
                val ingest = IngestQueue(store, SupervisorJob())
                val gate = ReplayGate(permits = 2, rankedPermits = 1)
                val lanes = SearchGate(1)
                val now = AtomicLong()
                val pressure = ServingPressure(clockMs = now::get)
                val backend = ObserverBackend(LiveEventStore(store, ingest), pressure = pressure, gate = lanes, replays = gate)
                val opened = backend.openSubscription(context(1), search, LiveListener { _, _ -> })
                val read = launch { if (count) backend.count(context(1), search) else opened.replayRaw({}, {}) }
                try {
                    withTimeout(10_000) { reading.await() }
                    assertEquals(1 to 1, gate.running to lanes.lanesOpen)
                    read.cancelAndJoin()

                    assertEquals(1, gate.running, "the client is gone, its search is not (count=$count)")
                    assertEquals(0, lanes.lanesOpen, "its connection's next search waits for the permit alone (count=$count)")
                    now.addAndGet(60_000)
                    assertTrue(pressure.meanMs() <= 1, "no client is waiting on it (count=$count)")
                    answer.complete()
                    assertEquals(0, gate.running, "count=$count")
                } finally {
                    answer.complete()
                    opened.cancel()
                    ingest.close()
                }
            }
        }

    @Test
    fun `REPLAY_LARGE_CONCURRENCY caps large pages, and none when it is 0 or no lower than REPLAY_CONCURRENCY`() {
        val page = listOf(Filter(limit = 5_000))

        fun admitted(env: Map<String, String>): Int = replayGateFromEnv(env).let { gate -> generateSequence { gate.enter(page) }.take(1_000).count() }
        assertEquals(ReplayGate.DEFAULT_LARGE_PERMITS, admitted(emptyMap()))
        assertEquals(3, admitted(mapOf("REPLAY_LARGE_CONCURRENCY" to "3")))
        assertEquals(10, admitted(mapOf("REPLAY_CONCURRENCY" to "10", "REPLAY_LARGE_CONCURRENCY" to "0")))
        assertEquals(10, admitted(mapOf("REPLAY_CONCURRENCY" to "10", "REPLAY_LARGE_CONCURRENCY" to "10")))
        assertEquals(2, admitted(mapOf("REPLAY_CONCURRENCY" to "4")), "unset, at most half of a small gate")
        assertEquals(1, admitted(mapOf("REPLAY_CONCURRENCY" to "1")), "one permit is not split")
        assertFailsWith<IllegalStateException> { replayGateFromEnv(mapOf("REPLAY_LARGE_CONCURRENCY" to "-1")) }
    }

    @Test
    fun `the pressure endpoint reports the replay gate`() {
        val relay = NostrRelayServer(store, relayUrl, replays = ReplayGate(permits = 3))
        val http = serveRelay(relay = relay, port = 0, nip11 = Nip11Info(), reports = RelayReports(pressure = ServingPressure()), wait = false)
        try {
            val port =
                runBlocking {
                    http.engine
                        .resolvedConnectors()
                        .first()
                        .port
                }
            val body =
                HttpClient
                    .newHttpClient()
                    .send(HttpRequest.newBuilder(URI("http://localhost:$port/pressure")).build(), HttpResponse.BodyHandlers.ofString())
                    .body()
            val replays =
                Json
                    .parseToJsonElement(body)
                    .jsonObject
                    .getValue("replays")
                    .jsonObject
            assertEquals(setOf("running", "waiting", "waited", "refused"), replays.keys)
            assertTrue(replays.values.all { it.jsonPrimitive.long == 0L }, body)
        } finally {
            http.stopNow()
            relay.close()
        }
    }

    private fun context(id: Long) =
        object : RequestContext {
            override val connectionId = id
            override val policy: IRelayPolicy = ReadTimeLimit()
            override val authenticatedUsers = emptySet<String>()
        }

    private fun awaitTrue(condition: () -> Boolean) {
        val deadline = System.currentTimeMillis() + 10_000
        while (!condition()) {
            if (System.currentTimeMillis() > deadline) fail("timed out; started $started")
            Thread.sleep(10)
        }
    }

    private companion object {
        /** Past quartz's own hold before EOSE and past ours. */
        const val LIVE_EVENTS = 3_000
    }
}
