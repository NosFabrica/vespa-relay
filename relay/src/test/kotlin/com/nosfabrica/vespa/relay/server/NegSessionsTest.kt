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

import com.nosfabrica.vespa.eventstore.NostrSemanticsStore
import com.nosfabrica.vespa.eventstore.engine.memory.InMemoryEventIndex
import com.vitorpamplona.negentropy.Negentropy
import com.vitorpamplona.negentropy.storage.IStorage
import com.vitorpamplona.negentropy.storage.Id
import com.vitorpamplona.negentropy.storage.StorageVector
import com.vitorpamplona.quartz.nip01Core.relay.commands.toClient.Message
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import com.vitorpamplona.quartz.nip01Core.relay.server.RelaySession
import com.vitorpamplona.quartz.nip01Core.relay.server.SessionSink
import com.vitorpamplona.quartz.nip01Core.relay.server.policies.PolicyResult
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import com.vitorpamplona.quartz.nip77Negentropy.NegErrMessage
import com.vitorpamplona.quartz.nip77Negentropy.NegOpenCmd
import com.vitorpamplona.quartz.nip77Negentropy.NegentropySettings
import com.vitorpamplona.quartz.utils.Hex
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.delay
import kotlinx.coroutines.joinAll
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import java.net.InetSocketAddress
import java.net.Socket
import java.util.Collections
import java.util.IdentityHashMap
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicInteger
import kotlin.random.Random
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/** What open NIP-77 sessions count against their budget: exactly what quartz's sessions hold, however each one ends. */
class NegSessionsTest {
    private val url = RelayUrlNormalizer.normalize("ws://localhost:7777")

    /** Ids in each snapshot, and so what one costs: the relay counts 44 bytes an id. */
    private val ids = 40
    private val one = 44L * ids

    /** Before a snapshot of a filter is handed over. */
    private var building: suspend (Filter) -> Unit = {}

    /** Snapshots being built. */
    private val builds = AtomicInteger()

    private val store =
        object : IEventStore by NostrSemanticsStore(InMemoryEventIndex(), relay = url) {
            override suspend fun sealedNegentropyStorage(
                filters: List<Filter>,
                maxEntries: Int,
            ): IStorage? {
                builds.incrementAndGet()
                try {
                    building(filters.single())
                    val set = filters.single().since
                    check(set != FAILING) { "no store" }
                    return if (set == TOO_LARGE) null else snapshot()
                } finally {
                    builds.decrementAndGet()
                }
            }
        }

    private fun snapshot(): IStorage =
        StorageVector().also { storage ->
            repeat(ids) { storage.insert(it.toLong(), Id(Random.nextBytes(32))) }
            storage.seal()
        }

    private val relays = mutableListOf<NostrRelayServer>()

    private fun relay(
        budget: Long = Long.MAX_VALUE,
        perConnection: Int = 200,
        idleMs: Long = NegSessions.IDLE_MS,
    ) = NostrRelayServer(
        store,
        url,
        requireReadLens = false,
        negentropySettings = NegentropySettings(maxSessionsPerConnection = perConnection),
        negSessions = NegSessions(budget, idleMs = idleMs),
    ).also { relays += it }

    @AfterTest
    fun tearDown() = relays.forEach { it.close() }

    private val first = Hex.encode(Negentropy(StorageVector().also { it.seal() }, 0).initiate())

    /** Each [set] is a filter, and so a snapshot, of its own. */
    private fun open(
        sub: String,
        set: Int,
        message: String = first,
    ) = """["NEG-OPEN","$sub",{"since":$set},"$message"]"""

    /** A connection wired as the socket wires one. */
    private inner class Client(
        val relay: NostrRelayServer,
    ) {
        val out: MutableList<String> = CopyOnWriteArrayList()
        private var negSessions: NegSessions.Connection? = null
        val session: RelaySession =
            relay.connect(
                object : SessionSink {
                    override fun message(message: Message) {
                        negSessions?.sent(message)
                        raw(message.toJson())
                    }

                    override fun raw(json: String) {
                        out += json
                    }
                },
            )

        init {
            negSessions = NegSessions.of(session.policy)
        }

        suspend fun send(text: String) = session.receive(text)

        suspend fun endIdle() = negSessions!!.endIdle(session)

        /** Opens a session on [sub] and returns what it was answered. */
        suspend fun opened(
            sub: String,
            set: Int,
        ): String {
            val before = out.size
            send(open(sub, set))
            var answer: String? = null
            await("an answer on $sub") { out.drop(before).firstOrNull { "\"$sub\"" in it }.also { answer = it } != null }
            return answer!!
        }
    }

    private suspend fun await(
        what: String,
        done: () -> Boolean,
    ) {
        val due = System.nanoTime() + 20_000_000_000
        while (!done()) {
            assertTrue(System.nanoTime() < due, "timed out waiting for $what")
            delay(2)
        }
    }

    @Test
    fun `sessions on one snapshot count it once, until the last of them ends`(): Unit =
        runBlocking {
            val relay = relay()
            val (a, b) = Client(relay) to Client(relay)
            a.opened("x", 1)
            a.opened("y", 1)
            b.opened("x", 1)
            assertEquals(one, relay.negSessions.heldBytes)
            b.opened("z", 2)
            assertEquals(2 * one, relay.negSessions.heldBytes)
            a.send("""["NEG-CLOSE","x"]""")
            b.send("""["NEG-CLOSE","x"]""")
            assertEquals(2 * one, relay.negSessions.heldBytes)
            a.session.close()
            assertEquals(one, relay.negSessions.heldBytes)
            b.session.close()
            assertEquals(0, relay.negSessions.heldBytes)
        }

    @Test
    fun `a set past the budget is refused in words no client reads as too large a window, and a shared one is not`(): Unit =
        runBlocking {
            val relay = relay(budget = 2 * one)
            val client = Client(relay)
            client.opened("a", 1)
            client.opened("b", 2)
            val refusal = client.opened("c", 3)
            assertContains(refusal, """["NEG-ERR","c","error: ${NegSessions.OVER_BUDGET}""")
            assertFalse(NegErrMessage.isOverflow(refusal))
            assertContains(client.opened("d", 1), "NEG-MSG")
            // The refused session is over, and room given back is room at once.
            client.send("""["NEG-CLOSE","b"]""")
            assertContains(client.opened("c", 3), "NEG-MSG")
            assertEquals(2 * one, relay.negSessions.heldBytes)
        }

    @Test
    fun `a session replaced on its id gives back what it held`(): Unit =
        runBlocking {
            val relay = relay(budget = one)
            val client = Client(relay)
            for (set in 1..5) assertContains(client.opened("a", set), "NEG-MSG")
            assertEquals(one, relay.negSessions.heldBytes)
        }

    /** Its label read as JSON is NEG-CLOSE, and quartz ends the session for each. */
    @Test
    fun `a close is seen however it is spelled`(): Unit =
        runBlocking {
            val relay = relay()
            val client = Client(relay)
            for (close in listOf("""["NEG-CLOSE","a"]""", """ [ "NEG-CLOSE" , "a" ] """, """["\u004eEG-CLOSE","a"]""", """["NEG-CLOSE","\u0061"]""", "[\n\"NEG-CLOSE\",\"a\"]")) {
                client.opened("a", 1)
                client.send(close)
                assertEquals(held(client.session), relay.negSessions.heldBytes, close)
                assertEquals(0, relay.negSessions.heldBytes, close)
            }
        }

    @Test
    fun `a session closed while its snapshot is built holds nothing after`(): Unit =
        runBlocking {
            val relay = relay()
            val client = Client(relay)
            val asked = CompletableDeferred<Unit>()
            val go = CompletableDeferred<Unit>()
            building = {
                asked.complete(Unit)
                go.await()
            }
            client.send(open("a", 1))
            asked.await()
            client.send("""["NEG-CLOSE","a"]""")
            go.complete(Unit)
            building = {}
            client.opened("b", 2)
            assertEquals(one, relay.negSessions.heldBytes)
        }

    @Test
    fun `one connection's opens are built a few at a time, and another's does not wait for them all`(): Unit =
        runBlocking {
            val relay = relay()
            val hog = Client(relay)
            val go = Channel<Unit>(Channel.UNLIMITED)
            val asked = Collections.synchronizedList(mutableListOf<Long>())
            building = {
                asked += it.since!!
                go.receive()
            }
            for (set in 1..20) hog.send(open("a$set", set))
            await("the first builds") { asked.size == NegSessions.MIN_BUILDS }
            val other = Client(relay)
            other.send(open("b", 25))
            // One that is closed as it waits gives its place up. Opens reach the queue in any order.
            val waiting = (1L..20L).first { it !in asked }
            hog.send("""["NEG-CLOSE","a$waiting"]""")
            delay(100)
            assertEquals(NegSessions.MIN_BUILDS, builds.get())
            repeat(2) { go.send(Unit) }
            await("the other connection's turn") { 25L in asked }
            repeat(30) { go.send(Unit) }
            await("every open left") { relay.negSessions.heldBytes == 20 * one }
            assertTrue(waiting !in asked)
        }

    /** The turn is the walk's: quartz answers these two from one it has, or one already running. */
    @Test
    fun `a cached set and a joined walk wait for no turn`(): Unit =
        runBlocking {
            val relay = relay()
            Client(relay).opened("cached", 1)
            val go = CompletableDeferred<Unit>()
            val walks = AtomicInteger()
            building = {
                walks.incrementAndGet()
                go.await()
            }
            val hog = Client(relay)
            for (set in 2..3) hog.send(open("a$set", set))
            await("both turns taken") { walks.get() == NegSessions.MIN_BUILDS }
            assertContains(Client(relay).opened("cached", 1), "NEG-MSG")

            val joining = List(5) { Client(relay) }
            joining.forEach { it.send(open("joined", 2)) }
            delay(100)
            go.complete(Unit)
            joining.forEach { client -> await("a joined answer") { client.out.any { "NEG-MSG" in it } } }
            assertEquals(NegSessions.MIN_BUILDS, walks.get())
        }

    @Test
    fun `the sets being built fit the budget, and are never more than the store walks well`() {
        assertEquals(3, NegSessions.buildsFor(budget = 132_000_000, maxSyncEvents = 1_000_000))
        assertEquals(NegSessions.MAX_BUILDS, NegSessions.buildsFor(budget = 4_400_000_000, maxSyncEvents = 1_000_000))
        assertEquals(NegSessions.MIN_BUILDS, NegSessions.buildsFor(budget = 44_000_000, maxSyncEvents = 1_000_000))
        assertEquals(NegSessions.MIN_BUILDS, NegSessions.buildsFor(budget = 0, maxSyncEvents = 0))
    }

    @Test
    fun `an open that got no snapshot leaves nothing behind`(): Unit =
        runBlocking {
            val client = Client(relay())
            assertContains(client.opened("a", TOO_LARGE.toInt()), "blocked: too many query results")
            assertContains(client.opened("b", FAILING.toInt()), "error: ")
            assertEquals(0, tracked(client.session))
        }

    /** What quartz asks the policy as it opens a session; the filter it then asks a snapshot of. */
    private fun NegSessions.Connection.accepted(sub: String): Filter = (accept(NegOpenCmd(sub, Filter(), first)) as PolicyResult.Accepted).cmd.filter

    /** Quartz can still be answering a message of the old session while it takes the open that replaces it. */
    @Test
    fun `a replaced session's last error does not end the one that replaced it`() {
        val relay = relay()
        val session = Client(relay).session
        val connection = NegSessions.of(session.policy)!!
        assertTrue(connection.hold(connection.accepted("a"), snapshot()))
        val second = connection.accepted("a")
        connection.sent(NegErrMessage("a", "PROTOCOL-ERROR"))
        assertTrue(connection.hold(second, snapshot()))
        assertEquals(one, relay.negSessions.heldBytes)
        connection.sent(NegErrMessage("a", "PROTOCOL-ERROR"))
        assertEquals(0, relay.negSessions.heldBytes)
    }

    /** A disconnect lands on another thread than the command it cuts off, which then holds for nobody. */
    @Test
    fun `an open still running as its connection ends counts nothing`() {
        val relay = relay()
        val session = Client(relay).session
        val connection = NegSessions.of(session.policy)!!
        session.close()
        assertTrue(connection.hold(connection.accepted("a"), snapshot()))
        assertEquals(0, relay.negSessions.heldBytes)
    }

    /** Past quartz's own cap the open is dropped with a NOTICE, and the session it would have replaced ends. */
    @Test
    fun `an open past the connection's own cap leaves nothing to count`(): Unit =
        runBlocking {
            val relay = relay(perConnection = 2)
            val client = Client(relay)
            client.opened("a", 1)
            client.opened("b", 2)
            repeat(50) { client.send(open("over$it", 3 + it)) }
            assertEquals(50, client.out.count { "too many concurrent NEG requests" in it })
            assertEquals(2 * one, relay.negSessions.heldBytes)
            assertEquals(2, tracked(client.session))
        }

    @Test
    fun `a session nobody answers is ended and told so, and one in use or still being built is not`(): Unit =
        runBlocking(Dispatchers.Default) {
            val relay = relay(idleMs = 1_000)
            val client = Client(relay)
            val built = CompletableDeferred<Unit>()
            building = { if (it.since == 3L) built.await() }
            client.opened("forgotten", 1)
            client.opened("used", 2)
            client.send(open("building", 3))
            client.endIdle()
            assertEquals(2 * one, relay.negSessions.heldBytes, "nothing is idle yet")

            delay(1_100)
            val before = client.out.size
            client.send("""["NEG-MSG","used","$first"]""")
            assertContains(client.out.drop(before).single(), "NEG-MSG")
            client.endIdle()
            assertEquals("""["NEG-ERR","forgotten","${NegSessions.IDLE}"]""", client.out.last())
            assertFalse(NegErrMessage.isOverflow(NegSessions.IDLE))
            assertEquals(one, relay.negSessions.heldBytes)
            assertEquals(setOf<Any?>("used", "building"), registry(client.session).keys)

            built.complete(Unit)
            await("the slow one's first answer") { client.out.any { "NEG-MSG" in it && "building" in it } }
            client.endIdle()
            assertEquals(2 * one, relay.negSessions.heldBytes, "its time runs from its first answer")
            assertContains(client.opened("forgotten", 1), "NEG-MSG")
        }

    @Test
    fun `over a socket a forgotten session is ended and its connection goes on`() {
        val relay = relay(budget = one, idleMs = 300)
        val server = serveRelay(relay = relay, port = 0, nip11 = Nip11Info(), wait = false)
        try {
            val port =
                runBlocking {
                    server.engine
                        .resolvedConnectors()
                        .first()
                        .port
                }
            Socket().use {
                it.connect(InetSocketAddress("127.0.0.1", port), 5_000)
                it.soTimeout = 10_000
                upgrade(it, port)
                val client = RawWebSocket(it, port)
                client.text(open("a", 1))
                assertContains(client.textsUntil { seen -> seen.any { m -> "NEG-MSG" in m } }.last(), "\"a\"")
                assertEquals("""["NEG-ERR","a","${NegSessions.IDLE}"]""", client.textsUntil { seen -> seen.any { m -> "NEG-ERR" in m } }.last())
                assertEquals(0, relay.negSessions.heldBytes)
                client.text(open("b", 2))
                assertContains(client.textsUntil { seen -> seen.any { m -> "\"b\"" in m } }.last(), "NEG-MSG")
            }
        } finally {
            server.stopNow()
        }
    }

    /** The whole path, on a socket: each way a session ends there leaves room for the next under a budget of one. */
    @Test
    fun `over a socket every ending gives the budget back`() {
        val relay = relay(budget = one)
        val server = serveRelay(relay = relay, port = 0, nip11 = Nip11Info(), wait = false)
        try {
            val port =
                runBlocking {
                    server.engine
                        .resolvedConnectors()
                        .first()
                        .port
                }

            fun <T> socket(block: (RawWebSocket) -> T): T =
                Socket().use {
                    it.connect(InetSocketAddress("127.0.0.1", port), 5_000)
                    it.soTimeout = 10_000
                    upgrade(it, port)
                    block(RawWebSocket(it, port))
                }

            fun RawWebSocket.answer(ask: String): String {
                text(ask)
                return textsUntil { seen -> seen.any { it.startsWith("[\"NEG-") } }.last()
            }
            socket { client ->
                assertContains(client.answer(open("a", 1)), "NEG-MSG")
                assertContains(client.answer(open("b", 2)), "NEG-ERR")
                // Not a message negentropy can read: the relay ends the session itself.
                assertContains(client.answer("""["NEG-MSG","a","61ffffffffffffffffffffffffffff"]"""), "PROTOCOL-ERROR")
                assertEquals(0, relay.negSessions.heldBytes)
                assertContains(client.answer(open("b", 2)), "NEG-MSG")
                client.text("""["NEG-CLOSE","b"]""")
                assertContains(client.answer(open("c", 3)), "NEG-MSG")
            }
            // Dropped with its session open.
            runBlocking { await("the dropped connection's session to be given back") { relay.negSessions.heldBytes == 0L } }
            socket { assertContains(it.answer(open("a", 4)), "NEG-MSG") }
        } finally {
            server.stopNow()
        }
    }

    /** Quartz's own sessions are the truth: whatever clients do, the count comes to what those hold. */
    @Test
    fun `under any traffic the count comes to what quartz's sessions hold`(): Unit =
        runBlocking(Dispatchers.Default) {
            for (seed in 1..12) {
                building = { if (Random.nextInt(3) > 0) delay(Random.nextLong(4)) }
                val relay = relay(budget = if (seed % 2 == 0) 12 * one else Long.MAX_VALUE, perConnection = 6, idleMs = 1)
                val clients = List(8) { Client(relay) }
                clients
                    .mapIndexed { n, client ->
                        launch {
                            val random = Random(seed * 100 + n)
                            repeat(400) {
                                val sub = "s${random.nextInt(9)}"
                                when (random.nextInt(10)) {
                                    in 0..4 -> {
                                        client.send(open(sub, random.nextInt(30), if (random.nextInt(6) == 0) "61ffffffffffffffffffffffffffff" else first))
                                    }

                                    in 5..6 -> {
                                        client.send("""["NEG-CLOSE","$sub"]""")
                                    }

                                    in 7..8 -> {
                                        client.send("""["NEG-MSG","$sub","61ffffffffffffffffffffffffffff"]""")
                                    }

                                    else -> {
                                        delay(random.nextLong(3))
                                        client.endIdle()
                                    }
                                }
                            }
                        }
                    }.also { jobs ->
                        // Half the connections drop while their commands still run.
                        clients.take(4).forEach { client ->
                            launch {
                                delay(Random.nextLong(5, 60))
                                client.session.close()
                            }
                        }
                        jobs.joinAll()
                    }
                val live = clients.drop(4)
                await("every snapshot asked for") { builds.get() == 0 }
                await("the count to come to what the live sessions hold (seed $seed)") { relay.negSessions.heldBytes == held(*live.map { it.session }.toTypedArray()) }
                live.forEach { client -> await("no more sessions than quartz's (seed $seed)") { tracked(client.session) == registry(client.session).size } }
                live.forEach { it.session.close() }
                assertEquals(0, relay.negSessions.heldBytes, "seed $seed")
            }
        }

    private companion object {
        /** The filters the store refuses as too large, and fails on. */
        const val TOO_LARGE = 28L
        const val FAILING = 29L
    }

    // ---- what quartz holds, read out of it ------------------------------------

    private fun Any.field(name: String): Any? =
        generateSequence<Class<*>>(javaClass) { it.superclass }
            .firstNotNullOf { type -> type.declaredFields.firstOrNull { it.name == name } }
            .also { it.isAccessible = true }
            .get(this)

    private fun registry(session: RelaySession): Map<*, *> = HashMap(session.field("negentropy")!!.field("sessions") as Map<*, *>)

    private fun held(vararg sessions: RelaySession): Long {
        val snapshots = Collections.newSetFromMap(IdentityHashMap<Any, Boolean>())
        for (session in sessions) {
            for (entry in registry(session).values) {
                val open = entry!!.field("session") ?: continue
                snapshots += open.field("negentropy")!!.field("storage")!!
            }
        }
        return snapshots.size * one
    }

    private fun tracked(session: RelaySession): Int = (NegSessions.of(session.policy)!!.field("sessions") as Map<*, *>).size
}
