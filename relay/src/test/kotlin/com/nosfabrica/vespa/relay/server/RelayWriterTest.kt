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
import com.nosfabrica.vespa.relay.ingest.IngestPipeline
import com.nosfabrica.vespa.relay.ingest.IngestTuning
import com.nosfabrica.vespa.relay.ingest.note
import com.nosfabrica.vespa.relay.peers.RelayWriter
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.crypto.KeyPair
import com.vitorpamplona.quartz.nip01Core.crypto.verify
import com.vitorpamplona.quartz.nip01Core.relay.commands.toClient.OkMessage
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import com.vitorpamplona.quartz.nip01Core.relay.server.EventCommandHandler
import com.vitorpamplona.quartz.nip01Core.relay.server.backend.EventIngest
import com.vitorpamplona.quartz.nip01Core.relay.server.backend.RequestContext
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerInternal
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerSync
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import okhttp3.Dns
import java.net.InetAddress
import java.net.ServerSocket
import java.net.UnknownHostException
import java.util.Collections
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

/**
 * The sync's writes over a real socket: signed in as the relay's key on an address the relay does
 * not know itself by, onto the mirror lane, with the OKs read back as the store's own outcomes.
 */
class RelayWriterTest {
    // What the relay calls itself is not what the writer dials, as on compose (ws://relay:7777).
    private val relayUrl = RelayUrlNormalizer.normalize("wss://relay.example.com/")
    private val relayKey = NostrSignerInternal(KeyPair())
    private val someone = NostrSignerSync()
    private val store = NostrSemanticsStore(InMemoryEventIndex(), relay = relayUrl)
    private val mirrored: MutableList<String> = Collections.synchronizedList(mutableListOf())

    /** The mirror lane's ingest: writes through the store and remembers what reached it. */
    private val mirror =
        object : EventIngest {
            override suspend fun submit(
                event: Event,
                skipVerify: Boolean,
                onComplete: (IEventStore.InsertOutcome) -> Unit,
            ) {
                mirrored += event.id
                onComplete(store.batchInsert(listOf(event)).single())
            }

            override fun hasBacklog() = false

            override fun close() = Unit
        }

    /**
     * The delete hook, read on every request. A session takes the relay's handler once, when it
     * connects, and the writer dials in its constructor: setting the relay's own field in a test
     * body leaves a socket that is already open running the old hook.
     */
    @Volatile private var deleteHook: EventCommandHandler? = MirrorDeleteHandler(relayKey.pubKey, purge = { filter -> store.delete(filter) })

    private val relay =
        NostrRelayServer(store, relayUrl, limits = SMALL_MESSAGES, kindDeny = setOf(7), mirrorLane = MirrorLane(relayKey.pubKey, mirror)).also {
            it.eventCommandHandler =
                object : EventCommandHandler {
                    override suspend fun handle(
                        event: Event,
                        ctx: RequestContext,
                    ): OkMessage? = deleteHook?.handle(event, ctx)
                }
        }
    private val server = serveRelay(relay = relay, port = 0, nip11 = Nip11Info(), limits = SMALL_MESSAGES, wait = false)
    private val port =
        runBlocking {
            server.engine
                .resolvedConnectors()
                .first()
                .port
        }
    private val scope = CoroutineScope(Dispatchers.IO + SupervisorJob())
    private val writer = RelayWriter(RelayUrlNormalizer.normalize("ws://127.0.0.1:$port"), relayUrl, relayKey, scope)

    @AfterTest
    fun stop() {
        writer.close()
        scope.cancel()
        server.stopNow()
        relay.close()
    }

    private fun stored(): Set<String> = runBlocking { store.query<Event>(Filter(kinds = listOf(1))).map { it.id }.toSet() }

    @Test
    fun `a batch lands on the mirror lane, and a resend comes back as the store's duplicate`() {
        val notes = (1..5).map(someone::note)
        val first = runBlocking { writer.batchInsert(notes) }
        assertEquals(List(5) { IEventStore.InsertOutcome.Accepted }, first)
        assertTrue(writer.signedIn(), "signed in for the relay's own address, though dialled on another")
        assertEquals(0L, writer.unsignedBatches.get())
        assertEquals(notes.map { it.id }.toSet(), mirrored.toSet(), "every event through the mirror lane")
        assertEquals(notes.map { it.id }.toSet(), stored())

        val again = runBlocking { writer.batchInsert(notes) }
        assertTrue(again.all { it is IEventStore.InsertOutcome.Rejected && it.reason.startsWith("duplicate:") }, "a resend: $again")
    }

    @Test
    fun `the relay's mirror lane checks the signature the sync left to it`() {
        // The lane as RelayMain builds it, a verifying pipeline, rather than this class's recorder.
        val laneStore = NostrSemanticsStore(InMemoryEventIndex(), relay = relayUrl)
        val laneScope = CoroutineScope(Dispatchers.IO + SupervisorJob())
        val lane = IngestPipeline(laneStore, IngestTuning(concurrency = 1, batch = 100), audit = null, servingPressure = null, scope = laneScope, logPrefix = "relay").also(IngestPipeline::start)
        val verifying = NostrRelayServer(laneStore, relayUrl, mirrorLane = MirrorLane(relayKey.pubKey, lane))
        val laneServer = serveRelay(relay = verifying, port = 0, nip11 = Nip11Info(), wait = false)
        val lanePort =
            runBlocking {
                laneServer.engine
                    .resolvedConnectors()
                    .first()
                    .port
            }
        val toLane = RelayWriter(RelayUrlNormalizer.normalize("ws://127.0.0.1:$lanePort"), relayUrl, relayKey, scope)
        try {
            val good = someone.note(1)
            val signed = someone.note(2)
            // Same id, junk signature: what the sync now forwards without a check of its own.
            val forged = Event(signed.id, signed.pubKey, signed.createdAt, signed.kind, signed.tags, signed.content, "f".repeat(128))
            val outcomes = runBlocking { toLane.batchInsert(listOf(good, forged)) }
            assertEquals(IEventStore.InsertOutcome.Accepted, outcomes[0])
            assertEquals(IEventStore.InsertOutcome.Rejected("invalid: bad signature or id"), outcomes[1])
            assertTrue(toLane.signedIn(), "on the mirror lane, signed in")
            awaitCounted(lane, 2)
            assertEquals(1L to 1L, lane.accepted.get() to lane.rejected.get(), "both through the lane's pipeline")
            assertEquals(setOf(good.id), runBlocking { laneStore.query<Event>(Filter(kinds = listOf(1))).map { it.id }.toSet() })
        } finally {
            toLane.close()
            laneServer.stopNow()
            verifying.close()
            lane.close()
            laneScope.cancel()
        }
    }

    @Test
    fun `a policy refusal is the store's refusal, and insert throws on it`() {
        val reaction = someone.sign<Event>(1_700_000_000L, 7, emptyArray(), "+")
        val outcome = runBlocking { writer.batchInsert(listOf(reaction)) }.single()
        assertTrue(outcome is IEventStore.InsertOutcome.Rejected && outcome.reason.startsWith("blocked:"), "denied kind: $outcome")
        assertFailsWith<IllegalStateException> { runBlocking { writer.insert(reaction) } }
        runBlocking { writer.insert(someone.note(9)) }
        assertTrue(someone.note(9).id in stored())
    }

    @Test
    fun `a refused event leaves the writer's outbox, so a long-lived socket holds nothing it was answered`() {
        // Quartz used to keep an OK-false event pending until three refusals, which only reconnects produce.
        val reactions = (1..50).map { someone.sign<Event>(1_700_000_000L + it, 7, emptyArray(), "+") }
        val outcomes = runBlocking { writer.batchInsert(reactions) }
        assertTrue(outcomes.all { it is IEventStore.InsertOutcome.Rejected }, "all refused: $outcomes")
        assertEquals(0, writer.pendingInOutbox())
    }

    @Test
    fun `the socket outlives the quiet between two batches, so the next one needs no new sign-in`() {
        runBlocking { writer.batchInsert(listOf(someone.note(1))) }
        assertTrue(writer.signedIn())
        // Well past Quartz's 300ms pool sample, which drops a relay nothing holds; a redial would
        // reset the NIP-42 state with the socket.
        Thread.sleep(1_500)
        assertTrue(writer.signedIn(), "still the same signed-in socket")
        runBlocking { writer.batchInsert(listOf(someone.note(2))) }
        assertEquals(0L, writer.unsignedBatches.get())
    }

    @Test
    fun `a delete goes as a signed request and the relay purges exactly its ids`() {
        val notes = (1..3).map(someone::note)
        runBlocking { writer.batchInsert(notes) }
        runBlocking { writer.delete(Filter(kinds = listOf(1), ids = listOf(notes[0].id, notes[2].id))) }
        assertEquals(setOf(notes[1].id), stored())
    }

    @Test
    fun `a relay without the delete hook fails the delete instead of answering it done`() {
        // It takes the request for an ordinary ephemeral event and answers OK true, deleting nothing.
        deleteHook = null
        val notes = (1..2).map(someone::note)
        runBlocking { writer.batchInsert(notes) }
        val failure = assertFailsWith<IllegalStateException> { runBlocking { writer.delete(Filter(ids = listOf(notes[0].id))) } }
        assertTrue("deleted nothing" in failure.message.orEmpty(), failure.message)
        assertEquals(notes.map { it.id }.toSet(), stored())
    }

    @Test
    fun `a relay that comes back is signed in again within seconds, though its name did not resolve while it was down`() {
        // Compose's DNS forgets a stopped container, and Quartz reads a name that does not resolve as a
        // lapsed domain: its next dial goes five minutes out.
        val down = AtomicBoolean(false)
        val unresolved = AtomicInteger()
        val dns =
            Dns { host ->
                if (down.get()) {
                    unresolved.incrementAndGet()
                    throw UnknownHostException(host)
                }
                listOf(InetAddress.getLoopbackAddress())
            }
        val quick = RelayWriter(RelayUrlNormalizer.normalize("ws://relay.test:$port"), relayUrl, relayKey, scope, redialMs = 200, dns = dns)
        try {
            runBlocking { quick.batchInsert(listOf(someone.note(1))) }
            assertTrue(quick.signedIn())
            down.set(true)
            server.stopNow()
            // Until a redial has met the missing name, which is what sends Quartz's next one five minutes out.
            val gone = System.nanoTime()
            while (unresolved.get() == 0 && System.nanoTime() - gone < 20_000_000_000L) Thread.sleep(50)
            assertTrue(unresolved.get() > 0, "a dial met the missing name")
            assertFalse(quick.signedIn())
            down.set(false)
            val again = serveRelay(relay = relay, port = port, nip11 = Nip11Info(), wait = false)
            try {
                val back = System.nanoTime()
                while (!quick.signedIn() && System.nanoTime() - back < 3_000_000_000L) Thread.sleep(50)
                assertTrue(quick.signedIn(), "signed in again within 3 s of the relay listening, not five minutes")
                runBlocking { quick.batchInsert(listOf(someone.note(2))) }
                assertTrue(someone.note(2).id in mirrored, "and the next batch goes through the mirror lane")
            } finally {
                again.stopNow()
            }
        } finally {
            quick.close()
        }
    }

    @Test
    fun `a relay that does not answer fails the batch rather than refusing it`() {
        val closed = ServerSocket(0).use { it.localPort }
        val dead = RelayWriter(RelayUrlNormalizer.normalize("ws://127.0.0.1:$closed"), relayUrl, relayKey, scope, authWaitMs = 100, idleTimeoutMs = 1_000)
        try {
            val outcomes = runBlocking { dead.batchInsert(listOf(someone.note(1), someone.note(2))) }
            assertTrue(outcomes.all { it is IEventStore.InsertOutcome.Failed }, "a down relay is a failure, which withholds the band: $outcomes")
            assertEquals(0L, dead.unsignedBatches.get(), "nothing went out on the publishers' lane: nothing went out at all")
        } finally {
            dead.close()
        }
    }

    /** A relay whose mirror lane takes [perEventMs] over each event, so a busy writer's frames queue up on its socket. */
    private fun <T> withSlowRelay(
        perEventMs: Long,
        concurrentBatches: Int,
        body: (RelayWriter) -> T,
    ): T {
        val laneStore = NostrSemanticsStore(InMemoryEventIndex(), relay = relayUrl)
        val slow =
            object : EventIngest {
                override suspend fun submit(
                    event: Event,
                    skipVerify: Boolean,
                    onComplete: (IEventStore.InsertOutcome) -> Unit,
                ) {
                    delay(perEventMs)
                    // The production lane verifies what the sync left to it.
                    if (!event.verify()) return onComplete(IEventStore.InsertOutcome.Rejected("invalid: bad signature or id"))
                    onComplete(laneStore.batchInsert(listOf(event)).single())
                }

                override fun hasBacklog() = false

                override fun close() = Unit
            }
        val slowRelay = NostrRelayServer(laneStore, relayUrl, mirrorLane = MirrorLane(relayKey.pubKey, slow))
        val slowServer = serveRelay(relay = slowRelay, port = 0, nip11 = Nip11Info(), wait = false)
        val slowPort =
            runBlocking {
                slowServer.engine
                    .resolvedConnectors()
                    .first()
                    .port
            }
        val toSlow = RelayWriter(RelayUrlNormalizer.normalize("ws://127.0.0.1:$slowPort"), relayUrl, relayKey, scope, concurrentBatches = concurrentBatches)
        try {
            runBlocking { toSlow.batchInsert(listOf(someone.note(0))) }
            return body(toSlow)
        } finally {
            toSlow.close()
            slowServer.stopNow()
            slowRelay.close()
        }
    }

    @Test
    fun `copies of one event in concurrent batches all hear the relay's verdict however slowly it answers`() {
        // The same event from several upstreams lands in both ingest workers' batches before the relay answers.
        withSlowRelay(perEventMs = 500, concurrentBatches = 6) { toSlow ->
            val shared = someone.note(1)
            val outcomes =
                runBlocking {
                    (1..6).map { n -> async(Dispatchers.IO) { toSlow.batchInsert(listOf(shared, someone.note(10 + n))) } }.awaitAll().flatten()
                }
            assertTrue(outcomes.none { it is IEventStore.InsertOutcome.Failed }, "no copy is lost to the outbox: $outcomes")
            assertEquals(7, outcomes.count { it == IEventStore.InsertOutcome.Accepted }, "the event once, and each batch's own: $outcomes")
            assertEquals(0, toSlow.pendingInOutbox())
        }
    }

    @Test
    fun `concurrent batches of large events stay inside the socket's send queue`() {
        // OkHttp closes a socket whose queue passes 16 MiB, and the redial re-sends everything unanswered at once.
        val big = "x".repeat(120_000)
        withSlowRelay(perEventMs = 10, concurrentBatches = 3) { toSlow ->
            val outcomes =
                runBlocking {
                    (0 until 3).map { b -> async(Dispatchers.IO) { toSlow.batchInsert((1..100).map { someone.sign(1_700_000_000L + b * 100 + it, 1, emptyArray(), big + "$b-$it") }) } }.awaitAll().flatten()
                }
            assertEquals(List(300) { IEventStore.InsertOutcome.Accepted }, outcomes)
        }
    }

    @Test
    fun `an event over the relay's message limit is refused here and costs the socket nothing`() {
        // Past three times the limit the relay drops the socket, and the redial re-sends it with everything unanswered.
        val deadline = System.nanoTime() + 10_000_000_000L
        while (writer.statedMessageLimit() == null && System.nanoTime() < deadline) Thread.sleep(50)
        val limit = assertNotNull(writer.statedMessageLimit(), "the relay's NIP-11 limit was read")
        val huge = someone.sign<Event>(1_700_000_000L, 1, Array(100) { arrayOf("t", "x".repeat(10_000) + it) }, "huge")
        val outcomes = runBlocking { writer.batchInsert(listOf(someone.note(1), huge, someone.note(2))) }
        assertEquals(
            listOf(IEventStore.InsertOutcome.Accepted, IEventStore.InsertOutcome.Rejected("invalid: message too large (max $limit)"), IEventStore.InsertOutcome.Accepted),
            outcomes,
        )
        assertEquals(setOf(someone.note(1).id, someone.note(2).id), stored())
    }

    @Test
    fun `a genuine copy is not refused for a forged one sent ahead of it`() {
        withSlowRelay(perEventMs = 500, concurrentBatches = 2) { toSlow ->
            val genuine = someone.note(1)
            val forged = Event(genuine.id, genuine.pubKey, genuine.createdAt, genuine.kind, genuine.tags, genuine.content, "f".repeat(128))
            val (forgedOutcome, genuineOutcome) =
                runBlocking {
                    val first = async(Dispatchers.IO) { toSlow.batchInsert(listOf(forged)).single() }
                    // The forged copy on the socket first, so the genuine one finds it in flight.
                    withTimeout(10_000) { while (toSlow.pendingInOutbox() == 0) delay(5) }
                    first to async(Dispatchers.IO) { toSlow.batchInsert(listOf(genuine)).single() }
                }.let { (a, b) -> runBlocking { a.await() to b.await() } }
            assertEquals(IEventStore.InsertOutcome.Rejected("invalid: bad signature or id"), forgedOutcome)
            assertEquals(IEventStore.InsertOutcome.Accepted, genuineOutcome, "the genuine copy went out on its own")
        }
    }

    @Test
    fun `an event whose padded signature puts it over the limit is refused here too`() {
        val deadline = System.nanoTime() + 10_000_000_000L
        while (writer.statedMessageLimit() == null && System.nanoTime() < deadline) Thread.sleep(50)
        val limit = assertNotNull(writer.statedMessageLimit())
        val genuine = someone.note(1)
        // The id is checked against the content; the signature is left to the relay, so its length is anyone's.
        val padded = Event(genuine.id, genuine.pubKey, genuine.createdAt, genuine.kind, genuine.tags, genuine.content, "f".repeat(3 * limit + 100))
        val outcomes = runBlocking { writer.batchInsert(listOf(padded, someone.note(2))) }
        assertEquals(listOf(IEventStore.InsertOutcome.Rejected("invalid: message too large (max $limit)"), IEventStore.InsertOutcome.Accepted), outcomes)
    }

    @Test
    fun `an event within the character limit but over the socket's byte queue is refused here`() {
        // 6M CJK characters: inside the relay's default 15.7M-character limit, but ~18 MB in UTF-8, so past
        // OkHttp's 16 MiB send queue. The character-based limit alone would wave it through and drop the socket.
        val multibyte = "\u3042".repeat(6_000_000)
        withSlowRelay(perEventMs = 1, concurrentBatches = 1) { toSlow ->
            val deadline = System.nanoTime() + 10_000_000_000L
            while (toSlow.statedMessageLimit() == null && System.nanoTime() < deadline) Thread.sleep(50)
            val limit = assertNotNull(toSlow.statedMessageLimit(), "the relay's NIP-11 limit was read")
            assertTrue(multibyte.length <= limit, "the event is within the $limit-character limit")
            val big = someone.sign<Event>(1_700_000_200L, 1, emptyArray(), multibyte)
            val outcomes = runBlocking { toSlow.batchInsert(listOf(big, someone.note(5))) }
            assertEquals(
                listOf(
                    IEventStore.InsertOutcome.Rejected("invalid: message too large for the upstream relay's ${RelayWriter.OKHTTP_SEND_QUEUE_BYTES}-byte send queue"),
                    IEventStore.InsertOutcome.Accepted,
                ),
                outcomes,
            )
        }
    }
}
