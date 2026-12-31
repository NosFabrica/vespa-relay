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
import com.nosfabrica.vespa.relay.ingest.MirrorDelete
import com.nosfabrica.vespa.relay.server.config.mirrorIngestFromEnv
import com.nosfabrica.vespa.relay.server.config.publisherIngestFromEnv
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.core.hexToByteArray
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import com.vitorpamplona.quartz.nip01Core.relay.server.RelaySession
import com.vitorpamplona.quartz.nip01Core.relay.server.backend.EventIngest
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerSync
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import com.vitorpamplona.quartz.nip19Bech32.toNpub
import com.vitorpamplona.quartz.nip42RelayAuth.RelayAuthEvent
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import java.util.Collections
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

/** What a connection signed in as a listed key publishes gets the publisher lane's queue, and nothing else that a client lacks. */
class PublisherLaneTest {
    private val relayUrl = RelayUrlNormalizer.normalize("ws://localhost:7777")
    private val relayKey = NostrSignerSync()
    private val publisherKey = NostrSignerSync()
    private val secondPublisher = NostrSignerSync()
    private val someone = NostrSignerSync()

    /** Remembers what it was handed, and answers at once unless [holding]. */
    private class Recording(
        private val holding: Boolean = false,
    ) : EventIngest {
        val ids: MutableList<String> = Collections.synchronizedList(mutableListOf())

        override suspend fun submit(
            event: Event,
            skipVerify: Boolean,
            onComplete: (IEventStore.InsertOutcome) -> Unit,
        ) {
            ids += event.id
            if (!holding) onComplete(IEventStore.InsertOutcome.Accepted)
        }

        override fun hasBacklog() = false

        override fun close() = Unit
    }

    private val clients = Recording()
    private val mirror = Recording()
    private val publisher = Recording()

    private fun server(
        lane: PublisherLane? = PublisherLane(setOf(publisherKey.pubKey, secondPublisher.pubKey), publisher),
        kindDeny: Set<Int> = emptySet(),
    ) = NostrRelayServer(
        NostrSemanticsStore(InMemoryEventIndex(), relay = relayUrl),
        relayUrl,
        requireReadLens = false,
        kindDeny = kindDeny,
        ingest = clients,
        mirrorLane = MirrorLane(relayKey.pubKey, mirror),
        publisherLane = lane,
    )

    /** A connection, signed in as each of [signers]. */
    private fun connect(
        server: NostrRelayServer,
        vararg signers: NostrSignerSync,
    ): Pair<RelaySession, MutableList<String>> {
        val out = Collections.synchronizedList(mutableListOf<String>())
        val session = server.connect { out.add(it) }
        for (signer in signers) {
            val challenge = awaitMessage(out) { it.startsWith("""["AUTH",""") }.substringAfter("""["AUTH","""").substringBefore('"')
            val auth = signer.sign(RelayAuthEvent.build(relayUrl, challenge))
            runBlocking { session.receive("""["AUTH",${auth.toJson()}]""") }
            awaitMessage(out) { it.startsWith("""["OK","${auth.id}",true""") }
        }
        return session to out
    }

    private fun publish(
        session: Pair<RelaySession, MutableList<String>>,
        event: Event,
    ): String {
        runBlocking { session.first.receive("""["EVENT",${event.toJson()}]""") }
        return awaitMessage(session.second) { it.startsWith("""["OK","${event.id}"""") }
    }

    private fun note(
        content: String,
        kind: Int = 1,
    ): Event = someone.sign(1_700_000_000L, kind, emptyArray(), content)

    private fun <T> NostrRelayServer.use(block: (NostrRelayServer) -> T): T =
        try {
            block(this)
        } finally {
            close()
        }

    @Test
    fun `each connection's events queue by who it signed in as`() =
        server().use { server ->
            val listed = note("a score written by another key")
            val alsoListed = note("from the second listed key")
            val mirrored = note("mirrored")
            val unsigned = note("nobody signed in")
            val unlisted = note("signed in, not listed")
            publish(connect(server, publisherKey), listed)
            publish(connect(server, secondPublisher), alsoListed)
            publish(connect(server, relayKey), mirrored)
            publish(connect(server), unsigned)
            publish(connect(server, someone), unlisted)

            assertEquals(listOf(listed.id, alsoListed.id), publisher.ids.toList())
            assertEquals(listOf(mirrored.id), mirror.ids.toList())
            assertEquals(listOf(unsigned.id, unlisted.id), clients.ids.toList())
        }

    @Test
    fun `a connection signed in as the relay's key too writes on the mirror lane and leaves no tag behind`() {
        val lane = PublisherLane(setOf(publisherKey.pubKey), publisher)
        server(lane).use { server ->
            val event = note("signed in twice")
            publish(connect(server, publisherKey, relayKey), event)
            assertEquals(listOf(event.id), mirror.ids.toList())
            assertTrue(publisher.ids.isEmpty())
            assertEquals(0, lane.pending)
        }
    }

    @Test
    fun `a refused event reaches no lane and leaves no tag`() {
        val lane = PublisherLane(setOf(publisherKey.pubKey), publisher)
        server(lane, kindDeny = setOf(7)).use { server ->
            assertTrue(",false" in publish(connect(server, publisherKey), note("+", kind = 7)))
            assertTrue(publisher.ids.isEmpty() && clients.ids.isEmpty())
            assertEquals(0, lane.pending)
        }
    }

    @Test
    fun `a client's copy of an event the publisher sends keeps to the clients' lane`() =
        server().use { server ->
            val both = note("both ways")
            publish(connect(server, publisherKey), both)
            publish(connect(server), both)
            assertEquals(listOf(both.id), publisher.ids.toList())
            assertEquals(listOf(both.id), clients.ids.toList())
        }

    @Test
    fun `an event the lane writes reaches a live subscriber once`() =
        server().use { server ->
            val reader = connect(server)
            runBlocking { reader.first.receive("""["REQ","live",{"kinds":[1],"since":1699999999}]""") }
            awaitMessage(reader.second) { it.startsWith("""["EOSE","live"""") }
            val connection = connect(server, publisherKey)
            val first = note("first")
            val last = note("last")
            publish(connection, first)
            publish(connection, last)
            // Delivered in order, so by the last one any second copy of the first has come too.
            awaitMessage(reader.second) { it.startsWith("""["EVENT","live",""") && last.id in it }
            assertEquals(1, reader.second.count { it.startsWith("""["EVENT","live",""") && first.id in it })
        }

    @Test
    fun `more unanswered publishes than a client may have are not held back`() {
        val held = Recording(holding = true)
        server(PublisherLane(setOf(publisherKey.pubKey), held)).use { server ->
            val connection = connect(server, publisherKey)
            val events = (0..2 * PublishSlots.DEFAULT_PER_CONNECTION).map { note("score $it") }
            runBlocking { withTimeout(20_000) { for (e in events) connection.first.receive("""["EVENT",${e.toJson()}]""") } }
            assertEquals(events.map { it.id }, held.ids.toList())
            assertEquals(0L, server.publishGate.waited)
        }
    }

    @Test
    fun `a mirror delete signed by a publisher's key is refused and deletes nothing`() =
        server().use { server ->
            val purged = mutableListOf<Filter>()
            server.eventCommandHandler = ProtectedEventAnswer(MirrorDeleteHandler(relayKey.pubKey, purge = { purged += it }))
            val request = publisherKey.sign(MirrorDelete.template(Filter(ids = listOf("a".repeat(64)))))
            assertTrue(",false,\"restricted:" in publish(connect(server, publisherKey), request))
            assertTrue(purged.isEmpty())
        }

    private fun npub(key: NostrSignerSync) = key.pubKey.hexToByteArray().toNpub()

    @Test
    fun `an empty list runs no lane, and a listed key takes the mirror lane's defaults with a wider batch`() {
        assertNull(publisherIngestFromEnv(emptyMap(), self = relayKey.pubKey))
        assertNull(publisherIngestFromEnv(mapOf("RELAY_PUBLISHER_PUBKEYS" to " "), self = null))
        server(lane = null).use { server ->
            val event = note("no lane configured")
            publish(connect(server, publisherKey), event)
            assertEquals(listOf(event.id), clients.ids.toList())
        }

        val env = mapOf("RELAY_PUBLISHER_PUBKEYS" to "${npub(publisherKey)}, ${npub(secondPublisher)}")
        val read = assertNotNull(publisherIngestFromEnv(env, self = null))
        assertEquals(setOf(publisherKey.pubKey, secondPublisher.pubKey), read.pubkeys)
        assertEquals(mirrorIngestFromEnv(emptyMap()).copy(batch = 2_000, queue = 4_000), read.tuning)
        assertEquals(50, publisherIngestFromEnv(env + ("RELAY_PUBLISHER_INGEST_BATCH" to "50"), self = null)?.tuning?.batch)
    }

    @Test
    fun `the relay's own key, an unreadable key and a bad shape each stop the boot`() {
        val own = assertFailsWith<IllegalStateException> { publisherIngestFromEnv(mapOf("RELAY_PUBLISHER_PUBKEYS" to npub(relayKey)), self = relayKey.pubKey) }
        assertTrue("mirror lane" in own.message.orEmpty(), own.message)
        assertFailsWith<IllegalArgumentException> { publisherIngestFromEnv(mapOf("RELAY_PUBLISHER_PUBKEYS" to publisherKey.pubKey), self = null) }
        assertFailsWith<IllegalStateException> { publisherIngestFromEnv(mapOf("RELAY_PUBLISHER_INGEST_BATCH" to "0"), self = null) }
    }
}
