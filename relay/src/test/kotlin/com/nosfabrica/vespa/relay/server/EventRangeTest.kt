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
import com.nosfabrica.vespa.relay.ingest.refused.PermanentRefusals
import com.nosfabrica.vespa.relay.peers.RelayWriter
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.PublishResult
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import com.vitorpamplona.quartz.nip01Core.relay.server.backend.EventIngest
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerSync
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import com.vitorpamplona.quartz.nip42RelayAuth.RelayAuthEvent
import kotlinx.coroutines.runBlocking
import java.util.Collections
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertIs
import kotlin.test.assertTrue

/** Kinds and dates no event can carry are refused, on the clients' lane and the mirror's alike. */
class EventRangeTest {
    private val relayUrl = RelayUrlNormalizer.normalize("ws://localhost:7777")
    private val store = NostrSemanticsStore(InMemoryEventIndex(), relay = relayUrl)
    private val relayKey = NostrSignerSync()
    private val signer = NostrSignerSync()

    /** The mirror lane's ingest, writing through the store. */
    private val mirrored = Collections.synchronizedList(mutableListOf<String>())
    private val lane =
        MirrorLane(
            relayKey.pubKey,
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
            },
        )

    /** As production builds it, so what holds here holds with nothing configured. */
    private val server = NostrRelayServer(store, relayUrl, mirrorLane = lane)
    private val unlimited = NostrRelayServer(store, relayUrl, rejectFutureSeconds = 0)

    @AfterTest
    fun tearDown() {
        server.close()
        unlimited.close()
    }

    private fun now() = System.currentTimeMillis() / 1000

    private fun event(
        kind: Int = 1,
        createdAt: Long = now(),
    ): Event = signer.sign(createdAt, kind, emptyArray(), "kind $kind at $createdAt")

    /** The relay's `OK` for [event] as (accepted, message), published signed in as [signedInAs] when given. */
    private fun publish(
        event: Event,
        to: NostrRelayServer = server,
        signedInAs: NostrSignerSync? = null,
    ): Pair<Boolean, String> =
        runBlocking {
            val out = Collections.synchronizedList(mutableListOf<String>())
            val session = to.connect { out.add(it) }
            try {
                if (signedInAs != null) {
                    val challenge = awaitMessage(out) { it.startsWith("""["AUTH",""") }.substringAfter("""["AUTH","""").substringBefore('"')
                    val auth = signedInAs.sign(RelayAuthEvent.build(relayUrl, challenge))
                    session.receive("""["AUTH",${auth.toJson()}]""")
                    awaitMessage(out) { it.startsWith("""["OK","${auth.id}",true""") }
                }
                session.receive("""["EVENT",${event.toJson()}]""")
                val answer = awaitMessage(out) { it.startsWith("""["OK","${event.id}",""") }.substringAfter("""["OK","${event.id}",""")
                answer.startsWith("true") to answer.substringAfter(",\"").removeSuffix("\"]")
            } finally {
                session.close()
            }
        }

    private fun stored(event: Event): Boolean = runBlocking { store.count(Filter(ids = listOf(event.id))) } == 1

    private fun assertAccepted(
        event: Event,
        to: NostrRelayServer = server,
    ) {
        val (accepted, message) = publish(event, to)
        assertTrue(accepted, "kind ${event.kind} at ${event.createdAt} should be accepted: $message")
        assertTrue(stored(event), "kind ${event.kind} at ${event.createdAt} should be stored")
    }

    private fun assertRefused(
        event: Event,
        message: String,
        to: NostrRelayServer = server,
    ) {
        assertEquals(false to message, publish(event, to))
        assertFalse(stored(event), "a refused event must not be stored")
    }

    @Test
    fun `a kind is accepted from 0 to 65535 and refused outside`() {
        for (kind in listOf(0, 65_535)) assertAccepted(event(kind))
        for (kind in listOf(-1, 65_536, 70_000, Int.MIN_VALUE, Int.MAX_VALUE)) assertRefused(event(kind), "invalid: kind $kind is not between 0 and 65535")
    }

    @Test
    fun `a negative date is refused whatever the future limit, and the epoch is not`() {
        assertAccepted(event(createdAt = 0))
        for (at in listOf(-1L, Long.MIN_VALUE)) {
            assertRefused(event(createdAt = at), "invalid: created_at is negative")
            assertRefused(event(createdAt = at), "invalid: created_at is negative", to = unlimited)
        }
    }

    @Test
    fun `a date is accepted up to fifteen minutes ahead with nothing configured`() {
        // Seconds pass between the signature and the check, so each side stands clear of the edge.
        assertAccepted(event(createdAt = now() + 890))
        val (accepted, message) = publish(event(createdAt = now() + 960))
        assertFalse(accepted)
        assertTrue(message.startsWith("invalid: created_at is "), message)
        assertTrue(message.endsWith("(max 900)"), message)
    }

    @Test
    fun `the largest date there is does not overflow past the limit`() {
        val last = event(createdAt = Long.MAX_VALUE)
        assertFalse(publish(last).first)
        assertFalse(stored(last))
    }

    @Test
    fun `a zero future limit accepts any date`() = assertAccepted(event(createdAt = now() + 86_400), to = unlimited)

    /**
     * What the sync makes of each answer: a verdict, so its band closes, and for good only where no later
     * retry could pass, so an event dated ahead is stored once its date is near.
     */
    @Test
    fun `the mirror lane refuses the same, and only a future date may be offered again`() {
        val current = event()
        assertTrue(publish(current, signedInAs = relayKey).first)
        assertEquals(listOf(current.id), mirrored.toList(), "signed in as the relay, on the mirror lane")

        val refused = listOf(event(kind = 70_000) to true, event(createdAt = -1) to true, event(createdAt = now() + 3_600) to false)
        for ((event, forGood) in refused) {
            val (accepted, message) = publish(event, signedInAs = relayKey)
            assertFalse(accepted, message)
            val outcome = assertIs<IEventStore.InsertOutcome.Rejected>(RelayWriter.outcomeOf(PublishResult(false, message)), "a verdict, not a failure that holds the band open: $message")
            assertEquals(forGood, PermanentRefusals.isRelayPolicy(outcome.reason), "'$message' for good")
        }
        assertEquals(listOf(current.id), mirrored.toList(), "nothing refused reached the lane")
    }
}
