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
import com.nosfabrica.vespa.relay.ingest.refused.PermanentRefusals
import com.nosfabrica.vespa.relay.peers.RelayWriter
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.PublishResult
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerSync
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import com.vitorpamplona.quartz.nip42RelayAuth.RelayAuthEvent
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.cancel
import kotlinx.coroutines.runBlocking
import java.util.Collections
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertIs
import kotlin.test.assertTrue

/** The mirror may replace a replaceable this relay holds with its protected newer version (NIP-70), and store no other. */
class ProtectedUpdatesTest {
    private val relayUrl = RelayUrlNormalizer.normalize("ws://localhost:7777")
    private val relayKey = NostrSignerSync()
    private val author = NostrSignerSync()
    private val store = NostrSemanticsStore(InMemoryEventIndex(), relay = relayUrl)
    private val scope = CoroutineScope(Job())
    private val lane = pipeline("mirror")
    private val clients = pipeline("publishes")
    private val server =
        NostrRelayServer(store, relayUrl, requireReadLens = false, kindDeny = setOf(DENIED_KIND), ingest = clients, mirrorLane = MirrorLane(relayKey.pubKey, lane)).also {
            it.eventCommandHandler = ProtectedEventAnswer(mirrored = it.protectedUpdates(relayKey.pubKey))
        }

    private fun pipeline(name: String) = IngestPipeline(store, IngestTuning(concurrency = 1, batch = 100), audit = null, servingPressure = null, scope = scope, logPrefix = name).also { it.start() }

    @AfterTest
    fun tearDown() {
        server.close()
        scope.cancel()
        lane.close()
        clients.close()
    }

    private fun version(
        createdAt: Long,
        kind: Int = 0,
        d: String? = null,
        protect: Boolean = true,
    ): Event = author.sign(createdAt, kind, listOfNotNull(d?.let { arrayOf("d", it) }, if (protect) arrayOf("-") else null).toTypedArray(), "version $createdAt")

    /** The `OK` line [event] draws from a connection signed in as [signer]. */
    private fun publish(
        event: Event,
        signer: NostrSignerSync = relayKey,
    ): String =
        runBlocking {
            val out = Collections.synchronizedList(mutableListOf<String>())
            val session = server.connect { out.add(it) }
            try {
                val challenge = awaitMessage(out) { it.startsWith("""["AUTH",""") }.substringAfter("""["AUTH","""").substringBefore('"')
                val auth = signer.sign(RelayAuthEvent.build(relayUrl, challenge))
                session.receive("""["AUTH",${auth.toJson()}]""")
                awaitMessage(out) { it.startsWith("""["OK","${auth.id}",true""") }
                session.receive("""["EVENT",${event.toJson()}]""")
                awaitMessage(out) { it.startsWith("""["OK","${event.id}",""") }
            } finally {
                session.close()
            }
        }

    private fun stored(): List<String> = runBlocking { store.query<Event>(Filter(authors = listOf(author.pubKey))).map { it.id } }

    private fun hold(event: Event) = runBlocking { store.insert(event) }

    @Test
    fun `a protected newer version replaces the one held, through the mirror lane`() {
        hold(version(1_000, protect = false))
        val newer = version(2_000)
        val ok = publish(newer)
        assertTrue(",true," in ok, ok)
        assertEquals(listOf(newer.id), stored())
        assertEquals(1L, lane.accepted.get(), "written by the mirror's own pipeline")
    }

    @Test
    fun `an addressable is updated at its own address only`() {
        hold(version(1_000, kind = 30_023, d = "held", protect = false))
        val newer = version(2_000, kind = 30_023, d = "held")
        assertTrue(",true," in publish(newer))
        val other = publish(version(2_000, kind = 30_023, d = "never held"))
        assertTrue("restricted:" in other, other)
        assertEquals(listOf(newer.id), stored())
    }

    @Test
    fun `a version of nothing held is refused, finally for the walk but not for good`() {
        val first = version(2_000)
        val ok = publish(first)
        assertTrue(""",false,"restricted:""" in ok, ok)
        assertTrue(stored().isEmpty())
        val message = ok.substringAfter(""",false,"""").substringBeforeLast('"')
        val outcome = assertIs<IEventStore.InsertOutcome.Rejected>(RelayWriter.outcomeOf(PublishResult(false, message)), "a verdict, so the band closes")
        assertFalse(PermanentRefusals.isRelayPolicy(outcome.reason), "remembered, it would be refused after the older version arrived too")

        hold(version(1_000, protect = false))
        assertTrue(",true," in publish(first), "offered again once an older version is held")
        assertEquals(listOf(first.id), stored())
    }

    @Test
    fun `an older protected version is refused as replaced`() {
        val held = version(2_000, protect = false)
        hold(held)
        val ok = publish(version(1_000))
        assertTrue(""",false,"replaced:""" in ok, ok)
        assertEquals(listOf(held.id), stored())
    }

    @Test
    fun `an event that replaces nothing is refused for good, whatever is held`() {
        hold(version(1_000, kind = 1, protect = false))
        val ok = publish(version(2_000, kind = 1))
        assertTrue(""",false,"restricted:""" in ok, ok)
        assertTrue(PermanentRefusals.isRelayPolicy(ProtectedEventAnswer.NOT_THE_AUTHOR))
        assertEquals(1, stored().size)
    }

    @Test
    fun `nobody but the mirror may update another author's event`() {
        val held = version(1_000, protect = false)
        hold(held)
        val ok = publish(version(2_000), signer = NostrSignerSync())
        assertTrue(""",false,"restricted:""" in ok, ok)
        assertEquals(listOf(held.id), stored())
    }

    @Test
    fun `the relay's policies and signature check still apply to an update`() {
        val denied = version(1_000, kind = DENIED_KIND, protect = false)
        val held = version(1_000, protect = false)
        hold(denied)
        hold(held)
        val byPolicy = publish(version(2_000, kind = DENIED_KIND))
        assertTrue(""",false,"blocked:""" in byPolicy, byPolicy)
        val real = version(2_000)
        val bySignature = publish(Event(real.id, real.pubKey, real.createdAt, real.kind, real.tags, real.content, "f".repeat(128)))
        assertTrue(",false," in bySignature && "bad signature" in bySignature, bySignature)
        assertEquals(setOf(denied.id, held.id), stored().toSet())
    }

    private companion object {
        const val DENIED_KIND = 10_777
    }
}
