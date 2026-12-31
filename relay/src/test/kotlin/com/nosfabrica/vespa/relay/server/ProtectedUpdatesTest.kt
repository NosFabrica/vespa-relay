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

/** The mirror may update or delete what this relay holds with a protected event (NIP-70), and store no other. */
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
        awaitCounted(lane, 1)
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
    fun `an event whose second d tag names the address does not hold it`() {
        val held = version(1_000, kind = 30_023, d = "mine", protect = false)
        val decoy: Event = author.sign(3_000, 30_023, arrayOf(arrayOf("d", "other"), arrayOf("d", "mine")), "")
        hold(held)
        hold(decoy)
        val newer = version(2_000, kind = 30_023, d = "mine")
        val ok = publish(newer)
        assertTrue(",true," in ok, ok)
        assertEquals(setOf(newer.id, decoy.id), stored().toSet())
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
        assertEquals(0L, lane.submitted.get(), "answered without a write to wait on")
    }

    @Test
    fun `a resend of the version held is a duplicate, OK true`() {
        val held = version(2_000)
        hold(held)
        val ok = publish(held)
        assertTrue(""",true,"duplicate:""" in ok, ok)
        assertEquals(0L, lane.submitted.get())
    }

    @Test
    fun `a recipient's protected deletion erases the gift wrap sent to them`() {
        val wrap = NostrSignerSync().sign<Event>(1_000, 1059, arrayOf(arrayOf("p", author.pubKey)), "sealed")
        hold(wrap)
        assertTrue(",true," in publish(protectedBy(author, 5, arrayOf("e", wrap.id))))
        assertEquals(0, runBlocking { store.count(Filter(ids = listOf(wrap.id))) })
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
    fun `an addressable without a d tag is updated too`() {
        hold(version(1_000, kind = 30_023, protect = false))
        val newer = version(2_000, kind = 30_023)
        assertTrue(",true," in publish(newer))
        assertEquals(listOf(newer.id), stored())
    }

    private fun protectedBy(
        signer: NostrSignerSync,
        kind: Int,
        vararg tags: Array<String>,
        createdAt: Long = 5_000,
    ): Event = signer.sign(createdAt, kind, arrayOf(arrayOf("-"), *tags), "")

    @Test
    fun `a protected deletion erases what it names, by id and by address`() {
        val note = version(1_000, kind = 1, protect = false)
        val article = version(1_000, kind = 30_023, d = "a:b", protect = false)
        val profile = version(1_000, protect = false)
        listOf(note, article, profile).forEach(::hold)
        val byId = protectedBy(author, 5, arrayOf("e", note.id))
        assertTrue(",true," in publish(byId))
        val byAddress = protectedBy(author, 5, arrayOf("a", "30023:${author.pubKey}:a:b"))
        assertTrue(",true," in publish(byAddress))
        assertEquals(setOf(profile.id, byId.id, byAddress.id), stored().toSet())
    }

    @Test
    fun `a protected deletion of nothing held, or of another author's event, is refused but not for good`() {
        val theirs = NostrSignerSync().sign<Event>(1_000, 1, emptyArray(), "not the deleter's")
        val later = version(6_000, protect = false)
        hold(theirs)
        hold(later)
        val refused =
            listOf(
                protectedBy(author, 5, arrayOf("e", "ab".repeat(32))),
                protectedBy(author, 5, arrayOf("e", theirs.id)),
                // Dated before the version held, so it deletes nothing.
                protectedBy(author, 5, arrayOf("a", "0:${author.pubKey}:")),
            )
        for (deletion in refused) {
            val ok = publish(deletion)
            assertTrue(""",false,"restricted:""" in ok && PermanentRefusals.NOTHING_HELD in ok, ok)
        }
        assertEquals(listOf(later.id), stored())
        assertEquals(1, runBlocking { store.count(Filter(ids = listOf(theirs.id))) })
    }

    @Test
    fun `a protected vanish naming this relay erases the author, and one naming another does nothing`() {
        val note = version(1_000, kind = 1, protect = false)
        hold(note)
        val elsewhere = publish(protectedBy(author, 62, arrayOf("relay", "wss://elsewhere.example/")))
        assertTrue(PermanentRefusals.NOTHING_HELD in elsewhere, elsewhere)
        assertEquals(listOf(note.id), stored())
        val stranger = publish(protectedBy(NostrSignerSync(), 62, arrayOf("relay", "ALL_RELAYS")))
        assertTrue(PermanentRefusals.NOTHING_HELD in stranger, "nothing of theirs is held: $stranger")
        val here = protectedBy(author, 62, arrayOf("relay", relayUrl.url))
        assertTrue(",true," in publish(here))
        assertEquals(listOf(here.id), stored())
    }

    @Test
    fun `a forged deletion erases nothing`() {
        val note = version(1_000, kind = 1, protect = false)
        hold(note)
        val real = protectedBy(author, 5, arrayOf("e", note.id))
        val ok = publish(Event(real.id, real.pubKey, real.createdAt, real.kind, real.tags, real.content, "f".repeat(128)))
        assertTrue("bad signature" in ok, ok)
        assertEquals(listOf(note.id), stored())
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
