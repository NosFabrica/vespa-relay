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
package com.nosfabrica.vespa.relay.ingest

import com.nosfabrica.vespa.eventstore.NostrSemanticsStore
import com.nosfabrica.vespa.eventstore.engine.memory.InMemoryEventIndex
import com.nosfabrica.vespa.relay.ingest.refused.IngestOrigin
import com.nosfabrica.vespa.relay.ingest.refused.RefusalSink
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.crypto.verify
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerSync
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import java.util.Collections
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/**
 * An event the store already holds is dropped without being verified, and
 * nothing unverified is ever written.
 */
class IngestDedupTest {
    private val relayUrl = RelayUrlNormalizer.normalize("wss://here.example")
    private val signer = NostrSignerSync()

    /** The same event with its signature replaced by junk: same id, unverifiable. */
    private fun forge(event: Event) =
        Event(
            id = event.id,
            pubKey = event.pubKey,
            createdAt = event.createdAt,
            kind = event.kind,
            tags = event.tags,
            content = event.content,
            sig = "f".repeat(128),
        )

    /**
     * Runs one batch through a pipeline over an in-memory store wired to production's
     * existence check. [preload] is stored first; [offer] is what the upstream delivers.
     */
    private fun ingest(
        preload: List<Event>,
        offer: List<Event>,
        probe: Boolean = true,
        refusals: RefusalSink = RefusalSink.None,
        writer: ((NostrSemanticsStore) -> StoreWriter)? = null,
    ): Triple<IngestPipeline, NostrSemanticsStore, Long> =
        runBlocking {
            val index = InMemoryEventIndex()
            val store = NostrSemanticsStore(index, relay = relayUrl)
            preload.forEach { store.insert(it) }
            val scope = CoroutineScope(Job())
            val pipeline =
                IngestPipeline(
                    store,
                    // One worker: two would split the offer under the probe's width gate.
                    IngestTuning(concurrency = 1, batch = 1000),
                    audit = null,
                    servingPressure = null,
                    scope = scope,
                    logPrefix = "router",
                    probes =
                        DropProbes(
                            knownIds = if (probe) index::existingIds else null,
                            newestVersions =
                                if (!probe) {
                                    null
                                } else {
                                    { kind, authors -> index.newestVersions(kind, authors).mapValues { AddressVersion(it.value.createdAt, it.value.id) } }
                                },
                        ),
                    refusals = refusals,
                    writer = writer?.invoke(store) ?: StoreWriter.local(store),
                )
            // Queued before the workers start, so the whole offer drains as one batch.
            offer.forEach { pipeline.submit(it, skipVerify = false) }
            pipeline.start()
            // Every offered event lands in exactly one counter, so their sum is the settled condition.
            var waitedMs = 0
            while (pipeline.accepted.get() + pipeline.rejected.get() < offer.size && waitedMs < SETTLE_TIMEOUT_MS) {
                delay(5)
                waitedMs += 5
            }
            // Every kind: the supersession cases store kind 0.
            val stored = store.count(Filter()).toLong()
            scope.cancel()
            pipeline.close()
            Triple(pipeline, store, stored)
        }

    @Test
    fun `an event the store already holds is dropped without being verified`() {
        // Wide enough to earn the probe round trip.
        val held = (0 until 200).map { signer.note(it) }
        // Forged copies: same ids, junk signatures. Verifying one would say `bad signature`.
        val (pipeline, _, stored) = ingest(preload = held, offer = held.map { forge(it) })

        val breakdown = pipeline.rejectionBreakdown()
        assertFalse(breakdown.contains("bad signature"), "verified an event it already held: $breakdown")
        assertTrue(breakdown.contains("duplicate"), "expected the store's own duplicate wording, got: $breakdown")
        assertEquals(200, pipeline.rejected.get())
        assertEquals(0, pipeline.accepted.get())
        assertEquals(200, stored, "the held events must still be the only ones stored")
    }

    @Test
    fun `copies of one event inside a batch cost a single verification`() {
        val real = (0 until 150).map { signer.note(it) }
        // Each event once, then again forged, so a second verification would show.
        val (pipeline, _, stored) = ingest(preload = emptyList(), offer = real + real.map { forge(it) })

        assertFalse(
            pipeline.rejectionBreakdown().contains("bad signature"),
            "verified a copy of an event already in the same batch",
        )
        assertEquals(150, pipeline.accepted.get())
        assertEquals(150, pipeline.rejected.get())
        assertEquals(150, stored)
    }

    @Test
    fun `a bad signature on an event we do NOT hold is still rejected and never written`() {
        val fresh = (0 until 200).map { signer.note(it) }
        val (pipeline, _, stored) = ingest(preload = emptyList(), offer = fresh.map { forge(it) })

        assertTrue(pipeline.rejectionBreakdown().contains("bad signature"), pipeline.rejectionBreakdown())
        assertEquals(200, pipeline.rejected.get())
        assertEquals(0, pipeline.accepted.get())
        assertEquals(0, stored, "an unverified event reached the store")
    }

    @Test
    fun `with no probe wired the pipeline still ingests, verifying every copy`() {
        val fresh = (0 until 50).map { signer.note(it) }
        val (pipeline, _, stored) = ingest(preload = emptyList(), offer = fresh, probe = false)

        assertEquals(50, pipeline.accepted.get())
        assertEquals(50, stored)
    }

    /** Kind 0 for [author] at [at]; a later `at` is a newer version of the same address with a different id. */
    private fun profile(
        author: NostrSignerSync,
        at: Long,
    ): Event = author.sign(at, 0, emptyArray(), """{"name":"a","at":$at}""")

    @Test
    fun `a replaceable the store already beats is dropped without being verified`() {
        val people = (0 until 200).map { NostrSignerSync() }
        val newest = people.map { profile(it, 1_700_001_000L) }
        // Different ids, so only the version probe can see them.
        val stale = people.map { forge(profile(it, 1_700_000_000L)) }

        val (pipeline, _, stored) = ingest(preload = newest, offer = stale)

        val breakdown = pipeline.rejectionBreakdown()
        assertFalse(breakdown.contains("bad signature"), "verified a version the store already beats: $breakdown")
        assertTrue(breakdown.contains("replaced"), "expected the store's own wording for it, got: $breakdown")
        assertEquals(200, pipeline.rejected.get())
        assertEquals(0, pipeline.accepted.get())
        assertEquals(200, stored, "the newer versions must be the only ones stored")
    }

    @Test
    fun `a NEWER replaceable is never dropped by the version probe`() {
        val people = (0 until 200).map { NostrSignerSync() }
        val older = people.map { profile(it, 1_700_000_000L) }
        val newer = people.map { profile(it, 1_700_001_000L) }

        val (pipeline, _, stored) = ingest(preload = older, offer = newer)

        assertEquals(200, pipeline.accepted.get(), pipeline.rejectionBreakdown())
        assertEquals(200, stored, "one document per address — the newer version replaced the older")
    }

    @Test
    fun `of several versions in one batch only the newest is verified and written`() {
        val people = (0 until 200).map { NostrSignerSync() }
        // Three generations per address, oldest first; the two forged ones must never be verified.
        val offer =
            people.flatMap {
                listOf(
                    forge(profile(it, 1_700_000_000L)),
                    forge(profile(it, 1_700_000_500L)),
                    profile(it, 1_700_001_000L),
                )
            }

        val (pipeline, _, stored) = ingest(preload = emptyList(), offer = offer)

        assertFalse(pipeline.rejectionBreakdown().contains("bad signature"), pipeline.rejectionBreakdown())
        assertEquals(200, pipeline.accepted.get())
        assertEquals(400, pipeline.rejected.get())
        assertEquals(200, stored)
    }

    /** Forwarded, each would cost the relay a read and the socket a wait to hear `replaced:`. */
    @Test
    fun `a protected version the store already beats is dropped before it is written`() {
        val authors = (0 until 200).map { NostrSignerSync() }
        val held = authors.map { it.sign<Event>(2_000, 0, emptyArray(), "{}") }
        val stale = authors.map { it.sign<Event>(1_000, 0, arrayOf(arrayOf("-")), "{}") }
        val written = Collections.synchronizedList(mutableListOf<Event>())
        val (pipeline, _, stored) =
            ingest(preload = held, offer = stale) { store ->
                object : StoreWriter by StoreWriter.local(store) {
                    override suspend fun batchInsert(events: List<Event>): List<IEventStore.InsertOutcome> {
                        written += events
                        return store.batchInsert(events)
                    }
                }
            }
        assertEquals(200, pipeline.rejected.get())
        assertTrue("replaced" in pipeline.rejectionBreakdown(), pipeline.rejectionBreakdown())
        assertTrue(written.isEmpty(), "${written.size} stale version(s) were written")
        assertEquals(200, stored)
    }

    @Test
    fun `an addressable is left to the store, whose version query the router does not reproduce`() {
        val author = NostrSignerSync()
        // Dropped on a query shape the router got wrong, this is a lost event, not a slow one.
        val d = arrayOf(arrayOf("d", "rank"))
        val older = author.sign<Event>(1_700_000_000L, 30382, d, "old")
        val newer = author.sign<Event>(1_700_001_000L, 30382, d, "new")

        val (pipeline, _, _) = ingest(preload = listOf(newer), offer = listOf(older), probe = false)

        // Rejected by the store as replaced, having been verified.
        assertEquals(1, pipeline.rejected.get())
        assertTrue(pipeline.rejectionBreakdown().contains("replaced"), pipeline.rejectionBreakdown())
    }

    @Test
    fun `a batch carrying a deletion keeps every version, because position decides their fate`() {
        val author = NostrSignerSync()
        val v1 = profile(author, 1_700_000_000L)
        val v2 = profile(author, 1_700_001_000L)
        // v2 lands on its own tombstone and v1 survives; collapsed to v2 the address is empty.
        val delete = author.sign<Event>(1_700_002_000L, 5, arrayOf(arrayOf("e", v2.id)), "")

        val (pipeline, store, _) = ingest(preload = emptyList(), offer = listOf(v1, delete, v2))

        val kept = runBlocking { store.query<Event>(Filter(kinds = listOf(0))) }
        assertEquals(listOf(v1.id), kept.map { it.id }, "the replay's outcome was changed by collapsing the batch")
        assertTrue(pipeline.accepted.get() >= 2, pipeline.rejectionBreakdown())
    }

    @Test
    fun `a bad copy arriving first does not shadow the genuine copy behind it`() {
        val real = (0 until 150).map { signer.note(it) }
        // Each event forged first, as if a hostile relay answered before an honest one.
        val (pipeline, store, stored) = ingest(preload = emptyList(), offer = real.map { forge(it) } + real)

        assertEquals(150, pipeline.accepted.get(), pipeline.rejectionBreakdown())
        assertEquals(150, stored)
        val kept = runBlocking { store.query<Event>(Filter(kinds = listOf(1))) }
        assertEquals(real.map { it.id }.toSet(), kept.map { it.id }.toSet())
    }

    /** Every refusal the pipeline reports, by id. */
    private class Refusals : RefusalSink {
        override val tracksOrigins = true

        val ids: MutableList<Pair<String, String>> = Collections.synchronizedList(mutableListOf())

        override fun isSuppressed(
            event: Event,
            origin: IngestOrigin,
        ) = false

        override fun onRefused(
            event: Event,
            origin: IngestOrigin,
            reason: String,
        ) {
            ids.add(event.id to reason)
        }
    }

    @Test
    fun `a forged newer version cannot displace the genuine one in the same batch`() {
        val people = (0 until 3).map { NostrSignerSync() }
        val genuine = people.map { profile(it, 1_700_000_000L) }
        // A real hash over newer content, signed by nobody: newer, id-valid, unverifiable.
        val forged = people.map { forge(profile(it, 1_800_000_000L)) }
        // Both orders, so arrival position cannot be what saves the genuine one.
        val offer = genuine.zip(forged).flatMapIndexed { i, (g, f) -> if (i % 2 == 0) listOf(g, f) else listOf(f, g) }
        val sink = Refusals()

        val (pipeline, store, _) = ingest(preload = emptyList(), offer = offer, refusals = sink)

        val kept = runBlocking { store.query<Event>(Filter(kinds = listOf(0))) }
        assertEquals(genuine.map { it.id }.toSet(), kept.map { it.id }.toSet(), pipeline.rejectionBreakdown())
        val blamed = synchronized(sink.ids) { sink.ids.toList() }
        assertTrue(blamed.none { (id, _) -> id in genuine.map { it.id } }, "a genuine version was reported refused: $blamed")
        assertTrue(pipeline.rejectionBreakdown().contains("bad signature"), pipeline.rejectionBreakdown())
    }

    /** [event]'s id over content it does not hash: a kind 0 by [author] stamped [at]. */
    private fun idClone(
        event: Event,
        author: NostrSignerSync,
        at: Long,
    ) = Event(
        id = event.id,
        pubKey = author.pubKey,
        createdAt = at,
        kind = 0,
        tags = emptyArray(),
        content = "",
        sig = "f".repeat(128),
    )

    @Test
    fun `a forged copy claiming a beaten address does not take the genuine event with it`() {
        // Wide enough for both probes, so the stored profiles are read and compared.
        val people = (0 until 130).map { NostrSignerSync() }
        val notes = (0 until 130).map { signer.note(it) }
        val clones = notes.zip(people).map { (n, p) -> idClone(n, p, at = 1) }
        val sink = Refusals()

        val (pipeline, store, _) =
            ingest(preload = people.map { profile(it, 1_700_000_000L) }, offer = clones + notes, refusals = sink)

        val kept = runBlocking { store.query<Event>(Filter(kinds = listOf(1))) }
        assertEquals(notes.map { it.id }.toSet(), kept.map { it.id }.toSet(), pipeline.rejectionBreakdown())
        val blamed = synchronized(sink.ids) { sink.ids.toList() }
        assertTrue(blamed.none { (id, _) -> id in notes.map { it.id } }, "a genuine note was reported refused: $blamed")
    }

    @Test
    fun `a forged copy claiming a newer version cannot supersede the genuine one`() {
        val people = (0 until 130).map { NostrSignerSync() }
        val profiles = people.map { profile(it, 1_700_000_000L) }
        val notes = (0 until 130).map { signer.note(it) }
        // Each note's id over a kind 0 newer than its author's real profile, arriving ahead of the note.
        val clones = notes.zip(people).map { (n, p) -> idClone(n, p, at = 1_800_000_000L) }
        val sink = Refusals()

        val (pipeline, store, _) = ingest(preload = emptyList(), offer = profiles + clones + notes, refusals = sink)

        val kept = runBlocking { store.query<Event>(Filter(kinds = listOf(0, 1))) }.map { it.id }.toSet()
        val genuine = (profiles + notes).map { it.id }.toSet()
        assertEquals(genuine, kept, pipeline.rejectionBreakdown())
        val blamed = synchronized(sink.ids) { sink.ids.toList() }
        assertTrue(blamed.none { (id, _) -> id in genuine }, "a genuine event was reported refused: $blamed")
    }

    /** The serving relay as the sync's writer sees it: it verifies what it is handed, and remembers it. */
    private class VerifyingRelay(
        private val store: NostrSemanticsStore,
    ) : StoreWriter {
        val handed: MutableList<String> = Collections.synchronizedList(mutableListOf())

        override val description = "a relay that verifies"
        override val checksSignatures = true

        override suspend fun batchInsert(events: List<Event>): List<IEventStore.InsertOutcome> {
            events.forEach { handed += it.id }
            val good = events.filter { it.verify() }
            val outcomes = store.batchInsert(good).iterator()
            return events.map { if (it.verify()) outcomes.next() else IEventStore.InsertOutcome.Rejected("invalid: bad signature or id") }
        }

        override suspend fun insert(event: Event) = error("not on this path")

        override suspend fun delete(filter: Filter) = error("not on this path")
    }

    @Test
    fun `forwarding, a lone event goes to the relay unchecked and the relay's refusal is what is heard`() {
        val fresh = (0 until 150).map { signer.note(it) }
        var relay: VerifyingRelay? = null
        val (pipeline, _, stored) = ingest(preload = emptyList(), offer = fresh.map { forge(it) }, writer = { VerifyingRelay(it).also { r -> relay = r } })

        assertEquals(fresh.map { it.id }.toSet(), relay!!.handed.toSet(), "the sync checked a signature nothing contested")
        assertEquals(0, stored)
        assertEquals(0, pipeline.accepted.get())
        assertTrue(pipeline.rejectionBreakdown().contains("bad signature"), pipeline.rejectionBreakdown())
    }

    @Test
    fun `forwarding, a forged copy ahead of the genuine one still loses before the relay sees either`() {
        val real = (0 until 150).map { signer.note(it) }
        var relay: VerifyingRelay? = null
        val (pipeline, store, stored) =
            ingest(preload = emptyList(), offer = real.map { forge(it) } + real, writer = { VerifyingRelay(it).also { r -> relay = r } })

        assertEquals(150, stored, pipeline.rejectionBreakdown())
        val kept = runBlocking { store.query<Event>(Filter(kinds = listOf(1))) }
        assertEquals(real.map { it.sig }.toSet(), kept.map { it.sig }.toSet(), "a forged copy was stored")
        assertEquals(150, relay!!.handed.size, "one copy per event, the genuine one")
    }

    @Test
    fun `forwarding, a forged newer version still cannot displace the genuine one`() {
        val people = (0 until 3).map { NostrSignerSync() }
        val genuine = people.map { profile(it, 1_700_000_000L) }
        val forged = people.map { forge(profile(it, 1_800_000_000L)) }
        val offer = genuine.zip(forged).flatMapIndexed { i, (g, f) -> if (i % 2 == 0) listOf(g, f) else listOf(f, g) }
        val sink = Refusals()

        val (pipeline, store, _) = ingest(preload = emptyList(), offer = offer, refusals = sink, writer = ::VerifyingRelay)

        val kept = runBlocking { store.query<Event>(Filter(kinds = listOf(0))) }
        assertEquals(genuine.map { it.id }.toSet(), kept.map { it.id }.toSet(), pipeline.rejectionBreakdown())
        val blamed = synchronized(sink.ids) { sink.ids.toList() }
        assertTrue(blamed.none { (id, _) -> id in genuine.map { it.id } }, "a genuine version was reported refused: $blamed")
    }

    private companion object {
        const val SETTLE_TIMEOUT_MS = 30_000
    }
}
