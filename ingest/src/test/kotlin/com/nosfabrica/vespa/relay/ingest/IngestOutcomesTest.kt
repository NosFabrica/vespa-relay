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
import com.nosfabrica.vespa.eventstore.engine.client.EngineRefusesWrites
import com.nosfabrica.vespa.eventstore.engine.doc.EventDoc
import com.nosfabrica.vespa.eventstore.engine.memory.InMemoryEventIndex
import com.nosfabrica.vespa.eventstore.engine.query.EventQuery
import com.nosfabrica.vespa.relay.ingest.refused.IngestOrigin
import com.nosfabrica.vespa.relay.ingest.refused.RefusalSink
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerSync
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import java.util.Collections
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertTrue

/**
 * Every submission that asks for its outcome hears it exactly once, and hears what the relay
 * would tell its publisher: the store's verdict, or the pipeline's own for what it dropped first.
 */
class IngestOutcomesTest {
    private val relayUrl = RelayUrlNormalizer.normalize("wss://here.example")
    private val signer = NostrSignerSync()

    private fun profile(
        author: NostrSignerSync,
        at: Long,
    ): Event = author.sign(at, 0, emptyArray(), """{"name":"v$at"}""")

    private fun forge(event: Event) = Event(event.id, event.pubKey, event.createdAt, event.kind, event.tags, event.content, "f".repeat(128))

    /** Each offered event's outcomes, in arrival order of the answers, keyed by position in [offer]. */
    private fun outcomes(
        preload: List<Event>,
        offer: List<Event>,
        store: (InMemoryEventIndex) -> IEventStore = { NostrSemanticsStore(it, relay = relayUrl) },
        refusals: RefusalSink = RefusalSink.None,
    ): Map<Int, List<IEventStore.InsertOutcome>> =
        runBlocking {
            val index = InMemoryEventIndex()
            val target = store(index)
            preload.forEach { target.insert(it) }
            val scope = CoroutineScope(Job())
            val pipeline =
                IngestPipeline(
                    target,
                    IngestTuning(concurrency = 1, batch = 1000),
                    audit = null,
                    servingPressure = null,
                    scope = scope,
                    logPrefix = "router",
                    probes =
                        DropProbes(
                            knownIds = index::existingIds,
                            newestVersions = { kind, authors ->
                                index
                                    .search(EventQuery(kinds = listOf(kind), authors = authors))
                                    .groupBy { it.pubkey }
                                    .mapValues { (_, docs) -> docs.maxWith(compareBy<EventDoc> { it.createdAt }.thenByDescending { it.id }).let { AddressVersion(it.createdAt, it.id) } }
                            },
                        ),
                    refusals = refusals,
                )
            val heard = ConcurrentHashMap<Int, MutableList<IEventStore.InsertOutcome>>()
            val answers = AtomicInteger()
            // Queued before the workers start, so the whole offer drains as one batch.
            offer.forEachIndexed { i, e ->
                pipeline.submit(e, skipVerify = false) { outcome ->
                    heard.computeIfAbsent(i) { mutableListOf() }.add(outcome)
                    answers.incrementAndGet()
                }
            }
            pipeline.start()
            var waitedMs = 0
            while (answers.get() < offer.size && waitedMs < 10_000) {
                delay(5)
                waitedMs += 5
            }
            // A late second answer would land in this window.
            delay(50)
            scope.cancel()
            pipeline.close()
            heard
        }

    @Test
    fun `a publish racing shutdown is answered once, as quartz's queue answers it`() =
        runBlocking {
            val scope = CoroutineScope(Job())
            val pipeline = pipelineOver(NostrSemanticsStore(InMemoryEventIndex(), relay = relayUrl), IngestTuning(concurrency = 1, batch = 8), scope)
            pipeline.closeIntake()
            val heard = mutableListOf<IEventStore.InsertOutcome>()
            pipeline.submit(signer.note(1), skipVerify = false) { heard.add(it) }
            scope.cancel()
            pipeline.close()
            assertEquals(listOf<IEventStore.InsertOutcome>(IEventStore.InsertOutcome.Failed("error: relay shutting down")), heard)
        }

    private fun assertRejected(
        prefix: String,
        outcome: IEventStore.InsertOutcome,
    ) {
        assertIs<IEventStore.InsertOutcome.Rejected>(outcome)
        assertTrue(outcome.reason.startsWith(prefix), "expected $prefix, got ${outcome.reason}")
    }

    /**
     * A FEED BLOCK THAT BEGINS MID-WRITE. The engine took the first half of the batch, then refused
     * every write: the half it holds is answered stored (which is also what hands it to live
     * subscriptions), and only the rest hears that the relay's storage is refusing writes.
     */
    @Test
    fun `a write refused whole answers what landed before the block as stored`() {
        val offer = (0 until 40).map { signer.note(it) }
        val landed = Collections.synchronizedSet(HashSet<String>())
        val heard =
            outcomes(emptyList(), offer, store = { index ->
                val real = NostrSemanticsStore(index, relay = relayUrl)
                object : IEventStore by real {
                    override suspend fun batchInsert(events: List<Event>): List<IEventStore.InsertOutcome> {
                        val half = events.take(events.size / 2)
                        real.batchInsert(half)
                        half.forEach { landed += it.id }
                        throw IllegalStateException("batch insert failed", EngineRefusesWrites("the engine is refusing writes (INSUFFICIENT_STORAGE)"))
                    }
                }
            })
        assertEquals(offer.size / 2, landed.size)
        assertEquals(offer.indices.toSet(), heard.keys)
        offer.indices.forEach { i ->
            val expected = if (offer[i].id in landed) IEventStore.InsertOutcome.Accepted else IngestPipeline.STORE_REFUSING_WRITES
            assertEquals(listOf(expected), heard[i], "event $i")
        }
    }

    @Test
    fun `fresh events are each accepted once`() {
        val offer = (0 until 300).map { signer.note(it) }
        val heard = outcomes(emptyList(), offer)
        assertEquals(offer.indices.toSet(), heard.keys)
        heard.values.forEach { assertEquals(listOf<IEventStore.InsertOutcome>(IEventStore.InsertOutcome.Accepted), it) }
    }

    @Test
    fun `what the pipeline drops before the store is answered in the store's words`() {
        val held = (0 until 200).map { signer.note(it) }
        val author = NostrSignerSync()
        val stored = profile(author, 2_000)
        val fresh = signer.note(1_000)
        val offer =
            held + // 0..199 stored already: the id probe drops them
                listOf(
                    fresh, // 200 accepted
                    fresh, // 201 a second copy in the batch
                    forge(signer.note(1_001)), // 202 never verifies
                    profile(author, 1_000), // 203 older than the stored version
                    profile(author, 3_000), // 204 newer: wins
                    profile(author, 2_500), // 205 newer than stored, but beaten in the batch
                )
        val heard = outcomes(held + stored, offer)

        assertEquals(offer.indices.toSet(), heard.keys, "every submission is answered")
        heard.forEach { (i, list) -> assertEquals(1, list.size, "submission $i answered ${list.size} times: $list") }
        (0 until 200).forEach { assertRejected("duplicate:", heard.getValue(it).single()) }
        assertEquals(IEventStore.InsertOutcome.Accepted, heard.getValue(200).single())
        assertRejected("duplicate:", heard.getValue(201).single())
        assertRejected("invalid:", heard.getValue(202).single())
        assertRejected("replaced:", heard.getValue(203).single())
        assertEquals(IEventStore.InsertOutcome.Accepted, heard.getValue(204).single())
        assertRejected("replaced:", heard.getValue(205).single())
    }

    /**
     * The newest version's own write decides what the older ones hear: told `replaced:` while nothing
     * was stored, they would be dropped as refused for good by a sink that remembers refusals.
     */
    @Test
    fun `older versions beaten in the batch are not replaced when the newest is refused`() {
        val author = NostrSignerSync()
        val offer = listOf(profile(author, 1_000), profile(author, 2_000), profile(author, 3_000))
        val newest = offer.last()
        val refusing: (InMemoryEventIndex) -> IEventStore = { index ->
            object : IEventStore by NostrSemanticsStore(index, relay = relayUrl) {
                override suspend fun batchInsert(events: List<Event>): List<IEventStore.InsertOutcome> = events.map { if (it.id == newest.id) IEventStore.InsertOutcome.Rejected("invalid: too large") else IEventStore.InsertOutcome.Accepted }
            }
        }
        val told = Collections.synchronizedList(mutableListOf<Pair<String, String>>())
        val sink =
            object : RefusalSink {
                override val tracksOrigins = false

                override fun isSuppressed(
                    event: Event,
                    origin: IngestOrigin,
                ) = false

                override fun onRefused(
                    event: Event,
                    origin: IngestOrigin,
                    reason: String,
                ) {
                    told.add(event.id to reason)
                }
            }
        val heard = outcomes(emptyList(), offer, refusing, sink)

        heard.forEach { (i, list) -> assertEquals(1, list.size, "submission $i answered ${list.size} times: $list") }
        assertRejected("invalid:", heard.getValue(2).single())
        for (older in 0..1) assertIs<IEventStore.InsertOutcome.Failed>(heard.getValue(older).single(), "version $older may be retried")
        assertTrue(told.none { it.second.startsWith("replaced") }, "nothing replaced them: $told")
    }

    /** Otherwise the current version fails with it on every offer, and a band waits on it until that date. */
    @Test
    fun `a version refused for its date does not take the current one with it`() {
        val author = NostrSignerSync()
        val now = System.currentTimeMillis() / 1000
        val offer = listOf(profile(author, now - 60), profile(author, now + 86_400))
        val refusingAhead: (InMemoryEventIndex) -> IEventStore = { index ->
            val inner = NostrSemanticsStore(index, relay = relayUrl)
            object : IEventStore by inner {
                override suspend fun batchInsert(events: List<Event>): List<IEventStore.InsertOutcome> = events.map { if (it.createdAt > now) IEventStore.InsertOutcome.Rejected("invalid: created_at is 86400 seconds in the future (max 900)") else inner.batchInsert(listOf(it)).single() }
            }
        }
        val heard = outcomes(emptyList(), offer, refusingAhead)

        assertEquals(IEventStore.InsertOutcome.Accepted, heard.getValue(0).single())
        assertRejected("invalid:", heard.getValue(1).single())
    }

    /** Otherwise the public version fails with it on every offer, and neither is ever stored. */
    @Test
    fun `a protected version the relay refuses does not take the public one with it`() {
        val author = NostrSignerSync()
        val offer = listOf(profile(author, 1_000), author.sign<Event>(2_000, 0, arrayOf(arrayOf("-")), "{}"))
        val refusingProtected: (InMemoryEventIndex) -> IEventStore = { index ->
            val inner = NostrSemanticsStore(index, relay = relayUrl)
            object : IEventStore by inner {
                override suspend fun batchInsert(events: List<Event>): List<IEventStore.InsertOutcome> = events.map { if (it.id == offer[1].id) IEventStore.InsertOutcome.Rejected("restricted: only by its author") else inner.batchInsert(listOf(it)).single() }
            }
        }
        val heard = outcomes(emptyList(), offer, refusingProtected)

        assertEquals(IEventStore.InsertOutcome.Accepted, heard.getValue(0).single())
        assertRejected("restricted:", heard.getValue(1).single())
    }

    @Test
    fun `older versions beaten in the batch are replaced once the newest is stored`() {
        val author = NostrSignerSync()
        val offer = listOf(profile(author, 1_000), profile(author, 3_000), profile(author, 2_000))
        val heard = outcomes(emptyList(), offer)

        heard.forEach { (i, list) -> assertEquals(1, list.size, "submission $i answered ${list.size} times: $list") }
        assertEquals(IEventStore.InsertOutcome.Accepted, heard.getValue(1).single())
        assertRejected("replaced:", heard.getValue(0).single())
        assertRejected("replaced:", heard.getValue(2).single())
    }

    @Test
    fun `a store that cannot write answers every submission as failed`() {
        // The last is a second copy of the first: it must not hear `duplicate` for an event never stored.
        val offer = (0 until 40).map { signer.note(it) }.let { it + it.first() }
        val broken: (InMemoryEventIndex) -> IEventStore = { index ->
            object : IEventStore by NostrSemanticsStore(index, relay = relayUrl) {
                override suspend fun batchInsert(events: List<Event>): List<IEventStore.InsertOutcome> = error("engine down")
            }
        }
        val heard = outcomes(emptyList(), offer, broken)
        assertEquals(offer.indices.toSet(), heard.keys)
        heard.values.forEach { assertIs<IEventStore.InsertOutcome.Failed>(it.single()) }
    }
}
