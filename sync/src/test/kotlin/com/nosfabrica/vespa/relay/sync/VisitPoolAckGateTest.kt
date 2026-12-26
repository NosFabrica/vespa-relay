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
package com.nosfabrica.vespa.relay.sync

import com.nosfabrica.vespa.eventstore.engine.EventIndex
import com.nosfabrica.vespa.eventstore.engine.doc.EventDoc
import com.nosfabrica.vespa.eventstore.engine.memory.InMemoryEventIndex
import com.nosfabrica.vespa.eventstore.engine.query.EventQuery
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * A walk records its band only once the store has answered every event it read, and not at all
 * when one of them failed to reach it. Before this, the band was recorded when the relay had
 * sent the page, with the events still in ingest's queue: a stop then lost them, and the band
 * said the ground was covered, so nothing walked it again.
 */
class VisitPoolAckGateTest {
    private val url = RelayUrlNormalizer.normalize("wss://relay.example")
    private val notes = Filter(kinds = listOf(1))

    // Trusted, so the fixture's unsigned events reach the store instead of failing verification.
    private val stream = PoolFixture.stream("s", url, notes).copy(trusted = true)

    private val corpus = (1..3).map { PoolFixture.event(it, createdAt = 1_700_000_000L + it) }

    /** An engine whose writes throw, as a store that cannot take them does. */
    private class FailingWrites(
        inner: EventIndex = InMemoryEventIndex(),
    ) : EventIndex by inner {
        override suspend fun put(doc: EventDoc) = error("the engine refused the write")

        override suspend fun putAll(docs: List<EventDoc>) = error("the engine refused the write")
    }

    /** An engine whose writes wait for [open]. */
    private class GatedWrites(
        private val inner: EventIndex = InMemoryEventIndex(),
    ) : EventIndex by inner {
        val open = CompletableDeferred<Unit>()

        override suspend fun put(doc: EventDoc) {
            open.await()
            inner.put(doc)
        }

        override suspend fun putAll(docs: List<EventDoc>) {
            open.await()
            inner.putAll(docs)
        }
    }

    @Test
    fun `a walk whose events did not reach the store records no band`() =
        runBlocking {
            val scope = CoroutineScope(SupervisorJob())
            try {
                val bands = SyncBands(null)
                val fixture = PoolFixture(scope, listOf(stream), PoolFixture.holding(corpus), bands, index = FailingWrites())
                fixture.pool().start()
                fixture.awaitTail()
                assertNull(bands.band("s", url, notes), "the relay sent every event, but none is stored, so nothing is covered")
                assertEquals(1L, fixture.counts()["bandsWithheld"], "and the withheld band is counted")
            } finally {
                scope.cancel()
            }
        }

    /** An engine that refuses any write carrying [refused], as one poison event does; ingest's bisection isolates it. */
    private class RefusingOne(
        private val refused: String,
        private val inner: EventIndex = InMemoryEventIndex(),
    ) : EventIndex by inner {
        override suspend fun put(doc: EventDoc) = if (doc.id == refused) error("the engine refused ${doc.id}") else inner.put(doc)

        override suspend fun putAll(docs: List<EventDoc>) = if (docs.any { it.id == refused }) error("the engine refused $refused") else inner.putAll(docs)
    }

    private val five = (1..5).map { PoolFixture.event(it, createdAt = 1_700_000_000L + it) }

    @Test
    fun `a walk with one unstored event records the ground above it`() =
        runBlocking {
            val scope = CoroutineScope(SupervisorJob())
            try {
                val bands = SyncBands(null)
                val fixture = PoolFixture(scope, listOf(stream), PoolFixture.holding(five), bands, index = RefusingOne(five[1].id))
                fixture.pool().start()
                fixture.awaitTail()
                val span = assertNotNull(bands.band("s", url, notes)?.spans?.get(1), "the ground above the unstored event is covered")
                assertEquals(five[2].createdAt to five[4].createdAt, span.min to span.max, "and nothing at or below it")
                assertEquals(1L, fixture.counts()["bandsWithheld"], "the walk still counts as withheld")
            } finally {
                scope.cancel()
            }
        }

    @Test
    fun `a walk whose newest event is unstored records nothing`() =
        runBlocking {
            val scope = CoroutineScope(SupervisorJob())
            try {
                val bands = SyncBands(null)
                val fixture = PoolFixture(scope, listOf(stream), PoolFixture.holding(five), bands, index = RefusingOne(five[4].id))
                fixture.pool().start()
                fixture.awaitTail()
                assertNull(bands.band("s", url, notes), "no ground above the newest event")
            } finally {
                scope.cancel()
            }
        }

    @Test
    fun `a walk records its band only once the store has answered`() =
        runBlocking {
            val scope = CoroutineScope(SupervisorJob())
            try {
                val bands = SyncBands(null)
                val engine = GatedWrites()
                val fixture = PoolFixture(scope, listOf(stream), PoolFixture.holding(corpus), bands, index = engine)
                fixture.pool().start()
                // The relay has answered, and the events wait in front of the store.
                withTimeout(10_000) { while (fixture.asked.isEmpty()) delay(10) }
                delay(500)
                assertNull(bands.band("s", url, notes), "read but not stored: not covered yet")
                assertTrue(fixture.tails.isEmpty(), "the visit is still waiting on the store")

                engine.open.complete(Unit)
                fixture.awaitTail()
                assertNotNull(bands.band("s", url, notes), "stored: covered")
                assertEquals(0L, fixture.counts()["bandsWithheld"])
                assertEquals(corpus.map { it.id }.toSet(), engine.storedIds(), "every event the band claims is in the store")
            } finally {
                scope.cancel()
            }
        }

    // NosFabrica/vespa-relay#289: a batch pass held on a store query kept nine visits here for hours.
    @Test
    fun `a walk the store never answers ends its visit at the quiet give-up instead of waiting forever`() =
        runBlocking {
            val scope = CoroutineScope(SupervisorJob())
            try {
                val bands = SyncBands(null)
                val fixture = PoolFixture(scope, listOf(stream), PoolFixture.holding(corpus), bands, index = GatedWrites())
                val pool = fixture.pool(timing = VisitTiming(quietGiveUpMs = 500))
                pool.start()
                // The walk is over; its row must say what it waits for, not that it is still paging.
                withTimeout(10_000) {
                    while (pool.inFlightFor("s").relays.none { it.stage == Stage.AWAITING_STORE }) delay(10)
                }
                withTimeout(10_000) { while ((fixture.counts()["abortedUnstored"] ?: 0L) == 0L) delay(10) }
                assertNull(bands.band("s", url, notes), "no verdict, no band")
                assertTrue(fixture.tails.isEmpty(), "the visit ended at the cut rather than opening its tail")
                assertTrue((fixture.counts()["bandsWithheld"] ?: 0L) >= 1L, "and the withheld band is counted")
            } finally {
                scope.cancel()
            }
        }

    private suspend fun EventIndex.storedIds(): Set<String> = search(EventQuery()).map { it.id }.toSet()
}
