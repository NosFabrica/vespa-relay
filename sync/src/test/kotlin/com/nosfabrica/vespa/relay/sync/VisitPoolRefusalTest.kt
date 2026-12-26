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
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.PagedFetchResult
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import java.io.ByteArrayOutputStream
import java.io.PrintStream
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** How a visit ends short, where the next one starts, and what its tail then covers. */
class VisitPoolRefusalTest {
    private val url = RelayUrlNormalizer.normalize("wss://relay.example")

    private fun withScope(test: suspend (CoroutineScope) -> Unit): Unit =
        runBlocking {
            val scope = CoroutineScope(SupervisorJob())
            try {
                withTimeout(30_000) { test(scope) }
            } finally {
                scope.cancel()
            }
        }

    private fun rosterOf(vararg units: Pair<String, List<RosterBuilder.Ask>>) =
        RosterSource {
            RosterBuilder.Roster(
                asks = mapOf(url to units.associate { (name, asks) -> name to RosterBuilder.UnitAsks(asks, asks.mapTo(HashSet()) { it.filter.toJson() }) }),
                sharedAuthors = emptyMap(),
            )
        }

    @Test
    fun `two streams refused for the same width at once both finish in chunks`() =
        withScope { scope ->
            val kinds = listOf(1, 6, 7, 16)
            val streams = listOf("a", "b").map { PoolFixture.stream(it, url, Filter(kinds = kinds)) }
            // Both wide asks are out before either refusal is heard.
            val wide = AtomicInteger()
            val bothAsked = CompletableDeferred<Unit>()
            val widths = FilterWidths()
            val fixture =
                PoolFixture(scope, streams, answer = { filter, _ ->
                    if (filter.kinds!!.size > 2) {
                        if (wide.incrementAndGet() == 2) bothAsked.complete(Unit)
                        bothAsked.await()
                        PagedFetchResult(0, PagedFetchResult.End.CLOSED, "invalid: too many kinds (max 2)")
                    } else {
                        PagedFetchResult(0, PagedFetchResult.End.DRAINED)
                    }
                })
            val pool = fixture.pool(roster = rosterOf(*streams.map { it.name to listOf(RosterBuilder.Ask(it, it.filter)) }.toTypedArray()), widths = widths)
            pool.rebuildRoster()
            streams.map { scope.async { pool.visit(VisitPool.VisitKey(url, it.name)) } }.awaitAll()
            assertEquals(2, fixture.tails.size, "both visits reached their tail: ${fixture.asked.map { it.kinds }}")
        }

    @Test
    fun `a tail opened after a long walk starts from before the walk`() =
        withScope { scope ->
            val stream = PoolFixture.stream("s", url, Filter(kinds = listOf(1)))
            val fixture =
                PoolFixture(scope, listOf(stream), answer = { _, _ ->
                    delay(2_100)
                    PagedFetchResult(0, PagedFetchResult.End.DRAINED)
                })
            val pool = fixture.pool()
            pool.rebuildRoster()
            val startedAt = System.currentTimeMillis() / 1000
            pool.visit(VisitPool.VisitKey(url, "s"))
            val since =
                fixture.tails.values
                    .single()
                    .single()
                    .since!!
            assertTrue(since <= startedAt - VisitPool.TAIL_OVERLAP_SECONDS + 1, "an event published during the walk is asked for: $since against a visit begun at $startedAt")
        }

    @Test
    fun `a visit our store cut short starts the next one at the same ask, a refused one after it`() =
        withScope { scope ->
            val stream = PoolFixture.stream("s", url, Filter(kinds = listOf(1))).copy(trusted = true)
            val asks = listOf(1, 6, 7).map { RosterBuilder.Ask(stream, Filter(kinds = listOf(it))) }
            val stalled =
                object : EventIndex by InMemoryEventIndex() {
                    override suspend fun put(doc: EventDoc) = awaitCancellation()

                    override suspend fun putAll(docs: List<EventDoc>) = awaitCancellation()
                }
            var refuses: Int? = null
            val fixture =
                PoolFixture(
                    scope,
                    listOf(stream),
                    answer = { filter, onEvent ->
                        val kind = filter.kinds!!.single()
                        when {
                            kind == refuses -> {
                                PagedFetchResult(0, PagedFetchResult.End.CLOSED, "error: not now")
                            }

                            kind == 6 -> {
                                onEvent(PoolFixture.event(1, 1_700_000_000, kind = 6))
                                PagedFetchResult(1, PagedFetchResult.End.DRAINED)
                            }

                            else -> {
                                PagedFetchResult(0, PagedFetchResult.End.DRAINED)
                            }
                        }
                    },
                    index = stalled,
                )
            val pool = fixture.pool(quietGiveUpMs = 200, roster = rosterOf("s" to asks))
            pool.rebuildRoster()
            val key = VisitPool.VisitKey(url, "s")

            fun askedFirst(from: Int) = fixture.asked[from].kinds!!.single()
            pool.visit(key)
            var from = fixture.asked.size
            refuses = 6
            pool.visit(key)
            assertEquals(6, askedFirst(from), "our own stall is not the relay's answer to that ask")
            from = fixture.asked.size
            pool.visit(key)
            assertEquals(7, askedFirst(from), "a refusal is, so the asks behind it get their turn")
        }

    @Test
    fun `a refusal nobody heard a sentence for is waited on once`() =
        withScope { scope ->
            val waits = AtomicInteger()
            val silent =
                object : RelayComplaints {
                    override fun since(
                        url: NormalizedRelayUrl,
                        sinceMs: Long,
                    ): String? = null

                    override suspend fun awaitSince(
                        url: NormalizedRelayUrl,
                        sinceMs: Long,
                        graceMs: Long,
                    ): String? = null.also { waits.incrementAndGet() }
                }
            val stream = PoolFixture.stream("s", url, Filter(kinds = listOf(1)))
            val fixture = PoolFixture(scope, listOf(stream), answer = { _, _ -> PagedFetchResult(0, PagedFetchResult.End.IDLE) })
            val pool = fixture.pool(complaints = silent)
            pool.rebuildRoster()
            pool.visit(VisitPool.VisitKey(url, "s"))
            assertEquals(1, waits.get())
        }

    @Test
    fun `a stray cancellation in a rebuild does not end the roster loop`() =
        withScope { scope ->
            val rebuilt = CompletableDeferred<Unit>()
            val pool =
                PoolFixture(scope, listOf(PoolFixture.stream("s", url, Filter(kinds = listOf(1))))).pool(
                    roster = {
                        rebuilt.complete(Unit)
                        throw CancellationException("a store call's own")
                    },
                )
            val loop = scope.launch { pool.rosterLoop() }
            rebuilt.await()
            delay(300)
            assertTrue(loop.isActive, "the next rebuild still comes")
        }

    @Test
    fun `the socket budget warning measures against the client's own ceiling`() {
        fun warned(budget: Int): String {
            val before = System.err
            val out = ByteArrayOutputStream()
            System.setErr(PrintStream(out, true))
            try {
                VisitPool.warnOnSocketBudget(listOf("a", "b").map { PoolFixture.stream(it, url, Filter()).copy(visitConcurrency = 10, maxLiveConcurrency = budget) })
            } finally {
                System.setErr(before)
            }
            return out
                .toString()
                .lines()
                .filter { "dispatcher ceiling" in it }
                .joinToString()
        }
        assertEquals("", warned(600), "two default live budgets fit")
        assertTrue("4096" in warned(2_000), "a budget past it is said, against the real ceiling")
    }
}
