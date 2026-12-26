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
package com.nosfabrica.vespa.relay.mcp

import com.nosfabrica.vespa.eventstore.EngineReads
import com.nosfabrica.vespa.relay.maintenance.StatsQueries
import com.nosfabrica.vespa.relay.maintenance.StatsQueryFailed
import com.nosfabrica.vespa.relay.maintenance.StatsYql
import com.vitorpamplona.quartz.nip19Bech32.entities.NPub
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.jsonObject
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue
import kotlin.time.Duration

/**
 * `group_by`: a grouping walks every event in scope and holds a group per value, which twice OOMed the
 * engine over a broad scope, so every guard is a refusal before any read, and the store is never asked to sort.
 */
class EventGroupingsTest {
    /** 2026-12-01T00:00:00Z, so a window "to now" ends there. */
    private val now = 1_764_547_200L + 365L * 86_400L
    private val alice = "a".repeat(64)

    private class Recording(
        private val answer: (String) -> JsonObject,
    ) : StatsQueries {
        val asked = mutableListOf<Pair<String, StatsYql.Scope>>()

        override suspend fun group(
            pipeline: String,
            scope: StatsYql.Scope,
            source: EngineReads.Source,
        ): JsonObject {
            asked += pipeline to scope
            return answer(pipeline)
        }
    }

    private fun groups(vararg leaves: Pair<String, Long>): JsonObject {
        val children = leaves.joinToString(",") { (v, n) -> """{"id":"group:string:$v","value":"$v","fields":{"count()":$n}}""" }
        return Json.parseToJsonElement("""{"id":"toplevel","children":[{"id":"group:root:0","children":[{"id":"grouplist:x","children":[$children]}]}]}""").jsonObject
    }

    private fun query(
        text: String,
        kinds: List<Int>? = null,
        since: String? = null,
        until: String? = null,
    ) = AgentQuery.compile(text, kinds, null, since, until, pathObserver = "e".repeat(64), noLens = "no lens", defaultLimit = 500, maxLimit = 5_000)

    private val grouper = EventGroupings(Recording { groups() }) { now }

    private fun refused(
        q: AgentQuery,
        by: GroupBy,
    ): String = assertFailsWith<AgentQuery.Refused> { grouper.scope(q, by) }.message!!

    @Test
    fun `a window of at most ninety days with kinds named is grouped and one day more is refused`() {
        val scope = grouper.scope(query("", kinds = listOf(1), since = "2026-01-01", until = "2026-03-31"), GroupBy.DAY)
        assertEquals(listOf(1), scope.kinds)
        assertContains(refused(query("", kinds = listOf(1), since = "2026-01-01", until = "2026-04-01"), GroupBy.DAY), "91 days")
    }

    @Test
    fun `a grouping needs a since and ends at now`() {
        assertContains(refused(query("", kinds = listOf(1)), GroupBy.KIND), "needs a window")
        val scope = grouper.scope(query("", kinds = listOf(1), since = "2026-11-15"), GroupBy.KIND)
        assertEquals(now, scope.until, "a window open at the top is closed at now, not at the far future")
    }

    @Test
    fun `a grouping over every kind and everyone is refused but a from or to scope is enough`() {
        assertContains(refused(query("", since = "2026-11-15"), GroupBy.DAY), "kinds named")
        val scope = grouper.scope(query("from:${NPub.create(alice)}", since = "2026-11-15"), GroupBy.KIND)
        assertEquals(listOf(alice), scope.authors)
        val tagged = grouper.scope(query("to:${NPub.create(alice)}", since = "2026-11-15"), GroupBy.DAY)
        assertEquals(mapOf("p" to listOf(alice)), tagged.tags)
    }

    @Test
    fun `author and hashtag groupings need kinds and at most a month`() {
        for (by in listOf(GroupBy.AUTHOR, GroupBy.HASHTAG)) {
            assertContains(refused(query("from:${NPub.create(alice)}", since = "2026-11-15"), by), "needs kinds")
            assertContains(refused(query("to:${NPub.create(alice)}", kinds = listOf(1), since = "2026-10-01", until = "2026-11-01"), by), "at most 31 days")
            grouper.scope(query("to:${NPub.create(alice)}", kinds = listOf(1), since = "2026-10-01", until = "2026-10-31"), by)
        }
    }

    @Test
    fun `a grouping names at most three kinds`() {
        assertContains(refused(query("", kinds = listOf(1, 6, 7, 16), since = "2026-11-25"), GroupBy.DAY), "at most 3 kinds")
        grouper.scope(query("", kinds = listOf(1, 6, 7), since = "2026-11-25"), GroupBy.KIND)
    }

    @Test
    fun `an author grouping needs a hashtag or a to scope because every author in scope is a group`() {
        assertContains(refused(query("", kinds = listOf(1), since = "2026-11-25"), GroupBy.AUTHOR), "#hashtag or a to:")
        assertContains(refused(query("from:${NPub.create(alice)}", kinds = listOf(1), since = "2026-11-25"), GroupBy.AUTHOR), "#hashtag or a to:")
        grouper.scope(query("#bitcoin", kinds = listOf(1), since = "2026-11-25"), GroupBy.AUTHOR)
        grouper.scope(query("to:${NPub.create(alice)}", kinds = listOf(1), since = "2026-11-25"), GroupBy.AUTHOR)
    }

    @Test
    fun `a hashtag grouping with no from or to takes one kind over a week`() {
        assertContains(refused(query("", kinds = listOf(1), since = "2026-11-24"), GroupBy.HASHTAG), "one kind and at most 7 days")
        assertContains(refused(query("", kinds = listOf(1, 1111), since = "2026-11-25"), GroupBy.HASHTAG), "one kind and at most 7 days")
        assertContains(refused(query("#bitcoin", kinds = listOf(1), since = "2026-11-20"), GroupBy.HASHTAG), "one kind and at most 7 days")
        grouper.scope(query("", kinds = listOf(1), since = "2026-11-25"), GroupBy.HASHTAG)
        grouper.scope(query("from:${NPub.create(alice)}", kinds = listOf(1, 1111), since = "2026-11-02"), GroupBy.HASHTAG)
    }

    @Test
    fun `a grouping cannot honour words so a query with words is refused`() {
        assertContains(refused(query("bitcoin", kinds = listOf(1), since = "2026-11-15"), GroupBy.DAY), "cannot read words")
        grouper.scope(query("#bitcoin sort:recent", kinds = listOf(1), since = "2026-11-15"), GroupBy.DAY)
    }

    @Test
    fun `authors are counted largest first and the engine is asked for a bounded number of groups`(): Unit =
        runBlocking {
            val leaves = (1..150).map { i -> "%064x".format(i) to i.toLong() }.toTypedArray()
            val store = Recording { groups(*leaves) }
            val g = EventGroupings(store) { now }
            val q = query("#bitcoin", kinds = listOf(1), since = "2026-11-15")
            val grouped = g.group(g.scope(q, GroupBy.AUTHOR), GroupBy.AUTHOR)
            assertEquals(EventGroupings.MAX_GROUPS, grouped.shown.size)
            assertEquals(150, grouped.total)
            assertFalse(grouped.totalAtLeast)
            assertEquals(NPub.create("%064x".format(150)), grouped.shown.first().key)
            assertEquals(150L, grouped.shown.first().count)
            val (pipeline, scope) = store.asked.single()
            assertContains(pipeline, "max(${EventGroupings.MAX_FETCHED})", message = "the engine's answer is bounded before it is parsed")
            assertContains(pipeline, "order(-count())", message = "and keeps the largest")
            assertEquals(listOf(1), scope.kinds)
        }

    @Test
    fun `a hashtag grouping groups only the t values of the tag index and says when it hit the cap`(): Unit =
        runBlocking {
            val leaves = (1..EventGroupings.MAX_FETCHED).map { i -> "t:tag$i" to i.toLong() }.toTypedArray()
            val store = Recording { groups(*leaves) }
            val g = EventGroupings(store) { now }
            val grouped = g.group(g.scope(query("", kinds = listOf(1), since = "2026-11-25"), GroupBy.HASHTAG), GroupBy.HASHTAG)
            assertContains(store.asked.single().first, """filter(regex("t:.*", tag_index))""")
            assertTrue(grouped.totalAtLeast, "the engine stopped at the cap, so the total is a floor")
        }

    @Test
    fun `hashtags are the t pairs of the tag index counted as spelled, never summed across case`(): Unit =
        runBlocking {
            // An event tagged both Bitcoin and bitcoin is in both groups: a sum would count it twice.
            val g = EventGroupings(Recording { groups("t:Bitcoin" to 2, "t:bitcoin" to 3, "p:${"b".repeat(64)}" to 9, "t:nostr" to 4) }) { now }
            val grouped = g.group(g.scope(query("", kinds = listOf(1), since = "2026-11-25"), GroupBy.HASHTAG), GroupBy.HASHTAG)
            assertEquals(listOf("nostr" to 4L, "bitcoin" to 3L, "Bitcoin" to 2L), grouped.shown.map { it.key to it.count })
        }

    @Test
    fun `each content node is asked for well past the groups kept, so the kept counts are whole`(): Unit =
        runBlocking {
            for (by in listOf(GroupBy.AUTHOR, GroupBy.HASHTAG)) {
                val store = Recording { groups() }
                val g = EventGroupings(store) { now }
                g.group(g.scope(query("#bitcoin", kinds = listOf(1), since = "2026-11-25"), by), by)
                val precision =
                    Regex("""precision\((\d+)\)""")
                        .find(store.asked.single().first)
                        ?.groupValues
                        ?.get(1)
                        ?.toInt()
                assertTrue((precision ?: 0) >= EventGroupings.MAX_FETCHED * 5, "${by.arg}: ${store.asked.single().first}")
            }
        }

    @Test
    fun `only a grouping that ran out of time is told to narrow the window`(): Unit =
        runBlocking {
            val g = EventGroupings(Recording { groups() }) { now }
            val outOfTime = assertFailsWith<StatsQueryFailed> { g.group(g.scope(query("", kinds = listOf(1), since = "2026-11-15"), GroupBy.DAY), GroupBy.DAY, within = Duration.ZERO) }
            assertContains(g.failure(outOfTime), "narrow the window")
            assertContains(g.failure(StatsQueryFailed("the engine did not answer the question asked")), "failed on the store's side")
        }

    @Test
    fun `days come back in calendar order as ISO dates`(): Unit =
        runBlocking {
            val g = EventGroupings(Recording { groups("2026-11-9" to 1, "2026-11-10" to 7, "2026-11-8" to 2) }) { now }
            val grouped = g.group(g.scope(query("", kinds = listOf(1), since = "2026-11-08"), GroupBy.DAY), GroupBy.DAY)
            assertEquals(listOf("2026-11-08", "2026-11-09", "2026-11-10"), grouped.shown.map { it.key })
        }
}
