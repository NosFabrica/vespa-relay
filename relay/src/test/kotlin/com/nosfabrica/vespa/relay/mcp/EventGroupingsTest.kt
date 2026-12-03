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
import kotlin.test.assertTrue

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
    ) = AgentQuery.compile(text, kinds, null, since, until, null, "e".repeat(64), defaultLimit = 500, maxLimit = 5_000)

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
            assertContains(refused(query("", kinds = listOf(1), since = "2026-10-01", until = "2026-11-01"), by), "at most 31 days")
            grouper.scope(query("", kinds = listOf(1), since = "2026-10-01", until = "2026-10-31"), by)
        }
    }

    @Test
    fun `a grouping cannot honour words so a query with words is refused`() {
        assertContains(refused(query("bitcoin", kinds = listOf(1), since = "2026-11-15"), GroupBy.DAY), "cannot read words")
        grouper.scope(query("#bitcoin sort:recent", kinds = listOf(1), since = "2026-11-15"), GroupBy.DAY)
    }

    @Test
    fun `authors are counted largest first and cut in relay code and never sorted by the engine`(): Unit =
        runBlocking {
            val leaves = (1..150).map { i -> "%064x".format(i) to i.toLong() }.toTypedArray()
            val store = Recording { groups(*leaves) }
            val g = EventGroupings(store) { now }
            val q = query("", kinds = listOf(1), since = "2026-11-15")
            val grouped = g.group(g.scope(q, GroupBy.AUTHOR), GroupBy.AUTHOR)
            assertEquals(EventGroupings.MAX_GROUPS, grouped.shown.size)
            assertEquals(150, grouped.total)
            assertEquals(NPub.create("%064x".format(150)), grouped.shown.first().key)
            assertEquals(150L, grouped.shown.first().count)
            val (pipeline, scope) = store.asked.single()
            assertTrue("max(" !in pipeline && "order(" !in pipeline, "the author-sharded store refuses a group limit or an order outside each(): $pipeline")
            assertEquals(listOf(1), scope.kinds)
        }

    @Test
    fun `hashtags are the t pairs of the tag index merged across case`(): Unit =
        runBlocking {
            val g = EventGroupings(Recording { groups("t:Bitcoin" to 2, "t:bitcoin" to 3, "p:${"b".repeat(64)}" to 9, "t:nostr" to 4) }) { now }
            val grouped = g.group(g.scope(query("", kinds = listOf(1), since = "2026-11-15"), GroupBy.HASHTAG), GroupBy.HASHTAG)
            assertEquals(listOf("bitcoin" to 5L, "nostr" to 4L), grouped.shown.map { it.key to it.count })
        }

    @Test
    fun `days come back in calendar order as ISO dates`(): Unit =
        runBlocking {
            val g = EventGroupings(Recording { groups("2026-11-9" to 1, "2026-11-10" to 7, "2026-11-8" to 2) }) { now }
            val grouped = g.group(g.scope(query("", kinds = listOf(1), since = "2026-11-08"), GroupBy.DAY), GroupBy.DAY)
            assertEquals(listOf("2026-11-08", "2026-11-09", "2026-11-10"), grouped.shown.map { it.key })
        }
}
