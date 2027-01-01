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
package com.nosfabrica.vespa.relay.maintenance

import com.nosfabrica.vespa.eventstore.EngineReads
import com.nosfabrica.vespa.relay.web.StatsSnapshot
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import java.time.Instant
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * Which queries the rollup asks. Against [StatsQueries] that
 * is an assertion over a recorded list, and the fake is loose about the answers.
 */
class StatsRollupTest {
    /** Every question asked of the engine, in order, answered over [stored] where the answer is a count by kind. */
    private class FakeQueries(
        private val stored: List<Stored> = STORED,
        /** The months, by any instant in them, whose count by kind fails. */
        private val failingAt: Set<Long> = emptySet(),
        private val failing: Set<String> = emptySet(),
        /** Refused with a CancellationException nobody cancelled. */
        private val cancelling: Set<String> = emptySet(),
        /** Refused as the store refuses a pipeline author sharding cannot answer. */
        private val refusing: Set<String> = emptySet(),
    ) : StatsQueries {
        data class Ask(
            val pipeline: String,
            val where: StatsYql.Scope,
            val source: EngineReads.Source,
        )

        val asked = mutableListOf<Ask>()

        override suspend fun group(
            pipeline: String,
            scope: StatsYql.Scope,
            source: EngineReads.Source,
        ): JsonObject {
            asked += Ask(pipeline, scope, source)
            if (pipeline in cancelling) throw CancellationException("the client gave up on `$pipeline`")
            if (pipeline in refusing) throw StatsQueryRefused("the store's grouping read failed")
            if (pipeline in failing) error("vespa 400 — refused `$pipeline`")
            if (pipeline == StatsYql.KIND_COUNTS) {
                if (failingAt.any { it in scope }) error("vespa 400 — refused a month")
                return kindCounts(stored.filter { it.createdAt in scope })
            }
            val body =
                when {
                    pipeline == StatsYql.distinct("pubkey") -> DISTINCT

                    pipeline.startsWith("all(group(pubkey) max(") || pipeline == StatsYql.countsBy("pubkey") -> signers(scope)

                    pipeline == StatsYql.nested("kind", StatsYql.DAY) -> COUNTS_BY_KIND

                    // Nothing here reads buckets, so every bucketed series shares one shape.
                    else -> COUNTS_BY_DAY
                }
            return Json.parseToJsonElement(body).jsonObject
        }
    }

    /** [events] of one [kind], all signed at [createdAt]. */
    private data class Stored(
        val kind: Int,
        val createdAt: Long,
        val events: Long,
    )

    private fun rollup(queries: FakeQueries) = StatsRollup(queries, relayUrl = "wss://relay.example", nowSeconds = { NOW })

    /** The members that describe the document rather than being a section a panel reads. */
    private fun sectionsOf(doc: JsonObject) = doc.keys - setOf("schema", "relay", "title", "generatedAt", "scope", "counted", "countedAs", "timezone", "tiers")

    // ---- the tiering itself -------------------------------------------------

    @Test
    fun `the charts tier is where the corpus-wide groupings live`() {
        runBlocking {
            val queries = FakeQueries()
            rollup(queries).compute()
            val asked = queries.asked

            assertTrue(
                asked.any { it.pipeline == StatsYql.distinct("pubkey") && it.where == StatsYql.ALL },
                "the store's distinct authors are counted here, once every slow pass",
            )
            assertTrue(asked.any { it.pipeline.contains("each(all(group(pubkey)") }, "distinct authors per bucket is a charts cost")
            assertTrue(asked.any { it.pipeline.contains(StatsYql.TAG) }, "the relay distribution groups tag_index")
        }
    }

    /** The engine holds 16 bytes for every event a grouping matches, so what a query matches is what it costs. */
    @Test
    fun `only the store's distinct authors and the small kinds are asked of more than about a month`() {
        runBlocking {
            val queries = FakeQueries()
            val doc = rollup(queries).compute()

            fun wide(queries: FakeQueries) = queries.asked.filter { it.source == EngineReads.Source.EVENTS && !it.where.narrow() }
            assertEquals(
                listOf(StatsYql.ofKind(10040), StatsYql.ALL, StatsYql.ofKind(10002)),
                wide(queries).map { it.where },
                "one 10040 and one 10002 an author; the rest is the one query STATS_ALL_TIME_AUTHORS turns off",
            )
            assertEquals(
                "417",
                doc["authors"]!!
                    .jsonObject["data"]!!
                    .jsonObject["pubkeys"]!!
                    .jsonPrimitive.content,
            )

            val without = FakeQueries()
            val authors = StatsRollup(without, relayUrl = "wss://relay.example", allTimeAuthors = false, nowSeconds = { NOW }).compute()["authors"]!!.jsonObject
            assertTrue(wide(without).none { it.where == StatsYql.ALL })
            assertEquals(JsonObject(emptyMap()), authors["data"], "not counted is absent, never zero")
            assertEquals("ok", authors["status"]!!.jsonPrimitive.content)
            assertTrue("STATS_ALL_TIME_AUTHORS" in authors["note"]!!.jsonPrimitive.content)
        }
    }

    /** Before January 2023 and after now are slices too, or the total is short of them. */
    @Test
    fun `the months add up to the store`() {
        runBlocking {
            val doc = rollup(FakeQueries()).compute()

            fun data(section: String) = doc[section]!!.jsonObject["data"]!!.jsonObject

            fun JsonObject.long(key: String) = this[key]!!.jsonPrimitive.content.toLong()
            assertEquals(STORED.sumOf { it.events }, data("corpus").long("events"))
            assertEquals(5L, data("corpus").long("futureDated"))
            assertEquals(12L, data("trust").long("scores"))
            assertEquals(9L, data("zaps").long("receipts"))
            val kind1 = data("kinds")["all"]!!.jsonArray.map { it.jsonObject }.single { it.long("kind") == 1L }
            assertEquals(3L + 83 + 40 + 5, kind1.long("events"))
            assertEquals(ANCIENT, kind1.long("firstSeen"))
            assertEquals(LAST_MONTH, kind1.long("lastSeen"), "the events dated past now are counted, and date nothing")

            val months = data("activity")["months"]!!.jsonArray.map { it.jsonObject }
            assertEquals(49, months.size, "a month that holds nothing is a bar of zero")
            assertEquals(40L + 2, months.single { it["period"]!!.jsonPrimitive.content == "2026-12" }.long("events"))
            assertEquals(417L, months.single { it["period"]!!.jsonPrimitive.content == "2026-12" }.long("pubkeys"))
            assertEquals(0L, months.single { it["period"]!!.jsonPrimitive.content == "2023-02" }.long("pubkeys"))
        }
    }

    /** One service signs in every month it is up, so its months' counts do not add: their names do. */
    @Test
    fun `a service signing in two months is one service`() {
        runBlocking {
            val queries = FakeQueries()
            val doc = rollup(queries).compute()
            assertEquals(
                "3",
                doc["zaps"]!!
                    .jsonObject["data"]!!
                    .jsonObject["wallets"]!!
                    .jsonPrimitive.content,
                "a and b in one month, b and c in the next",
            )
            val asked = queries.asked.filter { it.where.kinds == listOf(9735) && "pubkey" in it.pipeline }
            assertEquals(2, asked.size, "only the months that hold a receipt are asked")
        }
    }

    @Test
    fun `a month that failed leaves no total short of it`() {
        runBlocking {
            val doc = rollup(FakeQueries(failingAt = setOf(SUMMER))).compute()

            fun section(name: String) = doc[name]!!.jsonObject
            assertEquals("partial", section("kinds")["status"]!!.jsonPrimitive.content)
            assertEquals(setOf("events.2025-08"), section("kinds")["errors"]!!.jsonObject.keys)
            assertNull(section("kinds")["data"]!!.jsonObject["all"])
            assertNull(section("corpus")["data"]!!.jsonObject["events"])
            assertEquals("5", section("corpus")["data"]!!.jsonObject["futureDated"]!!.jsonPrimitive.content, "its own slice answered")
            assertTrue("2025-08" in section("corpus")["errors"]!!.jsonObject["events"]!!.jsonPrimitive.content)
            assertNull(section("trust")["data"]!!.jsonObject["scores"])
            assertNull(section("zaps")["data"]!!.jsonObject["wallets"])

            assertEquals(setOf("months.events"), section("activity")["errors"]!!.jsonObject.keys, "said once, whatever the number of months")
            val months = section("activity")["data"]!!.jsonObject["months"]!!.jsonArray.map { it.jsonObject }
            assertFalse(months.any { it["period"]!!.jsonPrimitive.content == "2025-08" }, "no bar, rather than a bar of zero")
            assertEquals(48, months.size)
            assertTrue(months.none { "pubkeys" in it }, "the authors' chart is whole or absent")
        }
    }

    /** Counting the months takes a while on a large store, and what arrives meanwhile was not signed in the future. */
    @Test
    fun `the future is counted before the months, not after them`() {
        runBlocking {
            val queries = FakeQueries()
            val _ = rollup(queries).compute()
            assertEquals(StatsYql.after(NOW), queries.asked.first().where)
        }
    }

    /** 200 queries at twenty minutes each was three days on one pass. */
    @Test
    fun `an engine that answers nothing ends the asking, and the next pass asks again`() {
        runBlocking {
            val asked = AtomicInteger()
            val silent =
                object : StatsQueries {
                    override suspend fun group(
                        pipeline: String,
                        scope: StatsYql.Scope,
                        source: EngineReads.Source,
                    ): JsonObject {
                        asked.incrementAndGet()
                        throw StatsQueryTimedOut("vespa did not answer")
                    }
                }
            val waited = AtomicInteger()
            val rollup = StatsRollup(silent, relayUrl = "wss://relay.example", nowSeconds = { NOW }, ready = { waited.incrementAndGet() })
            val doc = rollup.compute()
            assertEquals(2, asked.get())
            assertEquals(2, waited.get(), "the store is looked at before each query")
            assertEquals("failed", doc["kinds"]!!.jsonObject["status"]!!.jsonPrimitive.content)
            assertTrue(
                "not asked" in
                    doc["authors"]!!
                        .jsonObject["errors"]!!
                        .jsonObject["pubkeys"]!!
                        .jsonPrimitive.content,
            )
            val _ = rollup.compute()
            assertEquals(4, asked.get())
        }
    }

    /** It refuses a group limit, so nothing bounds the names it would return: how many there are is asked first. */
    @Test
    fun `an author-sharded store is refused one limit, then asked how many signers before who`() {
        runBlocking {
            val bounded = StatsYql.largestBy("pubkey", 100_000, precision = 100_000)
            val queries = FakeQueries(refusing = setOf(bounded))
            val doc = rollup(queries).compute()
            val asked = queries.asked.filter { it.where.kinds == listOf(9735) && "pubkey" in it.pipeline }.map { it.pipeline }
            val names = StatsYql.countsBy("pubkey")
            val count = StatsYql.distinct("pubkey")
            assertEquals(listOf(bounded, count, names, count, names), asked)
            assertEquals("ok", doc["zaps"]!!.jsonObject["status"]!!.jsonPrimitive.content, "${doc["zaps"]}")
        }
    }

    /** Grouped whole, the other tags of 60 long relay lists were groups enough to kill the query container. */
    @Test
    fun `the relay distribution groups relays alone, and no more than a bound where the engine takes one`() {
        runBlocking {
            val bounded = FakeQueries()
            rollup(bounded).compute()
            val asked = bounded.asked.single { it.pipeline.contains(StatsYql.TAG) }.pipeline
            assertEquals("all(group(tag_index) filter(regex(\"r:.*\", tag_index)) max(100000) precision(100000) order(-count()) each(output(count())))", asked)

            // An author-sharded store refuses the bound: the relays are still counted, still alone.
            val sharded = FakeQueries(refusing = setOf(asked))
            val doc = rollup(sharded).compute()
            assertEquals(listOf(asked, "all(group(tag_index) filter(regex(\"r:.*\", tag_index)) each(output(count())))"), sharded.asked.map { it.pipeline }.filter { it.contains(StatsYql.TAG) })
            assertTrue("$doc".contains("NIP-65"), "the section is published")
        }
    }

    /**
     * StatsSnapshot clears stale members by the declaration, so a section published outside it is one
     * nobody clears. No `sync` member: what the mirror holds for a reader is the sync's to answer.
     */
    @Test
    fun `the rollup publishes exactly the sections its tier declares, and nothing of the sync's`() {
        runBlocking {
            val charts = rollup(FakeQueries()).compute()

            assertEquals(StatsRollup.SECTIONS, sectionsOf(charts))
            assertNull(charts["sync"])
        }
    }

    /** The `sections` list is the published set, not the owned one; an absent `sync` named reads as a failure. */
    @Test
    fun `a pass states its own cadence`() {
        runBlocking {
            val doc = rollup(FakeQueries()).compute(everySeconds = 900)
            val tier = assertNotNull(doc["tiers"]).jsonObject["charts"]!!.jsonObject

            assertEquals(900, tier["everySeconds"]!!.jsonPrimitive.content.toInt())
            assertNotNull(tier["generatedAt"], "a pass is dated on its own, not only through the document")
            assertNotNull(tier["tookMs"])
            assertEquals(sectionsOf(doc).toList().sorted(), tier["sections"]!!.jsonArray.map { it.jsonPrimitive.content }.sorted())
            assertNull(doc["tiers"]!!.jsonObject["counters"], "a pass claims nothing about the other half of the document")
            // A document computed in two passes has no one duration.
            assertNull(doc["tookMs"])
        }
    }

    /** The page's tiles read these members, so they keep their places whichever pass computes them. */
    @Test
    fun `the corpus and trust totals keep the members the page reads`() {
        runBlocking {
            val charts = rollup(FakeQueries()).compute()
            val corpus = charts["corpus"]!!.jsonObject["data"]!!.jsonObject

            // No `newestEvent`: a pass hours old cannot say how fresh the store is; the page asks the relay.
            assertEquals(setOf("events", "futureDated", "asOf"), corpus.keys)
            assertEquals(
                setOf("scoredPubkeys", "observers", "providers", "scores"),
                charts["trust"]!!.jsonObject["data"]!!.jsonObject.keys,
            )
            assertEquals(
                setOf("pubkeys"),
                charts["authors"]!!.jsonObject["data"]!!.jsonObject.keys,
                "the store's distinct authors moved to a section that states its own age",
            )
            assertNotNull(charts["kinds"]!!.jsonObject["data"]!!.jsonObject["total"], "how many kinds is the histogram's own number now")
        }
    }

    // ---- per-kind freshness ---------------------------------------------------

    /** The page measures every `lastSeen` from the bound it was cut at. */
    @Test
    fun `the kinds are dated by the moment their counts were cut at`() {
        runBlocking {
            val queries = FakeQueries()
            val doc = rollup(queries).compute()
            assertEquals(
                NOW,
                doc["kinds"]!!
                    .jsonObject["data"]!!
                    .jsonObject["asOf"]!!
                    .jsonPrimitive.content
                    .toLong(),
            )
            assertEquals(StatsYql.after(NOW), queries.asked.first { it.pipeline == StatsYql.KIND_COUNTS }.where)
        }
    }

    // ---- the windows ---------------------------------------------------------

    /** NOW is Friday 2027-01-15 08:00 UTC: a window cut at that time of day would draw its first bucket short. */
    @Test
    fun `every daily and weekly series starts on its first bucket's boundary and has as many as it says`() {
        runBlocking {
            val queries = FakeQueries()
            val _ = rollup(queries).compute()

            fun starts(of: (String) -> Boolean) = queries.asked.filter { it.where.since != null && of(it.pipeline) }.map { Instant.ofEpochSecond(it.where.since!!).toString() }
            val daily = starts { StatsYql.DAY in it }
            // Two for activity (events and authors), one for the zaps, one for the kinds.
            assertEquals(List(4) { "2026-12-17T00:00:00Z" }, daily, "thirty days, today's the last")
            val weekly = starts { StatsYql.WEEK in it }.distinct()
            assertEquals("2026-07-20T00:00:00Z", weekly.first(), "twenty-six weeks from a Monday, this one the last")
            assertEquals(List(7) { Instant.parse(weekly.first()).plusSeconds(it * 4 * 604_800L).toString() }, weekly, "each slice starts on a Monday")
            assertEquals("2026-07-20", StatsYql.isoWeekStart(((Instant.parse("2026-07-20T00:00:00Z").epochSecond + 259_200) / 604_800).toString()))
        }
    }

    // ---- what a failure costs ------------------------------------------------

    /** A failure's own message can quote a host or a body; the public document carries only its class. */
    @Test
    fun `a failed query publishes no exception text`() {
        runBlocking {
            val queries = FakeQueries(failing = setOf(StatsYql.distinct("pubkey")))
            val corpus = rollup(queries).compute()["authors"]!!.jsonObject
            val errors = corpus["errors"]!!.jsonObject.values.map { it.jsonPrimitive.content }
            assertTrue(errors.isNotEmpty())
            errors.forEach {
                assertFalse("refused" in it, "the exception's own words were published: $it")
                assertEquals("IllegalStateException (detail in the relay log)", it)
            }
        }
    }

    @Test
    fun `a query cancelled from within is that query's failure, and a pass that breaks does not end the passes`(): Unit =
        runBlocking {
            val corpus = rollup(FakeQueries(cancelling = setOf(StatsYql.distinct("pubkey")))).compute()["authors"]!!.jsonObject
            assertEquals("failed", corpus["status"]!!.jsonPrimitive.content)

            val asks = AtomicInteger()
            val breaking = StatsRollup(FakeQueries(), relayUrl = "wss://relay.example", nowSeconds = { if (asks.getAndIncrement() == 0) throw CancellationException("not a shutdown") else NOW })
            val snapshot = StatsSnapshot()
            val scope = CoroutineScope(SupervisorJob())
            launchStatsRollup(scope, breaking, snapshot, everySeconds = 1)
            try {
                withTimeout(10_000) { while (snapshot.served() == null) delay(20) }
            } finally {
                scope.cancel()
            }
        }

    /** Which queries can afford the fast cadence is a measurement; a slow refusal is its own problem. */
    @Test
    fun `every query is timed, including the ones that fail`() {
        runBlocking {
            val queries = FakeQueries(failing = setOf(StatsYql.distinct("pubkey")))
            val authors = rollup(queries).compute()["authors"]!!.jsonObject

            assertEquals("failed", authors["status"]!!.jsonPrimitive.content)
            assertEquals(setOf("pubkeys"), authors["errors"]!!.jsonObject.keys)
            assertEquals(setOf("pubkeys"), assertNotNull(authors["queryMs"]).jsonObject.keys, "every attempt is timed, under the key its error would carry")
            assertNull(authors["data"]!!.jsonObject["pubkeys"], "a refused count is absent rather than zero")
        }
    }

    // ---- helpers ------------------------------------------------------------

    private companion object {
        /** 2027-01-15 08:00 UTC. */
        const val NOW = 1_800_000_000L
        const val ANCIENT = 1_600_000_000L
        val SUMMER = Instant.parse("2025-08-07T12:00:00Z").epochSecond
        val LAST_MONTH = Instant.parse("2026-12-31T23:59:59Z").epochSecond

        val STORED =
            listOf(
                Stored(1, ANCIENT, 3),
                Stored(1, SUMMER, 83),
                Stored(1, LAST_MONTH, 40),
                Stored(1, NOW + 1, 5),
                Stored(0, SUMMER, 79),
                Stored(30382, SUMMER, 12),
                Stored(9735, SUMMER, 7),
                Stored(9735, LAST_MONTH, 2),
            )

        operator fun StatsYql.Scope.contains(createdAt: Long) = createdAt >= (since ?: Long.MIN_VALUE) && createdAt <= (until ?: Long.MAX_VALUE)

        /** About a month at most, or an open end: nothing but what predates Nostr or has not happened. */
        fun StatsYql.Scope.narrow(): Boolean {
            val (from, to) = (since ?: return until != null && until < 1_672_531_200L) to (until ?: return since > NOW)
            return to - from <= 31 * 86_400L
        }

        /** As Vespa answers [StatsYql.KIND_COUNTS] over [matched]. */
        fun kindCounts(matched: List<Stored>): JsonObject {
            val groups =
                matched.groupBy { it.kind }.entries.joinToString { (kind, of) ->
                    """{"id":"group:long:$kind","value":"$kind","fields":{"count()":${of.sumOf { it.events }},"min(created_at)":${of.minOf { it.createdAt }},"max(created_at)":${of.maxOf { it.createdAt }}}}"""
                }
            val list = if (matched.isEmpty()) "" else """{"id":"grouplist:kind","children":[$groups]}"""
            return Json.parseToJsonElement("""{"id":"toplevel","fields":{"totalCount":${matched.sumOf { it.events }}},"children":[{"id":"group:root:0","children":[$list]}]}""").jsonObject
        }

        /** `a` and `b` sign in the summer, `b` and `c` last month. */
        fun signers(scope: StatsYql.Scope): String {
            val names = if (SUMMER in scope) listOf("a", "b") else listOf("b", "c")
            return """{"children":[{"id":"grouplist:pubkey","children":[${names.joinToString { """{"id":"group:string:$it","value":"$it","fields":{"count()":1}}""" }}]}]}"""
        }

        // Vespa 8.733, the captures StatsYqlTest asserts the readers against.
        const val DISTINCT =
            """{"id":"toplevel","children":[{"id":"group:root:0","children":[{"id":"grouplist:pubkey","fields":{"count()":417}}]}]}"""
        const val COUNTS_BY_KIND =
            """{"id":"toplevel","children":[{"id":"group:root:0","children":[{"id":"grouplist:kind","children":[
              {"id":"group:long:1","value":"1","fields":{"count()":83}},
              {"id":"group:long:0","value":"0","fields":{"count()":79}},
              {"id":"group:long:3","value":"3","fields":{"count()":65}}]}]}]}"""
        const val COUNTS_BY_DAY =
            """{"id":"toplevel","children":[{"id":"group:root:0","children":[{"id":"grouplist:time.date(created_at)","children":[
              {"id":"group:string:2025-1-5","value":"2025-1-5","fields":{"count()":1}}]}]}]}"""
    }
}
