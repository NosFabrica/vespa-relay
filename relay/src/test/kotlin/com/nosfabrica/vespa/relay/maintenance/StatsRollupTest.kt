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
    /**
     * Every question asked of the engine, in order. [spans] is the one answer a
     * test varies: an empty one is a mirror that has published nothing lately.
     */
    private class FakeQueries(
        private val spans: String = SPAN_BY_KIND,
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
            val body =
                when {
                    pipeline == StatsYql.TOTAL -> TOTAL

                    pipeline == StatsYql.distinct("pubkey") -> DISTINCT

                    pipeline == StatsYql.countsBy("kind") -> COUNTS_BY_KIND

                    pipeline == StatsYql.spanBy("kind") -> spans

                    pipeline == StatsYql.nested("kind", StatsYql.DAY) -> COUNTS_BY_KIND

                    // Nothing here reads buckets, so every bucketed series shares one shape.
                    else -> COUNTS_BY_DAY
                }
            return Json.parseToJsonElement(body).jsonObject
        }
    }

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
            assertTrue(asked.any { it.pipeline == StatsYql.countsBy("kind") && it.where == StatsYql.ALL }, "the kind histogram walks the whole store")
            assertTrue(asked.any { it.pipeline == StatsYql.TOTAL && it.where == StatsYql.ALL }, "the event total walks the whole store")
            assertTrue(
                asked.any { it.pipeline == StatsYql.distinct("pubkey") && 30382 in it.where.kinds },
                "the score providers walk every stored score",
            )
            assertTrue(asked.any { it.pipeline.contains("each(all(group(pubkey)") }, "distinct authors per bucket is a charts cost")
            assertTrue(asked.any { it.pipeline.contains(StatsYql.TAG) }, "the relay distribution groups tag_index")
            assertTrue(
                asked.any { it.pipeline == StatsYql.distinct("pubkey") && 9735 in it.where.kinds },
                "the zap wallets walk every receipt in the store to return a handful of services",
            )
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

    /** Read off the histogram's own spans, so the most optimistically dated spam is not a kind's newest. */
    @Test
    fun `a kind's last event is bounded at the present`() {
        runBlocking {
            val queries = FakeQueries()
            val doc = rollup(queries).compute()
            val spans = queries.asked.filter { it.pipeline == StatsYql.spanBy("kind") }

            assertEquals(listOf(StatsYql.upTo(NOW)), spans.map { it.where }, "one span query, and it stops at now")
            val kind0 =
                doc["kinds"]!!
                    .jsonObject["data"]!!
                    .jsonObject["all"]!!
                    .jsonArray
                    .map { it.jsonObject }
                    .single { it["kind"]!!.jsonPrimitive.content == "0" }
            assertEquals(1_754_581_422L, kind0["lastSeen"]!!.jsonPrimitive.content.toLong())
            assertEquals(
                NOW,
                doc["kinds"]!!
                    .jsonObject["data"]!!
                    .jsonObject["asOf"]!!
                    .jsonPrimitive.content
                    .toLong(),
                "the page measures every lastSeen from the bound the spans were cut at",
            )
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
            assertEquals(List(2) { "2026-07-20T00:00:00Z" }, starts { StatsYql.WEEK in it }, "twenty-six weeks from a Monday, this one the last")
            assertEquals("2026-07-20", StatsYql.isoWeekStart(((Instant.parse("2026-07-20T00:00:00Z").epochSecond + 259_200) / 604_800).toString()))
        }
    }

    // ---- what a failure costs ------------------------------------------------

    /** A failure's own message can quote a host or a body; the public document carries only its class. */
    @Test
    fun `a failed query publishes no exception text`() {
        runBlocking {
            val queries = FakeQueries(failing = setOf(StatsYql.TOTAL))
            val corpus = rollup(queries).compute()["corpus"]!!.jsonObject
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
            val corpus = rollup(FakeQueries(cancelling = setOf(StatsYql.TOTAL))).compute()["corpus"]!!.jsonObject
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
            val queries = FakeQueries(failing = setOf(StatsYql.TOTAL))
            val corpus = rollup(queries).compute()["corpus"]!!.jsonObject

            assertEquals("failed", corpus["status"]!!.jsonPrimitive.content, "both of the section's own queries were refused")
            assertTrue(corpus["errors"]!!.jsonObject.keys.containsAll(setOf("events", "futureDated")), "both counts use that pipeline")
            val timings = assertNotNull(corpus["queryMs"]).jsonObject
            assertEquals(setOf("events", "futureDated"), timings.keys, "every attempt is timed, under the key its error would carry")
            assertNull(corpus["data"]!!.jsonObject["events"], "a refused count is absent rather than zero")
        }
    }

    // ---- helpers ------------------------------------------------------------

    private companion object {
        const val NOW = 1_800_000_000L

        // Vespa 8.733, the captures StatsYqlTest asserts the readers against.
        const val TOTAL =
            """{"id":"toplevel","fields":{"totalCount":602},"children":[{"id":"group:root:0","fields":{"count()":602}}]}"""
        const val DISTINCT =
            """{"id":"toplevel","children":[{"id":"group:root:0","children":[{"id":"grouplist:pubkey","fields":{"count()":417}}]}]}"""
        const val COUNTS_BY_KIND =
            """{"id":"toplevel","children":[{"id":"group:root:0","children":[{"id":"grouplist:kind","children":[
              {"id":"group:long:1","value":"1","fields":{"count()":83}},
              {"id":"group:long:0","value":"0","fields":{"count()":79}},
              {"id":"group:long:3","value":"3","fields":{"count()":65}}]}]}]}"""
        const val SPAN_BY_KIND =
            """{"id":"toplevel","children":[{"id":"group:root:0","children":[{"id":"grouplist:kind","children":[
              {"id":"group:long:0","value":"0","fields":{"min(created_at)":1751137726,"max(created_at)":1754581422}},
              {"id":"group:long:1","value":"1","fields":{"min(created_at)":1751277649,"max(created_at)":1754533972}}]}]}]}"""
        const val COUNTS_BY_DAY =
            """{"id":"toplevel","children":[{"id":"group:root:0","children":[{"id":"grouplist:time.date(created_at)","children":[
              {"id":"group:string:2025-1-5","value":"2025-1-5","fields":{"count()":1}}]}]}]}"""
    }
}
