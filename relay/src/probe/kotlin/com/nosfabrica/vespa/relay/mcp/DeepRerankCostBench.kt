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

import com.nosfabrica.vespa.eventstore.engine.client.VespaEventIndex
import com.nosfabrica.vespa.eventstore.engine.query.EventQuery
import com.nosfabrica.vespa.eventstore.engine.query.EventYql
import kotlinx.coroutines.runBlocking
import kotlin.test.Test

/**
 * What a precise deep ranked read would cost: one word searched through an observer's rank service at
 * several `ranking.rerankCount` depths, timed, and each order compared with the profile's own. Prints and
 * asserts nothing. Selected by `-DdeepRerankBench=<vespa url>` with `-DdeepRerankObserver=<hex>` and
 * `-DdeepRerankService=<hex>`, the rank service that observer's 10040 names; `-DdeepRerankWord`, `-DdeepRerankKinds`, `-DdeepRerankDepths`,
 * `-DdeepRerankLimit` (the deepest depth by default), `-DdeepRerankReps` shape the read (docs/decisions/mcp.md has what it measured).
 */
class DeepRerankCostBench {
    @Test
    fun bench() {
        val vespa = System.getProperty("deepRerankBench") ?: return println("RERANK-BENCH skipped — run with -DdeepRerankBench=<vespa url>")
        val observer = System.getProperty("deepRerankObserver") ?: return println("RERANK-BENCH needs -DdeepRerankObserver=<hex>")
        val service = System.getProperty("deepRerankService") ?: return println("RERANK-BENCH needs -DdeepRerankService=<the rank service the observer's 10040 names, hex>")
        val word = System.getProperty("deepRerankWord") ?: "a"
        val kinds = (System.getProperty("deepRerankKinds") ?: "30023").split(',').map { it.trim().toInt() }
        val depths = (System.getProperty("deepRerankDepths") ?: "1000,5000,20000").split(',').map { it.trim().toInt() }
        val limit = System.getProperty("deepRerankLimit")?.toInt() ?: depths.max()
        val reps = (System.getProperty("deepRerankReps") ?: "5").toInt()
        val index = VespaEventIndex(vespa)
        val now = System.currentTimeMillis() / 1000

        // The read the store sends for `observer:<o> <word>`, as its lens resolves it: the service's scores, the default floor.
        fun query(depth: Int?) = EventQuery(kinds = kinds, search = word, limit = limit, observer = observer, rankKey = service, followersKey = service, minRank = 2.0, nowSecs = now, notExpiredAt = now, rerankCount = depth)
        runBlocking {
            val base = index.searchRanked(query(null)).map { it.hit.id }
            val built = EventYql.build(query(depths.last()))
            println("RERANK-BENCH '$word' kinds=$kinds limit=$limit: ${base.size} hits at the profile's own depth; profile ${built?.ranking}, rerank param ${built?.params?.get("ranking.rerankCount")}")
            for (depth in depths) {
                val samples = LongArray(reps)
                var ids = emptyList<String>()
                for (i in 0 until reps) {
                    val t0 = System.nanoTime()
                    ids = index.searchRanked(query(depth)).map { it.hit.id }
                    samples[i] = (System.nanoTime() - t0) / 1_000_000
                }
                samples.sort()
                val moved = ids.indices.count { i -> i >= base.size || ids[i] != base[i] }
                val firstMoved = ids.indices.firstOrNull { i -> i >= base.size || ids[i] != base[i] }
                println(
                    "RERANK-BENCH rerankCount=$depth: median ${samples[reps / 2]} ms, max ${samples.last()} ms over $reps; " +
                        "$moved of ${ids.size} positions differ from the profile's order, the first at ${firstMoved ?: "none"}; " +
                        "same set: ${ids.toSet() == base.toSet()}",
                )
            }
        }
        index.close()
    }
}
