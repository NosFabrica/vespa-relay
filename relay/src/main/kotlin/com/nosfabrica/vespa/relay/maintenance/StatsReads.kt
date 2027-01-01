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

internal suspend fun StatsQueries.longsByGroup(
    pipeline: String,
    scope: StatsYql.Scope = StatsYql.ALL,
): Map<String, Long> {
    val root = group(pipeline, scope)
    return StatsYql
        .topGroups(root)
        .mapNotNull { g ->
            val value = StatsYql.valueOf(g) ?: return@mapNotNull null
            val count = StatsYql.aggOf(g, "count()") ?: return@mapNotNull null
            value to count
        }.toMap()
}

/** A two-level pipeline: outer value -> inner label -> count. The inner labels go through [decode]. */
internal suspend fun StatsQueries.nestedBuckets(
    pipeline: String,
    scope: StatsYql.Scope,
    decode: (String) -> String?,
): Map<String, Map<String, Long>> {
    val root = group(pipeline, scope)
    return StatsYql
        .topGroups(root)
        .mapNotNull { outer ->
            val key = StatsYql.valueOf(outer) ?: return@mapNotNull null
            val inner =
                StatsYql
                    .childGroups(outer)
                    .mapNotNull { g ->
                        val label = StatsYql.valueOf(g)?.let(decode) ?: return@mapNotNull null
                        val count = StatsYql.aggOf(g, "count()") ?: return@mapNotNull null
                        label to count
                    }.toMap()
            key to inner
        }.toMap()
}

/**
 * A bucketed pipeline, rekeyed by [decode]; a bucket the decoder rejects is dropped, so a
 * changed format loses points visibly instead of scrambling an axis.
 */
internal suspend fun StatsQueries.bucketed(
    pipeline: String,
    scope: StatsYql.Scope,
    decode: (String) -> String?,
    distinct: Boolean,
): Map<String, Long> {
    val root = group(pipeline, scope)
    return StatsYql
        .topGroups(root)
        .mapNotNull { g ->
            val label = StatsYql.valueOf(g)?.let(decode) ?: return@mapNotNull null
            val count = (if (distinct) StatsYql.distinctCountOf(g) else StatsYql.aggOf(g, "count()")) ?: return@mapNotNull null
            label to count
        }.toMap()
}

/** [StatsYql.KIND_COUNTS] over [scope]. A group that cannot be read fails the whole answer: dropped, its events would go missing from a total. */
internal suspend fun StatsQueries.kindCounts(scope: StatsYql.Scope): Map<Int, KindCount> {
    val root = group(StatsYql.KIND_COUNTS, scope)
    val groups = StatsYql.topGroups(root)
    if (groups.isEmpty() && (StatsYql.aggOf(root, "totalCount") ?: 0L) > 0L) throw StatsQueryFailed("the kind counts came back in a shape this relay cannot read")
    return groups.associate { g ->
        val kind = StatsYql.valueOf(g)?.toIntOrNull()
        val events = StatsYql.aggOf(g, "count()")
        val first = StatsYql.aggOf(g, "min(created_at)")
        val last = StatsYql.aggOf(g, "max(created_at)")
        if (kind == null || events == null || first == null || last == null) throw StatsQueryFailed("a kind's count came back in a shape this relay cannot read")
        kind to KindCount(events, first, last)
    }
}

/**
 * The [max] largest groups of [field] over [scope]. The engine holds every group it is asked for, and 1.2 million killed
 * its query container, so the answer is bounded. An author-sharded store refuses a group limit ([StatsQueryRefused]) and
 * is asked without one: as many groups as there are.
 */
internal suspend fun StatsQueries.largestGroups(
    field: String,
    max: Int,
    scope: StatsYql.Scope,
    matching: String? = null,
): Map<String, Long> =
    try {
        longsByGroup(StatsYql.largestBy(field, max, matching = matching, precision = max), scope)
    } catch (_: StatsQueryRefused) {
        longsByGroup(StatsYql.countsBy(field, matching = matching), scope)
    }
