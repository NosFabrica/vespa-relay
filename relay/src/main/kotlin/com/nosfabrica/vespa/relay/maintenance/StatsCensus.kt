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

import java.time.YearMonth

/** One kind's events in one slice, and the `created_at` span they cover. */
internal data class KindCount(
    val events: Long,
    val first: Long,
    val last: Long,
)

/**
 * Every stored event counted once by kind, a calendar month at a time: the event total, the kind table, the monthly
 * bars and each kind's total are all read off this.
 *
 * Sliced because the engine holds 16 bytes for every document a grouping MATCHES, whatever it groups by, so what one
 * query costs is its match set: a slice's, never the store's. A [slices] entry with null [Slice.kinds] failed, and a
 * total over one that failed is not a total.
 */
internal class StatsCensus(
    /** The present every count was cut at, in epoch seconds. */
    val asOf: Long,
    private val slices: List<Slice>,
) {
    /** [name] is the month, [BEFORE] or [FUTURE]. */
    class Slice(
        val name: String,
        val scope: StatsYql.Scope,
        val kinds: Map<Int, KindCount>?,
    ) {
        /** This slice's events, or null when it failed. */
        val events: Long? get() = kinds?.values?.sumOf { it.events }
    }

    /** The calendar months, without the two open ends. */
    val months: List<Slice> get() = slices.filter { it.name != BEFORE && it.name != FUTURE }

    /** Events signed for a time that has not happened. */
    fun futureDated(): Long = slices.single { it.name == FUTURE }.events ?: throw missing(FUTURE)

    /** Every event in the store. */
    fun events(): Long = whole().sumOf { (_, kinds) -> kinds.values.sumOf { it.events } }

    /** Every event of [kind]. */
    fun events(kind: Int): Long = whole().sumOf { (_, kinds) -> kinds[kind]?.events ?: 0L }

    /** The scope of each slice holding [kind], narrowed to it. */
    fun scopesOf(kind: Int): List<StatsYql.Scope> = whole().filter { (_, kinds) -> kind in kinds }.map { (slice, _) -> slice.scope.copy(kinds = listOf(kind)) }

    /** Events per kind. */
    fun eventsByKind(): Map<Int, Long> = whole().flatMap { (_, kinds) -> kinds.entries }.groupingBy { it.key }.fold(0L) { sum, (_, count) -> sum + count.events }

    /** Oldest and newest `created_at` per kind, no later than now: the future is left out, or spam dates a kind. */
    fun spansByKind(): Map<Int, Pair<Long, Long>> =
        whole()
            .filter { (slice, _) -> slice.name != FUTURE }
            .flatMap { (_, kinds) -> kinds.entries }
            .groupBy({ it.key }, { it.value })
            .mapValues { (_, counts) -> counts.minOf { it.first } to counts.maxOf { it.last } }

    private fun whole(): List<Pair<Slice, Map<Int, KindCount>>> = slices.map { it to (it.kinds ?: throw missing(it.name)) }

    private fun missing(slice: String) = StatsQueryFailed("the count of `$slice` failed, so this has no total (see the kinds section's errors)")

    companion object {
        const val BEFORE = "before"
        const val FUTURE = "future"

        /** The month the slices start at: what is older is one slice. */
        val START: YearMonth = YearMonth.of(2023, 1)

        /**
         * Count every slice up to [now] and past it, each an attempt of its own, so its time and its failure name the
         * month. The future first: asked last, it would hold what was signed while the months were being counted.
         */
        suspend fun take(
            vespa: StatsQueries,
            attempts: Attempts,
            now: Long,
        ): StatsCensus {
            val scopes =
                buildList {
                    add(FUTURE to StatsYql.after(now))
                    add(BEFORE to StatsYql.upTo(minOf(StatsYql.startOfMonth(START) - 1, now)))
                    StatsYql.monthsFrom(START, now).forEach { add(it.month to StatsYql.window(it.since, it.until)) }
                }
            return StatsCensus(now, scopes.map { (name, scope) -> Slice(name, scope, attempts.attempt("events.$name") { vespa.kindCounts(scope) }) })
        }
    }
}
