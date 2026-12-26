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

import com.vitorpamplona.quartz.kinds.KindNames
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.add
import kotlinx.serialization.json.buildJsonArray
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import kotlinx.serialization.json.putJsonArray
import java.time.YearMonth

/**
 * The sections drawn over time: [overall] for the whole store, [ofKinds] for its largest kinds. A daily or weekly
 * window starts on a bucket's boundary, so only the last bucket, today's or this week's, is part of one.
 */
internal class StatsActivity(
    private val vespa: StatsQueries,
    private val nowSeconds: () -> Long,
) {
    /**
     * Events and distinct authors per UTC day, week and month, plus the hour-of-day shape. Three
     * granularities because distinct authors do not sum from a finer bucket. The monthly series is
     * anchored to a date, filled to its whole span, and asked a year at a time.
     */
    suspend fun overall(): JsonObject =
        statsSection { attempts ->
            val now = nowSeconds()
            val hourWindow = StatsYql.window(now - HOUR_WINDOW_DAYS * DAY_SECONDS, now)
            // Trailing windows on bucket boundaries: one query each and nothing to fill.
            val days = series(attempts, "days", StatsYql.DAY, StatsYql::isoDay, listOf(Slice(StatsYql.daysEndingAt(now, WINDOW_DAYS), now)))
            val weeks =
                series(attempts, "weeks", StatsYql.WEEK, StatsYql::isoWeekStart, listOf(Slice(StatsYql.weeksEndingAt(now, WINDOW_WEEKS), now)))
            // One slice per calendar year, on exact month boundaries.
            val monthSlices = StatsYql.monthSlicesFrom(MONTH_SERIES_START, now)
            val months =
                series(
                    attempts,
                    "months",
                    StatsYql.MONTH,
                    StatsYql::isoMonth,
                    monthSlices.map { Slice(it.since, it.until, key = it.year.toString(), fill = it.months) },
                )
            val hours = attempts.attempt("hours") { vespa.longsByGroup(StatsYql.countsBy(StatsYql.HOUR), hourWindow) }
            buildJsonObject {
                put("windowDays", WINDOW_DAYS)
                put("windowWeeks", WINDOW_WEEKS)
                // Derived from the slices, so the months covered and the bars cannot disagree.
                put("windowMonths", monthSlices.sumOf { it.months.size })
                put("monthsSince", MONTH_SERIES_START.toString())
                put("hourWindowDays", HOUR_WINDOW_DAYS)
                days?.let { put("days", it) }
                weeks?.let { put("weeks", it) }
                months?.let { put("months", it) }
                hours?.let { byHour ->
                    putJsonArray("hours") {
                        (0..23).forEach { hour ->
                            add(
                                buildJsonObject {
                                    put("hour", hour)
                                    put("events", byHour[hour.toString()] ?: 0L)
                                },
                            )
                        }
                    }
                }
            }
        }

    /** A daily series for each of the largest few kinds, taken from the kinds section's histogram. */
    suspend fun ofKinds(topByEvents: List<Int>): JsonObject =
        statsSection { attempts ->
            val now = nowSeconds()
            val since = StatsYql.daysEndingAt(now, WINDOW_DAYS)
            if (topByEvents.isEmpty()) return@statsSection buildJsonObject { put("windowDays", WINDOW_DAYS) }
            // One nested query for every series, not one per kind.
            val perKind =
                attempts
                    .attempt("series") {
                        vespa.nestedBuckets(
                            StatsYql.nested("kind", StatsYql.DAY),
                            StatsYql.window(since, now).copy(kinds = topByEvents),
                            StatsYql::isoDay,
                        )
                    }.orEmpty()
            buildJsonObject {
                put("windowDays", WINDOW_DAYS)
                putJsonArray("kinds") {
                    // In the histogram's order, so the panel reads like the table.
                    topByEvents.forEach { kind ->
                        val byDay = perKind[kind.toString()] ?: return@forEach
                        add(
                            buildJsonObject {
                                put("kind", kind)
                                KindNames.nameFor(kind)?.let { put("name", it) }
                                putJsonArray("days") {
                                    byDay.entries.sortedBy { it.key }.forEach { (day, count) ->
                                        add(
                                            buildJsonObject {
                                                put("day", day)
                                                put("events", count)
                                            },
                                        )
                                    }
                                }
                            },
                        )
                    }
                }
            }
        }

    /**
     * One bucketed series, events and distinct authors per bucket; [decode] turns the engine's
     * bucket value into the page's label. A slice whose events query fails contributes nothing, not
     * even its [Slice.fill]; the pubkeys column is all or nothing, since a missing point charts as zero.
     */
    private suspend fun series(
        attempts: Attempts,
        name: String,
        bucket: String,
        decode: (String) -> String?,
        slices: List<Slice>,
    ): JsonArray? {
        val events = LinkedHashMap<String, Long>()
        val authors = LinkedHashMap<String, Long>()
        var answered = 0
        var authorsWhole = true
        for (slice in slices) {
            val key = slice.key?.let { "$name.$it" } ?: name
            val scope = StatsYql.window(slice.since, slice.until)
            val counts = attempts.attempt("$key.events") { vespa.bucketed(StatsYql.countsBy(bucket), scope, decode, distinct = false) }
            if (counts == null) {
                authorsWhole = false
                continue
            }
            answered++
            // The union: a bucket outside the fill is a disagreement between window and enumeration.
            val labels = counts.keys + slice.fill
            labels.forEach { events[it] = counts[it] ?: 0L }
            // Empty is not zero: [bucketed] drops a group it cannot read, and zero-filling an
            // unreadable shape would claim no authors.
            val byLabel =
                attempts
                    .attempt("$key.pubkeys") { vespa.bucketed(StatsYql.distinctAuthorsBy(bucket), scope, decode, distinct = true) }
                    ?.takeIf { it.isNotEmpty() }
            if (byLabel == null) {
                authorsWhole = false
            } else {
                labels.forEach { authors[it] = byLabel[it] ?: 0L }
            }
        }
        if (answered == 0) return null
        return buildJsonArray {
            events.keys.sorted().forEach { label ->
                add(
                    buildJsonObject {
                        put("period", label)
                        put("events", events[label] ?: 0L)
                        if (authorsWhole) authors[label]?.let { put("pubkeys", it) }
                    },
                )
            }
        }
    }

    /** One query's worth of a series: its window, the labels it fills, and [key] to name it in an error. */
    private data class Slice(
        val since: Long,
        val until: Long,
        val key: String? = null,
        val fill: List<String> = emptyList(),
    )

    companion object {
        const val WINDOW_DAYS = 30

        private const val WINDOW_WEEKS = 26

        /** The monthly chart's first bucket: a date, not a rolling count, so the early years stay on the chart. */
        private val MONTH_SERIES_START: YearMonth = YearMonth.of(2023, 1)

        private const val HOUR_WINDOW_DAYS = 7
        private const val DAY_SECONDS = 86_400L
    }
}
