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

import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.intOrNull
import kotlinx.serialization.json.longOrNull
import kotlin.time.TimeSource

/**
 * A newest-first search read a page at a time, each filter on its own `until` cursor and the filters merged as one
 * REQ would merge them: a slow reader holds a page, not the whole answer, because the next page is asked for only
 * once the last is taken. A page starts small and grows while its events are small, so one of large events stays
 * small too. Not for a ranked read, whose order no cursor can resume.
 */
internal class ExportPages(
    private val reads: SessionReads,
    filters: List<JsonObject>,
    /** The most one second's events can be: the whole of a second is read at once when a page cannot step past it. */
    private val maxLimit: Int,
    private val due: TimeSource.Monotonic.ValueTimeMark,
) {
    /** How the read stopped short, or null while it has not. */
    var end: ReadEnd? = null
        private set

    private val cursors = filters.map { Cursor(it) }
    private val seen = HashSet<String>()

    /** The next event's JSON in the merged order, or null once every filter is read or the read stopped ([end]) and what it read is out. */
    suspend fun next(): String? {
        while (true) {
            for (c in cursors) {
                if (c.buffer.isEmpty() && !c.exhausted && end == null) fill(c)
            }
            // Stopped: the merge can no longer order what is held against what was never read, so only the stopped filter's own rows go out.
            if (end != null) return drained()
            val best = cursors.filter { it.buffer.isNotEmpty() }.minWithOrNull(compareByDescending<Cursor> { it.buffer.first().createdAt }.thenBy { it.buffer.first().id }) ?: return null
            val row = best.buffer.removeFirst()
            if (seen.add(row.id)) return row.json
        }
    }

    private fun drained(): String? {
        for (c in cursors) {
            while (c.buffer.isNotEmpty()) {
                val row = c.buffer.removeFirst()
                if (seen.add(row.id)) return row.json
            }
        }
        return null
    }

    private class Row(
        val createdAt: Long,
        val id: String,
        val json: String,
    )

    private class Cursor(
        val filter: JsonObject,
    ) {
        val buffer = ArrayDeque<Row>()
        var remaining = (filter["limit"] as? JsonPrimitive)?.intOrNull ?: Int.MAX_VALUE
        var until: Long? = (filter["until"] as? JsonPrimitive)?.longOrNull
        val since: Long? = (filter["since"] as? JsonPrimitive)?.longOrNull

        /** The ids already taken at [until], which the next page, inclusive of it, sends again. */
        val atUntil = HashSet<String>()
        var page = FIRST_PAGE
        var exhausted = remaining <= 0
    }

    private suspend fun fill(c: Cursor) {
        val asked = minOf(c.page, c.remaining) + c.atUntil.size
        val got = read(c, c.until, c.since, asked) ?: return
        val fresh = got.filter { it.id !in c.atUntil }
        if (fresh.isEmpty() && got.size >= asked) {
            // More events share the cursor's second than a page holds: that second whole, then on below it.
            val second = c.until ?: return stepPast(c, got)
            val whole = read(c, second, second, maxLimit) ?: return
            take(c, whole.filter { it.id !in c.atUntil })
            c.until = second - 1
            c.atUntil.clear()
            if (c.since != null && c.until!! < c.since) c.exhausted = true
            return
        }
        take(c, fresh)
        val oldest = got.minOfOrNull { it.createdAt }
        if (got.size < asked || oldest == null) {
            c.exhausted = true
            return
        }
        if (oldest != c.until) c.atUntil.clear()
        c.until = oldest
        got.filter { it.createdAt == oldest }.forEach { c.atUntil += it.id }
        val bytes = got.sumOf { it.json.length.toLong() }
        c.page =
            if (bytes > SHRINK_PAST_BYTES) {
                maxOf(c.page / 2, 1)
            } else if (bytes < GROW_BELOW_BYTES) {
                minOf(c.page * 2, LAST_PAGE)
            } else {
                c.page
            }
    }

    /** A page that came back full of events already taken and with no cursor to step from: nothing more can be read. */
    private fun stepPast(
        c: Cursor,
        got: List<Row>,
    ) {
        take(c, got.filter { it.id !in c.atUntil })
        c.exhausted = true
    }

    private fun take(
        c: Cursor,
        rows: List<Row>,
    ) {
        val kept = rows.take(c.remaining)
        c.buffer.addAll(kept)
        c.remaining -= kept.size
        if (c.remaining <= 0) c.exhausted = true
    }

    private suspend fun read(
        c: Cursor,
        until: Long?,
        since: Long?,
        limit: Int,
    ): List<Row>? {
        val left = -due.elapsedNow()
        if (!left.isPositive()) {
            end = ReadEnd.Deadline
            return null
        }
        val ask =
            JsonObject(
                c.filter +
                    listOfNotNull(
                        "limit" to JsonPrimitive(limit),
                        until?.let { "until" to JsonPrimitive(it) },
                        since?.let { "since" to JsonPrimitive(it) },
                    ),
            )
        val rows = mutableListOf<Row>()
        val stopped =
            reads.req(listOf(ask), limit + PAGE_SLACK, left, PAGE_BYTES) { json ->
                val id = ID.find(json)?.groupValues?.get(1) ?: return@req
                val at =
                    CREATED_AT
                        .find(json)
                        ?.groupValues
                        ?.get(1)
                        ?.toLongOrNull() ?: return@req
                rows += Row(at, id, json)
            }
        if (stopped != ReadEnd.Answered) {
            // What came before the read stopped is still the export's, in order; nothing after it is read.
            end = stopped
            take(c, rows.filter { it.id !in c.atUntil })
            return null
        }
        return rows
    }

    companion object {
        const val FIRST_PAGE = 16
        const val LAST_PAGE = 1_000
        private const val GROW_BELOW_BYTES = 1L * 1024 * 1024
        private const val SHRINK_PAST_BYTES = 4L * 1024 * 1024

        /** One page's most: past it the export stops, said so, rather than hold it. */
        const val PAGE_BYTES = 64L * 1024 * 1024
        private const val PAGE_SLACK = 64

        /** An event's id and `created_at`, read without parsing it: an event's JSON has no other key, and no nested object, of either name. */
        private val ID = Regex(""""id"\s*:\s*"([0-9a-f]{64})"""")
        private val CREATED_AT = Regex(""""created_at"\s*:\s*(\d+)""")
    }
}
