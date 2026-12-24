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
import kotlinx.serialization.json.longOrNull
import java.time.LocalDateTime
import java.time.OffsetDateTime
import java.time.ZoneOffset

/** The `since` and `until` bounds given with a time of day, which the search box's own language does not have. */
internal class TimeBounds {
    private var since: Long? = null
    private var until: Long? = null

    /** Adds [value], an ISO 8601 time, to the bound [field]; the narrower of two wins, as with days. */
    fun add(
        field: String,
        value: String,
    ) {
        val at = second(value) ?: throw AgentQuery.Refused("$field is $FORMS, not '${value.take(40)}'.")
        if (field == "since") since = maxOf(since ?: at, at) else until = minOf(until ?: at, at)
    }

    /** [filter] with these bounds, or its own where those are narrower. */
    fun bound(filter: JsonObject): JsonObject {
        val from = listOfNotNull(since, filter.long("since")).maxOrNull()
        val to = listOfNotNull(until, filter.long("until")).minOrNull()
        return JsonObject(filter + listOfNotNull(from?.let { "since" to JsonPrimitive(it) }, to?.let { "until" to JsonPrimitive(it) }))
    }

    private fun JsonObject.long(key: String): Long? = (this[key] as? JsonPrimitive)?.longOrNull

    companion object {
        /** What a bound may be, as a refusal and the arguments' help say it. */
        const val FORMS = "a UTC day, YYYY-MM-DD, or a time, YYYY-MM-DDThh:mmZ (or with an offset, +02:00)"

        /** The unix second of an ISO 8601 time, in UTC when it names no offset; null when it is not one. */
        private fun second(value: String): Long? =
            runCatching { OffsetDateTime.parse(value).toEpochSecond() }.getOrNull()
                ?: runCatching { LocalDateTime.parse(value).toEpochSecond(ZoneOffset.UTC) }.getOrNull()
    }
}
