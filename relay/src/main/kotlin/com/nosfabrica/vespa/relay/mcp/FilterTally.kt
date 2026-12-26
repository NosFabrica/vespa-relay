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

import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.relay.filters.FilterMatcher
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.intOrNull
import kotlinx.serialization.json.longOrNull

/**
 * How many of a read's events each of its filters matches by its fields (its words aside), and how many match none: the
 * records a search's hits point at. A filter of a union has its own limit, so the union can pass the query's.
 */
internal class FilterTally(
    filters: List<JsonObject>,
) {
    private class Shape(
        val name: String,
        val limit: Int?,
        val ids: List<String>?,
        val authors: List<String>?,
        val kinds: List<Int>?,
        val tags: Map<String, List<String>>?,
        val since: Long?,
        val until: Long?,
    )

    private val shapes =
        filters.map { f ->
            val tags = f.keys.filter { it.length == 2 && it[0] == '#' }.associate { it.substring(1) to f.strings(it).orEmpty() }
            Shape(
                name = tags.keys.firstOrNull()?.let { "#$it" } ?: "the filter",
                limit = (f["limit"] as? JsonPrimitive)?.intOrNull,
                ids = f.strings("ids"),
                authors = f.strings("authors"),
                kinds = (f["kinds"] as? JsonArray)?.mapNotNull { (it as? JsonPrimitive)?.intOrNull },
                tags = tags.ifEmpty { null },
                since = (f["since"] as? JsonPrimitive)?.longOrNull,
                until = (f["until"] as? JsonPrimitive)?.longOrNull,
            )
        }
    private val matched = IntArray(shapes.size)

    /** Events no filter matches by its fields. */
    var unmatched = 0
        private set

    fun count(event: Event) {
        var any = false
        shapes.forEachIndexed { i, s ->
            if (FilterMatcher.match(event, s.ids, s.authors, s.kinds, s.tags, null, s.since, s.until)) {
                matched[i]++
                any = true
            }
        }
        if (!any) unmatched++
    }

    /** The filters that sent as many as their own limit, each as "#t (5 of 5)". */
    fun reachedLimit(): List<String> = shapes.indices.filter { i -> shapes[i].limit?.let { matched[i] >= it } == true }.map { i -> "${shapes[i].name} (${matched[i]} of ${shapes[i].limit})" }

    private fun JsonObject.strings(key: String): List<String>? = (this[key] as? JsonArray)?.mapNotNull { (it as? JsonPrimitive)?.content }
}
