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

import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.int
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import java.io.File
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

/**
 * The port answers every case query.js recorded in the shared fixture (`queryparity.test.mjs`
 * writes it and checks query.js still does), so an agent's query compiles to the page's filters
 * and reads the sort the page reads.
 */
class SearchBoxParityTest {
    private val fixture: File =
        assertNotNull(
            listOf(File("../$FIXTURE"), File(FIXTURE)).firstOrNull { it.isFile },
            "$FIXTURE is not where this test can read it",
        )

    @Test
    fun `the port builds the filters query js recorded for every case`() {
        val cases = Json.parseToJsonElement(fixture.readText()).jsonArray
        assertTrue(cases.size >= 50, "the fixture lost its cases: ${cases.size}")
        val wrong =
            cases.mapIndexedNotNull { i, element ->
                val case = element.jsonObject
                val text = case["text"]!!.jsonPrimitive.content
                val kinds = (case["kinds"] as? JsonArray)?.map { it.jsonPrimitive.int }
                val limit = case["limit"]!!.jsonPrimitive.int
                val expected = case["filters"]!!.jsonArray
                val built = JsonArray(SearchBox.buildFilters(text, kinds, limit))
                val sort = SearchBox.effectiveSort(text)
                if (sort != case["sort"]!!.jsonPrimitive.content) {
                    "case $i: query.js reads its sort as '${case["sort"]!!.jsonPrimitive.content}', the port as '$sort'"
                } else if (built == expected) {
                    null
                } else {
                    "case $i ${Json.encodeToString(JsonArray.serializer(), JsonArray(listOf(case["text"] ?: JsonNull)))}:\n  query.js: $expected\n  port:     $built"
                }
            }
        assertTrue(wrong.isEmpty(), "the port disagrees with query.js:\n" + wrong.joinToString("\n"))
    }

    @Test
    fun `a day bound is read in UTC whatever the JVM's zone`() {
        val zone = java.util.TimeZone.getDefault()
        try {
            java.util.TimeZone.setDefault(java.util.TimeZone.getTimeZone("Pacific/Kiritimati"))
            assertEquals(1_767_225_600L, SearchBox.dayBound("2026-01-01", "since"))
            assertEquals(1_767_311_999L, SearchBox.dayBound("2026-01-01", "until"))
        } finally {
            java.util.TimeZone.setDefault(zone)
        }
    }

    private companion object {
        const val FIXTURE = "web/src/test/js/fixtures/query-parity.json"
    }
}
