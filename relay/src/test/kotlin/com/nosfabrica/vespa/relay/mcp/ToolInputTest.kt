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
import kotlinx.serialization.json.jsonObject
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertNull

/** A call is checked against the tool's own schema, and a wrong one is told what the tool takes. */
class ToolInputTest {
    private val input =
        ToolInput(
            mapOf(
                "query" to ArgSchema.Text("the search"),
                "kinds" to ArgSchema.WholeList("kinds", minimum = 0),
                "limit" to ArgSchema.Whole("how many", minimum = 1),
                "format" to ArgSchema.Text("shape", listOf("compact", "full")),
            ),
            required = listOf("query"),
        )

    private fun problem(args: String) = input.problem("events_search", Json.parseToJsonElement(args))

    @Test
    fun `a call that fits passes and a null counts as not given`() {
        assertNull(problem("""{"query":"x","kinds":[1,30023],"limit":20,"format":"full"}"""))
        assertNull(problem("""{"query":"x","limit":null}"""))
        assertNull(problem("""{"query":"x","limit":20.0}"""), "a whole number sent as a float is a whole number")
    }

    @Test
    fun `an argument the tool does not take is refused with the ones it does`() {
        val p = problem("""{"query":"x","author":"npub1"}""")!!
        assertContains(p, "doesn't take author")
        assertContains(p, "query, kinds, limit and format")
    }

    @Test
    fun `each kind of wrong value names the argument`() {
        assertContains(problem("""{"limit":2}""")!!, "needs query")
        assertContains(problem("""{"query":5}""")!!, "query is text")
        assertContains(problem("""{"query":"x","limit":2.5}""")!!, "limit is a whole number")
        assertContains(problem("""{"query":"x","limit":0}""")!!, "limit is 1 or more")
        assertContains(problem("""{"query":"x","kinds":[1,"7"]}""")!!, "kinds[1] is a whole number")
        assertContains(problem("""{"query":"x","kinds":[-1]}""")!!, "kinds[0] is 0 or more")
        assertContains(problem("""{"query":"x","format":"pretty"}""")!!, "format is one of compact and full")
        assertContains(input.problem("events_search", Json.parseToJsonElement("[1]"))!!, "an object of named values")
    }

    @Test
    fun `the schema tools list shows refuses what the check refuses`() {
        val schema = input.json()
        assertEquals("false", schema["additionalProperties"].toString())
        assertEquals("""["query"]""", schema["required"].toString())
        assertEquals("""["compact","full"]""", schema["properties"]!!.jsonObject["format"]!!.jsonObject["enum"].toString())
    }
}
