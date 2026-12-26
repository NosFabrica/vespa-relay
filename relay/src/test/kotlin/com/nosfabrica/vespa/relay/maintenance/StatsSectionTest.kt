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

import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlin.test.Test
import kotlin.test.assertEquals

/** What a section says of its queries. */
class StatsSectionTest {
    private fun section(vararg failing: Boolean): JsonObject =
        runBlocking {
            statsSection { attempts ->
                failing.forEachIndexed { i, fails -> attempts.attempt("q$i") { if (fails) error("down") else i } }
                JsonObject(emptyMap())
            }
        }

    private fun JsonObject.status() = this["status"]!!.jsonPrimitive.content

    @Test
    fun `the status counts what answered`() {
        assertEquals("ok", section().status())
        assertEquals("ok", section(false).status())
        assertEquals("partial", section(false, true).status())
        assertEquals("failed", section(true, true).status())
    }

    @Test
    fun `a failed query is timed as well as reported`() {
        val s = section(false, true)
        assertEquals(setOf("q0", "q1"), s["queryMs"]!!.jsonObject.keys)
        assertEquals(setOf("q1"), s["errors"]!!.jsonObject.keys)
    }
}
