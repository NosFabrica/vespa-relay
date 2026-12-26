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
package com.nosfabrica.vespa.relay.progress

import java.io.File
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

/** The glossary files: each reads, in its own order, and one that is missing or malformed is refused by name. */
class GlossaryTest {
    private fun refusal(text: String) = assertFailsWith<IllegalStateException> { Glossary.parse("/glossary/x.json", text) }.message.orEmpty()

    @Test
    fun `every glossary file on the classpath is read and none is empty`() {
        val files = File(requireNotNull(javaClass.getResource("/glossary/shared.json")).toURI()).parentFile.list()!!.toSet()
        assertEquals(setOf("shared.json", "mirror.json", "monitor.json"), files, "a file StatusVocabulary never reads defines nothing")
        files.forEach { assertTrue(Glossary.read(it.removeSuffix(".json")).isNotEmpty(), "$it defines nothing") }
        StatusVocabulary.load()
    }

    @Test
    fun `a definition keeps its file's order`() {
        assertEquals("""{"b":"two","a":"one"}""", Glossary.parse("/glossary/x.json", """{ "b": "two", "a": "one" }""").toString())
    }

    @Test
    fun `a missing file is refused by its path`() {
        val e = assertFailsWith<IllegalStateException> { Glossary.read("nosuch") }
        assertTrue("/glossary/nosuch.json" in e.message.orEmpty(), e.message)
    }

    @Test
    fun `a name defined twice is refused rather than keeping the last`() {
        assertTrue("`a` is defined twice" in refusal("""{"a": "one", "a": "two"}"""))
    }

    @Test
    fun `a file that is not an object of definitions is refused`() {
        listOf("", "[]", """{"a": "one" """, """{"a": 3}""", """{"a": {"b": "c"}}""", """{"a": null}""", """{"a": "one"} x""").forEach {
            assertTrue("/glossary/x.json is malformed" in refusal(it), it)
        }
        assertTrue("`a` has no definition" in refusal("""{"a": " "}"""))
    }
}
