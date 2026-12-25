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

import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** What a row quotes of a long text: enough around the words searched to see why it matched, never more than its most. */
class ExcerptsTest {
    private val filler = "lorem ipsum dolor ".repeat(100)

    private fun quote(
        text: String,
        vararg words: String,
    ) = Excerpts.around(text, words.toList(), 280).also { assertTrue(it.codePointCount(0, it.length) <= 280, "${it.length}: $it") }

    @Test
    fun `a text that fits is whole, and one without the words is quoted from its start`() {
        assertEquals("short text", quote("short text", "absent"))
        for (words in listOf(emptyArray(), arrayOf("absent"), arrayOf("-lorem"), arrayOf("\""))) {
            val q = quote(filler, *words)
            assertTrue(q.startsWith("lorem ipsum") && q.endsWith("…"), q)
            assertEquals(280, q.length, "as long as ever")
        }
    }

    @Test
    fun `the words are shown wherever they are, however they are written`() {
        val cases =
            listOf(
                "the Lightning channel" to arrayOf("lightning"),
                "a orações da manhã" to arrayOf("oracoes"),
                "many relays run" to arrayOf("relaying"),
                "\uD83D\uDE80 rocket" to arrayOf("rocket"),
                "\u6bd4\u7279\u5e01\u5f88\u597d" to arrayOf("\u7279\u5e01"),
                "see https://example.com/zaps/1" to arrayOf("zaps"),
                "a \"cold wallet\" seed" to arrayOf("\"cold", "wallet\""),
            )
        for ((phrase, words) in cases) {
            for (text in listOf(filler + phrase + " " + filler, filler + phrase, "\uD83D\uDE80".repeat(400) + " " + phrase + " " + filler)) {
                assertContains(quote(text, *words), phrase)
            }
        }
    }

    @Test
    fun `a syllable is not taken for another that starts alike`() {
        assertContains(quote("\uBC14\uD0D5 $filler \uBE44\uD2B8 $filler", "\uBE44\uD2B8"), "\uBE44\uD2B8")
    }

    @Test
    fun `the stretch with the most of the words is the one quoted`() {
        val text = "coffee $filler coffee grinder and roast $filler roast"
        assertContains(quote(text, "coffee", "roast", "grinder"), "coffee grinder and roast")
    }

    @Test
    fun `an end is quoted to its last word at full length`() {
        val q = quote(filler + "the end", "end")
        assertTrue(q.startsWith("…") && q.endsWith("the end"), q)
        assertTrue(q.length > 260, "${q.length}")
    }
}
