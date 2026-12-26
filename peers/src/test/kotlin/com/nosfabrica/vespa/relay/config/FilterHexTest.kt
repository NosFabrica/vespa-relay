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
package com.nosfabrica.vespa.relay.config

import com.typesafe.config.ConfigFactory
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

/** A tag filter whose values can only be ids or pubkeys is held to hex, as `ids` and `authors` are; any other tag takes what it is given. */
class FilterHexTest {
    private val hex = "a1".repeat(32)

    private fun filter(body: String) = RouterConfigLoader.parseFilter(ConfigFactory.parseString(body))

    @Test
    fun `an npub or a short key in an id or pubkey tag is refused by name`() {
        for (tag in listOf("#p", "#e", "#P", "#E")) {
            for (bad in listOf("npub1sn0wdenkukak0d9dfczzeacvhkrgz92ak56egt7vdgzn8pv2wfqqhrjdv9", "abc")) {
                val refusal = assertFailsWith<IllegalArgumentException>("$tag = $bad") { filter("""{ "$tag": ["$bad"] }""") }
                assertTrue("`$tag`" in refusal.message.orEmpty(), refusal.message)
            }
        }
    }

    @Test
    fun `hex is lowercased and other tags are left as written`() {
        val filter = filter("""{ "#p": ["${hex.uppercase()}"], "#d": ["Not-Hex"], "#q": ["30023:$hex:x"] }""")
        assertEquals(mapOf("p" to listOf(hex), "d" to listOf("Not-Hex"), "q" to listOf("30023:$hex:x")), filter.tags)
    }
}
