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
import kotlin.test.assertEquals

/** The spellings asked for, canonical first and never twice. */
class SpellingsTest {
    @Test
    fun `a hashtag is asked as typed, lower, capitalized and upper`() {
        assertEquals(listOf("noStr", "nostr", "Nostr", "NOSTR"), Spellings.tagValues("noStr"))
        assertEquals(listOf("nostr", "Nostr", "NOSTR"), Spellings.tagValues("nostr"))
        assertEquals(emptyList(), Spellings.tagValues(""))
    }

    @Test
    fun `a site keeps its path's case and lowers its host's`() {
        assertEquals(
            listOf("https://example.com/A", "https://example.com/A/", "https://Example.com/A", "https://Example.com/A/"),
            Spellings.scopeIds("site", "https://Example.com/A#part").sortedBy { "Example" in it },
        )
    }
}
