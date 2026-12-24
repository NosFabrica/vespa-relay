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
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.time.Duration.Companion.minutes
import kotlin.time.Duration.Companion.seconds
import kotlin.time.TestTimeSource

/** The names kept between answers: few enough to hold, and read again before they are old. */
class AuthorNamesTest {
    @Test
    fun `a name is known until it is old, and a missing one is known to be missing`() {
        val clock = TestTimeSource()
        val names = AuthorNames(fresh = 10.minutes, clock = clock)
        assertNull(names.of("a"))
        names.keep("a", "alice")
        names.keep("b", null)
        clock += 10.minutes - 1.seconds
        assertEquals("alice", names.of("a")?.name)
        assertNull(assertNotNull(names.of("b"), "known").name)
        clock += 2.seconds
        assertNull(names.of("a"))
    }

    @Test
    fun `past its size the author not shown for longest is forgotten`() {
        val names = AuthorNames(most = 2)
        names.keep("a", "alice")
        names.keep("b", "bob")
        names.of("a")
        names.keep("c", "carol")
        assertEquals(listOf("alice", null, "carol"), listOf("a", "b", "c").map { names.of(it)?.name })
    }
}
