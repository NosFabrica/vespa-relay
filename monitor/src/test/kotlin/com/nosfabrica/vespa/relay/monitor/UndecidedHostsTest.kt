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
package com.nosfabrica.vespa.relay.monitor

import com.nosfabrica.vespa.relay.progress.Processors
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull

class UndecidedHostsTest {
    @Test
    fun `the line and the rows name every reason in one order and only a few hosts of each`() {
        val undecided = UndecidedHosts()
        undecided.add("z.example", Undecided.NO_YARDSTICK)
        for (host in listOf("d", "b", "a", "c")) undecided.add("$host.example", Undecided.COOLDOWN)
        assertEquals(
            "monitor: all streams alias pass left 5 host(s) undecided — " +
                "4 cooling down from an earlier failed pass (e.g. a.example, b.example, c.example); " +
                "1 no url that could be a yardstick (e.g. z.example)",
            undecided.line("all streams"),
        )
        val rows = undecided.rows()
        assertEquals(listOf(4, 1), rows.map { it.hosts })
        assertEquals(listOf("a.example", "b.example", "c.example", "d.example").take(Processors.MAX_UNDECIDED_EXAMPLES), rows.first().examples)
    }

    @Test
    fun `a pass that decided every host says nothing`() {
        assertNull(UndecidedHosts().line("all streams"))
        assertEquals(emptyList(), UndecidedHosts().rows())
    }

    @Test
    fun `the last reason given for a host is the one it is counted under`() {
        val undecided = UndecidedHosts()
        undecided.add("a.example", Undecided.COOLDOWN)
        undecided.add("a.example", Undecided.TRANSPORT)
        assertEquals(listOf(Undecided.TRANSPORT.reason), undecided.rows().map { it.reason })
    }
}
