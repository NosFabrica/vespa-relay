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

import org.junit.jupiter.api.io.TempDir
import java.io.File
import kotlin.test.Test
import kotlin.test.assertEquals

class CompactionStartsTest {
    @TempDir
    lateinit var dir: File

    private val file by lazy { File(dir, "starts.json") }

    private fun report(
        highest: Long,
        limit: Long = 1_001,
    ) = SlotReport(0.05, true, listOf(SlotNode("c0", listOf(Slots("event", 800, limit, highest)))))

    private fun CompactionStarts.at(
        report: SlotReport,
        millis: Long,
    ) = advance(report, millis)["c0 event"]

    @Test
    fun `a start is kept across runs from the last read before the node moved`() {
        CompactionStarts(file).at(report(1_000), 10)
        assertEquals(SlotStart(20, 1_000, 1_001), CompactionStarts(file).at(report(1_000), 20))
        assertEquals(SlotStart(20, 1_000, 1_001), CompactionStarts(file).at(report(900), 30))
        assertEquals(SlotStart(20, 1_000, 1_001), CompactionStarts(file).at(report(850), 40))
    }

    @Test
    fun `a node away for one read keeps its start`() {
        CompactionStarts(file).at(report(1_000), 10)
        CompactionStarts(file).advance(SlotReport(0.05, true, listOf(SlotNode("c0", unread = "refused"))), 20)
        assertEquals(10, CompactionStarts(file).at(report(900), 30)?.atMillis)
    }

    @Test
    fun `another limit or a forgotten one starts afresh`() {
        CompactionStarts(file).at(report(1_000), 10)
        assertEquals(SlotStart(20, 900, 951), CompactionStarts(file).at(report(900, limit = 951), 20))
        CompactionStarts(file).forget()
        assertEquals(30, CompactionStarts(file).at(report(850, limit = 951), 30)?.atMillis)
    }

    @Test
    fun `a file that cannot be read or written costs only the average`() {
        file.writeText("{")
        assertEquals(10, CompactionStarts(file).at(report(1_000), 10)?.atMillis)
        assertEquals(10, CompactionStarts(File(file, "under-a-file")).at(report(1_000), 10)?.atMillis)
    }
}
