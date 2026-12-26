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

import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerSync
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/** Which events a search builds rows for, as they arrive. */
class AnswerFitTest {
    private val alice = NostrSignerSync()

    private fun note(content: String) = alice.sign<Event>(1_764_000_000L, 1, emptyArray(), content)

    private fun HeadRows.offer(event: Event) = offer(event, event.toJson())

    private fun rowLength(event: Event) = EventRows.row(event, event.toJson(), emptyMap(), false, emptyList()).toString().length

    @Test
    fun `rows are kept while they and their commas fit the budget`() {
        val notes = listOf("a", "bb", "ccc").map(::note)
        val room = notes.sumOf { rowLength(it) + 1 }

        fun kept(budget: Int) = HeadRows(full = false, budget, emptyList()).apply { notes.forEach { offer(it) } }.rows.size
        assertEquals(3, kept(room))
        assertEquals(2, kept(room - 1))
    }

    @Test
    fun `after a row that does not fit none is taken, however short`() {
        val short = note("a")
        val head = HeadRows(full = false, budget = rowLength(short) * 2 + 2, emptyList())
        listOf(short, note("long ".repeat(200)), short).forEach { head.offer(it) }
        assertEquals(1, head.rows.size)
        assertEquals(1, head.authors.size)
    }

    @Test
    fun `no more than five hundred rows are built whatever the budget`() {
        val one = note("a")
        val head = HeadRows(full = false, budget = Int.MAX_VALUE, emptyList())
        repeat(501) { head.offer(one) }
        assertEquals(500, head.rows.size)
    }

    @Test
    fun `a signed event over half the budget goes compact and says so`() {
        val large = note("x".repeat(3_000))
        val size = large.toJson().length
        val whole = HeadRows(full = true, budget = size * 2, emptyList()).apply { offer(large) }
        assertTrue("event" in whole.rows.single())
        assertFalse(whole.compacted)
        val compact = HeadRows(full = true, budget = size * 2 - 1, emptyList()).apply { offer(large) }
        assertFalse("event" in compact.rows.single())
        assertTrue(compact.compacted)
    }

    @Test
    fun `an author's first profile, the best ranked, names them`() {
        val head = HeadRows(full = false, budget = 10_000, emptyList())
        listOf("first", "second").forEach { head.offer(alice.sign<Event>(1_764_000_000L, 0, emptyArray(), """{"name":"$it"}""")) }
        assertEquals(mapOf(alice.pubKey to "first"), head.profileNames)
    }

    @Test
    fun `rows that would all fit only a cut answer lose one, so the cut is true`() {
        assertEquals(2, mostThatFit(List(3) { 10 }, whole = true, emptyWhole = "w".repeat(80), emptyCut = "c", budget = 100))
        assertEquals(3, mostThatFit(List(3) { 10 }, whole = false, emptyWhole = "w".repeat(80), emptyCut = "c", budget = 100))
    }
}
