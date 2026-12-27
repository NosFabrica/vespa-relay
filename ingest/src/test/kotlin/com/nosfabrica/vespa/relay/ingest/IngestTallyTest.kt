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
package com.nosfabrica.vespa.relay.ingest

import com.vitorpamplona.quartz.nip01Core.store.RejectionReason
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** The counters stay bounded and add up, whatever the store's failures are worded like. */
class IngestTallyTest {
    @Test
    fun `reasons past the bound share one row and lose no rejection`() {
        val tally = IngestTally()
        tally.reject("the usual", 5_000)
        repeat(1_000) { tally.reject("store failed: event $it", 1) }
        tally.reject("the usual", 1)

        val rows = tally.rejectionReasons(limit = Int.MAX_VALUE)
        assertEquals(65, rows.size, "64 reasons and the one row for the rest")
        assertEquals("the usual" to 5_001L, rows.first(), "a known reason keeps counting past the bound")
        assertEquals(6_001, rows.sumOf { it.second })
        assertEquals(6_001, tally.rejected.get())
    }

    @Test
    fun `refusals that name the event's own date or kind share a row, and leave room for a store failure`() {
        val tally = IngestTally()
        repeat(1_000) { tally.reject("invalid: created_at is ${86_000 + it} seconds in the future (max 900)".take(48), 1) }
        repeat(1_000) { tally.reject("invalid: kind ${70_000 + it} is not between 0 and 65535", 1) }
        tally.reject("store failed: disk full", 1)

        val rows = tally.rejectionReasons(limit = Int.MAX_VALUE).toMap()
        assertEquals(3, rows.size, "$rows")
        assertEquals(1_000, rows["invalid: kind … is not between 0 and 65535"])
        assertEquals(1, rows["store failed: disk full"])
        assertTrue("created_at is … seconds in the" in tally.rejectionBreakdown())
    }

    @Test
    fun `a bad signature the writer found is one rejection, not two`() {
        val tally = IngestTally()
        tally.badSignatures(2)
        tally.badSignatureElsewhere()
        tally.reject("invalid: bad signature or id", 1)
        assertEquals(3, tally.rejected.get())
        assertEquals("bad signature" to 3L, tally.rejectionReasons().first())
    }

    @Test
    fun `a rare refusal is named beside the duplicates a mirror is full of`() {
        val tally = IngestTally()
        tally.reject(RejectionReason.DUPLICATE, 100_000)
        tally.reject(RejectionReason.REPLACED, 5_000)
        tally.reject("invalid: too many tags (max 2000)", 7)
        val line = tally.rejectionBreakdown()
        for (part in listOf(RejectionReason.PREFIX_DUPLICATE, RejectionReason.PREFIX_REPLACED, "too many tags (max 2000) x7")) assertTrue(part in line, line)
    }
}
