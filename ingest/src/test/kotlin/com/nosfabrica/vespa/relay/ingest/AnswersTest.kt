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

import com.nosfabrica.vespa.relay.ingest.refused.IngestOrigin
import com.nosfabrica.vespa.relay.ingest.refused.RefusalSink
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerSync
import com.vitorpamplona.quartz.nip01Core.store.IEventStore.InsertOutcome
import kotlin.test.Test
import kotlin.test.assertEquals

/** Every submission of a pass hears once, and what lost inside the batch hears by its winner's verdict. */
class AnswersTest {
    private val signer = NostrSignerSync()
    private val heard = List(4) { ArrayList<InsertOutcome>() }
    private val refused = ArrayList<String>()
    private val tally = IngestTally()

    private val batch =
        heard.mapIndexed { i, said ->
            Inbound(signer.sign(1_700_000_000L + i, 0, emptyArray(), "profile $i"), skipVerify = false, IngestOrigin.Local, said::add, 0L)
        }

    private val sink =
        object : RefusalSink by RefusalSink.None {
            override fun onRefused(
                event: Event,
                origin: IngestOrigin,
                reason: String,
            ) {
                refused += event.id
            }
        }

    /** 0 is written; 1 is its copy; 2 and 3 are copies of a version it beat. */
    private fun answers() =
        Answers(batch, sink, tally, IngestFaults("test")).apply {
            follow(1, 0)
            supersede(0, listOf(2, 3))
        }

    @Test
    fun `a stored winner makes its copy a duplicate and what it beat replaced`() {
        val answers = answers()
        answers.answer(0, InsertOutcome.Accepted)
        answers.rest(InsertOutcome.Failed("error: late"))

        assertEquals(listOf(listOf(InsertOutcome.Accepted), listOf(DUPLICATE), listOf(REPLACED), listOf(REPLACED)), heard)
        assertEquals(listOf(batch[2].event.id), refused, "one record per beaten version, by its leader")
        assertEquals(1, tally.replacedRejects.get())
    }

    @Test
    fun `a winner that was not stored replaces nothing`() {
        val answers = answers()
        val failed: InsertOutcome = InsertOutcome.Failed("error: the store is down")
        answers.rest(failed)

        assertEquals(failed, heard[0].single())
        assertEquals(failed, heard[1].single())
        assertEquals(heard[2], heard[3])
        assertEquals("error: a newer version in the same batch was not stored", (heard[2].single() as InsertOutcome.Failed).reason)
        assertEquals(emptyList(), refused, "a version that may be offered again was recorded as refused")
    }
}
