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
package com.nosfabrica.vespa.relay.peers

import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import com.vitorpamplona.quartz.nip66RelayMonitor.discovery.RelayDiscoveryEvent
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/** What a verdict tag says once written, read back without a store. */
class VerdictCodecTest {
    private val url = RelayUrlNormalizer.normalize("wss://a.example")
    private val other = RelayUrlNormalizer.normalize("wss://b.example")

    private fun read(
        floor: Long,
        vararg tags: Array<String>,
    ) = VerdictBuilder(floor)
        .also { it.take(Event("0".repeat(64), "1".repeat(64), NOW, RelayDiscoveryEvent.KIND, arrayOf(arrayOf("d", url.url), *tags), "", "2".repeat(128))) }
        .verdicts()

    @Test
    fun `each verdict tag reads back as written`() {
        val fitness = VerdictCodec.fitnessTags("prime", "why", null, Fact(true, "answered"), null, RelayFacts(), NOW)
        val read = read(NOW, VerdictCodec.foldTag(other, "same ids", NOW), VerdictCodec.consistencyTag(false, "0.1", NOW), *fitness.toTypedArray())
        assertEquals(mapOf(url to other), read.aliases)
        assertEquals(setOf(url), read.inconsistent)
        assertEquals(mapOf(url to true), read.speaksNegentropy)
        assertEquals(RelayVerdictRecord.StandingGrade("prime", "why", NOW), read.fitness[url])
    }

    @Test
    fun `a tag measured before the floor is no verdict however new the record`() {
        val read = read(NOW, VerdictCodec.foldTag(other, "same ids", NOW - 1), VerdictCodec.consistencyTag(true, "1.0", NOW - 1))
        assertTrue(read.aliases.isEmpty() && read.consistent.isEmpty() && read.measured.isEmpty())
        assertEquals(setOf(url), read.staleFolds)
        assertEquals(setOf(url), read.recorded)
    }

    @Test
    fun `the fitness pass owns every tag it writes and no label of another namespace`() {
        val written = VerdictCodec.fitnessTags("prime", "why", Fact(true, ""), Fact(false, ""), Fact(true, ""), RelayFacts(), NOW)
        assertTrue(written.all(VerdictCodec::ownedByFitness))
        assertFalse(VerdictCodec.ownedByFitness(arrayOf("l", "en", "ISO-639-1")))
        assertFalse(VerdictCodec.ownedByFitness(arrayOf("L", "ISO-639-1")))
        assertFalse(VerdictCodec.ownedByFitness(VerdictCodec.foldTag(other, "", NOW)))
    }

    private companion object {
        const val NOW = 1_800_000_000L
    }
}
