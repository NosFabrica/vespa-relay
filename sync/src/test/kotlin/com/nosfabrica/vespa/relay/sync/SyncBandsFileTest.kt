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
package com.nosfabrica.vespa.relay.sync

import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import java.io.File
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals

/** The state file, byte for byte: every section and every optional member, read whole and written back the same. */
class SyncBandsFileTest {
    private val golden = checkNotNull(javaClass.getResource("/sync-bands.golden.json")).readText().trimEnd()
    private val file = File.createTempFile("sync-bands", ".json")

    @AfterTest
    fun cleanUp() {
        file.delete()
    }

    /** A flat pre-stream key is what makes the load owe the file a write. */
    private fun reopened(): SyncBands {
        file.writeText(golden.replaceFirst("{", """{"wss://old.example/ {}":{"min":1,"max":2},"""))
        return SyncBands(file)
    }

    @Test
    fun `what the file holds is written back byte for byte`() {
        reopened().flush()

        assertEquals(golden, file.readText())
    }

    @Test
    fun `every section answers for its ask`() {
        val bands = reopened()
        val at = 1_700_000_000L
        val content = Filter(kinds = listOf(1, 7))
        val scores = Filter(authors = listOf("5".repeat(64)), kinds = listOf(30382))
        val (relay, bravo, charlie) = listOf("relay", "bravo", "charlie").map { RelayUrlNormalizer.normalize("wss://$it.example/") }

        assertEquals(at + 700, bands.band("content", relay, content)?.fullAt)
        assertEquals(at + 3000, bands.asks.verifiedAt("profiles", relay, Filter(kinds = listOf(0))))
        assertEquals(at + 12, bands.asks.verifiedAt("content", relay, content, "rest"))
        assertEquals(true, bands.asks.cannotReconcile("content", bravo, content, at = at + 60))
        assertEquals("auth-required: pay up", bands.asks.unreadable("scores", relay, scores, at = at + 60)?.said)
        assertEquals(at + 40, bands.asks.auditAttemptedAt("scores", charlie, scores))
    }
}
