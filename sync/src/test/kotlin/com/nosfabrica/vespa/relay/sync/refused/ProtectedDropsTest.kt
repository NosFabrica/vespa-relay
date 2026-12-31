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
package com.nosfabrica.vespa.relay.sync.refused

import com.nosfabrica.vespa.relay.ingest.refused.IngestOrigin
import com.nosfabrica.vespa.relay.ingest.refused.PermanentRefusals
import com.nosfabrica.vespa.relay.sync.heal.HealQueue
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerSync
import java.nio.file.Files
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

/** Which protected events (NIP-70) the mirror never forwards, and which of their ids it stops asking for. */
class ProtectedDropsTest {
    private val dir = Files.createTempDirectory("protected").toFile()
    private val refused = RefusedIds(dir, 90L * 24 * 60 * 60, 10_000)
    private val relayKey = NostrSignerSync()
    private val author = NostrSignerSync()
    private val here = IngestOrigin(RelayUrlNormalizer.normalize("wss://here.example"))
    private val there = IngestOrigin(RelayUrlNormalizer.normalize("wss://there.example"))
    private val drops = ProtectedDrops(relayKey.pubKey, refused)

    @AfterTest
    fun clean() {
        refused.close()
        dir.deleteRecursively()
    }

    private fun event(
        kind: Int,
        protect: Boolean = true,
        signer: NostrSignerSync = author,
    ): Event = signer.sign(1_700_000_000L, kind, if (protect) arrayOf(arrayOf("-")) else emptyArray(), "")

    private fun remembered(event: Event) = refused.suppressed(event.id, event.createdAt)

    @Test
    fun `a protected note is dropped, counted and never asked for again`() {
        assertNull(drops.summary())
        val note = event(1)
        assertTrue(drops.drops(note, here))
        assertEquals(1L, drops.notMirrored)
        assertTrue(remembered(note))
    }

    @Test
    fun `what the relay may take goes on to it`() {
        for (kept in listOf(event(0), event(10_002), event(30_023), event(5), event(62), event(1, protect = false), event(1, signer = relayKey))) {
            assertFalse(drops.drops(kept, here), "kind ${kept.kind}")
            assertFalse(remembered(kept))
        }
        assertEquals(0L, drops.notMirrored)
    }

    @Test
    fun `a forged tag on a real id does not cost us the real event`() {
        val real = event(1, protect = false)
        val forged = Event(real.id, real.pubKey, real.createdAt, real.kind, arrayOf(arrayOf("-")), real.content, real.sig)
        assertTrue(drops.drops(forged, here))
        assertFalse(remembered(real))
    }

    @Test
    fun `without a place to remember, it still drops`() {
        assertTrue(ProtectedDrops(relayKey.pubKey, RefusedIds.disabled()).drops(event(1), here))
    }

    @Test
    fun `each is counted by the relay that sent it and by kind, whether dropped here or refused by the relay`() {
        val sink = RouterRefusalSink(refused, HealQueue(), suppressionEnabled = true, healingPossible = false, forwarded = true, protectedDrops = drops)
        assertTrue(sink.tracksOrigins, "or a refusal would name no relay")
        assertTrue(sink.isSuppressed(event(1), there))
        assertTrue(sink.isSuppressed(event(1), there))
        assertTrue(sink.isSuppressed(event(9), here))
        val profile = event(0)
        assertFalse(sink.isSuppressed(profile, there))
        sink.onRefused(profile, there, "restricted: only by its author; ${PermanentRefusals.NOTHING_HELD}")
        sink.onRefused(event(0, protect = false), here, "restricted: some other rule")

        assertEquals(4L, drops.notMirrored)
        assertEquals(listOf("wss://there.example/" to 3L, "wss://here.example/" to 1L), drops.byRelay())
        assertEquals(listOf(1 to 2L, 0 to 1L, 9 to 1L), drops.byKind())
        assertTrue("[most: wss://there.example/ x3, kind 1 x2]" in drops.summary()!!, drops.summary())
        assertFalse(remembered(profile), "it may change something held by the next offer")
    }

    @Test
    fun `kinds a peer makes up do not grow the count without end`() {
        repeat(ProtectedDrops.MAX_KINDS + 50) { drops.drops(Event("00".repeat(32), author.pubKey, 1, 100_000 + it, arrayOf(arrayOf("-")), "", "00".repeat(64)), here) }
        assertEquals(ProtectedDrops.MAX_KINDS, drops.byKind(limit = Int.MAX_VALUE).size)
        assertEquals(ProtectedDrops.MAX_KINDS + 50L, drops.notMirrored)
    }
}
