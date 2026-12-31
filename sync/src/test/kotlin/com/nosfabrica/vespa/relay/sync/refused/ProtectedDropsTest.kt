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

import com.vitorpamplona.quartz.nip01Core.core.Event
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
        assertTrue(drops.drops(note))
        assertEquals(1L, drops.dropped.get())
        assertTrue(remembered(note))
    }

    @Test
    fun `what the relay may take goes on to it`() {
        for (kept in listOf(event(0), event(10_002), event(30_023), event(5), event(62), event(1, protect = false), event(1, signer = relayKey))) {
            assertFalse(drops.drops(kept), "kind ${kept.kind}")
            assertFalse(remembered(kept))
        }
        assertEquals(0L, drops.dropped.get())
    }

    @Test
    fun `a forged tag on a real id does not cost us the real event`() {
        val real = event(1, protect = false)
        val forged = Event(real.id, real.pubKey, real.createdAt, real.kind, arrayOf(arrayOf("-")), real.content, real.sig)
        assertTrue(drops.drops(forged))
        assertFalse(remembered(real))
    }

    @Test
    fun `without a place to remember, it still drops`() {
        assertTrue(ProtectedDrops(relayKey.pubKey, RefusedIds.disabled()).drops(event(1)))
    }
}
