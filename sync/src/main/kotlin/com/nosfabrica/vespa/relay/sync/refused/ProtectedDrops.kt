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

import com.nosfabrica.vespa.relay.ingest.refused.PermanentRefusals
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.core.HexKey
import com.vitorpamplona.quartz.nip01Core.crypto.verifyId
import com.vitorpamplona.quartz.nip70ProtectedEvts.isProtected
import java.util.concurrent.atomic.AtomicLong

/**
 * Drops the protected events (NIP-70) the relay always refuses from a mirror, before they are queued. A
 * replaceable or a deletion goes on to the relay, which takes it when it holds what it changes.
 */
internal class ProtectedDrops(
    /** The key the mirror signs in with, whose own events the relay takes. */
    private val relayPubkey: HexKey?,
    private val refused: RefusedIds,
) {
    /** Events dropped since boot; the same event counts once per relay offering it. */
    val dropped = AtomicLong()

    fun drops(event: Event): Boolean {
        // The kind first: every mirrored event passes here, and a follow list has thousands of tags to look through.
        if (PermanentRefusals.mayChangeWhatIsHeld(event.kind) || !event.isProtected() || event.pubKey == relayPubkey) return false
        dropped.incrementAndGet()
        // Only an id bound to its content: the tag on a forged copy must not cost us the real event.
        if (refused.enabled && !refused.suppressed(event.id, event.createdAt) && runCatching { event.verifyId() }.getOrDefault(false)) refused.suppressNow(event.id, event.createdAt)
        return true
    }

    /** For the health line; null when there is nothing to say. */
    fun summary(): String? = dropped.get().takeIf { it > 0 }?.let { "protected (NIP-70) $it event(s) not mirrored, by design" }
}
