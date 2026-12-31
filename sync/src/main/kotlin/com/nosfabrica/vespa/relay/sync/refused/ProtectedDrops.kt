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
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.core.HexKey
import com.vitorpamplona.quartz.nip01Core.crypto.verifyId
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip70ProtectedEvts.isProtected

/**
 * Drops the protected events (NIP-70) the relay always refuses from a mirror, before they are queued. A
 * replaceable or a deletion goes on to the relay, which takes it when it holds what it changes. Counts both
 * the dropped and those the relay then refused, by the relay that sent them and by kind.
 */
class ProtectedDrops(
    /** The key the mirror signs in with, whose own events the relay takes. */
    private val relayPubkey: HexKey?,
    private val refused: RefusedIds,
) {
    private val relays = HashMap<NormalizedRelayUrl, Long>()
    private val kinds = HashMap<Int, Long>()
    private var total = 0L

    /** Protected events not mirrored since boot; the same event counts each time a relay offers it. */
    val notMirrored: Long get() = synchronized(this) { total }

    fun drops(
        event: Event,
        origin: IngestOrigin,
    ): Boolean {
        // The kind first: every mirrored event passes here, and a follow list has thousands of tags to look through.
        if (PermanentRefusals.mayChangeWhatIsHeld(event.kind) || !event.isProtected() || event.pubKey == relayPubkey) return false
        count(event, origin)
        // Only an id bound to its content: the tag on a forged copy must not cost us the real event.
        if (refused.enabled && !refused.suppressed(event.id, event.createdAt) && runCatching { event.verifyId() }.getOrDefault(false)) refused.suppressNow(event.id, event.createdAt)
        return true
    }

    /** The relay held nothing [event] would change. */
    fun refusedByRelay(
        event: Event,
        origin: IngestOrigin,
    ) = count(event, origin)

    private fun count(
        event: Event,
        origin: IngestOrigin,
    ) = synchronized(this) {
        total++
        origin.url?.let { relays.merge(it, 1L, Long::plus) }
        // A peer writes the kind, so how many are kept is bounded.
        if (kinds.size < MAX_KINDS || event.kind in kinds) kinds.merge(event.kind, 1L, Long::plus)
        Unit
    }

    /** The relays that sent the most since boot, biggest first. */
    fun byRelay(limit: Int = ROWS): List<Pair<String, Long>> =
        synchronized(this) { relays.map { (relay, n) -> relay.url to n } }
            .sortedWith(compareByDescending<Pair<String, Long>> { it.second }.thenBy { it.first })
            .take(limit)

    /** The commonest kinds since boot, biggest first. */
    fun byKind(limit: Int = ROWS): List<Pair<Int, Long>> =
        synchronized(this) { kinds.toList() }
            .sortedWith(compareByDescending<Pair<Int, Long>> { it.second }.thenBy { it.first })
            .take(limit)

    /** For the health line; null when there is nothing to say. */
    fun summary(): String? {
        val events = notMirrored.takeIf { it > 0 } ?: return null
        val most = listOfNotNull(byRelay(1).firstOrNull()?.let { (relay, n) -> "$relay x$n" }, byKind(1).firstOrNull()?.let { (kind, n) -> "kind $kind x$n" })
        return "protected (NIP-70) $events event(s) not mirrored, by design" + if (most.isEmpty()) "" else " [most: ${most.joinToString()}]"
    }

    companion object {
        const val ROWS = 25

        /** Distinct kinds counted; one past them is in the total only. */
        const val MAX_KINDS = 1_000
    }
}
