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
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.crypto.verifyId
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl

/**
 * Which relay sent each copy whose id or signature did not check: a count per relay since boot, and
 * one sample per relay and failed check since the log last asked. A copy with no origin is not kept.
 */
class BadSignatures {
    /** Which half of the check failed. */
    enum class Check(
        val words: String,
    ) {
        ID("its id does not match its content"),
        SIGNATURE("its id matches its content, its signature does not verify"),
    }

    /** What one relay sent that failed one check since the last [takeLines]; [id] and [kind] are the first such copy's. */
    private class Recent(
        val id: String,
        val kind: Int,
    ) {
        var count = 0L
    }

    private val total = HashMap<NormalizedRelayUrl, Long>()
    private var recent = HashMap<Pair<NormalizedRelayUrl, Check>, Recent>()

    /** Notes a refused [event], hashing it to tell which check failed unless [failed] says so. */
    fun note(
        event: Event,
        origin: IngestOrigin,
        failed: Check? = null,
    ) {
        val relay = origin.url ?: return
        val check = failed ?: if (runCatching { event.verifyId() }.getOrDefault(false)) Check.SIGNATURE else Check.ID
        synchronized(this) {
            total.merge(relay, 1L, Long::plus)
            recent.getOrPut(relay to check) { Recent(loggable(event.id), event.kind) }.count++
        }
    }

    /** The relays that sent the most since boot, biggest first. */
    fun byRelay(limit: Int = RELAY_ROWS): List<Pair<String, Long>> =
        synchronized(this) { total.map { (relay, count) -> relay.url to count } }
            .sortedWith(compareByDescending<Pair<String, Long>> { it.second }.thenBy { it.first })
            .take(limit)

    /** One line per relay and failed check since the last call, biggest first, the rest as one; empty when nothing failed. */
    fun takeLines(limit: Int = LINES): List<String> {
        val taken = synchronized(this) { recent.also { recent = HashMap() } }
        val rows = taken.entries.sortedByDescending { it.value.count }
        val named =
            rows.take(limit).map { (key, r) ->
                "bad signature x${r.count} from ${key.first.url}: ${key.second.words}, e.g. kind ${r.kind} ${r.id}"
            }
        val rest = rows.drop(limit)
        if (rest.isEmpty()) return named
        return named + "bad signature x${rest.sumOf { it.value.count }} in ${rest.size} more relay and check pair(s)"
    }

    companion object {
        const val RELAY_ROWS = 25

        /** Lines one [takeLines] may name a relay on. */
        const val LINES = 10

        private val HEX_ID = Regex("[0-9a-fA-F]{64}")

        /** An unchecked id is the peer's own text, so only a well-formed one is repeated in the log. */
        private fun loggable(id: String): String = if (HEX_ID.matches(id)) id else "(malformed id)"
    }
}
