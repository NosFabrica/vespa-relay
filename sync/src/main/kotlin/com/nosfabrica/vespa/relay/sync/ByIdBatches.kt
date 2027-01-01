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

import com.nosfabrica.vespa.relay.ingest.approxHeapBytes
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import java.util.concurrent.ConcurrentHashMap

/**
 * How many ids one by-id REQ of an audit names, by what a relay's events weigh here.
 *
 * A REQ's answer is parsed and held whole until ingest has taken its last event, [BY_ID_FETCHES] of them per
 * audit, and ingest's own byte budget does not see them. At a flat 500 ids an audit of long lists held 400 MB.
 */
internal class ByIdBatches {
    private val weights = ConcurrentHashMap<Pair<NormalizedRelayUrl, Set<Int>?>, Weight>()

    /** What [url] sends of [kinds], null for all: one relay's notes say nothing of the lists an audit reads next. */
    fun of(
        url: NormalizedRelayUrl,
        kinds: List<Int>?,
    ): Weight = weights.computeIfAbsent(url to kinds?.toSet()) { Weight() }

    class Weight {
        private var mean = 0.0
        private var seen = 0

        /** Ids for the next REQs: fewer until events have been weighed. */
        @Synchronized
        fun batch(): Int = if (seen < WEIGHED_AFTER) UNWEIGHED else (HELD_BYTES_PER_AUDIT / BY_ID_FETCHES / mean).toInt().coerceIn(MIN_BATCH, MAX_BATCH)

        fun delivered(event: Event) {
            val bytes = approxHeapBytes(event)
            // A running mean at first, then one that follows the last thousand or so as the audit goes back in time.
            synchronized(this) {
                seen = minOf(seen + 1, MEMORY)
                mean += (bytes - mean) / seen
            }
        }
    }

    companion object {
        /** By-id fetches of one audit at once, quartz's `negentropySync` default. */
        const val BY_ID_FETCHES = 8

        /** Quartz's own batch: no relay is sent a wider REQ than before. */
        const val MAX_BATCH = 500

        /** Under this a REQ's round trip costs more than the memory it saves. */
        const val MIN_BATCH = 10

        const val UNWEIGHED = 100

        /** What the answers one audit holds may weigh together. */
        const val HELD_BYTES_PER_AUDIT = 64L * 1_048_576

        /** Ids a reconcile may be ahead of its downloads, as with quartz's own sizes. */
        private const val IDS_AHEAD = 16_000

        /** [IDS_AHEAD] in batches of [size]: small ones must not hold the relay's NEG session open for longer. */
        fun aheadOf(size: Int): Int = (IDS_AHEAD / size).coerceAtLeast(1)

        private const val WEIGHED_AFTER = 50
        private const val MEMORY = 1_000
    }
}
