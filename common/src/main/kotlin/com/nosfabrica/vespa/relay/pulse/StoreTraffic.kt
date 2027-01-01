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
package com.nosfabrica.vespa.relay.pulse

import java.util.concurrent.atomic.LongAdder

/** Events, and the bytes of their JSON as a client sends or receives it: no framing, compression, index or replica. */
data class Volume(
    val events: Long,
    val bytes: Long,
) {
    operator fun plus(other: Volume) = Volume(events + other.events, bytes + other.bytes)

    companion object {
        val NONE = Volume(0, 0)
    }
}

/** A [Volume] counted up from many threads. */
class VolumeCounter {
    private val events = LongAdder()
    private val bytes = LongAdder()

    fun add(
        jsonBytes: Long,
        count: Long = 1,
    ) {
        events.add(count)
        bytes.add(jsonBytes)
    }

    fun read() = Volume(events.sum(), bytes.sum())
}

/**
 * What entered and left this process, cumulative since boot. `CostLedger`'s outcomes begin at the store's
 * door, past the duplicates, superseded versions and bad signatures ingest drops ahead of it.
 */
data class StoreTraffic(
    /** Events handed to ingest. What relay policy refused (bans, kinds, limits) never gets there. */
    val submitted: Volume,
    val stored: Volume,
    /** Ephemeral events ingest accepted itself, which nothing stores. */
    val ephemeral: Long,
    /** Why the rest were not stored, ingest's own drops included. */
    val refused: Map<String, Long>,
    /** Stored events returned to REQs; null in a process that serves none. Live events are not in it. */
    val served: Volume? = null,
)
