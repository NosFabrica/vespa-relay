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

import com.vitorpamplona.quartz.nip01Core.core.Event

/** The two reads of the store that spare a batch its checks. Either may be null: a drop not made here is made by the store. */
class DropProbes(
    /** Which of these ids the store already holds. Null disables the probe, which is only slower, never wrong. */
    val knownIds: (suspend (List<String>) -> Set<String>)? = null,
    /** The newest stored version of each `(kind, author)` address. Null leaves supersession to the store. */
    val newestVersions: (suspend (Int, List<String>) -> Map<String, AddressVersion>)? = null,
    /** How long one probe may take before the pass goes on without it; see [PROBE_TIMEOUT_MS]. */
    val timeoutMs: Long = PROBE_TIMEOUT_MS,
) {
    companion object {
        /** Neither: every event is checked, and the store finds the duplicates. */
        val None = DropProbes()

        /**
         * How long a drop-probe may hold its pass before the batch goes to the store unprobed. Nothing
         * below bounds a store query, and a probe only saves verifying what the store would refuse.
         */
        const val PROBE_TIMEOUT_MS = 60_000L
    }
}

/** A drop-probe the store did not answer within the pipeline's bound; the batch goes on unprobed. */
class ProbeTimeoutException(
    probe: String,
    timeoutMs: Long,
) : Exception("the $probe probe got no answer from the store in ${timeoutMs}ms")

/** The newest stored version of one address, which an arriving replaceable has to beat. */
data class AddressVersion(
    val createdAt: Long,
    val id: String,
) {
    /** Strictly: an equal stamp and id is the same event. */
    fun beats(event: Event): Boolean = createdAt > event.createdAt || (createdAt == event.createdAt && id < event.id)
}
