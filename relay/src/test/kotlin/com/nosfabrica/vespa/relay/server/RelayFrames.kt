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
package com.nosfabrica.vespa.relay.server

import com.nosfabrica.vespa.relay.ingest.IngestPipeline
import kotlin.test.fail

/** The first frame in [out] that is a [match], waited for; [out] is a synchronized list a session writes to. */
internal fun awaitMessage(
    out: List<String>,
    timeoutMs: Long = 10_000,
    match: (String) -> Boolean,
): String {
    val deadline = System.currentTimeMillis() + timeoutMs
    while (System.currentTimeMillis() < deadline) {
        synchronized(out) { out.firstOrNull(match) }?.let { return it }
        Thread.sleep(5)
    }
    fail("timed out waiting for a matching relay message; got ${out.size}, the last of them: ${synchronized(out) { out.takeLast(20) }}")
}

/** Waits until [n] frames in [out] are a [match]. */
internal fun awaitCount(
    out: List<String>,
    n: Int,
    match: (String) -> Boolean,
) {
    val deadline = System.currentTimeMillis() + 20_000
    while (System.currentTimeMillis() < deadline) {
        if (synchronized(out) { out.count(match) } >= n) return
        Thread.sleep(5)
    }
    fail("only ${synchronized(out) { out.count(match) }} of $n messages arrived")
}

/** Waits until [lane] has counted [n] events: it answers one before it counts it, so an `OK` alone does not say it has. */
internal fun awaitCounted(
    lane: IngestPipeline,
    n: Long,
) {
    val deadline = System.currentTimeMillis() + 10_000
    while (lane.accepted.get() + lane.rejected.get() < n && System.currentTimeMillis() < deadline) Thread.sleep(5)
}
