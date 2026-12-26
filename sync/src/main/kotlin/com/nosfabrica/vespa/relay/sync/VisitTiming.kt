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

/** The clock a pool runs on and how long it waits; a test stands in for any of them. */
internal class VisitTiming(
    /** Silence between asks that ends a visit, and the most one walk waits for the store's verdicts. */
    val quietGiveUpMs: Long = LEG_QUIET_GIVE_UP_MS,
    /** How long, in all, one walk our ingest queue stalled may wait for it to drain. */
    val pauseLimitMs: Long = LEG_QUIET_GIVE_UP_MS,
    /** When a visited unit is due again, off its relay's yield and whether it holds a tail. */
    val revisitDelayMs: (yieldScore: Double, tailed: Boolean) -> Long = VisitPool::revisitDelayMs,
    /** A visit turned away before dialling retries this soon; it cost nothing, so it earns no wait. */
    val turnedAwayRetryMs: Long = 5_000L,
    val nowMs: () -> Long = System::currentTimeMillis,
)
