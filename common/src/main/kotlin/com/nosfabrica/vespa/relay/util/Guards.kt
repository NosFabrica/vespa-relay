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
package com.nosfabrica.vespa.relay.util

import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlin.concurrent.thread

/** One step of a shutdown: a throw is logged under [what] and swallowed, so the steps after it still run. */
inline fun shutdownStep(
    what: String,
    /** The owning process's log prefix. */
    logPrefix: String = "router",
    step: () -> Unit,
) {
    try {
        step()
    } catch (e: Throwable) {
        System.err.println("$logPrefix: shutdown could not $what: ${e.javaClass.simpleName}: ${e.message?.take(120)}")
    }
}

/**
 * [shutdownStep] for stopping a page: given up at [timeoutMs], so the steps after it still run. Ktor
 * stops each server from a hook of its own too, and the later of the two can wait on an ended event loop forever.
 */
fun stopPageStep(
    what: String,
    logPrefix: String = "router",
    timeoutMs: Long = PAGE_STOP_MS,
    stop: () -> Unit,
) {
    val stopping = thread(isDaemon = true, name = "stop-page") { shutdownStep(what, logPrefix, stop) }
    stopping.join(timeoutMs)
    if (stopping.isAlive) System.err.println("$logPrefix: shutdown did not $what within ${timeoutMs}ms; going on without it")
}

/** Past a page's own grace, and inside the ten seconds a container gets by default. */
private const val PAGE_STOP_MS = 3_000L

/**
 * Runs [tick] every [periodMs] until cancelled. A tick that throws is logged under [what] and
 * the loop goes on, so one bad tick cannot silence a periodic job for the life of the process.
 */
suspend fun repeatEvery(
    periodMs: Long,
    what: String,
    /** The owning process's log prefix. */
    logPrefix: String = "router",
    tick: suspend () -> Unit,
) {
    while (true) {
        delay(periodMs)
        try {
            tick()
        } catch (e: Exception) {
            // Shutdown rethrows here; a stray CancellationException while still active is one failed tick.
            currentCoroutineContext().ensureActive()
            System.err.println("$logPrefix: $what failed: ${e.javaClass.simpleName}: ${e.message?.take(120)}")
        }
    }
}
