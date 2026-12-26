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

import com.nosfabrica.vespa.relay.config.SyncStream
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.isActive

/** The roster the pool works from, and the clock that rebuilds it. */
internal class RosterFeed(
    private val source: RosterSource,
    private val streams: List<SyncStream>,
    /** The wait between rebuilds; a seam for tests. */
    private val pause: suspend (Long) -> Unit = { delay(it) },
) {
    /** Swapped as one reference, so asks and shared authors never mix generations. */
    @Volatile
    var current: RosterBuilder.Roster = RosterBuilder.Roster(asks = emptyMap(), sharedAuthors = emptyMap())
        private set

    /**
     * Rebuilds the roster on the tightest `refreshSeconds` any source asks for, floored at a
     * minute, and hands each new one to [apply]. A failed rebuild or [apply] waits for the next.
     */
    suspend fun run(apply: suspend (previous: RosterBuilder.Roster, built: RosterBuilder.Roster) -> Unit) {
        val cadence =
            streams
                .flatMap { s -> s.discovery?.let { d -> (d.sources + d.gatedBy).map { it.refreshSeconds ?: d.refreshSeconds } }.orEmpty() }
                .minOrNull()
                ?.times(1000L)
                ?.coerceAtLeast(60_000L) ?: 300_000L
        while (currentCoroutineContext().isActive) {
            try {
                val built = source.rebuild()
                val previous = current
                current = built
                apply(previous, built)
            } catch (e: Exception) {
                // Shutdown rethrows here; a stray CancellationException while still active is one failed rebuild.
                currentCoroutineContext().ensureActive()
                System.err.println("router: visit roster rebuild failed: ${e.javaClass.simpleName}: ${e.message?.take(80)}")
            }
            // An empty roster usually means the monitor has not published yet; retry sooner.
            pause(if (current.asks.isEmpty()) EMPTY_RETRY_MS else cadence)
        }
    }

    companion object {
        const val EMPTY_RETRY_MS = 60_000L
    }
}
