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

import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.relay.client.INostrClient
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.PagedFetchResult
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.fetchAllPages
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.selects.select
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong

/** Pages in a row holding events and not one of the ask, after which a walk is the relay ignoring the filter. */
internal const val MAX_PAGES_OFF_THE_ASK = 20

/** A page of repeats this large, no smaller than any before it, is a second the relay did not finish; the end of a walk repeats few. */
internal const val DENSE_SECOND_MIN = 100

/**
 * [fetchAllPages], ended on a relay that keeps answering while the walk gets nowhere: quartz bounds
 * its silence only, and steps a page of events off the ask back one second at a time.
 * Remove when quartz ends such a walk itself.
 */
internal suspend fun INostrClient.fetchAllPagesOrGiveUp(
    url: NormalizedRelayUrl,
    filter: Filter,
    idleTimeoutMs: Long,
    /** How long the walk may go without a new event, however much the relay sends. */
    quietMs: Long = LEG_QUIET_GIVE_UP_MS,
    /** Told a second that filled a whole page: `until` cannot reach the rest of it, which only a reconcile can. */
    onDenseSecond: (second: Long, page: Int) -> Unit = { _, _ -> },
    onEvent: suspend (Event) -> Unit,
): PagedFetchResult =
    coroutineScope {
        val gaveUp = CompletableDeferred<PagedFetchResult.End>()
        val delivered = AtomicInteger()
        // A hook parked in our own full queue is not the relay getting nowhere.
        val inHook = AtomicInteger()
        val hook = ClosableHook()
        val lastNewNs = AtomicLong(System.nanoTime())
        var pagesOffTheAsk = 0
        var largestPage = 0
        val walk =
            async {
                fetchAllPages(
                    url,
                    listOf(filter),
                    idleTimeoutMs,
                    onPage = { page ->
                        pagesOffTheAsk = if (page.received > 0 && page.unmatched >= page.received) pagesOffTheAsk + 1 else 0
                        if (pagesOffTheAsk >= MAX_PAGES_OFF_THE_ASK) gaveUp.complete(PagedFetchResult.End.UNPAGEABLE)
                        if (page.duplicates >= maxOf(DENSE_SECOND_MIN, largestPage) && page.duplicates == page.received) {
                            page.asked.firstNotNullOfOrNull { it.until }?.let { onDenseSecond(it, page.received) }
                        }
                        largestPage = maxOf(largestPage, page.received)
                    },
                ) { event ->
                    inHook.incrementAndGet()
                    try {
                        hook.run {
                            onEvent(event)
                            delivered.incrementAndGet()
                        }
                    } finally {
                        lastNewNs.set(System.nanoTime())
                        inHook.decrementAndGet()
                    }
                }
            }
        val clock =
            launch {
                while (true) {
                    delay((quietMs / 10).coerceAtLeast(1))
                    if (inHook.get() == 0 && System.nanoTime() - lastNewNs.get() > quietMs * 1_000_000) gaveUp.complete(PagedFetchResult.End.IDLE)
                }
            }
        try {
            select {
                walk.onAwait { it }
                gaveUp.onAwait { end ->
                    hook.close()
                    PagedFetchResult(delivered.get(), end)
                }
            }
        } finally {
            walk.cancel()
            clock.cancel()
        }
    }

/**
 * The hook of a read that may be given up. Quartz runs it on the socket's coroutine, which outlives
 * the cancelled read: after [close], which waits out a call in flight, it does nothing.
 */
internal class ClosableHook {
    private val turn = Mutex()
    private var closed = false

    suspend fun run(block: suspend () -> Unit) = turn.withLock { if (!closed) block() }

    suspend fun close() = turn.withLock { closed = true }
}
