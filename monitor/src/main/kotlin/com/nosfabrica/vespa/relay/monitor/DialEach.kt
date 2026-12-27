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
package com.nosfabrica.vespa.relay.monitor

import com.nosfabrica.vespa.relay.progress.Processors
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeoutOrNull

/**
 * A per-url pass's dials: [before] outside [gate], bounded by itself, then unless it said no [measure] under
 * the gate and inside it the url's own [deadlineMs], so a permit is held only by the dial and its wait is never
 * charged to the relay. [cut] hears of each url the deadline stopped; nothing about it is a fact about the relay.
 * Every callback for a url runs on that url's one coroutine with its index in [urls], so a slot per index has one
 * writer, and the return joins them all.
 */
internal suspend fun dialEach(
    urls: List<NormalizedRelayUrl>,
    gate: DialGate,
    deadlineMs: (NormalizedRelayUrl) -> Long,
    progress: Processors.Handle?,
    cut: (Int, NormalizedRelayUrl) -> Unit = { _, _ -> },
    before: suspend (Int, NormalizedRelayUrl) -> Boolean = { _, _ -> true },
    /** Whether the finished dial heard the relay; one that did not is charged to its site. */
    heard: (Int) -> Boolean = { true },
    /** The url's site had spent its share before the url's turn, so it is not dialled. */
    setAside: (Int) -> Unit = {},
    /** What each site has cost the pass so far, shared where a pass makes several of these calls. */
    sites: SiteBudget = SiteBudget(deadlineMs),
    /** One more url is behind the call, however it ended. */
    done: () -> Unit = {},
    measure: suspend (Int, NormalizedRelayUrl) -> Unit,
) = coroutineScope {
    // Shuffled, so a site past its share leaves out different urls each pass.
    for ((i, url) in urls.withIndex().shuffled()) {
        launch {
            // Counted in the launch, not from `invokeOnCompletion`: that handler can run after this
            // scope has resumed, and a late tick would land on the next phase's count.
            try {
                val dials =
                    try {
                        before(i, url)
                    } finally {
                        progress?.released(url.url)
                    }
                if (!dials) return@launch
                gate.withPermit(url) {
                    if (sites.spent(url)) {
                        setAside(i)
                        return@withPermit
                    }
                    val startedNs = System.nanoTime()
                    val ran =
                        withTimeoutOrNull(deadlineMs(url)) {
                            try {
                                measure(i, url)
                            } finally {
                                progress?.released(url.url)
                            }
                        }
                    if (ran == null) cut(i, url)
                    if (!heard(i)) sites.charge(url, (System.nanoTime() - startedNs) / 1_000_000)
                }
            } finally {
                // The url is behind the pass however it ended, cancellation included.
                progress?.attempted()
                done()
            }
        }
    }
}
