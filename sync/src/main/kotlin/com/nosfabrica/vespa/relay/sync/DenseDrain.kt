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
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.NegentropyLocalIndex
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.NegentropySyncException
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl

/** Reads the slices of a sweep that negentropy cannot, whatever the window size. */
internal class DenseDrain(
    private val local: NegentropyLocalIndex,
    private val peer: WindowSync,
    /** Why each per-kind reconcile failed, counted beside the sweep's own. */
    private val drops: NegentropyDrops,
) {
    /**
     * A slice the peer will not reconcile at any window size: one second can hold more than a
     * relay's cap. Split by kind where the filter allows, else page it over REQ.
     */
    suspend fun drain(
        url: NormalizedRelayUrl,
        shape: Filter,
        slice: Filter,
        target: Int,
        onEvent: suspend (Event) -> Unit,
    ): PagedWindow {
        var downloaded = 0
        var refused = false
        val kinds = shape.kinds
        val span = (slice.until ?: 0L) - (slice.since ?: 0L) + 1

        suspend fun pagePart(part: Filter) {
            val walked = peer.page(url, part, onEvent)
            downloaded += walked.downloaded
            if (walked.refused) refused = true
        }
        if (kinds != null && kinds.size > 1) {
            var stillOver = 0
            for (kind in kinds) {
                val perKind = slice.copy(kinds = listOf(kind), limit = null)
                // Over the target or uncountable, paging is the only bounded move left.
                val mine = local.count(perKind)
                if (mine == null || mine > target) {
                    stillOver++
                    pagePart(perKind)
                    continue
                }
                try {
                    // A slice the peer still refuses inside the per-kind reconcile lands on this hook.
                    var pagedSlices = 0
                    val result =
                        peer.reconcile(url, perKind, PrimedIndex(local, perKind, mine), target, null, { part ->
                            pagedSlices++
                            pagePart(part)
                        }, onEvent)
                    // Added after the call: `+=` on it would read the total before the hook's own additions.
                    downloaded += result.downloaded
                    if (pagedSlices > 0) stillOver++
                } catch (e: NegentropySyncException) {
                    stillOver++
                    if (e.reason == NegentropySyncException.Reason.UNAVAILABLE) {
                        System.err.println(
                            "router: sweep ${url.url} [${perKind.since}, ${perKind.until}] kind $kind could not reconcile (${drops.record(url, mine, e)}) — paging it",
                        )
                    }
                    pagePart(perKind)
                }
            }
            System.err.println(
                "router: sweep ${url.url} [${slice.since}, ${slice.until}] over the peer's cap at ${span}s" +
                    " — split by kind${if (stillOver > 0) ", $stillOver kind(s) still over and paged" else ""}",
            )
        } else {
            System.err.println(
                "router: sweep ${url.url} [${slice.since}, ${slice.until}] over the peer's cap and un-splittable" +
                    " (single kind, ${span}s) — paging it",
            )
            pagePart(slice)
        }
        return PagedWindow(downloaded, refused)
    }
}
