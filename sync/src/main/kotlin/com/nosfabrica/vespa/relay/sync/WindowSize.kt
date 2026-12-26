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

import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.NegentropySyncResult
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl

/** How many events one window against one peer should hold, learned from its answers and remembered in [state]. */
internal class WindowSize(
    private val url: NormalizedRelayUrl,
    private val state: SweepState,
    private val tuning: NegPageTuning,
) {
    var target = state.target(url, tuning.target).coerceIn(tuning.minTarget, tuning.maxTarget)
        private set

    /** Reads a reconciled window: a stated cap fits in one step, a split shrinks, anything else grows. */
    fun learn(result: NegentropySyncResult) {
        target =
            when {
                result.peerCap != null -> fitToCap(result.peerCap!!)
                result.windows > 1 -> shrink()
                else -> grow()
            }
    }

    /** Reads a window the peer refused as too large, naming its [cap] or not. */
    fun refused(cap: Long?) {
        cap?.let { fitToCap(it) } ?: shrink()
        target = state.target(url, tuning.target)
    }

    /** The peer stated its `max_sync_events`: fit the target to it now. Never raises the target. */
    private fun fitToCap(cap: Long): Int {
        val fitted =
            (cap * CAP_MARGIN)
                .coerceIn(tuning.minTarget.toDouble(), tuning.maxTarget.toDouble())
                .toInt()
        val next = minOf(state.target(url, tuning.target), fitted)
        state.learnCap(url, cap.coerceAtMost(Int.MAX_VALUE.toLong()).toInt(), next)
        return next
    }

    /** Shrink toward what the peer will take: their number if stated, else halving. */
    private fun shrink(): Int {
        val cap = state.peer(url)?.cap
        val next =
            if (cap != null) {
                minOf(target, (cap * CAP_MARGIN).toInt())
            } else {
                target / 2
            }
        return next.coerceIn(tuning.minTarget, tuning.maxTarget).also { state.setTarget(url, it) }
    }

    /** Grow after a clean single-window reconcile, never past a cap the peer has stated. */
    private fun grow(): Int {
        val cap = state.peer(url)?.cap?.let { (it * CAP_MARGIN).toInt() } ?: tuning.maxTarget
        val next = (target * GROWTH).toInt().coerceAtMost(minOf(cap, tuning.maxTarget)).coerceAtLeast(tuning.minTarget)
        if (next != target) state.setTarget(url, next)
        return next
    }

    companion object {
        /** How much of a peer's stated cap we ask for, leaving room for the set to grow. */
        private const val CAP_MARGIN = 0.8

        private const val GROWTH = 1.25
    }
}
