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

import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.NegentropyLocalIndex
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.store.IdAndTime

/** The pager's local side: quartz's index, which also says which of a list of ids it holds. */
internal interface HeldIndex : NegentropyLocalIndex {
    /** The entries inside [window] among [ids]. */
    suspend fun heldAmong(
        window: Filter,
        ids: List<String>,
    ): List<IdAndTime>
}

/**
 * The local side of a window the relay listed first: [held], the part of its list we hold. What we hold
 * and it does not is left out, which changes nothing it names as missing here.
 */
internal class ListedIndex(
    held: List<IdAndTime>,
) : NegentropyLocalIndex {
    private val inner = NegentropyLocalIndex.of(held)

    /** Ranges read, the one-second reads of quartz's truncation probe left out. */
    private var ranges = 0
    private var probed = false

    override suspend fun count(window: Filter): Int? = inner.count(window)

    /** @throws WalkedBack when quartz starts a second pass: the relay listed only the newest part of the window. */
    override suspend fun entriesFor(window: Filter): List<IdAndTime> {
        if (window.since != null && window.since == window.until) {
            probed = true
        } else {
            if (probed) throw WalkedBack(window.until.takeIf { ranges == 1 })
            ranges++
        }
        return inner.entriesFor(window)
    }

    /**
     * The relay holds more below [reach] than it listed, and reconciled everything above it. Null
     * when the window was also split, so no second can be named.
     */
    class WalkedBack(
        val reach: Long?,
    ) : Exception("the relay reconciled only part of the window")
}

/** Whether a sweep asks for the relay's list before reading ours: not for a while once its lists keep running over. */
internal class ListingBackoff {
    private var overruns = 0
    private var skip = 0

    fun due(): Boolean = skip == 0

    fun landed() {
        overruns = 0
    }

    /** The list ran past its bound: a few narrower windows are still asked for theirs, then ever fewer. */
    fun overran() {
        overruns++
        if (overruns >= FREE_OVERRUNS) skip = 1 shl minOf(overruns, MAX_SKIP_LOG2)
    }

    /** The list did not come: the next windows are read from our side, since asking again can cost an idle window each. */
    fun failed() {
        overruns = maxOf(overruns + 1, FREE_OVERRUNS)
        skip = 1 shl minOf(overruns, MAX_SKIP_LOG2)
    }

    /** A window was read from our side. */
    fun skipped() {
        if (skip > 0) skip--
    }

    private companion object {
        /** In a row, before any window is skipped: a relay dense at the top is often sparse below. */
        const val FREE_OVERRUNS = 3

        const val MAX_SKIP_LOG2 = 8
    }
}
