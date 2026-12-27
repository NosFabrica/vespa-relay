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

import com.nosfabrica.vespa.relay.fold.RelayAliases
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl

/** The part of a fitness run judged and written on its own; every map and set holds only [urls]. */
internal class FitnessSlice(
    val urls: List<NormalizedRelayUrl>,
    /** Refused by other passes' standing verdicts, at no dial. */
    val free: Map<NormalizedRelayUrl, FitnessOutcome>,
    /** Url -> the one of its server that stands in for it until the fold decides. */
    val heldBack: Map<NormalizedRelayUrl, NormalizedRelayUrl>,
    val backingOff: Set<NormalizedRelayUrl>,
    val toDial: List<NormalizedRelayUrl>,
    /** The [heldBack] urls asked once. */
    val toCheck: Set<NormalizedRelayUrl>,
    /** It holds every url that goes over Tor, whose dials outlast the rest of the run. */
    val overTor: Boolean,
) {
    val dials: Int get() = toDial.size + toCheck.size
}

internal object FitnessSlices {
    /**
     * [candidates] in slices of [size] dials or more, whole servers at random, so each slice is a fair sample for the
     * guards and a held url is judged with its stand-in. The urls [overTor] share the first slice with clearnet ones,
     * which the guards read them beside.
     */
    fun of(
        candidates: List<NormalizedRelayUrl>,
        free: Map<NormalizedRelayUrl, FitnessOutcome>,
        heldBack: Map<NormalizedRelayUrl, NormalizedRelayUrl>,
        backingOff: Set<NormalizedRelayUrl>,
        toDial: List<NormalizedRelayUrl>,
        toCheck: Set<NormalizedRelayUrl>,
        size: Int,
        overTor: (NormalizedRelayUrl) -> Boolean,
    ): List<FitnessSlice> {
        val dialled = toDial.toHashSet()
        val (tor, clearnet) =
            candidates
                .groupBy { RelayAliases.authorityOf(it.url) }
                .values
                .shuffled()
                .partition { urls -> urls.any(overTor) }
        val direct = clearnet.sumOf { urls -> urls.count { it in dialled || it in toCheck } }
        val count = maxOf(1, direct / size)
        val parts = List(count) { ArrayList<NormalizedRelayUrl>() }
        var dials = 0L
        for (urls in clearnet) {
            parts[(dials * count / maxOf(1, direct)).toInt().coerceAtMost(count - 1)] += urls
            dials += urls.count { it in dialled || it in toCheck }
        }
        tor.forEach { parts[0] += it }
        return parts.mapIndexed { i, urls ->
            FitnessSlice(
                urls = urls,
                free = urls.mapNotNull { url -> free[url]?.let { url to it } }.toMap(),
                heldBack = urls.mapNotNull { url -> heldBack[url]?.let { url to it } }.toMap(),
                backingOff = urls.filterTo(HashSet()) { it in backingOff },
                toDial = urls.filter { it in dialled },
                toCheck = urls.filterTo(HashSet()) { it in toCheck },
                overTor = i == 0 && tor.isNotEmpty(),
            )
        }
    }
}
