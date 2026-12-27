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

import com.nosfabrica.vespa.relay.peers.Refusal
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl

/** What one shape of ask came to. */
enum class Heard {
    /** Served what the pass was after. */
    SERVED,

    /** An answer that proves nothing: an empty EOSE, or for a paired walk two thin windows or one. */
    EMPTY,

    /** CLOSED without serving; [Rung.refusal] has the words. */
    REFUSED,

    /** Refused our NIP-42 key. */
    AUTH_REFUSED,

    /** No answer of any kind. */
    SILENT,
}

/** One shape and what came back through it: one window, or a paired walk's two. */
class Rung(
    val shape: List<Int>?,
    val windows: List<AliasProbe.Window>,
    serves: (List<AliasProbe.Window>) -> Boolean,
) {
    /** The relay's CLOSED words, where it turned this shape down. */
    val refusal: String? = windows.firstNotNullOfOrNull { it.refusal }

    val heard: Heard =
        when {
            serves(windows) -> Heard.SERVED
            windows.any { it.authRefused } -> Heard.AUTH_REFUSED
            windows.all { it.ids == null } -> Heard.SILENT
            refusal != null -> Heard.REFUSED
            else -> Heard.EMPTY
        }

    /** Turned down for a passing reason, so the shape was never answered. */
    val putOff: Boolean get() = heard == Heard.REFUSED && refusal?.let(Refusal::ofAsk) == Refusal.TRANSIENT
}

/** What a url answered, shape by shape, from [climb]: the one record the fold, the stability gate and the grade all read. */
class ShapeLadder(
    val rungs: List<Rung>,
) {
    val served: Rung? get() = rungs.firstOrNull { it.heard == Heard.SERVED }

    val authRefused: Boolean get() = any(Heard.AUTH_REFUSED)

    /** It answered some shape, a refusal included. */
    val spoke: Boolean get() = rungs.any { it.heard != Heard.SILENT }

    /** The last thing the transport said of a dial that heard nothing, or null. */
    val lastWord: String? get() = rungs.flatMap { it.windows }.mapNotNull { it.reason }.lastOrNull()

    /** Some shape was turned down for a passing reason, so what the relay holds is unproven. */
    val putOff: Boolean get() = rungs.any { it.putOff }

    fun any(heard: Heard): Boolean = rungs.any { it.heard == heard }

    companion object {
        /**
         * Asks [url] through [AliasProbe.SHAPES] in order until one [serves], or the url is shown not to be
         * there: silent on both general shapes, silent after refusing our key, or a first dial that ran out of time.
         */
        suspend fun climb(
            probe: AliasProbe,
            url: NormalizedRelayUrl,
            serves: (List<AliasProbe.Window>) -> Boolean = { windows -> windows.any { !it.ids.isNullOrEmpty() } },
            ask: suspend (shape: List<Int>?) -> List<AliasProbe.Window>,
        ): ShapeLadder {
            val rungs = ArrayList<Rung>()
            for (shape in AliasProbe.SHAPES) {
                val rung = Rung(shape, ask(shape), serves)
                rungs += rung
                if (rung.heard == Heard.SERVED) break
                // A refusal of one shape leaves the others to ask; silence is dear, one whole idle window each.
                if (rung.heard != Heard.SILENT) continue
                if (rungs.any { it.heard == Heard.AUTH_REFUSED }) break
                if (rungs.size == GENERAL_SHAPES && rungs.all { it.heard == Heard.SILENT }) break
                if (rungs.size == 1 && rung.windows.all { probe.endsLadder(url, it) }) break
            }
            return ShapeLadder(rungs)
        }

        /** The bare filter and notes: any relay there at all answers one of them. */
        private const val GENERAL_SHAPES = 2
    }
}
