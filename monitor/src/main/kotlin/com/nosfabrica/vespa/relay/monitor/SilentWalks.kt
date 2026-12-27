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

import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl

/**
 * The relays the stability gate just walked and waited out for nothing, so the fitness pass behind it in the same
 * run need not wait for them again. Written and taken on the one scheduler coroutine.
 */
internal class SilentWalks {
    /** The transport's last word, null for none at all. */
    class Word(
        val raw: String?,
    )

    private var walked: Map<NormalizedRelayUrl, Word> = emptyMap()

    /** Replaces whatever an earlier run left: a silence speaks for its own run alone. */
    fun put(words: Map<NormalizedRelayUrl, Word>) {
        walked = words
    }

    fun take(): Map<NormalizedRelayUrl, Word> = walked.also { walked = emptyMap() }

    companion object {
        /** [ladder]'s silence, where asking again would only wait again; a word that comes back at once is asked for afresh. */
        fun of(ladder: ShapeLadder): Word? {
            if (ladder.spoke) return null
            val raw = ladder.lastWord
            return if (raw == null || Silence.of(raw) in WAITED_OUT) Word(raw) else null
        }

        /** Tor takes its own time to answer that it cannot reach a hidden service. */
        private val WAITED_OUT = setOf(Silence.TIMEOUT, Silence.NO_ROUTE)
    }
}
