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
package com.nosfabrica.vespa.relay.peers

import com.vitorpamplona.quartz.nip01Core.relay.commands.toClient.MachineReadablePrefix

/** What a relay's own words of refusal say about asking it the same thing again. */
enum class Refusal {
    /** Not now: a cap on our load or width, or trouble of its own. Nothing about the relay follows from it. */
    TRANSIENT,

    /** NIP-42 first, or a key it will not take. */
    AUTH,

    /** It will not serve what was asked, and would say so again. */
    POLICY,

    /** Words NIP-01 gives no meaning. */
    UNKNOWN,
    ;

    companion object {
        /** A CLOSED. A load word outranks its prefix (`blocked: already 50 subscriptions`), and a refused kind is policy even under `error:`. */
        fun ofAsk(words: String): Refusal {
            val prefixed = ofWrite(words)
            return when {
                prefixed == AUTH -> AUTH
                LOAD.containsMatchIn(words) -> TRANSIENT
                KIND_REFUSED.containsMatchIn(words) || INVALID_FILTER.containsMatchIn(words) -> POLICY
                else -> prefixed
            }
        }

        /** An `OK` false: the prefix alone, since its words may be about the event (`invalid: too many tags`). */
        fun ofWrite(words: String): Refusal =
            when (MachineReadablePrefix.parse(words.trim().lowercase())) {
                MachineReadablePrefix.RATE_LIMITED, MachineReadablePrefix.ERROR -> TRANSIENT

                MachineReadablePrefix.AUTH_REQUIRED -> AUTH

                MachineReadablePrefix.RESTRICTED, MachineReadablePrefix.BLOCKED, MachineReadablePrefix.INVALID,
                MachineReadablePrefix.UNSUPPORTED,
                -> POLICY

                MachineReadablePrefix.POW, MachineReadablePrefix.DUPLICATE, MachineReadablePrefix.MUTE, null -> UNKNOWN
            }

        /** A NOTICE, which has no prefix vocabulary: strfry opens every one with `ERROR:`, so that prefix says nothing. */
        fun ofNotice(words: String): Refusal = ofAsk(NOTICE_ERROR.replace(words, ""))

        /** Whole words: `moderated` and `operated` are policy. */
        private val LOAD =
            Regex(
                "\\brate\\b|\\brate-?limit|\\btoo many\\b|\\bsubscriptions\\b|\\bslow down\\b|\\btry again\\b|\\blater\\b|" +
                    "\\bbudget exhausted\\b|\\boverloaded\\b",
                RegexOption.IGNORE_CASE,
            )

        private val KIND_REFUSED = Regex("\\bkinds?\\b.*\\bnot (allowed|supported|served)\\b", RegexOption.IGNORE_CASE)

        /** Not one of NIP-01's prefixes, and served by live relays as if it were. */
        private val INVALID_FILTER = Regex("^\\s*invalid-filter:", RegexOption.IGNORE_CASE)

        private val NOTICE_ERROR = Regex("^\\s*error:\\s*", RegexOption.IGNORE_CASE)
    }
}
