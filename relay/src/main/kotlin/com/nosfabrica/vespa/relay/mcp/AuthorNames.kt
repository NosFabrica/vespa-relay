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
package com.nosfabrica.vespa.relay.mcp

import kotlin.time.Duration
import kotlin.time.Duration.Companion.minutes
import kotlin.time.TimeSource

/** The display names of authors lately shown, so a second answer about the same people reads no profiles. */
internal class AuthorNames(
    private val most: Int = 20_000,
    private val fresh: Duration = 10.minutes,
    private val clock: TimeSource = TimeSource.Monotonic,
) {
    /** What was found for an author; a null [name] is a profile without one, or no profile. */
    class Known(
        val name: String?,
        internal val until: kotlin.time.TimeMark,
    )

    private val held =
        object : LinkedHashMap<String, Known>(16, 0.75f, true) {
            override fun removeEldestEntry(eldest: MutableMap.MutableEntry<String, Known>) = size > most
        }

    /** What is known of [pubkey], or null when its profile has to be read. */
    fun of(pubkey: String): Known? =
        synchronized(held) {
            val known = held[pubkey] ?: return null
            if (known.until.hasPassedNow()) {
                held.remove(pubkey)
                return null
            }
            known
        }

    fun keep(
        pubkey: String,
        name: String?,
    ) {
        synchronized(held) { held[pubkey] = Known(name, clock.markNow() + fresh) }
    }
}
