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

import kotlin.test.Test
import kotlin.test.assertEquals

/** The one reading of a relay's refusal, which grades, folds, bands and writes all rest on. */
class RefusalTest {
    private fun asks(
        expected: Refusal,
        vararg words: String,
    ) = words.forEach { assertEquals(expected, Refusal.ofAsk(it), it) }

    @Test
    fun `a cap on our load is transient whatever its prefix`() =
        asks(
            Refusal.TRANSIENT,
            "rate-limited: slow down there chief",
            "ERROR: read bandwidth budget exhausted",
            "error: could not connect to backend",
            "blocked: already 50 subscriptions from this IP",
            "invalid: too many kinds (max 10)",
            "blocked: ratelimited",
            "restricted: try again later",
        )

    @Test
    fun `a policy word that only contains a load word is policy`() =
        asks(
            Refusal.POLICY,
            "blocked: this relay is moderated",
            "restricted: operated for its members",
            "blocked: only curated content",
        )

    @Test
    fun `a refused kind is policy under a prefix that means nothing`() =
        asks(
            Refusal.POLICY,
            "error: bad req: filter validation failed: kind not allowed: 10000",
            "kinds 4 and 1059 are not served here",
            "invalid-filter: only wallet kinds are allowed",
        )

    @Test
    fun `an auth demand is auth however it is worded`() = asks(Refusal.AUTH, "auth-required: log in", "AUTH-REQUIRED: authenticate and try again")

    @Test
    fun `words with no meaning say nothing`() = asks(Refusal.UNKNOWN, "", "nope", "pow: 28 bits needed")

    @Test
    fun `a write is read by its prefix alone because its words may be about the event`() {
        assertEquals(Refusal.POLICY, Refusal.ofWrite("invalid: too many tags"))
        assertEquals(Refusal.TRANSIENT, Refusal.ofWrite("error: kind not supported right now"))
        assertEquals(Refusal.AUTH, Refusal.ofWrite("auth-required: log in"))
    }

    @Test
    fun `a notice's error prefix is not a passing trouble`() {
        assertEquals(Refusal.UNKNOWN, Refusal.ofNotice("ERROR: bad msg: negentropy disabled"))
        assertEquals(Refusal.TRANSIENT, Refusal.ofNotice("ERROR: read bandwidth budget exhausted"))
    }
}
