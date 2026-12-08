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
package com.nosfabrica.vespa.relay.util

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

/** `RELAY_ALIASES`: the other names this relay answers at, read the same by the relay, the sync and the monitor. */
class RelayAliasesEnvTest {
    @Test
    fun `unset or blank is no alias`() {
        assertEquals(emptySet(), relayAliasesFromEnv(emptyMap()))
        assertEquals(emptySet(), relayAliasesFromEnv(mapOf(RELAY_ALIASES_ENV to "  ")))
    }

    @Test
    fun `commas or spaces separate, and each is normalized as the roster spells it`() {
        val aliases = relayAliasesFromEnv(mapOf(RELAY_ALIASES_ENV to "wss://Scores.Example ,wss://other.example/\twss://scores.example/"))
        assertEquals(listOf("wss://scores.example/", "wss://other.example/"), aliases.map { it.url })
    }

    @Test
    fun `an entry that is not a relay url refuses the boot`() {
        val e = assertFailsWith<IllegalArgumentException> { relayAliasesFromEnv(mapOf(RELAY_ALIASES_ENV to "wss://fine.example, ftp://nope.example")) }
        assertEquals(true, e.message!!.contains("ftp://nope.example"), e.message)
    }
}
