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

import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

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

    /** A domain pointed here is us on any path and port: the roster spells urls in many ways. */
    @Test
    fun `our relay is matched by host, whatever the scheme, port or path`() {
        val us = OurRelay(relayAliasesFromEnv(mapOf(RELAY_ALIASES_ENV to "wss://search.example, wss://scores.example")))
        for (spelling in listOf("wss://search.example/", "ws://search.example/", "wss://SCORES.example:443/", "wss://scores.example/nip85", "wss://scores.example:7777/")) {
            assertEquals(true, RelayUrlNormalizer.normalize(spelling) in us, spelling)
        }
        for (other in listOf("wss://other.example/", "wss://search.example.evil/", "wss://sub.search.example/")) {
            assertEquals(false, RelayUrlNormalizer.normalize(other) in us, other)
        }
        assertEquals(false, RelayUrlNormalizer.normalize("wss://search.example/") in OurRelay.NONE)
    }

    @Test
    fun `a bracketed ipv6 host is one host, not cut at its first colon`() {
        assertEquals("[::1]", relayHostOf("ws://[::1]:7777/"))
        assertEquals("relay.example", relayHostOf("wss://Relay.Example:443/x"))
    }

    @Test
    fun `a query straight after the host is no part of it`() {
        assertTrue(NormalizedRelayUrl("wss://search.example?reject=3") in OurRelay(setOf(RelayUrlNormalizer.normalize("wss://search.example"))))
    }
}
