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

import com.nosfabrica.vespa.eventstore.ReadDeadline
import com.nosfabrica.vespa.eventstore.TrustChain
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerSync
import com.vitorpamplona.quartz.nip19Bech32.entities.NPub
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.minutes
import kotlin.time.Duration.Companion.seconds

/** What the trust check may cost its caller, and whose service it names. */
class TrustGapTest {
    private val observer = NostrSignerSync().pubKey
    private val logged = mutableListOf<String>()

    private fun note(
        within: Duration = 1.seconds,
        chainOf: suspend (String) -> TrustChain?,
    ): String? = runBlocking { withTimeout(4.seconds) { TrustGap(chainOf) { logged += it }.note(Lens.Named(observer), within) } }

    private fun noCards(
        announced: String?,
        stored: String?,
    ) = TrustChain(
        pubkey = observer,
        hasProviderList = true,
        rankService = announced,
        followersService = null,
        storedRankService = stored,
        storedFollowersService = null,
        rankServiceHasCards = false,
        passAgeSecs = null,
    )

    @Test
    fun `a call with no time left asks nothing`() {
        var asked = 0
        assertNull(
            note(within = Duration.ZERO) {
                asked++
                null
            },
        )
        assertEquals(0, asked)
    }

    @Test
    fun `a check that does not answer ends with the caller's time`() {
        assertNull(note(within = 50.milliseconds) { awaitCancellation() })
    }

    @Test
    fun `a check has five seconds of a longer call, and its engine two more`() {
        var given: Duration? = null
        note(within = 1.minutes) {
            given = currentCoroutineContext()[ReadDeadline]?.timeout
            null
        }
        assertEquals(7.seconds, given)
    }

    @Test
    fun `the service the store ranks by is named, and the announced one where it holds none`() {
        val announced = NostrSignerSync().pubKey
        val stored = NostrSignerSync().pubKey
        assertContains(assertNotNull(note { noCards(announced, stored) }), NPub.create(stored))
        assertContains(assertNotNull(note { noCards(announced, null) }), NPub.create(announced))
    }

    @Test
    fun `a failed check is logged by its class alone, and a cancelled one is no failure`() {
        assertNull(note { error("vespa said $observer") })
        assertEquals(listOf("mcp: a trust-chain check failed (IllegalStateException)"), logged)
        assertFailsWith<CancellationException> { note { throw CancellationException("shutdown") } }
        assertEquals(1, logged.size)
    }
}
