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

import com.nosfabrica.vespa.relay.monitor.DialGate
import com.nosfabrica.vespa.relay.peers.Sockets
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class HostDialsTest {
    private val urls = (1..12).map { RelayUrlNormalizer.normalize("wss://one.example/$it") }

    private fun dials(
        canDial: (NormalizedRelayUrl) -> Boolean = { true },
        stopped: () -> Boolean = { false },
        fetch: suspend () -> AliasProbe.Page = { AliasProbe.Page(emptyList()) },
    ) = HostDials(AliasProbe(fetch = { _, _, _, _ -> fetch() }), DialGate(64), Sockets.NONE, progress = null, canDial = { canDial(it) }, stopped = stopped)

    @Test
    fun `a server is asked for a few of its paths at once and every dial is counted`() =
        runBlocking {
            val now = AtomicInteger()
            val most = AtomicInteger()
            val dials =
                dials {
                    most.accumulateAndGet(now.incrementAndGet(), ::maxOf)
                    delay(10)
                    now.decrementAndGet()
                    AliasProbe.Page(emptyList())
                }
            val answers = dials.each(urls) { dials.window(it, 1_700_000_000L, null) }
            assertEquals(urls, answers.keys.toList(), "answers come back in the order asked")
            assertEquals(HostDials.DIALS_PER_HOST, most.get())
            assertEquals(urls.size, dials.taken)
        }

    @Test
    fun `a url the pre-probe declines is no dial and neither is one a stopped store could not record`() =
        runBlocking {
            val declining = dials(canDial = { it != urls.first() })
            assertEquals(1, declining.each(urls.take(2)) { declining.window(it, 1_700_000_000L, null) }.size)
            assertEquals(1, declining.taken)

            val stopped = dials(stopped = { true })
            assertTrue(!stopped.leaderPrint(urls.first(), 1_700_000_000L).asked)
            assertEquals(0, stopped.taken)
        }
}
