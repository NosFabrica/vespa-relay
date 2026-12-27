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
package com.nosfabrica.vespa.relay.sync

import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.runBlocking
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** A tail whose relay went away is dialled soon and a bounded number of times, and visited when it returns. */
class TailRedialTest {
    private val url = RelayUrlNormalizer.normalize("wss://live.example")

    private class Links : RelayLinks {
        var up = true
        var dials = 0

        override fun isConnected(url: NormalizedRelayUrl) = up

        override fun redial(url: NormalizedRelayUrl) {
            dials++
        }
    }

    private val links = Links()
    private var now = 0L
    private var tailed = setOf(url)
    private val visited = mutableListOf<NormalizedRelayUrl>()
    private val redial = TailRedial(links, { tailed }, { visited += it }, { now })

    private fun checkFor(ms: Long) {
        val end = now + ms
        while (now < end) {
            now += 5_000
            redial.check()
        }
    }

    @Test
    fun `a relay that stays up is neither dialled nor visited`() {
        checkFor(600_000)
        assertEquals(0, links.dials)
        assertEquals(emptyList(), visited)
    }

    @Test
    fun `a dropped tail is dialled within seconds and then left to the client`() {
        links.up = false
        checkFor(5_000 + TailRedial.WAITS_MS[0])
        assertEquals(1, links.dials)
        checkFor(3_600_000)
        assertEquals(TailRedial.WAITS_MS.size, links.dials)
        assertEquals(emptyList(), visited)
    }

    @Test
    fun `a relay that comes back is visited once and its next outage starts the dials over`() {
        links.up = false
        checkFor(3_600_000)
        links.up = true
        checkFor(5_000 + TailRedial.STABLE_MS)
        assertEquals(listOf(url), visited)

        val before = links.dials
        links.up = false
        checkFor(5_000 + TailRedial.WAITS_MS[0])
        assertEquals(before + 1, links.dials)
    }

    @Test
    fun `a relay that keeps dropping is visited at the gap and not dialled for ever`() {
        val flapping = 3_600_000L
        while (now < flapping) {
            links.up = false
            checkFor(30_000)
            links.up = true
            checkFor(30_000)
        }
        assertTrue(links.dials <= TailRedial.WAITS_MS.size, "${links.dials} dials")
        assertTrue(visited.size.toLong() in 2L..flapping / TailRedial.VISIT_GAP_MS + 1, "${visited.size} visits")
    }

    @Test
    fun `a return inside the gap is visited once the gap is over`() {
        repeat(2) {
            links.up = false
            checkFor(10_000)
            links.up = true
            checkFor(10_000)
        }
        assertEquals(1, visited.size)
        checkFor(TailRedial.VISIT_GAP_MS)
        assertEquals(2, visited.size)
        checkFor(3_600_000)
        assertEquals(2, visited.size)
    }

    @Test
    fun `an outage ends with its tail`() {
        links.up = false
        checkFor(5_000)
        tailed = emptySet()
        checkFor(60_000)
        assertEquals(0, links.dials)
        tailed = setOf(url)
        links.up = true
        checkFor(5_000)
        assertEquals(emptyList(), visited)
    }

    @Test
    fun `the pool walks the outage of a tailed relay without re-opening its tail`() =
        runBlocking {
            val scope = CoroutineScope(SupervisorJob())
            try {
                val fixture = PoolFixture(scope, listOf(PoolFixture.stream("live", url, Filter(kinds = listOf(1)))))
                val pool = fixture.pool(links = links)
                pool.start()
                fixture.awaitTail()
                val sub = fixture.tails.keys.single()
                val walks = fixture.asked.size

                links.up = false
                pool.redialTails()
                links.up = true
                pool.redialTails()

                fixture.await { fixture.asked.size > walks }
                assertEquals(setOf(sub), fixture.tails.keys)
                assertEquals(1L, fixture.counts()["liveReturned"])
            } finally {
                scope.cancel()
            }
        }
}
