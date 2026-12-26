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
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertSame

/** The roster's clock: what it hands over, how long it waits, and that a failed rebuild costs one turn. */
class RosterFeedTest {
    private val url = RelayUrlNormalizer.normalize("wss://relay.example")
    private val stream = PoolFixture.stream("s", url, Filter(kinds = listOf(1)))
    private val full = RosterBuilder.Roster(asks = mapOf(url to mapOf("s" to RosterBuilder.UnitAsks(emptyList(), emptySet()))), sharedAuthors = emptyMap())
    private val empty = RosterBuilder.Roster(asks = emptyMap(), sharedAuthors = emptyMap())

    @Test
    fun `a stray cancellation costs one rebuild, and an empty roster is retried sooner`(): Unit =
        runBlocking {
            val turns = ArrayDeque(listOf<() -> RosterBuilder.Roster>({ empty }, { throw CancellationException("a store call's own") }, { full }))
            val waits = Channel<Long>(Channel.UNLIMITED)
            val feed =
                RosterFeed(
                    source = { turns.removeFirst()() },
                    streams = listOf(stream),
                    pause = {
                        waits.send(it)
                        if (turns.isEmpty()) awaitCancellation()
                    },
                )
            val handed = mutableListOf<Pair<RosterBuilder.Roster, RosterBuilder.Roster>>()
            val loop = launch { feed.run { previous, built -> handed += previous to built } }
            withTimeout(10_000) {
                assertEquals(listOf(RosterFeed.EMPTY_RETRY_MS, RosterFeed.EMPTY_RETRY_MS, 300_000L), List(3) { waits.receive() })
            }
            loop.cancelAndJoin()
            assertEquals(2, handed.size, "the failed rebuild handed nothing over")
            assertSame(empty, handed[1].first)
            assertSame(full, feed.current)
        }
}
