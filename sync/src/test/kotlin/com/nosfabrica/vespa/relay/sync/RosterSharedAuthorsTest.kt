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

import com.nosfabrica.vespa.eventstore.NostrSemanticsStore
import com.nosfabrica.vespa.eventstore.engine.memory.InMemoryEventIndex
import com.nosfabrica.vespa.relay.config.RouterConfigLoader
import com.nosfabrica.vespa.relay.peers.RelayVerdictRecord
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.crypto.KeyPair
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerInternal
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerSync
import kotlinx.coroutines.runBlocking
import kotlin.test.Test
import kotlin.test.assertEquals

/** Whose scores one relay's silence may not retract: every author a retracting stream finds named at a second relay. */
class RosterSharedAuthorsTest {
    private val ours = NostrSignerInternal(KeyPair())
    private val scorer = "5".repeat(64)
    private val alone = "6".repeat(64)
    private val near = RelayUrlNormalizer.normalize("wss://near.example/")
    private val far = RelayUrlNormalizer.normalize("wss://far.example/")

    private var nowSec = 1_800_000_000L

    private val store = NostrSemanticsStore(InMemoryEventIndex(), relay = RelayUrlNormalizer.normalize("ws://localhost:7777"))

    /** One reader's kind 10040, replaced whole on each call. */
    private val reader = NostrSignerSync(KeyPair())
    private var listedAt = 1_700_000_000L

    private suspend fun list(vararg providers: Pair<String, NormalizedRelayUrl>) {
        val tags = providers.map { (author, url) -> arrayOf("30382:rank", author, url.url) }.toTypedArray()
        store.insert(reader.sign<Event>(++listedAt, 10040, tags, ""))
    }

    private suspend fun prime(url: NormalizedRelayUrl) = RelayVerdictRecord(store, ours).publishFitness(url, "prime", "answered", pageable = null, nip77 = null)

    private fun roster(
        urls: String = "",
        gate: String = """gatedBy = [ { filter = { "kinds": [30166], "#l": ["prime"] } } ]""",
    ) = RosterBuilder(
        store = store,
        streams =
            RouterConfigLoader
                .parse(
                    """
                    streams {
                        scores { dir = "down", filter = { "kinds": [30382] }, deleteMissing = true, ownedKinds = [30382]
                            negentropySyncThePastSeconds = 86400
                            $urls
                            relaySource = [ { select = [ { tag = "30382:rank", relay = 2, authors = 1 } ], filter = { "kinds": [10040] }, refreshSeconds = 60 } ]
                            $gate }
                    }
                    """.trimIndent(),
                ).streams,
        bands = SyncBands(null),
        clock = { nowSec },
    )

    private suspend fun RosterBuilder.shared() = rebuild().sharedAuthors["scores"]

    @Test
    fun `a relay the gate holds out still makes its author a shared one`() =
        runBlocking {
            list(scorer to near, scorer to far, alone to near)
            prime(near)
            val built = roster().rebuild()

            assertEquals(setOf(near), built.asks.keys, "the premise: the gate leaves one of the two to ask")
            assertEquals(setOf(scorer), built.sharedAuthors["scores"])
        }

    @Test
    fun `a sibling its list stops naming counts for a while longer`() =
        runBlocking {
            list(scorer to near, scorer to far)
            val roster = roster(gate = "")
            assertEquals(setOf(scorer), roster.shared())

            list(scorer to near)
            nowSec += 120
            val shrunk = roster.rebuild()
            assertEquals(setOf(near), shrunk.asks.keys, "the premise: the second relay is off the roster")
            assertEquals(setOf(scorer), shrunk.sharedAuthors["scores"], "a list read short must not license a delete")

            nowSec += RosterBuilder.NAMED_FOR_SECONDS
            assertEquals(emptySet(), roster.shared(), "a sibling nothing has named for that long is gone")
        }
}
