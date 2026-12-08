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
import com.vitorpamplona.quartz.nip01Core.crypto.KeyPair
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerInternal
import kotlinx.coroutines.runBlocking
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/** An absent `authors` on a verdict source is an unscoped read; the router never substitutes its own signer. */
class MonitorScopeTest {
    private val self = RelayUrlNormalizer.normalize("ws://localhost:7777")
    private val ours = NostrSignerInternal(KeyPair())
    private val stranger = NostrSignerInternal(KeyPair())

    /** A third identity, so "our monitor has graded nothing" can be staged against a full store. */
    private val stranger2 = NostrSignerInternal(KeyPair())

    private val ourRelay = RelayUrlNormalizer.normalize("wss://ours.example")
    private val theirRelay = RelayUrlNormalizer.normalize("wss://theirs.example")

    /** Both monitors' verdicts in one store, as after mirroring a foreign 30166. */
    private suspend fun storeWithBothMonitors(): NostrSemanticsStore {
        val store = NostrSemanticsStore(InMemoryEventIndex(), relay = self)
        RelayVerdictRecord(store, ours)
            .publishFitness(ourRelay, "prime", "answered at a settled anchor", pageable = null, nip77 = null)
        RelayVerdictRecord(store, stranger)
            .publishFitness(theirRelay, "prime", "somebody else measured this one", pageable = null, nip77 = null)
        return store
    }

    private fun rosterOf(
        store: NostrSemanticsStore,
        authors: String = "",
        watching: Boolean = false,
        verdicts: RelayVerdictRecord? = null,
        aliases: Set<NormalizedRelayUrl> = emptySet(),
    ) = RosterBuilder(
        store = store,
        aliases = aliases,
        watching = watching,
        verdicts = { urls -> verdicts?.load(urls) ?: RelayVerdictRecord.Verdicts() },
        streams =
            RouterConfigLoader
                .parse(
                    """
                    streams {
                        a { dir = "down", filter = { "kinds": [1] }
                            relaySource = [ { filter = { "kinds": [30166], "#l": ["prime"]$authors } } ] }
                    }
                    """.trimIndent(),
                ).streams,
        bands = SyncBands(null),
    )

    @Test
    fun `a relay on the roster that our own monitor has not graded is named`() =
        runBlocking {
            // Both relays are on the roster; only one carries a verdict of ours. The other is
            // exactly the drift `unwatched` exists for: mirrored by us, graded by nobody here.
            val store = storeWithBothMonitors()
            val roster = rosterOf(store, watching = true, verdicts = RelayVerdictRecord(store, ours)).rebuild()

            assertEquals(setOf(ourRelay, theirRelay), roster.asks.keys, "the fixture has to hold both for this to mean anything")
            assertEquals(setOf(ourRelay), roster.measured, "a stranger's verdict is not ours, and grades nothing for us")
            assertTrue(roster.watches(ourRelay, "a"))
            assertFalse(roster.watches(theirRelay, "a"))
        }

    @Test
    fun `a domain pointed at this relay is never on the roster, whoever graded it prime`() =
        runBlocking {
            // A monitor that graded the domain before it moved here still calls it prime; mirroring
            // it now would walk our own store back into itself.
            val store = storeWithBothMonitors()
            val roster = rosterOf(store, aliases = setOf(theirRelay)).rebuild()

            assertEquals(setOf(ourRelay), roster.asks.keys, "the alias is dropped like the store's own url")
            assertEquals(setOf(ourRelay, theirRelay), rosterOf(store).rebuild().asks.keys, "and only because it is an alias")
        }

    @Test
    fun `a router that measures nothing reports no relay as unwatched`() =
        runBlocking {
            // Not the same absence: nothing here was ever going to grade these, so there is no
            // drift to report, and a mark on every row would be noise rather than a finding.
            val store = storeWithBothMonitors()
            val roster = rosterOf(store).rebuild()

            assertEquals(emptySet(), roster.measured)
            assertTrue(roster.watches(ourRelay, "a"))
            assertTrue(roster.watches(theirRelay, "a"), "a deployment with no monitor is not one whose every relay is ungraded")
        }

    @Test
    fun `a monitor that has graded nothing yet reports no drift`() =
        runBlocking {
            // A cold start before the first sweep, and a rebuild whose verdict read threw, both
            // arrive here as an empty `measured` on a watching router. Calling that 100% drift
            // would put a config warning on every row of a correct deployment's first minutes.
            val store = storeWithBothMonitors()
            val roster = rosterOf(store, watching = true, verdicts = RelayVerdictRecord(store, stranger2)).rebuild()

            assertEquals(emptySet(), roster.measured, "the fixture has to hold no verdict of OURS for this to mean anything")
            assertTrue(roster.watches(ourRelay, "a"))
            assertTrue(roster.watches(theirRelay, "a"), "drift is one set differing from another, and needs both to exist")
        }

    @Test
    fun `a relay a stream pins by hand is never counted as drift`() =
        runBlocking {
            // It is on the roster because an operator put it in `urls`, bypassing the verdicts by
            // design, and monitor.conf has no syntax that could name a literal url. Counting it
            // would be a fault with no available fix, and "zero is healthy" unreachable.
            // A graded relay beside the pinned one, so `measured` is NOT empty: without that this
            // would pass on the cold-start rule and prove nothing about the pinned url.
            val store = storeWithBothMonitors()
            val pinned = RelayUrlNormalizer.normalize("wss://pinned.example")
            val roster =
                RosterBuilder(
                    store = store,
                    watching = true,
                    verdicts = { urls -> RelayVerdictRecord(store, ours).load(urls) },
                    streams =
                        RouterConfigLoader
                            .parse(
                                """
                                streams {
                                    pinned { dir = "down", filter = { "kinds": [1] }, urls = [ "wss://pinned.example" ] }
                                    graded { dir = "down", filter = { "kinds": [1] }
                                        relaySource = [ { filter = { "kinds": [30166], "#l": ["prime"] } } ] }
                                }
                                """.trimIndent(),
                            ).streams,
                    bands = SyncBands(null),
                ).rebuild()

            assertTrue(pinned in roster.asks.keys, "the fixture has to put the pinned url on the roster")
            assertTrue(ourRelay in roster.asks.keys, "…and the graded one beside it")
            assertEquals(setOf(ourRelay), roster.measured, "so the cold-start rule is not what answers below")
            assertEquals(mapOf("pinned" to setOf(pinned)), roster.declared, "the exemption belongs to the stream that pinned it, not to the roster")
            assertTrue(roster.watches(pinned, "pinned"), "no verdict is owed for a url the operator pinned")
            assertTrue(roster.watches(ourRelay, "graded"))
        }

    @Test
    fun `pinning a url on one stream does not exempt it on another`() =
        runBlocking {
            // The exemption is "an operator put this here", and that is true of one stream only.
            // Reaching the same url through another stream's discovery is still a verdict owed,
            // so the exemption is keyed by stream rather than pooled across the roster.
            val store = storeWithBothMonitors()
            val roster =
                RosterBuilder(
                    store = store,
                    watching = true,
                    verdicts = { urls -> RelayVerdictRecord(store, ours).load(urls) },
                    streams =
                        RouterConfigLoader
                            .parse(
                                """
                                streams {
                                    pinned { dir = "down", filter = { "kinds": [1] }, urls = [ "${theirRelay.url}" ] }
                                    scanned { dir = "down", filter = { "kinds": [1] }
                                        relaySource = [ { filter = { "kinds": [30166], "#l": ["prime"] } } ] }
                                }
                                """.trimIndent(),
                            ).streams,
                    bands = SyncBands(null),
                ).rebuild()

            assertEquals(setOf("pinned", "scanned"), roster.asks[theirRelay]?.keys, "the fixture needs the url on both streams")
            assertEquals(setOf(ourRelay), roster.measured, "so the cold-start rule is not what answers below")
            assertTrue(roster.watches(theirRelay, "pinned"), "the stream that pinned it is owed nothing")
            assertFalse(roster.watches(theirRelay, "scanned"), "the stream that discovered it is still owed a verdict")
        }

    @Test
    fun `a source naming no authors admits every monitor in the store`() =
        runBlocking {
            val roster = rosterOf(storeWithBothMonitors()).rebuild()
            assertEquals(
                setOf(ourRelay, theirRelay),
                roster.asks.keys,
                "an absent `authors` is unscoped, not a silent narrowing to our own signer",
            )
        }

    @Test
    fun `naming authors keeps every other monitor out`() =
        runBlocking {
            // Hex, because a `filter { }` block is a NIP-01 filter.
            val roster = rosterOf(storeWithBothMonitors(), authors = ""","authors": ["${ours.pubKey}"]""").rebuild()
            assertEquals(
                setOf(ourRelay),
                roster.asks.keys,
                "the scoped read is still the trust boundary it always was",
            )
        }

    @Test
    fun `a rotated signer does not empty an unscoped roster`() =
        runBlocking {
            val store = NostrSemanticsStore(InMemoryEventIndex(), relay = self)
            RelayVerdictRecord(store, ours)
                .publishFitness(ourRelay, "prime", "signed before the rotation", pageable = null, nip77 = null)
            assertEquals(setOf(ourRelay), rosterOf(store).rebuild().asks.keys)
        }

    @Test
    fun `the unscoped read still applies the freshness and epoch rules`() =
        runBlocking {
            // Unscoped widens who may admit and nothing else.
            val store = NostrSemanticsStore(InMemoryEventIndex(), relay = self)
            RelayVerdictRecord(store, stranger)
                .publishFitness(theirRelay, "dead", "no TCP answer at the pre-probe", pageable = null, nip77 = null)
            RelayVerdictRecord(store, ours)
                .publishFitness(ourRelay, "prime", "answers and pages", pageable = null, nip77 = null)
            assertEquals(setOf(ourRelay), rosterOf(store).rebuild().asks.keys)
        }

    @Test
    fun `the roster is unchanged by a second rebuild`() =
        runBlocking {
            // The second rebuild is served from each source's cache.
            val builder = rosterOf(storeWithBothMonitors())
            assertEquals(builder.rebuild().asks.keys, builder.rebuild().asks.keys)
        }
}
