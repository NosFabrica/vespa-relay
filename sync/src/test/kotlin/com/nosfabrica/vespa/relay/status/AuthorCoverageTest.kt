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
package com.nosfabrica.vespa.relay.status

import com.nosfabrica.vespa.relay.sync.PoolFixture
import com.nosfabrica.vespa.relay.sync.SyncBands
import com.nosfabrica.vespa.relay.util.OurRelay
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.boolean
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

/** What the search page learns from the sync about one author: the pairs that ask for them, and how far each has got. */
class AuthorCoverageTest {
    private val alice = "a1".repeat(32)
    private val bob = "b0".repeat(32)
    private val carol = "c3".repeat(32)
    private val url = RelayUrlNormalizer.normalize("wss://outbox.example")

    private fun now() = System.currentTimeMillis() / 1000

    private fun rows(doc: JsonObject) = doc["relays"]!!.jsonArray.map { it.jsonObject }

    @Test
    fun `an author's rows are the pairs that ask for them, as far as the walk got`(): Unit =
        runBlocking {
            val streams =
                listOf(
                    PoolFixture.stream("aliceNotes", url, Filter(kinds = listOf(1), authors = listOf(alice))),
                    PoolFixture.stream("bobNotes", url, Filter(kinds = listOf(1), authors = listOf(bob))),
                    // Bound to nobody: reads everyone's events on this relay.
                    PoolFixture.stream("everyone", url, Filter(kinds = listOf(1))),
                )
            val bands = SyncBands(null)
            val corpus = listOf(PoolFixture.event(1, now() - 600, pubKey = alice), PoolFixture.event(2, now() - 300, pubKey = bob))
            val scope = CoroutineScope(SupervisorJob())
            val pool =
                try {
                    PoolFixture(scope, streams, PoolFixture.holding(corpus), bands).pool().also { pool ->
                        pool.start()
                        // Both streams walked, not merely the first: one visit is all a tail waits for.
                        withTimeout(10_000) {
                            while (RelayStatusReport.build(bands.snapshot(), pool.primeUnits(), now())?.let { report ->
                                    report["rows"]!!.jsonArray.count { it.jsonObject["syncStatus"]!!.jsonPrimitive.content == RelayStatusReport.COMPLETE }
                                } != 3
                            ) {
                                delay(20)
                            }
                        }
                    }
                } finally {
                    scope.cancel()
                }
            val coverage = AuthorCoverage(bands, pool::primeUnitsFor, here = OurRelay.NONE)

            val forAlice = coverage.answer(alice, emptyMap())
            assertTrue(forAlice["followed"]!!.jsonPrimitive.boolean)
            val row = rows(forAlice).single()
            assertEquals("aliceNotes", row["stream"]!!.jsonPrimitive.content, "only the pair bound to this author, with no relay of theirs named: $forAlice")
            assertEquals(url.url, row["relay"]!!.jsonPrimitive.content)
            assertEquals(RelayStatusReport.COMPLETE, row["syncStatus"]!!.jsonPrimitive.content, "a walk that drained reads complete: $row")

            val forCarol = coverage.answer(carol, emptyMap())
            assertFalse(forCarol["followed"]!!.jsonPrimitive.boolean, "no stream is bound to this author, and no relay of theirs was named")
            assertTrue(rows(forCarol).isEmpty())

            // Named as Carol's write relay, the stream bound to nobody reads her events there.
            val elsewhere = "wss://unread.example/"
            val withRelays = coverage.answer(carol, mapOf("relay" to listOf("wss://outbox.example", elsewhere, "not a relay")))
            assertTrue(withRelays["followed"]!!.jsonPrimitive.boolean)
            assertEquals(listOf("everyone"), rows(withRelays).map { it["stream"]!!.jsonPrimitive.content }, "$withRelays")
            assertEquals(
                listOf(elsewhere),
                withRelays["unread"]!!.jsonArray.map { it.jsonPrimitive.content },
                "a relay of hers nothing reads is named, and what is not a relay is dropped",
            )
        }

    @Test
    fun `only the streams that mirror the asked kinds speak for an author's posts`(): Unit =
        runBlocking {
            val streams =
                listOf(
                    // Profiles and relay lists of everyone on this relay: not the reader's posts.
                    PoolFixture.stream("profiles", url, Filter(kinds = listOf(0, 10002))),
                    PoolFixture.stream("notes", url, Filter(kinds = listOf(1, 6))),
                    PoolFixture.stream("aliceProfile", url, Filter(kinds = listOf(0), authors = listOf(alice))),
                )
            val bands = SyncBands(null)
            val scope = CoroutineScope(SupervisorJob())
            val pool =
                try {
                    PoolFixture(scope, streams, PoolFixture.holding(emptyList()), bands).pool().also { pool ->
                        pool.start()
                        // The roster is built on the pool's own coroutine: ask only once every stream is on it.
                        withTimeout(10_000) {
                            while (pool.primeUnits().size < streams.size) delay(20)
                        }
                    }
                } finally {
                    scope.cancel()
                }
            val coverage = AuthorCoverage(bands, pool::primeUnitsFor, here = OurRelay.NONE)
            val onTheirRelay = mapOf("relay" to listOf(url.url))

            val posts = coverage.answer(alice, onTheirRelay)
            assertEquals(listOf("notes"), rows(posts).map { it["stream"]!!.jsonPrimitive.content }, "kind 1 by default: $posts")

            val profiles = coverage.answer(alice, onTheirRelay + ("kind" to listOf("0")))
            assertEquals(
                setOf("profiles", "aliceProfile"),
                rows(profiles).map { it["stream"]!!.jsonPrimitive.content }.toSet(),
                "the kinds asked for pick the streams: $profiles",
            )

            // A stream reading only profiles does not make an author's posts followed.
            val unbound = coverage.answer(carol, emptyMap())
            assertFalse(unbound["followed"]!!.jsonPrimitive.boolean)
            assertFalse(coverage.answer(alice, emptyMap())["followed"]!!.jsonPrimitive.boolean, "bound only by a profile stream: $posts")
        }

    @Test
    fun `a row says how far the walk got, never why a relay refused us`() {
        val unit =
            RelayStatusReport.PrimeUnit(
                relay = "wss://refusing.example/",
                stream = "content",
                coverageKeys = listOf("content"),
                askKeys = setOf("""{"authors":["$alice"],"kinds":[1]}"""),
                visiting = false,
                live = false,
                kindCap = 3,
                watched = false,
                abortReason = "refused",
                abortSaid = "blocked: internal policy note",
                abortAtSec = now() - 60,
            )
        val coverage = AuthorCoverage(bands = { null }, units = { _, _, _ -> listOf(unit) })

        val row = rows(coverage.answer(alice, emptyMap())).single()
        assertEquals(RelayStatusReport.REFUSED, row["syncStatus"]!!.jsonPrimitive.content)
        for (member in listOf("relaySaid", "refusedFor", "refusedAgoSec", "kindCap", "unwatched", "fault", "asks", "behindSec", "coveredTo")) {
            assertNull(row[member], "the public row carries $member: $row")
        }
    }

    @Test
    fun `this relay named as an author's own reads complete, since what they write here is already here`() {
        val here = RelayUrlNormalizer.normalize("wss://this.relay.example")
        val alias = RelayUrlNormalizer.normalize("wss://alias.relay.example")
        val coverage = AuthorCoverage(bands = { null }, units = { _, _, _ -> emptyList() }, here = OurRelay(setOf(here, alias)))

        val onlyHere = coverage.answer(alice, mapOf("relay" to listOf("wss://this.relay.example/")))
        assertTrue(onlyHere["followed"]!!.jsonPrimitive.boolean, "an author who writes only here is followed: $onlyHere")
        val row = rows(onlyHere).single()
        assertEquals(here.url, row["relay"]!!.jsonPrimitive.content)
        assertEquals(AuthorCoverage.HERE_STREAM, row["stream"]!!.jsonPrimitive.content)
        assertEquals(RelayStatusReport.COMPLETE, row["syncStatus"]!!.jsonPrimitive.content)
        assertTrue(onlyHere["unread"]!!.jsonArray.isEmpty(), "this relay is never unread: $onlyHere")

        val elsewhere = "wss://unread.example/"
        val both = coverage.answer(bob, mapOf("relay" to listOf(here.url, elsewhere)))
        assertEquals(listOf(here.url), rows(both).map { it["relay"]!!.jsonPrimitive.content })
        assertEquals(listOf(elsewhere), both["unread"]!!.jsonArray.map { it.jsonPrimitive.content }, "another relay nothing reads is still named")

        val viaAlias = coverage.answer(carol, mapOf("relay" to listOf(alias.url)))
        assertEquals(listOf(alias.url), rows(viaAlias).map { it["relay"]!!.jsonPrimitive.content }, "a domain pointed here is here too: $viaAlias")
        assertTrue(viaAlias["unread"]!!.jsonArray.isEmpty())

        val notNamed = coverage.answer(carol, mapOf("relay" to listOf(elsewhere)))
        assertFalse(notNamed["followed"]!!.jsonPrimitive.boolean, "this relay speaks only for authors who name it: $notNamed")
        assertTrue(rows(notNamed).isEmpty())
    }

    /** A stream still bound to this relay's url (a static `urls`, a roster from before the alias) is not a second row. */
    @Test
    fun `a walk's own row for this relay gives way to the one that reads complete`() {
        val here = RelayUrlNormalizer.normalize("wss://this.relay.example")
        val unit =
            RelayStatusReport.PrimeUnit(
                relay = here.url,
                stream = "content",
                coverageKeys = listOf("content"),
                askKeys = setOf("""{"authors":["$alice"],"kinds":[1]}"""),
                visiting = false,
                live = false,
                kindCap = 3,
                watched = false,
            )
        val coverage = AuthorCoverage(bands = { null }, units = { _, _, _ -> listOf(unit) }, here = OurRelay(setOf(here)))

        val doc = coverage.answer(alice, mapOf("relay" to listOf(here.url)))
        val row = rows(doc).single()
        assertEquals(AuthorCoverage.HERE_STREAM, row["stream"]!!.jsonPrimitive.content, "one row for this relay, and it is the store's: $doc")
        assertEquals(RelayStatusReport.COMPLETE, row["syncStatus"]!!.jsonPrimitive.content)
    }

    @Test
    fun `an answer is served again from the cache until it expires, per kind set`() {
        var now = 1_000L
        var asked = 0
        val coverage =
            AuthorCoverage(
                bands = { null },
                units = { _, _, kinds ->
                    asked++
                    assertEquals(setOf(1), kinds, "kind 1 unless the request names others")
                    emptyList()
                },
                clock = { now },
            )
        coverage.answer(alice, emptyMap())
        coverage.answer(alice, mapOf("kind" to listOf("1", "x")))
        assertEquals(1, asked, "the same author and kinds is the cached answer")
        now += AuthorCoverage.CACHE_SECONDS
        coverage.answer(alice, emptyMap())
        assertEquals(2, asked, "an expired answer is computed again")
    }
}
