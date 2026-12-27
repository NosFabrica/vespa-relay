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

import com.nosfabrica.vespa.eventstore.NostrSemanticsStore
import com.nosfabrica.vespa.eventstore.engine.memory.InMemoryEventIndex
import com.nosfabrica.vespa.relay.ingest.StoreWriter
import com.nosfabrica.vespa.relay.store.StoreCalls
import com.nosfabrica.vespa.relay.util.nowSeconds
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.crypto.KeyPair
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import com.vitorpamplona.quartz.nip01Core.signers.EventTemplate
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerInternal
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import com.vitorpamplona.quartz.nip66RelayMonitor.discovery.RelayDiscoveryEvent
import com.vitorpamplona.quartz.nip66RelayMonitor.reachability.RelayReachabilityStore
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import java.io.ByteArrayOutputStream
import java.io.PrintStream
import java.util.Locale
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * The kind-30166 record is addressable on the relay url, so the monitor and the
 * fold write the same slot; every edit must keep the other writer's tags.
 */
class RelayVerdictRecordTest {
    private val self = RelayUrlNormalizer.normalize("ws://localhost:7777")
    private val alias = RelayUrlNormalizer.normalize("wss://nos.lol/cipher-zulu")
    private val canonical = RelayUrlNormalizer.normalize("wss://nos.lol")
    private val signer = NostrSignerInternal(KeyPair())

    private fun newStore() = NostrSemanticsStore(InMemoryEventIndex(), relay = self)

    private suspend fun recordFor(
        store: NostrSemanticsStore,
        url: String,
    ): Event? =
        store
            .query<Event>(
                Filter(kinds = listOf(RelayDiscoveryEvent.KIND), authors = listOf(signer.pubKey), tags = mapOf("d" to listOf(url))),
            ).maxByOrNull { it.createdAt }

    private fun tagNames(event: Event?): Set<String> =
        event
            ?.tags
            ?.mapNotNull { it.firstOrNull() }
            ?.toSet()
            .orEmpty()

    @Test
    fun `the fold's verdict survives the monitor's next dial`() =
        runBlocking {
            val store = newStore()
            val record = RelayVerdictRecord(store, signer)
            val monitor = RelayReachabilityStore(store, signer)

            record.publish(alias, canonical, sampled = 500, shared = 498)
            // The passive path, run every time a connection opens: it rewrites the same address.
            monitor.recordProbed(mapOf(alias to 120L), emptySet(), nowSeconds() + 1)

            val after = tagNames(recordFor(store, alias.url))
            assertTrue(
                VerdictCodec.SAME_AS_TAG in after,
                "the monitor erased the fold's verdict: left $after",
            )
            assertTrue("rtt-open" in after, "the monitor recorded nothing: left $after")
        }

    @Test
    fun `a relay's own words cannot keep its grade off the record`() =
        runBlocking {
            // The store refuses an event holding any of these, and the grade before it would stand.
            val store = newStore()
            val record = RelayVerdictRecord(store, signer)
            record.publishFitness(canonical, Verdict.PRIME.value, "answered", pageable = null, nip77 = null)

            val words = "members\u0000only \uD83D\uDE00 \uD83D\uFFFE"
            record.publishFitness(canonical, Verdict.RESTRICTED.value, words, pageable = null, nip77 = null, facts = RelayFacts(software = "a\u0008b"))

            val held = record.load(listOf(canonical)).fitness[canonical]
            assertEquals(Verdict.RESTRICTED.value to "membersonly \uD83D\uDE00 ", held?.value to held?.evidence)
        }

    @Test
    fun `a cleared url reads back as cleared, not as a fold onto itself`() =
        runBlocking {
            // A self-fold in `aliases` would have the fan-out resolve the url to itself.
            val store = newStore()
            val record = RelayVerdictRecord(store, signer)

            record.publishDistinct(alias, sampled = 500, comparedAgainst = "3 compared peer(s)", bestShared = 2)

            val held = record.load(listOf(alias))
            assertEquals(setOf(alias), held.distinct)
            assertTrue(held.aliases.isEmpty(), "a cleared url was read back as an alias: ${held.aliases}")
        }

    @Test
    fun `the two forms are told apart after normalisation, not by string`() =
        runBlocking {
            // Compared as strings, `wss://nos.lol` cleared reads as a fold onto `wss://nos.lol/`.
            val store = newStore()
            val record = RelayVerdictRecord(store, signer)
            val unslashed = RelayUrlNormalizer.normalize("wss://nos.lol")

            record.publishDistinct(unslashed, sampled = 500, comparedAgainst = "2 compared peer(s)", bestShared = 0)

            assertEquals(setOf(canonical), record.load(listOf(canonical)).distinct)
        }

    @Test
    fun `clearing a url replaces an earlier fold on the same address`() =
        runBlocking {
            // One owned tag name, so the newer verdict replaces the older rather than contradicting it.
            val store = newStore()
            val record = RelayVerdictRecord(store, signer)

            record.publish(alias, canonical, sampled = 500, shared = 498)
            record.publishDistinct(alias, sampled = 500, comparedAgainst = "1 compared peer(s)", bestShared = 3)

            val held = record.load(listOf(alias))
            assertEquals(setOf(alias), held.distinct)
            assertTrue(held.aliases.isEmpty(), "the stale fold outlived the verdict that replaced it")
            assertEquals(1, recordFor(store, alias.url)?.tags?.count { it.firstOrNull() == VerdictCodec.SAME_AS_TAG })
        }

    @Test
    fun `a cleared verdict carries the evidence it rests on`() =
        runBlocking {
            val store = newStore()
            val record = RelayVerdictRecord(store, signer)

            record.publishDistinct(alias, sampled = 500, comparedAgainst = "19 compared peer(s)", bestShared = 2)

            assertEquals(
                "500 newest events, best 2 shared with 19 compared peer(s)",
                recordFor(store, alias.url)?.tags?.first { it.firstOrNull() == VerdictCodec.SAME_AS_TAG }?.get(2),
            )
        }

    @Test
    fun `a monitor observation survives the fold's verdict`() =
        runBlocking {
            val store = newStore()
            val record = RelayVerdictRecord(store, signer)
            val monitor = RelayReachabilityStore(store, signer)

            monitor.recordProbed(mapOf(alias to 120L), emptySet(), 1_700_000_000L)
            val before = tagNames(recordFor(store, alias.url))
            record.publish(alias, canonical, sampled = 500, shared = 498)

            val after = tagNames(recordFor(store, alias.url))
            assertTrue(
                after.containsAll(before - VerdictCodec.SAME_AS_TAG),
                "publishing the verdict dropped the monitor's tags: had $before, left $after",
            )
            assertTrue(VerdictCodec.SAME_AS_TAG in after)
        }

    @Test
    fun `re-probing replaces the verdict rather than appending a second one`() =
        runBlocking {
            val store = newStore()
            val record = RelayVerdictRecord(store, signer)

            record.publish(alias, canonical, sampled = 500, shared = 498)
            record.publish(alias, canonical, sampled = 500, shared = 500)

            val held = recordFor(store, alias.url)
            assertEquals(1, held?.tags?.count { it.firstOrNull() == VerdictCodec.SAME_AS_TAG })
            assertEquals(
                "500 newest events, 500 shared with ${canonical.url}",
                held?.tags?.first { it.firstOrNull() == VerdictCodec.SAME_AS_TAG }?.get(2),
            )
        }

    @Test
    fun `an edit lands even when the record it replaces is newer than the clock`() =
        runBlocking {
            val store = newStore()
            val record = RelayVerdictRecord(store, signer)
            val monitor = RelayReachabilityStore(store, signer)
            // A record stamped in the future: a peer's clock, or two writers inside one second.
            monitor.recordProbed(mapOf(alias to 99L), emptySet(), nowSeconds() + 3_600)

            val written = record.publish(alias, canonical, sampled = 500, shared = 500)

            assertTrue(written != null, "the edit was silently lost to replaceable-event ordering")
            assertTrue(VerdictCodec.SAME_AS_TAG in tagNames(recordFor(store, alias.url)))
        }

    @Test
    fun `an edit keeps tags it does not own, whoever wrote them`() =
        runBlocking {
            val store = newStore()
            val record = RelayVerdictRecord(store, signer)
            val monitor = RelayReachabilityStore(store, signer)
            monitor.recordProbed(mapOf(alias to 120L), emptySet(), nowSeconds())
            val theirs = tagNames(recordFor(store, alias.url)) - "d"

            record.publish(alias, canonical, sampled = 500, shared = 500)
            record.publish(alias, canonical, sampled = 500, shared = 499)

            val after = tagNames(recordFor(store, alias.url))
            assertTrue(after.containsAll(theirs), "an edit dropped $theirs, leaving $after")
        }

    @Test
    fun `the fitness writer owns its own label namespace and nobody else's`() =
        runBlocking {
            // `l` is shared ground, so ownership is a predicate over the namespace, not the tag name.
            val store = newStore()
            val record = RelayVerdictRecord(store, signer)
            store.insert(
                signer.sign(
                    EventTemplate(
                        nowSeconds(),
                        30166,
                        arrayOf(
                            arrayOf("d", alias.url),
                            arrayOf("l", "CA", "countryCode"),
                            arrayOf("L", "countryCode"),
                            arrayOf("l", "prime", VerdictCodec.FITNESS_NAMESPACE, "an older pass", nowSeconds().toString(), "1"),
                        ),
                        "",
                    ),
                ),
            )
            record.publishFitness(alias, "dead", "no TCP answer", pageable = null, nip77 = null)

            val tags = recordFor(store, alias.url)!!.tags
            val labels = tags.filter { it[0] == "l" }.map { it[1] to it.getOrNull(2) }
            assertEquals(
                setOf("CA" to "countryCode", "dead" to VerdictCodec.FITNESS_NAMESPACE),
                labels.toSet(),
                "our grade was replaced; the country label was not touched",
            )
            assertEquals(
                setOf("countryCode", VerdictCodec.FITNESS_NAMESPACE),
                tags.filter { it[0] == "L" }.map { it[1] }.toSet(),
                "and both namespaces are still declared — ours re-stated, theirs carried",
            )
        }

    /**
     * NIP-01 indexes single-letter tags only, so the `nip77` tag can never be a `#` filter and a
     * stream could not select on what the monitor measured — leaving it the relay's own NIP-11
     * claim, which is the thing the monitor exists to not believe.
     */
    @Test
    fun `the measured NIP-77 verdict is written as an indexable label a stream can select on`(): Unit =
        runBlocking {
            val store = newStore()
            val record = RelayVerdictRecord(store, signer)
            record.publishFitness(canonical, "prime", "answered", pageable = null, nip77 = Fact(true, "answered a NEG-OPEN"))
            record.publishFitness(alias, "prime", "answered", pageable = null, nip77 = Fact(false, "declined the NEG-OPEN"))
            record.publishFitness(self, "prime", "answered", pageable = null, nip77 = null)

            suspend fun labelIn(url: NormalizedRelayUrl) =
                recordFor(store, url.url)
                    ?.tags
                    ?.firstOrNull { it[0] == "l" && it.getOrNull(2) == VerdictCodec.NEGENTROPY_NAMESPACE }

            assertEquals(VerdictCodec.SPEAKS_NEGENTROPY, labelIn(canonical)?.get(1))
            assertEquals(VerdictCodec.REFUSES_NEGENTROPY, labelIn(alias)?.get(1))
            assertNull(labelIn(self), "a relay the probe never got an answer from is not a no")

            // The grade keeps its own namespace: `#l` on one must not select the other.
            assertEquals(
                VerdictCodec.FITNESS_NAMESPACE,
                recordFor(store, canonical.url)!!.tags.first { it[0] == "l" && it.getOrNull(1) == "prime" }[2],
            )
            assertTrue(
                recordFor(store, canonical.url)!!.tags.any { it[0] == "L" && it[1] == VerdictCodec.NEGENTROPY_NAMESPACE },
                "a label whose namespace is never declared is not a NIP-32 label",
            )
        }

    /**
     * The verdict flips far more often than the grade does. A label the writer does not own
     * rides through every later edit, so `#l` would go on selecting a relay the monitor has
     * since measured as declining — silently, and for as long as the record lives.
     */
    @Test
    fun `a changed negentropy verdict replaces the old label rather than joining it`(): Unit =
        runBlocking {
            val store = newStore()
            val record = RelayVerdictRecord(store, signer)
            record.publishFitness(alias, "prime", "answered", pageable = null, nip77 = Fact(true, "answered a NEG-OPEN"))
            record.publishFitness(alias, "prime", "answered", pageable = null, nip77 = Fact(false, "declined the NEG-OPEN"))

            val labels = recordFor(store, alias.url)!!.tags.filter { it[0] == "l" && it.getOrNull(2) == VerdictCodec.NEGENTROPY_NAMESPACE }
            assertEquals(listOf(VerdictCodec.REFUSES_NEGENTROPY), labels.map { it[1] }, "the stale verdict is still selectable")
            assertEquals(
                1,
                recordFor(store, alias.url)!!.tags.count { it[0] == "L" && it[1] == VerdictCodec.NEGENTROPY_NAMESPACE },
                "the namespace declaration was added a second time",
            )
        }

    @Test
    fun `the NIP-77 measurement reads back, and an unmeasured relay is not a no`(): Unit =
        runBlocking {
            val store = newStore()
            val record = RelayVerdictRecord(store, signer)
            record.publishFitness(canonical, "prime", "answered", pageable = null, nip77 = Fact(true, "answered a NEG-OPEN"))
            record.publishFitness(alias, "prime", "answered", pageable = null, nip77 = Fact(false, "no NEG-OPEN"))
            record.publishFitness(self, "prime", "answered", pageable = null, nip77 = null)

            val read = record.load(listOf(canonical, alias, self)).speaksNegentropy
            assertEquals(true, read[canonical])
            assertEquals(false, read[alias], "a measured refusal is a verdict, and the audit must not be attempted")
            assertEquals(null, read[self], "unmeasured is not a verdict — the ask tries and finds out")
        }

    @Test
    fun `a label carrying no namespace is dropped rather than carried forever`() =
        runBlocking {
            // Nobody can attribute it, so there is no writer it could be taken from.
            val store = newStore()
            val record = RelayVerdictRecord(store, signer)
            store.insert(
                signer.sign(
                    EventTemplate(
                        nowSeconds(),
                        30166,
                        arrayOf(arrayOf("d", alias.url), arrayOf("l", "orphan"), arrayOf("L"), arrayOf("l", "CA", "countryCode")),
                        "",
                    ),
                ),
            )
            record.publishFitness(alias, "prime", "answered", pageable = null, nip77 = null)

            val tags = recordFor(store, alias.url)!!.tags
            assertTrue(tags.none { it[0] == "l" && it.size < 3 }, "a namespace-less label survived: ${tags.map { it.toList() }}")
            assertTrue(tags.none { it[0] == "L" && it.size < 2 })
            assertTrue(tags.any { it[0] == "l" && it.getOrNull(2) == "countryCode" }, "and the attributable one is untouched")
        }

    @Test
    fun `the measured facts are replaced on every pass, not accumulated`() =
        runBlocking {
            // Carried forward, a stale `rtt-open` draws as a current reading of a socket nobody has opened.
            val store = newStore()
            val record = RelayVerdictRecord(store, signer)
            record.publishFitness(
                alias,
                "prime",
                "answered",
                pageable = null,
                nip77 = null,
                facts = RelayFacts(network = "clearnet", rttOpenMs = 40, software = "strfry", version = "1.0.3"),
            )
            assertEquals("40", recordFor(store, alias.url)!!.tags.single { it[0] == "rtt-open" }[1])

            // A pass that learned nothing clears them rather than leaving the old reading beside a new verdict.
            record.publishFitness(alias, "dead", "no TCP answer", pageable = null, nip77 = null)
            val names = tagNames(recordFor(store, alias.url))
            for (gone in listOf("rtt-open", "s", "n")) {
                assertTrue(gone !in names, "`$gone` outlived the dial that measured it: $names")
            }
        }

    @Test
    fun `the grade carries its clock and rules one place right of the fold's`() =
        runBlocking {
            // NIP-32 spends index 2 on the namespace, so the house shape sits at 3/4/5 here and 2/3/4 on `same-as`.
            val store = newStore()
            RelayVerdictRecord(store, signer)
                .publishFitness(alias, "prime", "answered 20 events", pageable = null, nip77 = null)

            val grade = recordFor(store, alias.url)!!.tags.single { it[0] == "l" }
            assertEquals("prime", grade[1])
            assertEquals(VerdictCodec.FITNESS_NAMESPACE, grade[VerdictCodec.LABEL_NAMESPACE_INDEX])
            assertEquals("answered 20 events", grade[3])
            assertTrue(grade[VerdictCodec.LABEL_MEASURED_AT_INDEX].toLong() > 0)
            assertEquals(VerdictCodec.FITNESS_EPOCH, grade[VerdictCodec.LABEL_EPOCH_INDEX])
        }

    @Test
    fun `the verdict is readable back as an alias`() =
        runBlocking {
            val store = newStore()
            val record = RelayVerdictRecord(store, signer)
            record.publish(alias, canonical, sampled = 500, shared = 498)

            assertEquals(mapOf(alias to canonical), record.load(listOf(alias)).aliases)
        }

    @Test
    fun `a verdict still reads as CURRENT after the other writers have edited the record`() =
        runBlocking {
            // Other writers copy the tag forward, so this asserts what `load` decides, not what tags exist.
            val store = newStore()
            val record = RelayVerdictRecord(store, signer)
            val monitor = RelayReachabilityStore(store, signer)

            record.publish(alias, canonical, sampled = 500, shared = 498)
            monitor.recordProbed(mapOf(alias to 120L), emptySet(), nowSeconds() + 1)
            // An edit of ours that owns the other tag, which carries this one forward the same way.
            record.publishConsistency(alias, consistent = true, first = 500, second = 500, shared = 500, score = 1.0, anchorDays = 7)

            val held = record.load(listOf(alias))
            assertEquals(
                mapOf(alias to canonical),
                held.aliases,
                "the verdict survived as a tag but stopped reading as current — its clock or its rules version was dropped",
            )
            assertEquals(setOf(alias), held.consistent, "the stability verdict did not survive its own round trip")
        }

    @Test
    fun `a verdict measured under superseded rules is no verdict at all`() =
        runBlocking {
            // Fresh measured-at, so only the epoch can make it stale.
            val store = newStore()
            store.insert(
                signer.sign(
                    RelayDiscoveryEvent.build(alias, "", nowSeconds()) {
                        add(
                            arrayOf(
                                VerdictCodec.SAME_AS_TAG,
                                canonical.url,
                                "500 newest events, 498 shared with ${canonical.url}",
                                nowSeconds().toString(),
                                "1",
                            ),
                        )
                    },
                ),
            )

            val held = RelayVerdictRecord(store, signer).load(listOf(alias))
            assertTrue(
                held.aliases.isEmpty() && held.distinct.isEmpty(),
                "a verdict from superseded rules was still being acted on: ${held.aliases}${held.distinct}",
            )
        }

    @Test
    fun `a record whose every verdict has aged out still says the url is ours to cover`() =
        runBlocking {
            // `measured` is freshness and `recorded` is membership, and an epoch bump empties the
            // first for a pass or two without narrowing the second. A reader that conflated them
            // would call the whole corpus undrifted-then-drifted on every rules change.
            val store = newStore()
            store.insert(
                signer.sign(
                    RelayDiscoveryEvent.build(alias, "", nowSeconds()) {
                        add(
                            arrayOf(
                                VerdictCodec.SAME_AS_TAG,
                                canonical.url,
                                "500 newest events, 498 shared with ${canonical.url}",
                                nowSeconds().toString(),
                                "1",
                            ),
                        )
                    },
                ),
            )

            val held = RelayVerdictRecord(store, signer).load(listOf(alias))
            assertTrue(held.measured.isEmpty(), "a superseded verdict was still counted as current")
            assertEquals(setOf(alias), held.recorded, "the record exists, so the url is in this monitor's corpus")
        }

    @Test
    fun `a verdict written before the epoch existed is re-measured, not trusted forever`() =
        runBlocking {
            // The event's clock is rewritten on every connect, so a fallback to it would never age out.
            val store = newStore()
            store.insert(
                signer.sign(
                    RelayDiscoveryEvent.build(alias, "", nowSeconds()) {
                        add(arrayOf(VerdictCodec.SAME_AS_TAG, canonical.url, "old-style, no timestamp"))
                    },
                ),
            )

            val held = RelayVerdictRecord(store, signer).load(listOf(alias))
            assertTrue(held.aliases.isEmpty(), "a pre-epoch verdict on a freshly rewritten record read as current")
        }

    @Test
    fun `what this build publishes reads back as current`() =
        runBlocking {
            // A constant bumped on the writer's side only would re-probe the whole fan-out every pass.
            val store = newStore()
            val record = RelayVerdictRecord(store, signer)
            record.publish(alias, canonical, sampled = 500, shared = 498)
            record.publishConsistency(canonical, consistent = true, first = 500, second = 500, shared = 500, score = 1.0, anchorDays = 7)

            assertEquals(mapOf(alias to canonical), record.load(listOf(alias)).aliases)
            assertEquals(setOf(canonical), record.load(listOf(canonical)).consistent)
        }

    /** [publish] run against a scratch store, then re-signed into [store] at [createdAt], so two signers' records can be ordered. */
    private suspend fun recordAt(
        store: NostrSemanticsStore,
        by: NostrSignerInternal,
        createdAt: Long,
        publish: suspend RelayVerdictRecord.() -> Event?,
    ) {
        val written = RelayVerdictRecord(newStore(), by).publish()!!
        store.insert(by.sign<Event>(EventTemplate(createdAt, written.kind, written.tags, written.content)))
    }

    @Test
    fun `with several signers the newest record speaks for a url, whole`() =
        runBlocking {
            val other = NostrSignerInternal(KeyPair())
            val both = listOf(signer.pubKey, other.pubKey)
            val now = nowSeconds()

            val foldNewer = newStore()
            recordAt(foldNewer, other, now - 100) { publishDistinct(alias, 500, canonical.url, 3) }
            recordAt(foldNewer, signer, now) { publish(alias, canonical, 500, 500) }
            val read = RelayVerdictRecord(foldNewer, signer = null, readFrom = both).load(listOf(alias))
            assertEquals(mapOf(alias to canonical), read.aliases)
            assertTrue(alias !in read.distinct, "two monitors' answers mixed on one url")

            val distinctNewer = newStore()
            recordAt(distinctNewer, signer, now - 100) { publish(alias, canonical, 500, 500) }
            recordAt(distinctNewer, other, now) { publishDistinct(alias, 500, canonical.url, 3) }
            val reread = RelayVerdictRecord(distinctNewer, signer = null, readFrom = both).loadAll()
            assertEquals(emptyMap(), reread.aliases)
            assertEquals(setOf(alias), reread.distinct)
        }

    @Test
    fun `a reader follows the signers it names and nobody else`() =
        runBlocking {
            val store = newStore()
            val other = NostrSignerInternal(KeyPair())
            RelayVerdictRecord(store, other).publish(alias, canonical, 500, 500)

            assertEquals(mapOf(alias to canonical), RelayVerdictRecord(store, signer = null, readFrom = listOf(other.pubKey)).load(listOf(alias)).aliases)
            assertEquals(emptyMap(), RelayVerdictRecord(store, signer).load(listOf(alias)).aliases, "our own reader took another monitor's fold")
            assertEquals(emptyMap(), RelayVerdictRecord(store, signer = null, readFrom = emptyList()).load(listOf(alias)).aliases)
        }

    /** A store that cannot answer a query; writes never get that far. */
    private class UnreadableStore(
        inner: IEventStore,
    ) : IEventStore by inner {
        override suspend fun <T : Event> query(filter: Filter): List<T> = throw IllegalStateException("query refused")
    }

    @Test
    fun `a failed edit names its url and the stage it failed at`() =
        runBlocking {
            val record = RelayVerdictRecord(UnreadableStore(newStore()), signer)
            val captured = ByteArrayOutputStream()
            val realErr = System.err
            System.setErr(PrintStream(captured, true))
            val written =
                try {
                    record.publishFitness(alias, "prime", "answered", pageable = null, nip77 = null)
                } finally {
                    System.setErr(realErr)
                }
            assertNull(written)
            val err = captured.toString()
            assertTrue(alias.url in err && "FAILED at read" in err, "a failed edit was silent: $err")
        }

    @Test
    fun `every store call an edit makes is booked, the record read included`() =
        runBlocking {
            val calls = StoreCalls("router")
            withContext(calls) {
                RelayVerdictRecord(newStore(), signer).publishFitness(alias, "prime", "answered", pageable = null, nip77 = null)
            }
            val publish = calls.snapshot().callers.single { it.caller == StoreCalls.CALLER_MONITOR_PUBLISH }
            assertEquals(2L, publish.issued, "a read the store hangs on must show under `store` like the insert does")
        }

    /** A store whose queries never answer; writes never get that far. */
    private class SilentStore(
        inner: IEventStore,
    ) : IEventStore by inner {
        override suspend fun <T : Event> query(filter: Filter): List<T> = awaitCancellation()
    }

    @Test
    fun `a verdict read the store never answers fails within its deadline`(): Unit =
        runBlocking {
            val record = RelayVerdictRecord(SilentStore(newStore()), signer, readDeadlineMs = 50)
            val urls = (0 until 1_200).map { RelayUrlNormalizer.normalize("wss://r$it.example") }

            // The assertion is each read ending at all, as a failure the passes already skip on.
            withTimeout(5_000) {
                assertFailsWith<RelayVerdictRecord.ReadTimeout> { record.load(urls) }
                assertFailsWith<RelayVerdictRecord.ReadTimeout> { record.loadAll() }
            }
        }

    /** Answers like [inner], counting the queries in flight at once. */
    private class CountingStore(
        private val inner: IEventStore,
    ) : IEventStore by inner {
        val inFlight = AtomicInteger()
        val most = AtomicInteger()

        override suspend fun <T : Event> query(filter: Filter): List<T> {
            most.accumulateAndGet(inFlight.incrementAndGet(), ::maxOf)
            try {
                delay(20)
                return inner.query(filter)
            } finally {
                inFlight.decrementAndGet()
            }
        }
    }

    @Test
    fun `a wide read asks several chunks at once and never more than its bound`() =
        runBlocking {
            val store = newStore()
            val urls = (0 until 10 * 500).map { RelayUrlNormalizer.normalize("wss://r$it.example") }
            RelayVerdictRecord(store, signer).publishDistinct(urls.last(), 500, "nothing", 0)
            val counting = CountingStore(store)

            val held = RelayVerdictRecord(counting, signer).load(urls)

            assertEquals(setOf(urls.last()), held.distinct, "a concurrent read must still take in every chunk")
            assertTrue(counting.most.get() in 2..4, "chunks in flight at once: ${counting.most.get()}")
        }

    @Test
    fun `a stability score reads the same whatever the box's locale`() =
        runBlocking {
            val store = newStore()
            val previous = Locale.getDefault()
            Locale.setDefault(Locale.GERMANY)
            try {
                RelayVerdictRecord(store, signer).publishConsistency(alias, consistent = true, first = 40, second = 40, shared = 20, score = 0.5, anchorDays = 7)
            } finally {
                Locale.setDefault(previous)
            }
            val evidence = recordFor(store, alias.url)?.tags?.single { it[0] == VerdictCodec.SELF_CONSISTENT_TAG }?.get(2)
            assertTrue(evidence?.endsWith("-> 0.500") == true, "a signed record must not carry a decimal comma: $evidence")
        }

    @Test
    fun `two overlapping edits of one url fail loudly, and another url is untouched`(): Unit =
        runBlocking {
            // Both would read the same record, and the later write would erase the earlier's tags.
            val store = newStore()
            val inserting = CompletableDeferred<Unit>()
            val proceed = CompletableDeferred<Unit>()
            val local = StoreWriter.local(store)
            val holding =
                object : StoreWriter by local {
                    override suspend fun insert(event: Event) {
                        if (event.tags.any { it[0] == "d" && it[1] == alias.url } && !proceed.isCompleted) {
                            inserting.complete(Unit)
                            proceed.await()
                        }
                        local.insert(event)
                    }
                }
            val record = RelayVerdictRecord(store, signer, writer = holding)

            val first = async { record.publishDistinct(alias, sampled = 500, comparedAgainst = "3 compared peer(s)", bestShared = 2) }
            withTimeout(10_000) { inserting.await() }
            // Bounded, so an overlap that is let through waits on the held insert and fails here instead of hanging.
            val overlapping = runCatching { withTimeoutOrNull(2_000) { record.publish(alias, canonical, sampled = 500, shared = 498) } }
            assertTrue(overlapping.exceptionOrNull() is IllegalStateException && overlapping.exceptionOrNull() !is CancellationException, "the overlap was let through: $overlapping")
            assertNotNull(record.publishDistinct(canonical, sampled = 500, comparedAgainst = "3 compared peer(s)", bestShared = 2), "another url is its own record")

            proceed.complete(Unit)
            assertNotNull(first.await(), "the edit under way still lands")
            assertNotNull(record.publish(alias, canonical, sampled = 500, shared = 498), "the url is free again once its edit ended")
            assertEquals(mapOf(alias to canonical), record.load(listOf(alias)).aliases)
        }

    /** A store that refuses every query, counting them. */
    private class RefusingStore(
        inner: IEventStore,
    ) : IEventStore by inner {
        val queries = AtomicInteger()

        override suspend fun <T : Event> query(filter: Filter): List<T> {
            queries.incrementAndGet()
            error("the store cannot answer")
        }
    }

    @Test
    fun `one job's reads stop asking a store once it failed, and fail at once`(): Unit =
        runBlocking {
            val store = RefusingStore(newStore())
            val held = RelayVerdictRecord(store, signer).held()

            assertTrue(runCatching { held.load(listOf(alias)) }.isFailure, "a refused read answered anyway")
            val asked = store.queries.get()
            val again = runCatching { held.load(listOf(canonical)) }.exceptionOrNull()
            assertTrue(again is RelayVerdictRecord.StoreUnread, "the job's next read did not fail with the first failure: $again")
            assertEquals(asked, store.queries.get(), "the job asked a store that already failed it again")
            assertTrue(RelayVerdictRecord(store, signer).held().runCatching { load(listOf(canonical)) }.isFailure)
            assertTrue(store.queries.get() > asked, "a fresh job did not read the store afresh")
        }
}
