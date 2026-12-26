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

import com.nosfabrica.vespa.eventstore.NostrSemanticsStore
import com.nosfabrica.vespa.eventstore.engine.memory.InMemoryEventIndex
import com.nosfabrica.vespa.relay.config.RelayDiscoveryConfig
import com.nosfabrica.vespa.relay.config.RelayExcludes
import com.nosfabrica.vespa.relay.config.RelaySelect
import com.nosfabrica.vespa.relay.config.RelaySource
import com.nosfabrica.vespa.relay.ingest.StoreWriter
import com.nosfabrica.vespa.relay.peers.Fact
import com.nosfabrica.vespa.relay.peers.RelayDiscovery
import com.nosfabrica.vespa.relay.peers.RelayVerdictRecord
import com.nosfabrica.vespa.relay.peers.Verdict
import com.nosfabrica.vespa.relay.peers.VerdictCodec
import com.nosfabrica.vespa.relay.util.OurRelay
import com.nosfabrica.vespa.relay.util.nowSeconds
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.crypto.KeyPair
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import com.vitorpamplona.quartz.nip01Core.signers.EventTemplate
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerInternal
import kotlinx.coroutines.runBlocking
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** Verdict records as a relay source, read through [RelayDiscovery.discover] like any other. */
class SyncableRelaysTest {
    private val self = RelayUrlNormalizer.normalize("ws://localhost:7777")
    private val signer = NostrSignerInternal(KeyPair())
    private val stranger = NostrSignerInternal(KeyPair())

    private val good = RelayUrlNormalizer.normalize("wss://good.example")
    private val dead = RelayUrlNormalizer.normalize("wss://dead.example")
    private val stale = RelayUrlNormalizer.normalize("wss://stale.example")
    private val forged = RelayUrlNormalizer.normalize("wss://forged.example")

    private fun newStore() = NostrSemanticsStore(InMemoryEventIndex(), relay = self)

    /** The `d`-tag select the loader writes for a kind-30166 source. */
    private fun verdictSource(
        authors: List<String>,
        maxAgeSeconds: Long,
        verdict: String,
    ) = RelaySource(
        selects = listOf(RelaySelect(kind = 30166, tag = "d", urlIndex = 1)),
        filter =
            Filter(
                kinds = listOf(30166),
                authors = authors.takeIf { it.isNotEmpty() },
                tags = mapOf(VerdictCodec.LABEL_TAG to listOf(verdict)),
            ),
        maxAgeSeconds = maxAgeSeconds,
    )

    private suspend fun admitted(
        store: NostrSemanticsStore,
        authors: List<String> = emptyList(),
        maxAgeSeconds: Long = 3600,
        now: Long = nowSeconds(),
        verdict: String = "prime",
    ): List<NormalizedRelayUrl> =
        RelayDiscovery
            .discover(
                store,
                RelayDiscoveryConfig(
                    sources = listOf(verdictSource(authors, maxAgeSeconds, verdict)),
                    refreshSeconds = 3600,
                    exclude = RelayExcludes.NONE,
                ),
                now = now,
            ).map { it.url }

    @Test
    fun `admits exactly the fresh prime grades our monitor signed`() =
        runBlocking {
            val store = newStore()
            val record = RelayVerdictRecord(store, signer)
            record.publishFitness(good, "prime", "answered 20 events at a settled anchor", pageable = Fact(true, "all at or below"), nip77 = null)
            record.publishFitness(dead, "dead", "no TCP answer at the pre-probe", pageable = null, nip77 = null)
            // The authors filter is what keeps a stranger's records from steering our fan-out.
            RelayVerdictRecord(store, stranger).publishFitness(forged, "prime", "trust me", pageable = null, nip77 = null)

            assertEquals(listOf(good), admitted(store, authors = listOf(signer.pubKey)))
            assertEquals(
                setOf(good, forged),
                admitted(store).toSet(),
                "unscoped admits every monitor in the store — the operator's absent `authors`, honoured",
            )
        }

    @Test
    fun `freshness is the record's own clock`() =
        runBlocking {
            val store = newStore()
            RelayVerdictRecord(store, signer).publishFitness(stale, "prime", "was fine last week", pageable = null, nip77 = null)

            // A monitor republishes on every re-check, so `created_at` dates the check.
            assertEquals(listOf(stale), admitted(store, authors = listOf(signer.pubKey)))
            assertEquals(
                emptyList(),
                admitted(store, authors = listOf(signer.pubKey), now = nowSeconds() + 7200),
                "`maxAgeSeconds` becomes the `since` a config cannot write for itself",
            )
        }

    @Test
    fun `a refusal is not an admission`() =
        runBlocking {
            val store = newStore()
            val record = RelayVerdictRecord(store, signer)
            record.publishFitness(good, "prime", "answers and pages", pageable = null, nip77 = null)
            record.publishFitness(dead, "dead", "no TCP answer at the pre-probe", pageable = null, nip77 = null)

            assertEquals(listOf(good), admitted(store, authors = listOf(signer.pubKey)))
            assertEquals(listOf(dead), admitted(store, authors = listOf(signer.pubKey), verdict = "dead"))
        }

    @Test
    fun `a dead verdict is held out, and only a dead one`() =
        runBlocking {
            // Every other refusal was earned by answering, and holding those out would stop their re-measure.
            val store = newStore()
            val record = RelayVerdictRecord(store, signer)
            record.publishFitness(dead, "dead", "no TCP answer at the pre-probe", pageable = null, nip77 = null)
            record.publishFitness(good, "unpageable", "ignored `until`", pageable = Fact(false, "ignored"), nip77 = null)
            record.publishFitness(stale, "alias", "folds onto wss://good.example", pageable = null, nip77 = null)

            assertEquals(
                setOf(dead),
                RelayDiscovery.undialable(store, monitorAuthors = listOf(signer.pubKey), maxAgeSeconds = 3600),
            )
        }

    @Test
    fun `a stranger cannot hold a relay out`() =
        runBlocking {
            // Holding out unscoped is permanent, since a held-out url is never re-measured.
            val store = newStore()
            RelayVerdictRecord(store, stranger)
                .publishFitness(forged, "dead", "trust me", pageable = null, nip77 = null)

            assertEquals(
                emptySet(),
                RelayDiscovery.undialable(store, monitorAuthors = listOf(signer.pubKey), maxAgeSeconds = 3600),
            )
            assertEquals(
                emptySet(),
                RelayDiscovery.undialable(store, monitorAuthors = emptyList(), maxAgeSeconds = 3600),
                "no signer and no named monitors is no standing to call anything dead — never every author",
            )
        }

    @Test
    fun `a verdict from an older rules epoch is retracted, not filtered on read`() =
        runBlocking {
            // The claim is ours, so we withdraw it rather than have every reader filter on it.
            val store = newStore()
            val record = RelayVerdictRecord(store, signer)
            record.publishFitness(good, "prime", "current rules", pageable = null, nip77 = null)
            store.insert(
                signer.sign(
                    EventTemplate(
                        nowSeconds(),
                        30166,
                        arrayOf(
                            arrayOf("d", stale.url),
                            // NIP-32's shape: value, namespace, then evidence, measured-at, epoch.
                            arrayOf(
                                "l",
                                "prime",
                                VerdictCodec.FITNESS_NAMESPACE,
                                "measured under rules we have since changed",
                                nowSeconds().toString(),
                                "0",
                            ),
                        ),
                        "",
                    ),
                ),
            )
            assertEquals(
                setOf(good, stale),
                admitted(store, authors = listOf(signer.pubKey)).toSet(),
                "the read does not know an epoch exists — that is the point",
            )

            assertEquals(1, FitnessRetirement.retireStale(store, record, signer.pubKey).staleEpochs)
            assertEquals(
                listOf(good),
                admitted(store, authors = listOf(signer.pubKey)),
                "retracted at the source, the url reads as one nobody has measured",
            )
            assertEquals(0, FitnessRetirement.retireStale(store, record, signer.pubKey).staleEpochs)

            // The tag index answers on the value alone, so a foreign namespace reaches the query.
            store.insert(
                signer.sign(
                    EventTemplate(
                        nowSeconds(),
                        30166,
                        arrayOf(arrayOf("d", "wss://labelled.example/"), arrayOf("l", "prime", "somebody.else")),
                        "",
                    ),
                ),
            )
            assertEquals(0, FitnessRetirement.retireStale(store, record, signer.pubKey).staleEpochs)
        }

    /** A domain graded prime before it was pointed here: the grade keeps every reader of ours mirroring us. */
    @Test
    fun `a grade about a name this relay now answers at is retired at boot`() =
        runBlocking {
            val store = newStore()
            val record = RelayVerdictRecord(store, signer)
            val alias = RelayUrlNormalizer.normalize("wss://scores.alias.example")
            record.publishFitness(alias, "prime", "answered at a settled anchor", pageable = null, nip77 = null)
            record.publishFitness(good, "prime", "answered at a settled anchor", pageable = null, nip77 = null)

            val ourselves = OurRelay(setOf(RelayUrlNormalizer.normalize("wss://scores.alias.example/nip85")))
            assertEquals(1, FitnessRetirement.retireStale(store, record, signer.pubKey, ourselves = ourselves).aboutOurselves)
            assertEquals(listOf(good), admitted(store, authors = listOf(signer.pubKey)), "matched by host, the alias reads as unmeasured")
            assertEquals(0, FitnessRetirement.retireStale(store, record, signer.pubKey, ourselves = ourselves).aboutOurselves, "once")
        }

    @Test
    fun `retiring a verdict leaves every other writer's tags alone`() =
        runBlocking {
            val store = newStore()
            val record = RelayVerdictRecord(store, signer)
            store.insert(
                signer.sign(
                    EventTemplate(
                        nowSeconds(),
                        30166,
                        arrayOf(
                            arrayOf("d", good.url),
                            arrayOf("l", "prime", VerdictCodec.FITNESS_NAMESPACE, "old rules", nowSeconds().toString(), "0"),
                            // `l` is shared ground, so owning the tag name would delete a foreign label.
                            arrayOf("l", "CA", "countryCode"),
                            arrayOf("same-as", "wss://canonical.example", "fold evidence", nowSeconds().toString(), VerdictCodec.FOLD_EPOCH),
                        ),
                        "",
                    ),
                ),
            )
            FitnessRetirement.retireStale(store, record, signer.pubKey)

            val tags =
                store
                    .query<Event>(Filter(kinds = listOf(30166), authors = listOf(signer.pubKey)))
                    .single()
                    .tags
                    .map { it[0] }
            assertEquals(listOf("d", "l", "same-as"), tags, "our label left; the fold's tag and the foreign label stayed")
            val labels =
                store
                    .query<Event>(Filter(kinds = listOf(30166), authors = listOf(signer.pubKey)))
                    .single()
                    .tags
                    .filter { it[0] == "l" }
            assertEquals(listOf("CA"), labels.map { it[1] }, "the label that survived is the one under somebody else's namespace")
        }

    @Test
    fun `a grade still written on the s tag is retracted at boot`() =
        runBlocking {
            // `s` is the software field to every other NIP-66 reader.
            val store = newStore()
            val record = RelayVerdictRecord(store, signer)
            store.insert(
                signer.sign(
                    EventTemplate(
                        nowSeconds(),
                        30166,
                        arrayOf(
                            arrayOf("d", good.url),
                            // `syncable`, not `prime`: the fixture is what the old build signed.
                            arrayOf("s", "syncable", "answered at a settled anchor", nowSeconds().toString(), "1"),
                            arrayOf("same-as", "wss://canonical.example", "fold evidence", nowSeconds().toString(), VerdictCodec.FOLD_EPOCH),
                        ),
                        "",
                    ),
                ),
            )
            assertEquals(1, FitnessRetirement.retireStale(store, record, signer.pubKey).legacyGrades)

            val tags =
                store
                    .query<Event>(Filter(kinds = listOf(30166), authors = listOf(signer.pubKey)))
                    .single()
                    .tags
                    .map { it[0] }
            assertEquals(listOf("d", "same-as"), tags, "the stale grade left `s` free for the software string")
            assertEquals(
                emptyList(),
                admitted(store, authors = listOf(signer.pubKey)),
                "and the url reads as unmeasured, which is what gets it re-graded",
            )
            assertEquals(0, FitnessRetirement.retireStale(store, record, signer.pubKey).legacyGrades)
        }

    @Test
    fun `every word the old build could have signed is one the migration looks for`() =
        runBlocking {
            // `syncable` is the word that changed, so a query derived from today's `Verdict` cannot ask for it.
            assertTrue("syncable" in FitnessRetirement.LEGACY_GRADES, "the previous admitting grade must stay findable")
            for (verdict in Verdict.entries) {
                assertTrue(verdict.value in FitnessRetirement.LEGACY_GRADES, "`${verdict.value}` is spelled the same today and must still be swept")
            }

            val store = newStore()
            val record = RelayVerdictRecord(store, signer)
            for ((i, word) in FitnessRetirement.LEGACY_GRADES.withIndex()) {
                store.insert(
                    signer.sign(
                        EventTemplate(
                            nowSeconds(),
                            30166,
                            arrayOf(arrayOf("d", "wss://legacy$i.example/"), arrayOf("s", word, "old", nowSeconds().toString(), "1")),
                            "",
                        ),
                    ),
                )
            }
            assertEquals(
                FitnessRetirement.LEGACY_GRADES.size,
                FitnessRetirement.retireStale(store, record, signer.pubKey).legacyGrades,
                "a grade left on `s` is published as the relay's software until it is retracted",
            )
        }

    @Test
    fun `a relay genuinely running software we grade by is not mistaken for a legacy record`() =
        runBlocking {
            // The migration queries `s` for our vocabulary.
            val store = newStore()
            val record = RelayVerdictRecord(store, signer)
            store.insert(
                signer.sign(
                    EventTemplate(
                        nowSeconds(),
                        30166,
                        arrayOf(arrayOf("d", good.url), arrayOf("s", "git+https://github.com/hoytech/strfry.git")),
                        "",
                    ),
                ),
            )
            assertEquals(0, FitnessRetirement.retireStale(store, record, signer.pubKey).legacyGrades, "a repository url is not one of our grades")
            val tags = store.query<Event>(Filter(kinds = listOf(30166), authors = listOf(signer.pubKey))).single().tags
            assertEquals(listOf("d", "s"), tags.map { it[0] }, "the software string is left exactly where it is")
        }

    @Test
    fun `one boot walk retires a url both stale and legacy once, and counts what landed`(): Unit =
        runBlocking {
            val store = newStore()
            var inserts = 0
            var refuse = false
            val writer =
                object : StoreWriter by StoreWriter.local(store) {
                    override suspend fun insert(event: Event) {
                        inserts++
                        if (refuse) error("the relay refused it")
                        store.insert(event)
                    }
                }
            val record = RelayVerdictRecord(store, signer, writer = writer)
            store.insert(
                signer.sign(
                    EventTemplate(
                        nowSeconds(),
                        30166,
                        arrayOf(
                            arrayOf("d", good.url),
                            arrayOf("l", "prime", VerdictCodec.FITNESS_NAMESPACE, "old rules", nowSeconds().toString(), "0"),
                            arrayOf("s", "syncable", "answered", nowSeconds().toString(), "1"),
                        ),
                        "",
                    ),
                ),
            )

            refuse = true
            assertEquals(FitnessRetirement.Retired(0, 0), FitnessRetirement.retireStale(store, record, signer.pubKey), "a refused retirement was counted")
            refuse = false
            inserts = 0
            assertEquals(FitnessRetirement.Retired(1, 1), FitnessRetirement.retireStale(store, record, signer.pubKey))
            assertEquals(1, inserts, "a url found by both questions was written twice")
            val tags = store.query<Event>(Filter(kinds = listOf(30166), authors = listOf(signer.pubKey))).single().tags
            assertEquals(listOf("d"), tags.map { it[0] })
        }
}
