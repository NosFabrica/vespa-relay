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
import com.nosfabrica.vespa.relay.fold.RelayAliases
import com.nosfabrica.vespa.relay.peers.RelayVerdictRecord
import com.nosfabrica.vespa.relay.peers.Verdict
import com.nosfabrica.vespa.relay.peers.VerdictCodec
import com.nosfabrica.vespa.relay.progress.Processors
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.crypto.KeyPair
import com.vitorpamplona.quartz.nip01Core.relay.client.EmptyNostrClient
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.NegentropySyncException
import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.NegentropySyncException.Failure
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerInternal
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerSync
import com.vitorpamplona.quartz.nip66RelayMonitor.discovery.RelayDiscoveryEvent
import kotlinx.coroutines.runBlocking
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * Many relays answer only some shapes of ask, so one shape cannot grade them. Each fixture answers
 * the shapes the way a relay measured on 2026-10-15 did: events, an empty EOSE, a CLOSED, or silence.
 */
class ShapeLadderTest {
    private val signer = NostrSignerInternal(KeyPair())
    private val events = NostrSignerSync()
    private val url = RelayUrlNormalizer.normalize("wss://shaped.example/")

    /** How one shape is answered. */
    private sealed interface Answer {
        object Serves : Answer

        object Empty : Answer

        class Refuses(
            val words: String,
        ) : Answer

        object Silent : Answer

        /** NIP-42's refusal of our key, as quartz reports it after the AUTH. */
        object AuthRefused : Answer
    }

    /** Forty events of [kind]; a kinds ask is served only events of that kind. */
    private fun corpus(kind: Int): List<Event> = (0 until 40).map { events.sign(1_700_000_000L - it, kind, emptyArray(), "k$kind#$it") }

    private fun fetchFor(answers: (List<Int>?) -> Answer): suspend (NormalizedRelayUrl, Int, Long?, List<Int>?) -> AliasProbe.Page =
        { _, want, until, kinds ->
            when (val a = answers(kinds)) {
                Answer.Serves -> AliasProbe.Page(corpus(kinds?.first() ?: 1).filter { until == null || it.createdAt <= until }.take(want))
                Answer.Empty -> AliasProbe.Page(emptyList())
                is Answer.Refuses -> AliasProbe.Page(emptyList(), refusal = a.words)
                Answer.Silent -> AliasProbe.Page(null, reason = "cannot: timed out")
                Answer.AuthRefused -> AliasProbe.Page(emptyList(), authRefused = true)
            }
        }

    /** The fitness grade and its evidence after one pass over [url]. */
    private fun grade(answers: (List<Int>?) -> Answer): Pair<String?, String?> {
        val label = signed(fetchFor(answers)).firstOrNull { it.size > 3 && it[0] == "l" && it[2] == VerdictCodec.FITNESS_NAMESPACE }
        return label?.get(1) to label?.get(VerdictCodec.LABEL_EVIDENCE_INDEX)
    }

    /** Every tag signed about [url] after one pass over it. */
    private fun signed(
        fetch: suspend (NormalizedRelayUrl, Int, Long?, List<Int>?) -> AliasProbe.Page,
        reconcile: suspend () -> Unit = {},
    ): List<Array<String>> =
        runBlocking {
            val store = NostrSemanticsStore(InMemoryEventIndex(), relay = null)
            FitnessPass(
                record = RelayVerdictRecord(store, signer),
                probe = AliasProbe(fetch = fetch, target = 20, page = 20, fallbackPage = 10),
                client = EmptyNostrClient(),
                progress = Processors().of("fitness"),
                reconcile = { _, _ -> reconcile() },
            ).measure(RunKind.SWEEP, listOf(url))
            store
                .query<Event>(Filter(kinds = listOf(RelayDiscoveryEvent.KIND), authors = listOf(signer.pubKey)))
                .flatMap { it.tags.toList() }
        }

    /** The `nip77` fact signed about a relay that serves everything and whose NEG-OPEN ends in [failure]. */
    private fun nip77After(failure: Exception): Array<String>? = signed(fetchFor { Answer.Serves }) { throw failure }.firstOrNull { it[0] == VerdictCodec.NIP77_TAG }

    private fun negFailure(
        failure: Failure?,
        detail: String,
        reason: NegentropySyncException.Reason = NegentropySyncException.Reason.UNAVAILABLE,
        rounds: Int? = null,
    ) = NegentropySyncException(url, Filter(), reason, detail, failure = failure, rounds = rounds)

    @Test
    fun `a relay that refuses the bare filter and serves notes is graded on the notes`() {
        // haven, the wot relays, cyphernomad: CLOSED to a bare filter, every kinds filter served.
        val (grade, evidence) = grade { if (it == null) Answer.Refuses("blocked: filter must name kinds") else Answer.Serves }

        assertEquals(Verdict.PRIME.value, grade)
        assertTrue(evidence!!.contains("through kinds 1"), evidence)
    }

    @Test
    fun `an indexer is graded on the profiles it serves`() {
        // purplepag.es: refuses a bare filter, nothing for notes, serves kinds 0, 3 and 10002.
        val (grade, evidence) =
            grade {
                when (it) {
                    null -> Answer.Refuses("blocked: this relay only serves profiles and relay lists")
                    AliasProbe.FALLBACK_KINDS -> Answer.Empty
                    else -> Answer.Serves
                }
            }

        assertEquals(Verdict.PRIME.value, grade)
        assertTrue(evidence!!.contains("through kinds 0"), evidence)
    }

    @Test
    fun `a group relay is graded on its group metadata`() {
        // groups.hzrd149.com: every other shape refused for lacking an h, e or a tag.
        val (grade, evidence) =
            grade { if (it == RelayAliases.GROUP_METADATA_KINDS) Answer.Serves else Answer.Refuses("blocked: invalid query, must have 'h', 'e' or 'a' tag") }

        assertEquals(Verdict.PRIME.value, grade)
        assertTrue(evidence!!.contains("through kinds 39000"), evidence)
    }

    @Test
    fun `a group relay's complete list of groups is not judged as a walk`() {
        // groups.hzrd149.com serves its metadata whatever the `until`, which is a list, not a cursor ignored.
        val metadata = corpus(39000)
        val (grade, _) =
            runBlocking {
                val store = NostrSemanticsStore(InMemoryEventIndex(), relay = null)
                val fetch: suspend (NormalizedRelayUrl, Int, Long?, List<Int>?) -> AliasProbe.Page =
                    { _, want, _, kinds ->
                        if (kinds == RelayAliases.GROUP_METADATA_KINDS) AliasProbe.Page(metadata.take(want)) else AliasProbe.Page(emptyList(), refusal = "blocked: must have 'h' tag")
                    }
                FitnessPass(
                    record = RelayVerdictRecord(store, signer),
                    probe = AliasProbe(fetch = fetch, target = 20, page = 20, fallbackPage = 10),
                    client = EmptyNostrClient(),
                    progress = Processors().of("fitness"),
                    reconcile = { _, _ -> },
                ).measure(RunKind.SWEEP, listOf(url))
                store
                    .query<Event>(Filter(kinds = listOf(RelayDiscoveryEvent.KIND)))
                    .flatMap { it.tags.toList() }
                    .firstOrNull { it.size > 3 && it[0] == "l" && it[2] == VerdictCodec.FITNESS_NAMESPACE }
                    ?.let { it[1] to it[3] } ?: (null to null)
            }

        assertEquals(Verdict.PRIME.value, grade)
    }

    @Test
    fun `a relay that gates one shape behind our key is graded on the shapes it serves openly`() {
        // chorus.bonsai.com: "At least one matching event requires AUTH" to a bare filter, profiles served to anyone.
        val (grade, evidence) =
            grade {
                when (it) {
                    AliasProbe.PROFILE_KINDS, AliasProbe.RELAY_LIST_KINDS -> Answer.Serves
                    else -> Answer.AuthRefused
                }
            }

        assertEquals(Verdict.PRIME.value, grade)
        assertTrue(evidence!!.contains("through kinds 0"), evidence)
    }

    @Test
    fun `a relay gone silent after refusing our key is auth-refused without asking the rest`() {
        val asked = ArrayList<List<Int>?>()
        val (grade, _) =
            grade {
                asked += it
                if (it == null) Answer.AuthRefused else Answer.Silent
            }

        assertEquals(Verdict.AUTH_REFUSED.value, grade)
        assertEquals(2, asked.distinct().size, "asked a silent connection another shape: $asked")
    }

    @Test
    fun `a relay that refuses our key and serves nothing anywhere is auth-refused`() {
        val (grade, _) = grade { if (it == null) Answer.AuthRefused else Answer.Empty }

        assertEquals(Verdict.AUTH_REFUSED.value, grade)
    }

    @Test
    fun `a members-only relay that refuses every shape after our AUTH is auth-refused`() {
        // The flotilla and coracle spaces: AUTH accepted, every REQ still auth-required.
        val (grade, _) = grade { Answer.Refuses("auth-required: authentication is required for access") }

        assertEquals(Verdict.AUTH_REFUSED.value, grade)
    }

    @Test
    fun `a relay that refuses every shape for other reasons is restricted`() {
        val (grade, evidence) = grade { Answer.Refuses("blocked: only NWC requests are served here") }

        assertEquals(Verdict.RESTRICTED.value, grade)
        assertTrue(evidence!!.contains("only NWC requests"), evidence)
    }

    @Test
    fun `a relay that refuses every shape for a passing reason is not graded`() {
        for (words in listOf("rate-limited: slow down there chief", "ERROR: read bandwidth budget exhausted", "blocked: too many concurrent requests")) {
            assertNull(grade { Answer.Refuses(words) }.first, words)
        }
    }

    @Test
    fun `a kind refused under the error prefix is still a refusal`() {
        val (grade, _) = grade { Answer.Refuses("error: bad req: filter validation failed: kind not allowed: 1") }

        assertEquals(Verdict.RESTRICTED.value, grade)
    }

    @Test
    fun `an empty shape beside one refused for a passing reason is not graded`() {
        val (grade, _) = grade { if (it == null) Answer.Refuses("rate-limited: slow down") else Answer.Empty }

        assertNull(grade, "the shape it put off may be the one it serves")
    }

    @Test
    fun `an empty shape beside silent ones is not graded`() {
        val (grade, evidence) = grade { if (it == null) Answer.Empty else Answer.Silent }

        assertNull(grade, "signed on evidence no rung gave: $evidence")
    }

    @Test
    fun `a second page the relay refused is not a walk that drained`() {
        val serving = fetchFor { Answer.Serves }
        val tags =
            signed({ at, want, until, kinds ->
                // The page below the first is the only ask of this size.
                if (want == AliasProbe.COMPLIANCE_LIMIT) AliasProbe.Page(emptyList(), refusal = "rate-limited: slow down") else serving(at, want, until, kinds)
            })

        assertTrue(tags.any { it[0] == "l" && it[1] == Verdict.PRIME.value })
        assertNull(tags.firstOrNull { it[0] == VerdictCodec.PAGEABLE_TAG }?.toList())
    }

    @Test
    fun `a NEG-OPEN that failed on the way is no claim about NIP-77`() {
        val unproven =
            listOf(
                negFailure(Failure.DISCONNECTED, "closed: relay disconnected"),
                negFailure(Failure.CONNECT_TIMEOUT, "could not connect within 10000ms"),
                negFailure(Failure.NOT_CONVERGING, "split without converging"),
                negFailure(Failure.DOWNLOADS_FAILED, "0 of 10 ids came back"),
                negFailure(Failure.REFUSED, "closed: rate-limited: slow down"),
                negFailure(Failure.REFUSED, "notice: ERROR: read bandwidth budget exhausted"),
                negFailure(Failure.SILENT, "relay went silent for 10000ms mid-reconcile", rounds = 2),
                negFailure(null, "still exceeds the relay's max_sync_events", NegentropySyncException.Reason.OVER_MAX_SYNC_EVENTS),
                negFailure(null, "something else"),
            )
        for (failure in unproven) assertNull(nip77After(failure)?.toList(), failure.detail)
    }

    @Test
    fun `a refused or unanswered NEG-OPEN is signed in the relay's own words`() {
        for (words in listOf("notice: ERROR: bad msg: negentropy disabled", "closed: blocked: negentropy is not available", "auth-required: log in first")) {
            val fact = nip77After(negFailure(Failure.REFUSED, words))
            assertEquals("false", fact?.get(1), words)
            assertTrue(fact!![2].contains(words), fact[2])
        }
        val silent = nip77After(negFailure(Failure.SILENT, "relay went silent for 10000ms mid-reconcile"))
        assertEquals("false", silent?.get(1), "NIP-01 lets a relay ignore a verb it does not know")
        assertTrue("declined" !in silent!![2], silent[2])
    }

    @Test
    fun `a relay that refuses one shape and goes quiet on the rest is not graded silent`() {
        // It spoke, so it is not silent, and the quiet shapes leave a refusal of everything unproven.
        val (grade, _) = grade { if (it == null) Answer.Refuses("blocked: filter must name kinds") else Answer.Silent }

        assertNull(grade)
    }

    @Test
    fun `a relay that answers every shape empty says so`() {
        // strfry.appx.uk, relay.minds.com: an EOSE and nothing, to every shape.
        val (grade, evidence) = grade { Answer.Empty }

        assertEquals(Verdict.PRIME.value, grade)
        assertTrue(evidence!!.startsWith("answered every shape it was asked empty"), evidence)
    }

    @Test
    fun `a refusal that is about the page size is not a refusal of the shape`() =
        runBlocking {
            // The humbler page exists for `blocked: limit too high`; a relay that takes it still serves.
            val fetch: suspend (NormalizedRelayUrl, Int, Long?, List<Int>?) -> AliasProbe.Page =
                { _, want, until, kinds ->
                    if (want > 10) {
                        AliasProbe.Page(emptyList(), refusal = "blocked: limit too high")
                    } else {
                        AliasProbe.Page(corpus(kinds?.first() ?: 1).filter { until == null || it.createdAt <= until }.take(want))
                    }
                }

            val window = AliasProbe(fetch = fetch, target = 20, page = 20, fallbackPage = 10).window(url, 1_800_000_000L, null)

            assertEquals(null, window.refusal)
            assertTrue(window.ids!!.isNotEmpty())
        }

    @Test
    fun `the fold measures an indexer through the profiles it serves`() =
        runBlocking {
            val fetch = fetchFor { if (it == AliasProbe.PROFILE_KINDS) Answer.Serves else Answer.Refuses("blocked: profiles only") }

            val lead = AliasProbe(fetch = fetch, target = 20, page = 20, fallbackPage = 10).leaderPrint(url, 1_800_000_000L).leader

            assertEquals(AliasProbe.PROFILE_KINDS, lead?.kinds)
            assertEquals(20, lead?.ids?.size)
        }
}
