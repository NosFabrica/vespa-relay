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
import com.nosfabrica.vespa.relay.peers.RelayVerdictRecord
import com.nosfabrica.vespa.relay.peers.TorSettings
import com.nosfabrica.vespa.relay.peers.TorTransport
import com.nosfabrica.vespa.relay.peers.Verdict
import com.nosfabrica.vespa.relay.peers.VerdictCodec
import com.nosfabrica.vespa.relay.progress.Processors
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.crypto.KeyPair
import com.vitorpamplona.quartz.nip01Core.relay.client.EmptyNostrClient
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerInternal
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerSync
import com.vitorpamplona.quartz.nip66RelayMonitor.discovery.RelayDiscoveryEvent
import kotlinx.coroutines.runBlocking
import okhttp3.OkHttpClient
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull
import kotlin.test.assertTrue

/** The batch guards withhold what our own side may have caused, and only that. */
class FitnessGuardTest {
    private val self = RelayUrlNormalizer.normalize("ws://localhost:7777")
    private val signer = NostrSignerInternal(KeyPair())
    private val events = NostrSignerSync()
    private val corpus: List<Event> = (0 until 40).map { events.sign(1_700_000_000L - it, 1, emptyArray(), "e$it") }

    private fun urls(
        prefix: String,
        n: Int,
    ) = (0 until n).map { RelayUrlNormalizer.normalize("wss://$prefix$it.example") }

    /**
     * Measures [urls] in one batch and returns each url's published grade, or null for none. [said]
     * is a url's terminal reason, or null for a relay that answers with [corpus].
     */
    private fun grades(
        urls: List<NormalizedRelayUrl>,
        reach: (NormalizedRelayUrl) -> Reach = { Reach.REACHABLE },
        tor: TorTransport? = null,
        tlsCheck: (NormalizedRelayUrl) -> TlsAnswer = { TlsAnswer.UNCHECKED },
        /** Urls the store already holds a `prime` of ours about. */
        known: List<NormalizedRelayUrl> = emptyList(),
        said: (NormalizedRelayUrl) -> String?,
    ): Map<NormalizedRelayUrl, String?> =
        runBlocking {
            val store = NostrSemanticsStore(InMemoryEventIndex(), relay = self)
            val record = RelayVerdictRecord(store, signer)
            for (url in known) record.publishFitness(url, Verdict.PRIME.value, KNOWN, pageable = null, nip77 = null)
            FitnessPass(
                record = record,
                probe =
                    AliasProbe(
                        fetch = { url, want, until, _ ->
                            val reason = said(url)
                            if (reason == null) {
                                AliasProbe.Page(corpus.filter { until == null || it.createdAt <= until }.take(want))
                            } else {
                                AliasProbe.Page(events = null, reason = reason)
                            }
                        },
                        target = 40,
                        page = 40,
                        fallbackPage = 40,
                        idleMs = { 20L },
                    ),
                negOpen = NegOpen.over(EmptyNostrClient()),
                progress = Processors().of("fitness"),
                route = DialRoute(tor = tor, reach = { reach(it) }, tlsCheck = { tlsCheck(it) }),
            ).measure(RunKind.SWEEP, urls)
            urls.associateWith { gradeOf(store, it) }
        }

    @Test
    fun `a server answering 5xx is not this router failing to dial`() {
        // A CDN incident answers for many relays at once; the relays that did answer are still graded.
        val erroring = urls("cdn", 40)
        val fine = urls("fine", 20)
        val graded = grades(erroring + fine) { if (it in erroring) "cannot:WebSocket Failure: Expected HTTP 101 response but was '503 Service Unavailable'" else null }
        assertTrue(erroring.all { graded[it] == null }, "a 5xx is a moment, not a verdict")
        assertTrue(fine.all { graded[it] == Verdict.PRIME.value }, "a batch of 5xx answers must not trip the guard against our dialling")
    }

    @Test
    fun `our Tor proxy being down holds back no clearnet verdict`() {
        val tor = TorTransport(TorSettings(socksHost = "127.0.0.1", socksPort = 1, routeAll = false, connectTimeoutSec = 5, maxSockets = 4), OkHttpClient())
        val onions = (0 until 60).map { RelayUrlNormalizer.normalize("ws://vespa${it}examplehiddenserviceaddressthatisnotrealabcdefghijklmn.onion") }
        val clearnet = urls("clear", 60)
        val graded = grades(onions + clearnet, reach = { if (tor.routes(it)) Reach.TRANSPORT_DOWN else Reach.REACHABLE }, tor = tor) { null }
        assertTrue(onions.all { graded[it] == null }, "our proxy being down was signed onto a hidden service")
        assertTrue(clearnet.all { graded[it] == Verdict.PRIME.value }, "Tor being down must not count as our clearnet dials failing")
    }

    @Test
    fun `a Tor proxy that hangs signs nothing onto the hidden services behind it`() {
        // Its port answers, so every onion is dialled, and every one times out inside it.
        val tor = TorTransport(TorSettings(socksHost = "127.0.0.1", socksPort = 1, routeAll = false, connectTimeoutSec = 5, maxSockets = 4), OkHttpClient())
        val onions = (0 until 5).map { RelayUrlNormalizer.normalize("ws://vespa${it}examplehiddenserviceaddressthatisnotrealabcdefghijklmn.onion") }
        val clearnet = urls("clear", 10)
        val hung = grades(onions + clearnet, tor = tor) { if (tor.routes(it)) "timeout" else null }
        assertTrue(onions.all { hung[it] == null }, "our proxy hanging was signed onto a hidden service")
        assertTrue(clearnet.all { hung[it] == Verdict.PRIME.value })

        // One onion answering is Tor working, and the silence of the rest is theirs.
        val working = grades(onions + clearnet, tor = tor) { if (it in onions.drop(1)) "timeout" else null }
        assertTrue(onions.drop(1).all { working[it] == Verdict.SILENT.value })
    }

    /** Else a monitor of a few onions, all gone, would withhold them for good and leave their old verdicts standing. */
    @Test
    fun `a hidden service Tor says it cannot reach is silent, though no other onion answered`() {
        val tor = TorTransport(TorSettings(socksHost = "127.0.0.1", socksPort = 1, routeAll = false, connectTimeoutSec = 5, maxSockets = 4), OkHttpClient())
        val (gone, hung) = (0 until 2).map { RelayUrlNormalizer.normalize("ws://vespa${it}examplehiddenserviceaddressthatisnotrealabcdefghijklmn.onion") }
        val clearnet = urls("clear", 3)
        val unreachable = "cannot:WebSocket Failure: SOCKS: Host unreachable (SocketException)"
        val said = { url: NormalizedRelayUrl ->
            when (url) {
                gone -> unreachable
                hung -> "timeout"
                else -> null
            }
        }
        val graded = grades(listOf(gone, hung) + clearnet, tor = tor, said = said)
        assertEquals(Verdict.SILENT.value, graded[gone])
        assertNull(graded[hung], "a dial that only timed out may be our circuits")

        // With no network of our own Tor says the same of every service.
        val dark = grades(listOf(gone) + clearnet, tor = tor) { if (it == gone) unreachable else "timeout" }
        assertNull(dark[gone])
        assertNull(grades(listOf(gone), tor = tor) { unreachable }[gone])
    }

    @Test
    fun `a clearnet transport failing still counts against our dialling`() {
        // Our resolver or route failing across the batch is the case the guard exists for.
        val down = urls("down", 40)
        val fine = urls("fine", 20)
        val graded = grades(down + fine, reach = { if (it in down) Reach.TRANSPORT_DOWN else Reach.REACHABLE }) { null }
        assertTrue((down + fine).all { graded[it] == null }, "a batch our network could not dial must publish nothing")
    }

    @Test
    fun `a 5xx counts as a server reached for the dark-network guard`() {
        val gone = urls("gone", 1)
        val erroring = urls("cdn", 3)
        val graded =
            grades(gone + erroring, reach = { if (it in gone) Reach.PROVED_UNREACHABLE else Reach.REACHABLE }) {
                "cannot:WebSocket Failure: Expected HTTP 101 response but was '502 Bad Gateway'"
            }
        assertEquals(Verdict.DEAD.value, graded[gone.single()], "servers answering at all is our network working")
    }

    @Test
    fun `one server reached does not vouch for a small batch the pre-probe mostly failed`() {
        // Our resolver answering NXDOMAIN for everything still lets an IP literal or an onion through.
        val gone = urls("gone", 5)
        val lucky = urls("lucky", 1)
        val withheld = grades(gone + lucky, reach = { if (it in gone) Reach.PROVED_UNREACHABLE else Reach.REACHABLE }) { null }
        assertTrue(gone.all { withheld[it] == null }, "five urls signed dead beside one that answered")
        assertEquals(Verdict.PRIME.value, withheld[lucky.single()])

        // More servers reached than proved gone is a working network, and the proof stands.
        val few = urls("few", 2)
        val live = urls("live", 3)
        val published = grades(few + live, reach = { if (it in few) Reach.PROVED_UNREACHABLE else Reach.REACHABLE }) { null }
        assertTrue(few.all { published[it] == Verdict.DEAD.value })
    }

    @Test
    fun `one host's unexplained lookup counts once, however many paths it serves`() {
        // Every path on the host meets the JVM's cached failure; together they are one blind dial, not forty.
        val cached = (0 until 40).map { RelayUrlNormalizer.normalize("wss://cached.example/p$it") }
        val fine = urls("fine", 20)
        val graded = grades(cached + fine, reach = { if (it in cached) Reach.UNEXPLAINED else Reach.REACHABLE }) { null }
        assertTrue(cached.all { graded[it] == null })
        assertTrue(fine.all { graded[it] == Verdict.PRIME.value })
    }

    @Test
    fun `a resolver failing lookups across many hosts refuses the batch`() {
        val unresolved = urls("unresolved", 40)
        val fine = urls("fine", 20)
        val graded = grades(unresolved + fine, reach = { if (it in unresolved) Reach.UNEXPLAINED else Reach.REACHABLE }) { null }
        assertTrue(graded.values.all { it == null }, "a dark resolver published verdicts beside it")
    }

    @Test
    fun `dials giving up in unrecognised words across many hosts refuse the batch`() {
        // Resets, EOFs and cancellations across the batch are our socket layer, not forty relays.
        val reset = urls("reset", 40)
        val fine = urls("fine", 20)
        val graded = grades(reset + fine) { if (it in reset) "cannot: java.io.EOFException: Canceled" else null }
        assertTrue(Silence.of("cannot: java.io.EOFException: Canceled") == Silence.UNKNOWN, "the fixture needs words the table does not know")
        assertTrue(graded.values.all { it == null }, "a socket layer failing everywhere published verdicts beside it")
    }

    @Test
    fun `one host's unrecognised failure counts once, however many paths it serves`() {
        val oneHost = (0 until 40).map { RelayUrlNormalizer.normalize("wss://resets.example/p$it") }
        val fine = urls("fine", 20)
        val graded = grades(oneHost + fine) { if (it in oneHost) "cannot: java.io.EOFException: Canceled" else null }
        assertTrue(oneHost.all { graded[it] == null })
        assertTrue(fine.all { graded[it] == Verdict.PRIME.value })
    }

    private val pkix = "cannot:WebSocket Failure: PKIX path building failed (SSLHandshakeException)"

    @Test
    fun `a TLS failure our own direct handshake does not share is our transport and earns nothing`() {
        // An intercepting proxy on our egress fails every dial's handshake while the relay is fine.
        val proxied = urls("proxied", 3)
        val fine = urls("fine", 10)
        val graded = grades(proxied + fine, tlsCheck = { TlsAnswer.ACCEPTED }) { if (it in proxied) pkix else null }
        assertTrue(proxied.all { graded[it] == null }, "our own transport's TLS failure was signed onto someone else's relay")
        assertTrue(fine.all { graded[it] == Verdict.PRIME.value })
        // And a TLS failure nothing could check from here earns nothing either.
        val unchecked = grades(proxied + fine, tlsCheck = { TlsAnswer.UNCHECKED }) { if (it in proxied) pkix else null }
        assertTrue(proxied.all { unchecked[it] == null })
    }

    @Test
    fun `a certificate our own handshake also rejects is published dead`() {
        val expired = urls("expired", 1)
        val fine = urls("fine", 10)
        val graded = grades(expired + fine, tlsCheck = { TlsAnswer.REJECTED }) { if (it in expired) pkix else null }
        assertEquals(Verdict.DEAD.value, graded[expired.single()])
    }

    @Test
    fun `TLS failing for a large share of the batch is withheld as our truststore or clock`() {
        // A stale truststore or a skewed clock fails our direct handshake too, for every relay at once.
        val failing = urls("skewed", 10)
        val fine = urls("fine", 20)
        val graded = grades(failing + fine, tlsCheck = { TlsAnswer.REJECTED }) { if (it in failing) pkix else null }
        assertTrue(failing.all { graded[it] == null }, "a third of a batch failing TLS at once is our side")
        assertTrue(fine.all { graded[it] == Verdict.PRIME.value }, "only the TLS verdicts are withheld")
    }

    @Test
    fun `a TLS failure is never the evidence that our network reaches servers`() {
        // An interceptor answers the handshake itself, so it says nothing about reaching the relays.
        val gone = urls("gone", 1)
        val expired = urls("expired", 1)
        val refusing = urls("refusing", 4)
        val graded =
            grades(gone + expired + refusing, reach = { if (it in gone) Reach.PROVED_UNREACHABLE else Reach.REACHABLE }, tlsCheck = { TlsAnswer.REJECTED }) {
                if (it in expired) pkix else "cannot: java.net.ConnectException: Connection refused"
            }
        assertNull(graded[gone.single()], "a batch where only a TLS failure answered is a dark network")
        assertNull(graded[expired.single()])
    }

    /** Else one relay list naming enough silent servers stops this monitor publishing about anyone. */
    @Test
    fun `strangers that never answer cannot refuse a batch the relays we knew answered`() {
        val known = urls("known", 60)
        val fresh = urls("fresh", 5)
        // The words a relay that takes the socket and says nothing leaves behind.
        val strangers = urls("stranger", 200)
        val graded = grades(known + fresh + strangers, known = known) { if (it in strangers) "" else null }
        assertTrue(fresh.all { graded[it] == Verdict.PRIME.value }, "silent strangers cost an answering relay its grade")
        assertTrue(strangers.all { graded[it] == null }, "a url that said nothing was graded")
    }

    @Test
    fun `strangers that do not exist cannot withhold the proof about the rest`() {
        val known = urls("known", 60)
        val gone = urls("gone", 300)
        val graded = grades(known + gone, known = known, reach = { if (it in gone) Reach.PROVED_UNREACHABLE else Reach.REACHABLE }) { null }
        assertTrue(gone.all { graded[it] == Verdict.DEAD.value })
    }

    @Test
    fun `the relays we knew going quiet too is our own dialling`() {
        val known = urls("known", 60)
        val fresh = urls("fresh", 60)
        val quiet = (known.take(30) + fresh.take(30)).toSet()
        val graded = grades(known + fresh, known = known) { if (it in quiet) "" else null }
        assertTrue(fresh.all { graded[it] == null }, "half the relays we knew went quiet and the batch was published")
    }

    @Test
    fun `one domain's relays do not vouch for our dialling however many they are`() {
        val oneSite = (0 until 200).map { RelayUrlNormalizer.normalize("wss://known$it.wildcard.example") }
        val fresh = urls("fresh", 20)
        val strangers = urls("stranger", 200)
        val graded = grades(oneSite + fresh + strangers, known = oneSite) { if (it in strangers) "" else null }
        assertTrue(fresh.all { graded[it] == null })
    }

    private companion object {
        const val KNOWN = "answered before"
    }

    /** The fitness grade the store carries for [url], or null for no record. */
    private suspend fun gradeOf(
        store: NostrSemanticsStore,
        url: NormalizedRelayUrl,
    ): String? =
        store
            .query<Event>(
                Filter(kinds = listOf(RelayDiscoveryEvent.KIND), authors = listOf(signer.pubKey), tags = mapOf("d" to listOf(url.url))),
            ).flatMap { it.tags.toList() }
            .firstOrNull { it.size >= 3 && it[0] == "l" && it[2] == VerdictCodec.FITNESS_NAMESPACE }
            ?.get(1)
}
