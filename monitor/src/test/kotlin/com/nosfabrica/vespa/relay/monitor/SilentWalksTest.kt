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
import com.nosfabrica.vespa.relay.peers.Verdict
import com.nosfabrica.vespa.relay.progress.Processors
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.crypto.KeyPair
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerInternal
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerSync
import kotlinx.coroutines.runBlocking
import java.util.concurrent.ConcurrentHashMap
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/** What the stability gate waited out is not waited out again by the fitness pass behind it. */
class SilentWalksTest {
    private val signer = NostrSignerInternal(KeyPair())
    private val events = NostrSignerSync()
    private val corpus: List<Event> = (0 until 40).map { events.sign(1_700_000_000L - it, 1, emptyArray(), "e$it") }
    private val record = RelayVerdictRecord(NostrSemanticsStore(InMemoryEventIndex(), relay = null), signer)

    private val answering = urls("up", 60)
    private val timingOut = urls("slow", 10)
    private val mute = urls("mute", 5)
    private val refusing = urls("closed", 5)
    private val all = answering + timingOut + mute + refusing

    /** What the gate and the fitness pass each hear from a url: null for an answer, else the transport's word. */
    private var gateHears: (NormalizedRelayUrl) -> String? = ::usual
    private var fitnessHears: (NormalizedRelayUrl) -> String? = ::usual

    private val dialled = ConcurrentHashMap.newKeySet<NormalizedRelayUrl>()

    private val walks = SilentWalks()
    private val gate = ConsistencyPass(RelayConsistency(), record, probe { gateHears(it) }, silentWalks = walks)
    private val fitness =
        FitnessPass(
            record = record,
            probe =
                probe {
                    dialled += it
                    fitnessHears(it)
                },
            negOpen = NegOpen(reconcile = { _, _ -> }),
            progress = Processors().of("fitness"),
            silentWalks = walks,
        )

    private fun urls(
        name: String,
        count: Int,
    ) = (0 until count).map { RelayUrlNormalizer.normalize("wss://$name$it.example") }

    private fun usual(url: NormalizedRelayUrl): String? =
        when (url) {
            in timingOut -> TIMEOUT
            in mute -> NOTHING
            in refusing -> "cannot: ConnectException: Connection refused"
            else -> null
        }

    private fun probe(hears: (NormalizedRelayUrl) -> String?) =
        AliasProbe(
            fetch = { at, want, until, _ ->
                when (val word = hears(at)) {
                    null -> AliasProbe.Page(corpus.filter { until == null || it.createdAt <= until }.take(want))
                    else -> AliasProbe.Page(events = null, reason = word.takeIf { it != NOTHING })
                }
            },
            target = 40,
            page = 40,
            fallbackPage = 40,
            idleMs = { 20L },
        )

    /** One sweep of both passes; returns the urls fitness dialled. */
    private suspend fun sweep(): Set<NormalizedRelayUrl> {
        dialled.clear()
        gate.measure(RunKind.SWEEP, all)
        fitness.measure(RunKind.SWEEP, all)
        return dialled.toSet()
    }

    private suspend fun grades() = record.load(all).fitness.mapValues { it.value.value to it.value.evidence }

    @Test
    fun `a relay fitness found silent itself is not waited out twice in the next sweep, and its grade is the same`() =
        runBlocking {
            assertEquals(all.toSet(), sweep(), "every relay new to us gets fitness's own dial")
            val first = grades()

            assertEquals((answering + refusing).toSet(), sweep())

            assertEquals(first, grades())
            assertEquals(timingOut.toSet() + refusing, first.filterValues { it.first == Verdict.SILENT.value }.keys)
            assertTrue(mute.none { it in first })
        }

    @Test
    fun `a relay only the gate's ask fails on keeps the grade its own dial earns`() =
        runBlocking {
            gateHears = { TIMEOUT }
            repeat(2) { assertTrue(sweep().containsAll(answering)) }

            assertEquals(answering.toSet(), grades().filterValues { it.first == Verdict.PRIME.value }.keys)
        }

    @Test
    fun `a relay that comes back is dialled and graded in that sweep`() =
        runBlocking {
            sweep()
            gateHears = { null }
            fitnessHears = { null }

            assertEquals(all.toSet(), sweep())

            assertEquals(setOf(Verdict.PRIME.value), grades().values.map { it.first }.toSet())
            assertEquals(all.size, grades().size)
        }

    @Test
    fun `a walk speaks for the run it was made in alone`() =
        runBlocking {
            sweep()
            gate.measure(RunKind.SWEEP, all)
            fitness.measure(RunKind.SWEEP, all)
            dialled.clear()

            fitness.measure(RunKind.SWEEP, all)

            assertEquals(all.toSet(), dialled.toSet())
        }

    @Test
    fun `fitness's own look stands for a few sweeps, and until it hears the relay`() {
        val url = mute.first()

        fun batch(result: DialResult) = FitnessBatch(emptyMap(), listOf(DialSlot(url, held = false).also { it.result = result }), emptySet())
        val silent = batch(DialResult.Unmeasured("nothing"))
        val backoff = DeferralBackoff(sweepMs = 60_000)
        assertFalse(backoff.knownSilent(url))
        backoff.noteSilent(silent)
        assertTrue(backoff.knownSilent(url))
        backoff.noteSilent(batch(DialResult.Graded(FitnessOutcome(Verdict.PRIME, "answered"))))
        assertFalse(backoff.knownSilent(url))

        val lapsed = DeferralBackoff(sweepMs = 1)
        lapsed.noteSilent(silent)
        Thread.sleep(DeferralBackoff.OWN_LOOK_SWEEPS * 5L)
        assertFalse(lapsed.knownSilent(url))
    }

    private companion object {
        const val TIMEOUT = "cannot: SocketTimeoutException: timeout"
        const val NOTHING = "nothing"
    }
}
