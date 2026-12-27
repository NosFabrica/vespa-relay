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
import com.nosfabrica.vespa.relay.ingest.StoreWriter
import com.nosfabrica.vespa.relay.peers.RelayVerdictRecord
import com.nosfabrica.vespa.relay.peers.Verdict
import com.nosfabrica.vespa.relay.progress.Processors
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.crypto.KeyPair
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerInternal
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerSync
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** A run judged and written slice by slice, so what breaks in the middle of one costs the slices it touched. */
class FitnessSlicesTest {
    private val signer = NostrSignerInternal(KeyPair())
    private val events = NostrSignerSync()
    private val corpus: List<Event> = (0 until 40).map { events.sign(1_700_000_000L - it, 1, emptyArray(), "e$it") }
    private val record = RelayVerdictRecord(NostrSemanticsStore(InMemoryEventIndex(), relay = null), signer)
    private val urls = (0 until 600).map { RelayUrlNormalizer.normalize("wss://relay$it.example") }

    private val stopped = CompletableDeferred<String?>()

    /** The urls dialled so far. */
    private val dialled = ConcurrentHashMap.newKeySet<NormalizedRelayUrl>()

    /** What a dial finds just now: null for an answer, else the transport's word, [NOTHING] for not even that. */
    @Volatile
    private var said: suspend (NormalizedRelayUrl) -> String? = { null }

    /** Writes tried on a [hanging] store. */
    private val tried = AtomicInteger()

    /** A record whose writes all hang until [free]. */
    private fun hanging(free: CompletableDeferred<Unit>): RelayVerdictRecord {
        val inner = NostrSemanticsStore(InMemoryEventIndex(), relay = null)
        val local = StoreWriter.local(inner)
        val writer =
            object : StoreWriter by local {
                override suspend fun insert(event: Event) {
                    tried.incrementAndGet()
                    free.await()
                    local.insert(event)
                }
            }
        return RelayVerdictRecord(inner, signer, writer = writer)
    }

    private fun pass(
        sliceDials: Int = SLICE,
        record: RelayVerdictRecord = this.record,
        writeDeadlineMs: Long = WriteLimits.PUBLISH_DEADLINE_MS,
        tls: TlsAnswer = TlsAnswer.UNCHECKED,
        reach: (NormalizedRelayUrl) -> Reach = { Reach.REACHABLE },
    ) = FitnessPass(
        record = record,
        probe =
            AliasProbe(
                fetch = { at, want, until, _ ->
                    dialled += at
                    when (val word = said(at)) {
                        null -> AliasProbe.Page(corpus.filter { until == null || it.createdAt <= until }.take(want))
                        else -> AliasProbe.Page(events = null, reason = word.takeIf { it != NOTHING })
                    }
                },
                target = 40,
                page = 40,
                fallbackPage = 40,
                idleMs = { 20L },
            ),
        negOpen = NegOpen(reconcile = { _, _ -> }),
        progress = Processors().of("fitness"),
        route = DialRoute(reach = { reach(it) }, tlsCheck = { tls }),
        gate = DialGate(8),
        limits = WriteLimits(deadlineMs = writeDeadlineMs),
        sliceDials = sliceDials,
    )

    private suspend fun graded(record: RelayVerdictRecord = this.record): Map<NormalizedRelayUrl, String> = record.load(urls).fitness.mapValues { it.value.value }

    @Test
    fun `a run stopped in the middle keeps the grades of the slices behind it`() =
        runBlocking {
            // The relays asked last are still being asked, for longer than any dial's own deadline: the run cannot be over.
            said = { if (dialled.size > 400) withContext(NonCancellable) { stopped.await() } else null }
            val run = launch { pass().measure(RunKind.SWEEP, urls) }
            try {
                withTimeout(20_000) { while (graded().size < SLICE) delay(20) }
                assertTrue(run.isActive)
            } finally {
                run.cancel()
                stopped.complete(null)
            }
            run.join()

            assertTrue(graded().values.all { it == Verdict.PRIME.value })
        }

    @Test
    fun `an outage costs the slices it touched, and a redial pays them`() =
        runBlocking {
            val pass = pass()
            said = { if (dialled.size > 300) NOTHING else null }

            pass.measure(RunKind.SWEEP, urls)

            val kept = graded().keys
            assertTrue(kept.size >= SLICE, "the slices before the outage were thrown away with it: ${kept.size}")
            assertTrue(pass.owed().size >= SLICE, "a refused slice is owed: ${pass.owed().size}")
            // Every url is graded, owed, or was quiet in a slice the guards believed.
            assertTrue(urls.size - (kept + pass.owed()).size < SLICE / 2)

            said = { null }
            pass.measure(RunKind.REDIAL, pass.owed().toList())

            assertEquals(emptySet(), pass.owed())
            assertTrue(graded().keys.size > urls.size - SLICE / 2)
        }

    @Test
    fun `an outage that lasts stops the run, and what it did not dial is owed too`() =
        runBlocking {
            val pass = pass(sliceDials = 50)
            said = {
                delay(20)
                NOTHING
            }

            pass.measure(RunKind.SWEEP, urls)

            assertTrue(dialled.size < urls.size / 2, "${dialled.size} of ${urls.size} dialled with nothing answering")
            assertEquals(urls.toSet(), pass.owed())
            assertEquals(emptyMap(), graded())
        }

    /** Our resolver denying most names while the rest are dialled into silence. */
    @Test
    fun `a slice whose verdicts the guards withhold owes its silences too`() =
        runBlocking {
            val denied = urls.take(480).toSet()
            val pass = pass(sliceDials = 1_000) { if (it in denied) Reach.PROVED_UNREACHABLE else Reach.REACHABLE }
            said = { NOTHING }

            pass.measure(RunKind.SWEEP, urls)

            assertEquals(emptyMap(), graded())
            assertEquals(urls.toSet(), pass.owed())
        }

    @Test
    fun `an outage makes no relay wait out a backoff`() =
        runBlocking {
            val pass = pass()
            said = { "cannot: java.io.EOFException" }
            pass.measure(RunKind.SWEEP, urls)

            said = { null }
            pass.measure(RunKind.REDIAL, pass.owed().toList())

            assertEquals(urls.size, graded().size)
        }

    @Test
    fun `a relay that goes quiet keeps its grade and is dialled once more before the next sweep`() =
        runBlocking {
            val pass = pass()
            pass.measure(RunKind.SWEEP, urls)
            val quiet = urls.take(10).toSet()
            for (word in listOf("timeout", NOTHING)) {
                said = { if (it in quiet) word else null }

                pass.measure(RunKind.SWEEP, urls)
                assertEquals(quiet, pass.owed(), word)
                assertTrue(graded().values.all { it == Verdict.PRIME.value }, "one quiet dial cost a relay its grade: $word")

                // Beside enough others that the guards believe the silence.
                pass.measure(RunKind.REDIAL, urls)
                assertEquals(emptySet(), pass.owed(), "a relay still quiet waits for the sweep: $word")
            }
        }

    @Test
    fun `a store that hangs holds up no dial`() =
        runBlocking {
            val free = CompletableDeferred<Unit>()
            val record = hanging(free)
            val run = launch { pass(record = record).measure(RunKind.SWEEP, urls) }
            try {
                withTimeout(20_000) { while (dialled.size < urls.size) delay(20) }
                assertTrue(run.isActive)
                assertEquals(emptyMap(), graded(record))
            } finally {
                free.complete(Unit)
            }
            run.join()

            assertEquals(urls.size, graded(record).size)
        }

    @Test
    fun `a store that hangs is waited out once, not once a slice, and the replay lands every grade`() =
        runBlocking {
            val free = CompletableDeferred<Unit>()
            val record = hanging(free)
            val pass = pass(record = record, writeDeadlineMs = 500)

            pass.measure(RunKind.SWEEP, urls)

            assertTrue(tried.get() < 2 * WriteLimits.WRITE_CONCURRENCY, "${tried.get()} writes were sent into a store that answered none")
            assertEquals(emptySet(), pass.owed(), "a grade the store did not take needs no redial")

            free.complete(Unit)
            pass.flushPending()

            assertEquals(urls.size, graded(record).size)
        }

    @Test
    fun `certificates failing on many relays leave the others graded`() =
        runBlocking {
            val broken = urls.filterIndexed { i, _ -> i % 5 < 2 }.toSet()
            val pass = pass(tls = TlsAnswer.REJECTED)
            said = { if (it in broken) "cannot: SSLHandshakeException: certificate expired" else null }

            pass.measure(RunKind.SWEEP, urls)

            // A slice whose share happens to fall under the guard signs its own as dead.
            val signed = graded().filterValues { it == Verdict.DEAD.value }.keys
            assertEquals(urls.toSet() - broken, graded().keys - signed)
            assertEquals(broken - signed, pass.owed())
        }

    @Test
    fun `a relay whose socket broke while our network was dark is dialled by the redial`() =
        runBlocking {
            val denied = urls.take(480).toSet()
            var dark = true
            val pass = pass(sliceDials = 1_000) { if (dark && it in denied) Reach.PROVED_UNREACHABLE else Reach.REACHABLE }
            // One host, which the batch guard counts once however many of its ports break.
            val oneHost = (0 until 100).map { RelayUrlNormalizer.normalize("wss://one.example:${2_000 + it}") }
            said = { "cannot: java.io.EOFException" }
            pass.measure(RunKind.SWEEP, denied.toList() + oneHost)

            dark = false
            said = { null }
            pass.measure(RunKind.REDIAL, pass.owed().toList())

            assertEquals(denied + oneHost, record.load(denied + oneHost).fitness.keys)
        }

    @Test
    fun `slices split no server, lose no url, and hold enough to be judged`() {
        val paths = (0 until 300).flatMap { host -> (0..host % 4).map { RelayUrlNormalizer.normalize("wss://host$host.example/p$it") } }
        val onions = (0 until 20).map { RelayUrlNormalizer.normalize("ws://vespa${it}examplehiddenserviceaddressthatisnotrealabcdefghijklmn.onion") }
        val all = paths + onions
        val slices = FitnessSlices.of(all, emptyMap(), emptyMap(), emptySet(), all, emptySet(), size = 100) { it in onions }

        assertEquals(paths.size / 100, slices.size)
        assertEquals(all.sortedBy { it.url }, slices.flatMap { it.toDial }.sortedBy { it.url })
        val slicesOf = slices.withIndex().flatMap { (i, s) -> s.urls.map { RelayAliases.authorityOf(it.url) to i } }.groupBy({ it.first }, { it.second })
        assertTrue(slicesOf.values.all { it.distinct().size == 1 }, "a server's urls are judged together")
        assertTrue(slices.all { s -> s.dials >= 90 })
        assertEquals(
            onions.toSet(),
            slices
                .first()
                .toDial
                .filter { it in onions }
                .toSet(),
            "the Tor urls ride one slice, beside clearnet ones",
        )
        assertEquals(listOf(true) + List(slices.size - 1) { false }, slices.map { it.overTor })
    }

    private companion object {
        const val SLICE = 100
        const val NOTHING = "nothing"
    }
}
