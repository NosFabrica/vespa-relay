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
import com.nosfabrica.vespa.relay.progress.Processors
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.crypto.KeyPair
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerInternal
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerSync
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import kotlinx.coroutines.runBlocking
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

/** Each way of failing the stability gate comes out under its own reason, and the candidate set divides exactly once. */
class ConsistencyReportTest {
    private val self = RelayUrlNormalizer.normalize("ws://localhost:7777")
    private val steady = RelayUrlNormalizer.normalize("wss://nos.lol")
    private val shuffler = RelayUrlNormalizer.normalize("wss://fiatjaf.com")
    private val thin = RelayUrlNormalizer.normalize("wss://quiet.example")
    private val duplicate = RelayUrlNormalizer.normalize("wss://nos.lol/alpha")
    private val signer = NostrSignerInternal(KeyPair())
    private val events = NostrSignerSync()

    private fun newStore() = NostrSemanticsStore(InMemoryEventIndex(), relay = self)

    /** A corpus deep enough to clear [RelayAliases.DEFAULT_MIN_SAMPLE] as one page. */
    private fun corpus(n: Int = 40): List<Event> = (0 until n).map { events.sign(1_700_000_000L - it, 1, emptyArray(), "e$it") }

    /** A pass whose every url answers through [fetch], reporting into a real [Processors] handle. */
    private fun pass(
        handle: Processors.Handle,
        store: NostrSemanticsStore = newStore(),
        canDial: suspend (NormalizedRelayUrl) -> Boolean = { true },
        fetch: suspend (NormalizedRelayUrl, Int, Long?, List<Int>?) -> AliasProbe.Page,
    ) = ConsistencyPass(
        consistency = RelayConsistency(),
        record = RelayVerdictRecord(store, signer),
        probe = AliasProbe(fetch = fetch, target = 40, page = 40, fallbackPage = 40),
        progress = handle,
        canDial = canDial,
    )

    private fun row(processors: Processors) =
        processors
            .snapshot()
            .single()
            .work
            .single()

    private fun reasonOf(processors: Processors) = row(processors).undecided.single().reason

    @Test
    fun `a url our own transport will not carry is not a claim about the relay`() =
        runBlocking {
            val processors = Processors()
            val dials = AtomicInteger()
            val gate =
                pass(processors.of("consistency"), canDial = { false }) { _, _, _, _ ->
                    dials.incrementAndGet()
                    AliasProbe.Page(corpus())
                }

            assertEquals(0, gate.measure(RunKind.SWEEP, listOf(steady)))
            assertEquals(0, dials.get(), "a url the transport declined must never reach the probe")
            assertEquals("declined by our own transport", reasonOf(processors))
            assertEquals(0, row(processors).dialled, "no socket was opened, so nothing was dialled")
            assertEquals(1, row(processors).undecided.single().urls)
        }

    @Test
    fun `a verdict the store refused is neither held nor counted`() =
        runBlocking {
            val processors = Processors()
            val refusing =
                object : IEventStore by newStore() {
                    override suspend fun insert(event: Event): Unit = throw IllegalStateException("the store refused the write")
                }
            val dials = AtomicInteger()
            val gate =
                ConsistencyPass(
                    consistency = RelayConsistency(),
                    record = RelayVerdictRecord(refusing, signer),
                    probe =
                        AliasProbe(
                            fetch = { _, _, _, _ ->
                                dials.incrementAndGet()
                                AliasProbe.Page(corpus())
                            },
                            target = 40,
                            page = 40,
                            fallbackPage = 40,
                        ),
                    progress = processors.of("consistency"),
                )

            assertEquals(0, gate.measure(RunKind.SWEEP, listOf(steady)), "a verdict that never landed was counted as decided")
            assertEquals(0, row(processors).decided)
            assertEquals(1, row(processors).unmeasured, "the url is still owed a verdict")
            val afterFirst = dials.get()
            gate.measure(RunKind.SWEEP, listOf(steady))
            assertTrue(dials.get() > afterFirst, "a verdict that never landed is held as measured")
        }

    @Test
    fun `a probe that throws before the walk is ours, and says so`() =
        runBlocking {
            val processors = Processors()
            val gate = pass(processors.of("consistency"), canDial = { error("socket budget") }) { _, _, _, _ -> AliasProbe.Page(corpus()) }

            assertEquals(0, gate.measure(RunKind.SWEEP, listOf(steady)))
            assertEquals("the probe failed mid-walk", reasonOf(processors))
        }

    @Test
    fun `a url that never answers is silent, and one that answers once is not`() =
        runBlocking {
            // The row is the cause, nested under the reason it refines.
            val silent = Processors()
            val never =
                pass(silent.of("consistency")) { _, _, _, _ ->
                    AliasProbe.Page(null, reason = "cannot: java.net.ConnectException: Connection refused")
                }
            assertEquals(0, never.measure(RunKind.SWEEP, listOf(steady)))
            assertEquals("the connection was refused", reasonOf(silent))
            assertEquals(
                "never answered a REQ",
                silent
                    .snapshot()
                    .single()
                    .work
                    .single()
                    .undecided
                    .single()
                    .parent,
            )

            val mute = Processors()
            val quiet = pass(mute.of("consistency")) { _, _, _, _ -> AliasProbe.Page(null) }
            assertEquals(0, quiet.measure(RunKind.SWEEP, listOf(steady)))
            assertEquals("gave up for a reason we do not recognise", reasonOf(mute))
            assertEquals(
                "never answered a REQ",
                mute
                    .snapshot()
                    .single()
                    .work
                    .single()
                    .undecided
                    .single()
                    .parent,
            )

            // One answer of two is a rate limiter's shape, not a dead host's.
            val half = Processors()
            val answers = AtomicInteger()
            val once =
                pass(half.of("consistency")) { _, _, _, _ ->
                    if (answers.getAndIncrement() == 0) AliasProbe.Page(corpus()) else AliasProbe.Page(null)
                }
            assertEquals(0, once.measure(RunKind.SWEEP, listOf(steady)))
            assertEquals("answered one of the two asks, not both", reasonOf(half))
        }

    @Test
    fun `a relay that answers with nothing is told from one that answers thinly`() =
        runBlocking {
            val refused = Processors()
            val empty = pass(refused.of("consistency")) { _, _, _, _ -> AliasProbe.Page(emptyList()) }
            assertEquals(0, empty.measure(RunKind.SWEEP, listOf(steady)))
            assertEquals("answered, but served no filter we know", reasonOf(refused))

            val short = Processors()
            val nine = pass(short.of("consistency")) { _, want, _, _ -> AliasProbe.Page(corpus(9).take(want)) }
            assertEquals(0, nine.measure(RunKind.SWEEP, listOf(thin)))
            assertEquals("too few events to judge on", reasonOf(short))
        }

    @Test
    fun `a relay that refuses our key on every shape is asked each once and says so`() =
        runBlocking {
            val processors = Processors()
            val dials = AtomicInteger()
            val gate =
                pass(processors.of("consistency")) { _, _, _, _ ->
                    dials.incrementAndGet()
                    AliasProbe.Page(null, authRefused = true)
                }

            assertEquals(0, gate.measure(RunKind.SWEEP, listOf(steady)))
            assertEquals("refused our auth", reasonOf(processors))
            assertEquals(2 * AliasProbe.SHAPES.size, dials.get(), "one pair per shape: it may gate one and serve another")
        }

    @Test
    fun `a connection gone silent after refusing our key ends the paired ladder`() =
        runBlocking {
            val asked = ConcurrentHashMap.newKeySet<String>()
            val gate =
                pass(Processors().of("consistency")) { _, _, _, kinds ->
                    asked += AliasProbe.shapeOf(kinds)
                    if (kinds == null) AliasProbe.Page(emptyList(), authRefused = true) else AliasProbe.Page(null)
                }

            assertEquals(0, gate.measure(RunKind.SWEEP, listOf(steady)))
            assertEquals(2, asked.size, "asked a silent connection another shape: $asked")
        }

    @Test
    fun `a relay is judged on whichever shape it serves, as the fitness pass grades it`() =
        runBlocking {
            // Fitness signs `prime` through kinds 0 here, so the gate has to have asked it too.
            val refusals = listOf(AliasProbe.Page(emptyList(), authRefused = true), AliasProbe.Page(emptyList(), refusal = "blocked: profiles only"))
            for (refusal in refusals) {
                val store = newStore()
                val drift = AtomicInteger()
                val gate =
                    pass(Processors().of("consistency"), store) { _, want, _, kinds ->
                        if (kinds == AliasProbe.PROFILE_KINDS) AliasProbe.Page(corpus(80).drop(drift.getAndAdd(40)).take(want)) else refusal
                    }

                assertEquals(1, gate.measure(RunKind.SWEEP, listOf(shuffler)))
                assertEquals(setOf(shuffler), RelayVerdictRecord(store, signer).load(listOf(shuffler)).inconsistent)
            }
        }

    @Test
    fun `the hosts under a reason are ranked, and do not pretend to be all of them`() =
        runBlocking {
            val processors = Processors()
            // Four servers on one host, one per port: four paths of ONE server would wait behind one walk.
            val wide = (1..4).map { RelayUrlNormalizer.normalize("wss://busy.example:444$it") }
            val thin = (1..4).map { RelayUrlNormalizer.normalize("wss://lonely$it.example") }
            val gate = pass(processors.of("consistency")) { _, _, _, _ -> AliasProbe.Page(null) }

            gate.measure(RunKind.SWEEP, wide + thin)

            val row = row(processors).undecided.single()
            assertEquals(8, row.urls)
            assertEquals(5, row.hosts)
            assertEquals("busy.example" to 4, row.top.first().let { it.host to it.urls })
            // Sorted by host name within a count, so an unchanged network publishes the same document.
            assertEquals(
                listOf("busy.example", "lonely1.example", "lonely2.example", "lonely3.example", "lonely4.example"),
                row.top.map { it.host },
            )
            assertEquals(emptyList(), row.examples, "names with counts, rather than the same names twice")
        }

    @Test
    fun `the named hosts are capped, and the reason still counts every url`() =
        runBlocking {
            // Sized off the constant, so the case survives the cap growing.
            val processors = Processors()
            val hostCount = Processors.MAX_UNDECIDED_HOSTS + 20
            val many = (1..hostCount).map { RelayUrlNormalizer.normalize("wss://h$it.example") }
            val gate = pass(processors.of("consistency")) { _, _, _, _ -> AliasProbe.Page(null) }

            gate.measure(RunKind.SWEEP, many)

            val row = row(processors).undecided.single()
            assertEquals(Processors.MAX_UNDECIDED_HOSTS, row.top.size)
            assertEquals(hostCount, row.urls, "the count is over every url, not over the ones that fitted")
            assertEquals(hostCount, row.hosts)
            assertTrue(
                row.urls > row.top.sumOf { it.urls },
                "a ranked head that summed to its reason would hide the tail it was taken from",
            )
        }

    @Test
    fun `every row the gate can emit survives, because nothing cuts them any more`() {
        // Every reason the gate can emit: each `Unmeasured` except the one `Silence` refines, plus its causes.
        val widest = (ConsistencyPass.Unmeasured.entries.size - 1) + Silence.entries.size
        val processors = Processors()
        processors.of("consistency").record(
            Processors.Work(
                stream = "all streams",
                candidates = widest,
                unmeasured = widest,
                dialled = widest,
                decided = 0,
                undecided = (0 until widest).map { Processors.Undecided(reason = "r$it", hosts = 1, urls = 1) },
            ),
        )

        val row =
            processors
                .snapshot()
                .single()
                .work
                .single()
        assertEquals(widest, row.undecided.size, "a list an enum bounds must not be cut by a number beside it")
        assertEquals(0, row.undecidedOmitted, "…and nothing is being dropped for the member to disclose")
        assertEquals(row.unmeasured, row.undecided.sumOf { it.urls }, "…so the rows still sum to what they account for")
    }

    @Test
    fun `the undecided paths of one server wait behind one walk`() =
        runBlocking {
            // yzzss…onion on staging: 27 generated paths of one hidden service, each held for a
            // two-minute paired walk on a Tor socket while the fold had not decided any of them.
            val paths = (listOf("/") + (1..6).map { "/path-$it" }).map { RelayUrlNormalizer.normalize("wss://many.example$it") }
            val processors = Processors()
            val walked = ConcurrentHashMap.newKeySet<NormalizedRelayUrl>()
            val gate =
                pass(processors.of("consistency")) { at, want, _, _ ->
                    walked += at
                    AliasProbe.Page(corpus().take(want))
                }

            gate.measure(RunKind.SWEEP, paths)

            assertEquals(1, walked.size, "one walk per server until the fold decides: $walked")
            val work = row(processors)
            val waiting = work.undecided.single { it.reason == ConsistencyPass.Unmeasured.WAITING.reason }
            assertEquals(paths.size - 1, waiting.urls)
            assertEquals(1, waiting.hosts)
            assertEquals(work.unmeasured, work.undecided.sumOf { it.urls }, "the waiting urls are counted, not dropped")
        }

    @Test
    fun `the candidate set divides exactly once`() =
        runBlocking {
            val store = newStore()
            // A url the fold already took out counts once, as folded, and is never measured.
            RelayVerdictRecord(store, signer).publish(duplicate, steady, sampled = 40, shared = 40)

            val processors = Processors()
            val whole = corpus()
            val drift = AtomicInteger()
            val gate =
                pass(processors.of("consistency"), store) { at, want, _, _ ->
                    when (at) {
                        steady -> AliasProbe.Page(whole.take(want))

                        // A window that walks forward on every ask.
                        shuffler -> AliasProbe.Page(corpus(120).drop(drift.getAndAdd(40)).take(want))

                        else -> AliasProbe.Page(corpus(9).take(want))
                    }
                }

            val candidates = listOf(steady, shuffler, thin, duplicate)
            gate.measure(RunKind.SWEEP, candidates)

            val work = row(processors)
            assertEquals(4, work.candidates)
            // Nullable so a pass that measures no verdicts publishes none rather than three zeroes.
            val foldedAway = assertNotNull(work.foldedAway, "the gate measures this and must publish it")
            val consistent = assertNotNull(work.consistent, "the gate measures this and must publish it")
            val inconsistent = assertNotNull(work.inconsistent, "the gate measures this and must publish it")
            assertEquals(1, foldedAway, "the folded url counts once, and as folded")
            assertEquals(1, consistent)
            assertEquals(1, inconsistent)
            assertEquals(1, work.unmeasured)
            assertEquals(
                work.candidates,
                foldedAway + consistent + inconsistent + work.unmeasured,
                "the four members must partition the candidate set",
            )
            assertEquals(
                work.unmeasured,
                work.undecided.sumOf { it.urls },
                "every url with no verdict must be under exactly one reason",
            )
            assertEquals(0, work.undecidedOmitted, "the reasons fit in the published cap")
            assertEquals(3, work.dialled)
            assertTrue(
                work.undecided.single().hosts == 1,
                "one thin relay is one host, beside the url count rather than instead of it",
            )
        }

    @Test
    fun `every url ends in exactly one outcome, the ones the deadline cut included`() =
        runBlocking {
            val declined = RelayUrlNormalizer.normalize("wss://declined.example")
            val wedged = RelayUrlNormalizer.normalize("wss://wedged.example")
            val processors = Processors()
            val gate =
                ConsistencyPass(
                    consistency = RelayConsistency(),
                    record = RelayVerdictRecord(newStore(), signer),
                    probe =
                        AliasProbe(
                            fetch = { at, want, _, _ ->
                                when (at) {
                                    steady -> AliasProbe.Page(corpus().take(want))
                                    wedged -> kotlinx.coroutines.awaitCancellation()
                                    else -> AliasProbe.Page(null)
                                }
                            },
                            target = 40,
                            page = 40,
                            fallbackPage = 40,
                            idleMs = { 20L },
                        ),
                    progress = processors.of("consistency"),
                    canDial = { it != declined },
                )

            assertEquals(1, gate.measure(RunKind.SWEEP, listOf(steady, thin, declined, wedged)))

            val work = row(processors)
            val reasons = work.undecided.associate { it.reason to it.urls }
            assertEquals(1, work.decided)
            assertEquals(3, work.unmeasured)
            assertEquals(work.unmeasured, work.undecided.sumOf { it.urls }, "a url under two reasons, or under none")
            assertEquals(1, reasons[ConsistencyPass.Unmeasured.ABANDONED.reason], "the cut url: $reasons")
            assertEquals(1, reasons[ConsistencyPass.Unmeasured.TRANSPORT.reason], "the declined url: $reasons")
            assertEquals(3, work.dialled, "every url a socket was opened for, the cut one included")
        }
}
