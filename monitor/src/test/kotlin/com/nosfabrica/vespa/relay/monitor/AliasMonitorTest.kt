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

import com.nosfabrica.vespa.relay.progress.Processors
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.cancel
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.job
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.currentTime
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withTimeout
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull
import kotlin.test.assertTrue

/** The monitor's bookkeeping between passes: what it holds, and what it does when a pass throws. */
@OptIn(ExperimentalCoroutinesApi::class)
class AliasMonitorTest {
    private val a = RelayUrlNormalizer.normalize("wss://nos.lol")
    private val b = RelayUrlNormalizer.normalize("wss://nos.lol/cipher-zulu")
    private val c = RelayUrlNormalizer.normalize("wss://nos.lol/delta-echo")

    /** Records what each pass was asked to measure, and can be told to fail. */
    private class Recording(
        private val throwOn: Map<RunKind, () -> Throwable> = emptyMap(),
    ) : AliasMonitor.Pass {
        val passes = mutableListOf<Pair<RunKind, List<NormalizedRelayUrl>>>()
        val calls = AtomicInteger()

        override suspend fun measure(
            kind: RunKind,
            candidates: List<NormalizedRelayUrl>,
        ): Int {
            calls.incrementAndGet()
            passes += kind to candidates
            throwOn[kind]?.let { throw it() }
            return 0
        }
    }

    private fun monitor(
        pass: AliasMonitor.Pass,
        vararg urls: NormalizedRelayUrl,
    ) = sourced(pass, World(urls.toList()))

    /** A [AliasMonitor.CandidateSource] over a fixed world. */
    private class World(
        private val urls: List<NormalizedRelayUrl>,
        override val progress: Processors.Handle? = null,
        /** Runs inside the derivation, the only moment its phase is observable. */
        private val whileDeriving: () -> Unit = {},
        private val fail: (() -> Throwable)? = null,
    ) : AliasMonitor.CandidateSource {
        val derivations = AtomicInteger()

        override suspend fun candidates(): List<NormalizedRelayUrl> {
            derivations.incrementAndGet()
            whileDeriving()
            fail?.let { throw it() }
            return urls
        }
    }

    private fun sourced(
        pass: AliasMonitor.Pass,
        source: AliasMonitor.CandidateSource,
    ) = AliasMonitor(listOf(pass), CoroutineScope(Dispatchers.Unconfined), source = source)

    @Test
    fun `a source measures every stream's world without waiting for any of them to submit`() =
        runBlocking {
            val pass = Recording()
            val world = World(listOf(a, b, c))
            val m = sourced(pass, world)

            m.runPass()

            assertEquals(1, world.derivations.get(), "the world is derived once per pass, when the pass runs")
            assertEquals(listOf(RunKind.SWEEP), pass.passes.map { it.first })
            assertEquals(listOf(a, b, c), pass.passes.single().second)
        }

    @Test
    fun `a sweep reads our records off one walk from derivation to its last pass, and the lane does not`(): Unit =
        runBlocking {
            var open = false
            val seen = mutableListOf<Pair<RunKind, Boolean>>()
            val pass = AliasMonitor.Pass { kind, _ -> 0.also { seen += kind to open } }
            val world =
                object : AliasMonitor.CandidateSource {
                    override suspend fun candidates(): List<NormalizedRelayUrl> = listOf(a, b).also { seen += RunKind.SWEEP to open }

                    override suspend fun candidatesSince(since: Long): List<NormalizedRelayUrl> = listOf(c)
                }
            val records =
                object : AliasMonitor.SweepRecords {
                    override fun begin() {
                        open = true
                    }

                    override fun end() {
                        open = false
                    }
                }
            val m = AliasMonitor(listOf(pass), CoroutineScope(Dispatchers.Unconfined), source = world, fastLanePasses = listOf(pass), sweepRecords = records)

            m.runPass()
            m.runFastLane(0)

            assertEquals(listOf(RunKind.SWEEP to true, RunKind.SWEEP to true, RunKind.FAST_LANE to false), seen)
            assertTrue(!open, "the sweep's walk outlived it")
        }

    @Test
    fun `the derivation reports on a row of its own, bracketed like the passes it feeds`() =
        runBlocking {
            val processors = Processors()
            val row = processors.of("aliasSource")
            var duringPhase: String? = null
            val world =
                World(
                    listOf(a, b, c),
                    progress = row,
                    whileDeriving = { duringPhase = processors.snapshot().single().phase },
                )

            sourced(Recording(), world).runPass()

            // `collecting`, not `measuring`: the walk opens no socket.
            assertEquals(Processors.COLLECTING, duringPhase, "the walk says what it is doing while it walks")
            val after = processors.snapshot().single()
            assertEquals(Processors.IDLE, after.phase, "and stands down when the passes take over")
            assertEquals(1L, after.passes, "one derivation is one pass on this row")
            assertTrue(after.lastPassAt != null, "a derivation that ended says when")
        }

    @Test
    fun `a derivation that throws still stamps its clock`() =
        runBlocking {
            // The clock is what tells a walk that fails from one that never returns.
            val processors = Processors()
            val row = processors.of("aliasSource")
            val world = World(listOf(a, b, c), progress = row, fail = { IllegalStateException("the store is down") })

            sourced(Recording(), world).runPass()

            val after = processors.snapshot().single()
            assertEquals(Processors.IDLE, after.phase)
            assertEquals(1L, after.passes)
            assertTrue(after.lastPassAt != null, "a failed derivation is a pass that ran")
        }

    @Test
    fun `an empty world is an empty pass, not a measured one`() =
        runBlocking {
            val pass = Recording()
            val m = sourced(pass, World(emptyList()))

            m.runPass()

            assertEquals(0, pass.calls.get())
        }

    @Test
    fun `a world of ONE is measured, because only the fold needs a second url`() =
        runBlocking {
            val pass = Recording()
            val m = sourced(pass, World(listOf(a)))

            m.runPass()

            assertEquals(1, pass.calls.get())
            assertEquals(listOf(a), pass.passes.single().second)
        }

    @Test
    fun `one pass failing does not skip the passes after it`() =
        runBlocking {
            val failing = Recording(throwOn = mapOf(RunKind.SWEEP to { IllegalStateException("upstream went away") }))
            val after = Recording()
            val m = AliasMonitor(listOf(failing, after), CoroutineScope(Dispatchers.Unconfined), source = World(listOf(a, b, c)))

            m.runPass()

            assertEquals(1, after.calls.get(), "the run stopped at the failing pass")
        }

    @Test
    fun `cancellation ends the pass rather than being logged`(): Unit =
        runBlocking {
            // The scope running the sweep closes while the first pass runs.
            val cancelling =
                AliasMonitor.Pass { _, _ ->
                    currentCoroutineContext().job.cancel(CancellationException("scope closing"))
                    awaitCancellation()
                }
            val after = Recording()
            val m = AliasMonitor(listOf(cancelling, after), CoroutineScope(Dispatchers.Unconfined), source = World(listOf(a, b, c)))

            val sweep = launch { m.runPass() }
            sweep.join()
            assertTrue(sweep.isCancelled, "the sweep outlived its own cancellation")
            assertEquals(0, after.calls.get(), "the run continued past a cancellation")
        }

    @Test
    fun `a boot whose streams have not discovered yet retries soon, not next interval`() =
        runTest {
            val pass = Recording()
            val filling =
                object : AliasMonitor.CandidateSource {
                    val asked = AtomicInteger()

                    override suspend fun candidates() = if (asked.incrementAndGet() > 1) listOf(a, b) else emptyList()
                }
            AliasMonitor(
                listOf(pass),
                backgroundScope,
                intervalMs = 60_000,
                startupDelayMs = 0,
                emptyRetryMs = 20,
                source = filling,
                nowMs = { currentTime },
            ).start()

            advanceTimeBy(21)

            assertEquals(listOf(a, b), pass.passes.single().second)
        }

    @Test
    fun `what our own side failed on is redialled at a doubling wait until nothing is owed`() =
        runTest {
            val redials = mutableListOf<Long>()
            var owing = emptySet<NormalizedRelayUrl>()
            val pass =
                object : AliasMonitor.Pass {
                    override suspend fun measure(
                        kind: RunKind,
                        candidates: List<NormalizedRelayUrl>,
                    ): Int {
                        if (kind == RunKind.SWEEP) owing = setOf(b)
                        if (kind == RunKind.REDIAL) {
                            assertEquals(listOf(b), candidates, "only what is owed is dialled again")
                            redials += currentTime
                            if (redials.size == 3) owing = emptySet()
                        }
                        return 0
                    }

                    override fun owed() = owing
                }
            AliasMonitor(
                listOf(pass),
                backgroundScope,
                intervalMs = 1_000_000,
                startupDelayMs = 0,
                source = World(listOf(a, b, c)),
                retryEveryMs = 100,
                redialPasses = listOf(pass),
                nowMs = { currentTime },
            ).start()

            advanceTimeBy(999_999)

            assertEquals(listOf(100L, 300L, 700L), redials)
        }

    /** When each sweep of [withinMs] ran, in virtual time, on a pass whose first [failures] runs throw. */
    private fun sweeps(
        failures: Int,
        failedRetryMs: Long,
        intervalMs: Long,
        withinMs: Long,
    ): List<Long> {
        val at = mutableListOf<Long>()
        runTest {
            val pass =
                AliasMonitor.Pass { _, _ ->
                    at += currentTime
                    if (at.size <= failures) error("the store cannot answer") else 0
                }
            AliasMonitor(
                listOf(pass),
                backgroundScope,
                intervalMs = intervalMs,
                startupDelayMs = 0,
                failedRetryMs = failedRetryMs,
                source = World(listOf(a, b)),
                nowMs = { currentTime },
            ).start()
            advanceTimeBy(withinMs + 1)
        }
        return at
    }

    @Test
    fun `a sweep whose pass failed is taken again soon, not next interval`() {
        assertEquals(listOf(0L, 50L), sweeps(failures = 1, failedRetryMs = 50, intervalMs = 60_000, withinMs = 59_000))
    }

    @Test
    fun `sweeps that keep failing are spaced further apart, and a good one goes back to the interval`() {
        assertEquals(
            listOf(0L, 100L, 300L, 700L, 60_700L),
            sweeps(failures = 3, failedRetryMs = 100, intervalMs = 60_000, withinMs = 60_700),
            "each failure in a row doubles the wait, and a sweep that completed waits its interval",
        )
    }

    @Test
    fun `a failing sweep never waits longer than the interval`() {
        assertEquals(listOf(0L, 50L, 100L), sweeps(failures = 3, failedRetryMs = 60_000, intervalMs = 50, withinMs = 100))
    }

    @Test
    fun `the lane looks behind a sweep whose pass failed`() =
        runBlocking {
            val asked = mutableListOf<Long>()
            val source =
                object : AliasMonitor.CandidateSource {
                    override suspend fun candidates() = listOf(a)

                    override suspend fun candidatesSince(since: Long): List<NormalizedRelayUrl> {
                        asked += since
                        return emptyList()
                    }

                    override val listsReadFromSec: Long = 5_000L
                }
            var fails = true
            val m = sourced(AliasMonitor.Pass { _, _ -> if (fails) error("the store cannot answer") else 0 }, source)

            m.runPass()
            m.runFastLane(1_000)
            fails = false
            m.runPass()
            m.runFastLane(1_000)

            assertEquals(listOf(1_000L, 5_000L), asked, "what a failed sweep read, it did not grade")
        }

    @Test
    fun `a sweep that throws unexpectedly does not end sweeping`() =
        runBlocking {
            val pass = Recording()
            val reads = AtomicInteger()
            val source =
                object : AliasMonitor.CandidateSource {
                    // The second read is the first sweep's, and outside every guard a pass has of its own.
                    override val progress: Processors.Handle?
                        get() = if (reads.incrementAndGet() == 2) throw IllegalStateException("the row broke") else null

                    override suspend fun candidates() = listOf(a, b)
                }
            val scope = CoroutineScope(Dispatchers.Default)
            try {
                AliasMonitor(listOf(pass), scope, intervalMs = 20, startupDelayMs = 0, emptyRetryMs = 20, source = source).start()

                withTimeout(5_000) { while (pass.calls.get() == 0) delay(10) }
            } finally {
                scope.cancel()
            }
        }

    @Test
    fun `a fast-lane window whose lists could not be read is looked at again`() =
        runTest {
            val asked = mutableListOf<Long>()
            val source =
                object : AliasMonitor.CandidateSource {
                    override suspend fun candidates() = emptyList<NormalizedRelayUrl>()

                    override suspend fun candidatesSince(since: Long): List<NormalizedRelayUrl> {
                        asked += since
                        if (asked.size == 1) throw IllegalStateException("the store cannot answer")
                        return emptyList()
                    }
                }
            // Over a second apart, so a window that moved on would start at a later second.
            AliasMonitor(
                emptyList(),
                backgroundScope,
                startupDelayMs = 0,
                emptyRetryMs = 60_000,
                source = source,
                fastLaneEveryMs = 1_100,
                fastLanePasses = listOf(Recording()),
                nowMs = { currentTime },
            ).start()
            advanceTimeBy(2_300)

            assertEquals(asked[0], asked[1], "the failed tick's window was skipped")
        }

    @Test
    fun `no two jobs overlap, and a clock that came due during a sweep runs once after it`(): Unit =
        runBlocking {
            val running = AtomicInteger()
            val overlaps = AtomicInteger()
            val ran = CopyOnWriteArrayList<String>()
            val sweeping = CompletableDeferred<Unit>()
            val release = CompletableDeferred<Unit>()

            suspend fun job(what: String) {
                if (running.incrementAndGet() > 1) overlaps.incrementAndGet()
                try {
                    ran += what
                    if (what == RunKind.SWEEP.label) {
                        sweeping.complete(Unit)
                        release.await()
                    }
                } finally {
                    running.decrementAndGet()
                }
            }
            val pass =
                object : AliasMonitor.Pass {
                    override suspend fun measure(
                        kind: RunKind,
                        candidates: List<NormalizedRelayUrl>,
                    ): Int {
                        job(kind.label)
                        return 0
                    }

                    override suspend fun flushPending(): Int {
                        job("retry")
                        return 0
                    }
                }
            val source =
                object : AliasMonitor.CandidateSource {
                    override suspend fun candidates() = listOf(a)

                    override suspend fun candidatesSince(since: Long) = listOf(b)
                }
            val scope = CoroutineScope(Dispatchers.Default)
            try {
                AliasMonitor(
                    listOf(pass),
                    scope,
                    intervalMs = 3_600_000,
                    startupDelayMs = 0,
                    source = source,
                    fastLaneEveryMs = PERIOD_MS,
                    fastLanePasses = listOf(pass),
                    retryEveryMs = PERIOD_MS,
                ).start()
                withTimeout(5_000) { sweeping.await() }
                // Many lane and retry periods go by while the sweep holds the scheduler.
                delay(PERIOD_MS * 10)
                assertEquals(listOf(RunKind.SWEEP.label), ran.toList(), "a job ran beside the sweep")

                release.complete(Unit)
                // Both clocks are overdue when the sweep ends, so they run back to back, the lane first;
                // each next tick is a full period after its run. The first three jobs are therefore the
                // sweep and one of each, however late a loaded machine runs them: a clock run once per
                // period it missed would put a second lane tick third. (It slept PERIOD_MS / 2 and read
                // the list, which a starved JVM had not finished filling: [sweep, fast lane].)
                withTimeout(5_000) { while (ran.size < 3) delay(5) }
                assertEquals(
                    listOf(RunKind.SWEEP.label, RunKind.FAST_LANE.label, "retry"),
                    ran.take(3),
                    "each clock that came due ran once after the sweep, not once per period it missed",
                )
            } finally {
                scope.cancel()
            }
            assertEquals(0, overlaps.get())
        }

    @Test
    fun `the next sweep's time is published from the start, and withdrawn while a sweep runs`(): Unit =
        runBlocking {
            val processors = Processors()
            val row = processors.of("aliasFold")
            val duringSweep = CompletableDeferred<Long?>()
            val pass =
                object : AliasMonitor.Pass {
                    override val progress = row

                    override suspend fun measure(
                        kind: RunKind,
                        candidates: List<NormalizedRelayUrl>,
                    ): Int {
                        duringSweep.complete(processors.snapshot().single().nextInSec)
                        return 0
                    }
                }
            val scope = CoroutineScope(Dispatchers.Default)
            try {
                val m = AliasMonitor(listOf(pass), scope, intervalMs = 3_600_000, startupDelayMs = 300, source = World(listOf(a)), retryEveryMs = null)
                m.start()
                assertTrue((processors.snapshot().single().nextInSec ?: -1) >= 0, "a boot waiting on its first sweep says when it is due")
                assertNull(withTimeout(5_000) { duringSweep.await() }, "a running sweep read as a late one")
                withTimeout(5_000) { while (processors.snapshot().single().nextInSec == null) delay(10) }
                assertTrue(processors.snapshot().single().nextInSec!! > 3_000, "the sweep after one with work is a whole interval away")
            } finally {
                scope.cancel()
            }
        }

    private companion object {
        const val PERIOD_MS = 100L
    }
}
