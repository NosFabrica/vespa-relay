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
package com.nosfabrica.vespa.relay.maintenance

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.TestScope
import kotlinx.coroutines.test.currentTime
import kotlinx.coroutines.test.runTest
import java.io.File
import java.nio.file.Files
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

@OptIn(ExperimentalCoroutinesApi::class)
class AddressKeyMoveTest {
    private val dir: File = Files.createTempDirectory("address-keys").toFile()
    private val files = MoveFiles(File(dir, "address-keys.json"))
    private val said = ArrayList<String>()

    @AfterTest
    fun tearDown() {
        dir.deleteRecursively()
    }

    private fun TestScope.mover(
        ready: suspend ((String) -> Unit) -> Unit = {},
        move: suspend ((Long) -> Unit) -> Unit,
    ) = AddressKeyMover(files, move, ready, now = { currentTime }, log = { said += it })

    @Test
    fun `nothing moves until it is asked for, and it is then moved once`() =
        runTest {
            var runs = 0
            val relay =
                backgroundScope.launch {
                    mover {
                        runs++
                        it(500)
                    }.watch()
                }
            delay(60_000)
            assertEquals(0, runs)
            files.want()
            delay(60_000)
            assertEquals(1, runs)
            assertFalse(files.wanted, "a finished move is not asked for again at the next boot")
            assertEquals(MoveProgress.State.DONE, files.progress()?.state)
            assertEquals(500, files.progress()?.moved)
            relay.cancel()
        }

    @Test
    fun `a relay that dies mid-move goes on at its next boot, and counts on`() =
        runTest {
            files.want()
            val first =
                launch {
                    mover {
                        it(700)
                        awaitCancellation()
                    }.watch()
                }
            delay(60_000)
            first.cancel()
            first.join()
            assertTrue(files.wanted, "a restart is not a stop")
            backgroundScope.launch { mover { it(300) }.watch() }
            delay(60_000)
            val progress = assertNotNull(files.progress())
            assertEquals(MoveProgress.State.DONE, progress.state)
            assertEquals(1_000, progress.moved)
            assertEquals(2, progress.runs)
        }

    @Test
    fun `a run that fails is run again until one succeeds`() =
        runTest {
            files.want()
            var runs = 0
            backgroundScope.launch {
                mover {
                    it(100)
                    if (++runs < 3) error("a node went away")
                }.watch()
            }
            delay(10_000)
            assertEquals(MoveProgress.State.RETRYING, files.progress()?.state)
            assertEquals("a node went away", files.progress()?.detail)
            delay(600_000)
            assertEquals(3, runs)
            assertEquals(300, files.progress()?.moved)
            assertEquals(MoveProgress.State.DONE, files.progress()?.state)
        }

    @Test
    fun `stopped, the run ends, and a restart leaves it so`() =
        runTest {
            files.want()
            var running = false
            val relay =
                launch {
                    mover {
                        running = true
                        it(5)
                        try {
                            awaitCancellation()
                        } finally {
                            running = false
                        }
                    }.watch()
                }
            delay(10_000)
            assertTrue(running)
            files.unwant()
            delay(10_000)
            assertFalse(running)
            assertEquals(MoveProgress.State.STOPPED, files.progress()?.state)
            relay.cancel()
            backgroundScope.launch { mover { error("nobody asked") }.watch() }
            delay(60_000)
            assertEquals(MoveProgress.State.STOPPED, files.progress()?.state)
            assertEquals(5, files.progress()?.moved)
        }

    @Test
    fun `it waits for what must go first, says so, and is not taken for a dead relay`() =
        runTest {
            files.want()
            val reindexed = CompletableDeferred<Unit>()
            var runs = 0
            backgroundScope.launch {
                mover(ready = { waitingFor ->
                    waitingFor("the reindex goes first")
                    reindexed.await()
                }) { runs++ }.watch()
            }
            delay(3_600_000)
            assertEquals(0, runs)
            assertEquals("the reindex goes first", files.progress()?.detail)
            assertTrue(currentTime - assertNotNull(files.progress()).updatedAt <= 4_000)
            reindexed.complete(Unit)
            delay(10_000)
            assertEquals(1, runs)
        }

    @Test
    fun `the rate is of the last minutes, and pages that land out of order do not lower the count`() =
        runTest {
            files.want()
            backgroundScope.launch {
                mover { onMoved ->
                    delay(600_000)
                    for (n in 1..600) {
                        delay(1_000)
                        onMoved(n * 1_000L)
                        onMoved(n * 1_000L - 500)
                    }
                    awaitCancellation()
                }.watch()
            }
            delay(1_100_000)
            val progress = assertNotNull(files.progress())
            assertEquals(1_000.0, assertNotNull(progress.perSecond), 20.0)
            assertTrue(progress.moved in 490_000..500_000, "${progress.moved}")
        }

    @Test
    fun `the notice a run begins with does not lower its rate`() {
        val rate = MoveRate()
        for (s in 0..180L) assertNull(rate.at(s * 1_000, 0))
        for (s in 1..20L) rate.at((180 + s) * 1_000, s * 1_000)
        assertEquals(1_000.0, assertNotNull(rate.at(201_000, 21_000)), 1.0)
    }

    @Test
    fun `a state directory that cannot be written stops no move`() =
        runTest {
            files.want()
            // The progress file's own path is a directory, so no save works.
            assertTrue(files.progressFile.mkdirs() && File(files.progressFile, "x").createNewFile())
            var runs = 0
            backgroundScope.launch { mover { runs++ }.watch() }
            delay(60_000)
            assertEquals(1, runs)
            assertEquals(1, said.count { "cannot write" in it }, "said once: $said")
        }

    @Test
    fun `a progress file that cannot be read is none`() {
        assertNull(files.progress())
        files.progressFile.writeText("{\"state\":")
        assertNull(files.progress())
        val progress = MoveProgress(MoveProgress.State.RUNNING, "quoted \"why\"", 3, 12, 34, 5.5, 6)
        files.save(progress)
        assertEquals(progress, files.progress())
    }

    private fun look(
        stage: KeyingStage?,
        wanted: Boolean = false,
        progress: MoveProgress? = null,
        held: String? = null,
    ) = MoveLook(stage, wanted, progress, held, listOf("c0" to 0.7512), now = 1_000_000)

    private fun MoveLook.next() = lines().last().removePrefix("next: ")

    @Test
    fun `status says what to do next`() {
        val moving = MoveProgress(MoveProgress.State.RUNNING, runs = 1, moved = 5_000, spentMs = 10_000, perSecond = 700.0, updatedAt = 999_000)
        assertContains(look(KeyingStage.EVENT_IDS).next(), "Run start")
        assertContains(look(KeyingStage.MOVING).next(), "UNFINISHED")
        assertContains(look(KeyingStage.PREPARING).next(), "UNFINISHED")
        assertContains(look(KeyingStage.MOVING, wanted = true, progress = moving).next(), "wait")
        assertContains(look(KeyingStage.MOVING, wanted = true, progress = moving, held = "a node is away").next(), "no longer held")
        assertContains(look(KeyingStage.MOVING, wanted = true, progress = moving.copy(updatedAt = 1)).next(), "relay is up")
        assertContains(look(KeyingStage.MOVING, wanted = true).next(), "relay is up")
        assertContains(look(KeyingStage.ADDRESSES).next(), "done")
        assertFalse("Run start" in look(null).next(), "a stage that was not read is not one that has not begun")

        val lines = look(KeyingStage.MOVING, wanted = true, progress = moving).lines()
        assertContains(lines, "moved: 5000 events in 1 run(s) and 0:10, 700 a second over the last five minutes at most, 500 a second on average, notices and the end walk included")
        assertContains(lines, "memory: c0 75.1% of what proton may use")
    }

    @Test
    fun `start is refused while writes are held, a node is away or Vespa may compact`() {
        assertContains(assertNotNull(look(KeyingStage.EVENT_IDS, held = "a compaction").notReady()), "a compaction")
        assertNotNull(look(null).notReady())
        assertNull(look(KeyingStage.EVENT_IDS).notReady())
        assertNull(look(KeyingStage.MOVING).notReady(), "an unfinished move is gone on with")

        fun slots(
            allowed: Double = 1.0,
            converged: Boolean = true,
            node: SlotNode = SlotNode("c0"),
        ) = slotsRefusal(SlotReport(allowed, converged, listOf(node)))
        assertNull(slots())
        assertNull(slots(node = SlotNode("c0", unread = "no route from here")), "one Vespa itself has, and only this process cannot reach")
        assertContains(assertNotNull(slots(converged = false, node = SlotNode("c0", unread = "refused"))), "c0")
        assertContains(assertNotNull(slots(allowed = 0.05)), "compacting")
        assertContains(assertNotNull(slots(node = SlotNode("c0", compacting = true))), "compacting")
    }
}
