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
package com.nosfabrica.vespa.relay.boot

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.cancel
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.yield
import java.io.File
import java.nio.file.Files
import java.util.Collections
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

/** What the relay starts behind its server, and what it leaves unstarted. */
class BackgroundWorkTest {
    private val dir: File = Files.createTempDirectory("background-work").toFile()

    @AfterTest
    fun tearDown() {
        dir.deleteRecursively()
    }

    private fun boot(vararg env: Pair<String, String>) = readSettings(mapOf("RELAY_URL" to "wss://relay.example") + env)

    @Test
    fun `the trust check waits for the reconcile, and each runs without the other`() =
        runBlocking {
            val ran = Collections.synchronizedList(mutableListOf<String>())
            val reconciled = CompletableDeferred<Unit>()
            val both = Job()
            launchTrustWork(CoroutineScope(coroutineContext + both), { reconciled.await().also { ran += "reconcile" } }, { ran += "verify" })
            repeat(3) { yield() }
            assertEquals(emptyList(), ran.toList(), "nothing is checked while the reconcile walks")
            reconciled.complete(Unit)
            both.children.forEach { it.join() }
            assertEquals(listOf("reconcile", "verify"), ran.toList())

            val alone = Job()
            launchTrustWork(CoroutineScope(coroutineContext + alone), null, { ran += "alone" })
            alone.children.forEach { it.join() }
            assertEquals("alone", ran.last())
            val none = Job()
            launchTrustWork(CoroutineScope(coroutineContext + none), null, null)
            assertEquals(0, none.children.count(), "switched off, nothing is launched")
            for (job in listOf(both, alone, none)) job.cancel()
        }

    @Test
    fun `with the statistics off no rollup is built, and the snapshot says whose choice that was`() {
        val scope = CoroutineScope(Job())
        try {
            val off = startStats(boot("STATS_INTERVAL_SECONDS" to "0"), scope) { error("a rollup was built") }
            assertContains(off.offBecause!!, "STATS_INTERVAL_SECONDS=0")
            val readOnly = startStats(boot("RELAY_READ_ONLY" to "true"), scope) { error("a rollup was built") }
            assertContains(readOnly.offBecause!!, "read-only")
        } finally {
            scope.cancel()
        }
    }

    @Test
    fun `bans are swept only where the relay writes and keeps a ban list, and its ledger is marked either way`() {
        val ledger = File(dir, "ledger")
        val admin = "RELAY_ADMIN_PUBKEYS" to ADMIN
        val ids = "BLOCKED_IDS_DIR" to ledger.path
        assertNull(startBanSweeper(boot("RELAY_READ_ONLY" to "true", admin)) { _, _ -> 0 })

        val unlisted = boot(ids)
        assertNull(startBanSweeper(unlisted) { _, _ -> 0 }, "no administrator, so no ban list to sweep")
        assertTrue(unlisted.blockedIds!!.relayWritesHere(), "the sync can tell the relay keeps this ledger")

        assertNotNull(startBanSweeper(boot(ids, admin)) { _, _ -> 0 }).close()
    }

    private companion object {
        /** The key whose secret is 1. */
        const val ADMIN = "npub10xlxvlhemja6c4dqv22uapctqupfhlxm9h8z3k2e72q4k9hcz7vqpkge6d"
    }
}
