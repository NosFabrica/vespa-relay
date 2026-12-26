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
package com.nosfabrica.vespa.relay.ingest

import com.nosfabrica.vespa.relay.blocked.BlockedId
import com.nosfabrica.vespa.relay.blocked.BlockedLedger
import com.nosfabrica.vespa.relay.blocked.LedgerCopy
import com.sun.net.httpserver.HttpServer
import com.vitorpamplona.quartz.nip01Core.crypto.KeyPair
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerInternal
import java.io.File
import java.io.IOException
import java.net.InetSocketAddress
import java.nio.file.Files
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

/** One round against a relay whose bans change while it runs. */
class BlockedIdsPollerTest {
    private val base = Files.createTempDirectory("blocked-poll").toFile()
    private val relay = BlockedLedger(File(base, "relay"), "relay", refreshMs = 0).apply { markRelay() }
    private val authors = listOf("a1", "b2", "c3").map { it.repeat(32) }

    /** Unblocked between the manifest and the ask for its ids. */
    @Volatile private var liftedMeanwhile: String? = null

    /** Whose ids the relay answers with an error. */
    @Volatile private var failing: String? = null

    private val server =
        HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0).apply {
            createContext("/blocked") { exchange ->
                val asked =
                    exchange.requestURI.path
                        .split('/')
                        .drop(2)
                if (asked.isEmpty()) {
                    val body = relay.manifest().toJson().toByteArray()
                    liftedMeanwhile?.let(relay::unblock)
                    exchange.sendResponseHeaders(200, body.size.toLong())
                    exchange.responseBody.use { it.write(body) }
                } else if (asked[0] == failing) {
                    exchange.sendResponseHeaders(500, -1)
                    exchange.close()
                } else if (relay.isUnder(asked[0], asked[1])) {
                    exchange.sendResponseHeaders(200, 0)
                    exchange.responseBody.use { relay.send(asked[0], emptyMap(), it) }
                } else {
                    exchange.sendResponseHeaders(404, -1)
                    exchange.close()
                }
            }
            start()
        }
    private val url = blockedIdsUrlFromEnv(mapOf(SYNC_BLOCKED_IDS_URL_ENV to "http://127.0.0.1:${server.address.port}", "BLOCKED_IDS_DIR" to "x"))!!

    @AfterTest
    fun clean() {
        server.stop(0)
        base.deleteRecursively()
    }

    @Test
    fun `an author unblocked during a round holds up no other and is no failure`() {
        for (author in authors) {
            relay.block(author)
            relay.record(author, listOf(BlockedId(author, 1_700_000_000, 1)))
        }
        for (lifted in authors) {
            val dir = File(base, "sync-$lifted")
            val state = LedgerCopy()
            val poller = BlockedIdsPoller(url, BlockedLedger(dir, "sync", refreshMs = 0, copy = state), state, NostrSignerInternal(KeyPair()))
            // The same files, read without waiting for the copy to be whole.
            val onDisk = BlockedLedger(dir, "test", refreshMs = 0)

            liftedMeanwhile = lifted
            poller.poll()
            assertFalse(state.whole, "one was not fetched, so the first copy is not whole")
            for (author in authors - lifted) assertEquals(1, onDisk.count(Filter(authors = listOf(author))), "$author without $lifted")

            liftedMeanwhile = null
            poller.poll()
            assertTrue(state.whole)
            assertNull(state.trouble)
            assertEquals((authors - lifted).toSet(), onDisk.blocked())

            relay.block(lifted)
            relay.record(lifted, listOf(BlockedId(lifted, 1_700_000_000, 1)))
        }
    }

    @Test
    fun `an author whose ids cannot be fetched fails the round and holds up no other`() {
        for (author in authors) {
            relay.block(author)
            relay.record(author, listOf(BlockedId(author, 1_700_000_000, 1)))
        }
        for (failed in authors) {
            val dir = File(base, "sync-failing-$failed")
            val state = LedgerCopy()
            val poller = BlockedIdsPoller(url, BlockedLedger(dir, "sync", refreshMs = 0, copy = state), state, NostrSignerInternal(KeyPair()))
            val onDisk = BlockedLedger(dir, "test", refreshMs = 0)

            failing = failed
            assertFailsWith<IOException> { poller.poll() }
            assertFalse(state.whole)
            for (author in authors - failed) assertEquals(1, onDisk.count(Filter(authors = listOf(author))), "$author after $failed failed")

            failing = null
            poller.poll()
            assertTrue(state.whole)
        }
    }
}
