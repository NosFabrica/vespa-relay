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
package com.nosfabrica.vespa.relay.server

import com.nosfabrica.vespa.relay.blocked.BlockedId
import com.nosfabrica.vespa.relay.blocked.BlockedLedger
import com.nosfabrica.vespa.relay.blocked.LedgerCopy
import com.nosfabrica.vespa.relay.ingest.BlockedIdsPoller
import com.nosfabrica.vespa.relay.ingest.blockedIdsUrlFromEnv
import com.vitorpamplona.quartz.nip01Core.crypto.KeyPair
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerInternal
import com.vitorpamplona.quartz.utils.Hex
import kotlinx.coroutines.runBlocking
import okhttp3.OkHttpClient
import okhttp3.Request
import java.io.File
import java.nio.file.Files
import java.security.MessageDigest
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

/** The sync's poller against the relay's listener, over a real socket: bans, ids and unbans arrive, and only for the relay's key. */
class BlockedIdsSiteTest {
    private val base = Files.createTempDirectory("blocked-site").toFile()
    private val relay = BlockedLedger(File(base, "relay"), "relay", refreshMs = 0)
    private val state = LedgerCopy()
    private val copy = BlockedLedger(File(base, "sync"), "sync", refreshMs = 0, copy = state)
    private val key = NostrSignerInternal(KeyPair())
    private val spammer = "a1".repeat(32)
    private val server = serveBlockedIds(0, relay, key.pubKey)
    private val port =
        runBlocking {
            server.engine
                .resolvedConnectors()
                .first()
                .port
        }
    private val url = blockedIdsUrlFromEnv(mapOf("SYNC_BLOCKED_IDS_URL" to "http://127.0.0.1:$port", "BLOCKED_IDS_DIR" to "x"))!!

    private fun entry(n: Int) = BlockedId(Hex.encode(MessageDigest.getInstance("SHA-256").digest("served-$n".toByteArray())), 1_700_000_000L + n * 50L, 1)

    private fun poller(signer: NostrSignerInternal = key) = BlockedIdsPoller(url, copy, state, signer, intervalMs = 20).start()

    private fun until(condition: () -> Boolean) {
        val deadline = System.nanoTime() + 20_000_000_000
        while (!condition()) {
            check(System.nanoTime() < deadline) { "never came: ${state.trouble}" }
            Thread.sleep(5)
        }
    }

    @AfterTest
    fun clean() {
        server.stop(0, 0)
        base.deleteRecursively()
    }

    @Test
    fun `a ban its ids and its lifting reach a sync that shares no disk`() {
        relay.markRelay()
        relay.block(spammer)
        relay.record(spammer, (1..30_000).map(::entry))
        poller().use { poller ->
            assertTrue(poller.awaitWhole(20))
            assertNull(copy.trouble())
            assertEquals(relay.entries(Filter()).map { it.id }.toSet(), copy.entries(Filter()).map { it.id }.toSet())
            for (n in 1..20) relay.record(spammer, listOf(entry(30_000 + n)))
            until { copy.count(Filter()) == 30_020 }
            relay.unblock(spammer)
            until { copy.blocked().isEmpty() }
        }
    }

    @Test
    fun `a relay whose ledger is not there is not a relay that blocks nobody`() {
        relay.markRelay()
        relay.block(spammer)
        poller().use { poller ->
            assertTrue(poller.awaitWhole(20))
            File(base, "relay").renameTo(File(base, "unmounted"))
            until { copy.trouble() != null }
            assertEquals(setOf(spammer), copy.blocked())
            File(base, "unmounted").renameTo(File(base, "relay"))
            until { copy.trouble() == null }
        }
    }

    @Test
    fun `another key copies nothing and the reconciles keep waiting`() {
        relay.markRelay()
        relay.block(spammer)
        poller(NostrSignerInternal(KeyPair())).use { poller ->
            until { "HTTP 401" in state.trouble.orEmpty() }
            assertFalse(poller.awaitWhole(0))
            assertTrue(copy.blocked().isEmpty())
        }
    }

    @Test
    fun `an unsigned ask is refused`() {
        relay.markRelay()
        for (path in listOf("blocked", "blocked/$spammer/${"0".repeat(32)}")) {
            val request =
                Request
                    .Builder()
                    .url("${url}$path")
                    .apply { if ('/' in path) post(okhttp3.RequestBody.EMPTY) }
                    .build()
            OkHttpClient().newCall(request).execute().use { assertEquals(401, it.code, path) }
        }
    }

    @Test
    fun `a listener that could serve nothing and a url with no directory stop the boot`() {
        val on = mapOf("BLOCKED_IDS_PORT" to "7782")
        assertEquals(7782, blockedIdsPortFromEnv(on, relay, key.pubKey))
        assertNull(blockedIdsPortFromEnv(emptyMap(), null, null))
        assertFailsWith<IllegalStateException> { blockedIdsPortFromEnv(on, null, key.pubKey) }
        assertFailsWith<IllegalStateException> { blockedIdsPortFromEnv(on, relay, null) }
        assertNull(blockedIdsUrlFromEnv(mapOf("SYNC_BLOCKED_IDS_URL" to " ")))
        assertFailsWith<IllegalStateException> { blockedIdsUrlFromEnv(mapOf("SYNC_BLOCKED_IDS_URL" to "http://relay:7782")) }
        for (bad in listOf("https://relay:7782", "ws://relay:7782", "relay:7782", "http://relay:7782/blocked")) {
            assertFailsWith<IllegalStateException>(bad) { blockedIdsUrlFromEnv(mapOf("SYNC_BLOCKED_IDS_URL" to bad, "BLOCKED_IDS_DIR" to "x")) }
        }
    }
}
