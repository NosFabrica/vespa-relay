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
package com.nosfabrica.vespa.relay.sync

import com.nosfabrica.vespa.relay.blocked.BlockedLedger
import com.nosfabrica.vespa.relay.blocked.LedgerCopy
import com.nosfabrica.vespa.relay.config.RouterConfigLoader
import com.vitorpamplona.quartz.nip01Core.crypto.KeyPair
import com.vitorpamplona.quartz.nip19Bech32.toNpub
import com.vitorpamplona.quartz.nip19Bech32.toNsec
import java.nio.file.Files
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

/** What a boot refuses before it touches the network, and what an unset variable means. */
class SyncSettingsTest {
    private val key = KeyPair()
    private val env =
        mapOf(
            "RELAY_URL" to "wss://here.example",
            "RELAY_NSEC" to key.privKey!!.toNsec(),
            "SYNC_CONFIG" to stream("wss://up.example"),
        )

    private fun stream(url: String) = """streams { notes { dir = "down", filter = { "kinds": [1] }, urls = [ "$url" ] } }"""

    private fun refusal(env: Map<String, String>): String = assertFailsWith<IllegalStateException> { SyncSettings.fromEnv(env) }.message.orEmpty()

    @Test
    fun `the required three are enough, and each one missing is refused by name`() {
        val settings = SyncSettings.fromEnv(env)

        assertEquals("wss://here.example/", settings.relayUrl.url)
        assertEquals(7778, settings.statusPort)
        assertEquals(30L, settings.statusEverySeconds)
        assertNull(settings.blockedIdsUrl)
        for (name in env.keys) assertTrue(name in refusal(env - name), name)
    }

    @Test
    fun `a hidden service with no Tor proxy is refused, not left mirroring nothing`() {
        val onion = env + ("SYNC_CONFIG" to stream("ws://${"a".repeat(56)}.onion"))

        assertTrue("SYNC_TOR_SOCKS" in refusal(onion))
        assertNotNull(SyncSettings.fromEnv(onion + ("SYNC_TOR_SOCKS" to "tor:9050")).torSettings)
    }

    @Test
    fun `no pulse page unless a port asks for one, and then only with somebody to serve`() {
        assertNull(PulsePageSettings.fromEnv(emptyMap()).guard)

        val on = mapOf("SYNC_PULSE_PORT" to "7790")
        assertFailsWith<IllegalStateException> { PulsePageSettings.fromEnv(on) }
        assertNotNull(PulsePageSettings.fromEnv(on + ("SYNC_PULSE_PUBLIC" to "true")).guard)
        assertNotNull(PulsePageSettings.fromEnv(on + ("RELAY_ADMIN_PUBKEYS" to key.pubKey.toNpub())).guard)
    }

    @Test
    fun `a ledger copied over http is refused in the directory the relay writes`() {
        val dir = Files.createTempDirectory("blocked").toFile()
        try {
            val env = mapOf("BLOCKED_IDS_DIR" to dir.path)
            assertNotNull(blockedLedgerFromEnv(env, LedgerCopy()))

            BlockedLedger(dir, "relay").markRelay()
            assertNotNull(blockedLedgerFromEnv(env, copy = null), "shared, it is the directory to use")
            assertFailsWith<IllegalStateException> { blockedLedgerFromEnv(env, LedgerCopy()) }
        } finally {
            dir.deleteRecursively()
        }
    }

    @Test
    fun `the boot line counts what each plane mirrors`() {
        val config =
            RouterConfigLoader.parse(
                """
                streams {
                    pinned { dir = "down", filter = { "kinds": [1] }, urls = [ "wss://a.example", "wss://b.example" ] }
                    found { dir = "down", filter = { "kinds": [1] }, relaySource = [ { filter = { "kinds": [30166] } } ] }
                    push { dir = "up", filter = { "kinds": [1] }, urls = [ "wss://c.example" ] }
                }
                """.trimIndent(),
            )

        assertEquals(
            "router: 2 down stream(s) on the pool (2 declared relay(s)) + 1 up relay(s); up every 300s; 1 dynamic stream(s): found (1 source(s))",
            SyncEngine.streamsLine(config),
        )
    }
}
