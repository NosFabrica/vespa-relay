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

import java.io.ByteArrayOutputStream
import java.io.PrintStream
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

/** What the whole environment resolves to: what one setting decides about another, and what the boot says of a setting that does nothing. */
class BootSettingsTest {
    private val base = mapOf("RELAY_URL" to "wss://relay.example")

    /** The settings read from [env] over the required ones, and what reading them printed. */
    private fun read(vararg env: Pair<String, String>): Pair<Boot, String> {
        val said = ByteArrayOutputStream()
        val err = System.err
        System.setErr(PrintStream(said, true))
        return try {
            readSettings(base + env) to said.toString()
        } finally {
            System.setErr(err)
        }
    }

    @Test
    fun `with only a relay url the relay writes, serves both planes natively and keeps no administrator`() {
        val (boot, _) = read()
        assertFalse(boot.readOnly)
        assertTrue(boot.autoDeploy && boot.switches.trustReconcile)
        assertEquals("http://localhost:8080", boot.vespaUrl)
        assertEquals(7777, boot.port)
        assertTrue(boot.nativeWebSocket && boot.websocketCompression)
        assertNull(boot.banStore, "no administrator, no ban list")
        assertNull(boot.pulse.guard, "no pulse port, no pulse page")
    }

    @Test
    fun `a read-only relay resolves to nothing that writes, and says what it leaves out`() {
        val (boot, said) = read("RELAY_READ_ONLY" to "true", "RELAY_ADMIN_PUBKEYS" to ADMIN, "RELAY_INGEST_BATCH" to "100")
        assertTrue(boot.readOnly)
        assertFalse(boot.autoDeploy || boot.switches.trustReconcile)
        assertEquals(0L, boot.stats.chartsSeconds)
        assertEquals(0L, boot.expirationSweepSeconds)
        assertEquals(true, boot.limits.restrictedWrites, "NIP-11 says it takes no writes")
        assertContains(said, "RELAY_INGEST_BATCH configure the write path and do nothing")
        assertContains(said, "no NIP-86 admin rpc here")
    }

    @Test
    fun `a setting whose feature is off is named rather than silently inert`() {
        val (boot, said) =
            read("NATIVE_WEBSOCKET" to "false", "WEBSOCKET_COMPRESSION" to "true", "HTTP_RELAY" to "false", "HTTP_RELAY_TOTAL" to "9", "ORE_CONCURRENCY" to "2", "MCP_CONCURRENCY" to "2")
        assertFalse(boot.websocketCompression, "Ktor's path does not compress")
        assertNull(boot.httpRelay)
        assertNull(boot.openRanking)
        assertNull(boot.mcp)
        for (key in listOf("WEBSOCKET_COMPRESSION", "HTTP_RELAY_TOTAL", "ORE_CONCURRENCY", "MCP_CONCURRENCY")) {
            assertNotNull(said.lines().singleOrNull { key in it && "nothing" in it }, "$key: $said")
        }
    }

    @Test
    fun `a pulse port with no administrator stops the boot`() {
        assertFailsWith<IllegalStateException> { read("PULSE_PORT" to "7790") }
        assertNotNull(read("PULSE_PORT" to "7790", "RELAY_ADMIN_PUBKEYS" to ADMIN).first.pulse.guard)
    }

    private companion object {
        /** The key whose secret is 1. */
        const val ADMIN = "npub10xlxvlhemja6c4dqv22uapctqupfhlxm9h8z3k2e72q4k9hcz7vqpkge6d"
    }
}
