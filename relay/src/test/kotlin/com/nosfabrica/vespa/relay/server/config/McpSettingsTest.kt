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
package com.nosfabrica.vespa.relay.server.config

import com.vitorpamplona.quartz.nip19Bech32.entities.NPub
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNotNull
import kotlin.test.assertNull

/** `MCP_*`: off unless enabled, its defaults from the relay's own URL, and a value that does not parse stops the boot. */
class McpSettingsTest {
    private val hex = "be7bf5de068c1d842ed34a7c270507ec940f5ea51671cfd062a95e9d09420d0a"

    @Test
    fun `the MCP is off unless enabled and takes its defaults from the relay's own URL`() {
        assertNull(mcpFromEnv(emptyMap(), "https://search.example"))
        assertNull(mcpFromEnv(mapOf("MCP_ENABLED" to "false"), "https://search.example"))
        val on = assertNotNull(mcpFromEnv(mapOf("MCP_ENABLED" to "true"), "https://search.example/"))
        assertEquals("https://search.example/mcp", on.publicUrl)
        assertEquals("https://mcp.brainstorm.world", on.brainstormUrl)
        assertEquals(8, on.concurrency)
        assertEquals(2, on.deepConcurrency)
        assertEquals(2, on.clientConcurrency)
        assertEquals(2, on.exportConcurrency)
        assertEquals(0, on.trustedProxyHops)
        assertNull(on.defaultObserver)
    }

    @Test
    fun `the deep reads' bound defaults within the calls' bound`() {
        assertEquals(1, mcpFromEnv(mapOf("MCP_ENABLED" to "true", "MCP_CONCURRENCY" to "1"), "https://s.example")?.deepConcurrency)
        assertEquals(4, mcpFromEnv(mapOf("MCP_ENABLED" to "true", "MCP_DEEP_CONCURRENCY" to "4"), "https://s.example")?.deepConcurrency)
    }

    @Test
    fun `the default observer is taken as hex or as an npub and read as hex`() {
        val asHex = mcpFromEnv(mapOf("MCP_ENABLED" to "on", "MCP_DEFAULT_OBSERVER" to hex.uppercase()), "https://s.example")
        assertEquals(hex, asHex?.defaultObserver)
        val asNpub = mcpFromEnv(mapOf("MCP_ENABLED" to "on", "MCP_DEFAULT_OBSERVER" to NPub.create(hex)), "https://s.example")
        assertEquals(hex, asNpub?.defaultObserver)
    }

    @Test
    fun `an MCP setting that does not parse stops the boot`() {
        val refused =
            listOf(
                mapOf("MCP_ENABLED" to "maybe"),
                mapOf("MCP_ENABLED" to "true", "MCP_CONCURRENCY" to "0"),
                mapOf("MCP_ENABLED" to "true", "MCP_CONCURRENCY" to "eight"),
                mapOf("MCP_ENABLED" to "true", "MCP_DEEP_CONCURRENCY" to "0"),
                mapOf("MCP_ENABLED" to "true", "MCP_CONCURRENCY" to "4", "MCP_DEEP_CONCURRENCY" to "5"),
                mapOf("MCP_ENABLED" to "true", "MCP_CONCURRENCY" to "4", "MCP_CLIENT_CONCURRENCY" to "5"),
                mapOf("MCP_ENABLED" to "true", "MCP_EXPORT_CONCURRENCY" to "0"),
                mapOf("MCP_ENABLED" to "true", "MCP_TRUSTED_PROXY_HOPS" to "-1"),
                mapOf("MCP_ENABLED" to "true", "PULSE_SLOW_READ_MS" to "500"),
                mapOf("MCP_ENABLED" to "true", "MCP_DEFAULT_OBSERVER" to hex.dropLast(1)),
                mapOf("MCP_ENABLED" to "true", "MCP_PUBLIC_URL" to "search.example/mcp"),
                mapOf("MCP_ENABLED" to "true", "MCP_BRAINSTORM_URL" to "https://mcp.example/?x=1"),
            )
        for (env in refused) assertFailsWith<RuntimeException>("$env") { mcpFromEnv(env, "https://s.example") }
    }
}
