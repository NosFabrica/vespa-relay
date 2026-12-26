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
package com.nosfabrica.vespa.relay.mcp

import com.nosfabrica.vespa.eventstore.NostrSemanticsStore
import com.nosfabrica.vespa.eventstore.engine.memory.InMemoryEventIndex
import com.nosfabrica.vespa.relay.server.NostrRelayServer
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerSync
import io.ktor.http.Parameters
import io.ktor.http.Url
import io.ktor.http.parametersOf
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.jsonObject
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNotNull
import kotlin.test.assertNull

/** An export link reads back as the search that made it. */
class ExportLinkTest {
    private val relayUrl = RelayUrlNormalizer.normalize("ws://localhost:7777")
    private val relay = NostrRelayServer(NostrSemanticsStore(InMemoryEventIndex(), relay = relayUrl), relayUrl)
    private val mcp =
        RelayMcp(
            config = McpConfig(publicUrl = "https://search.example/mcp"),
            relay = relay,
            defaultLimit = 50,
            maxLimit = 5_000,
            groupings = null,
            expansionPerRead = 1_000,
        )
    private val observer = NostrSignerSync().pubKey

    @AfterTest
    fun tearDown() = relay.close()

    private fun refused(vararg params: Pair<String, String>) {
        val given: Parameters = parametersOf(*params.map { (k, v) -> k to listOf(v) }.toTypedArray())
        assertFailsWith<AgentQuery.Refused>("$given") { exportQuery(mcp, given) }
    }

    @Test
    fun `every part of a search survives its link`() {
        val searches =
            listOf(
                """{"query":"zaps & fees + 100% \"wäge\" #nostr","kinds":[1,30023],"limit":321,"since":"2026-01-02","until":"2026-03-04"}""",
                """{"query":"","limit":7}""",
                """{"query":"include:spam sort:recent","since":"2026-01-02T03:04Z"}""",
            )
        for (search in searches) {
            val args = Json.parseToJsonElement(search).jsonObject
            val asked = mcp.compile(args, CallContext(pathObserver = observer))
            val read = exportQuery(mcp, Url(assertNotNull(mcp.exportUrl(args, asked))).parameters)
            assertEquals(asked.filters, read.filters, search)
            assertEquals(asked.lens, read.lens, search)
            assertEquals(asked.limit, read.limit, search)
        }
    }

    @Test
    fun `a link is given up to the longest a server takes`() {
        // An é is six characters of a link and one of the query, which has a limit of its own.
        fun link(encoded: Int): String? {
            val args = Json.parseToJsonElement("""{"query":"${"é".repeat(encoded / 6)}${"a".repeat(encoded % 6)}"}""").jsonObject
            return mcp.exportUrl(args, mcp.compile(args, CallContext(pathObserver = observer)))
        }
        val fixed = assertNotNull(link(1)).length - 1
        assertEquals(MAX_LINK_CHARS, link(MAX_LINK_CHARS - fixed)?.length)
        assertNull(link(MAX_LINK_CHARS - fixed + 1))
    }

    @Test
    fun `a link edited into something else is refused`() {
        val q = "q" to "include:spam"
        refused("kinds" to "1")
        refused(q, "kinds" to "-1")
        refused(q, "kinds" to "1,one")
        refused(q, "limit" to "0")
        refused(q, "observer" to "alice")
        assertNull(exportQuery(mcp, parametersOf("q" to listOf("include:spam"), "kinds" to listOf(""))).kinds)
    }
}
