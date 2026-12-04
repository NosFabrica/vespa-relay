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

import com.networknt.schema.InputFormat
import com.networknt.schema.SchemaRegistry
import com.networknt.schema.SpecificationVersion
import com.nosfabrica.vespa.eventstore.NostrSemanticsStore
import com.nosfabrica.vespa.eventstore.engine.memory.InMemoryEventIndex
import com.nosfabrica.vespa.relay.server.NostrRelayServer
import com.nosfabrica.vespa.relay.web.installPageDefaults
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import io.ktor.client.HttpClient
import io.ktor.client.request.get
import io.ktor.client.request.header
import io.ktor.client.request.post
import io.ktor.client.request.setBody
import io.ktor.client.statement.bodyAsText
import io.ktor.http.ContentType
import io.ktor.http.HttpHeaders
import io.ktor.server.routing.routing
import io.ktor.server.testing.ApplicationTestBuilder
import io.ktor.server.testing.testApplication
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import java.io.File
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

/**
 * What the Relay MCP says about itself: `server.json` (its MCP Registry entry), `serverInfo` in each protocol version,
 * and the server card at `GET /mcp/server-card`. The two schemas under `test/resources/mcp` were fetched on 2026-12-04:
 * the registry's 2025-12-11 `server.schema.json`, and the server-card extension's generated `schema.json`
 * (modelcontextprotocol/experimental-ext-server-card), whose `$schema` URL does not resolve yet.
 */
class McpMetadataTest {
    private val relayUrl = RelayUrlNormalizer.normalize("ws://localhost:7777")
    private val relay = NostrRelayServer(NostrSemanticsStore(InMemoryEventIndex(), relay = relayUrl), relayUrl)

    @AfterTest
    fun tearDown() {
        relay.close()
    }

    private fun repoFile(name: String): File = assertNotNull(listOf(File("../$name"), File(name)).firstOrNull { it.isFile }, "$name is not where this test can read it")

    private fun resource(name: String): String = assertNotNull(javaClass.getResourceAsStream("/mcp/$name"), name).use { it.readBytes().decodeToString() }

    /** Where [instance] departs from [schema]: none is valid. */
    private fun departures(
        schema: String,
        instance: String,
        dialect: SpecificationVersion,
    ): List<String> =
        SchemaRegistry
            .withDefaultDialect(dialect)
            .getSchema(schema)
            .validate(instance, InputFormat.JSON)
            .map { "${it.instanceLocation}: ${it.message}" }

    /** The card schema holds only `$defs`; a card is its `ServerCard`. */
    private fun cardSchema(): String {
        val defs = Json.parseToJsonElement(resource("server-card.schema.json")).jsonObject
        return JsonObject(defs + ("\$ref" to Json.parseToJsonElement("\"#/\$defs/ServerCard\""))).toString()
    }

    private fun mcp(
        publicUrl: String = "https://relay.example/mcp",
        toolsOf: (RelayMcp) -> List<McpTool> = ::eventsTools,
        concurrency: Int = McpConfig.DEFAULT_CONCURRENCY,
    ) = RelayMcp(
        config = McpConfig(concurrency = concurrency, clientConcurrency = concurrency, publicUrl = publicUrl),
        relay = relay,
        defaultLimit = 50,
        maxLimit = 5_000,
        groupings = null,
        expansionPerRead = 1_000,
        log = {},
        toolsOf = toolsOf,
    )

    /** The MCP as the relay's port serves it: behind the site's CORS, compression and security headers. */
    private fun ApplicationTestBuilder.serving(mcp: RelayMcp = mcp()) =
        application {
            installPageDefaults()
            routing { relayMcp(mcp) }
        }

    private suspend fun HttpClient.rpc(
        method: String,
        params: String,
        modern: Boolean = false,
    ): JsonObject =
        Json
            .parseToJsonElement(
                post("/mcp") {
                    header(HttpHeaders.ContentType, "application/json")
                    if (modern) {
                        header("MCP-Protocol-Version", "2026-07-28")
                        header("Mcp-Method", method)
                    }
                    setBody("""{"jsonrpc":"2.0","id":1,"method":"$method","params":$params}""")
                }.bodyAsText(),
            ).jsonObject["result"]!!
            .jsonObject

    @Test
    fun `server json is a valid registry entry at the root and the jar carries it whole`() {
        val text = repoFile("server.json").readText()
        val schema = resource("registry-server.schema-2025-12-11.json")
        val entry = Json.parseToJsonElement(text).jsonObject
        assertEquals(Json.parseToJsonElement(schema).jsonObject["\$id"], entry["\$schema"])
        assertEquals(emptyList(), departures(schema, text, SpecificationVersion.DRAFT_7))
        assertTrue(departures(schema, """{"name":"no-slash","description":"x","version":"1"}""", SpecificationVersion.DRAFT_7).isNotEmpty(), "the schema refuses a bad entry")
        assertTrue(entry["description"]!!.jsonPrimitive.content.length <= 100)
        assertEquals(entry, McpMetadata.entry, "the jar's copy is the root file")
    }

    @Test
    fun `the image is built with server json in it`() {
        val ignored = repoFile(".dockerignore").readLines().map { it.trim() }.filter { it.isNotEmpty() && !it.startsWith("#") }
        val matches = ignored.map { FileSystemGlob(it) }.filter { it.matches("server.json") }
        assertEquals(emptyList(), matches.map { it.pattern }, ".dockerignore must not leave server.json out of the build context")
        assertTrue("COPY . ." in repoFile("Dockerfile").readText())
    }

    @Test
    fun `serverInfo reads server json and carries what each version's schema has`(): Unit =
        testApplication {
            serving()
            val entry = McpMetadata.entry
            for ((version, described) in listOf("2025-03-26" to false, "2025-06-18" to false, "2025-11-25" to true)) {
                val info = client.rpc("initialize", """{"protocolVersion":"$version"}""")["serverInfo"]!!.jsonObject
                assertEquals("brainstorm-relay", info["name"]!!.jsonPrimitive.content)
                assertEquals(entry["title"], info["title"])
                assertEquals(entry["version"], info["version"], "serverInfo's version is the registry entry's")
                for (key in listOf("description", "websiteUrl", "icons")) assertEquals(if (described) entry[key] else null, info[key], "$version $key")
            }
            val discover = client.rpc("server/discover", """{"_meta":{"io.modelcontextprotocol/protocolVersion":"2026-07-28","io.modelcontextprotocol/clientCapabilities":{}}}""", modern = true)
            val info = discover["_meta"]!!.jsonObject["io.modelcontextprotocol/serverInfo"]!!.jsonObject
            assertEquals(McpMetadata.serverInfo("2026-07-28"), info)
            assertEquals(
                "https://brainstorm.world/favicon-192.png",
                info["icons"]!!
                    .jsonArray[0]
                    .jsonObject["src"]!!
                    .jsonPrimitive.content,
            )
            assertEquals("https://brainstorm.world/developers/mcp", info["websiteUrl"]!!.jsonPrimitive.content)
        }
}

/** A `.dockerignore` line as Docker reads one, enough for the file names at the root: `*` and `?` within a name, `**` across. */
private class FileSystemGlob(
    val pattern: String,
) {
    private val regex =
        Regex(
            pattern
                .removePrefix("/")
                .split("**")
                .joinToString(".*") { part -> part.split('*').joinToString("[^/]*") { Regex.escape(it).replace("?", "\\E[^/]\\Q") } },
        )

    fun matches(path: String) = regex.matches(path)
}
