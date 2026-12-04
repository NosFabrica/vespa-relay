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
import io.ktor.client.request.options
import io.ktor.client.request.post
import io.ktor.client.request.request
import io.ktor.client.request.setBody
import io.ktor.client.statement.HttpResponse
import io.ktor.client.statement.bodyAsText
import io.ktor.http.ContentType
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpMethod
import io.ktor.http.HttpStatusCode
import io.ktor.http.contentType
import io.ktor.server.routing.routing
import io.ktor.server.testing.ApplicationTestBuilder
import io.ktor.server.testing.testApplication
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.withTimeout
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import java.io.File
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.seconds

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

    @Test
    fun `the card is valid and names this deployment's URLs with every version spoken`(): Unit =
        testApplication {
            serving(mcp(publicUrl = "https://staging.example/mcp"))
            val response = client.get(CARD_PATH)
            assertEquals(HttpStatusCode.OK, response.status)
            assertTrue(response.contentType()!!.match(ContentType.parse("application/mcp-server-card+json")), "${response.contentType()}")
            val text = response.bodyAsText()
            assertEquals(emptyList(), departures(cardSchema(), text, SpecificationVersion.DRAFT_2020_12))
            assertTrue(departures(cardSchema(), """{"name":"a/b","version":"1","description":"x"}""", SpecificationVersion.DRAFT_2020_12).isNotEmpty(), "a card without its schema URL is refused")
            val card = Json.parseToJsonElement(text).jsonObject
            assertEquals("https://static.modelcontextprotocol.io/schemas/v1/server-card.schema.json", card["\$schema"]!!.jsonPrimitive.content)
            for (key in listOf("name", "version", "description", "title", "websiteUrl", "repository", "icons")) assertEquals(McpMetadata.entry[key], card[key], key)
            assertNull(card["tools"], "a card lists no tools")
            val remotes = card["remotes"]!!.jsonArray.map { it.jsonObject }
            assertEquals(listOf("https://staging.example/mcp/{npub}", "https://staging.example/mcp"), remotes.map { it["url"]!!.jsonPrimitive.content })
            assertTrue(
                remotes[0]["variables"]!!
                    .jsonObject["npub"]!!
                    .jsonObject["isRequired"]!!
                    .jsonPrimitive.content == "true",
            )
            for (r in remotes) assertEquals(RelayMcp.PROTOCOL_VERSIONS, r["supportedProtocolVersions"]!!.jsonArray.map { it.jsonPrimitive.content })
        }

    @Test
    fun `the card is cached for an hour, revalidated by its tag, and readable from any origin`(): Unit =
        testApplication {
            serving()
            val first = client.get(CARD_PATH)
            assertEquals("public, max-age=3600", first.headers[HttpHeaders.CacheControl])
            val etag = assertNotNull(first.headers[HttpHeaders.ETag])
            assertCardCors(first)
            val again = client.get(CARD_PATH) { header(HttpHeaders.IfNoneMatch, etag) }
            assertEquals(HttpStatusCode.NotModified, again.status)
            assertEquals("", again.bodyAsText())
            assertEquals(etag, again.headers[HttpHeaders.ETag])
            assertEquals(HttpStatusCode.OK, client.get(CARD_PATH) { header(HttpHeaders.IfNoneMatch, "\"other\"") }.status)
            val crossOrigin = client.get(CARD_PATH) { header(HttpHeaders.Origin, "https://app.example") }
            assertEquals(listOf("*"), crossOrigin.headers.getAll(HttpHeaders.AccessControlAllowOrigin), "one Allow-Origin, never two")
            assertTrue(
                "ETag" in
                    crossOrigin.headers
                        .getAll(HttpHeaders.AccessControlExposeHeaders)
                        .orEmpty()
                        .joinToString(),
                "${crossOrigin.headers}",
            )
        }

    private fun assertCardCors(response: HttpResponse) {
        assertEquals("*", response.headers[HttpHeaders.AccessControlAllowOrigin])
        assertEquals("GET", response.headers[HttpHeaders.AccessControlAllowMethods])
        assertEquals("Content-Type, If-None-Match", response.headers[HttpHeaders.AccessControlAllowHeaders])
        assertEquals("ETag", response.headers[HttpHeaders.AccessControlExposeHeaders])
    }

    @Test
    fun `OPTIONS is answered, a browser's preflight passes, and any other method is a 405`(): Unit =
        testApplication {
            serving()
            val plain = client.options(CARD_PATH)
            assertEquals(HttpStatusCode.NoContent, plain.status)
            assertCardCors(plain)
            val preflight =
                client.options(CARD_PATH) {
                    header(HttpHeaders.Origin, "https://app.example")
                    header(HttpHeaders.AccessControlRequestMethod, "GET")
                    header(HttpHeaders.AccessControlRequestHeaders, "if-none-match")
                }
            assertTrue(preflight.status.value in 200..299, "${preflight.status}")
            assertEquals("*", preflight.headers[HttpHeaders.AccessControlAllowOrigin])
            for (method in listOf(HttpMethod.Post, HttpMethod.Put, HttpMethod.Delete, HttpMethod.Patch)) {
                val response = client.request(CARD_PATH) { this.method = method }
                assertEquals(HttpStatusCode.MethodNotAllowed, response.status, "$method")
                assertEquals("GET, OPTIONS", response.headers[HttpHeaders.Allow], "$method")
            }
        }

    @Test
    fun `the card takes no slot and leaves every other MCP URL as it was`(): Unit =
        testApplication {
            val started = CompletableDeferred<Unit>()
            val release = CompletableDeferred<Unit>()
            val holding =
                McpTool("hold", "Hold", "", ToolInput(emptyMap(), required = emptyList())) { _, _ ->
                    started.complete(Unit)
                    release.await()
                    ToolResult.text("held")
                }
            serving(mcp(toolsOf = { listOf(holding) }, concurrency = 1))
            coroutineScope {
                val call = async { client.rpc("tools/call", """{"name":"hold","arguments":{}}""") }
                withTimeout(10.seconds) { started.await() }
                assertEquals(HttpStatusCode.OK, client.get(CARD_PATH).status, "served while the only slot is held")
                release.complete(Unit)
                assertFalse(call.await().toString().contains("isError"))
            }
            assertEquals(HttpStatusCode.MethodNotAllowed, client.get("/mcp").status)
            assertEquals(HttpStatusCode.MethodNotAllowed, client.get("/mcp/npub1nope").status)
            assertEquals(HttpStatusCode.NotFound, client.post("/mcp/npub1nope") { setBody("{}") }.status)
            assertEquals(HttpStatusCode.NotFound, client.get("/mcp/server-card/x").status)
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
