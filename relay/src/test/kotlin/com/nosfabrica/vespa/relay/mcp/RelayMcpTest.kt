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

import com.nosfabrica.vespa.eventstore.EngineReads
import com.nosfabrica.vespa.eventstore.NostrSemanticsStore
import com.nosfabrica.vespa.eventstore.ReadDeadline
import com.nosfabrica.vespa.eventstore.ScoredSearch
import com.nosfabrica.vespa.eventstore.TrustChain
import com.nosfabrica.vespa.eventstore.engine.EventIndex
import com.nosfabrica.vespa.eventstore.engine.ServedDegraded
import com.nosfabrica.vespa.eventstore.engine.client.PartialAnswer
import com.nosfabrica.vespa.eventstore.engine.doc.EventDoc
import com.nosfabrica.vespa.eventstore.engine.memory.InMemoryEventIndex
import com.nosfabrica.vespa.eventstore.engine.query.EventQuery
import com.nosfabrica.vespa.eventstore.engine.query.EventYql
import com.nosfabrica.vespa.relay.maintenance.StatsQueries
import com.nosfabrica.vespa.relay.maintenance.StatsYql
import com.nosfabrica.vespa.relay.pressure.ServingPressure
import com.nosfabrica.vespa.relay.server.NostrRelayServer
import com.nosfabrica.vespa.relay.server.ScoredProfileSearch
import com.nosfabrica.vespa.relay.server.config.defaultRelayLimits
import com.nosfabrica.vespa.relay.server.config.mcpFromEnv
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import com.vitorpamplona.quartz.nip01Core.relay.server.policies.RelayLimits
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerSync
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import com.vitorpamplona.quartz.nip01Core.store.RawEvent
import com.vitorpamplona.quartz.nip19Bech32.entities.NAddress
import com.vitorpamplona.quartz.nip19Bech32.entities.NEvent
import com.vitorpamplona.quartz.nip19Bech32.entities.NNote
import com.vitorpamplona.quartz.nip19Bech32.entities.NPub
import io.ktor.client.HttpClient
import io.ktor.client.request.get
import io.ktor.client.request.header
import io.ktor.client.request.post
import io.ktor.client.request.setBody
import io.ktor.client.statement.HttpResponse
import io.ktor.client.statement.bodyAsText
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpStatusCode
import io.ktor.server.routing.routing
import io.ktor.server.testing.ApplicationTestBuilder
import io.ktor.server.testing.testApplication
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.boolean
import kotlinx.serialization.json.booleanOrNull
import kotlinx.serialization.json.int
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.long
import kotlinx.serialization.json.longOrNull
import java.net.URLEncoder
import java.util.Collections
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlin.test.fail
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.nanoseconds
import kotlin.time.Duration.Companion.seconds

/** The Relay MCP over a real relay session and an in-memory store: what an agent sends, and what it is told. */
class RelayMcpTest {
    private val relayUrl = RelayUrlNormalizer.normalize("ws://localhost:7777")

    /** Records the lens each ranked read ran through; a read for [STALLED_KIND] never answers. */
    private class RecordingIndex : EventIndex {
        val inner = InMemoryEventIndex()
        val observers: MutableList<String?> = Collections.synchronizedList(mutableListOf<String?>())

        /** The engine reads made, the documents they returned, and the most any one asked for. */
        val reads = AtomicInteger()
        val docs = AtomicInteger()
        val largestAsk = AtomicInteger()

        /** Reads of [STALLED_KIND] that reached the engine, so hold every slot their call took. */
        val stalled = AtomicInteger()

        /** Part of the cluster is unreachable: a read that takes part of the index is served from it and marked, and any other fails. */
        @Volatile var down = false

        override suspend fun get(id: String) = inner.get(id)

        override suspend fun put(doc: EventDoc) = inner.put(doc)

        override suspend fun remove(id: String) = inner.remove(id)

        override suspend fun search(query: EventQuery): List<EventDoc> {
            if (query.kinds.contains(STALLED_KIND) == true) {
                stalled.incrementAndGet()
                awaitCancellation()
            }
            if ((query.search != null || query.ranking != null) && query.ranking != EventYql.RANK_UNRANKED) observers += query.observer
            if (down) {
                if (!query.acceptsPartial) throw PartialAnswer("vespa searched only 75% of the corpus (non-ideal-state)", "non-ideal-state")
                ServedDegraded.markCurrent()
            }
            query.limit?.let { asked -> largestAsk.accumulateAndGet(asked, ::maxOf) }
            return inner.search(query).also {
                reads.incrementAndGet()
                docs.addAndGet(it.size)
            }
        }

        override suspend fun count(query: EventQuery) = inner.count(query)

        override suspend fun countByAuthor(query: EventQuery) = inner.countByAuthor(query)

        override fun close() {}
    }

    private val index = RecordingIndex()
    private val alice = NostrSignerSync()
    private val bob = NostrSignerSync()
    private val house = "e".repeat(64)
    private val relays = mutableListOf<NostrRelayServer>()

    /**
     * A store whose reads of [SLOW_KIND] (and COUNTs) take [slow] first, whose reads of [TRICKLE_KIND] send what they
     * hold and never end, and whose kind-0 reads never answer while [namesStall].
     */
    private class SlowStore(
        private val inner: IEventStore,
    ) : IEventStore by inner {
        @Volatile var slow: Duration = 2.seconds

        @Volatile var namesStall = false

        /** The engine limit each read ran under, null for none. */
        val deadlines: MutableList<Duration?> = Collections.synchronizedList(mutableListOf<Duration?>())

        /** Reads of [SLOW_KIND] that reached the store. */
        val slowStarted = AtomicInteger()

        override suspend fun rawQuery(
            filters: List<Filter>,
            onEach: (RawEvent) -> Unit,
        ) {
            deadlines += currentCoroutineContext()[ReadDeadline]?.timeout
            val kinds = filters.flatMap { it.kinds.orEmpty() }
            if (namesStall && kinds == listOf(0)) awaitCancellation()
            if (SLOW_KIND in kinds) {
                slowStarted.incrementAndGet()
                delay(slow)
            }
            inner.rawQuery(filters, onEach)
            if (TRICKLE_KIND in kinds) awaitCancellation()
        }

        override suspend fun count(filters: List<Filter>): Int {
            if (filters.any { SLOW_KIND in it.kinds.orEmpty() }) delay(slow)
            return inner.count(filters)
        }
    }

    private val store = SlowStore(NostrSemanticsStore(index, relay = relayUrl))

    private fun relay(limits: RelayLimits = defaultRelayLimits()): NostrRelayServer = NostrRelayServer(store, relayUrl, limits = limits).also { relays += it }

    @AfterTest
    fun tearDown() {
        relays.forEach { it.close() }
    }

    private fun mcp(
        relay: NostrRelayServer = relay(),
        concurrency: Int = 4,
        deepConcurrency: Int = 2,
        clientConcurrency: Int = concurrency,
        groupings: StatsQueries? = null,
        maxLimit: Int = 5_000,
        lingerMax: Duration = 2.seconds,
        readBytes: Long = READ_BYTES,
        slotWait: Duration = 200.milliseconds,
        callDeadline: Duration = 5.seconds,
        trustedProxyHops: Int = 0,
        trustChain: (suspend (String) -> TrustChain?)? = null,
        profiles: ScoredProfileSearch? = null,
        slowSearch: Duration = RelayMcp.SLOW_SEARCH,
        pressure: ServingPressure? = null,
        config: McpConfig =
            McpConfig(
                concurrency = concurrency,
                deepConcurrency = deepConcurrency,
                clientConcurrency = clientConcurrency,
                exportConcurrency = concurrency,
                trustedProxyHops = trustedProxyHops,
                publicUrl = "https://search.example/mcp",
            ),
    ) = RelayMcp(
        config = config,
        relay = relay,
        defaultLimit = 50,
        maxLimit = maxLimit,
        groupings = groupings,
        expansionPerRead = 1_000,
        slotWait = slotWait,
        callDeadline = callDeadline,
        exportDeadline = 5.seconds,
        lingerMax = lingerMax,
        readBytes = readBytes,
        trustChain = trustChain,
        profiles = profiles,
        slowSearch = slowSearch,
        pressure = pressure,
        log = {},
    )

    private fun publish(
        relay: NostrRelayServer,
        vararg events: Event,
    ) {
        val out = Collections.synchronizedList(mutableListOf<String>())
        val session = relay.connect { out.add(it) }
        try {
            runBlocking { events.forEach { session.receive("""["EVENT",${it.toJson()}]""") } }
            val deadline = System.currentTimeMillis() + 10_000
            while (synchronized(out) { out.count { it.startsWith("""["OK"""") } } < events.size) {
                if (System.currentTimeMillis() > deadline) fail("the events were never stored: $out")
                Thread.sleep(20)
            }
            assertTrue(synchronized(out) { out.none { it.contains(",false,") } }, "a publish was refused: $out")
        } finally {
            session.close()
        }
    }

    private fun note(
        by: NostrSignerSync,
        content: String,
        at: Long = 1_764_000_000L,
        tags: Array<Array<String>> = emptyArray(),
        kind: Int = 1,
    ) = by.sign<Event>(at, kind, tags, content)

    /** Waits, at most 10 s, until [n] reads of [STALLED_KIND] have reached the engine: their calls hold their slots from then on. */
    private suspend fun untilStalled(n: Int = 1) {
        withTimeout(10.seconds) { while (index.stalled.get() < n) delay(10) }
    }

    /** Waits, at most 10 s, until a read of [SLOW_KIND] has reached the store: its call holds its slots from then on. */
    private suspend fun untilSlowStarted() {
        withTimeout(10.seconds) { while (store.slowStarted.get() == 0) delay(10) }
    }

    private fun ApplicationTestBuilder.serving(mcp: RelayMcp) = application { routing { relayMcp(mcp) } }

    private suspend fun HttpClient.rpc(
        method: String,
        params: String = "{}",
        path: String = "/mcp",
        version: String? = null,
    ): HttpResponse =
        post(path) {
            header(HttpHeaders.ContentType, "application/json")
            version?.let { header("MCP-Protocol-Version", it) }
            setBody("""{"jsonrpc":"2.0","id":7,"method":"$method","params":$params}""")
        }

    /** A tools/call's result object. */
    private suspend fun HttpClient.call(
        tool: String,
        args: String,
        path: String = "/mcp",
        version: String? = null,
    ): JsonObject {
        val response = rpc("tools/call", """{"name":"$tool","arguments":$args}""", path, version)
        assertEquals(HttpStatusCode.OK, response.status)
        return Json.parseToJsonElement(response.bodyAsText()).jsonObject["result"]!!.jsonObject
    }

    private fun JsonObject.text(): String =
        this["content"]!!
            .jsonArray
            .first()
            .jsonObject["text"]!!
            .jsonPrimitive.content

    private fun JsonObject.isError(): Boolean = this["isError"]?.jsonPrimitive?.boolean == true

    private fun JsonObject.answer(): JsonObject {
        assertFalse(isError(), "a tool error: ${text()}")
        return Json.parseToJsonElement(text()).jsonObject
    }

    @Test
    fun `initialize names the server and echoes a version it speaks and sends trust questions to the Brainstorm MCP`(): Unit =
        testApplication {
            serving(mcp())
            val known = Json.parseToJsonElement(client.rpc("initialize", """{"protocolVersion":"2025-06-18"}""").bodyAsText()).jsonObject["result"]!!.jsonObject
            assertEquals("2025-06-18", known["protocolVersion"]!!.jsonPrimitive.content)
            assertEquals("brainstorm-relay", known["serverInfo"]!!.jsonObject["name"]!!.jsonPrimitive.content)
            assertEquals("Brainstorm Relay (read-only search)", known["serverInfo"]!!.jsonObject["title"]!!.jsonPrimitive.content)
            assertContains(known["instructions"]!!.jsonPrimitive.content, "https://brainstorm.world/mcp")
            val unknown = Json.parseToJsonElement(client.rpc("initialize", """{"protocolVersion":"2024-01-01"}""").bodyAsText()).jsonObject["result"]!!.jsonObject
            assertEquals("2025-11-25", unknown["protocolVersion"]!!.jsonPrimitive.content, "the newest version an initialize negotiates")
        }

    @Test
    fun `the transport is stateless JSON-RPC with one message per POST`(): Unit =
        testApplication {
            serving(mcp())
            val notification = client.post("/mcp") { setBody("""{"jsonrpc":"2.0","method":"notifications/initialized"}""") }
            assertEquals(HttpStatusCode.Accepted, notification.status)
            assertEquals("", notification.bodyAsText())
            val batch = client.post("/mcp") { setBody("""[{"jsonrpc":"2.0","id":1,"method":"ping"}]""") }
            assertEquals(HttpStatusCode.BadRequest, batch.status)
            assertContains(batch.bodyAsText(), "batches are not supported")
            assertEquals(HttpStatusCode.BadRequest, client.post("/mcp") { setBody("{nope") }.status)
            assertEquals(HttpStatusCode.MethodNotAllowed, client.get("/mcp").status)
            assertEquals(HttpStatusCode.MethodNotAllowed, client.get("/mcp/${NPub.create(alice.pubKey)}").status)
            assertEquals(HttpStatusCode.BadRequest, client.rpc("ping", version = "1999-01-01").status)
            assertEquals(HttpStatusCode.NotFound, client.rpc("ping", path = "/mcp/npub1nope").status)
            assertContains(client.rpc("resources/list").bodyAsText(), "-32601")
        }

    @Test
    fun `tools list shows the read-only tools with their schemas and people_find only where there is a profile search`(): Unit =
        testApplication {
            serving(mcp(profiles = { _, _, _ -> ScoredSearch(emptyList(), null) }))
            val tools =
                Json
                    .parseToJsonElement(client.rpc("tools/list").bodyAsText())
                    .jsonObject["result"]!!
                    .jsonObject["tools"]!!
                    .jsonArray
            assertEquals(listOf("events_search", "events_count", "events_get", "people_find"), tools.map { it.jsonObject["name"]!!.jsonPrimitive.content })
            assertEquals(listOf("events_search", "events_count", "events_get"), mcp().tools.map { it.name })
            for (tool in tools.map { it.jsonObject }) {
                val hints = tool["annotations"]!!.jsonObject
                assertTrue(hints["readOnlyHint"]!!.jsonPrimitive.boolean && !hints["destructiveHint"]!!.jsonPrimitive.boolean)
                val needs = if (tool["name"]!!.jsonPrimitive.content == "events_get") "ids" else "query"
                assertEquals("""["$needs"]""", tool["inputSchema"]!!.jsonObject["required"].toString())
            }
        }

    @Test
    fun `an argument the tool does not take is a tool error naming the ones it does`(): Unit =
        testApplication {
            serving(mcp())
            val result = client.call("events_search", """{"query":"x","authors":["a"]}""")
            assertTrue(result.isError())
            assertContains(result.text(), "doesn't take authors")
            assertContains(result.text(), "query, kinds, limit, since, until and format")
        }

    @Test
    fun `a search reads through the relay's session and each row carries what an agent joins on`(): Unit =
        testApplication {
            val relay = relay()
            val article = note(alice, "a long read about permaculture", tags = arrayOf(arrayOf("d", "perma"), arrayOf("title", "Permaculture"), arrayOf("t", "garden"), arrayOf("p", bob.pubKey)), kind = 30023)
            val profile = note(alice, """{"name":"alice","display_name":"Alice A."}""", kind = 0)
            publish(relay, article, profile, note(bob, "nothing to see"))
            serving(mcp(relay))
            val answer = client.call("events_search", """{"query":"include:spam","kinds":[30023]}""").answer()
            assertEquals(1, answer["returned"]!!.jsonPrimitive.int)
            assertTrue(answer["complete"]!!.jsonPrimitive.boolean)
            val row = answer["results"]!!.jsonArray.single().jsonObject
            assertEquals(article.id, row["id"]!!.jsonPrimitive.content)
            assertTrue(row["nostr"]!!.jsonPrimitive.content.startsWith("naddr1"))
            assertEquals(NPub.create(alice.pubKey), row["author"]!!.jsonPrimitive.content)
            assertEquals("Alice A.", row["author_name"]!!.jsonPrimitive.content, "names come from one extra kind-0 read")
            assertEquals("2025-11-24T16:00:00Z", row["created_at"]!!.jsonPrimitive.content)
            assertEquals("30023:${alice.pubKey}:perma", row["address"]!!.jsonPrimitive.content)
            assertEquals("Permaculture", row["title"]!!.jsonPrimitive.content)
            assertEquals("""["garden"]""", row["hashtags"].toString())
            assertEquals(1, row["refs"]!!.jsonObject["p"]!!.jsonPrimitive.int)
            assertNull(row["event"], "compact rows do not carry the signed event")
            assertContains(answer["ranked_through"]!!.jsonPrimitive.content, "unranked")
            val full = client.call("events_search", """{"query":"include:spam","kinds":[30023],"format":"full"}""").answer()
            assertEquals(
                article.sig,
                full["results"]!!
                    .jsonArray
                    .single()
                    .jsonObject["event"]!!
                    .jsonObject["sig"]!!
                    .jsonPrimitive.content,
            )
        }

    @Test
    fun `the URL's npub ranks a search that names nobody and a named observer wins over it`(): Unit =
        testApplication {
            val relay = relay()
            publish(relay, note(alice, "permaculture notes"))
            serving(mcp(relay))
            index.observers.clear()
            val viaPath = client.call("events_search", """{"query":"permaculture"}""", path = "/mcp/${NPub.create(alice.pubKey)}").answer()
            assertEquals(listOf<String?>(alice.pubKey), index.observers.filterNotNull().distinct(), "the read ran through the URL's npub")
            assertContains(viaPath["ranked_through"]!!.jsonPrimitive.content, NPub.create(alice.pubKey))
            index.observers.clear()
            client.call("events_search", """{"query":"permaculture observer:${NPub.create(bob.pubKey)}"}""", path = "/mcp/${NPub.create(alice.pubKey)}").answer()
            assertEquals(listOf<String?>(bob.pubKey), index.observers.filterNotNull().distinct())
        }

    /** A chain for [pubkey] as the store reports it: no 10040, a 10040 naming no rank service, a service with no cards here, or whole. */
    private fun chain(
        pubkey: String,
        gap: TrustChain.Gap?,
        service: String = "5e".repeat(32),
    ) = TrustChain(
        pubkey = pubkey,
        hasProviderList = gap != TrustChain.Gap.NO_PROVIDER_LIST,
        rankService = service.takeIf { gap == null || gap == TrustChain.Gap.NO_RANK_CARDS },
        followersService = null,
        storedRankService = service.takeIf { gap == null || gap == TrustChain.Gap.NO_RANK_CARDS },
        storedFollowersService = null,
        rankServiceHasCards =
            if (gap == null) {
                true
            } else if (gap == TrustChain.Gap.NO_RANK_CARDS) {
                false
            } else {
                null
            },
        passAgeSecs = null,
    )

    private fun JsonObject.notes(): String = this["notes"]?.toString().orEmpty()

    @Test
    fun `an empty answer through an observer whose trust chain the store cannot follow says why and where else to look`(): Unit =
        testApplication {
            val carol = NostrSignerSync().pubKey
            val gaps = mapOf(alice.pubKey to TrustChain.Gap.NO_PROVIDER_LIST, bob.pubKey to TrustChain.Gap.NO_RANK_CARDS, carol to TrustChain.Gap.NO_RANK_SERVICE)
            val asked = Collections.synchronizedList(mutableListOf<String>())
            serving(
                mcp(trustChain = { hex ->
                    asked += hex
                    chain(hex, gaps[hex])
                }),
            )
            val ann = "/mcp/${NPub.create(alice.pubKey)}"

            val search = client.call("events_search", """{"query":"permaculture"}""", path = ann).answer()
            assertEquals(0, search["returned"]!!.jsonPrimitive.int)
            assertContains(search.notes(), "${NPub.create(alice.pubKey)} has no kind 10040 on this relay")
            assertContains(search.notes(), "observer:<npub>")
            assertContains(search.notes(), "include:spam")
            assertFalse(search.notes().contains("search.example/mcp"), "no URL is offered as a view this server holds")
            assertContains(client.call("events_count", """{"query":""}""", path = ann).answer().notes(), "has no kind 10040 on this relay", message = "a zero count says so too")

            val viaBob = client.call("events_search", """{"query":"permaculture observer:${NPub.create(bob.pubKey)}"}""").answer()
            assertContains(viaBob.notes(), "has no scores on this relay yet", message = "a named observer's service without cards")
            assertContains(viaBob.notes(), NPub.create("5e".repeat(32)))

            val viaCarol = client.call("events_search", """{"query":"permaculture"}""", path = "/mcp/${NPub.create(carol)}").answer()
            assertContains(viaCarol.notes(), "names no 30382:rank service")

            assertFalse(
                client
                    .call("events_search", """{"query":"include:spam permaculture"}""")
                    .answer()
                    .notes()
                    .contains("10040"),
                "an unranked read has no lens to explain",
            )
        }

    @Test
    fun `a whole trust chain, a non-empty answer or a failed check adds no trust note`(): Unit =
        testApplication {
            val relay = relay()
            publish(relay, note(alice, "permaculture notes"))
            val asked = Collections.synchronizedList(mutableListOf<String>())
            serving(
                mcp(relay, trustChain = { hex ->
                    asked += hex
                    if (hex == bob.pubKey) error("vespa unreachable") else chain(hex, null)
                }),
            )
            val found = client.call("events_search", """{"query":"permaculture"}""", path = "/mcp/${NPub.create(alice.pubKey)}").answer()
            assertTrue(found["returned"]!!.jsonPrimitive.int > 0)
            assertTrue(asked.isEmpty(), "an answer with events never asks about the chain: $asked")
            assertFalse(
                client
                    .call("events_search", """{"query":"zzzz"}""", path = "/mcp/${NPub.create(alice.pubKey)}")
                    .answer()
                    .notes()
                    .contains("10040"),
                "a whole chain",
            )
            val failed = client.call("events_search", """{"query":"zzzz"}""", path = "/mcp/${NPub.create(bob.pubKey)}")
            assertFalse(failed.isError(), "a failed check never fails the search")
            assertFalse(failed.answer().notes().contains("10040"))
        }

    @Test
    fun `a search, count or export naming no lens is refused with how to name one, whatever the env says`(): Unit =
        testApplication {
            val relay = relay()
            publish(relay, note(alice, "permaculture notes"))
            val env = mapOf("MCP_ENABLED" to "true", "MCP_DEFAULT_OBSERVER" to house, "MCP_BRAINSTORM_URL" to "https://mcp.example")
            serving(mcp(relay, config = assertNotNull(mcpFromEnv(env, "https://search.example"))))
            index.observers.clear()
            val search = client.call("events_search", """{"query":"permaculture"}""")
            val count = client.call("events_count", """{"query":""}""")
            val export = client.get("/mcp/search?q=permaculture")
            assertTrue(search.isError() && count.isError(), "${search.text()} / ${count.text()}")
            assertEquals(HttpStatusCode.BadRequest, export.status)
            for (refusal in listOf(search.text(), count.text(), export.bodyAsText())) {
                assertContains(refusal, "has no default")
                assertContains(refusal, "https://search.example/mcp/<npub>")
                assertContains(refusal, "https://mcp.example")
                assertContains(refusal, "observer:<npub>")
                assertContains(refusal, "include:spam")
            }
            assertTrue(index.observers.isEmpty(), "nothing was read: ${index.observers}")
            assertFalse(client.call("events_search", """{"query":"permaculture observer:${NPub.create(alice.pubKey)}"}""").isError(), "a named observer reads on the bare URL")
            assertFalse(client.call("events_search", """{"query":"permaculture include:spam"}""").isError(), "so does include:spam")
        }

    @Test
    fun `a limit above the relay's most is cut by the relay and the answer says so`(): Unit =
        testApplication {
            val relay = relay(RelayLimits(maxLimit = 2, defaultLimit = 2))
            publish(relay, *(1..5).map { note(alice, "note $it", at = 1_764_000_000L + it) }.toTypedArray())
            serving(mcp(relay, maxLimit = 2))
            val answer = client.call("events_search", """{"query":"include:spam","limit":4}""").answer()
            assertEquals(2, answer["returned"]!!.jsonPrimitive.int)
            assertTrue(answer["notes"]!!.jsonArray.any { "limit 4 is above" in it.jsonPrimitive.content }, "$answer")
        }

    @Test
    fun `an answer too large to show whole shows what fits with a summary and an export link`(): Unit =
        testApplication {
            val relay = relay()
            val notes = (1..200).map { note(if (it % 3 == 0) bob else alice, "word ".repeat(80) + it, at = 1_764_000_000L + it) }
            publish(relay, *notes.toTypedArray())
            serving(mcp(relay))
            val result = client.call("events_search", """{"query":"include:spam","limit":200,"format":"full"}""", version = "2025-06-18")
            val answer = result.answer()
            assertTrue(result.text().length <= ANSWER_CHARS, "the answer keeps to its budget")
            assertEquals(200, answer["returned"]!!.jsonPrimitive.int)
            val shown = answer["shown"]!!.jsonPrimitive.int
            assertTrue(shown in 1 until 200, "shown: $shown")
            assertEquals(shown, answer["results"]!!.jsonArray.size)
            val summary = answer["summary"]!!.jsonObject
            assertEquals(200, summary["by_kind"]!!.jsonObject["1"]!!.jsonPrimitive.int)
            assertEquals(
                NPub.create(alice.pubKey),
                summary["top_authors"]!!
                    .jsonArray
                    .first()
                    .jsonObject["author"]!!
                    .jsonPrimitive.content,
            )
            val url = answer["export"]!!.jsonObject["url"]!!.jsonPrimitive.content
            assertTrue(url.startsWith("https://search.example/mcp/search?q=include%3Aspam"), url)
            val link = result["content"]!!.jsonArray[1].jsonObject
            assertEquals("resource_link", link["type"]!!.jsonPrimitive.content)
            assertEquals(url, link["uri"]!!.jsonPrimitive.content)
            val older = client.call("events_search", """{"query":"include:spam","limit":200,"format":"full"}""", version = "2025-03-26")
            assertEquals(1, older["content"]!!.jsonArray.size, "a client older than resource links gets the URL in the text only")
        }

    @Test
    fun `the export streams every event of the search as NDJSON`(): Unit =
        testApplication {
            val relay = relay()
            val notes = (1..30).map { note(alice, "exported $it", at = 1_764_000_000L + it) }
            publish(relay, *notes.toTypedArray())
            serving(mcp(relay))
            val response = client.get("/mcp/search?q=${URLEncoder.encode("include:spam", Charsets.UTF_8)}&kinds=1&limit=30")
            assertEquals(HttpStatusCode.OK, response.status)
            assertContains(response.headers[HttpHeaders.ContentDisposition].orEmpty(), "events.ndjson")
            val lines = response.bodyAsText().lines().filter { it.isNotEmpty() }
            assertEquals(
                notes.map { it.id }.toSet(),
                lines
                    .map {
                        Json
                            .parseToJsonElement(it)
                            .jsonObject["id"]!!
                            .jsonPrimitive.content
                    }.toSet(),
            )
            assertTrue(lines.all { Event.fromJsonOrNull(it) != null }, "each line is a signed event")
            assertEquals(HttpStatusCode.BadRequest, client.get("/mcp/search").status)
            assertEquals(HttpStatusCode.BadRequest, client.get("/mcp/search?q=x&kinds=one").status)
        }

    @Test
    fun `past its concurrency a call is told busy and an export is a 503 with Retry-After`(): Unit =
        testApplication {
            serving(mcp(concurrency = 1))
            coroutineScope {
                val stalled = async { client.call("events_search", """{"query":"include:spam kind:$STALLED_KIND"}""") }
                untilStalled()
                val busy = client.call("events_search", """{"query":"include:spam"}""")
                assertTrue(busy.isError())
                assertContains(busy.text(), "busy")
                val export = client.get("/mcp/search?q=include%3Aspam")
                assertEquals(HttpStatusCode.ServiceUnavailable, export.status)
                assertNotNull(export.headers[HttpHeaders.RetryAfter])
                val timedOut = stalled.await()
                assertTrue(timedOut.isError(), "a read that never answers ends at the call's deadline")
                assertContains(timedOut.text(), "did not answer")
            }
        }

    @Test
    fun `one client holds at most its own share of the slots and another client is still served`(): Unit =
        testApplication {
            serving(mcp(concurrency = 4, clientConcurrency = 1, trustedProxyHops = 1))

            suspend fun HttpClient.callAs(
                address: String,
                args: String,
            ): JsonObject {
                val response =
                    post("/mcp") {
                        header(HttpHeaders.ContentType, "application/json")
                        // A spoofed entry to the left is the client's own word; the right-most is what the one trusted proxy saw.
                        header(HttpHeaders.XForwardedFor, "203.0.113.99, $address")
                        setBody("""{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"events_search","arguments":$args}}""")
                    }
                return Json.parseToJsonElement(response.bodyAsText()).jsonObject["result"]!!.jsonObject
            }
            coroutineScope {
                val stalled = async { client.callAs("198.51.100.1", """{"query":"include:spam kind:$STALLED_KIND"}""") }
                untilStalled()
                val refused = client.callAs("198.51.100.1", """{"query":"include:spam"}""")
                assertTrue(refused.isError())
                assertContains(refused.text(), "this client")
                assertFalse(client.callAs("198.51.100.2", """{"query":"include:spam"}""").isError(), "another client has slots of its own")
                stalled.await()
            }
        }

    @Test
    fun `behind one shared address each npub URL has an allowance of its own and the bare URL shares one`(): Unit =
        testApplication {
            serving(mcp(concurrency = 6, clientConcurrency = 1, trustedProxyHops = 1))
            val shared = "198.51.100.7"

            suspend fun HttpClient.callOn(
                path: String,
                args: String,
            ): JsonObject {
                val response =
                    post(path) {
                        header(HttpHeaders.ContentType, "application/json")
                        header(HttpHeaders.XForwardedFor, shared)
                        setBody("""{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"events_search","arguments":$args}}""")
                    }
                return Json.parseToJsonElement(response.bodyAsText()).jsonObject["result"]!!.jsonObject
            }
            val ann = "/mcp/${NPub.create(alice.pubKey)}"
            val bea = "/mcp/${NPub.create(bob.pubKey)}"
            coroutineScope {
                val stalledAnn = async { client.callOn(ann, """{"query":"include:spam kind:$STALLED_KIND"}""") }
                val stalledBare = async { client.callOn("/mcp", """{"query":"include:spam kind:$STALLED_KIND"}""") }
                untilStalled(2)
                val annAgain = client.callOn(ann, """{"query":"include:spam"}""")
                assertTrue(annAgain.isError() && "this client" in annAgain.text(), "one npub URL's allowance is its own: ${annAgain.text()}")
                assertFalse(annAgain.text().contains("your own URL"), "it is already on one")
                assertFalse(client.callOn(bea, """{"query":"include:spam"}""").isError(), "another npub behind the same address has its own")
                val bareAgain = client.callOn("/mcp", """{"query":"include:spam"}""")
                assertTrue(bareAgain.isError(), "bare-URL callers from one address share one")
                assertContains(bareAgain.text(), "your own URL, https://search.example/mcp/<your npub>")
                val annExport =
                    client.get("/mcp/search?q=include%3Aspam&observer=${alice.pubKey}") { header(HttpHeaders.XForwardedFor, shared) }
                assertEquals(HttpStatusCode.ServiceUnavailable, annExport.status, "an export from that npub's link draws on its allowance")
                val beaExport =
                    client.get("/mcp/search?q=include%3Aspam&observer=${bob.pubKey}") { header(HttpHeaders.XForwardedFor, shared) }
                assertEquals(HttpStatusCode.OK, beaExport.status, beaExport.bodyAsText())
                stalledAnn.await()
                stalledBare.await()
            }
        }

    @Test
    fun `exports have a smaller pool of their own and calls pass it`(): Unit =
        testApplication {
            serving(
                mcp(concurrency = 4).let {
                    RelayMcp(
                        config = McpConfig(concurrency = 4, exportConcurrency = 1, clientConcurrency = 4, publicUrl = "https://search.example/mcp"),
                        relay = relay(),
                        defaultLimit = 50,
                        maxLimit = 5_000,
                        groupings = null,
                        expansionPerRead = 1_000,
                        slotWait = 200.milliseconds,
                        exportDeadline = 4.seconds,
                        lingerMax = 1.seconds,
                        log = {},
                    )
                },
            )
            coroutineScope {
                val stalled = async { client.get("/mcp/search?q=lora+include%3Aspam+kind%3A$STALLED_KIND") }
                untilStalled()
                val refused = client.get("/mcp/search?q=include%3Aspam")
                assertEquals(HttpStatusCode.ServiceUnavailable, refused.status)
                assertContains(refused.bodyAsText(), "exports at once")
                assertFalse(client.call("events_search", """{"query":"include:spam"}""").isError(), "a call is not an export")
                stalled.await()
            }
        }

    @Test
    fun `a read of large events keeps only what an answer can show and stops at its byte budget`(): Unit =
        testApplication {
            val relay = relay(RelayLimits(maxMessageLength = 15 * 1024 * 1024, maxContentLength = 4 * 1024 * 1024, maxLimit = 5_000, defaultLimit = 500))
            val big = "x".repeat(1_500_000)
            publish(relay, *(1..6).map { note(alice, "$it lora $big", at = 1_764_000_000L + it) }.toTypedArray())
            serving(mcp(relay, readBytes = 5L * 1024 * 1024))
            for (format in listOf("compact", "full")) {
                val result = client.call("events_search", """{"query":"include:spam","format":"$format"}""")
                assertTrue(result.text().length <= ANSWER_CHARS, "$format: the answer stays inside its budget")
                val a = result.answer()
                assertEquals(3, a["returned"]!!.jsonPrimitive.int, "$format: the read stopped once it passed 5 MB of events")
                assertFalse(a["complete"]!!.jsonPrimitive.boolean)
                assertTrue(a["notes"]!!.jsonArray.any { "MB of events" in it.jsonPrimitive.content }, "$format: and says why")
            }
        }

    @Test
    fun `a query too long to link is answered without an export link and says how to narrow it`(): Unit =
        testApplication {
            val relay = relay()
            val words = "\u7d75".repeat(1_500)
            publish(relay, *(1..300).map { note(alice, "$it " + "y".repeat(400), at = 1_764_000_000L + it) }.toTypedArray())
            serving(mcp(relay))
            // An exclusion no event carries: every note matches, and the query is as long as the words make it.
            val result = client.call("events_search", """{"query":"include:spam -$words","limit":300}""", version = "2025-06-18")
            val a = result.answer()
            assertTrue(a["shown"]!!.jsonPrimitive.int < a["returned"]!!.jsonPrimitive.int, "the answer is cut")
            assertNull(a["export"], "no link a server would refuse")
            assertEquals(1, result["content"]!!.jsonArray.size, "and no resource_link")
            assertTrue(a["notes"]!!.jsonArray.any { "too long for an export link" in it.jsonPrimitive.content })
            val short = client.call("events_search", """{"query":"include:spam","limit":300}""", version = "2025-06-18").answer()
            assertTrue(
                short["export"]!!
                    .jsonObject["url"]!!
                    .jsonPrimitive.content.length <= MAX_LINK_CHARS,
            )
        }

    @Test
    fun `a search's kinds are kinds, at most twenty, and the export link carries them as parsed`(): Unit =
        testApplication {
            serving(mcp())
            for (bad in listOf("[65536]", "[4294967297]", "[2147483648]", "[-1]", (0..20).toList().toString())) {
                val r = client.call("events_search", """{"query":"include:spam","kinds":$bad}""")
                assertTrue(r.isError(), "kinds $bad is refused: ${r.text()}")
            }
            assertTrue(client.call("events_search", """{"query":"include:spam ${(1..21).joinToString(" ") { "kind:$it" }}"}""").isError(), "kind: tokens count too")
            val relay = relay()
            publish(relay, *(1..120).map { note(alice, "n$it " + "z".repeat(600), at = 1_764_000_000L + it) }.toTypedArray())
            val linked = client.call("events_search", """{"query":"include:spam","kinds":[1.0],"limit":120}""").answer()
            assertContains(linked["export"]!!.jsonObject["url"]!!.jsonPrimitive.content, "kinds=1&", message = "the link names the kind as parsed, not as sent")
        }

    @Test
    fun `ranked reads deeper than the rerank window share their own few slots and shallow reads pass them`(): Unit =
        testApplication {
            serving(mcp(concurrency = 4, deepConcurrency = 1))
            coroutineScope {
                val deep = async { client.call("events_search", """{"query":"lora include:spam kind:$STALLED_KIND","limit":2000}""") }
                untilStalled()
                val refused = client.call("events_search", """{"query":"lora include:spam","limit":1001}""")
                assertTrue(refused.isError())
                assertContains(refused.text(), "busy")
                assertContains(refused.text(), "limit 1000 or less")
                val export = client.get("/mcp/search?q=lora+include%3Aspam&limit=5000")
                assertEquals(HttpStatusCode.ServiceUnavailable, export.status)
                assertContains(export.bodyAsText(), "1000 or less")
                assertFalse(client.call("events_search", """{"query":"lora include:spam","limit":1000}""").isError(), "a ranked read inside the window")
                assertFalse(client.call("events_search", """{"query":"include:spam","limit":5000}""").isError(), "a read without words, however deep")
                assertTrue(deep.await().isError(), "the stalled read ends at its deadline")
            }
            assertTrue(client.call("events_search", """{"query":"lora include:spam","limit":2000}""").isError(), "the deadline answered the agent, but the read runs on and keeps its slot")
            val freed =
                withTimeoutOrNull(10.seconds) {
                    while (client.call("events_search", """{"query":"lora include:spam","limit":2000}""").isError()) delay(100)
                }
            assertNotNull(freed, "the slot is free once the read has run its course")
        }

    @Test
    fun `an answer says how long it took, and a slow search by words what a faster one would be`(): Unit =
        testApplication {
            val relay = relay()
            publish(relay, note(alice, "lora mesh", kind = SLOW_KIND))
            store.slow = 300.milliseconds
            serving(mcp(relay, slowSearch = 200.milliseconds))
            val slow = client.call("events_search", """{"query":"lora include:spam kind:$SLOW_KIND"}""").answer()
            assertTrue(slow["took_ms"]!!.jsonPrimitive.long >= 300, "${slow["took_ms"]}")
            assertContains(slow.notes(), "sort:recent gives the newest events that match, not the best")
            val quick = client.call("events_search", """{"query":"lora include:spam"}""").answer()
            assertFalse("sort:recent" in quick.notes(), quick.notes())
            for (already in listOf("lora sort:recent include:spam kind:$SLOW_KIND", "include:spam kind:$SLOW_KIND")) {
                assertFalse("This read took" in client.call("events_search", """{"query":"$already"}""").answer().notes(), already)
            }
        }

    @Test
    fun `a call's reads give the engine no longer than the call has, and a socket's no limit`(): Unit =
        testApplication {
            val relay = relay()
            publish(relay, note(alice, "lora mesh"))
            serving(mcp(relay, callDeadline = 5.seconds))
            store.deadlines.clear()
            client.call("events_search", """{"query":"lora include:spam"}""").answer()
            val given = store.deadlines.map { assertNotNull(it, "every read of a call is limited") }
            assertTrue(given.isNotEmpty() && given.all { it <= 5.seconds + RelayMcp.ENGINE_SLACK }, "$given")
            store.deadlines.clear()
            val eose = CompletableDeferred<Unit>()
            val session = relay.connect { if (it.startsWith("[\"EOSE\"")) eose.complete(Unit) }
            session.receive("""["REQ","s",{"kinds":[1],"search":"include:spam"}]""")
            withTimeout(10.seconds) { eose.await() }
            session.close()
            assertEquals(listOf<Duration?>(null), store.deadlines.toList())
        }

    @Test
    fun `a long event is excerpted around the words searched`(): Unit =
        testApplication {
            val relay = relay()
            publish(relay, note(alice, "filler ".repeat(200) + "the permaculture course " + "filler ".repeat(200)))
            serving(mcp(relay))
            val row =
                client
                    .call("events_search", """{"query":"permaculture include:spam"}""")
                    .answer()["results"]!!
                    .jsonArray
                    .single()
                    .jsonObject
            assertContains(row["excerpt"]!!.jsonPrimitive.content, "permaculture course")
        }

    private fun JsonObject.rows(key: String = "results") = this[key]!!.jsonArray.map { it.jsonObject }

    private fun JsonObject.string(key: String) = this[key]?.jsonPrimitive?.content

    @Test
    fun `events_get reads an event whole by every way one is named, in the order asked, and names what is missing`(): Unit =
        testApplication {
            val relay = relay()
            val text = "the whole text ".repeat(100)
            val note = note(alice, text)
            val article = note(bob, "an article", tags = arrayOf(arrayOf("d", "one:two")), kind = 30023)
            val profile = note(alice, """{"name":"alice"}""", kind = 0)
            publish(relay, note, article, profile)
            serving(mcp(relay))
            val nevent = NEvent.create(note.id, alice.pubKey, 1, emptyList<NormalizedRelayUrl>())
            for (named in listOf(note.id, note.id.uppercase(), nevent, "nostr:$nevent", NNote.create(note.id))) {
                val a = client.call("events_get", """{"ids":["$named"]}""").answer()
                assertEquals(text, a.rows().single().string("content"), named)
                assertEquals("alice", a.rows().single().string("author_name"))
                assertTrue(a["complete"]!!.jsonPrimitive.boolean)
            }
            val naddr = NAddress.create(30023, bob.pubKey, "one:two", emptyList<NormalizedRelayUrl>())
            val lost = "ab".repeat(32)
            val a = client.call("events_get", """{"ids":["${NPub.create(alice.pubKey)}","$lost","$naddr","${note.id}"]}""").answer()
            assertEquals(listOf(profile.id, article.id, note.id), a.rows().map { it.string("id") })
            assertEquals("""["$lost"]""", a["missing"].toString())
            assertContains(a.notes(), "does not hold")
            val byAddress = client.call("events_get", """{"ids":["30023:${bob.pubKey}:one:two"],"format":"full"}""").answer()
            assertEquals(
                article.sig,
                byAddress
                    .rows()
                    .single()["event"]!!
                    .jsonObject
                    .string("sig"),
            )
            assertNull(byAddress.rows().single()["content"], "the event carries it")
        }

    @Test
    fun `events_get answers whoever wrote the event and chooses only the replies through a web of trust`(): Unit =
        testApplication {
            val relay = relay()
            val root = note(alice, "root")
            val article = note(alice, "an article", tags = arrayOf(arrayOf("d", "x")), kind = 30023)
            val address = "30023:${alice.pubKey}:x"
            val answered = (1..3).map { note(bob, "reply $it", at = 1_764_000_000L + it, tags = arrayOf(arrayOf("e", root.id))) }
            val comment = note(bob, "comment", at = 1_764_000_100L, tags = arrayOf(arrayOf("a", address)), kind = 1111)
            val reaction = note(bob, "+", at = 1_764_000_200L, tags = arrayOf(arrayOf("e", root.id)), kind = 7)
            publish(relay, root, article, comment, reaction, *answered.toTypedArray())
            serving(mcp(relay))
            val ids = """"ids":["${root.id}","$address"]"""
            assertNull(client.call("events_get", "{$ids}").answer()["replies"], "none unless asked for")
            val refused = client.call("events_get", """{$ids,"replies":5}""")
            assertTrue(refused.isError(), "replies need a lens, which nothing names here")
            assertContains(refused.text(), "include:spam")
            val all = client.call("events_get", """{$ids,"replies":10,"observer":"include:spam"}""").answer()
            assertEquals(listOf(comment.id) + answered.reversed().map { it.id }, all.rows("replies").map { it.string("id") }, "newest first, and no reaction")
            assertEquals(listOf(address, root.id, root.id, root.id), all.rows("replies").map { it.string("reply_to") })
            val some = client.call("events_get", """{$ids,"replies":2,"observer":"include:spam"}""").answer()
            assertEquals(2, some.rows("replies").size)
            assertContains(some.notes(), "more replies")
            index.observers.clear()
            val ranked = client.call("events_get", """{$ids,"replies":2}""", path = "/mcp/${NPub.create(bob.pubKey)}").answer()
            assertEquals(2, ranked.rows().size, "the events themselves are read whoever ranks them")
            assertContains(ranked.string("replies_ranked_through")!!, NPub.create(bob.pubKey))
            assertTrue(ranked["asked"]!!.jsonArray.any { it.jsonObject.string("search") == "observer:${bob.pubKey}" })
        }

    @Test
    fun `events_get cuts long texts to its budget and next_offset reads each to its end`(): Unit =
        testApplication {
            val relay = relay()
            val long = "\"quoted\"\n\uD83D\uDE80 and more ".repeat(4_000)
            val first = note(alice, long)
            val second = note(alice, long, at = 1_764_000_001L)
            val short = note(alice, "short", at = 1_764_000_002L)
            publish(relay, first, second, short, *(1..30).map { note(bob, "reply $it " + "r".repeat(300), at = 1_764_001_000L + it, tags = arrayOf(arrayOf("e", first.id))) }.toTypedArray())
            serving(mcp(relay))
            for (version in listOf("2025-03-26", "2025-11-25")) {
                val budget = if (version == "2025-03-26") ANSWER_CHARS else ANSWER_CHARS / 2
                val result = client.call("events_get", """{"ids":["${first.id}","${short.id}","${second.id}"],"replies":30,"observer":"include:spam"}""", version = version)
                assertTrue(result.text().length <= budget, "$version: ${result.text().length} characters")
                assertTrue(result.text().length > budget / 2, "$version: the room is used, ${result.text().length} characters")
                val rows = result.answer().rows()
                assertEquals("short", rows[1].string("content"), "a short text is whole beside long ones")
                assertTrue(rows[0].string("content")!!.length > 5_000 && rows[0]["next_offset"] != null)
                assertTrue(result.answer().rows("replies").isNotEmpty(), "and the replies have room of their own")
                assertContains(result.answer().notes(), "next_offset")
            }
            val read = StringBuilder()
            var at: String? = "0"
            var calls = 0
            while (at != null && calls++ < 10) {
                val row =
                    client
                        .call("events_get", """{"ids":["${first.id}"],"offset":$at}""")
                        .answer()
                        .rows()
                        .single()
                read.append(row.string("content"))
                at = row.string("next_offset")
            }
            assertEquals(long, read.toString(), "in $calls calls")
            assertTrue(client.call("events_get", """{"ids":["${first.id}","${second.id}"],"offset":5}""").isError())
            val full = client.call("events_get", """{"ids":["${first.id}"],"format":"full"}""", version = "2025-11-25").answer()
            assertNull(full.rows().single()["event"], "a signed event is whole or absent")
            assertContains(full.notes(), "too large")
        }

    @Test
    fun `events_get finds a replaceable event whatever d tag it carries`(): Unit =
        testApplication {
            val relay = relay()
            val profile = note(alice, """{"name":"alice"}""", tags = arrayOf(arrayOf("d", "odd")), kind = 0)
            publish(relay, profile)
            serving(mcp(relay))
            for (named in listOf(NPub.create(alice.pubKey), "0:${alice.pubKey}:", "0:${alice.pubKey}:odd")) {
                val a = client.call("events_get", """{"ids":["$named"]}""").answer()
                assertEquals(listOf(profile.id), a.rows().map { it.string("id") }, named)
                assertNull(a["missing"])
            }
        }

    @Test
    fun `an excluded hashtag leaves out what is tagged or written with it`(): Unit =
        testApplication {
            val relay = relay()
            val kept = note(alice, "only this", tags = arrayOf(arrayOf("t", "bitcoin")))
            val tagged = note(alice, "tagged both", tags = arrayOf(arrayOf("t", "bitcoin"), arrayOf("t", "nostr")))
            val written = note(alice, "about nostr", tags = arrayOf(arrayOf("t", "bitcoin")))
            publish(relay, kept, tagged, written)
            serving(mcp(relay))
            val a = client.call("events_search", """{"query":"#bitcoin -#nostr include:spam"}""").answer()
            assertEquals(listOf(kept.id), a.rows().map { it.string("id") })
        }

    @Test
    fun `an author's name is read once and shown again, with or without a profile`(): Unit =
        testApplication {
            val relay = relay()
            publish(relay, note(alice, "lora one"), note(bob, "lora two"), note(alice, """{"name":"alice"}""", kind = 0))
            serving(mcp(relay))

            suspend fun reads(): Int {
                store.deadlines.clear()
                val rows = client.call("events_search", """{"query":"include:spam","kinds":[1]}""").answer().rows()
                assertEquals(setOf("alice", null), rows.map { it.string("author_name") }.toSet())
                return store.deadlines.size
            }
            assertEquals(listOf(2, 1), listOf(reads(), reads()), "the events and the names, then the events alone")
        }

    @Test
    fun `events_get refuses what names no event with what does`(): Unit =
        testApplication {
            serving(mcp())
            for (bad in listOf("hello", "nevent1qqqq", "1:${"a".repeat(64)}:x", "")) {
                val refused = client.call("events_get", """{"ids":["$bad"]}""")
                assertTrue(refused.isError() && "names no event" in refused.text(), "$bad: ${refused.text()}")
            }
            assertTrue(client.call("events_get", """{"ids":[]}""").isError())
            assertTrue(client.call("events_get", """{"ids":["x",3]}""").text().contains("ids[1] is text"))
        }

    @Test
    fun `people_find turns a name into npubs in the store's order with what tells them apart`(): Unit =
        testApplication {
            val relay = relay()
            publish(
                relay,
                note(alice, """{"name":"jack","display_name":"Jack A.","nip05":"jack@a.example","about":"one\n two"}""", kind = 0),
                note(bob, """{"name":"jack"}""", kind = 0),
            )
            val asked = mutableListOf<Triple<String, String, Int>>()
            var deadline: Duration? = null
            serving(
                mcp(relay, profiles = { q, observer, limit ->
                    asked += Triple(q, observer, limit)
                    deadline = currentCoroutineContext()[ReadDeadline]?.timeout
                    ScoredSearch(listOf(ScoredSearch.Hit(bob.pubKey, 9.5), ScoredSearch.Hit(alice.pubKey, 3.0)), house)
                }),
            )
            val path = "/mcp/${NPub.create(house)}"
            val a = client.call("people_find", """{"query":" @jack ","limit":5}""", path = path).answer()
            assertEquals(Triple("jack", house, 5), asked.single())
            assertTrue(assertNotNull(deadline) <= 5.seconds + RelayMcp.ENGINE_SLACK)
            assertEquals(listOf(NPub.create(bob.pubKey), NPub.create(alice.pubKey)), a.rows("people").map { it.string("npub") })
            val second = a.rows("people")[1]
            assertEquals(listOf("Jack A.", "jack", "jack@a.example", "one two"), listOf("name", "username", "nip05", "about").map { second.string(it) })
            client.call("people_find", """{"query":"jack","observer":"${NPub.create(bob.pubKey)}"}""", path = path).answer()
            assertEquals(bob.pubKey, asked.last().second, "a named observer wins over the URL's")
            for ((args, said) in listOf("""{"query":"jack"}""" to "no default", """{"query":" "}""" to "needs a name", """{"query":"${NPub.create(house)}"}""" to "key already", """{"query":"$house"}""" to "key already", """{"query":"x","observer":"jack"}""" to "not 'jack'")) {
                val refused = client.call("people_find", args)
                assertTrue(refused.isError() && said in refused.text(), "$args: ${refused.text()}")
            }
        }

    @Test
    fun `people_find says why nobody was found, and a failed or unanswered search is an error an agent can read`(): Unit =
        testApplication {
            var search: ScoredProfileSearch = { _, _, _ -> ScoredSearch(emptyList(), null) }
            serving(mcp(callDeadline = 1.seconds, trustChain = { chain(it, TrustChain.Gap.NO_PROVIDER_LIST) }, profiles = { q, o, l -> search(q, o, l) }))
            val path = "/mcp/${NPub.create(alice.pubKey)}"
            val none = client.call("people_find", """{"query":"jack"}""", path = path).answer()
            assertEquals(0, none["returned"]!!.jsonPrimitive.int)
            assertContains(none.notes(), "has no kind 10040")
            search = { _, _, _ -> error("the name searched") }
            val failed = client.call("people_find", """{"query":"jack"}""", path = path)
            assertTrue(failed.isError() && "the name searched" !in failed.text(), failed.text())
            search = { _, _, _ -> awaitCancellation() }
            assertContains(client.call("people_find", """{"query":"jack"}""", path = path).text(), "did not answer")
        }

    @Test
    fun `a read of part of the index is never called complete, and one that finds nothing there is an error`(): Unit =
        testApplication {
            val relay = relay()
            publish(relay, note(alice, "held here"))
            serving(mcp(relay))
            index.down = true
            val some = client.call("events_search", """{"query":"include:spam"}""").answer()
            assertEquals(1, some["returned"]!!.jsonPrimitive.int, "what the rest of the index holds is served")
            assertFalse(some["complete"]!!.jsonPrimitive.boolean)
            assertContains(some.notes(), "Part of the relay's index did not answer")
            val none = client.call("events_search", """{"query":"include:spam","kinds":[30023]}""")
            assertTrue(none.isError() && "Part of the relay's index" in none.text(), none.text())

            val got = client.call("events_get", """{"ids":["${note(alice, "held here").id}","${"d".repeat(64)}"]}""").answer()
            assertFalse(got["complete"]!!.jsonPrimitive.boolean)
            assertContains(got.notes(), "may still be here")
            assertFalse("does not hold" in got.notes(), "nobody can say what the unreachable part holds: ${got.notes()}")
        }

    @Test
    fun `an export read from part of the index says so on its last line, paged or ranked, with every event it did read`(): Unit =
        testApplication {
            val relay = relay()
            val notes = (1..60).map { note(alice, "exported $it", at = 1_764_000_000L + it) }
            publish(relay, *notes.toTypedArray())
            serving(mcp(relay))
            index.down = true
            for (query in listOf("include:spam", "exported include:spam")) {
                val export = client.get("/mcp/search?q=${URLEncoder.encode(query, Charsets.UTF_8)}&limit=60")
                val lines = export.bodyAsText().lines().filter { it.isNotEmpty() }
                assertEquals(notes.map { it.id }.toSet(), lines.dropLast(1).map { Event.fromJson(it).id }.toSet(), "$query: the pages after the first are read too")
                val last = Json.parseToJsonElement(lines.last()).jsonObject
                assertTrue(last["truncated"]!!.jsonPrimitive.boolean, "$query: ${lines.last()}")
                assertContains(last["reason"]!!.jsonPrimitive.content, "partial:")
            }
            assertEquals(HttpStatusCode.ServiceUnavailable, client.get("/mcp/search?q=include%3Aspam&kinds=30023").status, "nothing found is no empty file")
        }

    @Test
    fun `people_find over part of the index says a match may be missing and never that nobody matches`(): Unit =
        testApplication {
            val relay = relay()
            publish(relay, note(alice, """{"name":"jack"}""", kind = 0))
            var hits = listOf(ScoredSearch.Hit(alice.pubKey, 3.0))
            serving(
                mcp(relay, profiles = { _, _, _ ->
                    // The store marks the caller's own report, so a read of the store is what marks it here.
                    store.rawQuery(listOf(Filter(kinds = listOf(0)))) {}
                    ScoredSearch(hits, house)
                }),
            )
            val path = "/mcp/${NPub.create(house)}"
            assertFalse("notes" in client.call("people_find", """{"query":"jack"}""", path = path).answer())
            index.down = true
            val some = client.call("people_find", """{"query":"jack"}""", path = path).answer()
            assertEquals(1, some.rows("people").size)
            assertContains(some.notes(), "a better match")
            hits = emptyList()
            val none = client.call("people_find", """{"query":"jack"}""", path = path)
            assertTrue(none.isError() && "Part of the relay's index" in none.text(), none.text())
            assertFalse("Nobody" in none.text())
        }

    @Test
    fun `one event of any size takes its own row's room and never the whole answer`(): Unit =
        testApplication {
            val relay = relay(RelayLimits(maxMessageLength = 4 * 1024 * 1024, maxContentLength = 4 * 1024 * 1024, maxLimit = 5_000, defaultLimit = 500))
            val long = "x".repeat(100_000)
            val small = note(alice, "small", at = 1_764_000_000L)
            val tagged = note(alice, "tagged", at = 1_764_000_003L, tags = arrayOf(arrayOf("t", long)))
            val addressed = note(alice, "addressed", at = 1_764_000_002L, tags = arrayOf(arrayOf("d", long)), kind = 30_023)
            val wordy = note(alice, long, at = 1_764_000_001L)
            publish(relay, small, tagged, addressed, wordy)
            serving(mcp(relay))
            for (format in listOf("compact", "full")) {
                val result = client.call("events_search", """{"query":"include:spam","format":"$format"}""", version = "2025-06-18")
                val a = result.answer()
                assertEquals(listOf(tagged, addressed, wordy, small).map { it.id }, a.rows("results").map { it.string("id") }, format)
                assertTrue(result.text().length <= ANSWER_CHARS / 2)
                assertNull(a.rows("results")[1]["address"], "an address cut would be another event's")
                assertEquals(format == "full", "too large for this answer" in a.notes(), format)
                assertEquals(if (format == "full") listOf(small.id) else emptyList(), a.rows("results").filter { "event" in it }.map { it.string("id") })
            }
            val got = client.call("events_get", """{"ids":["${addressed.id}","${tagged.id}"],"replies":2,"observer":"include:spam"}""", version = "2025-06-18")
            assertEquals(listOf(addressed.id, tagged.id), got.answer().rows("results").map { it.string("id") }, "neither the row nor what was asked fills the answer")
            assertTrue(got.text().length <= ANSWER_CHARS / 2)
        }

    @Test
    fun `a people search and a grouping count as reads the mirror yields to, and a failed one as none`(): Unit =
        testApplication {
            val relay = relay()
            publish(relay, note(alice, "counted"))
            val pressure = ServingPressure()
            var fails = false
            val grouping =
                object : StatsQueries {
                    override suspend fun group(
                        pipeline: String,
                        scope: StatsYql.Scope,
                        source: EngineReads.Source,
                    ): JsonObject = if (fails) error("down") else JsonObject(emptyMap())
                }
            serving(mcp(relay, groupings = grouping, pressure = pressure, profiles = { _, _, _ -> if (fails) error("down") else ScoredSearch(emptyList(), house) }))
            val people = """{"query":"jack","observer":"$house"}"""
            val grouped = """{"query":"include:spam","kinds":[1],"group_by":"kind","since":"2025-11-01","until":"2025-11-30"}"""
            client.call("people_find", people).answer()
            assertEquals(1, pressure.sampleCount())
            client.call("events_count", grouped).answer()
            assertEquals(2, pressure.sampleCount())
            fails = true
            assertTrue(client.call("people_find", people).isError())
            assertTrue(client.call("events_count", grouped).isError())
            assertEquals(2, pressure.sampleCount())
        }

    @Test
    fun `a request's id is a string or a number, and any other is refused without being repeated`(): Unit =
        testApplication {
            serving(mcp())

            suspend fun ping(id: String): JsonObject = Json.parseToJsonElement(client.post("/mcp") { setBody("""{"jsonrpc":"2.0","id":$id,"method":"ping"}""") }.bodyAsText()).jsonObject
            for (id in listOf("7", "-1", "\"a\"", "\"\"")) assertEquals(id, ping(id).also { assertTrue("result" in it, "$it") }["id"].toString())
            for (id in listOf("null", "true", "{}", "[1]", "[[1]]")) {
                val refused = ping(id)
                assertEquals("null", refused["id"].toString())
                assertEquals(-32600, refused["error"]!!.jsonObject["code"]!!.jsonPrimitive.int)
            }
        }

    @Test
    fun `a call to a tool this server does not have is a protocol error in both eras`(): Unit =
        testApplication {
            serving(mcp())
            val meta = """"_meta":{"io.modelcontextprotocol/protocolVersion":"2026-07-28","io.modelcontextprotocol/clientCapabilities":{}}"""
            val modern =
                client.post("/mcp") {
                    header("MCP-Protocol-Version", "2026-07-28")
                    header("Mcp-Method", "tools/call")
                    header("Mcp-Name", "events_delete")
                    setBody("""{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"events_delete",$meta}}""")
                }
            for (reply in listOf(client.rpc("tools/call", """{"name":"events_delete"}"""), modern)) {
                val body = Json.parseToJsonElement(reply.bodyAsText()).jsonObject
                assertNull(body["result"])
                assertEquals(-32602, body["error"]!!.jsonObject["code"]!!.jsonPrimitive.int)
                assertContains(body["error"]!!.jsonObject["message"]!!.jsonPrimitive.content, "events_search", message = "and names the tools there are")
            }
        }

    @Test
    fun `a count is the NIP-45 count through the same lens and its groups say they are unranked`(): Unit =
        testApplication {
            val relay = relay()
            publish(relay, *(1..7).map { note(alice, "counted $it", at = 1_764_000_000L + it) }.toTypedArray())
            val asked = mutableListOf<StatsYql.Scope>()
            val fake =
                object : StatsQueries {
                    override suspend fun group(
                        pipeline: String,
                        scope: StatsYql.Scope,
                        source: EngineReads.Source,
                    ): JsonObject {
                        asked += scope
                        return Json
                            .parseToJsonElement(
                                """{"children":[{"id":"group:root:0","children":[{"id":"grouplist:kind","children":[{"id":"group:long:1","value":"1","fields":{"count()":7}}]}]}]}""",
                            ).jsonObject
                    }
                }
            serving(mcp(relay, groupings = fake))
            val total = client.call("events_count", """{"query":"include:spam","kinds":[1]}""").answer()
            assertEquals(7, total["total"]!!.jsonPrimitive.int)
            assertTrue(total["asked"]!!.jsonArray.none { "limit" in it.jsonObject }, "a count is asked whole")
            val grouped = client.call("events_count", """{"query":"include:spam","kinds":[1],"group_by":"kind","since":"2025-11-01","until":"2025-11-30"}""").answer()
            assertEquals("""[{"key":"1","count":7}]""", grouped["groups"].toString())
            assertContains(grouped["grouped_over"]!!.jsonPrimitive.content, "unranked")
            assertEquals(listOf(1), asked.single().kinds)
            val unguarded = client.call("events_count", """{"query":"include:spam","group_by":"kind"}""")
            assertTrue(unguarded.isError())
            assertEquals(1, asked.size, "a refused grouping reads nothing")
        }

    @Test
    fun `a search's events reach the agent in the relay's order`(): Unit =
        testApplication {
            val relay = relay()
            val notes = (1..5).map { note(alice, "ordered $it", at = 1_764_000_000L + it) }
            publish(relay, *notes.toTypedArray())
            serving(mcp(relay))
            val answer = client.call("events_search", """{"query":"include:spam"}""").answer()
            assertEquals(notes.reversed().map { it.id }, answer["results"]!!.jsonArray.map { it.jsonObject["id"]!!.jsonPrimitive.content }, "newest first, as a REQ answers")
            assertEquals(
                1_764_000_005L,
                java.time.Instant
                    .parse(
                        answer["results"]!!
                            .jsonArray
                            .first()
                            .jsonObject["created_at"]!!
                            .jsonPrimitive.content,
                    ).epochSecond,
            )
            assertEquals(5, answer["returned"]!!.jsonPrimitive.long.toInt())
        }

    @Test
    fun `an export reads a busy second once and still answers what the REQ answers`(): Unit =
        testApplication {
            val relay = relay()
            val busy = 1_764_000_000L
            val notes =
                (1..30).map { note(alice, "newer $it", at = busy + it) } +
                    (1..1_500).map { note(alice, "busy $it", at = busy) } +
                    (1..30).map { note(alice, "older $it", at = busy - it) }
            publish(relay, *notes.toTypedArray())
            val mcp = mcp(relay)
            serving(mcp)
            index.reads.set(0)
            index.docs.set(0)
            val response = client.get("/mcp/search?q=include%3Aspam&kinds=1&limit=${notes.size}")
            assertEquals(HttpStatusCode.OK, response.status)
            val reads = index.reads.get()
            val docs = index.docs.get()
            val lines =
                response
                    .bodyAsText()
                    .lines()
                    .filter { it.isNotEmpty() }
                    .map { Event.fromJson(it) }
            assertEquals(lines.size, lines.map { it.id }.distinct().size, "no event twice")
            assertEquals(lines.map { it.createdAt }.sortedDescending(), lines.map { it.createdAt }, "newest first")
            val req = mutableSetOf<String>()
            val q = AgentQuery.compile("include:spam", listOf(1), notes.size, null, null, null, "", 50, 5_000)
            assertEquals(ReadEnd.Answered, mcp.reads.req(q.filters, mcp.room(q), 5.seconds) { req += Event.fromJson(it).id })
            assertEquals(req, lines.map { it.id }.toSet(), "the export is the REQ's answer")
            assertEquals(notes.size, req.size)
            assertTrue(docs <= notes.size * 3 / 2, "the engine returned $docs documents in $reads reads for ${notes.size} events")
        }

    @Test
    fun `an export carries events dated before 1970`(): Unit =
        testApplication {
            val relay = relay()
            val notes = listOf(1_764_000_000L, 0L, -1L, -5_000_000_000L).map { note(alice, "dated $it", at = it) }
            // Into the store: the relay refuses a negative date, and still serves the ones it already holds.
            store.batchInsert(notes)
            serving(mcp(relay))
            val lines =
                client
                    .get("/mcp/search?q=include%3Aspam&kinds=1&limit=300")
                    .bodyAsText()
                    .lines()
                    .filter { it.isNotEmpty() }
            assertEquals(notes.map { it.id }, lines.map { Event.fromJson(it).id })
        }

    @Test
    fun `rows that fit the answer whole are all shown when their author has no name`(): Unit =
        testApplication {
            val relay = relay()
            publish(relay, *(1..100).map { note(alice, "$it " + "fit ".repeat(60), at = 1_764_000_000L + it) }.toTypedArray())
            serving(mcp(relay))
            val result = client.call("events_search", """{"query":"include:spam","limit":100}""")
            val a = result.answer()
            assertEquals(100, a["results"]!!.jsonArray.size, "shown: ${a["shown"]} in ${result.text().length} characters")
            assertTrue(result.text().length in 50_000..ANSWER_CHARS, "the whole answer fits, nearly filling the budget: ${result.text().length}")
            assertNull(a["shown"])
        }

    @Test
    fun `an answer cut with every row built and no link says why there is no link`(): Unit =
        testApplication {
            val relay = relay()
            publish(relay, *(1..100).map { note(alice, "$it " + "fit ".repeat(60), at = 1_764_000_000L + it) }.toTypedArray())
            serving(mcp(relay))
            val result = client.call("events_search", """{"query":"include:spam -${"\u7d75".repeat(1_500)}","limit":100}""", version = "2025-06-18")
            val a = result.answer()
            assertTrue(a["shown"]!!.jsonPrimitive.int < 100, "the answer is cut")
            assertNull(a["export"], "the link would be too long")
            assertTrue(a["notes"]!!.jsonArray.any { "too long for an export link" in it.jsonPrimitive.content }, "${a["notes"]}")
            assertTrue(result.text().length <= ANSWER_CHARS)
        }

    @Test
    fun `a list item's row is read against its header, asked for with the names in one read`(): Unit =
        testApplication {
            val relay = relay()
            val header = note(alice, "", kind = 39998, tags = arrayOf(arrayOf("d", "writers"), arrayOf("names", "Writer", "Writers"), arrayOf("required", "beat")))
            val byId = note(alice, "", kind = 9998, tags = arrayOf(arrayOf("names", "Editor", "Editors"), arrayOf("optional", "desk")))
            val item = note(bob, "", at = 1_764_000_002L, kind = 39999, tags = arrayOf(arrayOf("d", "ann"), arrayOf("z", "39998:${alice.pubKey}:writers"), arrayOf("beat", "news"), arrayOf("other", "x")))
            val editor = note(bob, "", at = 1_764_000_001L, kind = 9999, tags = arrayOf(arrayOf("z", byId.id), arrayOf("desk", "world"), arrayOf("other", "x")))
            val orphan = note(bob, "", kind = 39999, tags = arrayOf(arrayOf("d", "eve"), arrayOf("z", "39998:${bob.pubKey}:gone"), arrayOf("other", "x")))
            publish(relay, header, byId, item, editor, orphan, note(bob, """{"name":"bob"}""", kind = 0))
            serving(mcp(relay))
            val expected = listOf("""{"list":"Writers","beat":"news"}""", """{"list":"Editors","desk":"world"}""", """{"other":"x"}""")
            val asks = store.deadlines.size
            val rows = client.call("events_search", """{"query":"include:spam","kinds":[9999,39999]}""").answer().rows()
            assertEquals(2, store.deadlines.size - asks, "the search, and one read behind it")
            assertEquals(expected, rows.map { it["fields"].toString() })
            assertEquals(listOf("bob", "bob", "bob"), rows.map { it.string("author_name") })
            val got = client.call("events_get", """{"ids":["${item.id}","${editor.id}","${orphan.id}"]}""").answer().rows()
            assertEquals(expected, got.map { it["fields"].toString() })
            val full = client.call("events_search", """{"query":"include:spam","kinds":[39999],"format":"full"}""").answer().rows()
            assertTrue(full.all { "event" in it && "fields" !in it }, "the signed event has its tags already")
        }

    @Test
    fun `a relay that takes too few filters for the headers still names the authors`(): Unit =
        testApplication {
            val relay = relay(RelayLimits(maxFilters = 1, maxLimit = 5_000, defaultLimit = 500))
            publish(relay, note(bob, "", kind = 39999, tags = arrayOf(arrayOf("d", "ann"), arrayOf("z", "39998:${alice.pubKey}:writers"), arrayOf("beat", "news"))), note(bob, """{"name":"bob"}""", kind = 0))
            serving(mcp(relay))
            val row =
                client
                    .call("events_search", """{"query":"include:spam","kinds":[39999]}""")
                    .answer()
                    .rows()
                    .single()
            assertEquals("bob", row.string("author_name"))
            assertEquals("""{"beat":"news"}""", row["fields"].toString())
        }

    @Test
    fun `events_get gives one list among events without fields the room they leave`(): Unit =
        testApplication {
            val relay = relay()
            val list = note(alice, "", kind = 30392, tags = arrayOf(arrayOf("d", "l"), *(1..100).map { arrayOf("p", it.toString(16).padStart(64, '0')) }.toTypedArray()))
            val notes = (1..19).map { note(bob, "note $it", at = 1_764_000_000L + it) }
            publish(relay, list, *notes.toTypedArray())
            serving(mcp(relay))
            val got = client.call("events_get", """{"ids":[${(notes + list).joinToString(",") { "\"${it.id}\"" }}]}""", version = "2025-06-18").answer().rows()
            assertEquals(20, got.size)
            assertEquals(
                100,
                got
                    .last()["fields"]!!
                    .jsonObject["members"]!!
                    .jsonArray.size,
            )
        }

    @Test
    fun `rows with fields keep the answer to its budget at the relay's most`(): Unit =
        testApplication {
            val relay = relay()
            val header = note(alice, "", kind = 39998, tags = arrayOf(arrayOf("d", "l"), arrayOf("names", "Thing", "Things " + "x".repeat(150)), *(1..30).map { arrayOf("optional", "f$it") }.toTypedArray()))
            val items = (1..150).map { n -> note(bob, "", at = 1_764_000_000L + n, kind = 39999, tags = arrayOf(arrayOf("d", "$n"), arrayOf("z", "39998:${alice.pubKey}:l"), *(1..30).map { arrayOf("f$it", "v".repeat(100)) }.toTypedArray())) }
            val lists = (1..40).map { n -> note(bob, "", at = 1_764_000_000L + n, kind = 30392, tags = arrayOf(arrayOf("d", "$n"), *(1..300).map { arrayOf("p", (n * 1_000 + it).toString(16).padStart(64, '0')) }.toTypedArray())) }
            publish(relay, header, *items.toTypedArray(), *lists.toTypedArray())
            serving(mcp(relay))
            for (kind in listOf(39999, 30392)) {
                for ((version, budget) in listOf(null to ANSWER_CHARS, "2025-06-18" to ANSWER_CHARS / 2)) {
                    val result = client.call("events_search", """{"query":"include:spam","kinds":[$kind],"limit":5000}""", version = version)
                    val rows = result.answer().rows()
                    assertTrue(result.text().length <= budget, "kind $kind: ${result.text().length} characters")
                    assertTrue(rows.size >= 3 && rows.all { "fields" in it }, "kind $kind: ${rows.size} rows")
                }
            }
            val ids = lists.take(20)
            val got = client.call("events_get", """{"ids":[${ids.joinToString(",") { "\"${it.id}\"" }}]}""", version = "2025-06-18")
            assertEquals(ids.map { it.id }, got.answer().rows().map { it.string("id") }, "fields share the room, so no event asked for loses its row")
            assertTrue(got.answer().rows().all { it["fields"]!!.jsonObject["members_total"]!!.jsonPrimitive.int == 300 })
            assertTrue(got.text().length <= ANSWER_CHARS / 2)
        }

    /** Where [value] departs from [schema], read with the keywords the tools' output schemas use; a property no schema names is one. */
    private fun departures(
        value: JsonElement,
        schema: JsonObject,
        at: String = "$",
    ): List<String> =
        when (schema["type"]?.jsonPrimitive?.content) {
            "object" -> {
                val o = value as? JsonObject ?: return listOf("$at is not an object")
                val props = schema["properties"]?.jsonObject
                val extra = schema["additionalProperties"] as? JsonObject
                schema["required"]
                    ?.jsonArray
                    .orEmpty()
                    .map { it.jsonPrimitive.content }
                    .filter { it !in o }
                    .map { "$at lacks $it" } +
                    o.flatMap { (k, v) ->
                        val sub = props?.get(k) as? JsonObject ?: extra
                        when {
                            sub != null -> departures(v, sub, "$at.$k")
                            props != null -> listOf("$at.$k is not in the schema")
                            else -> emptyList()
                        }
                    }
            }

            "array" -> {
                (value as? JsonArray)?.withIndex()?.flatMap { (i, v) -> departures(v, schema["items"]!!.jsonObject, "$at[$i]") } ?: listOf("$at is not an array")
            }

            "string" -> {
                listOfNotNull("$at is not a string".takeIf { (value as? JsonPrimitive)?.isString != true })
            }

            "integer" -> {
                listOfNotNull("$at is not an integer".takeIf { (value as? JsonPrimitive)?.let { !it.isString && it.longOrNull != null } != true })
            }

            "boolean" -> {
                listOfNotNull("$at is not a boolean".takeIf { (value as? JsonPrimitive)?.let { !it.isString && it.booleanOrNull != null } != true })
            }

            else -> {
                listOf("$at: the schema names no type")
            }
        }

    @Test
    fun `every answer that is not an error is also data that keeps to its tool's output schema`(): Unit =
        testApplication {
            val relay = relay()
            val article = note(alice, "a long read", tags = arrayOf(arrayOf("d", "perma"), arrayOf("title", "Permaculture"), arrayOf("t", "garden"), arrayOf("p", bob.pubKey)), kind = 30023)
            val answer = note(bob, "a comment", tags = arrayOf(arrayOf("e", article.id)), kind = 1111)
            val review = note(alice, "good", tags = arrayOf(arrayOf("d", "q"), arrayOf("rating", "0.9"), arrayOf("m", "book")), kind = 34259)
            val item = note(alice, "", tags = arrayOf(arrayOf("d", "i"), *(1..30).map { arrayOf("n", "$it") }.toTypedArray()), kind = 39999)
            publish(relay, article, answer, review, item, note(alice, """{"name":"alice"}""", kind = 0), *(1..60).map { note(bob, "word ".repeat(200) + it, at = 1_764_000_000L + it) }.toTypedArray())
            serving(mcp(relay, profiles = { _, _, _ -> ScoredSearch(listOf(ScoredSearch.Hit(alice.pubKey, 1.5)), house) }))
            val schemas =
                Json
                    .parseToJsonElement(client.rpc("tools/list", version = "2025-06-18").bodyAsText())
                    .jsonObject["result"]!!
                    .jsonObject["tools"]!!
                    .jsonArray
                    .associate { it.jsonObject["name"]!!.jsonPrimitive.content to it.jsonObject["outputSchema"]!!.jsonObject }
            val calls =
                listOf(
                    "events_search" to """{"query":"include:spam","kinds":[30023]}""",
                    "events_search" to """{"query":"include:spam","kinds":[30023],"format":"full"}""",
                    "events_search" to """{"query":"include:spam","limit":200}""",
                    "events_search" to """{"query":"include:spam","kinds":[34259,39999]}""",
                    "events_get" to """{"ids":["${review.id}","${item.id}"]}""",
                    "events_search" to """{"query":"include:spam kind:2","kinds":[1]}""",
                    "events_search" to """{"query":"nothing like it observer:${NPub.create(alice.pubKey)}"}""",
                    "events_get" to """{"ids":["${article.id}","${"ab".repeat(32)}"],"replies":5,"observer":"include:spam"}""",
                    "events_get" to """{"ids":["${NPub.create(alice.pubKey)}"],"format":"full"}""",
                    "people_find" to """{"query":"alice","observer":"${NPub.create(bob.pubKey)}"}""",
                    "events_count" to """{"query":"include:spam"}""",
                    "events_count" to """{"query":"include:spam kind:2","kinds":[1]}""",
                )
            for ((tool, args) in calls) {
                val result = client.call(tool, args, version = "2025-06-18")
                val structured = assertNotNull(result["structuredContent"], "$tool $args").jsonObject
                assertEquals(result.answer(), structured, "$tool $args: the text is the data, serialized")
                assertEquals(emptyList(), departures(structured, schemas.getValue(tool)), "$tool $args")
            }
            assertTrue(client.call("events_search", """{"query":"include:spam","answer":true}""", version = "2025-06-18").let { it.isError() && it["structuredContent"] == null })
        }

    @Test
    fun `an answer sent as data and as text keeps both copies inside the one budget`(): Unit =
        testApplication {
            val relay = relay()
            publish(relay, *(1..100).map { note(alice, "$it " + "fit ".repeat(60), at = 1_764_000_000L + it) }.toTypedArray())
            serving(mcp(relay))
            assertEquals(
                100,
                client
                    .call("events_search", """{"query":"include:spam","limit":100}""")
                    .answer()["results"]!!
                    .jsonArray.size,
                "text alone has the whole budget",
            )
            val both = client.call("events_search", """{"query":"include:spam","limit":100}""", version = "2025-11-25")
            val shown = both.answer()["shown"]!!.jsonPrimitive.int
            assertTrue(shown in 1 until 100, "shown: $shown")
            assertTrue(both.text().length + both["structuredContent"].toString().length <= ANSWER_CHARS, "${both.text().length} characters, twice")
            assertEquals(
                "resource_link",
                both["content"]!!
                    .jsonArray[1]
                    .jsonObject["type"]!!
                    .jsonPrimitive.content,
                "the rest is a link",
            )
        }

    @Test
    fun `the cut answer keeps to its budget whatever the digits of shown`() {
        val total = 1_000
        val lengths = List(total) { 100 }

        fun render(
            base: Int,
            shown: Int,
            rows: Int,
        ) = buildString {
            append("x".repeat(base))
            if (shown < total) append(",\"shown\":$shown")
            append(lengths.take(rows).joinToString(",") { "r".repeat(it) })
        }
        for (base in 1_000..1_202) {
            val shown = rowsThatFit(total, lengths) { s, r -> render(base, s, r) }
            val size = render(base, shown, shown).length
            assertTrue(size <= ANSWER_CHARS, "base $base: $shown rows make $size characters")
            assertTrue(render(base, shown + 1, shown + 1).length > ANSWER_CHARS, "base $base: one more row would have fit")
        }
    }

    private fun elapsed(block: () -> Unit): Duration {
        val t0 = System.nanoTime()
        block()
        return (System.nanoTime() - t0).nanoseconds
    }

    @Test
    fun `a read that ran to the call's deadline is answered then with what it read`(): Unit =
        testApplication {
            val relay = relay()
            publish(relay, *(1..5).map { note(alice, "trickle $it", at = 1_764_000_000L + it, kind = TRICKLE_KIND) }.toTypedArray())
            serving(mcp(relay, callDeadline = 3.seconds))
            store.namesStall = true
            var a: JsonObject? = null
            val took = elapsed { runBlocking { a = client.call("events_search", """{"query":"include:spam kind:$TRICKLE_KIND"}""").answer() } }
            assertEquals(5, a!!["returned"]!!.jsonPrimitive.int)
            assertFalse(a["complete"]!!.jsonPrimitive.boolean)
            assertTrue(took < 3.8.seconds, "answered ${took.inWholeMilliseconds} ms after the call, past its 3 s")
        }

    @Test
    fun `an empty answer's trust check has only what is left of the call`(): Unit =
        testApplication {
            store.slow = 2.seconds
            serving(mcp(callDeadline = 3.seconds, trustChain = { awaitCancellation() }))
            var a: JsonObject? = null
            val took = elapsed { runBlocking { a = client.call("events_search", """{"query":"zzzz kind:$SLOW_KIND"}""", path = "/mcp/${NPub.create(alice.pubKey)}").answer() } }
            assertEquals(0, a!!["returned"]!!.jsonPrimitive.int)
            assertTrue(took < 3.8.seconds, "answered ${took.inWholeMilliseconds} ms after the call, past its 3 s")
        }

    @Test
    fun `a grouped count runs its count and its grouping at once`(): Unit =
        testApplication {
            store.slow = 2.seconds
            val grouper =
                object : StatsQueries {
                    override suspend fun group(
                        pipeline: String,
                        scope: StatsYql.Scope,
                        source: EngineReads.Source,
                    ): JsonObject {
                        delay(2.seconds)
                        return Json.parseToJsonElement("""{"children":[{"id":"group:root:0","children":[{"id":"grouplist:kind","children":[{"id":"group:long:1","value":"$SLOW_KIND","fields":{"count()":0}}]}]}]}""").jsonObject
                    }
                }
            serving(mcp(groupings = grouper, callDeadline = 3.seconds))
            var a: JsonObject? = null
            val args = """{"query":"include:spam","kinds":[$SLOW_KIND],"group_by":"kind","since":"2025-11-01","until":"2025-11-30"}"""
            val took = elapsed { runBlocking { a = client.call("events_count", args).answer() } }
            assertEquals(0, a!!["total"]!!.jsonPrimitive.int)
            assertEquals(1, a["groups"]!!.jsonArray.size)
            assertTrue(took < 3.seconds, "a 2 s count and a 2 s grouping took ${took.inWholeMilliseconds} ms")
        }

    @Test
    fun `a call's wait for a slot comes out of its deadline`(): Unit =
        testApplication {
            store.slow = 1800.milliseconds
            serving(mcp(concurrency = 1, clientConcurrency = 2, slotWait = 2.seconds, callDeadline = 3.seconds))
            client.call("events_search", """{"query":"include:spam"}""")
            coroutineScope {
                val first = async { client.call("events_search", """{"query":"include:spam kind:$SLOW_KIND"}""") }
                untilSlowStarted()
                val t0 = System.nanoTime()
                val second = client.call("events_search", """{"query":"include:spam kind:$STALLED_KIND"}""")
                val took = (System.nanoTime() - t0).nanoseconds
                assertContains(second.text(), "did not answer")
                assertTrue(took < 3.6.seconds, "waited for the slot, then read for ${took.inWholeMilliseconds} ms in all, past its 3 s")
                assertFalse(first.await().isError(), "the first call held the slot")
            }
        }

    @Test
    fun `a tool that fails unexpectedly is a tool error and the log names only the failure's class`(): Unit =
        testApplication {
            val logged = Collections.synchronizedList(mutableListOf<String>())
            val failing = McpTool("events_search", "Search", "", ToolInput(mapOf("query" to ArgSchema.Text("q")), required = listOf("query"))) { _, _ -> error("the words searched") }
            serving(
                RelayMcp(
                    config = McpConfig(publicUrl = "https://search.example/mcp"),
                    relay = relay(),
                    defaultLimit = 50,
                    maxLimit = 5_000,
                    groupings = null,
                    expansionPerRead = 1_000,
                    log = { logged += it },
                    toolsOf = { listOf(failing) },
                ),
            )
            val response = client.rpc("tools/call", """{"name":"events_search","arguments":{"query":"the words searched"}}""")
            assertEquals(HttpStatusCode.OK, response.status)
            val result = Json.parseToJsonElement(response.bodyAsText()).jsonObject["result"]!!.jsonObject
            assertTrue(result.isError(), result.toString())
            assertFalse("the words searched" in result.text())
            assertEquals(1, logged.size, "$logged")
            assertContains(logged.single(), "IllegalStateException")
            assertFalse("the words searched" in logged.single(), "nothing an agent searched is logged")
        }

    @Test
    fun `an addressable event whose d tag no naddr can hold is still a row, pointed at by its id`(): Unit =
        testApplication {
            val relay = relay()
            val long = note(alice, "a long d", tags = arrayOf(arrayOf("d", "x".repeat(300))), kind = 30023)
            publish(relay, long)
            serving(mcp(relay))
            val row =
                client
                    .call("events_search", """{"query":"include:spam","kinds":[30023]}""")
                    .answer()["results"]!!
                    .jsonArray
                    .single()
                    .jsonObject
            assertTrue(row["nostr"]!!.jsonPrimitive.content.startsWith("nevent1"), "$row")
            assertEquals("30023:${alice.pubKey}:${"x".repeat(300)}", row["address"]!!.jsonPrimitive.content)
        }

    @Test
    fun `a chronological sort is not a deep ranked read and a termless one exports page by page`(): Unit =
        testApplication {
            val relay = relay()
            publish(relay, *(1..300).map { note(alice, "lora $it", at = 1_764_000_000L + it) }.toTypedArray())
            serving(mcp(relay, deepConcurrency = 1))
            coroutineScope {
                val deep = async { client.call("events_search", """{"query":"lora include:spam kind:$STALLED_KIND","limit":2000}""") }
                untilStalled()
                val recent = client.call("events_search", """{"query":"lora sort:recent include:spam","limit":2000}""").answer()
                assertEquals(300, recent["returned"]!!.jsonPrimitive.int, "and it took no deep slot")
                deep.await()
            }
            index.largestAsk.set(0)
            val export = client.get("/mcp/search?q=${URLEncoder.encode("include:spam sort:recent", Charsets.UTF_8)}&kinds=1&limit=300")
            assertEquals(300, export.bodyAsText().lines().count { it.isNotEmpty() })
            assertTrue(index.largestAsk.get() < 300, "the export was read in pages, the largest asking ${index.largestAsk.get()}")
        }

    @Test
    fun `a union's growth past limit is the union's, and a filter that reached its own limit is named`(): Unit =
        testApplication {
            val relay = relay()
            val notes = (1..3).map { note(alice, "tagged $it", at = 1_764_000_000L + it, tags = arrayOf(arrayOf("t", "lora"))) }
            val labels = (1..4).map { note(bob, "", at = 1_764_000_100L + it, tags = arrayOf(arrayOf("L", "#t"), arrayOf("l", "lora", "#t"), arrayOf("e", "%064x".format(it))), kind = 1985) }
            publish(relay, *(notes + labels).toTypedArray())
            serving(mcp(relay))
            val a = client.call("events_search", """{"query":"include:spam #lora","limit":5}""").answer()
            assertEquals(7, a["returned"]!!.jsonPrimitive.int, "${a["asked"]}")
            val notesSaid = a["notes"]!!.jsonArray.map { it.jsonPrimitive.content }
            assertTrue(notesSaid.none { "records its hits point at" in it }, "nothing was expanded: $notesSaid")
            assertTrue(notesSaid.any { "filters together" in it }, "$notesSaid")
            val reached = notesSaid.single { "there may be more" in it }
            assertContains(reached, "#l")
            assertFalse("#t" in reached, "the #t filter sent 3 of its 5: $reached")
        }

    private companion object {
        const val SLOW_KIND = 7_779
        const val TRICKLE_KIND = 7_778
        const val STALLED_KIND = 7_777
    }
}
