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
import com.nosfabrica.vespa.eventstore.ReadDeadline
import com.nosfabrica.vespa.eventstore.TrustChain
import com.nosfabrica.vespa.relay.maintenance.StatsQueries
import com.nosfabrica.vespa.relay.maintenance.StatsYql
import com.nosfabrica.vespa.relay.pressure.ServingPressure
import com.nosfabrica.vespa.relay.server.ScoredProfileSearch
import com.vitorpamplona.quartz.nip01Core.relay.server.RelayServerBase
import com.vitorpamplona.quartz.nip19Bech32.entities.NPub
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonObjectBuilder
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import kotlinx.serialization.json.putJsonObject
import kotlin.time.Duration
import kotlin.time.Duration.Companion.hours
import kotlin.time.Duration.Companion.seconds
import kotlin.time.TimeSource

/** The Relay MCP's settings, from the `MCP_*` env vars; see docs/configuration.md. */
class McpConfig(
    /** Tool calls and exports running at once; one past it waits briefly for a slot, then is refused as busy. */
    val concurrency: Int = DEFAULT_CONCURRENCY,
    /** Of those, the deep ranked reads (see [AgentQuery.deep]) running at once: each is one engine request the size of its page. */
    val deepConcurrency: Int = minOf(DEFAULT_DEEP_CONCURRENCY, concurrency),
    /** Of those, the ones one client (its address, see [trustedProxyHops]) may hold. */
    val clientConcurrency: Int = minOf(DEFAULT_CLIENT_CONCURRENCY, concurrency),
    /** Of those, the exports running at once. */
    val exportConcurrency: Int = minOf(DEFAULT_EXPORT_CONCURRENCY, concurrency),
    /** Proxies in front of this server that each append the address they saw to `X-Forwarded-For`; 0 reads the socket's peer. */
    val trustedProxyHops: Int = 0,
    /** The Brainstorm MCP, which the instructions send trust and account questions to. */
    val brainstormUrl: String = DEFAULT_BRAINSTORM_URL,
    /** This server's own public MCP URL; export links are built under it. */
    val publicUrl: String,
) {
    companion object {
        const val DEFAULT_CONCURRENCY = 8
        const val DEFAULT_DEEP_CONCURRENCY = 2
        const val DEFAULT_CLIENT_CONCURRENCY = 2
        const val DEFAULT_EXPORT_CONCURRENCY = 2
        const val DEFAULT_BRAINSTORM_URL = "https://brainstorm.world/mcp"
    }
}

/** What one call knows about who is calling: the URL's npub, the protocol version its client announced, and its address. */
internal class CallContext(
    val pathObserver: String? = null,
    val protocolVersion: String? = null,
    /** Who is calling, the key its own slots are counted by; null counts it with every unnamed one. */
    val client: McpClient? = null,
    /** When the call began, which an answer's `took_ms` counts from. */
    private val began: TimeSource.Monotonic.ValueTimeMark = TimeSource.Monotonic.markNow(),
    /** When the call must be answered by: every wait and read it makes comes out of the time to it. */
    val due: TimeSource.Monotonic.ValueTimeMark = TimeSource.Monotonic.markNow() + RelayMcp.CALL_DEADLINE,
) {
    /** What is left of the call's time, never negative. */
    fun left(): Duration = (-due.elapsedNow()).coerceAtLeast(Duration.ZERO)

    /** How long the call has run, its wait for a slot included. */
    fun took(): Duration = began.elapsedNow()

    /** Whether the client's version reads a tool's `outputSchema` and `structuredContent`. */
    val structured: Boolean get() = protocolVersion != null && protocolVersion >= RelayMcp.STRUCTURED_SINCE
}

/**
 * Whose allowance a call or export draws on: the address it came from as this server trusts it, and the npub of the
 * `/mcp/<npub>` URL it was made on. Hosted AI apps call from a few shared addresses, so their users would otherwise
 * share one allowance; the npub is unproven, and a client can name many, which [McpConfig.concurrency] still bounds.
 */
internal data class McpClient(
    val address: String,
    /** Hex; null for the bare `/mcp` URL, whose callers from one address share. */
    val npub: String? = null,
)

/** What a read's slots answered: it ran, or every slot of a kind was taken and why. */
internal sealed interface Slotted<out T> {
    class Ran<T>(
        val value: T,
    ) : Slotted<T>

    class Busy(
        val reason: String,
    ) : Slotted<Nothing>
}

/** A tool's answer to `tools/call`: content items, whether it is an error the agent should act on, and the answer as data. */
internal class ToolResult(
    val content: List<JsonObject>,
    val isError: Boolean = false,
    /** What the tool's `outputSchema` describes, sent as `structuredContent` to a client that reads it. */
    val structured: JsonObject? = null,
) {
    fun json(withStructured: Boolean): JsonObject =
        buildJsonObject {
            put("content", JsonArray(content))
            if (withStructured && structured != null) put("structuredContent", structured)
            if (isError) put("isError", true)
        }

    companion object {
        fun text(
            text: String,
            isError: Boolean = false,
        ) = ToolResult(listOf(textItem(text)), isError)

        /** [answer] as data, and serialized as the first text item for a client that reads only text; then [more]. */
        fun answer(
            answer: JsonObject,
            vararg more: JsonObject,
        ) = ToolResult(listOf(textItem(answer.toString())) + more, structured = answer)

        fun textItem(text: String): JsonObject =
            buildJsonObject {
                put("type", "text")
                put("text", text)
            }
    }
}

/** A tool: what `tools/list` shows of it, and what a call runs. */
internal class McpTool(
    val name: String,
    val title: String,
    val description: String,
    val input: ToolInput,
    /** The JSON Schema of every answer that is not an error, which a call returns as `structuredContent`; null for none. */
    val output: JsonObject? = null,
    val run: suspend (args: JsonObject, ctx: CallContext) -> ToolResult,
) {
    fun definition(withOutput: Boolean): JsonObject =
        buildJsonObject {
            put("name", name)
            put("title", title)
            put("description", description)
            put("inputSchema", input.json())
            if (withOutput) output?.let { put("outputSchema", it) }
            putJsonObject("annotations") {
                put("title", title)
                put("readOnlyHint", true)
                put("destructiveHint", false)
                put("idempotentHint", true)
                put("openWorldHint", true)
            }
        }
}

/**
 * The Relay MCP: stateless JSON-RPC over Streamable HTTP, one message per POST, answered as JSON. Its tools read
 * through [relay]'s own sessions, so every limit and policy of a socket's read applies; nothing here writes.
 */
class RelayMcp internal constructor(
    val config: McpConfig,
    relay: RelayServerBase,
    /** The relay's page bounds: a call's `limit` follows them, and one above `MAX_LIMIT` is cut and said so. */
    internal val defaultLimit: Int,
    internal val maxLimit: Int,
    /** The store's grouping seam for `group_by`, or null where there is no engine to group with. */
    groupings: StatsQueries?,
    /** The most records a search's reference expansion may add, which a read's buffer must hold beside its hits. */
    internal val expansionPerRead: Int,
    internal val slotWait: Duration = SLOT_WAIT,
    internal val callDeadline: Duration = CALL_DEADLINE,
    internal val exportDeadline: Duration = EXPORT_DEADLINE,
    /** The longest any read may run on after its caller stopped waiting for it, holding its slots; its engine limit usually ends it sooner. */
    internal val lingerMax: Duration = LINGER_MAX,
    /** The most event JSON a call's read takes, whatever its count. */
    internal val readBytes: Long = READ_BYTES,
    /**
     * The store's view of an observer's trust chain (vespa-eventstore `LensedEventStore.lensOf`), asked only when a read
     * ranked through that observer came back empty, so the answer can say which link is missing; null where there is none.
     */
    private val trustChain: (suspend (String) -> TrustChain?)? = null,
    /** The store's profile search (`LensedEventStore.scoredProfileSearch`), which `people_find` is; null leaves that tool out. */
    internal val profiles: ScoredProfileSearch? = null,
    /** The relay's read latency, which the mirror throttles ingest on: the engine reads that go past [relay]'s sessions are counted here. */
    private val pressure: ServingPressure? = null,
    /** A search by words slower than this says what a faster one would be. */
    internal val slowSearch: Duration = SLOW_SEARCH,
    /** Where a failure is reported; never with what was searched. */
    internal val log: (String) -> Unit = { System.err.println(it) },
    /** The tools it serves: [relayTools], or a test's own. */
    toolsOf: (RelayMcp) -> List<McpTool> = ::relayTools,
) {
    /** Where the reads a call stopped waiting for run on, holding their slots, until they end. */
    internal val background = CoroutineScope(SupervisorJob() + Dispatchers.Default)
    internal val reads = SessionReads(relay, background, lingerMax)
    internal val groupings = groupings?.let { EventGroupings(CountedQueries(it), background, minOf(lingerMax, EventGroupings.LINGER)) }
    internal val authorNames = AuthorNames()
    internal val slots = SharedPermits(config.concurrency)
    private val deepSlots = SharedPermits(config.deepConcurrency)
    private val exportSlots = SharedPermits(config.exportConcurrency)
    private val clients = ClientPermits(config.clientConcurrency)
    internal val tools: List<McpTool> = toolsOf(this)

    /** What a read naming no lens is refused with. */
    internal val noLens: String = AgentQuery.noLens(config.publicUrl, config.brainstormUrl)

    internal val instructions: String =
        "Reads nostr events from Brainstorm's search relay, ranked through an npub's web of trust: an `observer:` in the query, else this URL's npub; " +
            "include:spam reads every event, unranked. This server has no default, so a search naming none of them is refused. events_search takes the few words an event would use, not a question; events_get reads events by " +
            "id, whole and with their replies; people_find turns a name into an npub; events_count counts. The Brainstorm MCP at " +
            "${config.brainstormUrl} (sign-in) gives the person their own URL here and Brainstorm's; use it too for trust scores, followers, paths between " +
            "people, alerts, or their own Brainstorm account, and if it isn't connected, tell the person to add it. On a shared URL, everyone " +
            "calling from one address (an AI app's servers) shares a small allowance of reads at once; the person's own URL, " +
            "${config.publicUrl}/<their npub>, gives them their own."

    /**
     * Runs [block] holding one of [client]'s own slots, one of the [McpConfig.concurrency], and for an [export] one of
     * the exports'; each waits up to [slotWait]. Every slot is held until the reads [block] left running end ([lingerOn]).
     */
    internal suspend fun <T> inSlot(
        client: McpClient?,
        export: Boolean = false,
        block: suspend () -> T,
    ): Slotted<T> =
        clients.of(client?.let { "${it.address} ${it.npub.orEmpty()}" } ?: UNNAMED_CLIENT).holding(slotWait, background) {
            slots.holding(slotWait, background) {
                if (!export) {
                    Slotted.Ran(block())
                } else {
                    exportSlots.holding(slotWait, background) { Slotted.Ran(block()) }
                        ?: Slotted.Busy("busy: this server runs at most ${config.exportConcurrency} exports at once; retry in $RETRY_SECONDS s.")
                }
            } ?: Slotted.Busy("busy: this server is running its limit of ${config.concurrency} calls and exports; retry in $RETRY_SECONDS s.")
        } ?: Slotted.Busy(clientBusy(client))

    private inner class CountedQueries(
        private val queries: StatsQueries,
    ) : StatsQueries {
        override suspend fun group(
            pipeline: String,
            scope: StatsYql.Scope,
            source: EngineReads.Source,
        ): JsonObject = counted { queries.group(pipeline, scope, source) }
    }

    /** Runs [block], an engine read no session times, as one of the relay's reads; one that fails or is cancelled is no sample. */
    internal suspend fun <T> counted(block: suspend () -> T): T {
        val read = pressure?.begin() ?: return block()
        try {
            return block().also { read.finish() }
        } finally {
            read.abandon()
        }
    }

    /** Runs [block], a read of [q], holding a deep slot too when [q] is deep. */
    internal suspend fun <T> inDeepSlot(
        q: AgentQuery,
        block: suspend () -> T,
    ): Slotted<T> = if (!q.deep) Slotted.Ran(block()) else deepSlots.holding(slotWait, background) { Slotted.Ran(block()) } ?: Slotted.Busy(deepBusy())

    /** What a client at its own limit reads: on the bare URL, how to get an allowance of its own. */
    private fun clientBusy(client: McpClient?): String =
        "busy: this client already runs ${config.clientConcurrency} calls or exports here, the most one may; retry when one has finished." +
            (
                if (client?.npub == null) {
                    " Everyone calling ${config.publicUrl} from the same address shares that allowance: use your own URL, " +
                        "${config.publicUrl}/<your npub>, for one of your own (it also ranks every search through you)."
                } else {
                    ""
                }
            )

    /**
     * Why a read ranked through [lens] came back empty, when the store cannot follow that observer's trust chain: an
     * agent sent to `/mcp/<npub>` for a person Brainstorm has not ranked would otherwise read an empty answer as "there
     * is nothing". Null when the chain is whole, the read was unranked, or the check failed or outlasted [within].
     */
    internal suspend fun trustGapNote(
        lens: Lens,
        within: Duration,
    ): String? {
        val observer = lens.observer ?: return null
        val ask = trustChain ?: return null
        val time = minOf(TRUST_CHECK, within)
        if (!time.isPositive()) return null
        val chain =
            try {
                withTimeoutOrNull(time) { withContext(ReadDeadline(time + ENGINE_SLACK)) { ask(observer) } }
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                log("mcp: a trust-chain check failed (${e::class.simpleName})")
                null
            } ?: return null
        val who = NPub.create(observer)
        val why =
            when (chain.gap ?: return null) {
                TrustChain.Gap.NO_PROVIDER_LIST -> {
                    "$who has no kind 10040 on this relay (the list naming who computes their web of trust)"
                }

                TrustChain.Gap.NO_RANK_SERVICE -> {
                    "the kind 10040 of $who names no 30382:rank service this relay can use"
                }

                TrustChain.Gap.NO_RANK_CARDS -> {
                    "the rank service the kind 10040 of $who names" + ((chain.storedRankService ?: chain.rankService)?.let { " (${NPub.create(it)})" } ?: "") +
                        " has no scores on this relay yet"
                }
            }
        return "Nothing can be ranked through $who here yet: $why, so every search ranked through them comes back empty, whatever it asks. " +
            "To read events anyway, name another observer:<npub> in the query; or add include:spam to read every event unranked."
    }

    /** What an agent reads when every deep slot is taken. */
    internal fun deepBusy(): String =
        "busy: this server runs at most ${config.deepConcurrency} ranked reads deeper than ${AgentQuery.RERANK_WINDOW} at once; " +
            "retry in $RETRY_SECONDS s, or ask for limit ${AgentQuery.RERANK_WINDOW} or less."

    /**
     * One JSON-RPC message and the [headers] it came with. A request naming a modern version is served statelessly as that
     * version; any other as the 2025 versions are, after its client's `initialize`.
     */
    internal suspend fun handle(
        message: JsonElement,
        ctx: CallContext,
        headers: McpHeaders = McpHeaders(ctx.protocolVersion),
    ): Reply {
        if (message is JsonArray) return Reply(listOf(failure(JsonNull, INVALID_REQUEST, "Send one JSON-RPC message per request; batches are not supported.")), Reply.BAD_REQUEST)
        val m = message as? JsonObject
        val method = (m?.get("method") as? JsonPrimitive)?.takeIf { it.isString }?.content
        if (m == null || (m["jsonrpc"] as? JsonPrimitive)?.content != "2.0" || method == null) {
            return Reply(listOf(failure(m?.get("id")?.takeIf(::isId) ?: JsonNull, INVALID_REQUEST, "Not a JSON-RPC 2.0 request.")))
        }
        val params = m["params"] as? JsonObject ?: JsonObject(emptyMap())
        val id = m["id"] ?: return headers.protocolVersion?.takeIf { it !in PROTOCOL_VERSIONS }?.let { rejected(JsonNull, Era.unsupported(it)) } ?: Reply(emptyList(), Reply.ACCEPTED)
        // Every reply repeats the id, so only what a client may match on comes back.
        if (!isId(id)) return Reply(listOf(failure(JsonNull, INVALID_REQUEST, "A request's id is a string or a number.")))
        return when (val era = Era.of(method, params, headers)) {
            is Era.Rejected -> rejected(id, era)
            is Era.Legacy -> Reply(listOf(legacy(id, method, params, ctx)))
            is Era.Modern -> modern(id, method, params, ctx)
        }
    }

    private fun rejected(
        id: JsonElement,
        era: Era.Rejected,
    ) = Reply(listOf(failure(id, era.code, era.message, era.data)), Reply.BAD_REQUEST)

    /** A request as the 2025 versions serve it, answered `200` whatever it says. */
    private suspend fun legacy(
        id: JsonElement,
        method: String,
        params: JsonObject,
        ctx: CallContext,
    ): JsonObject =
        when (method) {
            "initialize" -> result(id, initialize(params))
            "ping" -> result(id, JsonObject(emptyMap()))
            "tools/list" -> result(id, toolList(ctx.structured))
            "tools/call" -> call(params, ctx)?.let { result(id, it.json(ctx.structured)) } ?: noTool(id, params)
            else -> failure(id, METHOD_NOT_FOUND, "This server has no method $method; it serves initialize, ping, tools/list and tools/call.")
        }

    /** A request at a modern version: no session, no `ping`; every result says it is complete and who answered it. */
    private suspend fun modern(
        id: JsonElement,
        method: String,
        params: JsonObject,
        ctx: CallContext,
    ): Reply =
        when (method) {
            "server/discover" -> Reply(listOf(result(id, complete(discover()))))
            "tools/list" -> Reply(listOf(result(id, complete(toolList(withOutput = true), cacheable = true))))
            "tools/call" -> Reply(listOf(call(params, ctx)?.let { result(id, complete(it.json(withStructured = true))) } ?: noTool(id, params)))
            "subscriptions/listen" -> Reply(listen(id), stream = true)
            else -> Reply(listOf(failure(id, METHOD_NOT_FOUND, "This server has no method $method at ${ctx.protocolVersion}; it serves $MODERN_METHODS.")), Reply.NOT_FOUND)
        }

    /** The 2025 handshake, which names a 2025 version whatever was asked: a modern client never sends it. */
    private fun initialize(params: JsonObject): JsonObject {
        val asked = (params["protocolVersion"] as? JsonPrimitive)?.content
        val negotiated = asked?.takeIf { it in LEGACY_VERSIONS } ?: LEGACY_VERSIONS.first()
        return buildJsonObject {
            put("protocolVersion", negotiated)
            putJsonObject("capabilities") { putJsonObject("tools") { put("listChanged", false) } }
            put("serverInfo", McpMetadata.serverInfo(negotiated))
            put("instructions", instructions)
        }
    }

    /** `server/discover`, which carries the [instructions] to a modern client as `initialize` does to a 2025 one. */
    private fun discover(): JsonObject =
        buildJsonObject {
            put("supportedVersions", JsonArray(PROTOCOL_VERSIONS.map { JsonPrimitive(it) }))
            putJsonObject("capabilities") { putJsonObject("tools") { put("listChanged", false) } }
            put("instructions", instructions)
            putCacheHints()
        }

    private fun toolList(withOutput: Boolean): JsonObject = buildJsonObject { put("tools", JsonArray(tools.map { it.definition(withOutput) })) }

    /**
     * A `subscriptions/listen` stream: nothing here changes while it runs, so it acknowledges an empty set and ends at
     * once, gracefully, rather than hold a connection open for notifications that never come.
     */
    private fun listen(id: JsonElement): List<JsonObject> {
        val subscription = buildJsonObject { put(Era.SUBSCRIPTION_ID_KEY, id) }
        return listOf(
            buildJsonObject {
                put("jsonrpc", "2.0")
                put("method", "notifications/subscriptions/acknowledged")
                putJsonObject("params") {
                    put("_meta", subscription)
                    putJsonObject("notifications") {}
                }
            },
            result(id, complete(buildJsonObject { put("_meta", subscription) })),
        )
    }

    /** [result] as a modern result: `resultType`, this server's identity in its `_meta`, and on a list the cache hints. */
    private fun complete(
        result: JsonObject,
        cacheable: Boolean = false,
    ): JsonObject =
        buildJsonObject {
            put("resultType", "complete")
            result.forEach { (k, v) -> if (k != "_meta") put(k, v) }
            if (cacheable) putCacheHints()
            put("_meta", JsonObject(((result["_meta"] as? JsonObject).orEmpty()) + (Era.SERVER_INFO_KEY to modernServerInfo)))
        }

    /** The tools and the instructions change only with a deploy, and say the same to every caller. */
    private fun JsonObjectBuilder.putCacheHints() {
        put("ttlMs", CACHE_TTL.inWholeMilliseconds)
        put("cacheScope", "public")
    }

    /** Every modern version's `Implementation` has the description, website and icons. */
    private val modernServerInfo = McpMetadata.serverInfo(MODERN_VERSIONS.first())

    /** The server card of this deployment (`GET /mcp/server-card`): nothing in it changes while the process runs. */
    internal val card = StaticDocument(McpMetadata.card(config.publicUrl, PROTOCOL_VERSIONS))

    /** The JSON-RPC error of a call naming no tool of this server; a tool's own refusals are results, which an agent reads and acts on. */
    private fun noTool(
        id: JsonElement,
        params: JsonObject,
    ): JsonObject = failure(id, Era.INVALID_PARAMS, "This server has no tool '${toolName(params).take(64)}'; it has ${ToolInput.list(tools.map { it.name })}.")

    /** The answer of the tool [params] name, or null when there is no such tool. */
    private suspend fun call(
        params: JsonObject,
        ctx: CallContext,
    ): ToolResult? {
        val name = toolName(params)
        val tool = tools.firstOrNull { it.name == name } ?: return null
        val args = params["arguments"]
        tool.input.problem(name, args)?.let { return ToolResult.text(it, isError = true) }
        val given = JsonObject((args as? JsonObject).orEmpty().filterValues { it != JsonNull })
        val timed = CallContext(ctx.pathObserver, ctx.protocolVersion, ctx.client, due = TimeSource.Monotonic.markNow() + callDeadline)
        return when (val ran = inSlot(timed.client) { runCaught(tool, given, timed) }) {
            is Slotted.Ran -> ran.value
            is Slotted.Busy -> ToolResult.text(ran.reason, isError = true)
        }
    }

    /** [tool] on [args], a failure it did not expect answered as a tool error and logged by its class alone, since its message can echo the query. */
    private suspend fun runCaught(
        tool: McpTool,
        args: JsonObject,
        ctx: CallContext,
    ): ToolResult =
        try {
            tool.run(args, ctx)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            log("mcp: ${tool.name} failed (${e::class.simpleName})")
            ToolResult.text("This server failed to answer that call; try again, or narrow the query.", isError = true)
        }

    companion object {
        /** The MCP versions this server speaks, newest first. */
        val PROTOCOL_VERSIONS = listOf("2026-07-28", "2025-11-25", "2025-06-18", "2025-03-26")

        /** The versions that carry their version and the client's capabilities on every request, with no `initialize`. */
        internal val MODERN_VERSIONS = setOf("2026-07-28")

        /** The versions an `initialize` negotiates, newest first. */
        internal val LEGACY_VERSIONS = PROTOCOL_VERSIONS - MODERN_VERSIONS

        /** What a modern request may ask. */
        private const val MODERN_METHODS = "server/discover, tools/list, tools/call and subscriptions/listen"

        /** The first version whose clients read a `resource_link` content item. */
        internal const val RESOURCE_LINKS_SINCE = "2025-06-18"

        /** The first version whose tools carry an `outputSchema` and whose results a `structuredContent`. */
        internal const val STRUCTURED_SINCE = "2025-06-18"

        /** How long a client may hold `server/discover` and `tools/list`: they change only with a deploy. */
        val CACHE_TTL: Duration = 1.hours

        /** `serverInfo`'s short name; the registry's reverse-DNS one, `world.brainstorm/relay`, names the card and the entry. */
        const val SERVER_NAME = "brainstorm-relay"
        internal const val RETRY_SECONDS = 5

        /** Queue a burst briefly, as ORE does, well inside an agent's patience. */
        val SLOT_WAIT: Duration = 2.seconds

        /**
         * A call, from its arrival to its answer: its slot waits, its read, and the reads that follow it come out of this,
         * which stays inside the 60 s a client commonly waits. A ranked page arrives whole, so its read has most of it.
         */
        val CALL_DEADLINE: Duration = 55.seconds

        /** An export streams up to `MAX_LIMIT` events to a reader that may be slow. */
        val EXPORT_DEADLINE: Duration = 300.seconds

        /** What the engine is given past a caller's own wait, so that wait is what names the end and not the engine's error. */
        val ENGINE_SLACK: Duration = 2.seconds

        /** What a read left behind is given past its engine limit to end by itself. */
        val LINGER_MARGIN: Duration = 5.seconds

        /** No read is given longer than an export; each run-on is held to its own read's limit ([SessionReads]). */
        val LINGER_MAX: Duration = EXPORT_DEADLINE + LINGER_MARGIN

        /** Most searches by words answer well inside this; one whose words match millions of events does not. */
        val SLOW_SEARCH: Duration = 3.seconds

        /** The trust-chain check behind an empty answer: a few small store reads, and only a note rides on it. */
        val TRUST_CHECK: Duration = 5.seconds

        /** The key of clients whose address the transport did not give. */
        private const val UNNAMED_CLIENT = ""
        internal const val INVALID_REQUEST = -32600
        private const val METHOD_NOT_FOUND = -32601

        private val JSON_NUMBER = Regex("-?\\d+(\\.\\d+)?([eE][+-]?\\d+)?")

        /** What JSON-RPC lets a request's id be: a string or a number, and MCP no null. */
        private fun isId(id: JsonElement): Boolean = id is JsonPrimitive && (id.isString || JSON_NUMBER.matches(id.content))

        private fun toolName(params: JsonObject): String = (params["name"] as? JsonPrimitive)?.content.orEmpty()

        internal fun result(
            id: JsonElement,
            value: JsonObject,
        ): JsonObject =
            buildJsonObject {
                put("jsonrpc", "2.0")
                put("id", id)
                put("result", value)
            }

        internal fun failure(
            id: JsonElement,
            code: Int,
            message: String,
            data: JsonObject? = null,
        ): JsonObject =
            buildJsonObject {
                put("jsonrpc", "2.0")
                put("id", id)
                putJsonObject("error") {
                    put("code", code)
                    put("message", message)
                    data?.let { put("data", it) }
                }
            }
    }
}
