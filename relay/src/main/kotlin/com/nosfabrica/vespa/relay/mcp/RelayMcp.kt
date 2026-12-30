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
import com.nosfabrica.vespa.eventstore.TrustChain
import com.nosfabrica.vespa.relay.maintenance.StatsQueries
import com.nosfabrica.vespa.relay.maintenance.StatsYql
import com.nosfabrica.vespa.relay.pressure.ServingPressure
import com.nosfabrica.vespa.relay.server.ScoredProfileSearch
import com.vitorpamplona.quartz.nip01Core.relay.server.RelayServerBase
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlin.time.Duration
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
    slotWait: Duration = SLOT_WAIT,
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
    trustChain: (suspend (String) -> TrustChain?)? = null,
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
    internal val authors = AuthorProfiles(reads, readBytes, expansionPerRead)
    internal val slots = CallSlots(config, slotWait, background)
    internal val trustGap = TrustGap(trustChain, log)

    /** What a read naming no lens is refused with. */
    internal val noLens: String = AgentQuery.noLens(config.publicUrl, config.brainstormUrl)

    private val instructions: String =
        "Reads nostr events from Brainstorm's search relay, ranked through an npub's web of trust: an `observer:` in the query, else this URL's npub; " +
            "include:spam reads every event, unranked. This server has no default, so a search naming none of them is refused. events_search takes the few words an event would use, not a question; events_get reads events by " +
            "id, whole and with their replies; people_find turns a name into an npub; events_count counts. The Brainstorm MCP at " +
            "${config.brainstormUrl} (sign-in) gives the person their own URL here and Brainstorm's; use it too for trust scores, followers, paths between " +
            "people, alerts, or their own Brainstorm account, and if it isn't connected, tell the person to add it. On a shared URL, everyone " +
            "calling from one address (an AI app's servers) shares a small allowance of reads at once; the person's own URL, " +
            "${config.publicUrl}/<their npub>, gives them their own."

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

    internal val tools: List<McpTool> = toolsOf(this)

    /** What answers a message posted to this server. */
    internal val protocol = McpProtocol(tools, instructions, ::call)

    /** The server card of this deployment (`GET /mcp/server-card`): nothing in it changes while the process runs. */
    internal val card = StaticDocument(McpMetadata.card(config.publicUrl, PROTOCOL_VERSIONS))

    /** [tool]'s answer to [args], checked against its schema first and run holding the caller's slots. */
    private suspend fun call(
        tool: McpTool,
        args: JsonElement?,
        ctx: CallContext,
    ): ToolResult {
        tool.input.problem(tool.name, args)?.let { return ToolResult.text(it, isError = true) }
        val given = JsonObject((args as? JsonObject).orEmpty().filterValues { it != JsonNull })
        val timed = CallContext(ctx.pathObserver, ctx.protocolVersion, ctx.client, due = TimeSource.Monotonic.markNow() + callDeadline)
        return when (val ran = slots.inSlot(timed.client) { runCaught(tool, given, timed) }) {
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

        /** The first version whose clients read a `resource_link` content item. */
        internal const val RESOURCE_LINKS_SINCE = "2025-06-18"

        /** The first version whose tools carry an `outputSchema` and whose results a `structuredContent`. */
        internal const val STRUCTURED_SINCE = "2025-06-18"

        /** `serverInfo`'s short name; the registry's reverse-DNS one, `world.brainstorm/relay`, names the card and the entry. */
        const val SERVER_NAME = "brainstorm-relay"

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
    }
}
