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

import com.nosfabrica.vespa.relay.maintenance.StatsQueries
import com.nosfabrica.vespa.relay.server.BUILD_VERSION
import com.vitorpamplona.quartz.nip01Core.relay.server.RelayServerBase
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import kotlinx.serialization.json.putJsonObject
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

/** The Events MCP's settings, from the `MCP_*` env vars; see docs/configuration.md. */
class McpConfig(
    /** 64-hex; the observer a query ranks through when it and the URL name none. Null refuses such a query. */
    val defaultObserver: String? = null,
    /** Tool calls and exports running at once; one past it waits briefly for a slot, then is refused as busy. */
    val concurrency: Int = DEFAULT_CONCURRENCY,
    /** Of those, the deep ranked reads (see [AgentQuery.deep]) running at once: each is one engine request the size of its page. */
    val deepConcurrency: Int = minOf(DEFAULT_DEEP_CONCURRENCY, concurrency),
    /** The Brainstorm MCP, which the instructions send trust and account questions to. */
    val brainstormUrl: String = DEFAULT_BRAINSTORM_URL,
    /** This server's own public MCP URL; export links are built under it. */
    val publicUrl: String,
) {
    companion object {
        const val DEFAULT_CONCURRENCY = 8
        const val DEFAULT_DEEP_CONCURRENCY = 2
        const val DEFAULT_BRAINSTORM_URL = "https://mcp.brainstorm.world"
    }
}

/** What one call knows about who is calling: the URL's npub, and the protocol version its client announced. */
internal class CallContext(
    val pathObserver: String? = null,
    val protocolVersion: String? = null,
)

/** A tool's answer to `tools/call`: content items, and whether it is an error the agent should act on. */
internal class ToolResult(
    val content: List<JsonObject>,
    val isError: Boolean = false,
) {
    fun json(): JsonObject =
        buildJsonObject {
            put("content", JsonArray(content))
            if (isError) put("isError", true)
        }

    companion object {
        fun text(
            text: String,
            isError: Boolean = false,
        ) = ToolResult(listOf(textItem(text)), isError)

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
    val run: suspend (args: JsonObject, ctx: CallContext) -> ToolResult,
) {
    fun definition(): JsonObject =
        buildJsonObject {
            put("name", name)
            put("title", title)
            put("description", description)
            put("inputSchema", input.json())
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
 * The Events MCP: stateless JSON-RPC over Streamable HTTP, one message per POST, answered as JSON. Its tools read
 * through [relay]'s own sessions, so every limit and policy of a socket's read applies; nothing here writes.
 */
class EventsMcp internal constructor(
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
    /** Where a failure is reported; never with what was searched. */
    internal val log: (String) -> Unit = { System.err.println(it) },
) {
    internal val reads = SessionReads(relay)
    internal val groupings = groupings?.let { EventGroupings(it) }
    internal val slots = Semaphore(config.concurrency)
    private val deepSlots = Semaphore(config.deepConcurrency)
    internal val tools: List<McpTool> = eventsTools(this)

    internal val instructions: String =
        "Reads nostr events from Brainstorm's search relay, ranked through an npub's web of trust (" +
            (if (config.defaultObserver != null) "this URL's npub, an `observer:` in the query, or Brainstorm's default view" else "this URL's npub, or an `observer:` in the query") +
            "). For trust scores, followers, paths between people, alerts, or your own Brainstorm account, use the Brainstorm MCP at ${config.brainstormUrl} (sign-in); " +
            "if it isn't connected, tell the person to add it."

    /** Runs [block] holding one of the [McpConfig.concurrency] slots, or returns null when none frees within [slotWait]. */
    internal suspend fun <T> inSlot(block: suspend () -> T): T? = slots.holding(slotWait, block)

    /** Runs [block], a read of [q], holding a deep slot too when [q] is deep; null when none frees within [slotWait]. */
    internal suspend fun <T> inDeepSlot(
        q: AgentQuery,
        block: suspend () -> T,
    ): T? = if (q.deep) deepSlots.holding(slotWait, block) else block()

    private suspend fun <T> Semaphore.holding(
        wait: Duration,
        block: suspend () -> T,
    ): T? {
        // The flag, not the timeout's result: the timeout can land after acquire() returned, and the permit would leak.
        var acquired = false
        withTimeoutOrNull(wait) {
            acquire()
            acquired = true
        }
        if (!acquired) return null
        try {
            return block()
        } finally {
            release()
        }
    }

    /** What an agent reads when every deep slot is taken. */
    internal fun deepBusy(): String =
        "busy: this server runs at most ${config.deepConcurrency} ranked reads deeper than ${AgentQuery.RERANK_WINDOW} at once; " +
            "retry in $RETRY_SECONDS s, or ask for limit ${AgentQuery.RERANK_WINDOW} or less."

    /** One JSON-RPC message: its answer, or null for a notification, which the route answers 202. */
    internal suspend fun handle(
        message: JsonElement,
        ctx: CallContext,
    ): JsonObject? {
        if (message is JsonArray) return failure(JsonNull, INVALID_REQUEST, "Send one JSON-RPC message per request; batches are not supported.")
        val m = message as? JsonObject
        val method = (m?.get("method") as? JsonPrimitive)?.takeIf { it.isString }?.content
        if (m == null || (m["jsonrpc"] as? JsonPrimitive)?.content != "2.0" || method == null) {
            return failure(m?.get("id") ?: JsonNull, INVALID_REQUEST, "Not a JSON-RPC 2.0 request.")
        }
        val id = m["id"] ?: return null
        val params = m["params"] as? JsonObject ?: JsonObject(emptyMap())
        return when (method) {
            "initialize" -> result(id, initialize(params))
            "ping" -> result(id, JsonObject(emptyMap()))
            "tools/list" -> result(id, buildJsonObject { put("tools", JsonArray(tools.map { it.definition() })) })
            "tools/call" -> result(id, call(params, ctx).json())
            else -> failure(id, METHOD_NOT_FOUND, "This server has no method $method; it serves initialize, ping, tools/list and tools/call.")
        }
    }

    private fun initialize(params: JsonObject): JsonObject {
        val asked = (params["protocolVersion"] as? JsonPrimitive)?.content
        return buildJsonObject {
            put("protocolVersion", if (asked in PROTOCOL_VERSIONS) asked else PROTOCOL_VERSIONS.first())
            putJsonObject("capabilities") { putJsonObject("tools") { put("listChanged", false) } }
            putJsonObject("serverInfo") {
                put("name", SERVER_NAME)
                put("title", SERVER_TITLE)
                put("version", BUILD_VERSION)
            }
            put("instructions", instructions)
        }
    }

    private suspend fun call(
        params: JsonObject,
        ctx: CallContext,
    ): ToolResult {
        val name = (params["name"] as? JsonPrimitive)?.content.orEmpty()
        val tool = tools.firstOrNull { it.name == name } ?: return ToolResult.text("This server has no tool '${name.take(64)}'; it has ${ToolInput.list(tools.map { it.name })}.", isError = true)
        val args = params["arguments"]
        tool.input.problem(name, args)?.let { return ToolResult.text(it, isError = true) }
        val given = JsonObject((args as? JsonObject).orEmpty().filterValues { it != JsonNull })
        return inSlot { tool.run(given, ctx) }
            ?: ToolResult.text("busy: this server is running its limit of ${config.concurrency} calls; retry in $RETRY_SECONDS s.", isError = true)
    }

    companion object {
        /** The MCP versions this server speaks, newest first. */
        val PROTOCOL_VERSIONS = listOf("2025-11-25", "2025-06-18", "2025-03-26")

        /** The first version whose clients read a `resource_link` content item. */
        internal const val RESOURCE_LINKS_SINCE = "2025-06-18"

        const val SERVER_NAME = "brainstorm-events"
        const val SERVER_TITLE = "Brainstorm events"
        internal const val RETRY_SECONDS = 5

        /** Queue a burst briefly, as ORE does, well inside an agent's patience. */
        val SLOT_WAIT: Duration = 2.seconds

        /** A call's read, first frame to EOSE: a ranked page arrives whole, so this covers its engine time, inside a client's 60 s. */
        val CALL_DEADLINE: Duration = 55.seconds

        /** An export streams up to `MAX_LIMIT` events to a reader that may be slow. */
        val EXPORT_DEADLINE: Duration = 300.seconds
        private const val INVALID_REQUEST = -32600
        private const val METHOD_NOT_FOUND = -32601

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
        ): JsonObject =
            buildJsonObject {
                put("jsonrpc", "2.0")
                put("id", id)
                putJsonObject("error") {
                    put("code", code)
                    put("message", message)
                }
            }
    }
}
