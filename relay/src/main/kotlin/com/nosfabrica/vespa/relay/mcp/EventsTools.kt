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

import com.nosfabrica.vespa.relay.maintenance.StatsYql
import com.vitorpamplona.quartz.nip01Core.core.Event
import kotlinx.coroutines.CancellationException
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.addJsonObject
import kotlinx.serialization.json.buildJsonArray
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.intOrNull
import kotlinx.serialization.json.put
import kotlinx.serialization.json.putJsonArray
import kotlinx.serialization.json.putJsonObject
import java.net.URLEncoder
import kotlin.time.Duration.Companion.seconds

/** `events_search` and `events_count`, the two tools; each reads, neither writes. */
internal fun eventsTools(mcp: EventsMcp): List<McpTool> =
    listOf(
        McpTool(
            name = "events_search",
            title = "Search nostr events",
            description = searchDescription(mcp),
            input =
                ToolInput(
                    mapOf(
                        "query" to ArgSchema.Text(QUERY_HELP),
                        "kinds" to ArgSchema.WholeList("Only these event kinds, e.g. [1] for notes, [30023] for long-form articles, [0] for profiles.", minimum = 0),
                        "limit" to ArgSchema.Whole("How many events, at most ${mcp.maxLimit}; ${mcp.defaultLimit} when not given.", minimum = 1),
                        "since" to ArgSchema.Text("Only events written on or after this UTC day, YYYY-MM-DD (the same as since: in the query)."),
                        "until" to ArgSchema.Text("Only events written on or before this UTC day, YYYY-MM-DD (the same as until: in the query)."),
                        "format" to ArgSchema.Text("compact (the default): rows with an excerpt; full: each row also carries the signed event as stored.", listOf("compact", "full")),
                    ),
                    required = listOf("query"),
                ),
        ) { args, ctx -> mcp.search(args, ctx) },
        McpTool(
            name = "events_count",
            title = "Count nostr events",
            description = countDescription(),
            input =
                ToolInput(
                    mapOf(
                        "query" to ArgSchema.Text(QUERY_HELP),
                        "kinds" to ArgSchema.WholeList("Only these event kinds.", minimum = 0),
                        "group_by" to
                            ArgSchema.Text(
                                "Also break the count down: kind, day (UTC), author or hashtag. Needs since (and at most a ${EventGroupings.MAX_DAYS}-day window) and kinds or a from:/to: scope; author and hashtag need kinds and at most ${EventGroupings.MAX_DAYS_PER_VALUE} days.",
                                GroupBy.entries.map { it.arg },
                            ),
                        "since" to ArgSchema.Text("Only events written on or after this UTC day, YYYY-MM-DD."),
                        "until" to ArgSchema.Text("Only events written on or before this UTC day, YYYY-MM-DD."),
                    ),
                    required = listOf("query"),
                ),
        ) { args, ctx -> mcp.count(args, ctx) },
    )

private const val QUERY_HELP =
    "The search, in Brainstorm's search-box language: words, \"phrases\", -word, from:<npub>, to:<npub|note|nevent|naddr>, #hashtag, " +
        "since:/until:YYYY-MM-DD, kind:N, label:, group:, site:/isbn:/doi:/geo:, and the ranking tokens observer:<npub|hex>, sort:rank|recent|followers, " +
        "filter:rank:gte:N, include:spam. Empty is everything, newest first."

private fun searchDescription(mcp: EventsMcp): String =
    "Searches the nostr events Brainstorm's search relay holds, ranked through an npub's web of trust: an observer: in the query wins, " +
        "else the npub in this server's URL (/mcp/<npub>)" + (if (mcp.config.defaultObserver != null) ", else Brainstorm's default view" else "") +
        "; include:spam with no observer reads the corpus unranked. The query's prefixes become relay filters, so from:<npub> lora finds that person's notes " +
        "mentioning lora. Each result gives the event id and its nevent/naddr, kind, author (npub) and author_name, created_at (UTC), an excerpt, an addressable " +
        "event's address (kind:pubkey:d), d, title, hashtags, and counts of the people, events and addresses it references. Words are ranked by relevance, " +
        "precisely to the first ${AgentQuery.RERANK_WINDOW} or so (the answer's precise_rank_depth) and more coarsely past that; a ranked search with a limit " +
        "over ${AgentQuery.RERANK_WINDOW} is a heavy read, of which the server runs ${mcp.config.deepConcurrency} at once. A search without words (from:, #tag, kind:) " +
        "is newest first and streams, so it is the cheap way to read thousands. A search can also " +
        "return the records its hits point at (a list's members, a label's subjects), so returned can exceed limit. When the answer is too large to show " +
        "whole, it shows the first results, a summary (counts by kind, top authors, time span) and an export link that streams every event as NDJSON; an export cut short ends with a line " +
        "{\"truncated\":true,\"reason\":…,\"returned\":n}, which a complete one never has. " +
        "It reads only: nothing is published or signed."

private fun countDescription(): String =
    "Counts the nostr events a search matches (NIP-45 COUNT), through the same web of trust as events_search, so the total is what that search could " +
        "return. group_by breaks it down by kind, UTC day, author or hashtag: the groups count every stored event in the filter's scope, unranked (the trust " +
        "lens does not apply to them, and neither do words, so a grouped query has none), largest first, at most ${EventGroupings.MAX_GROUPS}. A grouping " +
        "walks every event in scope, so it needs since and a window of at most ${EventGroupings.MAX_DAYS} days, plus kinds or a from:/to: scope; author and " +
        "hashtag groupings need kinds and at most ${EventGroupings.MAX_DAYS_PER_VALUE} days; each has ${EventGroupings.TIME_LIMIT_SECONDS} s. It reads only."

/** The answer budget: past it a search shows its first rows, a summary and an export link. */
internal const val ANSWER_CHARS = 60_000

/** Rows built for the answer; however short a row is, no more than this many fit [ANSWER_CHARS]. */
private const val ROWS_CONSIDERED = 500

/** Authors whose names one extra kind-0 read looks up: those of the first rows, and the summary's top authors. */
private const val NAMED_ROWS = 100

/** Frames a read may hold beyond its hits and expansions: its notices and its end. */
private const val ROOM_SLACK = 64

private suspend fun EventsMcp.search(
    args: JsonObject,
    ctx: CallContext,
): ToolResult {
    val q =
        try {
            compile(args, ctx)
        } catch (e: AgentQuery.Refused) {
            return ToolResult.text(e.message!!, isError = true)
        } catch (e: AgentQuery.Empty) {
            return ToolResult.text(e.message!!)
        }
    val full = args.string("format") == "full"
    // Only the first rows keep their text: past them an event is a line of the summary, however many there are.
    val head = mutableListOf<Pair<Event, String>>()
    val events = mutableListOf<Seen>()
    val ids = HashSet<String>()
    val notices = mutableListOf<String>()
    val end =
        inDeepSlot(q) {
            reads.req(q.filters, room(q), callDeadline, onNotice = { notices += it }) { json ->
                val event = Event.fromJsonOrNull(json) ?: return@req
                if (!ids.add(event.id)) return@req
                events += Seen(event)
                if (head.size < ROWS_CONSIDERED) head += event to json
            }
        } ?: return ToolResult.text(deepBusy(), isError = true)
    if (events.isEmpty() && end != ReadEnd.Answered) return ToolResult.text(refusal(end), isError = true)
    val names = authorNames(head.map { it.first }, events)
    val rows = head.map { (event, json) -> EventRows.row(event, json, names, full) }
    val summary = EventRows.summary(events, names)
    val export = exportUrl(args, q)
    val notes = searchNotes(q, events.size, end, notices)

    fun render(shown: Int): String =
        buildJsonObject {
            put("query", q.text)
            put("ranked_through", q.lens.describe())
            put("returned", events.size)
            put("complete", end == ReadEnd.Answered)
            if (q.deep) put("precise_rank_depth", AgentQuery.RERANK_WINDOW)
            put("results", JsonArray(rows.take(shown)))
            if (shown < events.size) {
                put("shown", shown)
                put("summary", summary)
                putJsonObject("export") {
                    put("url", export)
                    put("note", "All ${events.size} events as NDJSON, one signed event per line. It runs the search again, so a newer event can appear; if it is cut short, its last line is {\"truncated\":true,…} instead of an event.")
                }
            }
            if (notes.isNotEmpty()) putJsonArray("notes") { notes.forEach { add(JsonPrimitive(it)) } }
            put("asked", JsonArray(q.filters))
        }.toString()
    val shown = mostThatFit(rows.size) { render(it).length <= ANSWER_CHARS }
    val text = render(shown)
    if (shown >= events.size || ctx.protocolVersion == null || ctx.protocolVersion < EventsMcp.RESOURCE_LINKS_SINCE) return ToolResult.text(text)
    return ToolResult(
        listOf(
            ToolResult.textItem(text),
            buildJsonObject {
                put("type", "resource_link")
                put("uri", export)
                put("name", "events.ndjson")
                put("title", "All ${events.size} events of this search")
                put("description", "The search's events as NDJSON, one signed nostr event per line.")
                put("mimeType", "application/x-ndjson")
            },
        ),
    )
}

private suspend fun EventsMcp.count(
    args: JsonObject,
    ctx: CallContext,
): ToolResult {
    val q =
        try {
            compile(args, ctx)
        } catch (e: AgentQuery.Refused) {
            return ToolResult.text(e.message!!, isError = true)
        } catch (e: AgentQuery.Empty) {
            return ToolResult.text(e.message!!)
        }
    // Every guard before any read: a grouping refused must cost nothing.
    val plan =
        args.string("group_by")?.let { arg ->
            val by = GroupBy.of(arg) ?: return ToolResult.text("group_by is one of ${ToolInput.list(GroupBy.entries.map { it.arg })}.", isError = true)
            val grouper = groupings ?: return ToolResult.text("group_by is not available on this server; count without it.", isError = true)
            try {
                GroupingPlan(grouper, by, grouper.scope(q, by))
            } catch (e: AgentQuery.Refused) {
                return ToolResult.text(e.message!!, isError = true)
            }
        }
    val counted = reads.count(q.countFilters, callDeadline)
    val total = counted.count ?: return ToolResult.text(refusal(counted.end), isError = true)
    val groups =
        plan?.let { p ->
            try {
                p.grouper.group(p.scope, p.by)
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                log("mcp: a grouping by ${p.by.arg} failed (${e::class.simpleName})")
                return ToolResult.text("The total is $total, but ${p.grouper.failure(e)}", isError = true)
            }
        }
    val text =
        buildJsonObject {
            put("query", q.text)
            put("ranked_through", q.lens.describe())
            put("total", total)
            if (counted.approximate) put("approximate", true)
            groups?.let { g ->
                put("group_by", g.by.arg)
                putJsonArray("groups") {
                    g.shown.forEach {
                        addJsonObject {
                            put("key", it.key)
                            put("count", it.count)
                        }
                    }
                }
                put("groups_total", g.total)
                put("grouped_over", scopeWords(g))
            }
            val notes = q.notes + counted.notices + listOfNotNull(groups?.let { multiFilterNote(q) })
            if (notes.isNotEmpty()) putJsonArray("notes") { notes.forEach { add(JsonPrimitive(it)) } }
            put("asked", JsonArray(q.countFilters))
        }.toString()
    return ToolResult.text(text)
}

/** A `group_by` that passed its guards: who groups, by what, over which scope. */
private class GroupingPlan(
    val grouper: EventGroupings,
    val by: GroupBy,
    val scope: StatsYql.Scope,
)

/** The query in [args] compiled as this server reads it: [CallContext.pathObserver], then the default observer. */
private fun EventsMcp.compile(
    args: JsonObject,
    ctx: CallContext,
): AgentQuery =
    AgentQuery.compile(
        query = args.string("query").orEmpty(),
        kinds = (args["kinds"] as? JsonArray)?.mapNotNull { ToolInput.whole(it)?.toInt() },
        limit = args["limit"]?.let { ToolInput.whole(it) }?.coerceAtMost(Int.MAX_VALUE.toLong())?.toInt(),
        since = args.string("since"),
        until = args.string("until"),
        pathObserver = ctx.pathObserver,
        defaultObserver = config.defaultObserver,
        defaultLimit = defaultLimit,
        maxLimit = maxLimit,
    )

/** The frames a read of [q] may queue: every filter's page, the expansion's most, and the read's own frames. */
internal fun EventsMcp.room(q: AgentQuery): Int = q.filters.sumOf { (it["limit"] as? JsonPrimitive)?.intOrNull ?: q.limit } + expansionPerRead + ROOM_SLACK

/** The export link that streams what [args] asked: the query as typed, and the observer it was ranked through. */
private fun EventsMcp.exportUrl(
    args: JsonObject,
    q: AgentQuery,
): String {
    val params =
        listOfNotNull(
            "q" to q.text,
            (q.lens as? Lens.Path ?: q.lens as? Lens.Default)?.observer?.let { "observer" to it },
            (args["kinds"] as? JsonArray)?.let { k -> "kinds" to k.joinToString(",") { it.toString() } },
            "limit" to q.limit.toString(),
            args.string("since")?.let { "since" to it },
            args.string("until")?.let { "until" to it },
        )
    return "${config.publicUrl}/export?" + params.joinToString("&") { (k, v) -> "$k=${URLEncoder.encode(v, Charsets.UTF_8)}" }
}

/** Display names for the authors of the first rows and the summary's top authors, in one extra kind-0 read. */
private suspend fun EventsMcp.authorNames(
    head: List<Event>,
    events: List<Seen>,
): Map<String, String> {
    val names = HashMap<String, String>()
    // A profile in the results names its own author.
    head.filter { it.kind == 0 }.forEach { p -> EventRows.nameOf(p)?.let { names.putIfAbsent(p.pubKey, it) } }
    val wanted = (head.take(NAMED_ROWS).map { it.pubKey } + EventRows.topAuthors(events).map { it.first }).distinct().filter { it !in names }
    if (wanted.isEmpty()) return names
    val ask =
        buildJsonObject {
            put("kinds", buildJsonArray { add(JsonPrimitive(0)) })
            put("authors", JsonArray(wanted.map { JsonPrimitive(it) }))
            put("search", "include:spam")
            put("limit", wanted.size)
        }
    val newest = HashMap<String, Event>()
    reads.req(listOf(ask), wanted.size + ROOM_SLACK, NAMES_DEADLINE) { json ->
        val p = Event.fromJsonOrNull(json) ?: return@req
        if ((newest[p.pubKey]?.createdAt ?: -1) < p.createdAt) newest[p.pubKey] = p
    }
    newest.forEach { (pubkey, p) -> EventRows.nameOf(p)?.let { names.putIfAbsent(pubkey, it) } }
    return names
}

private val NAMES_DEADLINE = 10.seconds

/** Remove when the pinned vespa-eventstore reranks a page deeper than its profile's window (docs/decisions/mcp.md). */
private val DEEP_RANK_NOTE =
    "Ranked by relevance, precisely to about ${AgentQuery.RERANK_WINDOW} results per index node (precise_rank_depth): past that the store keeps " +
        "the engine's coarser first-phase order, so result ${AgentQuery.RERANK_WINDOW * 5} is not exactly the next best after result ${AgentQuery.RERANK_WINDOW * 5 - 1}."

private fun EventsMcp.searchNotes(
    q: AgentQuery,
    returned: Int,
    end: ReadEnd,
    notices: List<String>,
): List<String> =
    buildList {
        addAll(q.notes)
        when (end) {
            ReadEnd.Answered -> Unit
            is ReadEnd.Closed -> add("The relay ended the read early (${end.reason}); these are the events it sent before.")
            ReadEnd.Deadline -> add("The read did not finish within ${callDeadline.inWholeSeconds} s; these are the events sent before it stopped. Narrow the query for all of them.")
            ReadEnd.Cut -> add("The read was cut short; these are the events sent before it stopped.")
        }
        addAll(notices)
        if (q.deep) add(DEEP_RANK_NOTE)
        if (returned > q.limit) add("A search also returns the records its hits point at (a list's members, a label's subjects), so more than limit came back.")
        if (end == ReadEnd.Answered && returned >= q.limit) {
            add("The relay sent as many as limit (${q.limit}), so there may be more: narrow the query, or raise limit (at most $maxLimit).")
        }
    }

/** What an agent can do about a read that returned nothing and did not end cleanly. */
private fun EventsMcp.refusal(end: ReadEnd): String =
    when (end) {
        is ReadEnd.Closed -> {
            when {
                end.reason.startsWith("rate-limited:") -> "The relay is busy (${end.reason}); retry in a few seconds."
                end.reason.startsWith("invalid:") -> "The relay refused the query as asked (${end.reason}); simplify it."
                else -> "The relay refused this read: ${end.reason}"
            }
        }

        ReadEnd.Deadline -> {
            "The relay did not answer within ${callDeadline.inWholeSeconds} s; narrow the query (a kind, a from:, a shorter window) and try again."
        }

        ReadEnd.Cut -> {
            "The read was cut short before anything came back; try again with a smaller limit."
        }

        ReadEnd.Answered -> {
            "The read ended without an answer."
        }
    }

/** The scope a grouping counted, in words: what it covered and why it can disagree with the total. */
private fun scopeWords(g: Grouped): String {
    val s = g.scope
    val parts =
        listOfNotNull(
            s.kinds.takeIf { it.isNotEmpty() }?.let { "kinds ${it.joinToString(",")}" },
            s.authors.takeIf { it.isNotEmpty() }?.let { "${it.size} author(s)" },
            s.tags.takeIf { it.isNotEmpty() }?.let { t -> t.keys.joinToString(" and ") { "#$it" } },
            "${EventRows.iso(s.since ?: 0)} to ${EventRows.iso(s.until ?: 0)}",
        )
    return "every stored event with ${parts.joinToString(", ")}, unranked: the trust lens does not apply to groups, so they can add up to more than total." +
        (if (g.total > g.shown.size) " ${g.total} groups; the ${g.shown.size} largest are shown." else "")
}

/** A grouped union counts its first filter only; the total counts them all. */
private fun multiFilterNote(q: AgentQuery): String? = if (q.filters.size > 1) "The query asks ${q.filters.size} filters together (a #hashtag also asks labels and comments); the groups count the first only, the total counts all of them." else null

private fun JsonObject.string(key: String): String? = (this[key] as? JsonPrimitive)?.takeIf { it.isString }?.content

/** The largest n in 0..[max] for which [fits] holds, assuming it holds for every smaller n; 0 when none does. */
internal fun mostThatFit(
    max: Int,
    fits: (Int) -> Boolean,
): Int {
    var lo = 0
    var hi = max
    while (lo < hi) {
        val mid = (lo + hi + 1) / 2
        if (fits(mid)) lo = mid else hi = mid - 1
    }
    return lo
}
