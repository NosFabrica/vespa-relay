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
import com.vitorpamplona.quartz.nip01Core.relay.filters.FilterMatcher
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonObjectBuilder
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.addJsonObject
import kotlinx.serialization.json.buildJsonArray
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.intOrNull
import kotlinx.serialization.json.longOrNull
import kotlinx.serialization.json.put
import kotlinx.serialization.json.putJsonArray
import kotlinx.serialization.json.putJsonObject
import java.net.URLEncoder
import java.util.Locale
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds
import kotlin.time.TimeSource

/** Every tool this server has; each reads, none writes. */
internal fun relayTools(mcp: RelayMcp): List<McpTool> = eventsTools(mcp) + eventsGet(mcp) + listOfNotNull(peopleFind(mcp))

/** `events_search` and `events_count`: what a query matches, and how much. */
private fun eventsTools(mcp: RelayMcp): List<McpTool> =
    listOf(
        McpTool(
            name = "events_search",
            title = "Search nostr events",
            description = searchDescription(mcp),
            input =
                ToolInput(
                    mapOf(
                        "query" to ArgSchema.Text(QUERY_HELP),
                        "kinds" to kindsArg("Only these event kinds, e.g. [1] for notes, [30023] for long-form articles, [0] for profiles."),
                        "limit" to ArgSchema.Whole("How many events, at most ${mcp.maxLimit}; ${mcp.defaultLimit} when not given.", minimum = 1),
                        "since" to ArgSchema.Text("Only events written since ${TimeBounds.FORMS} (the same as since: in the query)."),
                        "until" to ArgSchema.Text("Only events written until ${TimeBounds.FORMS}, a day whole (the same as until: in the query)."),
                        "format" to ArgSchema.Text("compact (the default): rows with an excerpt; full: each row also carries the signed event as stored.", listOf("compact", "full")),
                    ),
                    required = listOf("query"),
                ),
            output = ToolOutputs.search,
        ) { args, ctx -> mcp.search(args, ctx) },
        McpTool(
            name = "events_count",
            title = "Count nostr events",
            description = countDescription(),
            input =
                ToolInput(
                    mapOf(
                        "query" to ArgSchema.Text(QUERY_HELP),
                        "kinds" to kindsArg("Only these event kinds."),
                        "group_by" to
                            ArgSchema.Text(
                                "Also break the count down: kind, day (UTC), author or hashtag. Needs since (and at most a ${EventGroupings.MAX_DAYS}-day window), at most " +
                                    "${EventGroupings.MAX_KINDS} kinds, and kinds or a from:/to: scope; author and hashtag need kinds and at most ${EventGroupings.MAX_DAYS_PER_VALUE} days; " +
                                    "author also needs a #hashtag or to:, hashtag a from:/to: or else one kind and at most ${EventGroupings.HASHTAG_DAYS_UNSCOPED} days.",
                                GroupBy.entries.map { it.arg },
                            ),
                        "since" to ArgSchema.Text("Only events written since ${TimeBounds.FORMS}."),
                        "until" to ArgSchema.Text("Only events written until ${TimeBounds.FORMS}, a day whole."),
                    ),
                    required = listOf("query"),
                ),
            output = ToolOutputs.count,
        ) { args, ctx -> mcp.count(args, ctx) },
    )

private fun kindsArg(description: String) = ArgSchema.WholeList(description, minimum = 0, maximum = AgentQuery.MAX_KIND.toLong(), maxItems = AgentQuery.MAX_KINDS)

private const val QUERY_HELP =
    "The few words an event would use, not a question: lightning channel fees, not how do I lower my lightning channel fees. Every word counts, and there is no OR: " +
        "ask twice instead. In Brainstorm's search-box language: words, \"phrases\", -word, from:<npub>, to:<npub|note|nevent|naddr>, #hashtag, " +
        "since:/until:YYYY-MM-DD or YYYY-MM-DDThh:mmZ, kind:N (one number each), label:, group:, site:/isbn:/doi:/geo:, language:pt|es (stems the words so), " +
        "and the ranking tokens observer:<npub|hex>, sort:rank|recent|followers, filter:rank:gte:N, include:spam. from: and to: take no names (people_find gives " +
        "the npub), one written wrong is refused, saying how, and only words, phrases and hashtags can be excluded. Empty is everything, newest first."

private fun searchDescription(mcp: RelayMcp): String =
    "Searches the nostr events Brainstorm's search relay holds, ranked through an npub's web of trust: an observer: in the query wins, " +
        "else include:spam, which reads the corpus unranked, else the npub in this server's URL (/mcp/<npub>); a search naming none of them is refused, " +
        "as this server has no default. The query's prefixes become relay filters, so from:<npub> lora finds that person's notes " +
        "mentioning lora. Each result gives the event id and its nevent/naddr, kind, author (npub) and author_name, created_at (UTC), an excerpt around the words searched (events_get reads the whole text), an addressable " +
        "event's address (kind:pubkey:d), d, title, hashtags, and counts of the people, events and addresses it references. Words are ranked by relevance; " +
        "a ranked search with a limit over ${AgentQuery.RERANK_WINDOW} is a heavy read, of which the server runs ${mcp.config.deepConcurrency} at once. sort:recent orders words newest first instead: " +
        "other events, and much faster when the words are very common (bitcoin, nostr), as a since or until window is. took_ms says what the call took. " +
        "A search without words (from:, #tag, kind:) is newest first and streams, so it is the cheap way to read thousands. A search can also " +
        "return the records its hits point at (a list's members, a label's subjects), so returned can exceed limit. When the answer is too large to show " +
        "whole, it shows the first results, a summary (counts by kind, top authors, time span) and an export link that streams every event as NDJSON; an export cut short ends with a line " +
        "{\"truncated\":true,\"reason\":…,\"returned\":n}, which a complete one never has. " +
        "It reads only: nothing is published or signed."

private fun countDescription(): String =
    "Counts the nostr events a search matches (NIP-45 COUNT), through the same web of trust as events_search, so the total is what that search could " +
        "return. group_by breaks it down by kind, UTC day, author or hashtag (as spelled, case apart): the groups count every stored event in the filter's scope, unranked (the trust " +
        "lens does not apply to them, and neither do words, so a grouped query has none), largest first, at most ${EventGroupings.MAX_GROUPS}. A grouping " +
        "walks every event in scope, so it needs since and a window of at most ${EventGroupings.MAX_DAYS} days, at most ${EventGroupings.MAX_KINDS} kinds, " +
        "plus kinds or a from:/to: scope; author and hashtag groupings need kinds and at most ${EventGroupings.MAX_DAYS_PER_VALUE} days, an author grouping a " +
        "#hashtag or to: in the query, and a hashtag grouping a from:/to:, or else one kind over at most ${EventGroupings.HASHTAG_DAYS_UNSCOPED} days; each has " +
        "${EventGroupings.TIME_LIMIT_SECONDS} s. It reads only."

/** The answer budget: past it a search shows its first rows, a summary and an export link. */
internal const val ANSWER_CHARS = 60_000

/** The budget of each copy of an answer: a client reading `structuredContent` gets it twice, as data and as text. */
internal fun answerChars(ctx: CallContext): Int = if (ctx.structured) ANSWER_CHARS / 2 else ANSWER_CHARS

/** Rows built for the answer; however short a row is, no more than this many fit [ANSWER_CHARS]. */
private const val ROWS_CONSIDERED = 500

/** Authors whose names one extra kind-0 read looks up: those of the first rows, and the summary's top authors. */
private const val NAMED_ROWS = 100

/** The most event JSON one read takes, however many events it is: past it the read ends, said so. */
internal const val READ_BYTES = 64L * 1024 * 1024

/** Frames a read may hold beyond its hits and expansions: its notices and its end. */
internal const val ROOM_SLACK = 64

private suspend fun RelayMcp.search(
    args: JsonObject,
    ctx: CallContext,
): ToolResult {
    val q =
        try {
            compile(args, ctx)
        } catch (e: AgentQuery.Refused) {
            return ToolResult.text(e.message!!, isError = true)
        } catch (e: AgentQuery.Empty) {
            return ToolResult.answer(
                nothingAsked(args, e) {
                    put("returned", 0)
                    put("complete", true)
                    put("results", JsonArray(emptyList()))
                },
            )
        }
    val full = args.string("format") == "full"
    val budget = answerChars(ctx)
    // Rows are built as events arrive and only while they could still be shown; past that an event is a line of the summary.
    val head = HeadRows(full, budget, q.words)
    val tally = FilterTally(q.filters)
    val events = mutableListOf<Seen>()
    val ids = HashSet<String>()
    val notices = mutableListOf<String>()
    val asked = TimeSource.Monotonic.markNow()
    val read =
        slots.inDeepSlot(q) {
            reads.req(q.filters, room(q), ctx.left(), readBytes, onNotice = { notices += it }) { json ->
                val event = Event.fromJsonOrNull(json) ?: return@req
                if (!ids.add(event.id)) return@req
                events += Seen(event)
                tally.count(event)
                head.offer(event, json)
            }
        }
    val readTook = asked.elapsedNow()
    val end =
        when (read) {
            is Slotted.Ran -> read.value
            is Slotted.Busy -> return ToolResult.text(read.reason, isError = true)
        }
    if (events.isEmpty() && end != ReadEnd.Answered) return ToolResult.text(refusal(end), isError = true)
    // A read that ran to the deadline leaves nothing for names: the rows go out without them.
    val names = if (end == ReadEnd.Deadline) HashMap(head.profileNames) else authorNames(head.authors, head.profileNames, events, ctx.left())
    val rows = head.rows.mapIndexed { i, row -> EventRows.named(row, names[head.authors[i]]) }
    val summary = EventRows.summary(events, names)
    val export = exportUrl(args, q)
    val notes =
        listOfNotNull(if (events.isEmpty() && end == ReadEnd.Answered) trustGap.note(q.lens, ctx.left()) else null) +
            searchNotes(q, events.size, tally, end, notices) + listOfNotNull(slowNote(q, readTook), TOO_LARGE_TO_SHOW.takeIf { head.compacted })
    val took = ctx.took()

    fun render(
        shown: Int,
        rowsTaken: Int,
    ): JsonObject =
        buildJsonObject {
            put("query", q.text)
            put("ranked_through", q.lens.describe())
            put("returned", events.size)
            put("complete", end == ReadEnd.Answered)
            put("took_ms", took.inWholeMilliseconds)
            put("results", JsonArray(rows.take(rowsTaken)))
            if (shown < events.size) {
                put("shown", shown)
                put("summary", summary)
                if (export != null) {
                    putJsonObject("export") {
                        put("url", export)
                        put("note", "All ${events.size} events as NDJSON, one signed event per line. It runs the search again, so a newer event can appear; if it is not whole, its last line is {\"truncated\":true,…} instead of an event.")
                    }
                }
            }
            val said = notes + listOfNotNull(TOO_LONG_FOR_A_LINK.takeIf { export == null && shown < events.size })
            if (said.isNotEmpty()) putJsonArray("notes") { said.forEach { add(JsonPrimitive(it)) } }
            put("asked", JsonArray(q.filters))
        }
    val shown = rowsThatFit(events.size, rows.map { it.toString().length }, budget) { s, r -> render(s, r).toString() }
    val answer = render(shown, shown)
    if (shown >= events.size || export == null || ctx.protocolVersion == null || ctx.protocolVersion < RelayMcp.RESOURCE_LINKS_SINCE) return ToolResult.answer(answer)
    return ToolResult.answer(
        answer,
        buildJsonObject {
            put("type", "resource_link")
            put("uri", export)
            put("name", "events.ndjson")
            put("title", "All ${events.size} events of this search")
            put("description", "The search's events as NDJSON, one signed nostr event per line.")
            put("mimeType", "application/x-ndjson")
        },
    )
}

/** The answer to a query whose asks leave nothing to read: [rest] says what a read of nothing found, and a note says why. */
private fun nothingAsked(
    args: JsonObject,
    e: AgentQuery.Empty,
    rest: JsonObjectBuilder.() -> Unit,
): JsonObject =
    buildJsonObject {
        put("query", args.string("query").orEmpty())
        rest()
        putJsonArray("notes") { add(JsonPrimitive(e.message!!)) }
        putJsonArray("asked") {}
    }

/**
 * The rows an answer may show, built as events arrive: at most [ROWS_CONSIDERED], and only while their text together
 * fits the answer's [budget], so a read of large events keeps none of them past what could be shown. A name only lengthens
 * a row, so rows measured without one are every row that can be shown; [mostThatFit] cuts them to the answer.
 */
private class HeadRows(
    private val full: Boolean,
    private val budget: Int,
    private val words: List<String>,
) {
    val rows = mutableListOf<JsonObject>()
    val authors = mutableListOf<String>()

    /** A profile among the rows names its own author. */
    val profileNames = HashMap<String, String>()
    private var chars = 0L
    private var closed = false

    /** Whether a [full] row went compact because its signed event would take most of the answer. */
    var compacted = false
        private set

    fun offer(
        event: Event,
        json: String,
    ) {
        if (closed || rows.size >= ROWS_CONSIDERED) return
        val whole = full && json.length <= budget / 2
        compacted = compacted || (full && !whole)
        val row = EventRows.row(event, json, emptyMap(), whole, words)
        chars += row.toString().length + 1 // and its comma
        if (chars > budget) {
            closed = true
            return
        }
        rows += row
        authors += event.pubKey
        if (event.kind == 0) EventRows.nameOf(event)?.let { profileNames.putIfAbsent(event.pubKey, it) }
    }
}

private suspend fun RelayMcp.count(
    args: JsonObject,
    ctx: CallContext,
): ToolResult {
    val q =
        try {
            compile(args, ctx)
        } catch (e: AgentQuery.Refused) {
            return ToolResult.text(e.message!!, isError = true)
        } catch (e: AgentQuery.Empty) {
            return ToolResult.answer(nothingAsked(args, e) { put("total", 0) })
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
    // The count and the grouping are both reads of the whole scope, so they run at once, each within what is left of the call.
    val (counted, grouped) =
        coroutineScope {
            val grouping = plan?.let { p -> async { grouped(p, ctx.left()) } }
            val counted = reads.count(q.countFilters, ctx.left())
            if (counted.count == null) grouping?.cancel()
            counted to grouping?.takeIf { counted.count != null }?.await()
        }
    val total = counted.count ?: return ToolResult.text(refusal(counted.end), isError = true)
    val groups =
        grouped?.getOrElse { e ->
            return ToolResult.text("The total is $total, but ${plan!!.grouper.failure(e as Exception)}", isError = true)
        }
    val gap = if (total == 0) trustGap.note(q.lens, ctx.left()) else null
    val answer =
        buildJsonObject {
            put("query", q.text)
            put("ranked_through", q.lens.describe())
            put("total", total)
            if (counted.approximate) put("approximate", true)
            put("took_ms", ctx.took().inWholeMilliseconds)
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
                if (g.totalAtLeast) put("groups_total_is_a_floor", true)
                put("grouped_over", scopeWords(g))
            }
            val notes = listOfNotNull(gap) + q.notes + counted.notices + listOfNotNull(groups?.let { multiFilterNote(q) })
            if (notes.isNotEmpty()) putJsonArray("notes") { notes.forEach { add(JsonPrimitive(it)) } }
            put("asked", JsonArray(q.countFilters))
        }
    return ToolResult.answer(answer)
}

/** [p]'s groups within [time], or the failure an agent is told of; logged by class only, never with what was asked. */
private suspend fun RelayMcp.grouped(
    p: GroupingPlan,
    time: Duration,
): Result<Grouped> =
    try {
        Result.success(p.grouper.group(p.scope, p.by, time))
    } catch (e: CancellationException) {
        throw e
    } catch (e: Exception) {
        log("mcp: a grouping by ${p.by.arg} failed (${e::class.simpleName})")
        Result.failure(e)
    }

/** A `group_by` that passed its guards: who groups, by what, over which scope. */
private class GroupingPlan(
    val grouper: EventGroupings,
    val by: GroupBy,
    val scope: StatsYql.Scope,
)

/** The query in [args] compiled as this server reads it, through [CallContext.pathObserver] when the query names no lens. */
private fun RelayMcp.compile(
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
        noLens = noLens,
        defaultLimit = defaultLimit,
        maxLimit = maxLimit,
    )

/** The frames a read of [q] may queue: every filter's page, the expansion's most, and the read's own frames. */
internal fun RelayMcp.room(q: AgentQuery): Int = q.filters.sumOf { (it["limit"] as? JsonPrimitive)?.intOrNull ?: q.limit } + expansionPerRead + ROOM_SLACK

/** The export link that streams what [args] asked: the query as typed, and the observer it was ranked through; null when too long to follow. */
private fun RelayMcp.exportUrl(
    args: JsonObject,
    q: AgentQuery,
): String? {
    val params =
        listOfNotNull(
            "q" to q.text,
            (q.lens as? Lens.Path)?.hex?.let { "observer" to it },
            q.kinds?.let { k -> "kinds" to k.joinToString(",") },
            "limit" to q.limit.toString(),
            args.string("since")?.let { "since" to it },
            args.string("until")?.let { "until" to it },
        )
    return ("${config.publicUrl}/search?" + params.joinToString("&") { (k, v) -> "$k=${URLEncoder.encode(v, Charsets.UTF_8)}" }).takeIf { it.length <= MAX_LINK_CHARS }
}

/** Under the 4,096-byte request line the server and most proxies take, with room for the method and the version. */
internal const val MAX_LINK_CHARS = 3_500

private const val TOO_LARGE_TO_SHOW =
    "A signed event too large for this answer is given without its event field: events_get its id reads its text in parts, and the export has it whole."

private const val TOO_LONG_FOR_A_LINK =
    "The query is too long for an export link (it would pass $MAX_LINK_CHARS characters once encoded): shorten it, or narrow it so the answer " +
        "fits, or read it from the relay with a REQ over its websocket."

/** Display names for the authors of the first rows and the summary's top authors, in one extra kind-0 read. */
internal suspend fun RelayMcp.authorNames(
    headAuthors: List<String>,
    profileNames: Map<String, String>,
    events: List<Seen>,
    within: Duration,
): Map<String, String> {
    val names = HashMap(profileNames)
    val wanted = (headAuthors.take(NAMED_ROWS) + EventRows.topAuthors(events).map { it.first }).distinct().filter { it !in names }
    if (wanted.isEmpty() || !within.isPositive()) return names
    val unknown =
        wanted.filter { pubkey ->
            val known = authorNames.of(pubkey) ?: return@filter true
            known.name?.let { names[pubkey] = it }
            false
        }
    val (profiles, end) = profilesOf(unknown, minOf(NAMES_DEADLINE, within))
    for (pubkey in unknown) {
        val profile = profiles[pubkey]
        val name = profile?.let { EventRows.nameOf(it) }
        name?.let { names[pubkey] = it }
        // One not found by a read cut short may still have a name.
        if (profile != null || end == ReadEnd.Answered) authorNames.keep(pubkey, name)
    }
    return names
}

/** The newest profile of each of [pubkeys] held here, whoever ranks them, and how the read ended. */
internal suspend fun RelayMcp.profilesOf(
    pubkeys: List<String>,
    within: Duration,
): Pair<Map<String, Event>, ReadEnd> {
    if (pubkeys.isEmpty()) return emptyMap<String, Event>() to ReadEnd.Answered
    val ask =
        buildJsonObject {
            put("kinds", buildJsonArray { add(JsonPrimitive(0)) })
            put("authors", JsonArray(pubkeys.map { JsonPrimitive(it) }))
            put("search", "include:spam")
            put("limit", pubkeys.size)
        }
    val newest = HashMap<String, Event>()
    val end =
        reads.req(listOf(ask), pubkeys.size + ROOM_SLACK, within) { json ->
            val p = Event.fromJsonOrNull(json) ?: return@req
            if ((newest[p.pubKey]?.createdAt ?: -1) < p.createdAt) newest[p.pubKey] = p
        }
    return newest to end
}

private val NAMES_DEADLINE = 10.seconds

/**
 * How many of a read's events each of its filters matches by its fields (its words aside), and how many match none: the
 * records a search's hits point at. A filter of a union has its own limit, so the union can pass the query's.
 */
internal class FilterTally(
    filters: List<JsonObject>,
) {
    private class Shape(
        val name: String,
        val limit: Int?,
        val ids: List<String>?,
        val authors: List<String>?,
        val kinds: List<Int>?,
        val tags: Map<String, List<String>>?,
        val since: Long?,
        val until: Long?,
    )

    private val shapes =
        filters.map { f ->
            val tags = f.keys.filter { it.length == 2 && it[0] == '#' }.associate { it.substring(1) to f.strings(it).orEmpty() }
            Shape(
                name = tags.keys.firstOrNull()?.let { "#$it" } ?: "the filter",
                limit = (f["limit"] as? JsonPrimitive)?.intOrNull,
                ids = f.strings("ids"),
                authors = f.strings("authors"),
                kinds = (f["kinds"] as? JsonArray)?.mapNotNull { (it as? JsonPrimitive)?.intOrNull },
                tags = tags.ifEmpty { null },
                since = (f["since"] as? JsonPrimitive)?.longOrNull,
                until = (f["until"] as? JsonPrimitive)?.longOrNull,
            )
        }
    private val matched = IntArray(shapes.size)

    /** Events no filter matches by its fields. */
    var unmatched = 0
        private set

    fun count(event: Event) {
        var any = false
        shapes.forEachIndexed { i, s ->
            if (FilterMatcher.match(event, s.ids, s.authors, s.kinds, s.tags, null, s.since, s.until)) {
                matched[i]++
                any = true
            }
        }
        if (!any) unmatched++
    }

    /** The filters that sent as many as their own limit, each as "#t (5 of 5)". */
    fun reachedLimit(): List<String> = shapes.indices.filter { i -> shapes[i].limit?.let { matched[i] >= it } == true }.map { i -> "${shapes[i].name} (${matched[i]} of ${shapes[i].limit})" }

    private fun JsonObject.strings(key: String): List<String>? = (this[key] as? JsonArray)?.mapNotNull { (it as? JsonPrimitive)?.content }
}

/** What to ask instead of a search by words that took long, and that it is another search; null for any other. */
private fun RelayMcp.slowNote(
    q: AgentQuery,
    took: Duration,
): String? {
    if (took < slowSearch || !q.byRelevance || q.words.isEmpty()) return null
    val seconds = "%.1f".format(Locale.ROOT, took.inWholeMilliseconds / 1000.0)
    return "This read took $seconds s: very common words match a great many events, and every one is scored. A since or until window, a from: or a #hashtag is " +
        "faster, and so is sort:recent. Each is another search: sort:recent gives the newest events that match, not the best."
}

/** What an answer read from part of the index says of itself. */
internal const val PARTIAL_READ = "Part of the relay's index did not answer, so more may match than is here; try again later for all of it."

private fun RelayMcp.searchNotes(
    q: AgentQuery,
    returned: Int,
    tally: FilterTally,
    end: ReadEnd,
    notices: List<String>,
): List<String> =
    buildList {
        addAll(q.notes)
        when (end) {
            ReadEnd.Answered -> Unit
            ReadEnd.Partial -> add(PARTIAL_READ)
            is ReadEnd.Closed -> add("The relay ended the read early (${end.reason}); these are the events it sent before.")
            ReadEnd.Deadline -> add("The read did not finish within ${callDeadline.inWholeSeconds} s; these are the events sent before it stopped. Narrow the query for all of them.")
            ReadEnd.Cut -> add("The read was cut short; these are the events sent before it stopped.")
            ReadEnd.TooLarge -> add("The read passed ${readBytes / (1024 * 1024)} MB of events and stopped there; these are the events within it. Narrow the query, or lower limit.")
        }
        addAll(notices)
        if (returned > q.limit && q.filters.size > 1) {
            add("The query asks ${q.filters.size} filters together (a #hashtag also asks labels and comments), each with its own limit, so more than limit came back.")
        }
        if (returned > q.limit && (q.filters.size == 1 || tally.unmatched > 0)) {
            add("A search also returns the records its hits point at (a list's members, a label's subjects), so more than limit came back.")
        }
        val reached = tally.reachedLimit()
        if ((end == ReadEnd.Answered || end == ReadEnd.Partial) && reached.isNotEmpty()) {
            val which = if (q.filters.size == 1) "as many as limit (${q.limit})" else "as many as its own limit for ${reached.joinToString(", ")}"
            add("The relay sent $which, so there may be more: narrow the query, or raise limit (at most $maxLimit).")
        }
    }

/** What an agent can do about a read that returned nothing and did not end cleanly. */
internal fun RelayMcp.refusal(end: ReadEnd): String =
    when (end) {
        is ReadEnd.Closed -> {
            when {
                end.reason.startsWith("rate-limited:") -> "The relay is busy (${end.reason}); retry in a few seconds."
                end.reason.startsWith("invalid:") -> "The relay refused the query as asked (${end.reason}); simplify it."
                else -> "The relay refused this read: ${end.reason}"
            }
        }

        ReadEnd.Deadline -> {
            "The relay did not answer within ${callDeadline.inWholeSeconds} s; narrow the query (a kind, a from:, a shorter window), or take the newest matches with sort:recent, and try again."
        }

        ReadEnd.Cut -> {
            "The read was cut short before anything came back; try again with a smaller limit."
        }

        ReadEnd.TooLarge -> {
            "The read's first events passed ${readBytes / (1024 * 1024)} MB; narrow the query or lower limit."
        }

        ReadEnd.Partial -> {
            "Part of the relay's index did not answer and the rest holds no match, so this is not a sign that there is none; try again later."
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
        (if (g.by == GroupBy.HASHTAG) " A hashtag is counted as each event spells it (#Bitcoin apart from #bitcoin), and an event that repeats one counts once per repeat." else "") +
        (if (g.total > g.shown.size) " ${if (g.totalAtLeast) "At least " else ""}${g.total} groups; the ${g.shown.size} largest are shown." else "")
}

/** A grouped union counts its first filter only; the total counts them all. */
private fun multiFilterNote(q: AgentQuery): String? = if (q.filters.size > 1) "The query asks ${q.filters.size} filters together (a #hashtag also asks labels and comments); the groups count the first only, the total counts all of them." else null

internal fun JsonObject.string(key: String): String? = (this[key] as? JsonPrimitive)?.takeIf { it.isString }?.content

/**
 * How many of the rows, of [lengths], fit the answer [render] (shown, rows) makes of [total] events and the first rows.
 * The cut answer is sized saying the widest `shown` it can, so the number it ends up saying never overruns the [budget].
 */
internal fun rowsThatFit(
    total: Int,
    lengths: List<Int>,
    budget: Int = ANSWER_CHARS,
    render: (shown: Int, rows: Int) -> String,
): Int = mostThatFit(lengths, whole = lengths.size == total, emptyWhole = render(total, 0), emptyCut = render(maxOf(total - 1, 0), 0), budget)

/**
 * How many of the rows, of [lengths], fit the answer: [emptyWhole] and [emptyCut] are the answer rendered with no rows
 * when every event is a row ([whole]) and when they are not, so each row only adds its length and a comma. The cut
 * answer carries the summary and link, so it is what applies below all of them.
 */
internal fun mostThatFit(
    lengths: List<Int>,
    whole: Boolean,
    emptyWhole: String,
    emptyCut: String,
    budget: Int = ANSWER_CHARS,
): Int {
    fun size(
        base: String,
        n: Int,
        sum: Long,
    ) = base.length + sum + maxOf(n - 1, 0)
    val total = lengths.sumOf { it.toLong() }
    if (whole && size(emptyWhole, lengths.size, total) <= budget) return lengths.size
    var sum = 0L
    lengths.forEachIndexed { i, len ->
        if (size(emptyCut, i + 1, sum + len) > budget) return i
        sum += len
    }
    return lengths.size.let { if (whole) it - 1 else it }.coerceAtLeast(0)
}
