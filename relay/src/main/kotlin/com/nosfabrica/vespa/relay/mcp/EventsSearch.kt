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

import com.vitorpamplona.quartz.nip01Core.core.Event
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import kotlinx.serialization.json.putJsonObject
import java.util.Locale
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds
import kotlin.time.TimeSource

/** `events_search`: what a query matches, best or newest first. */
internal fun eventsSearch(mcp: RelayMcp): McpTool =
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
    ) { args, ctx -> mcp.search(args, ctx) }

private fun searchDescription(mcp: RelayMcp): String =
    "Searches the nostr events Brainstorm's search relay holds, ranked through an npub's web of trust: an observer: in the query wins, " +
        "else include:spam, which reads the corpus unranked, else the npub in this server's URL (/mcp/<npub>); a search naming none of them is refused, " +
        "as this server has no default. The query's prefixes become relay filters, so from:<npub> lora finds that person's notes " +
        "mentioning lora. Each result gives the event id and its nevent/naddr, kind, author (npub) and author_name, created_at (UTC), an excerpt around the words searched (events_get reads the whole text), an addressable " +
        "event's address (kind:pubkey:d), d, title, hashtags, counts of the people, events and addresses it references, and fields, what its kind keeps in tags: a review's " +
        "rates (what it is of) and stars, a Trusted List's members, a calendar event's start, end and location, an RSVP's event and status, a list item's own tags. Words are ranked by relevance; " +
        "a ranked search with a limit over ${AgentQuery.RERANK_WINDOW} is a heavy read, of which the server runs ${mcp.config.deepConcurrency} at once. sort:recent orders words newest first instead: " +
        "other events, and much faster when the words are very common (bitcoin, nostr), as a since or until window is. took_ms says what the call took. " +
        "A search without words (from:, #tag, kind:) is newest first and streams, so it is the cheap way to read thousands. A search can also " +
        "return the records its hits point at (a list's members, a label's subjects), so returned can exceed limit. When the answer is too large to show " +
        "whole, it shows the first results, a summary (counts by kind, top authors, time span) and an export link that streams every event as NDJSON; an export cut short ends with a line " +
        "{\"truncated\":true,\"reason\":…,\"returned\":n}, which a complete one never has. " +
        "It reads only: nothing is published or signed."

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
    // A read that ran to the deadline leaves nothing for names and headers: the rows go out without them.
    val parents = head.items.filterNotNull().flatMap { it.parents }
    val behind = if (end == ReadEnd.Deadline) Behind(head.profileNames) else authors.behind(head.authors, head.profileNames, events, parents, ctx.left())
    val names = behind.names
    val rows =
        head.rows.mapIndexed { i, row ->
            val named = EventRows.named(row, names[head.authors[i]])
            head.items[i]?.let { EventRows.fielded(named, it.fields(behind.headers)) } ?: named
        }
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
            putNotes(said)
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

private const val TOO_LARGE_TO_SHOW =
    "A signed event too large for this answer is given without its event field: events_get its id reads its text in parts, and the export has it whole."

private const val TOO_LONG_FOR_A_LINK =
    "The query is too long for an export link (it would pass $MAX_LINK_CHARS characters once encoded): shorten it, or narrow it so the answer " +
        "fits, or read it from the relay with a REQ over its websocket."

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
