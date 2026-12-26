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

import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonObjectBuilder
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.intOrNull
import kotlinx.serialization.json.put
import kotlinx.serialization.json.putJsonArray

/** Every tool this server has; each reads, none writes. */
internal fun relayTools(mcp: RelayMcp): List<McpTool> = listOfNotNull(eventsSearch(mcp), eventsCount(mcp), eventsGet(mcp), peopleFind(mcp))

internal fun kindsArg(description: String) = ArgSchema.WholeList(description, minimum = 0, maximum = AgentQuery.MAX_KIND.toLong(), maxItems = AgentQuery.MAX_KINDS)

internal const val QUERY_HELP =
    "The few words an event would use, not a question: lightning channel fees, not how do I lower my lightning channel fees. Every word counts, and there is no OR: " +
        "ask twice instead. In Brainstorm's search-box language: words, \"phrases\", -word, from:<npub>, to:<npub|note|nevent|naddr>, #hashtag, " +
        "since:/until:YYYY-MM-DD or YYYY-MM-DDThh:mmZ, kind:N (one number each), label:, group:, site:/isbn:/doi:/geo:, language:pt|es (stems the words so), " +
        "and the ranking tokens observer:<npub|hex>, sort:rank|recent|followers, filter:rank:gte:N, include:spam. from: and to: take no names (people_find gives " +
        "the npub), one written wrong is refused, saying how, and only words, phrases and hashtags can be excluded. Empty is everything, newest first."

/** The most event JSON one read takes, however many events it is: past it the read ends, said so. */
internal const val READ_BYTES = 64L * 1024 * 1024

/** Frames a read may hold beyond its hits and expansions: its notices and its end. */
internal const val ROOM_SLACK = 64

/** What an answer says of itself beside its rows, left out when there is nothing to say. */
internal fun JsonObjectBuilder.putNotes(notes: List<String>) {
    if (notes.isNotEmpty()) putJsonArray("notes") { notes.forEach { add(JsonPrimitive(it)) } }
}

/** The answer to a query whose asks leave nothing to read: [rest] says what a read of nothing found, and a note says why. */
internal fun nothingAsked(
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

/** The query in [args] compiled as this server reads it, through [CallContext.pathObserver] when the query names no lens. */
internal fun RelayMcp.compile(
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

/** What an answer read from part of the index says of itself. */
internal const val PARTIAL_READ = "Part of the relay's index did not answer, so more may match than is here; try again later for all of it."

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
