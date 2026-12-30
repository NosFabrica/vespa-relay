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
import com.vitorpamplona.quartz.utils.Hex
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put

/** Events one call reads: with an address each they are still within the relay's filters per REQ. */
private const val MAX_IDS = 20
private const val MAX_REPLIES = 100

/** Notes, NIP-22 comments and NIP-A0 voice replies: what answers an event in words, where a reaction or a repost does not. */
private val REPLY_KINDS = listOf(1, 1111, 1244)

/** `events_get`: the events an id or a pointer names, whole, and the replies to them. */
internal fun eventsGet(mcp: RelayMcp): McpTool =
    McpTool(
        name = "events_get",
        title = "Read nostr events",
        description =
            "Reads the events you name, whole, and with replies the notes and comments that answer them: the way from a search's excerpt to the full text, or from a nostr: link " +
                "to what it points at. It is an exact lookup, so it is fast, and it answers with the event whoever wrote it: no web of trust vouches for the text. replies are " +
                "chosen through one, the npub in this server's URL (/mcp/<npub>) or the observer given, newest first. A text too long for the answer is cut, and next_offset reads " +
                "on. It reads only.",
        input =
            ToolInput(
                mapOf(
                    "ids" to
                        ArgSchema.TextList(
                            "Up to $MAX_IDS of: a 64-character hex event id, a note, nevent or naddr (nostr: in front or not), an address as a search's rows give it (kind:pubkey:d), " +
                                "or an npub or nprofile for that person's profile.",
                            MAX_IDS,
                        ),
                    "replies" to ArgSchema.Whole("Also this many of the newest replies to them, at most $MAX_REPLIES; none when not given.", minimum = 0, maximum = MAX_REPLIES.toLong()),
                    "observer" to
                        ArgSchema.Text(
                            "Whose web of trust chooses the replies: an npub or a 64-character hex key, or include:spam for everyone's; the npub in this server's URL when not given.",
                        ),
                    "offset" to ArgSchema.Whole("With one id: start its text this many characters in, the next_offset of an answer that was cut.", minimum = 0),
                    "format" to ArgSchema.Text("compact (the default): the text and the fields a search's rows have; full: the signed event as stored, tags included.", listOf("compact", "full")),
                ),
                required = listOf("ids"),
            ),
        output = ToolOutputs.get,
    ) { args, ctx -> mcp.get(args, ctx) }

/** One event asked for, as [typed]: by its id, or by the address whose newest version is meant. */
private sealed class Target(
    val typed: String,
) {
    class Id(
        typed: String,
        val hex: String,
    ) : Target(typed)

    class Address(
        typed: String,
        val kind: Int,
        val author: String,
        val d: String,
    ) : Target(typed) {
        val coordinate = "$kind:$author:${if (kind >= FIRST_ADDRESSABLE) d else ""}"
    }

    /** What the event asked for is keyed by among those read. */
    val key: String
        get() =
            when (this) {
                is Id -> hex
                is Address -> coordinate
            }
}

private val COORDINATE = Regex("(\\d{1,5}):([0-9a-fA-F]{64}):(.*)", RegexOption.DOT_MATCHES_ALL)

private fun target(typed: String): Target {
    val s = typed.trim().let { if (it.startsWith("nostr:", ignoreCase = true)) it.substring("nostr:".length) else it }
    if (Hex.isHexKey(s.lowercase()) && s.length == 64) return Target.Id(typed, s.lowercase())
    (Nip19.npubHex(s) ?: Nip19.nprofileHex(s))?.let { return Target.Address(typed, 0, it, "") }
    val pointed = Nip19.pointer(s)
    if (pointed?.first == "e") return Target.Id(typed, pointed.second)
    val address = COORDINATE.matchEntire(pointed?.second ?: s)
    val kind = address?.groupValues?.get(1)?.toInt()
    if (address == null || kind == null || !EventRows.replaceable(kind)) {
        throw AgentQuery.Refused(
            "'${EventRows.cut(typed, 80)}' names no event: ids takes a 64-character hex event id, a note, nevent or naddr, an address (kind:pubkey:d), or an npub for its profile. " +
                "events_search finds events by their words.",
        )
    }
    return Target.Address(typed, kind, address.groupValues[2].lowercase(), address.groupValues[3])
}

/** The address [event] is found by: a replaceable kind has one event per author, whatever `d` tag it carries. */
private fun coordinateOf(event: Event): String? = EventRows.addressOf(event)?.let { if (event.kind < FIRST_ADDRESSABLE) "${event.kind}:${event.pubKey}:" else it }

/** The filters that read [targets]: one for the ids, and one for each author's addresses of a kind. */
private fun lookups(targets: List<Target>): List<JsonObject> {
    val ids = targets.filterIsInstance<Target.Id>().map { it.hex }.distinct()
    val addresses = targets.filterIsInstance<Target.Address>().groupBy { it.kind to it.author }
    return listOfNotNull(
        ids.takeIf { it.isNotEmpty() }?.let {
            buildJsonObject {
                put("ids", texts(it))
                put("search", EVERYONE)
                put("limit", it.size)
            }
        },
    ) +
        addresses.map { (of, at) ->
            val (kind, author) = of
            val ds = at.map { it.d }.distinct()
            buildJsonObject {
                put("kinds", JsonArray(listOf(JsonPrimitive(kind))))
                put("authors", texts(listOf(author)))
                if (kind >= FIRST_ADDRESSABLE) put("#d", texts(ds))
                put("search", EVERYONE)
                put("limit", ds.size)
            }
        }
}

private fun texts(values: List<String>) = JsonArray(values.map { JsonPrimitive(it) })

/** An exact lookup takes no lens: the store would leave out an author the lens does not rank, and the agent asked for this event. */
private const val EVERYONE = "include:spam"
private const val FIRST_ADDRESSABLE = 30_000

/** The replies read for an answer, and through whose web of trust. */
private class Replies(
    val lens: Lens,
    val asked: List<JsonObject>,
    val events: List<Event>,
    val end: ReadEnd,
    val more: Boolean,
)

private suspend fun RelayMcp.get(
    args: JsonObject,
    ctx: CallContext,
): ToolResult {
    val offset = args["offset"]?.let { ToolInput.whole(it) }?.coerceAtMost(Int.MAX_VALUE.toLong())?.toInt() ?: 0
    val wantReplies = args["replies"]?.let { ToolInput.whole(it) }?.toInt() ?: 0
    val targets: List<Target>
    val lens: Lens?
    try {
        targets = (args["ids"] as JsonArray).map { target((it as JsonPrimitive).content) }.distinctBy { it.key }
        lens = if (wantReplies > 0) repliesLens(args, ctx) else null
    } catch (e: AgentQuery.Refused) {
        return ToolResult.text(e.message!!, isError = true)
    }
    if (offset > 0 && targets.size > 1) return ToolResult.text("offset reads on in one text: give the one id it belongs to.", isError = true)
    val filters = lookups(targets)
    val notices = mutableListOf<String>()
    val held = HashMap<String, Stored>()
    val end =
        reads.req(filters, targets.size + expansionPerRead + ROOM_SLACK, ctx.left(), readBytes, onNotice = { notices += it }) { json ->
            val event = Event.fromJsonOrNull(json) ?: return@req
            for (key in listOfNotNull(event.id, coordinateOf(event))) {
                if ((held[key]?.event?.createdAt ?: -1) < event.createdAt) held[key] = Stored(event, json)
            }
        }
    val found = targets.mapNotNull { held[it.key] }.distinctBy { it.event.id }
    if (found.isEmpty() && end != ReadEnd.Answered) return ToolResult.text(refusal(end), isError = true)
    val replies = lens?.let { repliesTo(targets, found, wantReplies, it, ctx, notices) }
    val shown = found.map { it.event } + replies?.events.orEmpty()
    val own = found.filter { it.event.kind == 0 }.mapNotNull { f -> EventRows.nameOf(f.event)?.let { f.event.pubKey to it } }.toMap()
    val full = args.string("format") == "full"
    // A row with the signed event has no fields to read a header for.
    val parents = if (full) emptyList() else found.flatMap { ListItem.of(it.event)?.parents.orEmpty() }
    val behind = if (end == ReadEnd.Deadline) Behind(own) else authors.behind(shown.map { it.pubKey }, own, shown.map { Seen(it) }, parents, ctx.left())
    val missing = targets.filter { it.key !in held }.map { it.typed }
    val notes =
        buildList {
            for (e in listOfNotNull(end, replies?.end).distinct()) {
                when (e) {
                    ReadEnd.Answered -> Unit
                    ReadEnd.Partial -> add(PARTIAL_READ)
                    is ReadEnd.Closed -> add("The relay ended a read early (${e.reason}); this is what it sent before.")
                    ReadEnd.TooLarge -> add("The events passed ${readBytes / (1024 * 1024)} MB and the read stopped there; ask for fewer ids.")
                    ReadEnd.Deadline, ReadEnd.Cut -> add("A read was cut short; this is what it sent before. Ask again for the rest.")
                }
            }
            addAll(notices.distinct())
            if (missing.isNotEmpty()) {
                add(
                    if (end == ReadEnd.Answered) {
                        "This relay does not hold what missing lists: deleted, replaced by a newer version (its naddr finds that), or never seen here."
                    } else {
                        "What missing lists was not read before the end, so it may still be here: ask for it again."
                    },
                )
            }
            if (replies != null && replies.events.isEmpty() && replies.end == ReadEnd.Answered) trustGap.note(replies.lens, ctx.left())?.let { add(it) }
            if (replies?.more == true) add("There may be more replies: raise replies (at most $MAX_REPLIES), or events_search to:<its nevent or naddr>.")
        }
    val took = ctx.took().inWholeMilliseconds
    return ToolResult.answer(
        fitted(found, replies?.events, offset, full, behind, targets, answerChars(ctx)) { results, replyRows, cuts ->
            buildJsonObject {
                put("returned", found.size)
                put("complete", end == ReadEnd.Answered && (replies == null || replies.end == ReadEnd.Answered))
                put("took_ms", took)
                put("results", JsonArray(results))
                if (missing.isNotEmpty()) put("missing", texts(missing))
                if (replies != null) {
                    put("replies", JsonArray(replyRows))
                    put("replies_ranked_through", replies.lens.describe())
                }
                val said = notes + cuts
                putNotes(said)
                put("asked", JsonArray(filters + replies?.asked.orEmpty().map(::shownAsk)))
            }
        },
    )
}

/** [ask] as the answer quotes it: a `d` tag an event chose can be any length, so its address is cut. */
private fun shownAsk(ask: JsonObject): JsonObject {
    val at = ask["#a"] as? JsonArray ?: return ask
    return JsonObject(ask + ("#a" to texts(at.map { EventRows.cut((it as JsonPrimitive).content, EventRows.ADDRESS_CHARS) })))
}

/** Whose web of trust chooses the replies; refused when nothing names one. */
private fun RelayMcp.repliesLens(
    args: JsonObject,
    ctx: CallContext,
): Lens =
    if (args.string("observer")?.trim().equals(EVERYONE, ignoreCase = true)) {
        Lens.Unranked
    } else {
        observerArg(args, ctx) ?: throw AgentQuery.Refused(
            "replies are chosen through someone's web of trust, and this server has no default: use the ${config.publicUrl}/<npub> URL you were given, pass observer, " +
                "or pass observer include:spam for everyone's replies.",
        )
    }

/** The newest [limit] replies to what was asked for, held here or not, through [lens]. */
private suspend fun RelayMcp.repliesTo(
    targets: List<Target>,
    found: List<Stored>,
    limit: Int,
    lens: Lens,
    ctx: CallContext,
    notices: MutableList<String>,
): Replies {
    val ids = (targets.filterIsInstance<Target.Id>().map { it.hex } + found.map { it.event.id }).distinct()
    val addresses = (targets.filterIsInstance<Target.Address>().map { it.coordinate } + found.flatMap { listOfNotNull(coordinateOf(it.event), EventRows.addressOf(it.event)) }).distinct()
    val asks =
        listOf("#e" to ids, "#a" to addresses).filter { it.second.isNotEmpty() }.map { (tag, values) ->
            buildJsonObject {
                put("kinds", JsonArray(REPLY_KINDS.map { JsonPrimitive(it) }))
                put(tag, texts(values))
                put("search", lens.observer?.let { "observer:$it" } ?: EVERYONE)
                put("limit", limit)
            }
        }
    val got = LinkedHashMap<String, Event>()
    val pointed = (ids + addresses).toSet()
    val asked = found.map { it.event.id }.toSet()
    val end =
        reads.req(asks, limit * asks.size + expansionPerRead + ROOM_SLACK, ctx.left(), readBytes, onNotice = { notices += it }) { json ->
            val event = Event.fromJsonOrNull(json) ?: return@req
            if (event.kind in REPLY_KINDS && event.id !in asked && repliedTo(event, pointed) != null) got[event.id] = event
        }
    val newest = got.values.sortedWith(compareByDescending<Event> { it.createdAt }.thenBy { it.id }).take(limit)
    return Replies(lens, asks, newest, end, more = got.size >= limit)
}

/** Which of [asked] a reply points at: the last it names, which is its parent where a thread names the root first. */
private fun repliedTo(
    reply: Event,
    asked: Set<String>,
): String? = reply.tags.lastOrNull { it.size > 1 && (it[0] == "e" || it[0] == "a") && it[1] in asked }?.get(1)

private class Stored(
    val event: Event,
    val json: String,
)

/** Of the room the answer has, the part the texts may take before the replies get theirs. */
private const val TEXT_SHARE = 0.6

/** The part of the answer the events' fields may take together. */
private const val FIELDS_SHARE = 0.5

/** What a row may still gain once its text is cut (`next_offset`), and the answer's notes about cuts. */
private const val ROW_SLACK = 40
private const val CUT_SLACK = 700

/**
 * The answer within [budget]: the texts share the room evenly, a short one leaving its rest to the others, and replies
 * take what is left, at least their share. [render] builds it of the event rows, the reply rows and the notes on cuts.
 */
private fun fitted(
    found: List<Stored>,
    replies: List<Event>?,
    offset: Int,
    full: Boolean,
    behind: Behind,
    targets: List<Target>,
    budget: Int,
    render: (List<JsonObject>, List<JsonObject>, List<String>) -> JsonObject,
): JsonObject {
    val asked = targets.map { it.key }.toSet() + found.flatMap { listOfNotNull(it.event.id, EventRows.addressOf(it.event)) }
    val replyRows =
        replies.orEmpty().map { r ->
            val row = EventRows.row(r, "", behind.names, full = false)
            JsonObject(row + ("reply_to" to JsonPrimitive(EventRows.cut(repliedTo(r, asked).orEmpty(), EventRows.ADDRESS_CHARS))))
        }
    var fields = found.map { if (full) null else EventFields.of(it.event, behind.headers) }
    // Together at most half the answer, however many are asked for, so fields never cost an event its row.
    val fieldRooms = shares(fields.map { it?.values?.toString()?.length ?: 0 }, (budget * FIELDS_SHARE).toInt())
    fields = fields.mapIndexed { i, f -> if (f == null || f.values.toString().length <= fieldRooms[i]) f else EventFields.of(found[i].event, behind.headers, fieldRooms[i]) }
    var bare =
        found.mapIndexed { i, f ->
            JsonObject(EventRows.row(f.event, "", behind.names, full = false, fields = fields[i]) - "excerpt" + ("content_chars" to JsonPrimitive(f.event.content.length)))
        }
    val frame = render(emptyList(), emptyList(), emptyList()).toString().length + CUT_SLACK
    while (bare.isNotEmpty() && frame + bare.sumOf { it.toString().length + ROW_SLACK + CONTENT_KEY } > budget) bare = bare.dropLast(1)
    val room = (budget - frame - bare.sumOf { it.toString().length + ROW_SLACK + CONTENT_KEY }).coerceAtLeast(0)
    val forReplies = replyRows.sumOf { it.toString().length + 1 }
    val forTexts = maxOf((room * TEXT_SHARE).toInt(), room - forReplies)

    val wants = found.take(bare.size).map { f -> if (full) f.json.length else quotedLength(f.event.content, offset) }
    val shares = shares(wants, forTexts)
    var used = 0
    var cut = false
    var unsigned = false
    val results =
        bare.mapIndexed { i, row ->
            val f = found[i]
            if (full && wants[i] <= shares[i]) {
                used += wants[i]
                return@mapIndexed JsonObject(row + ("event" to Json.parseToJsonElement(f.json)))
            }
            unsigned = unsigned || full
            val text = f.event.content
            val from = offset.coerceAtMost(text.length)
            val to = cutAt(text, from, shares[i])
            used += minOf(shares[i], quotedLength(text, from))
            cut = cut || to < text.length
            JsonObject(row + ("content" to JsonPrimitive(text.substring(from, to))) + (if (to < text.length) mapOf("next_offset" to JsonPrimitive(to)) else emptyMap()))
        }
    var left = room - used
    val fitting = replyRows.takeWhile { row -> (left - row.toString().length - 1).also { left = it } >= 0 }
    val cuts =
        listOfNotNull(
            "A text here is cut to fit: events_get its id alone, with offset its next_offset, reads on.".takeIf { cut },
            "A signed event too large for this answer is given as its text instead; read it whole from the relay with a REQ over its websocket.".takeIf { unsigned },
            "${found.size - bare.size} of the events found did not fit: ask for fewer ids.".takeIf { bare.size < found.size },
            "${replyRows.size - fitting.size} more replies did not fit: ask for fewer ids, or read them with events_search to:<its nevent or naddr>.".takeIf { fitting.size < replyRows.size },
        )
    return render(results, fitting, cuts)
}

/** `"content":"",` around a text. */
private const val CONTENT_KEY = 13

/** [room] shared among [wants]: each gets what it wants or an even share of what the smaller ones leave. */
internal fun shares(
    wants: List<Int>,
    room: Int,
): List<Int> {
    val out = IntArray(wants.size)
    var left = room
    wants.indices.sortedBy { wants[it] }.forEachIndexed { i, at ->
        out[at] = minOf(wants[at], left / (wants.size - i))
        left -= out[at]
    }
    return out.toList()
}

/** The characters [c] takes inside a JSON string. */
private fun quotedLength(c: Char): Int =
    when {
        c == '"' || c == '\\' || c == '\n' || c == '\r' || c == '\t' || c == '\b' || c == '\u000C' -> 2
        c < ' ' -> 6
        else -> 1
    }

private fun quotedLength(
    text: String,
    from: Int,
): Int {
    var n = 0
    for (i in from until text.length) n += quotedLength(text[i])
    return n
}

/** Where [text], read on from [from], stops to take at most [room] characters of JSON, never inside a surrogate pair. */
internal fun cutAt(
    text: String,
    from: Int,
    room: Int,
): Int {
    var left = room
    var at = from
    while (at < text.length) {
        left -= quotedLength(text[at])
        if (left < 0) break
        at++
    }
    return if (at in from + 1 until text.length && text[at - 1].isHighSurrogate()) at - 1 else at
}
