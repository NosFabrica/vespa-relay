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
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put

/**
 * The `outputSchema` of each tool: the answer object it already builds, which a call returns as `structuredContent` and
 * as the text beside it. Only keywords draft-07 and 2020-12 read alike, since a 2025-06-18 client names no dialect.
 */
internal object ToolOutputs {
    private fun obj(
        description: String?,
        required: List<String>,
        vararg properties: Pair<String, JsonObject>,
    ): JsonObject =
        buildJsonObject {
            put("type", "object")
            description?.let { put("description", it) }
            put("properties", JsonObject(properties.toMap()))
            if (required.isNotEmpty()) put("required", JsonArray(required.map { JsonPrimitive(it) }))
        }

    private fun typed(
        type: String,
        description: String,
    ) = buildJsonObject {
        put("type", type)
        put("description", description)
    }

    private fun text(description: String) = typed("string", description)

    private fun whole(description: String) = typed("integer", description)

    private fun flag(description: String) = typed("boolean", description)

    private fun list(
        items: JsonObject,
        description: String,
    ) = buildJsonObject {
        put("type", "array")
        put("items", items)
        put("description", description)
    }

    private val plain = buildJsonObject { put("type", "string") }

    private val notes = "notes" to list(plain, "What the agent should know about this answer: a limit cut, a read cut short, why it is empty.")

    private val asked = "asked" to list(buildJsonObject { put("type", "object") }, "The NIP-01 filters the relay was sent.")

    private val query = "query" to text("The query, as given.")

    private val rankedThrough = "ranked_through" to text("Whose web of trust ranked the read, or that include:spam read it unranked.")

    /** What every tool that answers with events says of one. */
    private val rowFields =
        arrayOf(
            "id" to text("The event id, hex."),
            "nostr" to text("Its nevent1 or naddr1 pointer."),
            "kind" to whole("Its kind."),
            "author" to text("Its author's npub."),
            "author_name" to text("Its author's display name, when known."),
            "created_at" to text("When it was written, UTC, ISO 8601."),
            "excerpt" to text("Up to ${EventRows.EXCERPT_CHARS} characters of its text, around the words searched when it has them."),
            "address" to text("kind:pubkey:d, for a replaceable or addressable event."),
            "d" to text("Its d tag."),
            "title" to text("Its title or name tag."),
            "hashtags" to list(plain, "Its first hashtags."),
            "refs" to
                buildJsonObject {
                    put("type", "object")
                    put("description", "How many people (p), events (e) and addresses (a) it references.")
                    put("additionalProperties", buildJsonObject { put("type", "integer") })
                },
            "fields" to
                typed(
                    "object",
                    "What its kind keeps in tags, each only when it has a value. Trusted List (30392-30395): title, observer (npub), members (people as npubs), members_total when " +
                        "not all are here. Review (34259): rates (the address reviewed), mark (what sort of thing), stars (out of 5). Calendar event (31922, 31923): title, start, end, " +
                        "start_tzid, location. RSVP (31925): event (its address), status. List item (39999, 9999): list (what its list is called) and the tags the list's header " +
                        "names, or all of them; a tag given once is a string, more than once an array.",
                ),
            "fields_cut" to flag("Present when some of the event's values did not fit fields: events_get with format full has them all."),
            "event" to typed("object", "The signed event as stored, with format full."),
        )

    private val tookMs = "took_ms" to whole("How long the call took, in milliseconds.")

    private val row =
        obj(
            "One event.",
            listOf("id", "nostr", "kind", "author", "created_at", "excerpt"),
            *rowFields,
        )

    private val summary =
        obj(
            "What every returned event says together, when results shows only the first.",
            listOf("by_kind", "top_authors"),
            "by_kind" to
                buildJsonObject {
                    put("type", "object")
                    put("description", "Events per kind, by kind number.")
                    put("additionalProperties", buildJsonObject { put("type", "integer") })
                },
            "top_authors" to
                list(
                    obj(
                        null,
                        listOf("author", "events"),
                        "author" to text("An npub."),
                        "author_name" to text("Their display name, when known."),
                        "events" to whole("Their events among those returned."),
                    ),
                    "The authors with the most events, most first.",
                ),
            "oldest" to text("The oldest event's time, UTC."),
            "newest" to text("The newest event's time, UTC."),
        )

    val search: JsonObject =
        obj(
            "A search's answer.",
            listOf("query", "returned", "complete", "results", "asked"),
            query,
            rankedThrough,
            "returned" to whole("The events the read returned, the records its hits point at included."),
            "complete" to flag("Whether the read ran to its end; when false, notes say why."),
            tookMs,
            "results" to list(row, "The events, in the relay's order: all of them, or the first shown."),
            "shown" to whole("Present when results holds only the first of the events returned: how many."),
            "summary" to summary,
            "export" to
                obj(
                    "A link streaming every event of the search as NDJSON, when results holds only the first.",
                    listOf("url", "note"),
                    "url" to text("The export link."),
                    "note" to text("What the export holds."),
                ),
            notes,
            asked,
        )

    val count: JsonObject =
        obj(
            "A count's answer.",
            listOf("query", "total", "asked"),
            query,
            rankedThrough,
            "total" to whole("The events the search matches."),
            "approximate" to flag("Present when the total is an estimate."),
            tookMs,
            "group_by" to text("What the groups break the count down by."),
            "groups" to
                list(
                    obj(
                        null,
                        listOf("key", "count"),
                        "key" to text("The kind, UTC day, author npub or hashtag."),
                        "count" to whole("Its events."),
                    ),
                    "The largest groups, largest first (days in order).",
                ),
            "groups_total" to whole("How many groups there are."),
            "groups_total_is_a_floor" to flag("Present when groups_total is at least that many."),
            "grouped_over" to text("The scope the groups counted, unranked, and why they can disagree with total."),
            notes,
            asked,
        )

    val get: JsonObject =
        obj(
            "The events asked for, whole.",
            listOf("returned", "complete", "results", "asked"),
            "returned" to whole("How many of the events asked for this relay holds."),
            "complete" to flag("Whether the reads ran to their end; when false, notes say why."),
            tookMs,
            "results" to
                list(
                    obj(
                        "One event.",
                        listOf("id", "nostr", "kind", "author", "created_at"),
                        *rowFields.filter { it.first != "excerpt" }.toTypedArray(),
                        "content" to text("Its text as stored, from offset on; absent when event carries it."),
                        "content_chars" to whole("How long its whole text is."),
                        "next_offset" to whole("Present when content was cut: the offset that reads on."),
                    ),
                    "The events, in the order asked.",
                ),
            "missing" to list(plain, "Those asked for that this relay does not hold."),
            "replies" to
                list(
                    obj(
                        "One reply.",
                        listOf("id", "nostr", "kind", "author", "created_at", "excerpt"),
                        *rowFields,
                        "reply_to" to text("The id or address, among those asked for, that it points at."),
                    ),
                    "The notes and comments that point at those events, newest first.",
                ),
            "replies_ranked_through" to text("Whose web of trust chose whose replies are shown."),
            notes,
            asked,
        )

    val people: JsonObject =
        obj(
            "The people a name matches.",
            listOf("query", "returned", "people"),
            query,
            rankedThrough,
            "returned" to whole("How many people matched, up to limit."),
            tookMs,
            "people" to
                list(
                    obj(
                        "One person.",
                        listOf("npub"),
                        "npub" to text("Their npub, which from:, to: and observer: take."),
                        "name" to text("The display name their profile gives, else its name."),
                        "username" to text("The profile's short name, when it gives both."),
                        "nip05" to text("The nostr address their profile claims; not checked here."),
                        "about" to text("The start of what they say of themselves."),
                    ),
                    "The best match first.",
                ),
            notes,
        )
}
