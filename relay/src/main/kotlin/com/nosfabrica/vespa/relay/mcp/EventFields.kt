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

import com.vitorpamplona.quartz.experimental.decentralizedLists.dListParentPointers
import com.vitorpamplona.quartz.experimental.decentralizedLists.header.allowedTags
import com.vitorpamplona.quartz.experimental.decentralizedLists.header.names
import com.vitorpamplona.quartz.experimental.decentralizedLists.header.optionalTags
import com.vitorpamplona.quartz.experimental.decentralizedLists.header.recommendedTags
import com.vitorpamplona.quartz.experimental.decentralizedLists.header.requiredTags
import com.vitorpamplona.quartz.experimental.decentralizedLists.item.AddressableListItemEvent
import com.vitorpamplona.quartz.experimental.decentralizedLists.item.ListItemEvent
import com.vitorpamplona.quartz.experimental.ratings.EntityRatingEvent
import com.vitorpamplona.quartz.experimental.trustedLists.TrustedListEvent
import com.vitorpamplona.quartz.experimental.trustedLists.users.UserTrustedListEvent
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip19Bech32.entities.NPub
import com.vitorpamplona.quartz.nip52Calendar.appt.day.CalendarDateSlotEvent
import com.vitorpamplona.quartz.nip52Calendar.appt.time.CalendarTimeSlotEvent
import com.vitorpamplona.quartz.nip52Calendar.rsvp.CalendarRSVPEvent
import com.vitorpamplona.quartz.utils.Hex
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlin.math.roundToLong

/** A row's `fields`, and whether some of what its event has was left out of them. */
internal class RowFields(
    val values: JsonObject,
    val cut: Boolean,
)

/** What a kind keeps in tags that an answer about it needs, read off the event alone; a list item also needs its header ([ListItem]). */
internal object EventFields {
    /** The most one row's fields take, so one event cannot take the answer: a hundred npubs and their list's name fit. */
    const val ROW_CHARS = 8_000
    private const val MEMBERS_SHOWN = 100

    /** The fields of [event] within [room] characters, or null for a kind that has none; [headers] are by address or id. */
    fun of(
        event: Event,
        headers: Map<String, ListHeader> = emptyMap(),
        room: Int = ROW_CHARS,
    ): RowFields? {
        ListItem.of(event)?.let { return it.fields(headers, room) }
        val fields = FieldsWriter(room)
        when (event) {
            is TrustedListEvent -> {
                fields.text("title", event.title())
                fields.text("observer", event.observer()?.let(::npub))
                val members = event.memberValues().distinct()
                val first = members.take(MEMBERS_SHOWN)
                val shown = fields.texts("members", if (event is UserTrustedListEvent) first.mapNotNull(::npub) else first, of = members.size)
                if (shown < members.size) fields.number("members_total", members.size)
            }

            is EntityRatingEvent -> {
                fields.text("rates", event.targetAddress()?.toValue())
                fields.text("mark", event.tags.firstOrNull { it.size > 1 && it[0] == "m" }?.get(1))
                stars(event)?.let { fields.number("stars", it) }
            }

            is CalendarDateSlotEvent -> {
                fields.text("title", event.title())
                fields.text("start", event.start())
                fields.text("end", event.end())
                fields.text("location", event.location())
            }

            is CalendarTimeSlotEvent -> {
                fields.text("title", event.title())
                fields.text("start", event.start()?.let(EventRows::iso))
                fields.text("end", event.end()?.let(EventRows::iso))
                fields.text("start_tzid", event.startTzId())
                fields.text("location", event.location())
            }

            is CalendarRSVPEvent -> {
                fields.text("event", event.calendarEventAddress()?.toValue())
                fields.text("status", event.statusValue())
            }

            else -> {
                return null
            }
        }
        return fields.done()
    }

    /**
     * The stars out of five, to two decimals: the overall rating's where one names no aspect. Remove the choice of tag
     * when quartz's `EntityRatingEvent.stars()` passes over a `rating` naming an aspect, which it reads like any other.
     */
    private fun stars(event: EntityRatingEvent): Number? {
        val ratings = event.tags.filter { it.size > 1 && it[0] == "rating" }
        val overall = ratings.firstOrNull { it.getOrNull(2).isNullOrBlank() } ?: ratings.firstOrNull()
        val tags = event.tags.filter { it.isEmpty() || it[0] != "rating" } + listOfNotNull(overall)
        val stars =
            EntityRatingEvent(event.id, event.pubKey, event.createdAt, tags.toTypedArray(), event.content, event.sig)
                .stars()
                ?.takeIf { it > 0 } ?: return null
        val hundredths = (stars * 100).roundToLong()
        return if (hundredths % 100 == 0L) hundredths / 100 else hundredths / 100.0
    }
}

/** A list's header as its items' rows need it: what the list is called, and the tags it says an item carries. */
internal class ListHeader(
    val name: String?,
    val tags: Set<String>,
) {
    companion object {
        private const val TAGS_KEPT = 100

        fun of(event: Event) =
            ListHeader(
                name =
                    event.tags
                        .names()
                        ?.plural
                        ?.let(FieldValues::text),
                tags =
                    with(event.tags) { requiredTags() + recommendedTags() + optionalTags() + allowedTags() }
                        .filter { it.length <= FieldValues.KEY_CHARS }
                        .distinct()
                        .take(TAGS_KEPT)
                        .toSet(),
            )
    }
}

/**
 * A decentralized list's item while its header is read: the lists it points at and its tags, already cut, so an item of
 * any size is held in a few kilobytes. Which of the tags are its fields is the header's to say.
 */
internal class ListItem private constructor(
    /** The headers it names, as an address or an event id; a list named by a word has none. */
    val parents: List<String>,
    private val tags: Map<String, List<String>>,
    /** The tags some value of which was not kept, and whether there are more of them than are named here. */
    private val lost: Set<String>,
    private val lostMore: Boolean,
) {
    /** The tags its headers name and what the lists are called; every tag but [NOT_FIELDS] where no header held here names any. */
    fun fields(
        headers: Map<String, ListHeader>,
        room: Int = EventFields.ROW_CHARS,
    ): RowFields {
        val found = parents.mapNotNull { headers[it] }
        val named = found.flatMapTo(LinkedHashSet()) { it.tags }
        // Only a tag that would have been a field is missing from them.
        val shown = if (named.isEmpty()) (tags.keys + lost) - NOT_FIELDS else named
        val fields = FieldsWriter(room, cut = lostMore || shown.any { it in lost })
        fields.oneOrMore(LIST, found.mapNotNull { it.name }.distinct())
        // What the header calls the list stands over a tag of the item's that has the same name.
        for (tag in shown) if (tag !in fields) fields.oneOrMore(tag, tags[tag].orEmpty())
        return fields.done()
    }

    companion object {
        private const val LIST = "list"
        private const val PARENTS_READ = 5
        private const val LOST_NAMED = 100

        /** Twice what a row's fields may take, since the header has yet to choose among them. */
        private const val HELD_CHARS = 2 * EventFields.ROW_CHARS

        /** What a REQ can ask for as written: an item chose it, and one bad value has the relay refuse the names beside it too. */
        private val POINTER = Regex("[0-9a-f]{64}|3\\d{4}:[0-9a-f]{64}:.*", RegexOption.DOT_MATCHES_ALL)

        /** Tags a row says already (`d`, `hashtags`), or that say nothing of the item. */
        private val NOT_FIELDS = setOf("z", "d", "client", "alt", "t")

        /** [event] as an item, or null for one of another kind. */
        fun of(event: Event): ListItem? {
            if (event !is ListItemEvent && event !is AddressableListItemEvent) return null
            val tags = LinkedHashMap<String, LinkedHashSet<String>>()
            var held = 0
            val lost = LinkedHashSet<String>()
            var lostMore = false
            for (tag in event.tags) {
                val name = tag.firstOrNull()?.takeIf { it.isNotBlank() } ?: continue
                val given = tag.getOrNull(1)?.takeIf { it.isNotBlank() } ?: continue
                // One past those shown says there are more, and leaves the room to the tags after it.
                val kept = tags[name]
                if (kept != null && kept.size > FieldValues.SHOWN) continue
                val value = if (name == "p") npub(given) ?: FieldValues.text(given) else FieldValues.text(given)
                if (name.length > FieldValues.KEY_CHARS || value == null || held + name.length + value.length > HELD_CHARS) {
                    if (name.length <= FieldValues.KEY_CHARS && lost.size < LOST_NAMED) lost += name else lostMore = lostMore || name !in lost
                    continue
                }
                if (tags.getOrPut(name, ::LinkedHashSet).add(value)) held += name.length + value.length
            }
            val parents =
                event
                    .dListParentPointers()
                    .filter { it.length <= EventRows.ADDRESS_CHARS && POINTER.matches(it) }
                    .distinct()
                    .take(PARENTS_READ)
            return ListItem(parents, tags.mapValues { it.value.toList() }, lost, lostMore)
        }
    }
}

/** How long a field's name and values may be. */
internal object FieldValues {
    const val KEY_CHARS = 100

    /** How many values of one tag a field shows. */
    const val SHOWN = 20
    private const val VALUE_CHARS = 200
    private val ADDRESS = Regex("\\d{1,5}:[0-9a-fA-F]{64}:")

    /** [value] cut to [VALUE_CHARS]; an address goes whole or, past the longest a row carries, not at all: cut, it names another event. */
    fun text(value: String): String? {
        val trimmed = value.trim()
        return when {
            trimmed.isEmpty() -> null

            trimmed.length <= VALUE_CHARS -> trimmed

            // Not `Address.parse`, which logs the text it cannot read.
            !ADDRESS.matchesAt(trimmed, 0) -> EventRows.cut(trimmed, VALUE_CHARS)

            else -> trimmed.takeIf { it.length <= EventRows.ADDRESS_CHARS }
        }
    }
}

/** A row's fields as they are written, within [room] characters of JSON; a field that has no value is no field. */
private class FieldsWriter(
    private var room: Int,
    private var cut: Boolean = false,
) {
    private val fields = LinkedHashMap<String, JsonElement>()

    operator fun contains(key: String) = key in fields

    fun text(
        key: String,
        value: String?,
    ) {
        if (value.isNullOrBlank()) return
        fitting(key, listOf(value)).firstOrNull()?.let { fields[key] = it }
    }

    /** [values], the first [of] so many, as an array whatever their number; how many of them it holds. */
    fun texts(
        key: String,
        values: List<String>,
        of: Int,
    ): Int {
        val shown = fitting(key, values)
        if (shown.size < of) cut = true
        if (shown.isNotEmpty()) fields[key] = JsonArray(shown)
        return shown.size
    }

    /** One value as itself, several as an array, even where only one of them fits. */
    fun oneOrMore(
        key: String,
        values: List<String>,
    ) {
        val shown = fitting(key, values.take(FieldValues.SHOWN))
        if (shown.size < values.size) cut = true
        if (shown.isNotEmpty()) fields[key] = if (values.size == 1) shown.single() else JsonArray(shown)
    }

    fun number(
        key: String,
        value: Number,
    ) {
        fields[key] = JsonPrimitive(value)
    }

    fun done() = RowFields(JsonObject(fields), cut)

    /** The first of [values] there is room for, taken out of it. */
    private fun fitting(
        key: String,
        values: List<String>,
    ): List<JsonPrimitive> {
        val shown = mutableListOf<JsonPrimitive>()
        var left = room - JsonPrimitive(key).toString().length - FIELD_FRAME
        for (value in values) {
            val text = FieldValues.text(value)?.let { JsonPrimitive(it) } ?: continue
            left -= text.toString().length + 1
            if (left < 0) break
            shown += text
            room = left
        }
        if (shown.size < values.size) cut = true
        return shown
    }

    private companion object {
        /** The colon, comma and brackets around a field. */
        const val FIELD_FRAME = 4
    }
}

private fun npub(hex: String): String? = if (hex.length == 64 && Hex.isHexKey(hex)) NPub.create(hex.lowercase()) else null
