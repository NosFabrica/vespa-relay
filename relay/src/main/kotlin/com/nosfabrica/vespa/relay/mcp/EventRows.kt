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
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip19Bech32.entities.NAddress
import com.vitorpamplona.quartz.nip19Bech32.entities.NEvent
import com.vitorpamplona.quartz.nip19Bech32.entities.NPub
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonObjectBuilder
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.addJsonObject
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import kotlinx.serialization.json.putJsonArray
import kotlinx.serialization.json.putJsonObject
import java.time.Instant

/** What a summary keeps of every event a read returned, however many there are: not its text. */
internal class Seen(
    val kind: Int,
    val pubKey: String,
    val createdAt: Long,
) {
    constructor(event: Event) : this(event.kind, event.pubKey, event.createdAt)
}

/** A stored event as an answer row: its pointers, its author, when, an excerpt, and the fields an agent joins on. */
internal object EventRows {
    /** How much of an event's text a compact row quotes. */
    const val EXCERPT_CHARS = 280

    /** The longest author name a row carries. */
    const val NAME_CHARS = 60

    /** The longest address a row carries; every field of a compact row is capped, so one event cannot take the answer. */
    const val ADDRESS_CHARS = 500
    private const val HASHTAGS_SHOWN = 10
    private const val HASHTAG_CHARS = 100
    private const val TITLE_CHARS = 200

    /**
     * One row. [full] adds the signed event as stored, so an agent can verify or re-publish it; [names] are
     * author display names by hex pubkey, [words] those searched, which the excerpt is quoted around, and [fields] what
     * its kind keeps in tags ([EventFields]).
     */
    fun row(
        event: Event,
        json: String,
        names: Map<String, String>,
        full: Boolean,
        words: List<String> = emptyList(),
        fields: RowFields? = null,
    ): JsonObject =
        buildJsonObject {
            put("id", event.id)
            put("nostr", pointer(event))
            put("kind", event.kind)
            put("author", NPub.create(event.pubKey))
            names[event.pubKey]?.let { put("author_name", it) }
            put("created_at", iso(event.createdAt))
            put("excerpt", excerpt(event, words))
            // Left out rather than cut: a cut address names another event. The pointer is how such an event is asked for.
            addressOf(event)?.takeIf { it.length <= ADDRESS_CHARS }?.let { put("address", it) }
            tag(event, "d")?.let { put("d", it.take(TITLE_CHARS)) }
            (tag(event, "title") ?: tag(event, "name"))?.let { put("title", cut(it, TITLE_CHARS)) }
            val hashtags =
                event.tags
                    .filter { it.size > 1 && it[0] == "t" }
                    .map { it[1] }
                    .distinct()
            if (hashtags.isNotEmpty()) putJsonArray("hashtags") { hashtags.take(HASHTAGS_SHOWN).forEach { add(JsonPrimitive(cut(it, HASHTAG_CHARS))) } }
            val refs = listOf("p", "e", "a").associateWith { letter -> event.tags.count { it.size > 1 && it[0] == letter } }.filterValues { it > 0 }
            if (refs.isNotEmpty()) putJsonObject("refs") { refs.forEach { (k, v) -> put(k, v) } }
            fields?.let { putFields(it) }
            if (full) put("event", Json.parseToJsonElement(json))
        }

    /** [row] with [fields] at its end, as [row] places them. */
    fun fielded(
        row: JsonObject,
        fields: RowFields,
    ): JsonObject =
        buildJsonObject {
            row.forEach { (k, v) -> put(k, v) }
            putFields(fields)
        }

    private fun JsonObjectBuilder.putFields(fields: RowFields) {
        if (fields.values.isNotEmpty()) put("fields", fields.values)
        if (fields.cut) put("fields_cut", true)
    }

    /** [row] with its author's display [name] placed after its author, as [row] places one. */
    fun named(
        row: JsonObject,
        name: String?,
    ): JsonObject {
        if (name == null || "author_name" in row) return row
        return JsonObject(
            buildMap {
                row.forEach { (k, v) ->
                    put(k, v)
                    if (k == "author") put("author_name", JsonPrimitive(name))
                }
            },
        )
    }

    /** What the events say together: how many of each kind, who wrote most of them, and the span they cover. */
    fun summary(
        events: List<Seen>,
        names: Map<String, String>,
    ): JsonObject =
        buildJsonObject {
            putJsonObject("by_kind") {
                events
                    .groupingBy { it.kind }
                    .eachCount()
                    .entries
                    .sortedByDescending { it.value }
                    .take(SUMMARY_KINDS)
                    .forEach { put(it.key.toString(), it.value) }
            }
            putJsonArray("top_authors") {
                topAuthors(events).forEach { (pubkey, n) ->
                    addJsonObject {
                        put("author", NPub.create(pubkey))
                        names[pubkey]?.let { put("author_name", it) }
                        put("events", n)
                    }
                }
            }
            if (events.isNotEmpty()) {
                put("oldest", iso(events.minOf { it.createdAt }))
                put("newest", iso(events.maxOf { it.createdAt }))
            }
        }

    /** The authors with the most events among [events], most first. */
    fun topAuthors(events: List<Seen>): List<Pair<String, Int>> =
        events
            .groupingBy { it.pubKey }
            .eachCount()
            .entries
            .sortedWith(compareByDescending<Map.Entry<String, Int>> { it.value }.thenBy { it.key })
            .take(SUMMARY_AUTHORS)
            .map { it.key to it.value }

    /** A profile's display name, else its name, cut to [NAME_CHARS]; null when its content names neither. */
    fun nameOf(profile: Event): String? {
        val meta = runCatching { Json.parseToJsonElement(profile.content) as? JsonObject }.getOrNull() ?: return null
        val picked =
            listOf("display_name", "name")
                .mapNotNull { (meta[it] as? JsonPrimitive)?.takeIf { p -> p.isString }?.content?.trim() }
                .firstOrNull { it.isNotEmpty() } ?: return null
        return cut(picked, NAME_CHARS)
    }

    /**
     * `nevent1…` for a regular event, `naddr1…` for a replaceable or addressable one: the pointer clients open. A `d`
     * tag past the 255 bytes an naddr holds gets the nevent of this version instead.
     */
    fun pointer(event: Event): String =
        if (replaceable(event.kind) && (tag(event, "d") ?: "").encodeToByteArray().size <= NADDR_D_BYTES) {
            NAddress.create(event.kind, event.pubKey, tag(event, "d") ?: "", emptyList<NormalizedRelayUrl>())
        } else {
            NEvent.create(event.id, event.pubKey, event.kind, emptyList<NormalizedRelayUrl>())
        }

    /** `kind:pubkey:d`, the address lists, reviews and `to:` use, for a replaceable or addressable event. */
    fun addressOf(event: Event): String? = if (replaceable(event.kind)) "${event.kind}:${event.pubKey}:${tag(event, "d") ?: ""}" else null

    /** UTC, to the second. */
    fun iso(seconds: Long): String = runCatching { Instant.ofEpochSecond(seconds).toString() }.getOrDefault(seconds.toString())

    fun replaceable(kind: Int) = kind == 0 || kind == 3 || kind in 10_000..19_999 || kind in 30_000..39_999

    private fun excerpt(
        event: Event,
        words: List<String>,
    ): String {
        val tagged = listOf("title", "name", "summary", "description", "alt").firstNotNullOfOrNull { k -> tag(event, k)?.takeIf { it.isNotBlank() } }
        val text = (event.content.trim().takeIf { it.isNotEmpty() && event.kind != 0 } ?: profileText(event) ?: tagged ?: "").replace(WHITESPACE, " ").trim()
        return Excerpts.around(text, words, EXCERPT_CHARS)
    }

    /** A profile's name and about, rather than its JSON. */
    private fun profileText(event: Event): String? {
        if (event.kind != 0) return null
        val meta = runCatching { Json.parseToJsonElement(event.content) as? JsonObject }.getOrNull() ?: return null
        return listOf("display_name", "name", "about")
            .mapNotNull {
                (meta[it] as? JsonPrimitive)
                    ?.takeIf { p -> p.isString }
                    ?.content
                    ?.trim()
                    ?.takeIf { s -> s.isNotEmpty() }
            }.distinct()
            .joinToString(" — ")
            .takeIf { it.isNotEmpty() }
    }

    private fun tag(
        event: Event,
        name: String,
    ): String? = event.tags.firstOrNull { it.size > 1 && it[0] == name }?.get(1)

    fun cut(
        s: String,
        max: Int,
    ): String = if (s.codePointCount(0, s.length) <= max) s else s.substring(0, s.offsetByCodePoints(0, max - 1)) + "…"

    /** A TLV entry's most: one length byte. */
    private const val NADDR_D_BYTES = 255
    private const val SUMMARY_KINDS = 20
    private const val SUMMARY_AUTHORS = 10
    private val WHITESPACE = Regex("\\s+")
}
