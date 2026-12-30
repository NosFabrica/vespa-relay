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

import com.vitorpamplona.quartz.nip01Core.core.Address
import com.vitorpamplona.quartz.nip01Core.core.Event
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonObjectBuilder
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds
import kotlin.time.TimeSource

/** What an answer's rows are read with: their authors' display names by pubkey, and their lists' headers by address or id. */
internal class Behind(
    val names: Map<String, String>,
    val headers: Map<String, ListHeader> = emptyMap(),
)

/**
 * The profiles behind an answer's authors and the headers behind its list items, read through [reads] with no lens; the
 * names lately found are kept ([AuthorNames]).
 */
internal class AuthorProfiles(
    private val reads: SessionReads,
    /** The most event JSON one such read takes before it stops, as every other read through [reads] is bounded. */
    private val readBytes: Long,
    /** The most records the relay may send beside a header asked for. */
    private val expansionPerRead: Int,
) {
    private val known = AuthorNames()

    /** Display names for the authors of the first rows and the summary's top authors, and the headers [parents] name, in one extra read. */
    suspend fun behind(
        headAuthors: List<String>,
        profileNames: Map<String, String>,
        events: List<Seen>,
        parents: List<String>,
        within: Duration,
    ): Behind {
        val names = HashMap(profileNames)
        val wanted = (headAuthors.take(NAMED_ROWS) + EventRows.topAuthors(events).map { it.first }).distinct().filter { it !in names }
        if ((wanted.isEmpty() && parents.isEmpty()) || !within.isPositive()) return Behind(names)
        val unknown =
            wanted.filter { pubkey ->
                val held = known.of(pubkey) ?: return@filter true
                held.name?.let { names[pubkey] = it }
                false
            }
        val profiles = HashMap<String, Event>()
        val headers = HashMap<String, Event>()
        val due = TimeSource.Monotonic.markNow() + minOf(NAMES_DEADLINE, within)
        val people = listOfNotNull(profilesAsk(unknown))
        val lists = headerAsks(parents)
        var end = newest(people + lists, unknown.toSet(), parents.toSet(), -due.elapsedNow(), profiles, headers)
        // A read refused for its headers (a small MAX_FILTERS) must not cost the names, which one filter reads.
        if (end is ReadEnd.Closed && lists.isNotEmpty() && profiles.isEmpty()) end = newest(people, unknown.toSet(), emptySet(), -due.elapsedNow(), profiles, headers)
        for (pubkey in unknown) {
            val profile = profiles[pubkey]
            val name = profile?.let { EventRows.nameOf(it) }
            name?.let { names[pubkey] = it }
            // One not found by a read cut short may still have a name.
            if (profile != null || end == ReadEnd.Answered) known.keep(pubkey, name)
        }
        return Behind(names, headers.mapValues { ListHeader.of(it.value) })
    }

    /** The newest profile of each of [pubkeys] held here, whoever ranks them, and how the read ended. */
    suspend fun profilesOf(
        pubkeys: List<String>,
        within: Duration,
    ): Pair<Map<String, Event>, ReadEnd> {
        val profiles = HashMap<String, Event>()
        val end = newest(listOfNotNull(profilesAsk(pubkeys)), pubkeys.toSet(), emptySet(), within, profiles, HashMap())
        return profiles to end
    }

    /** Runs [asks], keeping the newest profile of each of [people] and the newest event at each of [pointers], whoever ranks them. */
    private suspend fun newest(
        asks: List<JsonObject>,
        people: Set<String>,
        pointers: Set<String>,
        within: Duration,
        profiles: MutableMap<String, Event>,
        pointed: MutableMap<String, Event>,
    ): ReadEnd {
        if (asks.isEmpty()) return ReadEnd.Answered

        fun MutableMap<String, Event>.keep(
            key: String,
            event: Event,
        ) {
            if ((this[key]?.createdAt ?: -1) < event.createdAt) this[key] = event
        }
        // Bounded by bytes, not only by frame count: a handful of authors each with a megabytes-long kind-0
        // would otherwise be held whole here, on a process whose heap is a fraction of the serving relay's.
        val room = people.size + ROOM_SLACK + if (pointers.isEmpty()) 0 else pointers.size + expansionPerRead
        return reads.req(asks, room, within, readBytes) { json ->
            val event = Event.fromJsonOrNull(json) ?: return@req
            if (event.kind == 0 && event.pubKey in people) profiles.keep(event.pubKey, event)
            listOfNotNull(event.id, EventRows.addressOf(event)).filter { it in pointers }.forEach { pointed.keep(it, event) }
        }
    }

    private fun profilesAsk(pubkeys: List<String>): JsonObject? =
        ask(pubkeys.size) {
            put("kinds", JsonArray(listOf(JsonPrimitive(0))))
            put("authors", texts(pubkeys))
        }

    /** The filters that read [parents]: one for the ids, and one for each author's headers of a kind, up to [HEADER_ASKS]. */
    private fun headerAsks(parents: List<String>): List<JsonObject> {
        val addresses = parents.distinct().mapNotNull { Address.parse(it) }
        val ids = parents.distinct().filter { it.length == HEX_CHARS }
        return listOfNotNull(ask(ids.size) { put("ids", texts(ids)) }) +
            addresses.groupBy { it.kind to it.pubKeyHex }.entries.take(HEADER_ASKS).mapNotNull { (of, at) ->
                ask(at.size) {
                    put("kinds", JsonArray(listOf(JsonPrimitive(of.first))))
                    put("authors", texts(listOf(of.second)))
                    put("#d", texts(at.map { it.dTag }))
                }
            }
    }

    /** [asked] for [most] events with no lens, or null for none. */
    private fun ask(
        most: Int,
        asked: JsonObjectBuilder.() -> Unit,
    ): JsonObject? {
        if (most == 0) return null
        return buildJsonObject {
            asked()
            put("search", "include:spam")
            put("limit", most)
        }
    }

    private fun texts(values: List<String>) = JsonArray(values.map { JsonPrimitive(it) })

    private companion object {
        /** Authors whose names one extra kind-0 read looks up: those of the first rows, and the summary's top authors. */
        const val NAMED_ROWS = 100

        /** Well inside the relay's filters per REQ; an item whose header is past them shows all its tags. */
        const val HEADER_ASKS = 10
        const val HEX_CHARS = 64
        val NAMES_DEADLINE = 10.seconds
    }
}
