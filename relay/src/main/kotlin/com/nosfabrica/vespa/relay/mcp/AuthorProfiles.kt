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
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonArray
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

/** The profiles behind an answer's authors, read through [reads] with no lens; the names lately found are kept ([AuthorNames]). */
internal class AuthorProfiles(
    private val reads: SessionReads,
    /** The most profile JSON one name read takes before it stops, as every other read through [reads] is bounded. */
    private val readBytes: Long,
) {
    private val known = AuthorNames()

    /** Display names for the authors of the first rows and the summary's top authors, in one extra kind-0 read. */
    suspend fun namesFor(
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
                val held = known.of(pubkey) ?: return@filter true
                held.name?.let { names[pubkey] = it }
                false
            }
        val (profiles, end) = profilesOf(unknown, minOf(NAMES_DEADLINE, within))
        for (pubkey in unknown) {
            val profile = profiles[pubkey]
            val name = profile?.let { EventRows.nameOf(it) }
            name?.let { names[pubkey] = it }
            // One not found by a read cut short may still have a name.
            if (profile != null || end == ReadEnd.Answered) known.keep(pubkey, name)
        }
        return names
    }

    /** The newest profile of each of [pubkeys] held here, whoever ranks them, and how the read ended. */
    suspend fun profilesOf(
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
        // Bounded by bytes, not only by frame count: a handful of authors each with a megabytes-long kind-0
        // would otherwise be held whole here, on a process whose heap is a fraction of the serving relay's.
        val end =
            reads.req(listOf(ask), pubkeys.size + ROOM_SLACK, within, readBytes) { json ->
                val p = Event.fromJsonOrNull(json) ?: return@req
                if ((newest[p.pubKey]?.createdAt ?: -1) < p.createdAt) newest[p.pubKey] = p
            }
        return newest to end
    }

    private companion object {
        /** Authors whose names one extra kind-0 read looks up: those of the first rows, and the summary's top authors. */
        const val NAMED_ROWS = 100
        val NAMES_DEADLINE = 10.seconds
    }
}
