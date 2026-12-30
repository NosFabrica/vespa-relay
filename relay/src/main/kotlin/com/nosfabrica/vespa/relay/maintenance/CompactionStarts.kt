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
package com.nosfabrica.vespa.relay.maintenance

import com.nosfabrica.vespa.relay.util.writeDurably
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.long
import kotlinx.serialization.json.put
import kotlinx.serialization.json.putJsonObject
import java.io.File

/** Where the highest used slot of one type on one node stood at [atMillis], the last time it was seen there. */
internal data class SlotStart(
    val atMillis: Long,
    val highest: Long,
    val limit: Long,
)

/**
 * Where each node's compaction started, by node and type, kept in [file] from one `status` to the next: a node's pace is
 * too uneven to tell the time left from a few seconds of it. Losing the file costs only the average so far.
 */
internal class CompactionStarts(
    private val file: File,
) {
    /** The starts as of [report]. One moves up to now until its node vacates something, so waiting to begin is not averaged in. */
    fun advance(
        report: SlotReport,
        nowMillis: Long,
    ): Map<String, SlotStart> {
        val before = read()
        val now =
            before +
                report.nodes.flatMap { node ->
                    node.slots.map { s ->
                        val key = key(node.name, s.type)
                        val start = before[key]?.takeIf { it.limit == s.limit && it.highest > s.highest && it.atMillis <= nowMillis }
                        key to (start ?: SlotStart(nowMillis, s.highest, s.limit))
                    }
                }
        if (now != before) runCatching { writeDurably(file, json(now)) }.onFailure { System.err.println("compaction: $file cannot be written, so the time left stays a rough one: ${it.message}") }
        return now
    }

    /** What is kept is of a compaction that ended, or was stopped. */
    fun forget() {
        file.delete()
    }

    private fun json(starts: Map<String, SlotStart>): String =
        buildJsonObject {
            for ((key, start) in starts) {
                putJsonObject(key) {
                    put(AT, start.atMillis)
                    put(HIGHEST, start.highest)
                    put(LIMIT, start.limit)
                }
            }
        }.toString()

    private fun read(): Map<String, SlotStart> =
        runCatching {
            Json.parseToJsonElement(file.readText()).jsonObject.mapValues { (_, value) ->
                fun number(key: String) =
                    value.jsonObject
                        .getValue(key)
                        .jsonPrimitive.long
                SlotStart(number(AT), number(HIGHEST), number(LIMIT))
            }
        }.getOrDefault(emptyMap())

    companion object {
        private const val AT = "atMillis"
        private const val HIGHEST = "highest"
        private const val LIMIT = "limit"

        fun key(
            node: String,
            type: String,
        ) = "$node $type"
    }
}
