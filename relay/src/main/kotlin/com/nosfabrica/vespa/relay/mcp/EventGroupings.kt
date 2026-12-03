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

import com.nosfabrica.vespa.relay.maintenance.StatsQueries
import com.nosfabrica.vespa.relay.maintenance.StatsQueryFailed
import com.nosfabrica.vespa.relay.maintenance.StatsYql
import com.vitorpamplona.quartz.nip19Bech32.entities.NPub
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.intOrNull
import kotlinx.serialization.json.longOrNull

/** What `events_count` may group by. */
internal enum class GroupBy(
    val arg: String,
) {
    KIND("kind"),
    DAY("day"),
    AUTHOR("author"),
    HASHTAG("hashtag"),
    ;

    companion object {
        fun of(arg: String): GroupBy? = entries.firstOrNull { it.arg == arg }
    }
}

/** One group of a grouped count, keyed as an agent reads it (a kind, a UTC day, an npub, a hashtag). */
internal class CountedGroup(
    val key: String,
    val count: Long,
)

/** The groups the store returned, the [shown] cut of them, and the scope they were counted over. */
internal class Grouped(
    val by: GroupBy,
    val shown: List<CountedGroup>,
    val total: Int,
    val scope: StatsYql.Scope,
)

/**
 * `events_count`'s `group_by`, through the store's grouping seam. A grouping walks every event in scope and
 * the engine holds one group per value, so each is refused unless its scope bounds both (docs/decisions/mcp.md).
 */
internal class EventGroupings(
    private val queries: StatsQueries,
    private val nowSeconds: () -> Long = { System.currentTimeMillis() / 1000 },
) {
    /** The scope [query]'s first filter reads as a grouping, or [AgentQuery.Refused] saying which guard it fails. */
    fun scope(
        query: AgentQuery,
        by: GroupBy,
    ): StatsYql.Scope {
        if (query.words.isNotEmpty()) {
            throw AgentQuery.Refused(
                "group_by counts by the filter's fields and cannot read words, so '${query.words.joinToString(" ").take(80)}' would be ignored. " +
                    "Drop the words (a #hashtag, from:, to: and kind: are filter fields and work), or count without group_by.",
            )
        }
        val filter = query.filters.first()
        val kinds = filter.ints("kinds")
        val authors = filter.strings("authors")
        val tags = filter.keys.filter { it.length == 2 && it[0] == '#' }.associate { it.substring(1) to filter.strings(it) }
        val since = filter.long("since") ?: throw AgentQuery.Refused("group_by needs a window: give since (and until, which defaults to now), at most $MAX_DAYS days apart.")
        val until = minOf(filter.long("until") ?: Long.MAX_VALUE, nowSeconds())
        if (until < since) throw AgentQuery.Refused("group_by's window is empty: since is after until (or after now).")
        val days = (until - since + DAY_SECONDS) / DAY_SECONDS
        if (days > MAX_DAYS) throw AgentQuery.Refused("group_by's window is $days days; at most $MAX_DAYS. Narrow since and until.")
        if (kinds.isEmpty() && authors.isEmpty() && listOf("e", "a", "p").none { it in tags }) {
            throw AgentQuery.Refused("group_by needs kinds named (kinds, or kind: in the query), or a from:/to: scope, so the store walks a bounded set.")
        }
        if (by == GroupBy.AUTHOR || by == GroupBy.HASHTAG) {
            if (kinds.isEmpty()) throw AgentQuery.Refused("group_by ${by.arg} needs kinds named (kinds, or kind: in the query).")
            if (days > MAX_DAYS_PER_VALUE) throw AgentQuery.Refused("group_by ${by.arg} counts one group per ${by.arg} and takes at most $MAX_DAYS_PER_VALUE days; this window is $days.")
        }
        return StatsYql.Scope(kinds = kinds, since = since, until = until, authors = authors, tags = tags)
    }

    /** The groups over [scope], largest first (days in order), cut to [MAX_GROUPS]; the engine is never asked to sort. */
    suspend fun group(
        scope: StatsYql.Scope,
        by: GroupBy,
    ): Grouped {
        val pipeline =
            when (by) {
                GroupBy.KIND -> StatsYql.countsBy("kind")
                GroupBy.DAY -> StatsYql.countsBy(StatsYql.DAY)
                GroupBy.AUTHOR -> StatsYql.countsBy("pubkey")
                GroupBy.HASHTAG -> StatsYql.countsBy(StatsYql.TAG)
            }
        val raw =
            StatsYql.topGroups(queries.group(pipeline, scope)).mapNotNull { g ->
                val value = StatsYql.valueOf(g) ?: return@mapNotNull null
                val count = StatsYql.aggOf(g, "count()") ?: return@mapNotNull null
                val key =
                    when (by) {
                        GroupBy.KIND -> value
                        GroupBy.DAY -> StatsYql.isoDay(value)
                        GroupBy.AUTHOR -> value.takeIf { it.length == 64 }?.let { NPub.create(it) }
                        GroupBy.HASHTAG -> StatsYql.tagValue(value, 't')?.lowercase()
                    } ?: return@mapNotNull null
                key to count
            }
        val merged = raw.groupBy({ it.first }, { it.second }).map { (key, counts) -> CountedGroup(key, counts.sum()) }
        val ordered = if (by == GroupBy.DAY) merged.sortedBy { it.key } else merged.sortedWith(compareByDescending<CountedGroup> { it.count }.thenBy { it.key })
        return Grouped(by, ordered.take(MAX_GROUPS), merged.size, scope)
    }

    /** A failure an agent can read: the store's own words stay in the relay log. */
    fun failure(e: Exception): String =
        if (e is StatsQueryFailed && "did not answer" in (e.message ?: "")) {
            "the grouping did not finish within $TIME_LIMIT_SECONDS s; narrow the window or the kinds and try again."
        } else {
            "the grouping failed on the store's side; try again, or count without group_by."
        }

    private fun JsonObject.ints(key: String): List<Int> = (this[key] as? JsonArray)?.mapNotNull { (it as? JsonPrimitive)?.intOrNull }.orEmpty()

    private fun JsonObject.strings(key: String): List<String> = (this[key] as? JsonArray)?.mapNotNull { (it as? JsonPrimitive)?.content }.orEmpty()

    private fun JsonObject.long(key: String): Long? = (this[key] as? JsonPrimitive)?.longOrNull

    companion object {
        const val MAX_DAYS = 90L
        const val MAX_DAYS_PER_VALUE = 31L
        const val MAX_GROUPS = 100
        const val TIME_LIMIT_SECONDS = 20L
        private const val DAY_SECONDS = 86_400L
    }
}
