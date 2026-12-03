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
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.intOrNull
import kotlinx.serialization.json.longOrNull
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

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
    /** The engine stopped at [EventGroupings.MAX_FETCHED] groups, so [total] is a floor. */
    val totalAtLeast: Boolean = false,
)

/**
 * `events_count`'s `group_by`, through the store's grouping seam. A grouping walks every event in scope and
 * the engine holds one group per value, so each is refused unless its scope bounds both (docs/decisions/mcp.md).
 */
internal class EventGroupings(
    private val queries: StatsQueries,
    /** Where a grouping the caller stopped waiting for runs on to its end, holding its slots ([lingerOn]). */
    private val background: CoroutineScope = CoroutineScope(SupervisorJob() + Dispatchers.Default),
    private val lingerMax: Duration = EventsMcp.LINGER_MAX,
    private val timeLimit: Duration = TIME_LIMIT_SECONDS.seconds,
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
        if (kinds.size > MAX_KINDS) throw AgentQuery.Refused("group_by takes at most $MAX_KINDS kinds; this asks ${kinds.size}. Group one kind at a time.")
        if (by == GroupBy.AUTHOR || by == GroupBy.HASHTAG) {
            if (kinds.isEmpty()) throw AgentQuery.Refused("group_by ${by.arg} needs kinds named (kinds, or kind: in the query).")
            if (days > MAX_DAYS_PER_VALUE) throw AgentQuery.Refused("group_by ${by.arg} counts one group per ${by.arg} and takes at most $MAX_DAYS_PER_VALUE days; this window is $days.")
        }
        // Every author or tag value in scope is a group the engine holds, so these two need a scope that bounds the values, not only the walk.
        if (by == GroupBy.AUTHOR && listOf("t", "e", "a", "p").none { it in tags }) {
            throw AgentQuery.Refused("group_by author needs a #hashtag or a to: (a person, note or address) in the query, so the authors counted are a bounded set.")
        }
        if (by == GroupBy.HASHTAG && authors.isEmpty() && listOf("e", "a", "p").none { it in tags } && (days > HASHTAG_DAYS_UNSCOPED || kinds.size > 1)) {
            throw AgentQuery.Refused(
                "group_by hashtag needs a from: or a to: in the query, or else one kind and at most $HASHTAG_DAYS_UNSCOPED days " +
                    "(this asks ${kinds.size} kind(s) over $days days).",
            )
        }
        return StatsYql.Scope(kinds = kinds, since = since, until = until, authors = authors, tags = tags)
    }

    /** The groups over [scope], largest first (days in order), cut to [MAX_GROUPS], answered [within] its time limit at most. */
    suspend fun group(
        scope: StatsYql.Scope,
        by: GroupBy,
        within: Duration = timeLimit,
    ): Grouped {
        val pipeline =
            when (by) {
                GroupBy.KIND -> StatsYql.countsBy("kind")
                GroupBy.DAY -> StatsYql.countsBy(StatsYql.DAY)
                GroupBy.AUTHOR -> StatsYql.largestBy("pubkey", MAX_FETCHED, precision = NODE_GROUPS)
                GroupBy.HASHTAG -> StatsYql.largestBy(StatsYql.TAG, MAX_FETCHED, matching = HASHTAG_VALUES, precision = NODE_GROUPS)
            }
        val fetched = StatsYql.topGroups(answered(pipeline, scope, minOf(timeLimit, within)))
        val raw =
            fetched.mapNotNull { g ->
                val value = StatsYql.valueOf(g) ?: return@mapNotNull null
                val count = StatsYql.aggOf(g, "count()") ?: return@mapNotNull null
                val key =
                    when (by) {
                        GroupBy.KIND -> value
                        GroupBy.DAY -> StatsYql.isoDay(value)
                        GroupBy.AUTHOR -> value.takeIf { it.length == 64 }?.let { NPub.create(it) }
                        GroupBy.HASHTAG -> StatsYql.tagValue(value, 't')
                    } ?: return@mapNotNull null
                key to count
            }
        // Each stored spelling is its own group: an event tagged both Bitcoin and bitcoin is in both, so a sum would count it twice.
        val merged = raw.groupBy({ it.first }, { it.second }).map { (key, counts) -> CountedGroup(key, counts.sum()) }
        val ordered = if (by == GroupBy.DAY) merged.sortedBy { it.key } else merged.sortedWith(compareByDescending<CountedGroup> { it.count }.thenBy { it.key })
        val capped = (by == GroupBy.AUTHOR || by == GroupBy.HASHTAG) && fetched.size >= MAX_FETCHED
        return Grouped(by, ordered.take(MAX_GROUPS), merged.size, scope, totalAtLeast = capped)
    }

    /**
     * The grouping's root within [time]. Past it the caller is answered, but the engine is still grouping, so the
     * read runs on in [background], within [lingerMax], and the caller's slots wait for it.
     */
    private suspend fun answered(
        pipeline: String,
        scope: StatsYql.Scope,
        time: Duration,
    ): JsonObject {
        if (!time.isPositive()) throw StatsQueryFailed("vespa did not answer: the call had no time left")
        val asked = background.async { queries.group(pipeline, scope) }
        val root =
            try {
                withTimeoutOrNull(time) { asked.await() }
            } catch (e: CancellationException) {
                if (asked.isActive) lingerOn(runOn(asked))
                throw e
            }
        return root ?: run {
            lingerOn(runOn(asked))
            throw StatsQueryFailed("vespa did not answer within ${time.inWholeSeconds}s")
        }
    }

    private fun runOn(asked: Job): Job =
        background.launch {
            withTimeoutOrNull(lingerMax) { asked.join() }
            asked.cancel()
        }

    /** A failure an agent can read: the store's own words stay in the relay log. */
    fun failure(e: Exception): String =
        if (e is StatsQueryFailed && "did not answer" in (e.message ?: "")) {
            "the grouping did not finish in the time the call had (at most $TIME_LIMIT_SECONDS s); narrow the window or the kinds and try again."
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

        /** The most groups an author or hashtag grouping asks the engine for: its answer is bounded there, before anything parses it. */
        const val MAX_FETCHED = 2_000

        /** The groups each content node returns toward [MAX_FETCHED]; the engine's own default, about twice it, miscounted kept groups. */
        private const val NODE_GROUPS = MAX_FETCHED * 5

        /** Kinds a grouping may name: each is a walk of its own events. */
        const val MAX_KINDS = 3

        /** A hashtag grouping with no from:/to: scope takes one kind over at most this many days. */
        const val HASHTAG_DAYS_UNSCOPED = 7L

        /** The tag index's hashtag values, `t:<tag>`: the index also holds every p, e and a reference, which a hashtag grouping must not walk. */
        private const val HASHTAG_VALUES = "t:.*"
        const val TIME_LIMIT_SECONDS = 20L
        private const val DAY_SECONDS = 86_400L
    }
}
