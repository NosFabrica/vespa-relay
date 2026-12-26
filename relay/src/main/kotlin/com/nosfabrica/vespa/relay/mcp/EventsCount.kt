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

import com.nosfabrica.vespa.relay.maintenance.StatsYql
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.addJsonObject
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import kotlinx.serialization.json.putJsonArray
import kotlin.time.Duration

/** `events_count`: how much a query matches, and its groups. */
internal fun eventsCount(mcp: RelayMcp): McpTool =
    McpTool(
        name = "events_count",
        title = "Count nostr events",
        description = countDescription(),
        input =
            ToolInput(
                mapOf(
                    "query" to ArgSchema.Text(QUERY_HELP),
                    "kinds" to kindsArg("Only these event kinds."),
                    "group_by" to
                        ArgSchema.Text(
                            "Also break the count down: kind, day (UTC), author or hashtag. Needs since (and at most a ${EventGroupings.MAX_DAYS}-day window), at most " +
                                "${EventGroupings.MAX_KINDS} kinds, and kinds or a from:/to: scope; author and hashtag need kinds and at most ${EventGroupings.MAX_DAYS_PER_VALUE} days; " +
                                "author also needs a #hashtag or to:, hashtag a from:/to: or else one kind and at most ${EventGroupings.HASHTAG_DAYS_UNSCOPED} days.",
                            GroupBy.entries.map { it.arg },
                        ),
                    "since" to ArgSchema.Text("Only events written since ${TimeBounds.FORMS}."),
                    "until" to ArgSchema.Text("Only events written until ${TimeBounds.FORMS}, a day whole."),
                ),
                required = listOf("query"),
            ),
        output = ToolOutputs.count,
    ) { args, ctx -> mcp.count(args, ctx) }

private fun countDescription(): String =
    "Counts the nostr events a search matches (NIP-45 COUNT), through the same web of trust as events_search, so the total is what that search could " +
        "return. group_by breaks it down by kind, UTC day, author or hashtag (as spelled, case apart): the groups count every stored event in the filter's scope, unranked (the trust " +
        "lens does not apply to them, and neither do words, so a grouped query has none), largest first, at most ${EventGroupings.MAX_GROUPS}. A grouping " +
        "walks every event in scope, so it needs since and a window of at most ${EventGroupings.MAX_DAYS} days, at most ${EventGroupings.MAX_KINDS} kinds, " +
        "plus kinds or a from:/to: scope; author and hashtag groupings need kinds and at most ${EventGroupings.MAX_DAYS_PER_VALUE} days, an author grouping a " +
        "#hashtag or to: in the query, and a hashtag grouping a from:/to:, or else one kind over at most ${EventGroupings.HASHTAG_DAYS_UNSCOPED} days; each has " +
        "${EventGroupings.TIME_LIMIT_SECONDS} s. It reads only."

private suspend fun RelayMcp.count(
    args: JsonObject,
    ctx: CallContext,
): ToolResult {
    val q =
        try {
            compile(args, ctx)
        } catch (e: AgentQuery.Refused) {
            return ToolResult.text(e.message!!, isError = true)
        } catch (e: AgentQuery.Empty) {
            return ToolResult.answer(nothingAsked(args, e) { put("total", 0) })
        }
    // Every guard before any read: a grouping refused must cost nothing.
    val plan =
        args.string("group_by")?.let { arg ->
            val by = GroupBy.of(arg) ?: return ToolResult.text("group_by is one of ${ToolInput.list(GroupBy.entries.map { it.arg })}.", isError = true)
            val grouper = groupings ?: return ToolResult.text("group_by is not available on this server; count without it.", isError = true)
            try {
                GroupingPlan(grouper, by, grouper.scope(q, by))
            } catch (e: AgentQuery.Refused) {
                return ToolResult.text(e.message!!, isError = true)
            }
        }
    // The count and the grouping are both reads of the whole scope, so they run at once, each within what is left of the call.
    val (counted, grouped) =
        coroutineScope {
            val grouping = plan?.let { p -> async { grouped(p, ctx.left()) } }
            val counted = reads.count(q.countFilters, ctx.left())
            if (counted.count == null) grouping?.cancel()
            counted to grouping?.takeIf { counted.count != null }?.await()
        }
    val total = counted.count ?: return ToolResult.text(refusal(counted.end), isError = true)
    val groups =
        grouped?.getOrElse { e ->
            return ToolResult.text("The total is $total, but ${plan!!.grouper.failure(e as Exception)}", isError = true)
        }
    val gap = if (total == 0) trustGap.note(q.lens, ctx.left()) else null
    val answer =
        buildJsonObject {
            put("query", q.text)
            put("ranked_through", q.lens.describe())
            put("total", total)
            if (counted.approximate) put("approximate", true)
            put("took_ms", ctx.took().inWholeMilliseconds)
            groups?.let { g ->
                put("group_by", g.by.arg)
                putJsonArray("groups") {
                    g.shown.forEach {
                        addJsonObject {
                            put("key", it.key)
                            put("count", it.count)
                        }
                    }
                }
                put("groups_total", g.total)
                if (g.totalAtLeast) put("groups_total_is_a_floor", true)
                put("grouped_over", scopeWords(g))
            }
            val notes = listOfNotNull(gap) + q.notes + counted.notices + listOfNotNull(groups?.let { multiFilterNote(q) })
            putNotes(notes)
            put("asked", JsonArray(q.countFilters))
        }
    return ToolResult.answer(answer)
}

/** [p]'s groups within [time], or the failure an agent is told of; logged by class only, never with what was asked. */
private suspend fun RelayMcp.grouped(
    p: GroupingPlan,
    time: Duration,
): Result<Grouped> =
    try {
        Result.success(p.grouper.group(p.scope, p.by, time))
    } catch (e: CancellationException) {
        throw e
    } catch (e: Exception) {
        log("mcp: a grouping by ${p.by.arg} failed (${e::class.simpleName})")
        Result.failure(e)
    }

/** A `group_by` that passed its guards: who groups, by what, over which scope. */
private class GroupingPlan(
    val grouper: EventGroupings,
    val by: GroupBy,
    val scope: StatsYql.Scope,
)

/** The scope a grouping counted, in words: what it covered and why it can disagree with the total. */
private fun scopeWords(g: Grouped): String {
    val s = g.scope
    val parts =
        listOfNotNull(
            s.kinds.takeIf { it.isNotEmpty() }?.let { "kinds ${it.joinToString(",")}" },
            s.authors.takeIf { it.isNotEmpty() }?.let { "${it.size} author(s)" },
            s.tags.takeIf { it.isNotEmpty() }?.let { t -> t.keys.joinToString(" and ") { "#$it" } },
            "${EventRows.iso(s.since ?: 0)} to ${EventRows.iso(s.until ?: 0)}",
        )
    return "every stored event with ${parts.joinToString(", ")}, unranked: the trust lens does not apply to groups, so they can add up to more than total." +
        (if (g.by == GroupBy.HASHTAG) " A hashtag is counted as each event spells it (#Bitcoin apart from #bitcoin), and an event that repeats one counts once per repeat." else "") +
        (if (g.total > g.shown.size) " ${if (g.totalAtLeast) "At least " else ""}${g.total} groups; the ${g.shown.size} largest are shown." else "")
}

/** A grouped union counts its first filter only; the total counts them all. */
private fun multiFilterNote(q: AgentQuery): String? = if (q.filters.size > 1) "The query asks ${q.filters.size} filters together (a #hashtag also asks labels and comments); the groups count the first only, the total counts all of them." else null
