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

import com.nosfabrica.vespa.eventstore.EngineReads
import com.nosfabrica.vespa.relay.util.canonicalRelay
import com.nosfabrica.vespa.relay.web.StatsSnapshot
import com.vitorpamplona.quartz.kinds.KindNames
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.launch
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.add
import kotlinx.serialization.json.buildJsonArray
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.intOrNull
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.put
import kotlinx.serialization.json.putJsonArray
import kotlinx.serialization.json.putJsonObject
import java.time.Instant
import java.time.YearMonth

/**
 * The corpus statistics document at `GET /stats.json` and the job that recomputes it. [compute]
 * returns the whole document, which `StatsSnapshot` serves; every section carries its own status.
 * Every number describes this relay's store, not the network, and the queries go to the engine with no lens.
 */
internal class StatsRollup(
    private val vespa: StatsQueries,
    private val relayUrl: String,
    /** Wall clock in epoch seconds; injected so the window bounds are assertable. */
    private val nowSeconds: () -> Long = { System.currentTimeMillis() / 1000 },
    private val windowDays: Int = DEFAULT_WINDOW_DAYS,
    private val weekWindowWeeks: Int = DEFAULT_WEEK_WINDOW_WEEKS,
    /** The first month the monthly series covers: an anchor, not a length. */
    private val monthSeriesStart: YearMonth = DEFAULT_MONTH_SERIES_START,
    private val hourWindowDays: Int = DEFAULT_HOUR_WINDOW_DAYS,
    private val topRelays: Int = DEFAULT_TOP_RELAYS,
    private val kindSeries: Int = DEFAULT_KIND_SERIES,
) {
    /**
     * Compute the document. Never throws: a section that fails says so in the document.
     * [everySeconds] is published.
     */
    suspend fun compute(everySeconds: Long = 0): JsonObject {
        val startedMs = System.currentTimeMillis()
        val sections = LinkedHashMap<String, JsonObject>()
        // Kinds first: the per-kind series follows its histogram.
        val kinds = kindsSection()
        sections["corpus"] = corpusSection()
        sections["trust"] = trustSection()
        sections["kinds"] = kinds
        sections["authors"] = authorsSection()
        sections["activity"] = activitySection()
        sections["kindActivity"] = kindActivitySection(topKindNumbers(kinds))
        sections["zaps"] = zapsSection()
        sections["relayDistribution"] = relaysSection()
        return buildJsonObject {
            put("schema", SCHEMA_VERSION)
            put("title", "Relay stats")
            put("relay", relayUrl)
            // When the pass started; the honest timestamps are per section.
            put("generatedAt", Instant.ofEpochMilli(startedMs).toString())
            put(
                "scope",
                "This relay's own store — the events it has mirrored and serves. NOT the Nostr network: " +
                    "a total below a network-wide dashboard's is this mirror's coverage, not a fault.",
            )
            put("countedAs", "anonymous")
            put("counted", "Counted anonymously against the whole store.")
            put("timezone", "UTC")
            putJsonObject("tiers") {
                putJsonObject(TIER) {
                    put("generatedAt", Instant.ofEpochMilli(startedMs).toString())
                    put("tookMs", System.currentTimeMillis() - startedMs)
                    if (everySeconds > 0) put("everySeconds", everySeconds)
                    putJsonArray("sections") { sections.keys.forEach { add(it) } }
                }
            }
            sections.forEach { (member, value) -> put(member, value) }
        }
    }

    /** The kinds to draw a per-kind series for: the largest few from the histogram. Empty when it failed. */
    private fun topKindNumbers(kinds: JsonObject): List<Int> =
        (kinds["data"] as? JsonObject)
            ?.get("all")
            ?.let { it as? JsonArray }
            ?.mapNotNull { entry -> (entry as? JsonObject)?.get("kind")?.jsonPrimitive?.intOrNull }
            ?.take(kindSeries)
            .orEmpty()

    // ---- sections -----------------------------------------------------------

    /**
     * The headline totals. `pubkeys` lives in [authorsSection]; `kinds` is the histogram's own
     * `kinds.total`. No newest event: a pass hours old cannot say how fresh the store is, so the
     * page asks the relay itself over its websocket.
     */
    private suspend fun corpusSection(): JsonObject =
        section { attempts ->
            val now = nowSeconds()
            val events = attempt(attempts, "events") { StatsYql.singleCount(vespa.group(StatsYql.TOTAL)) }
            // Clock skew and spam, counted because it is why every freshness number is bounded.
            val future = attempt(attempts, "futureDated") { StatsYql.singleCount(vespa.group(StatsYql.TOTAL, StatsYql.after(now))) }
            buildJsonObject {
                events?.let { put("events", it) }
                future?.let { put("futureDated", it) }
                put("asOf", now)
            }
        }

    /**
     * How many distinct pubkeys the store holds events from. Its own section because `group(pubkey)`
     * over the corpus materialises every pubkey.
     */
    private suspend fun authorsSection(): JsonObject =
        section(
            note =
                "Every pubkey this relay holds an event from — the store's distinct authors. NOT the same " +
                    "population as `trust.scoredPubkeys`; see that section's note.",
        ) { attempts ->
            val pubkeys = attempt(attempts, "pubkeys") { StatsYql.singleCount(vespa.group(StatsYql.distinct("pubkey"))) }
            buildJsonObject { pubkeys?.let { put("pubkeys", it) } }
        }

    /**
     * The trust view's own health. The four counts are a chain (observers name providers, providers
     * publish scores, scores project onto pubkeys), so reading them together localises a break.
     */
    private suspend fun trustSection(): JsonObject =
        section(
            note =
                "`scoredPubkeys` and `authors.pubkeys` are INDEPENDENT populations, not a ratio: the web of " +
                    "trust scores people whose events this relay may not hold, and holds events from people nobody " +
                    "has scored. Compare their magnitudes, not their quotient.",
        ) { attempts ->
            val scored = attempt(attempts, "scoredPubkeys") { StatsYql.scoredPubkeys(vespa.group(StatsYql.KEY_LENGTHS, source = EngineReads.Source.REPUTATION)) }
            val observers = attempt(attempts, "observers") { StatsYql.singleCount(vespa.group(StatsYql.distinct("pubkey"), StatsYql.ofKind(KIND_OBSERVER))) }
            val providers = attempt(attempts, "providers") { StatsYql.singleCount(vespa.group(StatsYql.distinct("pubkey"), StatsYql.ofKind(KIND_SCORE))) }
            val scores = attempt(attempts, "scores") { StatsYql.singleCount(vespa.group(StatsYql.TOTAL, StatsYql.ofKind(KIND_SCORE))) }
            buildJsonObject {
                scored?.let { put("scoredPubkeys", it) }
                observers?.let { put("observers", it) }
                providers?.let { put("providers", it) }
                scores?.let { put("scores", it) }
            }
        }

    /** What a kind is called, from Quartz's protocol-wide registry, since this table enumerates the store. */
    private fun kindName(kind: Int): String? = KindNames.nameFor(kind)

    /**
     * The per-kind table: documents and the span of `created_at`, every kind, sorted by volume.
     * No author count: per kind, a distinct count partitions the whole corpus into pubkey sets.
     * Every kind rather than a top-N, because a truncation would hide the long tail.
     */
    private suspend fun kindsSection(): JsonObject =
        section { attempts ->
            val counts =
                attempt(attempts, "events") { longsByGroup(StatsYql.countsBy("kind")) }
                    ?: return@section buildJsonObject { }
            // Bounded to now, or the most optimistically dated spam in a kind is its "newest". The
            // bound is published: the page reads `lastSeen` as an age from it, and on a large store
            // the histogram before it takes long enough that the section's start is the wrong anchor.
            val asOf = nowSeconds()
            val spans = attempt(attempts, "span") { spansByGroup(StatsYql.spanBy("kind"), StatsYql.upTo(asOf)) }
            buildJsonObject {
                put("total", counts.size)
                put("asOf", asOf)
                putJsonArray("all") {
                    counts.entries
                        .sortedWith(compareByDescending<Map.Entry<String, Long>> { it.value }.thenBy { it.key.toIntOrNull() ?: 0 })
                        .forEach { (kind, events) ->
                            add(
                                buildJsonObject {
                                    val n = kind.toIntOrNull() ?: -1
                                    put("kind", n)
                                    kindName(n)?.let { put("name", it) }
                                    put("events", events)
                                    spans?.get(kind)?.let { (first, last) ->
                                        put("firstSeen", first)
                                        put("lastSeen", last)
                                    }
                                },
                            )
                        }
                }
            }
        }

    /**
     * Events and distinct authors per UTC day, week and month, plus the hour-of-day shape. Three
     * granularities because distinct authors do not sum from a finer bucket. The monthly series is
     * anchored to a date, filled to its whole span, and asked a year at a time.
     */
    private suspend fun activitySection(): JsonObject =
        section { attempts ->
            val now = nowSeconds()
            val hourWindow = StatsYql.window(now - hourWindowDays * DAY_SECONDS, now)
            // Trailing windows on bucket boundaries: one query each and nothing to fill.
            val days = series(attempts, "days", StatsYql.DAY, StatsYql::isoDay, listOf(Slice(StatsYql.daysEndingAt(now, windowDays), now)))
            val weeks =
                series(attempts, "weeks", StatsYql.WEEK, StatsYql::isoWeekStart, listOf(Slice(StatsYql.weeksEndingAt(now, weekWindowWeeks), now)))
            // One slice per calendar year, on exact month boundaries.
            val monthSlices = StatsYql.monthSlicesFrom(monthSeriesStart, now)
            val months =
                series(
                    attempts,
                    "months",
                    StatsYql.MONTH,
                    StatsYql::isoMonth,
                    monthSlices.map { Slice(it.since, it.until, key = it.year.toString(), fill = it.months) },
                )
            val hours = attempt(attempts, "hours") { longsByGroup(StatsYql.countsBy(StatsYql.HOUR), hourWindow) }
            buildJsonObject {
                put("windowDays", windowDays)
                put("windowWeeks", weekWindowWeeks)
                // Derived from the slices, so the months covered and the bars cannot disagree.
                put("windowMonths", monthSlices.sumOf { it.months.size })
                put("monthsSince", monthSeriesStart.toString())
                put("hourWindowDays", hourWindowDays)
                days?.let { put("days", it) }
                weeks?.let { put("weeks", it) }
                months?.let { put("months", it) }
                hours?.let { byHour ->
                    putJsonArray("hours") {
                        (0..23).forEach { hour ->
                            add(
                                buildJsonObject {
                                    put("hour", hour)
                                    put("events", byHour[hour.toString()] ?: 0L)
                                },
                            )
                        }
                    }
                }
            }
        }

    /**
     * The relay urls this store's NIP-65 lists name, and how many lists name each. `lists`, not
     * `users`: kind 10002 is replaceable, but that equality is the store's, not this query's.
     */
    private suspend fun relaysSection(): JsonObject =
        section(
            note =
                "How many stored NIP-65 lists name each relay. NOT split by read/write: that marker is an `r` tag's " +
                    "THIRD element and tag_index holds only `<letter>:<value>`, so it is not queryable — it needs a " +
                    "walk over kind $KIND_RELAY_LIST.",
        ) { attempts ->
            val pairs =
                attempt(attempts, "relays") { longsByGroup(StatsYql.countsBy(StatsYql.TAG), StatsYql.ofKind(KIND_RELAY_LIST)) }
                    ?: return@section buildJsonObject { }
            // Summed per canonical url: the grouping returns one row per distinct string, and a
            // trailing slash makes two strings for one relay.
            val relays =
                pairs
                    .mapNotNull { (pair, count) -> StatsYql.tagValue(pair, 'r')?.let { canonicalRelay(it) to count } }
                    .groupingBy { it.first }
                    .fold(0L) { sum, (_, count) -> sum + count }
            buildJsonObject {
                put("total", relays.size)
                put("shown", minOf(relays.size, topRelays))
                putJsonArray("top") {
                    relays.entries
                        .sortedWith(compareByDescending<Map.Entry<String, Long>> { it.value }.thenBy { it.key })
                        .take(topRelays)
                        .forEach { (url, lists) ->
                            add(
                                buildJsonObject {
                                    put("relay", url)
                                    put("lists", lists)
                                },
                            )
                        }
                }
            }
        }

    /**
     * Zap receipts: how many, from how many wallets, and their shape over time. No sats: the amount
     * is in tags `tag_index` cannot address. `wallets` is the receipt's author, the LNURL service.
     */
    private suspend fun zapsSection(): JsonObject =
        section(
            note =
                "Receipt counts only. Sats are unreachable by any grouping — the amount is in the `bolt11` and " +
                    "`description` tags, whose multi-character names are absent from tag_index — and senders/recipients " +
                    "would drag every `e:` tag along with them. Both need a walk over kind $KIND_ZAP_RECEIPT.",
        ) { attempts ->
            val now = nowSeconds()
            val window = StatsYql.window(StatsYql.daysEndingAt(now, windowDays), now)
            val receipts = attempt(attempts, "receipts") { StatsYql.singleCount(vespa.group(StatsYql.TOTAL, StatsYql.ofKind(KIND_ZAP_RECEIPT))) }
            val wallets = attempt(attempts, "wallets") { StatsYql.singleCount(vespa.group(StatsYql.distinct("pubkey"), StatsYql.ofKind(KIND_ZAP_RECEIPT))) }
            val days =
                attempt(attempts, "days") {
                    bucketed(StatsYql.countsBy(StatsYql.DAY), window.copy(kinds = listOf(KIND_ZAP_RECEIPT)), StatsYql::isoDay, distinct = false)
                }
            buildJsonObject {
                receipts?.let { put("receipts", it) }
                wallets?.let { put("wallets", it) }
                put("windowDays", windowDays)
                days?.let { byDay ->
                    putJsonArray("days") {
                        byDay.entries.sortedBy { it.key }.forEach { (day, count) ->
                            add(
                                buildJsonObject {
                                    put("day", day)
                                    put("receipts", count)
                                },
                            )
                        }
                    }
                }
            }
        }

    /** A daily series for each of the largest few kinds, taken from [kindsSection]'s histogram. */
    private suspend fun kindActivitySection(topByEvents: List<Int>): JsonObject =
        section { attempts ->
            val now = nowSeconds()
            val since = StatsYql.daysEndingAt(now, windowDays)
            if (topByEvents.isEmpty()) return@section buildJsonObject { put("windowDays", windowDays) }
            // One nested query for every series, not one per kind.
            val perKind =
                attempt(attempts, "series") {
                    nestedBuckets(
                        StatsYql.nested("kind", StatsYql.DAY),
                        StatsYql.window(since, now).copy(kinds = topByEvents),
                        StatsYql::isoDay,
                    )
                }.orEmpty()
            buildJsonObject {
                put("windowDays", windowDays)
                putJsonArray("kinds") {
                    // In the histogram's order, so the panel reads like the table.
                    topByEvents.forEach { kind ->
                        val byDay = perKind[kind.toString()] ?: return@forEach
                        add(
                            buildJsonObject {
                                put("kind", kind)
                                kindName(kind)?.let { put("name", it) }
                                putJsonArray("days") {
                                    byDay.entries.sortedBy { it.key }.forEach { (day, count) ->
                                        add(
                                            buildJsonObject {
                                                put("day", day)
                                                put("events", count)
                                            },
                                        )
                                    }
                                }
                            },
                        )
                    }
                }
            }
        }

    /**
     * One bucketed series, events and distinct authors per bucket; [decode] turns the engine's
     * bucket value into the page's label. A slice whose events query fails contributes nothing, not
     * even its [Slice.fill]; the pubkeys column is all or nothing, since a missing point charts as zero.
     */
    private suspend fun series(
        attempts: Attempts,
        name: String,
        bucket: String,
        decode: (String) -> String?,
        slices: List<Slice>,
    ): JsonArray? {
        val events = LinkedHashMap<String, Long>()
        val authors = LinkedHashMap<String, Long>()
        var answered = 0
        var authorsWhole = true
        for (slice in slices) {
            val key = slice.key?.let { "$name.$it" } ?: name
            val scope = StatsYql.window(slice.since, slice.until)
            val counts = attempt(attempts, "$key.events") { bucketed(StatsYql.countsBy(bucket), scope, decode, distinct = false) }
            if (counts == null) {
                authorsWhole = false
                continue
            }
            answered++
            // The union: a bucket outside the fill is a disagreement between window and enumeration.
            val labels = counts.keys + slice.fill
            labels.forEach { events[it] = counts[it] ?: 0L }
            // Empty is not zero: [bucketed] drops a group it cannot read, and zero-filling an
            // unreadable shape would claim no authors.
            val byLabel =
                attempt(attempts, "$key.pubkeys") { bucketed(StatsYql.distinctAuthorsBy(bucket), scope, decode, distinct = true) }
                    ?.takeIf { it.isNotEmpty() }
            if (byLabel == null) {
                authorsWhole = false
            } else {
                labels.forEach { authors[it] = byLabel[it] ?: 0L }
            }
        }
        if (answered == 0) return null
        return buildJsonArray {
            events.keys.sorted().forEach { label ->
                add(
                    buildJsonObject {
                        put("period", label)
                        put("events", events[label] ?: 0L)
                        if (authorsWhole) authors[label]?.let { put("pubkeys", it) }
                    },
                )
            }
        }
    }

    /** One query's worth of a series: its window, the labels it fills, and [key] to name it in an error. */
    private data class Slice(
        val since: Long,
        val until: Long,
        val key: String? = null,
        val fill: List<String> = emptyList(),
    )

    // ---- section plumbing ---------------------------------------------------

    /**
     * Run [body], collecting per-query failures, and wrap the result in the shared envelope: `ok`,
     * `partial` or `failed`. [note] is a caveat on what a section deliberately leaves out.
     */
    private suspend fun section(
        note: String? = null,
        body: suspend (Attempts) -> JsonObject,
    ): JsonObject {
        val attempts = Attempts()
        val startedMs = System.currentTimeMillis()
        val data = body(attempts)
        return buildJsonObject {
            put("status", attempts.status())
            put("generatedAt", Instant.ofEpochMilli(startedMs).toString())
            put("tookMs", System.currentTimeMillis() - startedMs)
            note?.let { put("note", it) }
            put("data", data)
            // Published, not logged: it is what an operator re-tiers a query from. Failures are timed too.
            if (attempts.queryMs.isNotEmpty()) {
                putJsonObject("queryMs") { attempts.queryMs.forEach { (k, v) -> put(k, v) } }
            }
            if (attempts.errors.isNotEmpty()) {
                putJsonObject("errors") { attempts.errors.forEach { (k, v) -> put(k, v) } }
            }
        }
    }

    /**
     * What a section's queries did. The status counts successes rather than inspecting `data`,
     * which is never empty.
     */
    private class Attempts {
        val errors = LinkedHashMap<String, String>()

        /** What each attempt took, keyed as its errors would be. */
        val queryMs = LinkedHashMap<String, Long>()
        var succeeded = 0
            private set

        fun ok() {
            succeeded++
        }

        fun status(): String =
            when {
                errors.isEmpty() -> "ok"
                succeeded == 0 -> "failed"
                else -> "partial"
            }
    }

    /**
     * Run one query, recording a failure under [key] instead of propagating it. A cancelled rollup
     * rethrows: it must not publish a document blaming the engine for shutdown.
     */
    private suspend fun <T> attempt(
        attempts: Attempts,
        key: String,
        query: suspend () -> T?,
    ): T? {
        val startedMs = System.currentTimeMillis()
        return try {
            query().also { attempts.ok() }
        } catch (e: Exception) {
            // Shutdown rethrows here; a stray CancellationException while still active is one failed query.
            currentCoroutineContext().ensureActive()
            if (e !is StatsQueryFailed) System.err.println("stats: $key failed: $e")
            attempts.errors[key] = publicReason(e)
            null
        } finally {
            attempts.queryMs[key] = System.currentTimeMillis() - startedMs
        }
    }

    // ---- readers ------------------------------------------------------------

    private suspend fun longsByGroup(
        pipeline: String,
        scope: StatsYql.Scope = StatsYql.ALL,
    ): Map<String, Long> {
        val root = vespa.group(pipeline, scope)
        return StatsYql
            .topGroups(root)
            .mapNotNull { g ->
                val value = StatsYql.valueOf(g) ?: return@mapNotNull null
                val count = StatsYql.aggOf(g, "count()") ?: return@mapNotNull null
                value to count
            }.toMap()
    }

    /** A two-level pipeline: outer value -> inner label -> count. The inner labels go through [decode]. */
    private suspend fun nestedBuckets(
        pipeline: String,
        scope: StatsYql.Scope,
        decode: (String) -> String?,
    ): Map<String, Map<String, Long>> {
        val root = vespa.group(pipeline, scope)
        return StatsYql
            .topGroups(root)
            .mapNotNull { outer ->
                val key = StatsYql.valueOf(outer) ?: return@mapNotNull null
                val inner =
                    StatsYql
                        .childGroups(outer)
                        .mapNotNull { g ->
                            val label = StatsYql.valueOf(g)?.let(decode) ?: return@mapNotNull null
                            val count = StatsYql.aggOf(g, "count()") ?: return@mapNotNull null
                            label to count
                        }.toMap()
                key to inner
            }.toMap()
    }

    /**
     * A bucketed pipeline, rekeyed by [decode]; a bucket the decoder rejects is dropped, so a
     * changed format loses points visibly instead of scrambling an axis.
     */
    private suspend fun bucketed(
        pipeline: String,
        scope: StatsYql.Scope,
        decode: (String) -> String?,
        distinct: Boolean,
    ): Map<String, Long> {
        val root = vespa.group(pipeline, scope)
        return StatsYql
            .topGroups(root)
            .mapNotNull { g ->
                val label = StatsYql.valueOf(g)?.let(decode) ?: return@mapNotNull null
                val count = (if (distinct) StatsYql.distinctCountOf(g) else StatsYql.aggOf(g, "count()")) ?: return@mapNotNull null
                label to count
            }.toMap()
    }

    private suspend fun spansByGroup(
        pipeline: String,
        scope: StatsYql.Scope = StatsYql.ALL,
    ): Map<String, Pair<Long, Long>> {
        val root = vespa.group(pipeline, scope)
        return StatsYql
            .topGroups(root)
            .mapNotNull { g ->
                val value = StatsYql.valueOf(g) ?: return@mapNotNull null
                val first = StatsYql.aggOf(g, "min(created_at)") ?: return@mapNotNull null
                val last = StatsYql.aggOf(g, "max(created_at)") ?: return@mapNotNull null
                value to (first to last)
            }.toMap()
    }

    companion object {
        /** Bumped when a released field changes meaning or leaves, not when one is added. */
        const val SCHEMA_VERSION = 4

        /** The pass's name under `tiers`, which the page's footer reads its timing from. */
        const val TIER = "charts"

        /** The sections every pass computes. */
        val SECTIONS = setOf("corpus", "trust", "kinds", "authors", "activity", "kindActivity", "zaps", "relayDistribution")

        const val DEFAULT_WINDOW_DAYS = 30

        const val DEFAULT_WEEK_WINDOW_WEEKS = 26

        /** The monthly chart's first bucket: a date, not a rolling count, so the early years stay on the chart. */
        val DEFAULT_MONTH_SERIES_START: YearMonth = YearMonth.of(2023, 1)

        const val DEFAULT_HOUR_WINDOW_DAYS = 7

        const val DEFAULT_TOP_RELAYS = 50

        const val DEFAULT_KIND_SERIES = 8
        private const val DAY_SECONDS = 86_400L

        /** NIP-85: the list naming which service scores which dimension for an observer. */
        private const val KIND_OBSERVER = 10040

        /** NIP-85: one published trust score. */
        private const val KIND_SCORE = 30382

        /** NIP-65: a user's relay list, one `r` tag per relay. */
        private const val KIND_RELAY_LIST = 10002

        /** NIP-57: a zap receipt, signed by the recipient's LNURL service. */
        private const val KIND_ZAP_RECEIPT = 9735
    }
}

/**
 * Recompute the stats document into [snapshot]. [everySeconds] is the gap between passes, not a
 * period, so a slow pass delays the next rather than overlapping it.
 */
internal fun launchStatsRollup(
    scope: CoroutineScope,
    rollup: StatsRollup,
    snapshot: StatsSnapshot,
    everySeconds: Long,
) {
    scope.launch {
        while (true) {
            val startedMs = System.currentTimeMillis()
            try {
                val doc = rollup.compute(everySeconds)
                snapshot.publish(doc)
                val secs = (System.currentTimeMillis() - startedMs) / 1000
                // The count only; each section's error text is in the document.
                val failed = doc.entries.count { (_, v) -> (v as? JsonObject)?.statusOf() in setOf("failed", "partial") }
                println(
                    "stats: rolled up in ${secs}s" +
                        (if (failed > 0) " — $failed section(s) incomplete, see /stats.json" else ""),
                )
            } catch (e: Exception) {
                // Shutdown rethrows here; a stray CancellationException while still active is one failed pass.
                currentCoroutineContext().ensureActive()
                // compute() catches per query, so this is the assembly itself breaking.
                System.err.println("stats: rollup failed (${e.message}) — serving the previous document")
                snapshot.markStale("the last rollup failed: ${publicReason(e)}")
            }
            delay(everySeconds * 1000)
        }
    }
}

private fun JsonObject.statusOf(): String? = (this["status"] as? JsonPrimitive)?.content
