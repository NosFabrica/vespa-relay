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
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.intOrNull
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.put
import kotlinx.serialization.json.putJsonArray
import kotlinx.serialization.json.putJsonObject
import java.time.Instant

/**
 * The corpus statistics document at `GET /stats.json` and the job that recomputes it. [compute]
 * returns the whole document, which `StatsSnapshot` serves; every section carries its own status.
 * Every number describes this relay's store, not the network, and the queries go to the engine with no lens.
 */
internal class StatsRollup(
    engine: StatsQueries,
    private val relayUrl: String,
    /** Whether to count the store's distinct authors, the one query whose match set is the whole store. */
    private val allTimeAuthors: Boolean = true,
    /** Wall clock in epoch seconds; injected so the window bounds are assertable. */
    private val nowSeconds: () -> Long = { System.currentTimeMillis() / 1000 },
    /** Waited on before each query: a store that is reloading is not asked. */
    ready: suspend () -> Unit = {},
) {
    private val vespa = PassQueries(engine, ready)
    private val activity = StatsActivity(vespa, nowSeconds)

    /**
     * Compute the document. Never throws: a section that fails says so in the document.
     * [everySeconds] is published.
     */
    suspend fun compute(everySeconds: Long = 0): JsonObject {
        vespa.startPass()
        val startedMs = System.currentTimeMillis()
        val sections = LinkedHashMap<String, JsonObject>()
        // First: the census this section takes is where the other totals are read from.
        val (kinds, census) = kindsSection()
        sections["corpus"] = corpusSection(census)
        sections["trust"] = trustSection(census)
        sections["kinds"] = kinds
        sections["authors"] = authorsSection()
        sections["activity"] = activity.overall(census)
        sections["kindActivity"] = activity.ofKinds(topKindNumbers(kinds))
        sections["zaps"] = zapsSection(census)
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
            ?.take(KIND_SERIES)
            .orEmpty()

    // ---- sections -----------------------------------------------------------

    /**
     * The headline totals. `pubkeys` lives in [authorsSection]; `kinds` is the histogram's own
     * `kinds.total`. No newest event: a pass hours old cannot say how fresh the store is, so the
     * page asks the relay itself over its websocket.
     */
    private suspend fun corpusSection(census: StatsCensus): JsonObject =
        statsSection { attempts ->
            val events = attempts.derive("events") { census.events() }
            // Clock skew and spam, counted because it is why every freshness number is bounded.
            val future = attempts.derive("futureDated") { census.futureDated() }
            buildJsonObject {
                events?.let { put("events", it) }
                future?.let { put("futureDated", it) }
                put("asOf", census.asOf)
            }
        }

    /**
     * How many distinct pubkeys the store holds events from: an estimate, as the engine counts distinct values.
     * Distinct authors do not sum across slices, so this one query matches the whole store, at 16 bytes an event on
     * the content nodes, and [allTimeAuthors] leaves it out.
     */
    private suspend fun authorsSection(): JsonObject =
        statsSection(
            note =
                "Every pubkey this relay holds an event from — the store's distinct authors. NOT the same " +
                    "population as `trust.scoredPubkeys`; see that section's note." +
                    if (allTimeAuthors) "" else " Not counted here: this relay's operator has turned it off (STATS_ALL_TIME_AUTHORS=false).",
        ) { attempts ->
            if (!allTimeAuthors) return@statsSection buildJsonObject { }
            val pubkeys = attempts.attempt("pubkeys") { StatsYql.singleCount(vespa.group(StatsYql.distinct("pubkey"))) }
            buildJsonObject { pubkeys?.let { put("pubkeys", it) } }
        }

    /**
     * The trust view's own health. The four counts are a chain (observers name providers, providers
     * publish scores, scores project onto pubkeys), so reading them together localises a break.
     */
    private suspend fun trustSection(census: StatsCensus): JsonObject =
        statsSection(
            note =
                "`scoredPubkeys` and `authors.pubkeys` are INDEPENDENT populations, not a ratio: the web of " +
                    "trust scores people whose events this relay may not hold, and holds events from people nobody " +
                    "has scored. Compare their magnitudes, not their quotient.",
        ) { attempts ->
            val scored = attempts.attempt("scoredPubkeys") { StatsYql.scoredPubkeys(vespa.group(StatsYql.KEY_LENGTHS, source = EngineReads.Source.REPUTATION)) }
            val observers = attempts.attempt("observers") { StatsYql.singleCount(vespa.group(StatsYql.distinct("pubkey"), StatsYql.ofKind(KIND_OBSERVER))) }
            val providers = attempts.attempt("providers") { authorsOf(KIND_SCORE, census) }
            val scores = attempts.derive("scores") { census.events(KIND_SCORE) }
            buildJsonObject {
                scored?.let { put("scoredPubkeys", it) }
                observers?.let { put("observers", it) }
                providers?.let { put("providers", it) }
                scores?.let { put("scores", it) }
            }
        }

    /**
     * The per-kind table: documents and the span of `created_at`, every kind, sorted by volume; and the census it is
     * read from. Every kind rather than a top-N, because a truncation would hide the long tail. A month that failed
     * leaves no table: short of its events, it would read as a whole one.
     */
    private suspend fun kindsSection(): Pair<JsonObject, StatsCensus> {
        lateinit var census: StatsCensus
        val section =
            statsSection { attempts ->
                census = StatsCensus.take(vespa, attempts, nowSeconds())
                if (attempts.errors.isNotEmpty()) return@statsSection buildJsonObject { }
                val events = census.eventsByKind()
                val spans = census.spansByKind()
                buildJsonObject {
                    put("total", events.size)
                    // The page reads `lastSeen` as an age from this, the bound the spans were cut at.
                    put("asOf", census.asOf)
                    putJsonArray("all") {
                        events.entries
                            .sortedWith(compareByDescending<Map.Entry<Int, Long>> { it.value }.thenBy { it.key })
                            .forEach { (kind, count) ->
                                add(
                                    buildJsonObject {
                                        put("kind", kind)
                                        KindNames.nameFor(kind)?.let { put("name", it) }
                                        put("events", count)
                                        spans[kind]?.let { (first, last) ->
                                            put("firstSeen", first)
                                            put("lastSeen", last)
                                        }
                                    },
                                )
                            }
                    }
                }
            }
        return section to census
    }

    /**
     * The relay urls this store's NIP-65 lists name, and how many lists name each. `lists`, not
     * `users`: kind 10002 is replaceable, but that equality is the store's, not this query's.
     */
    private suspend fun relaysSection(): JsonObject =
        statsSection(
            note =
                "How many stored NIP-65 lists name each relay. NOT split by read/write: that marker is an `r` tag's " +
                    "THIRD element and tag_index holds only `<letter>:<value>`, so it is not queryable — it needs a " +
                    "walk over kind $KIND_RELAY_LIST.",
        ) { attempts ->
            val pairs =
                attempts.attempt("relays") { relayGroups() }
                    ?: return@statsSection buildJsonObject { }
            // Summed per canonical url: the grouping returns one row per distinct string, and a
            // trailing slash makes two strings for one relay.
            val relays =
                pairs
                    .mapNotNull { (pair, count) -> StatsYql.tagValue(pair, 'r')?.let { canonicalRelay(it) to count } }
                    .groupingBy { it.first }
                    .fold(0L) { sum, (_, count) -> sum + count }
            buildJsonObject {
                put("total", relays.size)
                if (pairs.size >= MAX_RELAYS) put("totalAtLeast", true)
                put("shown", minOf(relays.size, TOP_RELAYS))
                putJsonArray("top") {
                    relays.entries
                        .sortedWith(compareByDescending<Map.Entry<String, Long>> { it.value }.thenBy { it.key })
                        .take(TOP_RELAYS)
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
     * The `r` pairs of the relay lists and their counts, at most [MAX_RELAYS], the most named first. The engine
     * holds every group it is asked for, and 1.2 million killed its query container: 60 lists of 20,000 tags of any
     * letter were that many when this grouped `tag_index` whole. An author-sharded store refuses a group limit
     * ([StatsQueryRefused]) and is asked without one: still relays alone, but as many as there are.
     */
    private suspend fun relayGroups(): Map<String, Long> {
        val lists = StatsYql.ofKind(KIND_RELAY_LIST)
        return try {
            vespa.longsByGroup(StatsYql.largestBy(StatsYql.TAG, MAX_RELAYS, matching = RELAY_VALUES, precision = MAX_RELAYS), lists)
        } catch (_: StatsQueryRefused) {
            vespa.longsByGroup(StatsYql.countsBy(StatsYql.TAG, matching = RELAY_VALUES), lists)
        }
    }

    /**
     * How many pubkeys signed [kind], for the kinds a few services sign: each slice's signers by name, and their union.
     * A slice with [MAX_SIGNERS] of them may hold more, so that is no count. An author-sharded store refuses a group
     * limit ([StatsQueryRefused]), once, and is asked how many there are before it is asked for them.
     */
    private suspend fun authorsOf(
        kind: Int,
        census: StatsCensus,
    ): Int {
        val signers = HashSet<String>()
        var limits = true
        for (scope in census.scopesOf(kind)) {
            val largest =
                try {
                    if (limits) vespa.longsByGroup(StatsYql.largestBy("pubkey", MAX_SIGNERS, precision = MAX_SIGNERS), scope) else null
                } catch (_: StatsQueryRefused) {
                    limits = false
                    null
                }
            val many = largest?.size?.toLong() ?: StatsYql.singleCount(vespa.group(StatsYql.distinct("pubkey"), scope)) ?: 0L
            if (many >= MAX_SIGNERS) throw StatsQueryFailed("kind $kind has $MAX_SIGNERS signers or more in one month, too many to count by name")
            signers += (largest ?: vespa.longsByGroup(StatsYql.countsBy("pubkey"), scope)).keys
        }
        return signers.size
    }

    /**
     * Zap receipts: how many, from how many wallets, and their shape over time. No sats: the amount
     * is in tags `tag_index` cannot address. `wallets` is the receipt's author, the LNURL service.
     */
    private suspend fun zapsSection(census: StatsCensus): JsonObject =
        statsSection(
            note =
                "Receipt counts only. Sats are unreachable by any grouping — the amount is in the `bolt11` and " +
                    "`description` tags, whose multi-character names are absent from tag_index — and senders/recipients " +
                    "would drag every `e:` tag along with them. Both need a walk over kind $KIND_ZAP_RECEIPT.",
        ) { attempts ->
            val now = nowSeconds()
            val window = StatsYql.window(StatsYql.daysEndingAt(now, StatsActivity.WINDOW_DAYS), now)
            val receipts = attempts.derive("receipts") { census.events(KIND_ZAP_RECEIPT) }
            val wallets = attempts.attempt("wallets") { authorsOf(KIND_ZAP_RECEIPT, census) }
            val days =
                attempts.attempt("days") {
                    vespa.bucketed(StatsYql.countsBy(StatsYql.DAY), window.copy(kinds = listOf(KIND_ZAP_RECEIPT)), StatsYql::isoDay, distinct = false)
                }
            buildJsonObject {
                receipts?.let { put("receipts", it) }
                wallets?.let { put("wallets", it) }
                put("windowDays", StatsActivity.WINDOW_DAYS)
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

    companion object {
        /** Bumped when a released field changes meaning or leaves, not when one is added. */
        const val SCHEMA_VERSION = 4

        /** The pass's name under `tiers`, which the page's footer reads its timing from. */
        const val TIER = "charts"

        /** The most relay strings the distribution groups; a relay's lists name tens of thousands. */
        const val MAX_RELAYS = 100_000

        /** The most signers of one kind this counts by name. */
        private const val MAX_SIGNERS = 100_000

        /** The `tag_index` pairs of an `r` tag. */
        const val RELAY_VALUES = "r:.*"

        /** The sections every pass computes. */
        val SECTIONS = setOf("corpus", "trust", "kinds", "authors", "activity", "kindActivity", "zaps", "relayDistribution")

        private const val TOP_RELAYS = 50

        private const val KIND_SERIES = 8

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
    /** Waited on before each rollup: a store that is reloading is not asked for one. */
    ready: suspend () -> Unit = {},
) {
    scope.launch {
        while (true) {
            ready()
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
