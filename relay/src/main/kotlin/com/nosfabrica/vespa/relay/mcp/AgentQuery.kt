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

import com.nosfabrica.vespa.eventstore.ReadShape
import com.vitorpamplona.quartz.nip19Bech32.entities.NPub
import com.vitorpamplona.quartz.utils.Hex
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.longOrNull

/** Whose web of trust ranks a read, and how the read came to name it. */
internal sealed interface Lens {
    /** The query's own `observer:` token. */
    data class Named(
        val hex: String,
    ) : Lens

    /** The npub in the MCP URL the agent connected to. */
    data class Path(
        val hex: String,
    ) : Lens

    /** `include:spam` and no observer: the corpus, unranked. */
    data object Unranked : Lens

    /** The observer as hex, or null for an unranked read. */
    val observer: String?
        get() =
            when (this) {
                is Named -> hex
                is Path -> hex
                Unranked -> null
            }

    /** How an answer says whose view it is. */
    fun describe(): String =
        when (this) {
            is Named -> "the observer the query names, ${NPub.create(hex)}"
            is Path -> "${NPub.create(hex)}, the npub in this server's URL"
            Unranked -> "nobody: include:spam reads the corpus unranked"
        }
}

/** An agent's query as the relay is sent it: the filters, whose view ranks them, and what was changed on the way. */
internal class AgentQuery(
    /** What the agent typed, as typed. */
    val text: String,
    val filters: List<JsonObject>,
    val lens: Lens,
    /** The kinds asked for, from `kinds` and `kind:` together; null for every kind. */
    val kinds: List<Int>?,
    /** The page size each primary filter carries, after the relay's own cap. */
    val limit: Int,
    /** Words left for the NIP-50 search once every token is lifted, ranking tokens excluded. */
    val words: List<String>,
    /** Whether the store orders the read by relevance: text, or a recognised `sort:` other than `recent`, which is chronological. */
    val byRelevance: Boolean,
    /** Whether a newest-first cursor can page the read: chronological and without words, whose expansion each page would repeat. */
    val pageable: Boolean,
    /** What the compilation changed and the agent should hear about: a clamped limit, a prefix nothing reads. */
    val notes: List<String>,
) {
    /** A ranked read past the rerank window: the store asks the engine for the whole page in one request. */
    val deep: Boolean get() = byRelevance && limit > RERANK_WINDOW

    /** The filters as a COUNT takes them: no `limit`, so each is counted whole. */
    val countFilters: List<JsonObject> get() = filters.map { JsonObject(it - "limit") }

    /** A query the agent can fix, refused before anything is read. */
    class Refused(
        message: String,
    ) : Exception(message)

    /** Asks that leave nothing to read (the `kinds` argument and the query's `kind:` share no kind). */
    class Empty(
        message: String,
    ) : Exception(message)

    companion object {
        /** Long past any search a person types; the REQ frame it becomes stays far under the engine's message cap. */
        const val MAX_QUERY_CHARS = 2_000

        /** The highest event kind. */
        const val MAX_KIND = 65_535

        /** Kinds one search may name, `kinds` and `kind:` together: each rides every filter the query becomes. */
        const val MAX_KINDS = 20

        /** The second phase's window in the store's rank profiles, per content node; the store reranks a deeper page to its own depth. */
        const val RERANK_WINDOW = 1_000

        /**
         * Compiles [query]: the search box's language, and what only an agent writes (`kind:`, an `observer:` npub, a person
         * as hex or nprofile, a bound with a time of day). A prefix the store would ignore is refused, not dropped: the
         * search would answer something wider than was asked. The lens is the query's `observer:` (hex or npub), else `include:spam` (unranked), else
         * [pathObserver]; with none of them it is refused with [noLens], since this server holds no default.
         */
        fun compile(
            query: String,
            kinds: List<Int>?,
            limit: Int?,
            since: String?,
            until: String?,
            pathObserver: String?,
            noLens: String,
            defaultLimit: Int,
            maxLimit: Int,
        ): AgentQuery {
            if (query.length > MAX_QUERY_CHARS) throw Refused("query is ${query.length} characters; at most $MAX_QUERY_CHARS.")
            Prefixes.checkExclusions(query)
            val typedKinds = mutableListOf<Int>()
            val tidied = NOSTR_URI.replaceOutsideQuotes(RANKING_CASE.replaceOutsideQuotes(query) { it.value.lowercase() }) { it.groupValues[1] }
            var text =
                KIND_TOKEN.replaceOutsideQuotes(tidied) { m ->
                    val kind = m.groupValues[2].toIntOrNull()?.takeIf { it in KIND_RANGE } ?: throw Refused("kind:${m.groupValues[2]} is no event kind; a kind is 0 to 65535.")
                    if (kind !in typedKinds) typedKinds += kind
                    m.groupValues[1]
                }
            text =
                OBSERVER_NPUB.replaceOutsideQuotes(text) { m ->
                    val hex = SearchBox.npubHex(m.groupValues[2]) ?: throw Refused("observer:${m.groupValues[2]} is not a valid npub; check it, or give the 64-character hex key.")
                    "${m.groupValues[1]}observer:$hex"
                }
            text = PERSON_KEY.replaceOutsideQuotes(text) { m -> m.groupValues[1] + m.groupValues[2] + (personNpub(m.groupValues[2], m.groupValues[3]) ?: m.groupValues[3]) }
            val times = TimeBounds()
            text =
                TIME_TOKEN.replaceOutsideQuotes(text) { m ->
                    times.add(m.groupValues[2].lowercase(), m.groupValues[3])
                    m.groupValues[1]
                }
            for ((field, bound) in listOf("since" to since, "until" to until)) {
                bound ?: continue
                if (SearchBox.dayBound(bound, field) != null) text = "$text $field:$bound" else times.add(field, bound)
            }
            val asked =
                when {
                    typedKinds.isNotEmpty() && kinds != null -> kinds.filter { it in typedKinds }.distinct()
                    typedKinds.isNotEmpty() -> typedKinds
                    else -> kinds?.distinct()
                }
            if (asked != null && asked.isEmpty()) throw Empty("kinds and the query's kind: share no kind, so there is nothing to ask for.")
            asked?.firstOrNull { it !in KIND_RANGE }?.let { throw Refused("$it is no event kind; a kind is 0 to $MAX_KIND.") }
            if ((asked?.size ?: 0) > MAX_KINDS) throw Refused("a search names at most $MAX_KINDS kinds; this names ${asked!!.size}.")

            val terms = SearchBox.parseQuery(text).terms
            val ignored = Prefixes.check(terms)
            val shape = ReadShape.of(terms)
            val named = shape.observer
            val lens =
                when {
                    named != null -> Lens.Named(named)
                    shape.includeSpam -> Lens.Unranked
                    pathObserver != null -> Lens.Path(pathObserver)
                    else -> throw Refused(noLens)
                }
            val notes = mutableListOf<String>()
            ignored?.let { notes += it }
            val wanted = limit ?: defaultLimit
            val served = wanted.coerceAtMost(maxLimit)
            if (served < wanted) notes += "limit $wanted is above this relay's most per filter, $maxLimit, so $maxLimit were asked for."
            // First, so an unclosed quote in the words cannot swallow it.
            val inject = (lens as? Lens.Path)?.hex
            val filters = SearchBox.buildFilters(text, asked, served) { t -> if (inject == null) t else SearchBox.jsTrim("observer:$inject $t") }.map(times::bound)
            if (filters.any { f -> f.second("since")?.let { from -> f.second("until")?.let { it < from } } == true }) {
                throw Refused("since is after until, so nothing can match: swap them.")
            }
            val searches = filters.map { (it["search"] as? JsonPrimitive)?.content.orEmpty() }
            val byRelevance = searches.any { ReadShape.of(it).ranked && SearchBox.effectiveSort(it) != RECENT }
            return AgentQuery(
                text = query,
                filters = filters,
                lens = lens,
                kinds = asked,
                limit = served,
                words = wordsOf(terms),
                byRelevance = byRelevance,
                pageable = !byRelevance && searches.none { ReadShape.of(SORT_ANY.replaceOutsideQuotes(it) { m -> m.groupValues[1] }).ranked },
                notes = notes,
            )
        }

        private fun JsonObject.second(key: String): Long? = (this[key] as? JsonPrimitive)?.longOrNull

        /** `from:` and `to:` read npubs: a person given as an nprofile, or for `from:` as hex, is written as one; null leaves the value to [Prefixes]. */
        private fun personNpub(
            prefix: String,
            value: String,
        ): String? {
            val hex = SearchBox.nprofileHex(value) ?: value.lowercase().takeIf { prefix.equals("from:", ignoreCase = true) && Hex.isHexKey(it) }
            return hex?.let { NPub.create(it) }
        }

        /** [transform] on this pattern's matches outside [s]'s quotes, where the store reads them as tokens; inside, they are a phrase. */
        private fun Regex.replaceOutsideQuotes(
            s: String,
            transform: (MatchResult) -> CharSequence,
        ): String {
            val out = StringBuilder()
            var at = 0
            for (r in SearchBox.unquoted(s)) {
                out.append(s, at, r.first).append(replace(s.substring(r), transform))
                at = r.last + 1
            }
            return out.append(s, at, s.length).toString()
        }

        /** The terms that are words, not ranking tokens: what a grouping, which reads no text, cannot honour. */
        private fun wordsOf(terms: String): List<String> = terms.split(SPACE).filter { it.isNotEmpty() && !RANKING_TOKEN.containsMatchIn(it) }

        /** The refusal of a read that names no lens: the three ways to name one, [mcpUrl] being this server's bare MCP URL. */
        fun noLens(
            mcpUrl: String,
            brainstormUrl: String,
        ): String =
            "This search names no observer. Every search reads through someone's web of trust, and this server has no default: " +
                "use the $mcpUrl/<npub> URL you were given (the Brainstorm MCP at $brainstormUrl gives you yours and Brainstorm's), " +
                "put observer:<npub> in the query, or add include:spam to read every event, unranked."

        private val KIND_RANGE = 0..MAX_KIND
        private const val WS = SearchBox.WS
        private val KIND_TOKEN = Regex("(^|[$WS])kind:(\\d{1,10})(?=[$WS]|\\z)", RegexOption.IGNORE_CASE)
        private val OBSERVER_NPUB = Regex("(^|[$WS])observer:(npub1[0-9a-z]+)(?=[$WS]|\\z)", RegexOption.IGNORE_CASE)

        /** A person as clients also write one: the value is decoded, and left as typed when it is none. */
        private val PERSON_KEY = Regex("(^|[$WS])((?:from|to):)(nprofile1[0-9a-z]+|[0-9a-f]{64})(?=[$WS]|\\z)", RegexOption.IGNORE_CASE)

        /** A bound with a time of day; a whole day is the search box's own. */
        private val TIME_TOKEN = Regex("(^|[$WS])(since|until):(\\d{4}-\\d{2}-\\d{2}T[^$WS]+)(?=[$WS]|\\z)", RegexOption.IGNORE_CASE)

        /** The `sort:` the store reads as NIP-01 order. */
        private const val RECENT = "recent"
        private val SORT_ANY = Regex("(^|[$WS])sort:[^$WS]*")
        private val RANKING_TOKEN = Regex("^-?(observer|sort|filter|include):", RegexOption.IGNORE_CASE)

        /** Written in lower case, the one case the ranking tokens are read in. */
        private val RANKING_CASE = Regex("(^|[$WS])(observer|sort|filter|include):[^$WS]*", RegexOption.IGNORE_CASE)

        /** A pointer copied with its scheme: `from:nostr:npub1…`. */
        private val NOSTR_URI = Regex("((?:^|[$WS])(?:from|to|observer):)nostr:", RegexOption.IGNORE_CASE)
        private val SPACE = Regex("[$WS]+")
    }
}
