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
import com.vitorpamplona.quartz.nip50Search.SearchQuery
import com.vitorpamplona.quartz.utils.Hex

/**
 * The `prefix:value` tokens left in a query's words once every one that can be read was: the store drops them, so the
 * search would answer as if they had not been typed. One that plainly meant a filter is refused with how to write it;
 * any other is only named.
 */
internal object Prefixes {
    private const val WS = SearchBox.WS
    private val TOKEN = Regex("(?:^|[$WS])-?([a-z][a-z_]*):([^$WS]+)", RegexOption.IGNORE_CASE)

    /** Long enough to hold a key, which "note10" is not. */
    private val POINTER = Regex("(?:^|[$WS])(?:nostr:)?((?:note|nevent|naddr|npub|nprofile)1[0-9a-z]{50,})(?=[$WS]|\\z)", RegexOption.IGNORE_CASE)
    private val EXCLUDED = Regex("(?:^|[$WS])-((?:from|to|kinds?|label|group|site|isbn|doi|geo|since|until|observer|sort|filter|include):[^$WS]+)", RegexOption.IGNORE_CASE)
    private val HEX_KEY = Regex("(?:^|[$WS])[0-9a-f]{64}(?=[$WS]|\\z)", RegexOption.IGNORE_CASE)
    private const val AS_TEXT = " To search for it as text, put it in quotes."
    private val STORE_READS = setOf(SearchQuery.OBSERVER, SearchQuery.INCLUDE, SearchQuery.LANGUAGE, "sort", "filter")

    /** Refuses [terms], the words the search box's language left, when a prefix in them cannot be read; else what to say of the ones ignored, or null. */
    fun check(terms: String): String? {
        for (r in SearchBox.unquoted(terms)) {
            val chunk = terms.substring(r)
            POINTER.find(chunk)?.let { m ->
                val pointer = m.groupValues[1]
                val fix =
                    if (pointer.startsWith("npub", ignoreCase = true) || pointer.startsWith("nprofile", ignoreCase = true)) {
                        "names a person: from:<npub> finds what they wrote, to:<npub> what mentions them, and events_get reads their profile."
                    } else {
                        "names one event: events_get reads it, and to:<pointer> finds what points at it."
                    }
                throw AgentQuery.Refused("A search reads words, and ${short(pointer)} $fix$AS_TEXT")
            }
            for (m in TOKEN.findAll(chunk)) {
                fix(m.groupValues[1].lowercase(), m.groupValues[2])?.let { throw AgentQuery.Refused(it + AS_TEXT) }
            }
        }
        val ignored =
            SearchQuery
                .parse(terms)
                .extensions
                .filterKeys { it !in STORE_READS }
                .map { (k, v) -> "$k:$v" }
        val notes =
            listOfNotNull(
                "Ignored, as no prefix of this search: ${ToolInput.list(ignored.map(::short))}.$AS_TEXT".takeIf { ignored.isNotEmpty() },
                "A search reads words, so a 64-character hex key finds only events whose text has it: events_get reads the event of that id.".takeIf { HEX_KEY.containsMatchIn(terms) },
            )
        return notes.joinToString(" ").ifEmpty { null }
    }

    /** Refuses an exclusion of anything but words or hashtags in [query], as typed: a prefix is a filter, and no filter says "not". */
    fun checkExclusions(query: String) {
        for (r in SearchBox.unquoted(query)) {
            EXCLUDED.find(query.substring(r))?.let { m ->
                throw AgentQuery.Refused("-${short(m.groupValues[1])} excludes nothing here: only a word, a \"phrase\" or a #hashtag can be excluded (-word), not a prefix.")
            }
        }
    }

    /** How to write what `[prefix]:[value]` meant, or null when it can be read, or meant no filter. */
    private fun fix(
        prefix: String,
        value: String,
    ): String? {
        val typed = short("$prefix:$value")
        return when (prefix) {
            "from", "author", "authors", "by", "pubkey" -> "$typed names nobody: from: takes an npub (from:npub1…), and people_find finds one by name."
            "to", "mentions" -> "$typed names nobody and no event: to: takes an npub, note, nevent or naddr${person(value)}; people_find finds an npub by name."
            "kind", "kinds" -> "$typed is no kind: write one number each, kind:1 kind:30023, or use the kinds argument."
            "since", "until", "before", "after" -> "$typed is no bound: since: and until: take ${TimeBounds.FORMS}."
            "observer" -> if (Hex.isHexKey(value.lowercase())) null else "$typed names nobody: observer: takes an npub or a 64-character hex key."
            "tag", "hashtag", "tags" -> "$typed is no filter: a hashtag is written #word."
            "id", "ids" -> "$typed is no filter: events_get reads events by id."
            "sort" -> if (ReadShape.of("sort:$value").ranked || value == LINKS || value.startsWith("$LINKS:")) null else "$typed is no order: sort: takes rank, rank:asc, followers, text or recent."
            "filter" -> if (floors(value)) null else "$typed is no filter: it is written filter:rank:gte:N, N from 0 to 100."
            "include" -> if (ReadShape.of("include:$value").includeSpam) null else "$typed is nothing to include: only include:spam is."
            else -> null
        }
    }

    /** The store's rerank of a page by who links to it, which it does not count among its orders ([ReadShape.answersEveryConnectionAlike]). */
    private const val LINKS = "links"

    /** Whether the store reads `filter:[value]` as a trust floor: with one, even an unranked read depends on the lens. */
    private fun floors(value: String): Boolean = !ReadShape.of("include:spam filter:$value").answersEveryConnectionAlike

    private fun person(value: String): String = if (Hex.isHexKey(value.lowercase())) " (a person's hex key is ${NPub.create(value.lowercase())}; an event's id goes to events_get, which gives its nevent)" else ""

    private fun short(s: String): String = EventRows.cut(s, SHOWN)

    private const val SHOWN = 60
}
