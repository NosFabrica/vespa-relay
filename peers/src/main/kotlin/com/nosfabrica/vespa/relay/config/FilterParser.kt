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
package com.nosfabrica.vespa.relay.config

import com.typesafe.config.Config
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter

/** One `filter { }` block, read as the NIP-01 filter it is. */
internal object FilterParser {
    /** Turn a HOCON filter object into a quartz [Filter]: standard NIP-01 fields plus `#x` tag filters. */
    fun parse(f: Config): Filter {
        refuseUnknownKeys(f, "filter at ${f.origin().description()}", FILTER_KEYS, ::isTagFilter)

        fun strs(k: String) = if (f.hasPath(quote(k))) f.getStringList(quote(k)) else null

        fun ints(k: String) = if (f.hasPath(quote(k))) f.getIntList(quote(k)).map { it.toInt() } else null

        // Relays answer a negative bound with a killed subscription, silence, or their newest page.
        fun nonNegative(
            key: String,
            value: Long?,
        ): Long? =
            value?.also {
                require(it >= 0) {
                    "router: filter at ${f.origin().description()} has `$key = $it` — " +
                        "NIP-01 has no negative timestamps or limits, and relays answer one with " +
                        "a killed subscription, silence, or their newest events instead"
                }
            }

        /** `since = 0` is the absence of a floor, normalised to null; `until = 0` is a real bound. */
        fun epochAsAbsent(value: Long?): Long? = value?.takeIf { it != 0L }

        val tags =
            f
                .root()
                .keys
                .filter(::isTagFilter)
                .associate { key ->
                    val values = f.getStringList(quote(key))
                    key.substring(1) to if (key in HEX_TAG_FILTERS) hexKeys(f, key, values).orEmpty() else values
                }.ifEmpty { null }

        val since = epochAsAbsent(nonNegative("since", if (f.hasPath("since")) f.getLong("since") else null))
        val until = nonNegative("until", if (f.hasPath("until")) f.getLong("until") else null)
        // The empty page a relay answers an inverted window with would be recorded as a settled past.
        require(since == null || until == null || since <= until) {
            "router: filter at ${f.origin().description()} has `since = $since` after `until = $until` — " +
                "an inverted window matches nothing, and a relay answers it with the empty page that " +
                "makes this repo record the history it never walked as settled"
        }

        return Filter(
            ids = hexKeys(f, "ids", strs("ids")),
            authors = hexKeys(f, "authors", strs("authors")),
            kinds = ints("kinds"),
            tags = tags,
            since = since,
            until = until,
            // getInt, not getLong().toInt(): HOCON range-checks the int. Zero stays legal.
            limit = if (f.hasPath("limit")) f.getInt("limit").also { nonNegative("limit", it.toLong()) } else null,
            search = if (f.hasPath("search")) f.getString("search") else null,
        )
    }

    /**
     * A filter's `ids`, `authors` and [HEX_TAG_FILTERS], validated as raw hex: a `filter { }` block is a NIP-01
     * filter, so bech32 is refused rather than decoded. An `nsec1` is called out by name.
     */
    private fun hexKeys(
        f: Config,
        field: String,
        raw: List<String>?,
    ): List<String>? =
        raw?.map { entry ->
            val key = entry.trim().lowercase()
            require(!key.startsWith("nsec1")) {
                "router: filter at ${f.origin().description()} has an nsec in `$field` — that is a PRIVATE key, " +
                    "and it does not belong in a config at all, let alone in a NIP-01 filter"
            }
            require(!key.startsWith("npub1") && !key.startsWith("nprofile1") && !key.startsWith("note1") && !key.startsWith("nevent1")) {
                "router: filter at ${f.origin().description()} has a bech32 `$field` entry — a `filter { }` block " +
                    "IS a NIP-01 filter and NIP-01 speaks hex, so this one is the 64-character hex. Bech32 stays " +
                    "in the settings that are ours to define, not inside the protocol's own object"
            }
            require(key.length == 64 && key.all { it in "0123456789abcdef" }) {
                "router: filter at ${f.origin().description()} has `$field` entry '$entry', which is not " +
                    "64 characters of hex — NIP-01 matches these exactly, so a malformed one selects nothing " +
                    "and says nothing"
            }
            key
        }

    /** The tag filters whose every value is an event id or a pubkey. */
    private val HEX_TAG_FILTERS = setOf("#e", "#p", "#E", "#P")

    private val FILTER_KEYS = setOf("ids", "authors", "kinds", "since", "until", "limit", "search")

    /** A NIP-01 tag filter: `#` and one letter. */
    fun isTagFilter(key: String) = key.length == 2 && key[0] == '#' && key[1].isLetter()
}
