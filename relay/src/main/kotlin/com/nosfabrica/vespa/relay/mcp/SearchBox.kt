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

import com.vitorpamplona.quartz.nip19Bech32.bech32.Bech32
import com.vitorpamplona.quartz.utils.Hex
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import java.time.LocalDate
import java.time.ZoneOffset

/**
 * The search box's language, `web/…/shared/query.js`'s `parseQuery` and `buildFilters`, with days in UTC.
 * `SearchBoxParityTest` holds it to the fixture query.js writes, so the two change together.
 */
internal object SearchBox {
    /** What the person typed, as query.js's `parseQuery` lifts it. */
    data class Parsed(
        val terms: String,
        val authors: List<String>,
        val mentions: List<String>,
        val cites: List<String>,
        val addrs: List<String>,
        val hashtags: List<String>,
        val labels: List<String>,
        val scopes: List<Pair<String, String>>,
        val groups: List<String>,
        val since: Long?,
        val until: Long?,
    )

    fun parseQuery(text: String): Parsed {
        val authors = mutableListOf<String>()
        val mentions = mutableListOf<String>()
        val cites = mutableListOf<String>()
        val addrs = mutableListOf<String>()
        val hashtags = mutableListOf<String>()
        val labels = mutableListOf<String>()
        val scopes = mutableListOf<Pair<String, String>>()
        val groups = mutableListOf<String>()
        var since: Long? = null
        var until: Long? = null
        val terms = StringBuilder()
        for (seg in tokenize(text)) {
            when (seg) {
                is Segment.Text -> {
                    terms.append(seg.text)
                }

                is Segment.Tag -> {
                    hashtags.addOnce(seg.tag)
                }

                is Segment.Pointer -> {
                    (if (seg.tag == "e") cites else addrs).addOnce(seg.value)
                }

                is Segment.Label -> {
                    labels.addOnce(seg.value)
                }

                is Segment.Scope -> {
                    scopes.addOnce(seg.field to seg.value)
                }

                is Segment.Group -> {
                    groups.addOnce(seg.id)
                }

                is Segment.Date -> {
                    if (seg.field == "since") since = maxOf(since ?: seg.at, seg.at) else until = minOf(until ?: seg.at, seg.at)
                }

                is Segment.Key -> {
                    when (seg.field) {
                        "from" -> authors.addOnce(seg.pubkey)
                        "to" -> mentions.addOnce(seg.pubkey)
                        else -> terms.append(seg.raw)
                    }
                }
            }
        }
        return Parsed(tidyTerms(terms.toString()), authors, mentions, cites, addrs, hashtags, labels, scopes, groups, since, until)
    }

    /**
     * The typed string as the NIP-01 filters the page sends, ORed in one REQ: [kinds] is the tab's (null for all),
     * [searchString] the caller's NIP-50 builder over the leftover terms.
     */
    fun buildFilters(
        text: String,
        kinds: List<Int>?,
        limit: Int,
        searchString: (String) -> String = { it },
    ): List<JsonObject> {
        val q = parseQuery(text)
        val base = LinkedHashMap<String, Any>()
        val search = searchString(q.terms)
        if (jsTrim(search).isNotEmpty()) base["search"] = search
        if (kinds != null) base["kinds"] = kinds
        if (q.authors.isNotEmpty()) base["authors"] = q.authors
        if (q.mentions.isNotEmpty()) base["#p"] = q.mentions
        if (q.cites.isNotEmpty()) base["#e"] = q.cites
        if (q.addrs.isNotEmpty()) base["#a"] = q.addrs
        q.since?.let { base["since"] = it }
        q.until?.let { base["until"] = it }
        val scoped = q.scopes.flatMap { (field, value) -> scopeIds(field, value) }.distinct()
        if (q.hashtags.isEmpty() && scoped.isEmpty() && q.groups.isEmpty() && q.labels.isEmpty()) return listOf(filter(base, "limit" to limit))

        val side = sideLimit(limit)
        val filters = mutableListOf<JsonObject>()
        if (q.labels.isNotEmpty()) filters += filter(base, "kinds" to listOf(LABEL_KIND), "#l" to tagAsks(q.labels), "limit" to limit)
        if (q.groups.isNotEmpty()) {
            filters += filter(base, GROUP_TAG to q.groups, "limit" to limit)
            filters += filter(base, "kinds" to listOf(GROUP_META_KIND), "#d" to q.groups, "limit" to side)
        }
        if (q.hashtags.isNotEmpty()) {
            filters += filter(base, "#t" to tagAsks(q.hashtags), "limit" to limit)
            filters += filter(base, "#l" to tagAsks(q.hashtags), "limit" to side)
            if (kinds == null || COMMENT_KIND in kinds) {
                val ids = q.hashtags.flatMap { listOf("#$it", it) }
                for (tag in COMMENT_SCOPE_TAGS) filters += filter(base, "kinds" to listOf(COMMENT_KIND), tag to ids, "limit" to side)
            }
        }
        if (scoped.isNotEmpty()) {
            filters += filter(base, "kinds" to listOf(COMMENT_KIND), "#I" to scoped, "limit" to limit)
            filters += filter(base, "kinds" to listOf(COMMENT_KIND), "#i" to scoped, "limit" to side)
        }
        return filters
    }

    /** The stretches of [s] outside its quotes, as query.js's `effectiveSort` walks them: an unclosed quote runs to the end. */
    fun unquoted(s: String): List<IntRange> =
        buildList {
            var i = 0
            while (i < s.length) {
                if (s[i] == '"') {
                    val close = s.indexOf('"', i + 1)
                    if (close == -1) break
                    i = close + 1
                    continue
                }
                val next = s.indexOf('"', i).let { if (it == -1) s.length else it }
                add(i until next)
                i = next
            }
        }

    /** query.js's `effectiveSort`: the value of the last `sort:` outside quotes, or "" when there is none. */
    fun effectiveSort(search: String): String =
        unquoted(search).fold("") { out, r ->
            SORT_TOKEN
                .findAll(search.substring(r))
                .lastOrNull()
                ?.groupValues
                ?.get(1) ?: out
        }

    /** The first year a JavaScript `Date` keeps as written. */
    private const val JS_FULL_YEARS_FROM = 100

    /** `YYYY-MM-DD` as the unix second that bound means in UTC, `until` inclusive, or null if it is not a day. */
    fun dayBound(
        day: String,
        field: String,
    ): Long? {
        val m = DAY_ONLY.matchEntire(day) ?: return null
        val (y, mo, d) = m.destructured
        // query.js's Date reads years 0 to 99 as 1900 to 1999, so its round trip refuses them.
        if (y.toInt() < JS_FULL_YEARS_FROM) return null
        val at = runCatching { LocalDate.of(y.toInt(), mo.toInt(), d.toInt()) }.getOrNull() ?: return null
        val start = at.atStartOfDay(ZoneOffset.UTC).toEpochSecond()
        return if (field != "until") start else at.plusDays(1).atStartOfDay(ZoneOffset.UTC).toEpochSecond() - 1
    }

    /** Every spelling of [tag] worth asking a tag filter for, best first. */
    fun tagValues(tag: String): List<String> {
        if (tag.isEmpty()) return emptyList()
        val lower = tag.lowercase()
        return listOf(tag, lower, lower.take(1).uppercase() + lower.drop(1), tag.uppercase()).distinct()
    }

    /** Every spelling of one NIP-73 scope worth a tag filter's while, canonical first. */
    fun scopeIds(
        field: String,
        value: String,
    ): List<String> {
        if (value.isEmpty()) return emptyList()
        return when {
            field == "site" -> {
                siteIds(value)
            }

            field == "isbn" -> {
                listOf("isbn:${value.replace("-", "")}", "isbn:$value").distinct()
            }

            field == "geo" || field == "doi" -> {
                listOf("$field:${value.lowercase()}", "$field:$value").distinct()
            }

            field == "isan" -> {
                val parts = value.split("-")
                val root = if (parts.size == 8) parts.take(5).joinToString("-") else value
                listOf("isan:${root.uppercase()}", "isan:$root", "isan:${value.uppercase()}", "isan:$value").distinct()
            }

            field == "podcast:publisher" && !value.startsWith("guid:", ignoreCase = true) -> {
                listOf(
                    "podcast:publisher:guid:$value",
                    "podcast:publisher:guid:${value.lowercase()}",
                    "podcast:publisher:$value",
                    "podcast:publisher:${value.lowercase()}",
                ).distinct()
            }

            else -> {
                listOf("$field:$value", "$field:${value.lowercase()}").distinct()
            }
        }
    }

    private sealed interface Segment {
        data class Text(
            val text: String,
        ) : Segment

        data class Key(
            val raw: String,
            val field: String?,
            val pubkey: String,
        ) : Segment

        data class Pointer(
            val tag: String,
            val value: String,
        ) : Segment

        data class Date(
            val field: String,
            val at: Long,
        ) : Segment

        data class Tag(
            val tag: String,
        ) : Segment

        data class Label(
            val value: String,
        ) : Segment

        data class Scope(
            val field: String,
            val value: String,
        ) : Segment

        data class Group(
            val id: String,
        ) : Segment
    }

    /** query.js's `tokenize`: the tokens, and the text between them split at its hashtags. */
    private fun tokenize(s: String): List<Segment> {
        val out = mutableListOf<Segment>()
        var at = 0
        val m = TOKEN.matcher(s)
        while (m.find()) {
            val start = m.start() + m.group("lead").length
            val raw = s.substring(start, m.end())
            val seg: Segment =
                when {
                    m.group("key") != null -> {
                        val pubkey = npubHex(m.group("key")) ?: continue
                        Segment.Key(raw, m.group("who")?.dropLast(1)?.lowercase(), pubkey)
                    }

                    m.group("ptr") != null -> {
                        pointerAsk(m.group("ptr")) ?: continue
                    }

                    m.group("lbl") != null -> {
                        Segment.Label(m.group("lid"))
                    }

                    m.group("ext") != null -> {
                        val field = m.group("ext").dropLast(1).lowercase()
                        if (scopeIds(field, m.group("sid")).isEmpty()) continue
                        Segment.Scope(field, m.group("sid"))
                    }

                    m.group("grp") != null -> {
                        Segment.Group(m.group("gid"))
                    }

                    else -> {
                        val field = m.group("when").dropLast(1).lowercase()
                        Segment.Date(field, dayBound(m.group("day"), field) ?: continue)
                    }
                }
            if (start > at) tagSegments(s.substring(at, start), out)
            out += seg
            at = m.end()
        }
        if (at < s.length) tagSegments(s.substring(at), out)
        return out
    }

    /** The hashtags inside one stretch of plain text, as segments in place; an excluded one (`-#nostr`) stays text, whose word the store excludes. */
    private fun tagSegments(
        chunk: String,
        out: MutableList<Segment>,
    ) {
        var at = 0
        val m = HASHTAG.matcher(chunk)
        while (m.find()) {
            val start = m.start() + m.group(1).length
            if (m.group(1) == "-" && EXCLUDES.containsMatchIn(chunk.substring(maxOf(0, m.start() - 1), start))) continue
            val tag = m.group(2).replace(TRAILING_HYPHENS, "").lowercase()
            if (tag.isEmpty()) continue
            if (start > at) out += Segment.Text(chunk.substring(at, start))
            out += Segment.Tag(tag)
            at = m.end()
        }
        if (at < chunk.length) out += Segment.Text(chunk.substring(at))
    }

    /** What a note, nevent or naddr points at, as the tag that cites it: `e` and an id, or `a` and a `kind:pubkey:d`; null for anything else. */
    fun pointer(raw: String): Pair<String, String>? = pointerAsk(raw)?.let { it.tag to it.value }

    /** `#e` for a note or nevent, `#a` for an naddr's coordinate; null for anything that does not decode to one. */
    private fun pointerAsk(raw: String): Segment.Pointer? {
        val (hrp, bytes) = bech32(raw.lowercase()) ?: return null
        return when (hrp) {
            "note" -> {
                bytes.takeIf { it.size == 32 }?.let { Segment.Pointer("e", it.hex()) }
            }

            "nevent" -> {
                tlv(bytes)
                    ?.firstOrNull { it.first == 0 }
                    ?.second
                    ?.takeIf { it.size == 32 }
                    ?.let { Segment.Pointer("e", it.hex()) }
            }

            "naddr" -> {
                val entries = tlv(bytes) ?: return null
                val author = entries.firstOrNull { it.first == 2 }?.second?.takeIf { it.size == 32 } ?: return null
                val kind = entries.firstOrNull { it.first == 3 }?.second?.takeIf { it.size == 4 } ?: return null
                val d = entries.firstOrNull { it.first == 0 }?.second ?: ByteArray(0)
                Segment.Pointer("a", "${kind.uint32()}:${author.hex()}:${d.decodeToString()}")
            }

            else -> {
                null
            }
        }
    }

    /** An npub's key as hex, or null when its checksum or length is wrong. */
    fun npubHex(raw: String): String? = bech32(raw.lowercase())?.takeIf { (hrp, bytes) -> hrp == "npub" && bytes.size == 32 }?.second?.hex()

    /** A person given as an npub or as a hex key, as hex; null when it is neither. */
    fun observerHex(raw: String): String? = raw.lowercase().takeIf(Hex::isHexKey) ?: npubHex(raw)

    /** An nprofile's key as hex, or null when it does not decode to one. */
    fun nprofileHex(raw: String): String? {
        val (hrp, bytes) = bech32(raw.lowercase()) ?: return null
        if (hrp != "nprofile") return null
        return tlv(bytes)
            ?.firstOrNull { it.first == 0 }
            ?.second
            ?.takeIf { it.size == 32 }
            ?.hex()
    }

    /** A checksummed bech32 string's prefix and bytes; null for anything malformed. */
    private fun bech32(text: String): Pair<String, ByteArray>? {
        val decoded = runCatching { Bech32.decodeBytes(text, false) }.getOrNull() ?: return null
        if (decoded.third != Bech32.Encoding.Bech32) return null
        return decoded.first to decoded.second
    }

    /** Type-length-value entries, or null when an entry runs past the end. */
    private fun tlv(bytes: ByteArray): List<Pair<Int, ByteArray>>? {
        val out = mutableListOf<Pair<Int, ByteArray>>()
        var i = 0
        while (i < bytes.size) {
            if (i + 1 >= bytes.size) return null
            val type = bytes[i].toInt() and 0xff
            val length = bytes[i + 1].toInt() and 0xff
            if (i + 2 + length > bytes.size) return null
            out += type to bytes.copyOfRange(i + 2, i + 2 + length)
            i += 2 + length
        }
        return out
    }

    private fun ByteArray.hex(): String = joinToString("") { "%02x".format(it) }

    private fun ByteArray.uint32(): Long = fold(0L) { acc, b -> (acc shl 8) or (b.toLong() and 0xff) }

    /** The NIP-73 web ids a `site:` value may be written as, canonical first. */
    private fun siteIds(value: String): List<String> {
        val bare = value.replace(FRAGMENT, "")
        if (bare.isEmpty()) return emptyList()
        val typed = if (HAS_SCHEME.containsMatchIn(bare)) listOf(bare) else listOf("https://$bare", "http://$bare")
        val cased =
            typed.flatMap { u ->
                val m = URL_PARTS.matchEntire(u) ?: return@flatMap listOf(u)
                listOf(m.groupValues[1].lowercase() + m.groupValues[2].lowercase() + m.groupValues[3], u)
            }
        return cased.flatMap { u -> listOf(u, if (u.endsWith("/")) u.dropLast(1) else "$u/") }.distinct()
    }

    private fun tagAsks(tags: List<String>): List<String> = tags.flatMap(::tagValues).distinct()

    private fun sideLimit(limit: Int): Int = maxOf(4, Math.round(limit / 4.0).toInt())

    /** The leftover words, with the punctuation a lifted token stranded removed. */
    private fun tidyTerms(s: String): String = jsTrim(ORPHAN.matcher(s).replaceAll("$1").replace(WHITESPACE_RUN, " "))

    /** JavaScript's `trim`, which strips its own whitespace set rather than the JVM's. */
    fun jsTrim(s: String): String = s.replace(EDGE_WHITESPACE, "")

    private fun filter(
        base: Map<String, Any>,
        vararg fields: Pair<String, Any>,
    ): JsonObject = JsonObject((base + fields).mapValues { (_, v) -> json(v) })

    private fun json(v: Any): kotlinx.serialization.json.JsonElement =
        when (v) {
            is Int -> JsonPrimitive(v)
            is Long -> JsonPrimitive(v)
            is String -> JsonPrimitive(v)
            is List<*> -> JsonArray(v.map { json(it!!) })
            else -> error("no JSON form for ${v::class.simpleName}")
        }

    private fun <T> MutableList<T>.addOnce(value: T) {
        if (value !in this) add(value)
    }

    // A comment names its thread's root scope in `I` and its parent's in `i`: one filter per tag.
    private const val COMMENT_KIND = 1111
    private val COMMENT_SCOPE_TAGS = listOf("#I", "#i")
    private const val LABEL_KIND = 1985
    private const val GROUP_META_KIND = 39000
    private const val GROUP_TAG = "#h"

    /** JavaScript's `\s`, which the JVM's `\s` is not: the box splits words where a browser does. */
    const val WS = "\\t\\n\\u000B\\f\\r \\u00A0\\u1680\\u2000-\\u200A\\u2028\\u2029\\u202F\\u205F\\u3000\\uFEFF"
    private const val B32 = "[qpzry9x8gf2tvdw0s3jn54khce6mua7l]"
    private const val NPUB = "npub1$B32{58}"
    private const val POINTER = "(?:note|nevent|naddr)1$B32+"
    private const val YMD = "\\d{4}-\\d{2}-\\d{2}"
    private const val SCOPES = "podcast:item:guid|podcast:publisher|podcast:guid|site|isbn|geo|isan|doi"
    private const val SCOPE_VALUE = "[^$WS]*[^$WS.,;!?]"
    private const val WORD = "\\p{L}\\p{M}\\p{N}_"
    private const val EMOJI = "\\p{IsExtended_Pictographic}\\u200D\\uFE0F"

    private val TOKEN =
        java.util.regex.Pattern.compile(
            "(?<lead>^|[$WS])(?:" +
                "(?<who>(?:from|to):)?(?<key>$NPUB)(?![a-z0-9])" +
                "|to:(?<ptr>$POINTER)(?![a-z0-9])" +
                "|(?<when>(?:since|until):)(?<day>$YMD)(?![\\w-])" +
                "|(?<ext>(?:$SCOPES):)(?<sid>$SCOPE_VALUE)" +
                "|(?<lbl>label:)(?<lid>$SCOPE_VALUE)" +
                "|(?<grp>group:)(?<gid>$SCOPE_VALUE)" +
                ")",
            java.util.regex.Pattern.CASE_INSENSITIVE,
        )
    private val HASHTAG =
        java.util.regex.Pattern
            .compile("(^|[^$WORD])#([$WORD$EMOJI-]+)")
    private val EXCLUDES = Regex("(?:^|[$WS])-\\z")
    private val ORPHAN =
        java.util.regex.Pattern
            .compile("(^|[$WS])[^$WORD$EMOJI#\"-]+(?=[$WS]|\\z)")
    private val SORT_TOKEN = Regex("(?:^|[$WS])sort:([^$WS]+)")
    private val TRAILING_HYPHENS = Regex("-+\\z")
    private val WHITESPACE_RUN = Regex("[$WS]+")
    private val EDGE_WHITESPACE = Regex("^[$WS]+|[$WS]+\\z")
    private val DAY_ONLY = Regex("^(\\d{4})-(\\d{2})-(\\d{2})\\z")
    private val FRAGMENT = Regex("#.*\\z", RegexOption.DOT_MATCHES_ALL)
    private val HAS_SCHEME = Regex("^[a-z][a-z0-9+.-]*://", RegexOption.IGNORE_CASE)
    private val URL_PARTS = Regex("^([a-z][a-z0-9+.-]*://)([^/]*)(.*)\\z", setOf(RegexOption.IGNORE_CASE, RegexOption.DOT_MATCHES_ALL))
}
