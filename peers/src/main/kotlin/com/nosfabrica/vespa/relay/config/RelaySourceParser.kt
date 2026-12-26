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
import com.vitorpamplona.quartz.nip66RelayMonitor.discovery.RelayDiscoveryEvent
import java.util.regex.PatternSyntaxException

/** A relay list as either process declares it: the scans and their selects, what gates them, and the urls it excludes. */
internal object RelaySourceParser {
    /** The `relaySource = [ ... ]` list plus the stream-level knobs pacing its discovery. */
    fun parseDiscovery(
        stream: String,
        s: Config,
        defaults: RelaySourceDefaults,
    ): RelayDiscoveryConfig? {
        if (!s.hasPath("relaySource")) return null
        val where = "stream '$stream'"
        val sources = s.getConfigList("relaySource").map { parseRelaySource(stream, it) }
        require(sources.isNotEmpty()) { "router: stream '$stream' has an empty `relaySource` list" }
        val gatedBy =
            if (s.hasPath("gatedBy")) {
                s.getConfigList("gatedBy").map { parseRelaySource(stream, it, what = "gatedBy") }.also {
                    require(it.isNotEmpty()) {
                        "router: stream '$stream' has an empty `gatedBy` — leave it off to gate on nothing, since " +
                            "an empty list and no list would otherwise be the same text for opposite intents"
                    }
                }
            } else {
                emptyList()
            }
        // Said, not refused: which tag and value constitute a vouching is the operator's knowledge.
        if (gatedBy.isEmpty()) {
            System.err.println(
                "router: stream '$stream' has no `gatedBy` — every url its relaySource names will be dialled, " +
                    "and a relay list is as writable as the event carrying it. Right where the sources are " +
                    "already somebody's vetted list; otherwise gate the stream.",
            )
        }
        return RelayDiscoveryConfig(
            sources = sources,
            gatedBy = gatedBy,
            refreshSeconds = s.longAtLeast(where, "refreshSeconds", 60L) ?: defaults.refreshSeconds,
            exclude = if (s.hasPath("exclude")) parseExcludes(where, s.getStringList("exclude")) else RelayExcludes.NONE,
            maxRelaysPerList = s.intAtLeast(where, "maxRelaysPerList", 1),
        )
    }

    /** One `{ select = [ ], filter = { } }` entry, for a stream's `relaySource` and its `gatedBy` alike. */
    fun parseRelaySource(
        stream: String,
        s: Config,
        what: String = "relaySource",
    ): RelaySource {
        val where = "stream '$stream' $what entry"
        refuseRetired(s, where, RETIRED_SOURCE_KEYS)
        require(s.hasPath("filter")) { "router: stream '$stream' has a $what entry with no `filter { }`" }
        val filter = FilterParser.parse(s.getConfig("filter"))
        val kinds = filter.kinds
        require(!kinds.isNullOrEmpty()) { "router: stream '$stream' $what filter needs `kinds`" }
        // NIP-66 fixes the url in a 30166's `d` tag; nothing else about its tags is ours to read.
        val isNip66Record = kinds == listOf(RelayDiscoveryEvent.KIND)
        require(!(s.hasPath("maxAgeSeconds") && (filter.since != null || filter.until != null))) {
            "router: stream '$stream' bounds a $what entry with BOTH `maxAgeSeconds` and since/until — they are " +
                "two spellings of one bound and the relative one wins, so the absolute one would be read by a " +
                "human and by nothing else"
        }
        // Only replaceable and addressable kinds may be scanned whole. Checked on what was written.
        val narrowed =
            filter.limit != null || filter.since != null || filter.authors != null || filter.ids != null || s.hasPath("maxAgeSeconds")
        require(narrowed || kinds.all { isBoundedKind(it) }) {
            "router: stream '$stream' $what filter ${kinds.joinToString("/")} scans a regular kind unbounded — " +
                "add `limit` (the bound that stays meaningful on a repeating cycle), `maxAgeSeconds`, `since` or " +
                "`authors`, or it would load every matching event in the store at once"
        }

        val selects =
            if (s.hasPath("select")) {
                s.getConfigList("select").map { parseRelaySelect(stream, it) }.also {
                    require(it.isNotEmpty()) { "router: stream '$stream' has a $what entry with an empty `select`" }
                }
            } else {
                require(isNip66Record) {
                    "router: stream '$stream' has a $what entry over kinds ${kinds.joinToString("/")} with no " +
                        "`select` — only kind ${RelayDiscoveryEvent.KIND} has its url fixed by the protocol " +
                        "(the `d` tag); say where the urls sit"
                }
                listOf(RelaySelect(kind = RelayDiscoveryEvent.KIND, tag = "d", urlIndex = 1))
            }
        refuseUnknownKeys(s, where, setOf("filter", "select", "maxAgeSeconds", "refreshSeconds"))
        return RelaySource(
            selects = selects,
            filter = filter,
            maxAgeSeconds = s.longAtLeast(where, "maxAgeSeconds", 60L),
            refreshSeconds = s.longAtLeast(where, "refreshSeconds", 10L),
        )
    }

    /** One `{ kind = ..., tag = ..., index = ..., where = [ ] }` entry of a source's `select` list. */
    private fun parseRelaySelect(
        stream: String,
        s: Config,
    ): RelaySelect {
        require(!(s.hasPath("index") && s.hasPath("relay"))) {
            "router: stream '$stream' has a select with both `index` and `relay` — they name the same slot, write one"
        }
        // `index = N` is the original spelling of `relay = N`.
        val index =
            when {
                s.hasPath("relay") -> s.getInt("relay")
                s.hasPath("index") -> s.getInt("index")
                else -> 1
            }
        require(index >= 1) {
            "router: stream '$stream' has a select with index $index — element 0 is the tag name, so the url is at 1 or later"
        }
        require(!(s.hasPath("marker") && s.hasPath("where"))) {
            "router: stream '$stream' has a select with both `marker` and `where` — `marker` is sugar for a `where`, write one or the other"
        }
        val where =
            when {
                s.hasPath("where") -> s.getConfigList("where").map { parseTagCondition(stream, index, it) }
                s.hasPath("marker") -> markerSugar(stream, index, s.getString("marker"))
                else -> emptyList()
            }
        refuseUnknownKeys(s, "stream '$stream' select", SELECT_KEYS, ::isBindable)
        return RelaySelect(
            kind = if (s.hasPath("kind")) s.getInt("kind") else null,
            tag = if (s.hasPath("tag")) s.getString("tag").trim().takeIf { it.isNotEmpty() } else null,
            urlIndex = index,
            where = where,
            bindings = parseBindings(stream, s),
        )
    }

    /** The fields a select may bind; with [SELECT_KEYS], every key a select may hold. */
    private val BINDABLE = setOf("authors", "ids", "kinds")

    private fun isBindable(key: String) = key in BINDABLE || FilterParser.isTagFilter(key)

    /**
     * Which tag slot feeds which filter field. A value is an Int (that element of the tag) or
     * `"pubkey"`/`"id"` for the scanned event's own.
     */
    private fun parseBindings(
        stream: String,
        s: Config,
    ): Map<String, BindingSlot> {
        val out = LinkedHashMap<String, BindingSlot>()
        for (entry in s.root().keys) {
            if (!isBindable(entry)) continue
            // Quoted: unquoted, a `#p` key is a HOCON path expression and `#` starts a comment.
            val v = s.getValue(quote(entry)).unwrapped()
            val slot =
                when (v) {
                    is Number -> {
                        val i = v.toInt()
                        require(i >= 1) {
                            "router: stream '$stream' binds `$entry` to tag element $i — element 0 is the tag name, so a value is at 1 or later"
                        }
                        BindingSlot.OfTag(i)
                    }

                    "pubkey" -> {
                        BindingSlot.EventPubkey
                    }

                    "id" -> {
                        BindingSlot.EventId
                    }

                    else -> {
                        throw IllegalArgumentException(
                            "router: stream '$stream' binds `$entry` to '$v' — expected a tag element number, or \"pubkey\"/\"id\" for the scanned event's own",
                        )
                    }
                }
            out[entry] = slot
        }
        return out
    }

    /**
     * NIP-65's rule spelled as a `where`: keep tags marked the asked-for side, marked empty, or
     * too short to carry a marker, since an unmarked `r` tag is read and write.
     */
    private fun markerSugar(
        stream: String,
        urlIndex: Int,
        raw: String,
    ): List<TagCondition> =
        when (val v = raw.trim().lowercase()) {
            "write", "read" -> {
                listOf(
                    TagCondition(index = urlIndex + 1, equals = v),
                    TagCondition(index = urlIndex + 1, equals = ""),
                    TagCondition(maxSize = urlIndex + 1),
                )
            }

            "any", "both", "all" -> {
                emptyList()
            }

            else -> {
                error("router: stream '$stream' has an unknown relaySource marker '$v' (expected write / read / any)")
            }
        }

    /** One `{ index = ..., equals = ..., minSize = ..., maxSize = ... }` entry of a select's `where` list. */
    private fun parseTagCondition(
        stream: String,
        urlIndex: Int,
        c: Config,
    ): TagCondition {
        refuseUnknownKeys(c, "stream '$stream' where entry", setOf("index", "equals", "minSize", "maxSize"))
        val index = if (c.hasPath("index")) c.getInt("index") else null
        val equals = if (c.hasPath("equals")) c.getString("equals") else null
        val minSize = if (c.hasPath("minSize")) c.getInt("minSize") else null
        val maxSize = if (c.hasPath("maxSize")) c.getInt("maxSize") else null
        require(equals != null || minSize != null || maxSize != null) {
            "router: stream '$stream' has a where entry with no predicate — set `equals` (with `index`), `minSize`, or `maxSize`"
        }
        require((equals == null) == (index == null)) {
            "router: stream '$stream' has a where entry with `index` and `equals` apart — they only mean something together"
        }
        require(index == null || index >= 0) {
            "router: stream '$stream' has a where entry with a negative index"
        }
        // A bound the url at urlIndex cannot fit under can never match.
        require(maxSize == null || maxSize >= urlIndex + 1) {
            "router: stream '$stream' has a where entry with maxSize $maxSize, but the url at index $urlIndex already needs ${urlIndex + 1} elements — it can never match"
        }
        require(minSize == null || maxSize == null || minSize <= maxSize) {
            "router: stream '$stream' has a where entry with minSize $minSize > maxSize $maxSize — it can never match"
        }
        // equals demands the element exist, so its index has to fit under the entry's own maxSize.
        require(equals == null || maxSize == null || index!! < maxSize) {
            "router: stream '$stream' has a where entry whose equals at index $index needs ${index!! + 1} elements but maxSize is $maxSize — it can never match"
        }
        // A minSize the url already guarantees is always true, which silently disables the OR list.
        require(minSize == null || minSize > urlIndex + 1) {
            "router: stream '$stream' has a where entry with minSize $minSize, which the url at index $urlIndex already guarantees — it matches every tag"
        }
        return TagCondition(index = index, equals = equals, minSize = minSize, maxSize = maxSize)
    }

    /** Replaceable (0, 3, 10000-19999) and addressable (30000-39999) kinds hold one event per author. */
    private fun isBoundedKind(kind: Int): Boolean = kind == 0 || kind == 3 || kind in 10_000..19_999 || kind in 30_000..39_999

    /** Compiled here so a broken entry refuses the config naming its owner, not mid-cycle; an exclude that failed open would dial what it forbids. */
    fun parseExcludes(
        where: String,
        raw: List<String>,
    ): RelayExcludes {
        val invalid = ArrayList<String>()
        val parsed =
            try {
                RelayExcludes.parse(raw) { invalid += it }
            } catch (e: PatternSyntaxException) {
                throw IllegalArgumentException("router: $where has an exclude entry that does not compile as a regex — ${e.message}")
            }
        require(invalid.isEmpty()) {
            "router: $where has exclude entries that are neither a relay url nor a regex: ${invalid.joinToString { "'$it'" }}"
        }
        return parsed
    }

    private val RETIRED_SOURCE_KEYS =
        mapOf(
            "certified" to
                "gone: it could only ever mean a fresh prime from our own monitor. Write the gate as a stream-level " +
                "`gatedBy = [ { filter = { \"kinds\": [${RelayDiscoveryEvent.KIND}], \"#l\": [\"prime\"] } } ]`, " +
                "naming whatever tag and value the monitor you trust writes",
            "resultsFilteredBy" to
                "renamed to `gatedBy` and moved beside `exclude` on the stream, because which urls may be dialled is " +
                "not a property of how one was discovered",
        )

    /** The stream keys [parseDiscovery] reads, and so only on a stream with a `relaySource`. */
    val DISCOVERY_KEYS = setOf("relaySource", "gatedBy", "refreshSeconds", "exclude", "maxRelaysPerList")

    private val SELECT_KEYS = setOf("kind", "tag", "relay", "index", "marker", "where")
}
