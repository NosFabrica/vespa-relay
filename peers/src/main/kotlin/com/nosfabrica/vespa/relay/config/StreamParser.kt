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
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer

/** One `streams { }` entry: where its relays come from, what it asks them, and when it asks again. */
internal object StreamParser {
    /** One `streams { }` entry. Retired keys are refused first, since their message says more than "unknown". */
    fun parse(
        name: String,
        s: Config,
        relaySourceDefaults: RelaySourceDefaults,
    ): SyncStream {
        val where = "stream '$name'"
        refuseRetired(s, where, RETIRED_STREAM_KEYS)
        val urls = if (s.hasPath("urls")) normalizeUrls(name, s.getStringList("urls")) else emptyList()
        val dir = SyncDirection.parse(if (s.hasPath("dir")) s.getString("dir") else "down")
        val discovery = RelaySourceParser.parseDiscovery(name, s, relaySourceDefaults)
        requireOneRelayList(name, s, discovery, urls, dir)

        val filter = FilterParser.parse(s.getConfig("filter"))
        val deleteMissing = parseDeleteMissing(name, s)
        val negentropySyncThePastSeconds = s.period(where, "negentropySyncThePastSeconds")
        val refetchThePastSeconds = s.period(where, "refetchThePastSeconds")
        warnRefetchInsideAudit(name, negentropySyncThePastSeconds, refetchThePastSeconds)
        val negentropyTiers = parseTiers(name, s, "negentropy", "negentropySyncThePastSeconds", negentropySyncThePastSeconds)
        val refetchTiers = parseTiers(name, s, "refetch", "refetchThePastSeconds", refetchThePastSeconds)
        if (discovery == null) {
            val discoveryOnly = RelaySourceParser.DISCOVERY_KEYS.filter { s.hasPath(it) }
            require(discoveryOnly.isEmpty()) {
                "router: stream '$name' sets ${discoveryOnly.joinToString { "`$it`" }}, which only a `relaySource` " +
                    "stream reads — on a stream of static `urls` it would do nothing"
            }
        }
        refuseUnknownKeys(s, where, STREAM_KEYS + RelaySourceParser.DISCOVERY_KEYS)
        if (deleteMissing != DeleteMissing.OFF) requireRetractionLicence(name, discovery, negentropySyncThePastSeconds, negentropyTiers)
        return SyncStream(
            name = name,
            dir = dir,
            filter = filter,
            urls = urls,
            trusted = s.hasPath("trusted") && s.getBoolean("trusted"),
            discovery = discovery,
            deleteMissing = deleteMissing,
            ownedKinds = parseOwnedKinds(name, s, filter, deleteMissing),
            refetchThePastSeconds = refetchThePastSeconds,
            negentropyTiers = negentropyTiers,
            refetchTiers = refetchTiers,
            healContent = s.hasPath("healContent") && s.getBoolean("healContent"),
            healRetractions = s.hasPath("healRetractions") && s.getBoolean("healRetractions"),
            negentropySyncThePastSeconds = negentropySyncThePastSeconds,
            refetchConcurrency = s.intAtLeast(where, "refetchConcurrency", 1),
            negentropyConcurrency = s.intAtLeast(where, "negentropyConcurrency", 1),
            maxLiveConcurrency = s.intAtLeast(where, "maxLiveConcurrency", 1),
            visitConcurrency = s.intAtLeast(where, "visitConcurrency", 1),
        )
    }

    /** A stream's relays come from `urls` or from a `relaySource`, exactly one, and a discovered list only pulls down. */
    private fun requireOneRelayList(
        name: String,
        s: Config,
        discovery: RelayDiscoveryConfig?,
        urls: List<NormalizedRelayUrl>,
        dir: SyncDirection,
    ) {
        require(discovery != null || s.hasPath("urls")) {
            "router: stream '$name' has neither `urls` nor a `relaySource` list"
        }
        require(discovery == null || urls.isEmpty()) {
            "router: stream '$name' cannot mix `relaySource` with static `urls` — split them into two streams"
        }
        require(discovery == null || dir == SyncDirection.DOWN) {
            "router: stream '$name' has a `relaySource`, which only pulls down — set dir = \"down\""
        }
    }

    /** Said, not refused: a re-fetch at or inside the audit re-downloads what the reconcile would compare for the difference. */
    private fun warnRefetchInsideAudit(
        name: String,
        negentropy: Long?,
        refetch: Long?,
    ) {
        if (negentropy == null || refetch == null || refetch > negentropy) return
        System.err.println(
            "router: stream '$name' re-fetches the past every ${refetch}s but negentropy-syncs it every ${negentropy}s — " +
                "the re-fetch pages the whole history the reconcile was about to compare for the difference alone, so " +
                "the reconcile can never be the cheaper path",
        )
    }

    /** The comparison runs as the pool's audit, so it needs a relay list, the audit clock, and an owner per ask. */
    private fun requireRetractionLicence(
        name: String,
        discovery: RelayDiscoveryConfig?,
        negentropySyncThePastSeconds: Long?,
        negentropyTiers: List<SyncTier>,
    ) {
        require(negentropyTiers.isEmpty()) {
            "router: stream '$name' sets deleteMissing with `negentropy` bands — the retraction comparison always " +
                "covers the whole ask, so it has one clock. Set `negentropySyncThePastSeconds` in place of the list"
        }
        requireNotNull(discovery) {
            "router: stream '$name' sets deleteMissing without a `relaySource` — the retraction " +
                "comparison runs as the pool's audit, over asks a scan paired with their owners"
        }
        require(negentropySyncThePastSeconds != null) {
            "router: stream '$name' sets deleteMissing without `negentropySyncThePastSeconds` — " +
                "the retraction comparison IS that reconcile, and that knob is its clock"
        }
        // The delete's licence is per (relay, provider), so every source must bind `authors`.
        discovery.sources.forEach { source ->
            require(source.selects.isNotEmpty() && source.selects.all { it.bindings.containsKey("authors") }) {
                "router: stream '$name' sets deleteMissing but a relaySource select binds no `authors` — " +
                    "the retraction only ever judges a (relay, provider) pairing, and a select without an " +
                    "`authors` binding produces an unbound ask that would judge every provider at once. " +
                    "Add `authors = <tag slot>` to every select on this stream"
            }
        }
    }

    /** Advisory: a kind deleted here and mirrored there is re-mirrored and re-deleted every audit. */
    fun warnRetractionOverlaps(streams: List<SyncStream>) {
        for (retracting in streams.filter { it.deleteMissing != DeleteMissing.OFF }) {
            for (other in streams) {
                if (other.name == retracting.name) continue
                val overlap =
                    retracting.ownedKinds intersect
                        other.filter.kinds
                            .orEmpty()
                            .toSet()
                if (overlap.isNotEmpty()) {
                    System.err.println(
                        "router: stream '${retracting.name}' deletes kind(s) $overlap that stream '${other.name}' also mirrors — " +
                            "a retracted record can be re-mirrored there and re-deleted on every audit",
                    )
                }
            }
        }
    }

    /** A stream's `urls`; one that does not parse refuses the config, since skipping it drops a relay the operator named. */
    private fun normalizeUrls(
        stream: String,
        raw: List<String>,
    ): List<NormalizedRelayUrl> {
        val invalid = raw.filter { RelayUrlNormalizer.normalizeOrNull(it) == null }
        require(invalid.isEmpty()) {
            "router: stream '$stream' has `urls` entries that are not relay urls: ${invalid.joinToString { "'$it'" }}"
        }
        return raw.map { RelayUrlNormalizer.normalizeOrNull(it)!! }
    }

    /**
     * One stream's age bands under [key], youngest-first. Each entry is `{ maxAge, every }`:
     * `maxAge` is the band's older edge in seconds before now, omitted on the last to mean the
     * corpus floor, and `every` is how stale that band may get.
     *
     * Refuses the list alongside [scalarKey] rather than merging them. The two say the same
     * thing at different resolutions, and picking one silently would leave a config whose
     * schedule is not the one it reads like — the failure this whole structure exists to avoid.
     */
    private fun parseTiers(
        stream: String,
        s: Config,
        key: String,
        scalarKey: String,
        scalar: Long?,
    ): List<SyncTier> {
        if (!s.hasPath(key)) return emptyList()
        require(scalar == null) {
            "router: stream '$stream' sets both `$key` and `$scalarKey` — they are the same schedule at " +
                "different resolutions. Keep `$key` and drop `$scalarKey`, or the other way around"
        }
        val tiers =
            s.getConfigList(key).mapIndexed { i, t ->
                val where = "stream '$stream' `$key`[$i]"
                require(t.hasPath("every")) { "router: $where has no `every` — a band with no cadence is never due" }
                refuseUnknownKeys(t, where, setOf("every", "maxAge"))
                SyncTier(
                    maxAgeSeconds = t.longAtLeast(where, "maxAge", 1L),
                    everySeconds = t.tierEvery(where, key),
                )
            }
        require(tiers.isNotEmpty()) { "router: stream '$stream' has an empty `$key` — remove the key to schedule nothing" }
        // Youngest-first and strictly widening, because each band's newer edge IS the previous
        // band's older one. Out of order, the bands would overlap or leave a hole, and a hole in
        // the middle of the past is invisible: every band reports itself verified.
        tiers.dropLast(1).forEachIndexed { i, t ->
            requireNotNull(t.maxAgeSeconds) {
                "router: stream '$stream' `$key`[$i] omits `maxAge`, which means the corpus floor — only the " +
                    "last band may, since nothing older is left for the bands after it"
            }
        }
        tiers.zipWithNext().forEachIndexed { i, (a, b) ->
            require(b.maxAgeSeconds == null || b.maxAgeSeconds > a.maxAgeSeconds!!) {
                "router: stream '$stream' `$key` must run youngest-first, each `maxAge` larger than the last — " +
                    "`$key`[$i] reaches ${a.maxAgeSeconds}s back but `$key`[${i + 1}] only ${b.maxAgeSeconds}s"
            }
        }
        return tiers
    }

    /** `deleteMissing = false | "dryRun" | true`. */
    private fun parseDeleteMissing(
        stream: String,
        s: Config,
    ): DeleteMissing {
        if (!s.hasPath("deleteMissing")) return DeleteMissing.OFF
        val raw = s.getValue("deleteMissing").unwrapped()
        val mode =
            when (raw) {
                false -> {
                    DeleteMissing.OFF
                }

                true -> {
                    DeleteMissing.ON
                }

                "dryRun", "dryrun" -> {
                    DeleteMissing.DRY_RUN
                }

                else -> {
                    throw IllegalArgumentException(
                        "router: stream '$stream' has deleteMissing = '$raw' — expected true, false, or \"dryRun\"",
                    )
                }
            }
        return mode
    }

    /**
     * The kinds the upstreams are authoritative for. Required, non-empty and a subset of the
     * filter's kinds when `deleteMissing` is on; refused when it is off.
     */
    private fun parseOwnedKinds(
        stream: String,
        s: Config,
        filter: Filter,
        deleteMissing: DeleteMissing,
    ): Set<Int> {
        val declared = if (s.hasPath("ownedKinds")) s.getIntList("ownedKinds").map { it.toInt() }.toSet() else null
        if (deleteMissing == DeleteMissing.OFF) {
            require(declared == null) {
                "router: stream '$stream' sets ownedKinds without deleteMissing — remove one. " +
                    "A licence to delete sitting in a stream that does not delete is a trap for whoever turns it on"
            }
            return emptySet()
        }
        require(!declared.isNullOrEmpty()) {
            "router: stream '$stream' sets deleteMissing but no ownedKinds. " +
                "Name the kinds its upstreams are the source of truth for — e.g. ownedKinds = [30382] — " +
                "because every other kind in the filter would otherwise be deleted for being absent from a relay " +
                "that was never supposed to serve it"
        }
        // A kind-less filter is every kind, so the set deletion must not touch would have no shape.
        val streamKinds =
            requireNotNull(filter.kinds) {
                "router: stream '$stream' sets deleteMissing on a filter with no `kinds` — " +
                    "it would own some kinds and delete from an open-ended rest. List the kinds it mirrors"
            }
        val stray = declared - streamKinds.toSet()
        require(stray.isEmpty()) {
            "router: stream '$stream' owns kind(s) ${stray.sorted()} that its filter never asks for " +
                "(filter kinds: ${streamKinds.sorted()}) — nothing would ever be compared, let alone deleted"
        }
        return declared
    }

    /** A scalar re-check period, at least [MIN_PERIOD_SECONDS]: shorter is a re-walk loop, not a schedule. */
    private fun Config.period(
        where: String,
        path: String,
    ): Long? {
        if (!hasPath(path)) return null
        val value = getLong(path)
        require(value >= MIN_PERIOD_SECONDS) {
            "router: $where has `$path = $value` — it must be at least $MIN_PERIOD_SECONDS; a shorter period is a " +
                "re-walk loop, not a schedule (a band that should be audited on every visit is a tier list's `every = 0`)"
        }
        return notPastMax(where, path, value)
    }

    /**
     * A tier's cadence. Any length is honoured, and 0 means every visit; a re-fetch at 0 re-pages the whole
     * band on every visit and never accumulates coverage, so only the audit may ask for it.
     */
    private fun Config.tierEvery(
        where: String,
        key: String,
    ): Long {
        val value = getLong("every")
        require(value >= 0) { "router: $where has `every = $value` — a cadence cannot be negative" }
        require(value > 0 || key != "refetch") {
            "router: $where has `every = 0` — a re-fetch due on every visit re-pages the whole band each time and " +
                "never finishes; give it a period"
        }
        return notPastMax(where, "every", value)
    }

    /** The shortest re-check period a scalar accepts; a tier list carries anything shorter. */
    private const val MIN_PERIOD_SECONDS = 3_600L

    private const val RENAMED_TO_NEGENTROPY_SYNC =
        "renamed to negentropySyncThePastSeconds (it clocks the reconcile of the whole past, against relays that " +
            "answer a NEG-OPEN). Rename the key"

    private val RETIRED_STREAM_KEYS =
        mapOf(
            "sync" to
                "gone with the transport choice. Every stream is visited the same way: page forward from the band's " +
                "edge, live-tail, and re-check the past on `negentropySyncThePastSeconds` (reconcile) and " +
                "`refetchThePastSeconds` (re-fetch)",
            "auditSeconds" to RENAMED_TO_NEGENTROPY_SYNC,
            "verifySeconds" to RENAMED_TO_NEGENTROPY_SYNC,
            "authorsPerLeg" to
                "gone with the cycle engine. The pool makes one ask per bound author, which is what authorsPerLeg = 1 " +
                "configured; other values invalidated bands",
            "catchUpConcurrency" to
                "removed: a catch-up runs inside a visit, which walks its legs one at a time, so `visitConcurrency` " +
                "already bounds it. Lower `visitConcurrency` instead",
            "concurrency" to
                "gone with the cycle engine. The dial width is this stream's own `visitConcurrency`, and the pool " +
                "runs the sum of them",
            "recycleSeconds" to
                "gone with the cycle engine. The pool has no laps: revisits are paced per relay by recent yield, and " +
                "`refreshSeconds` paces rediscovery",
        )

    private val STREAM_KEYS =
        setOf(
            "urls",
            "dir",
            "filter",
            "trusted",
            "deleteMissing",
            "ownedKinds",
            "healContent",
            "healRetractions",
            "negentropySyncThePastSeconds",
            "refetchThePastSeconds",
            "negentropy",
            "refetch",
            "refetchConcurrency",
            "negentropyConcurrency",
            "maxLiveConcurrency",
            "visitConcurrency",
        )
}
