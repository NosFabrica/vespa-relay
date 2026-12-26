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
package com.nosfabrica.vespa.relay.sync

import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.SyncCoverage
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonObjectBuilder
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.booleanOrNull
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.contentOrNull
import kotlinx.serialization.json.intOrNull
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.long
import kotlinx.serialization.json.longOrNull
import kotlinx.serialization.json.put

/**
 * The `SYNC_STATE_FILE` document, to and from what [SyncBands] holds: coverage nested stream, filter, relay,
 * and one `#` section per kind of clock or verdict. An entry too damaged to stand for anything is skipped.
 */
internal object SyncBandsFormat {
    class Document(
        /** Coverage key to its bands, the relays the fold hides left out. */
        val coverage: Map<String, Map<SyncCoverage.BandKey, SyncCoverage.Band>>,
        val asks: AskLedger.Persisted,
        val unownedSince: Map<SyncBands.Held, Long>,
        /** Pre-stream keys [read] skipped: they name no stream, so nothing can ever claim them. */
        val flatKeys: Int = 0,
    )

    /**
     * The band-clock section's key in the state file. `#` cannot start a HOCON key that
     * reaches us as a stream name, so it can never collide with one.
     */
    private const val BAND_CLOCKS = "#bandClocks"

    /** Where the impossible bands are written, beside [BAND_CLOCKS] and out of the url namespace. */
    private const val CANNOT_RECONCILE = "#cannotReconcile"

    /** Where the unreadable asks are written, beside [CANNOT_RECONCILE]. */
    private const val UNREADABLE = "#unreadable"

    /** Where the audit backoffs are written, beside [CANNOT_RECONCILE]. */
    private const val INCOMPLETE_AUDITS = "#incompleteAudits"

    /** Where the unowned clocks are written, out of the stream namespace like the others. */
    private const val UNOWNED_SINCE = "#unownedSince"

    /** The file's root read back, nothing kept of it when any part throws. */
    fun read(root: JsonObject): Document {
        val coverage = LinkedHashMap<String, Map<SyncCoverage.BandKey, SyncCoverage.Band>>()
        val verified = LinkedHashMap<AskKey, Long>()
        val cannot = LinkedHashMap<AskKey, AskLedger.CannotReconcile>()
        val unreadable = LinkedHashMap<AskKey, AskLedger.Unreadable>()
        val incomplete = LinkedHashMap<AskKey, AskLedger.IncompleteAudits>()
        val unowned = LinkedHashMap<SyncBands.Held, Long>()
        var flatKeys = 0
        root.forEach { (streamOrFlatKey, v) ->
            val o = v.jsonObject
            if (streamOrFlatKey == BAND_CLOCKS) {
                readByKey(o) { key, ts -> ts.jsonPrimitive.longOrNull?.let { verified[key] = it } }
                return@forEach
            }
            if (streamOrFlatKey == UNOWNED_SINCE) {
                o.forEach { (key, byFilter) ->
                    byFilter.jsonObject.forEach { (filter, byRelay) ->
                        byRelay.jsonObject.forEach { (relay, ts) ->
                            ts.jsonPrimitive.longOrNull?.let { unowned[SyncBands.Held(key, filter, relay)] = it }
                        }
                    }
                }
                return@forEach
            }
            if (streamOrFlatKey == CANNOT_RECONCILE) {
                readByKey(o) { key, entry -> cannotOf(entry.jsonObject)?.let { cannot[key] = it } }
                return@forEach
            }
            if (streamOrFlatKey == UNREADABLE) {
                readByKey(o) { key, entry -> unreadableOf(entry.jsonObject)?.let { unreadable[key] = it } }
                return@forEach
            }
            if (streamOrFlatKey == INCOMPLETE_AUDITS) {
                readByKey(o) { key, entry -> incompleteOf(entry.jsonObject)?.let { incomplete[key] = it } }
                return@forEach
            }
            // Told apart by shape: a filter is serialised JSON and can never be named `min`.
            if (o["min"] != null) {
                flatKeys++
                return@forEach
            }
            val restored = LinkedHashMap<SyncCoverage.BandKey, SyncCoverage.Band>()
            o.forEach { (filter, byRelay) ->
                byRelay.jsonObject.forEach { (relay, band) ->
                    bandOf(band.jsonObject)?.let { restored[SyncCoverage.BandKey(relay, filter)] = it }
                    band.jsonObject["verifiedAt"]?.jsonPrimitive?.longOrNull?.let {
                        verified[AskKey(streamOrFlatKey, filter, relay)] = it
                    }
                }
            }
            coverage[streamOrFlatKey] = restored
        }
        return Document(coverage, AskLedger.Persisted(verified, cannot, unreadable, incomplete), unowned, flatKeys)
    }

    /** The whole document. */
    fun write(doc: Document): JsonObject =
        buildJsonObject {
            doc.coverage.forEach { (stream, bands) ->
                val byFilter = LinkedHashMap<String, LinkedHashMap<String, SyncCoverage.Band>>()
                bands.forEach { (k, band) -> byFilter.getOrPut(k.filter) { LinkedHashMap() }[k.relay] = band }
                // A stream that has only asked, or whose every relay is folded, gets no empty husk.
                if (byFilter.isEmpty()) return@forEach
                put(
                    stream,
                    buildJsonObject {
                        byFilter.forEach { (filter, byRelay) ->
                            put(
                                filter,
                                buildJsonObject {
                                    byRelay.forEach { (relay, band) ->
                                        put(relay, bandOf(band, doc.asks.verified[AskKey(stream, filter, relay)]))
                                    }
                                },
                            )
                        }
                    },
                )
            }
            // A band's coverage is the stream's whole filter, so no per-band object exists to carry its `verifiedAt`.
            putByKey(BAND_CLOCKS, doc.asks.verified.filterKeys { it.band.isNotEmpty() }) { JsonPrimitive(it) }
            // Apart from the coverage: a band negentropy cannot walk may hold none.
            putByKey(CANNOT_RECONCILE, doc.asks.cannotReconcile) { cannotOf(it) }
            putByKey(UNREADABLE, doc.asks.unreadable) { unreadableOf(it) }
            putByKey(INCOMPLETE_AUDITS, doc.asks.incompleteAudits) { incompleteOf(it) }
            putUnownedSince(doc.unownedSince)
        }

    /** One band, as it is written. */
    fun bandOf(
        band: SyncCoverage.Band,
        verifiedAt: Long?,
    ): JsonObject =
        buildJsonObject {
            // The outer edges across every kind, so a build without per-kind spans still parses it.
            put("min", band.minCreatedAt)
            put("max", band.maxCreatedAt)
            put("complete", band.complete)
            put("fullAt", band.fullAt)
            verifiedAt?.let { put("verifiedAt", it) }
            put(
                "spans",
                buildJsonObject {
                    band.spans.forEach { (kind, span) ->
                        put(
                            kind.toString(),
                            buildJsonObject {
                                put("min", span.min)
                                put("max", span.max)
                                put("complete", span.complete)
                            },
                        )
                    }
                },
            )
        }

    /** One band as it is written, or null for an entry too damaged to restore. */
    private fun bandOf(o: JsonObject): SyncCoverage.Band? {
        val spans = runCatching { spansOf(o) }.getOrNull()?.takeIf { it.isNotEmpty() } ?: return null
        return SyncCoverage.Band(
            spans,
            o["fullAt"]?.jsonPrimitive?.longOrNull ?: 0L,
        )
    }

    /**
     * The per-kind spans. A band written before spans existed is read as one span over
     * [SyncCoverage.ALL_KINDS], and a span without `complete` inherits the band's.
     */
    private fun spansOf(o: JsonObject): Map<Int, SyncCoverage.Span> {
        val bandComplete = o["complete"]?.jsonPrimitive?.booleanOrNull ?: false
        o["spans"]?.jsonObject?.let { spans ->
            return spans.entries.associate { (kind, v) ->
                val span = v.jsonObject
                kind.toInt() to
                    SyncCoverage.Span(
                        span.getValue("min").jsonPrimitive.long,
                        span.getValue("max").jsonPrimitive.long,
                        span["complete"]?.jsonPrimitive?.booleanOrNull ?: bandComplete,
                    )
            }
        }
        return mapOf(
            SyncCoverage.ALL_KINDS to
                SyncCoverage.Span(
                    o.getValue("min").jsonPrimitive.long,
                    o.getValue("max").jsonPrimitive.long,
                    bandComplete,
                ),
        )
    }

    /** One impossible band, as it is written. */
    private fun cannotOf(c: AskLedger.CannotReconcile): JsonObject =
        buildJsonObject {
            put("strikes", c.strikes)
            put("at", c.at)
            put("why", c.why)
        }

    /** One impossible band read back, or null for an entry too damaged to stand for one. */
    private fun cannotOf(o: JsonObject): AskLedger.CannotReconcile? {
        val strikes = o["strikes"]?.jsonPrimitive?.intOrNull ?: return null
        val at = o["at"]?.jsonPrimitive?.longOrNull ?: return null
        return AskLedger.CannotReconcile(strikes, at, o["why"]?.jsonPrimitive?.contentOrNull ?: "")
    }

    /** One unreadable ask, as it is written. */
    private fun unreadableOf(u: AskLedger.Unreadable): JsonObject =
        buildJsonObject {
            put("strikes", u.strikes)
            put("at", u.at)
            put("reason", u.reason)
            u.said?.let { put("said", it) }
        }

    /** One unreadable ask read back, or null for an entry too damaged to stand for one. */
    private fun unreadableOf(o: JsonObject): AskLedger.Unreadable? {
        val strikes = o["strikes"]?.jsonPrimitive?.intOrNull ?: return null
        val at = o["at"]?.jsonPrimitive?.longOrNull ?: return null
        return AskLedger.Unreadable(strikes, at, o["reason"]?.jsonPrimitive?.contentOrNull ?: "", o["said"]?.jsonPrimitive?.contentOrNull)
    }

    /** One audit backoff, as it is written. */
    private fun incompleteOf(c: AskLedger.IncompleteAudits): JsonObject =
        buildJsonObject {
            put("count", c.count)
            put("at", c.at)
        }

    /** One audit backoff read back, or null for an entry too damaged to stand for one. */
    private fun incompleteOf(o: JsonObject): AskLedger.IncompleteAudits? {
        val count = o["count"]?.jsonPrimitive?.intOrNull ?: return null
        val at = o["at"]?.jsonPrimitive?.longOrNull ?: return null
        return AskLedger.IncompleteAudits(count, at)
    }

    /** [entries] under [section] in the stream/band/filter/relay nesting; nothing when empty. */
    private fun <T> JsonObjectBuilder.putByKey(
        section: String,
        entries: Map<AskKey, T>,
        write: (T) -> JsonElement,
    ) {
        if (entries.isEmpty()) return
        put(
            section,
            buildJsonObject {
                entries.entries.groupBy { it.key.stream }.forEach { (stream, ofStream) ->
                    put(
                        stream,
                        buildJsonObject {
                            ofStream.groupBy { it.key.band }.forEach { (band, ofBand) ->
                                put(
                                    band,
                                    buildJsonObject {
                                        ofBand.groupBy { it.key.filter }.forEach { (filter, ofFilter) ->
                                            put(filter, buildJsonObject { ofFilter.forEach { put(it.key.relay, write(it.value)) } })
                                        }
                                    },
                                )
                            }
                        },
                    )
                }
            },
        )
    }

    /** The inverse of [putByKey]: every entry of a section, with the key it was filed under. */
    private fun readByKey(
        section: JsonObject,
        read: (AskKey, JsonElement) -> Unit,
    ) {
        section.forEach { (stream, byBand) ->
            byBand.jsonObject.forEach { (band, byFilter) ->
                byFilter.jsonObject.forEach { (filter, byRelay) ->
                    byRelay.jsonObject.forEach { (relay, entry) -> read(AskKey(stream, filter, relay, band), entry) }
                }
            }
        }
    }

    /** The unowned clocks, so a restart does not hand every orphan a fresh grace period. */
    private fun JsonObjectBuilder.putUnownedSince(stamps: Map<SyncBands.Held, Long>) {
        if (stamps.isEmpty()) return
        put(
            UNOWNED_SINCE,
            buildJsonObject {
                stamps.entries.groupBy { it.key.key }.forEach { (key, ofKey) ->
                    put(
                        key,
                        buildJsonObject {
                            ofKey.groupBy { it.key.filter }.forEach { (filter, ofFilter) ->
                                put(filter, buildJsonObject { ofFilter.forEach { put(it.key.relay, it.value) } })
                            }
                        },
                    )
                }
            },
        )
    }
}
