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
package com.nosfabrica.vespa.relay.peers

import com.nosfabrica.vespa.relay.ingest.StoreWriter
import com.nosfabrica.vespa.relay.store.StoreCalls
import com.nosfabrica.vespa.relay.store.storeCall
import com.nosfabrica.vespa.relay.util.fmtDuration
import com.nosfabrica.vespa.relay.util.nowSeconds
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.signers.NostrSigner
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import com.vitorpamplona.quartz.nip66RelayMonitor.discovery.RelayDiscoveryEvent
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withPermit
import kotlinx.coroutines.withTimeoutOrNull
import java.util.Locale

/**
 * The monitor's verdicts, written to kind 30166 records whose `d` tag is the relay url. Each
 * pass owns its own tags on the record and edits around everyone else's; every verdict tag
 * carries its own measured-at stamp and rules epoch, and [load] drops what is stale under either.
 */
class RelayVerdictRecord(
    private val store: IEventStore,
    private val signer: NostrSigner?,
    private val ttlSeconds: Long = DEFAULT_TTL_SECONDS,
    /** Where a record is written; [store] is still where it is read back from. */
    writer: StoreWriter = StoreWriter.local(store),
    /** Whose records [load] and [loadAll] read; an edit only ever reads [signer]'s own. */
    private val readFrom: List<String> = listOfNotNull(signer?.pubKey),
    /** The wall clock on each store query [load] and [loadAll] make; past it the read throws [ReadTimeout]. */
    private val readDeadlineMs: Long = READ_DEADLINE_MS,
    /** The wall clock on one whole [RecordEdits.edit]. */
    editDeadlineMs: Long = EDIT_DEADLINE_MS,
) {
    private val sweep = signer?.let { SweepRecords(store, it.pubKey, readDeadlineMs) }

    private val edits = signer?.let { RecordEdits(store, writer, it, checkNotNull(sweep), editDeadlineMs) }

    /** A verdict read the store did not answer within [deadlineMs]; an ordinary failure, so a caller skips as on any other. */
    class ReadTimeout(
        val deadlineMs: Long,
    ) : Exception("the read outlived its ${fmtDuration(deadlineMs)} deadline")

    /** What this monitor has decided and still stands behind. */
    data class Verdicts(
        /** Folded url -> the url that stands in for it. */
        val aliases: Map<NormalizedRelayUrl, NormalizedRelayUrl> = emptyMap(),
        /** Urls proven to be their own relay. Never a key in [aliases]. */
        val distinct: Set<NormalizedRelayUrl> = emptySet(),
        /** Urls measured as answering one filter the same way twice. */
        val consistent: Set<NormalizedRelayUrl> = emptySet(),
        /** Urls measured as not doing so. */
        val inconsistent: Set<NormalizedRelayUrl> = emptySet(),
        /** Whether a url answered a NEG-OPEN when the fitness pass asked. Absent is unmeasured, not "no". */
        val speaksNegentropy: Map<NormalizedRelayUrl, Boolean> = emptyMap(),
        /**
         * Urls this monitor stands behind any current verdict about — the fold answer, the
         * stability one, the NIP-77 one, or the fitness grade. A record whose every tag has aged
         * out is not in here: it says what we measured once, not what we measure now.
         */
        val measured: Set<NormalizedRelayUrl> = emptySet(),
        /**
         * Urls a record of ours exists for at all, whatever its tags now say. The corpus this
         * monitor covers, which is a question about the config; [measured] is a question about
         * freshness, and an epoch bump or a lapsed TTL empties that without narrowing this.
         */
        val recorded: Set<NormalizedRelayUrl> = emptySet(),
        /** The fitness grade this monitor currently stands behind, per url; stale grades are absent. */
        val fitness: Map<NormalizedRelayUrl, StandingGrade> = emptyMap(),
        /** Urls carrying a fold answer of ours that is no longer current: an older epoch, or past the TTL. */
        val staleFolds: Set<NormalizedRelayUrl> = emptySet(),
    )

    /** One chunked record read, booked as the monitor's and bounded by [readDeadlineMs]. */
    private suspend fun readRecords(filter: Filter): List<Event> =
        withTimeoutOrNull(readDeadlineMs) {
            storeCall(StoreCalls.CALLER_MONITOR_VERDICTS, StoreCalls.OP_QUERY, StoreCalls.summarise(filter)) {
                store.query<Event>(filter)
            }
        } ?: throw ReadTimeout(readDeadlineMs)

    /**
     * Read back every verdict covering [candidates]. Throws when the store cannot answer, and
     * must: a pass that reads nothing back skips its batch rather than acting on an empty set.
     */
    suspend fun load(candidates: Collection<NormalizedRelayUrl>): Verdicts {
        if (readFrom.isEmpty() || candidates.isEmpty()) return Verdicts()
        val floor = nowSeconds() - ttlSeconds
        val held = VerdictBuilder(floor)
        val own = ownSweep()
        if (own != null) {
            val (asked, kept) = own.split(candidates.mapTo(LinkedHashSet()) { it.url })
            held.take(kept)
            val pages = readByD(asked)
            for (page in pages) held.take(page)
            own.learn(asked, pages)
            return held.verdicts()
        }
        return loadFromStore(candidates)
    }

    /** [load] by `#d` straight from the store, never off a sweep's walk: the narrow read to fall back on when that walk failed. */
    suspend fun loadFromStore(candidates: Collection<NormalizedRelayUrl>): Verdicts {
        if (readFrom.isEmpty() || candidates.isEmpty()) return Verdicts()
        val floor = nowSeconds() - ttlSeconds
        val held = VerdictBuilder(floor)
        for (page in readByD(candidates.map { it.url })) held.take(page)
        return held.verdicts()
    }

    /** The records of these `d` values, chunked, each chunk's newest per url, in chunk order once all have answered. */
    private suspend fun readByD(subjects: Collection<String>): List<Collection<Event>> {
        if (subjects.isEmpty()) return emptyList()
        val permits = Semaphore(LOAD_CONCURRENCY)
        return coroutineScope {
            subjects
                .chunked(QUERY_CHUNK)
                .map { chunk ->
                    async {
                        permits.withPermit {
                            newestPerUrl(readRecords(Filter(kinds = listOf(RelayDiscoveryEvent.KIND), authors = readFrom, tags = mapOf("d" to chunk))))
                        }
                    }
                }.awaitAll()
        }
    }

    /**
     * [load] over one short job, each url's records read from the store once and held, so a later
     * load over urls already read is built from what was held, as a store read of them would be.
     * For one coroutine at a time.
     */
    inner class Held internal constructor() {
        /** Subject -> the records a `#d` read of it returned, empty for none. */
        private val bySubject = HashMap<String, List<Event>>()

        /** The first read that failed: the job's later reads fail with it at once rather than each waiting out a deadline. */
        private var failed: Exception? = null

        /** [load]'s answer over [candidates], reading only the urls not read before. Throws like [load]. */
        suspend fun load(candidates: Collection<NormalizedRelayUrl>): Verdicts {
            if (readFrom.isEmpty() || candidates.isEmpty()) return Verdicts()
            val subjects = candidates.mapTo(LinkedHashSet()) { it.url }
            val missing = subjects.filter { it !in bySubject }
            if (missing.isNotEmpty()) {
                failed?.let { throw StoreUnread(it) }
                val pages =
                    try {
                        readByD(missing)
                    } catch (e: Exception) {
                        currentCoroutineContext().ensureActive()
                        failed = e
                        throw e
                    }
                val found = HashMap<String, MutableList<Event>>()
                val wanted = missing.toHashSet()
                for (page in pages) {
                    for (event in page) {
                        // Under every subject it answers for, as the `#d` filter matched it.
                        for (tag in event.tags) if (tag.size > 1 && tag[0] == "d" && tag[1] in wanted) found.getOrPut(tag[1]) { ArrayList() } += event
                    }
                }
                for (subject in missing) bySubject[subject] = found[subject].orEmpty()
            }
            val floor = nowSeconds() - ttlSeconds
            val held = VerdictBuilder(floor)
            for (subject in subjects) bySubject[subject]?.let { held.take(it) }
            return held.verdicts()
        }
    }

    /** A [Held] read refused because an earlier one of the same job failed, carrying that failure. */
    class StoreUnread(
        cause: Exception,
    ) : Exception("an earlier read of this job failed: ${cause.message}", cause)

    /** A fresh [Held], for one job's reads. */
    fun held(): Held = Held()

    /** One record per url: with several signers the newest speaks for it, so no url mixes two monitors' tags. */
    private fun newestPerUrl(records: List<Event>): Collection<Event> {
        if (readFrom.size < 2) return records
        val newest = HashMap<String, Event>(records.size)
        for (event in records) {
            val subject = VerdictCodec.subjectOf(event) ?: continue
            if (event.createdAt > (newest[subject]?.createdAt ?: Long.MIN_VALUE)) newest[subject] = event
        }
        return newest.values
    }

    /**
     * The fitness grade this monitor currently stands behind, per url, so an inherited verdict
     * is not re-signed with a fresh measured-at stamp. Stale grades do not appear. Throws when
     * the store cannot answer.
     */
    suspend fun fitnessGrades(candidates: Collection<NormalizedRelayUrl>): Map<NormalizedRelayUrl, StandingGrade> = load(candidates).fitness

    /** The grade and the evidence beside it; `alias` onto a different canonical is a different statement. */
    data class StandingGrade(
        val value: String,
        val evidence: String?,
        /** The unix second the grade was measured, from the label's own stamp. */
        val measuredAt: Long? = null,
    )

    /** Every verdict this monitor still stands behind, paged over the corpus. Throws for [load]'s reason. */
    suspend fun loadAll(): Verdicts {
        if (readFrom.isEmpty()) return Verdicts()
        val floor = nowSeconds() - ttlSeconds
        val held = VerdictBuilder(floor)
        val own = ownSweep()
        if (own != null) {
            held.take(ownSince(own, floor))
            return held.verdicts()
        }
        // Buffered only when several signers can name one url; one signer's records stream through.
        val several = if (readFrom.size > 1) ArrayList<Event>() else null
        RelayDiscovery.scan(
            store,
            Filter(kinds = listOf(RelayDiscoveryEvent.KIND), authors = readFrom, since = floor),
            RECORD_PAGE,
            caller = StoreCalls.CALLER_MONITOR_VERDICTS,
            pageDeadlineMs = readDeadlineMs,
            logPrefix = MONITOR_LOG,
        ) { event -> if (several != null) several += event else held.take(event) }
        several?.let { held.take(newestPerUrl(it)) }
        return held.verdicts()
    }

    /**
     * Every record of ours stamped at or after [since]: off the sweep's walk while one is under way,
     * else one paged walk of the store. Throws when the store cannot answer.
     */
    suspend fun ownRecordsSince(since: Long): List<Event> {
        val self = signer?.pubKey ?: return emptyList()
        sweep?.records()?.let { return ownSince(it, since) }
        return ownRecordsIn(store, self, since)
    }

    /** [own]'s records stamped at or after [since], those of urls an edit failed on read afresh. */
    private suspend fun ownSince(
        own: OwnRecords,
        since: Long,
    ): List<Event> {
        val (asked, kept) = own.split(null)
        return (kept + readByD(asked).flatten()).filter { it.createdAt >= since }
    }

    /**
     * Serve the reads of our own records from one paged walk, taken on the first read, until [endSweep].
     * Called around one sweep, or the boot retirement before any sweep, so nothing else writes our records meanwhile.
     */
    fun beginSweep() {
        sweep?.begin()
    }

    /** [beginSweep] over a walk of our records the caller already took; see [SweepRecords.begin]. */
    fun beginSweep(walked: Collection<Event>) {
        sweep?.begin(walked)
    }

    fun endSweep() {
        sweep?.end()
    }

    /** [sweepRecords], for a reader whose signers are exactly our own. */
    private suspend fun ownSweep(): OwnRecords? = if (readFrom == listOfNotNull(signer?.pubKey)) sweep?.records() else null

    /**
     * Sign and store what a stability pass measured: did this url answer one filter, at one
     * anchor, the same way twice? An unmeasurable url gets no tag rather than a negative one.
     */
    suspend fun publishConsistency(
        url: NormalizedRelayUrl,
        consistent: Boolean,
        first: Int,
        second: Int,
        shared: Int,
        score: Double,
        /** The anchor's age in days, passed in so this record holds no copy of the pass's tuning. */
        anchorDays: Long,
    ): Event? =
        edits?.edit(
            url,
            owns = VerdictCodec.owning(VerdictCodec.SELF_CONSISTENT_TAG),
            add = listOf(VerdictCodec.consistencyTag(consistent, "$first + $second events at a ${anchorDays}d anchor, $shared shared -> %.3f".format(Locale.ROOT, score), nowSeconds())),
        )

    /** The fitness pass's whole write; see [VerdictCodec.fitnessTags]. */
    suspend fun publishFitness(
        url: NormalizedRelayUrl,
        status: String,
        evidence: String,
        pageable: Fact?,
        nip77: Fact?,
        /** Did the answer match the ask. Null for a dial that got no page to check. */
        compliant: Fact? = null,
        facts: RelayFacts = RelayFacts(),
        /** When the grade was measured; a write retried after the store recovered keeps its measurement's time. */
        measuredAt: Long = nowSeconds(),
    ): Event? = edits?.edit(url, owns = VerdictCodec::ownedByFitness, add = VerdictCodec.fitnessTags(status, evidence, pageable, nip77, compliant, facts, measuredAt))

    /** Take the fitness verdict back: this pass's tags leave the record and everyone else's ride through. */
    suspend fun retireFitness(url: NormalizedRelayUrl): Event? = edits?.edit(url, owns = VerdictCodec::ownedByFitness, add = emptyList())

    /**
     * Sign and store one fold answer: [subject] is the same server as [sameAs], or its own relay when the
     * two are one url. Null when there is no signer. The evidence goes in the tag, never the content.
     */
    suspend fun publishFold(
        subject: NormalizedRelayUrl,
        sameAs: NormalizedRelayUrl,
        evidence: String,
    ): Event? =
        edits?.edit(
            subject,
            owns = VerdictCodec.owning(VerdictCodec.SAME_AS_TAG),
            add = listOf(VerdictCodec.foldTag(sameAs, evidence, nowSeconds())),
        )

    companion object {
        /** Every record [self] signed that [store] holds stamped at or after [since], in one paged walk. */
        suspend fun ownRecordsIn(
            store: IEventStore,
            self: String,
            since: Long,
        ): List<Event> {
            val found = ArrayList<Event>()
            RelayDiscovery.scan(store, Filter(kinds = listOf(RelayDiscoveryEvent.KIND), authors = listOf(self), since = since), RelayDiscovery.SCAN_PAGE, logPrefix = MONITOR_LOG) { found += it }
            return found
        }

        const val DEFAULT_TTL_SECONDS = 30L * 24 * 60 * 60

        /** How long a `dead` verdict holds a url out of the passes and the fold. */
        const val DEAD_TTL_SECONDS = 24L * 60 * 60

        /** The wall clock on one whole [RecordEdits.edit]. Wider than `WriteLimits.PUBLISH_DEADLINE_MS`, which must fire first. */
        const val EDIT_DEADLINE_MS = 120_000L

        /** Urls per `#d` query, shared with [RelayDiscovery.undialable]. */
        internal const val QUERY_CHUNK = 500

        /** `#d` queries one [load] has in flight at once. */
        internal const val LOAD_CONCURRENCY = 4

        /**
         * The wall clock on one verdict query. The passes read under the monitor's pass gate, so a
         * query that never answers would stop every pass behind it.
         */
        const val READ_DEADLINE_MS = 60_000L

        internal const val RECORD_PAGE = 2_000

        /** The prefix on the lines a whole-corpus walk prints: only the monitor walks, and only it edits. */
        internal const val MONITOR_LOG = "monitor"
    }
}
