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
import com.nosfabrica.vespa.relay.util.nowSeconds
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.signers.NostrSigner
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import com.vitorpamplona.quartz.nip66RelayMonitor.discovery.RelayDiscoveryEvent
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.withTimeoutOrNull
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong

/** The one way a record of ours is written: read, rewritten around the other passes' tags, signed and stored. */
internal class RecordEdits(
    private val store: IEventStore,
    /** Where a record is written; [store] is still where it is read back from. */
    private val writer: StoreWriter,
    private val signer: NostrSigner,
    private val sweep: SweepRecords,
    /** The wall clock on one whole [edit]. */
    private val deadlineMs: Long,
) {
    /**
     * Read this url's record, rewrite it through quartz's [RelayDiscoveryEvent.edit] (every tag this
     * writer does not [owns] kept, [add] appended, stamped strictly newer), sign and store it. Bounded
     * whole by [deadlineMs]. A second edit of [url] while one is under way throws: both would
     * read the same record, and the later write would erase the earlier's tags.
     */
    suspend fun edit(
        url: NormalizedRelayUrl,
        owns: (Array<String>) -> Boolean,
        add: List<Array<String>>,
    ): Event? {
        // Said on stderr too: a pass's writer counts a throw as a declined write.
        check(editing.add(url)) { "two verdict edits of ${url.url} overlapped".also { System.err.println("monitor: BUG — $it") } }
        var written: Event? = null
        try {
            written = editOnce(url, owns, add)
            return written
        } finally {
            // In the finally, so a cut edit, which may have landed, is read afresh too.
            sweep.settled(url, written)
            editing.remove(url)
        }
    }

    /** The urls an [edit] is under way on. */
    private val editing: MutableSet<NormalizedRelayUrl> = ConcurrentHashMap.newKeySet()

    /** [edit]'s read, rewrite, sign and insert, once the url is its own. */
    private suspend fun editOnce(
        url: NormalizedRelayUrl,
        owns: (Array<String>) -> Boolean,
        add: List<Array<String>>,
    ): Event? =
        withTimeoutOrNull(deadlineMs) {
            // A failed read aborts the edit; a fresh record would erase other writers' tags.
            val current =
                try {
                    currentRecord(url)
                } catch (e: CancellationException) {
                    throw e
                } catch (e: Exception) {
                    editFailed(url, "read", e)
                    return@withTimeoutOrNull null
                }
            val template =
                RelayDiscoveryEvent.edit(url, current?.asDiscovery(), owns, createdAt = nowSeconds()) {
                    // A tag may quote the relay, and one character no store takes would have the record refused, the old grade left standing.
                    for (tag in add) add(Array(tag.size) { VerdictCodec.storable(tag[it]) })
                }
            // The deadlines work by cancellation, which must propagate.
            val event =
                try {
                    signer.sign(template)
                } catch (e: CancellationException) {
                    throw e
                } catch (e: Exception) {
                    editFailed(url, "sign", e)
                    return@withTimeoutOrNull null
                }
            try {
                storeCall(StoreCalls.CALLER_MONITOR_PUBLISH, StoreCalls.OP_INSERT, "kind ${template.kind}, 1 event") {
                    writer.insert(event)
                }
                event
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                editFailed(url, "insert", e)
                null
            }
        }

    /** One failed [edit], logged at most once a minute with the count since; the caller sees only null. Only the monitor signs, so only it edits. */
    private fun editFailed(
        url: NormalizedRelayUrl,
        stage: String,
        e: Exception,
    ) {
        val failed = editFailures.incrementAndGet()
        val now = System.currentTimeMillis()
        val last = editFailureLoggedAt.get()
        if (now - last < EDIT_FAILURE_LOG_MS || !editFailureLoggedAt.compareAndSet(last, now)) return
        System.err.println(
            "${RelayVerdictRecord.MONITOR_LOG}: verdict edit for ${url.url} FAILED at $stage — ${e.javaClass.simpleName}: ${e.message?.take(200)} " +
                "($failed failed edit(s) so far)",
        )
    }

    /** Every [edit] that failed at a read, a signature or an insert since boot. */
    private val editFailures = AtomicLong()

    private val editFailureLoggedAt = AtomicLong()

    /** [this] as the typed record quartz edits; a store that hands back a plain [Event] still keeps every tag. */
    private fun Event.asDiscovery(): RelayDiscoveryEvent = this as? RelayDiscoveryEvent ?: RelayDiscoveryEvent(id, pubKey, createdAt, tags, content, sig)

    /**
     * This url's current record, null when nothing holds one, and a throw when the store cannot answer.
     * A url the walk did not see is read by `#d`: a record superseded between the walk's pages is in neither.
     */
    private suspend fun currentRecord(url: NormalizedRelayUrl): Event? {
        // An edit never needs the walk: when it fails, the `#d` read below is what an edit read before sweeps.
        val own =
            try {
                sweep.records()
            } catch (e: Exception) {
                currentCoroutineContext().ensureActive()
                null
            }
        if (own != null && url.url !in own.unknown) own.byD[url.url]?.let { return it }
        val filter = Filter(kinds = listOf(RelayDiscoveryEvent.KIND), authors = listOf(signer.pubKey), tags = mapOf("d" to listOf(url.url)))
        return storeCall(StoreCalls.CALLER_MONITOR_PUBLISH, StoreCalls.OP_QUERY, StoreCalls.summarise(filter)) {
            store.query<Event>(filter)
        }.maxByOrNull { it.createdAt }
    }

    private companion object {
        const val EDIT_FAILURE_LOG_MS = 60_000L
    }
}
