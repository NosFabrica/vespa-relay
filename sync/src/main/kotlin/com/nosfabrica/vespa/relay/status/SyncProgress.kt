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
package com.nosfabrica.vespa.relay.status

import com.nosfabrica.vespa.relay.progress.Processors
import com.nosfabrica.vespa.relay.store.StoreCalls
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put

/**
 * The progress document: what each stream and processor is doing right now, rebuilt on the
 * progress tick and served by this process's own status site. A member that would only appear
 * on damage is published at zero too, so it can be told from a router too old to say.
 */
class SyncProgress {
    /** Where the constraint is, and the numbers behind it. */
    class Health(
        /** `ingest` / `downloads` / `upstream` / `mixed`, decided in `SyncEngine.healthLoop`. */
        val bottleneck: String,
        /** Events leaving ingest per second over the last minute; the drain side of the queue. */
        val eventsPerSec: Int,
        /** Events handed to ingest per second over the same minute; the arrival side. */
        val arrivingPerSec: Int,
        /**
         * Every ingest stage since boot, busiest first, with the shape of its time: calls,
         * mean, worst call. Cumulative, so the page differences consecutive polls for a rate.
         */
        val stageDetail: List<StageDetail> = emptyList(),
        /** What holds the store's write lock right now, or null when nothing does. */
        val lockHeld: LockHeld? = null,
        /** The store's own feed-health line, quoted verbatim rather than parsed. */
        val feed: String? = null,
        val heapUsedMb: Long,
        val heapMaxMb: Long,
        /** What the last collection left in the heap: the nearest this can say to what the process needs. */
        val heapAfterGcMb: Long? = null,
        /** Collections over the last minute, and the time they stopped the process for. */
        val collections: Long = 0,
        val collectionMs: Long = 0,
        /** Websockets open, against the dispatcher budget. */
        val sockets: Int,
        val socketCeiling: Int,
        val socketsRunning: Int,
        /** Calls OkHttp is holding behind the socket budget. */
        val socketsQueued: Int,
        /** The relay's mean client read latency, which this router yields to; null without a feed. */
        val servingMs: Long?,
    ) {
        internal fun document(): JsonObject =
            buildJsonObject {
                put("bottleneck", bottleneck)
                put("eventsPerSec", eventsPerSec)
                put("arrivingPerSec", arrivingPerSec)
                put("heapUsedMb", heapUsedMb)
                put("heapMaxMb", heapMaxMb)
                heapAfterGcMb?.let { put("heapAfterGcMb", it) }
                put("collections", collections)
                put("collectionMs", collectionMs)
                put("sockets", sockets)
                put("socketCeiling", socketCeiling)
                put("socketsRunning", socketsRunning)
                put("socketsQueued", socketsQueued)
                servingMs?.let { put("servingMs", it) }
                feed?.takeIf { it.isNotBlank() }?.let { put("feed", it) }
                // The present-tense holder goes above the history: it answers a stall.
                lockHeld?.let { put("lockHeldBy", it.document()) }
                // Rows, not a member per stage: a dynamic member name is one the
                // glossary can never define.
                if (stageDetail.isNotEmpty()) put("stages", JsonArray(stageDetail.map { it.document() }))
            }
    }

    /**
     * One stage's time with its shape: [ms] over [calls] calls, worst single call [maxMs].
     * `calls = 0` means the stage was booked from a duration measured elsewhere, so no mean.
     */
    class StageDetail(
        val stage: String,
        val ms: Long,
        val calls: Long,
        val meanMs: Long,
        val maxMs: Long,
    ) {
        internal fun document(): JsonObject =
            buildJsonObject {
                put("stage", stage)
                put("ms", ms)
                // A lock's wait/hold pair has no call count, so no mean.
                if (calls > 0) {
                    put("calls", calls)
                    put("meanMs", meanMs)
                    put("maxMs", maxMs)
                }
            }
    }

    /** The store's write lock right now: which stage holds it, for how long, and its own sentence. */
    class LockHeld(
        val stage: String,
        val heldMs: Long,
        val detail: String?,
    ) {
        internal fun document(): JsonObject =
            buildJsonObject {
                put("stage", stage)
                put("heldMs", heldMs)
                detail?.let { put("doing", it) }
            }
    }

    /** The last document published, or null before the first tick. Swapped whole. */
    @Volatile
    var latest: JsonObject? = null
        private set

    fun publish(
        streams: List<StreamPhases.Stream>,
        processors: List<Processors.Snapshot> = emptyList(),
        health: Health? = null,
        /** Every relay holding a tail right now; see `VisitPool.livePool`. */
        live: InFlight? = null,
        /** VirtualMachineErrors this process has survived. */
        fatals: Long = 0,
        /** Null on a process with no registry, which publishes no section rather than an empty one. */
        store: StoreCalls.Snapshot? = null,
        /** Why negentropy windows failed to reconcile; null before the first one did. */
        negentropyDrops: JsonObject? = null,
        nowSeconds: Long = System.currentTimeMillis() / 1000,
    ) {
        latest = document(streams, processors, fatals, health, live, store, nowSeconds, negentropyDrops)
    }

    companion object {
        /** The document, pure, so it can be asserted without a filesystem. */
        fun document(
            streams: List<StreamPhases.Stream>,
            processors: List<Processors.Snapshot> = emptyList(),
            fatals: Long = 0,
            health: Health? = null,
            live: InFlight? = null,
            store: StoreCalls.Snapshot? = null,
            nowSeconds: Long,
            negentropyDrops: JsonObject? = null,
        ): JsonObject =
            buildJsonObject {
                put("fatals", fatals)
                health?.let { put("health", it.document()) }
                put("streams", JsonArray(streams.map { it.document() }))
                live?.takeIf { it.relays.isNotEmpty() }?.let { put("live", it.document()) }
                // Omitted when nothing registered: an empty array would claim this router
                // runs no processors.
                if (processors.isNotEmpty()) put("processors", JsonArray(processors.map { it.document() }))
                store?.let { put("store", it.document()) }
                negentropyDrops?.let { put("negentropyDrops", it) }
            }

        /**
         * `SYNC_PROGRESS_FILE` is refused rather than ignored, like every removed setting: a
         * router configured with it expects a card that has moved.
         */
        fun refuseRemovedEnv(env: Map<String, String>) {
            env["SYNC_PROGRESS_FILE"]?.trim()?.takeIf { it.isNotEmpty() }?.let {
                error(
                    "SYNC_PROGRESS_FILE is no longer read — the sync process serves its own status page now " +
                        "(SYNC_STATUS_PORT, default 7778). Remove it, and read the mirror at http://<sync-host>:7778/.",
                )
            }
        }
    }
}
