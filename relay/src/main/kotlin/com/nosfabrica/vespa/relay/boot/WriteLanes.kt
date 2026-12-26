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
package com.nosfabrica.vespa.relay.boot

import com.nosfabrica.vespa.eventstore.VespaEventStore
import com.nosfabrica.vespa.relay.ingest.IngestPipeline
import com.nosfabrica.vespa.relay.ingest.probedIngestPipeline
import com.nosfabrica.vespa.relay.pressure.ServingPressure
import com.nosfabrica.vespa.relay.progress.StoreCalls
import com.nosfabrica.vespa.relay.server.LaneHealth
import com.nosfabrica.vespa.relay.server.MirrorLane
import com.nosfabrica.vespa.relay.util.repeatEvery
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.launch
import kotlin.system.exitProcess

/**
 * The sync process's write lane ([MirrorLane]): its own pipeline, yielding to the clients' reads.
 * Only with an identity, since the lane is chosen by a connection signing in as it. Without one
 * the relay runs no lane and no delete hook, and a sync refuses to boot against it.
 */
internal fun startMirrorLane(
    boot: Boot,
    store: VespaEventStore,
    scope: CoroutineScope,
    pressure: ServingPressure,
): IngestPipeline? {
    if (boot.identity == null) {
        println("relay: no RELAY_NSEC, so no mirror lane and no delete hook — a sync cannot write through this relay")
        return null
    }
    val tuning = boot.mirrorIngest
    println("relay: the mirror lane writes what the sync forwards, ${tuning.concurrency} worker(s) of up to ${tuning.batch} event(s)")
    return probedIngestPipeline(store, tuning, scope, "relay: mirror lane", servingPressure = pressure, bootName = "relay: mirror lane", onWorkerStopped = exitOnStoppedWorker("mirror lane"))
        .also(IngestPipeline::start)
}

/** The publish path: the mirror's pipeline, or quartz's single-writer queue when `RELAY_INGEST=queue`. */
internal fun startIngest(
    boot: Boot,
    store: VespaEventStore,
    scope: CoroutineScope,
): IngestPipeline? {
    val tuning = boot.ingest.tuning
    println(
        "relay: publishes write through " +
            (tuning?.let { "the ingest pipeline, ${it.concurrency} worker(s) of up to ${it.batch} event(s), a narrow batch waiting up to ${it.lingerMs}ms for more" } ?: "quartz's ingest queue, batches of up to ${boot.ingest.batch}"),
    )
    return tuning?.let { probedIngestPipeline(store, it, scope, "relay: publishes", bootName = "relay: publishes", onWorkerStopped = exitOnStoppedWorker("publish")).also(IngestPipeline::start) }
}

/** Each write lane's [LaneHealth], and every store call out too long, on one clock. */
internal fun watchLanes(
    lanes: List<Pair<String, IngestPipeline>>,
    storeCalls: StoreCalls,
    scope: CoroutineScope,
) {
    if (lanes.isEmpty()) return
    val watched = lanes.map { (name, pipeline) -> LaneHealth(name, pipeline, storeCalls) }
    scope.launch {
        repeatEvery(LaneHealth.LANE_HEALTH_INTERVAL_MS, "ingest health", logPrefix = "relay") {
            for (lane in watched) lane.lines().forEach(System.err::println)
            storeCalls.warnSlow().forEach(System.err::println)
        }
    }
}

/**
 * Nothing restarts an ingest worker, and every write it would have taken waits on it unanswered, so
 * the process ends non-zero and compose's restart policy brings it back.
 */
private fun exitOnStoppedWorker(lane: String): (Int, Throwable) -> Unit =
    { worker, cause ->
        System.err.println("relay: $lane ingest worker $worker stopped on ${cause.javaClass.simpleName}; exiting so the relay restarts")
        cause.printStackTrace()
        // From a thread of its own: exitProcess blocks its caller while the shutdown hook runs, and that hook
        // waits for every worker loop to end (shutDownIngest) — this one included, whose loop ends only once
        // the hook returns. Called inline, every worker death cost the whole drain bound before the exit.
        Thread({ exitProcess(1) }, "relay-exit").start()
    }
