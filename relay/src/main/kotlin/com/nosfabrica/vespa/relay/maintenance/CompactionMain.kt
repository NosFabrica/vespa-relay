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
package com.nosfabrica.vespa.relay.maintenance

import com.nosfabrica.vespa.eventstore.SchemaDeploy
import com.nosfabrica.vespa.eventstore.VespaEventStore
import com.nosfabrica.vespa.relay.store.STORE_WRITERS
import com.nosfabrica.vespa.relay.store.storeGateFromEnv
import com.nosfabrica.vespa.relay.store.vespaEndpoints
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeoutOrNull
import kotlin.system.exitProcess

/**
 * `vespa-compaction status|hold|release`: what makes it safe to let Vespa hand back the slots removes left empty.
 * Run beside the relay, with its environment. The deploys between hold and release are the operator's
 * (docs/operations.md, "Handing memory back").
 */
fun main(args: Array<String>) {
    val command = Compaction(System.getenv())
    val code =
        try {
            when (args.toList()) {
                listOf("status") -> command.status()
                listOf("hold") -> command.hold(anyway = false)
                listOf("hold", "--anyway") -> command.hold(anyway = true)
                listOf("release") -> command.release()
                else -> USAGE.also(System.err::println).let { 2 }
            }
        } catch (e: Exception) {
            System.err.println("compaction: FAILED: ${e.message ?: e}")
            1
        }
    // The store's threads outlive its close.
    exitProcess(code)
}

private class Compaction(
    private val env: Map<String, String>,
) {
    private val vespaUrl = env["VESPA_URL"]?.trim()?.ifEmpty { null } ?: "http://localhost:8080"
    private val configUrl = env["VESPA_CONFIG_URL"]?.trim()?.ifEmpty { null } ?: VespaEventStore.deriveConfigUrl(vespaUrl)
    private val slots = VespaSlots(configUrl)

    fun status(): Int {
        val report = slots.read()
        val hold = open(readOnly = true).use { runBlocking { holdOf(it) } }
        report.lines().forEach(::println)
        println("hold: ${hold.words}")
        println("next: ${if (hold.on == null) "the hold could not be read, so nothing here is safe to decide; ask again" else report.next(hold.on)}")
        return 0
    }

    fun hold(anyway: Boolean): Int {
        gate()
        val report = slots.read()
        report.lines().forEach(::println)
        val full = report.nodes.filter { (it.memory ?: 0.0) >= MEMORY_LINE }
        if (full.isNotEmpty() && !anyway) {
            error("${full.joinToString { it.name }} at or over ${(MEMORY_LINE * 100).toInt()}% of memory, and compacting takes more until it is flushed. Nothing is held. Restart the node first (docs/operations.md), or pass --anyway")
        }
        println("Holding writes, in every process on this Vespa. This takes a minute. If it is stopped or fails, the hold stays until release.")
        open(readOnly = false).use { runBlocking { it.holdForCompaction() } }
        println("HELD. Every process whose gate is on now refuses writes. One with RELAY_WRITE_GATE=false, or an older version, does not: stop it.")
        println("next: ${report.next(held = true)}")
        return 0
    }

    fun release(): Int {
        // The store refuses while the package could still compact; this adds the nodes' own word.
        check(!slots.read().compacting) { "Vespa is still compacting. The hold stands" }
        open(readOnly = false, gated = false).use { store -> runBlocking { store.releaseAfterCompaction(configUrl) } }
        println("RELEASED. Writes resume within a minute. To hand the memory back, flush each content node: vespa-proton-cmd --local triggerFlush")
        return 0
    }

    private class HoldSeen(
        /** Null when the gate is held for something else, which hides whether the marker is there. */
        val on: Boolean?,
        val words: String,
    )

    /** What this process's own gate sees, once its first probes are in. */
    private suspend fun holdOf(store: VespaEventStore): HoldSeen {
        val gate = checkNotNull(store.gate)
        val seen = withTimeoutOrNull(LOOK_MS) { gate.first { it.writes == null || it.writes?.reason?.name in SETTLED } }
        val writes = (seen ?: gate.value).writes
        return when (writes?.reason?.name) {
            null -> HoldSeen(false, "off")
            MEMORY -> HoldSeen(false, "off, but writes are held: ${writes.detail}")
            COMPACTING -> HoldSeen(true, "ON, writes are held for a compaction")
            else -> HoldSeen(null, "unknown, writes are held: ${writes.detail}")
        }
    }

    private fun gate() = checkNotNull(storeGateFromEnv(env)) { "RELAY_WRITE_GATE=false: nothing here would hold, so do not compact" }

    private fun open(
        readOnly: Boolean,
        gated: Boolean = true,
    ): VespaEventStore {
        val endpoints = vespaEndpoints(env)
        return VespaEventStore.open(
            vespaUrl,
            schema = SchemaDeploy.NEVER,
            configUrl = configUrl,
            feedEndpoints = endpoints.feed,
            queryEndpoints = endpoints.query,
            // The relay drains and projects; a second process doing it would race it.
            deferTrustProjection = false,
            writers = STORE_WRITERS,
            readOnly = readOnly,
            gate = if (gated) gate() else null,
        )
    }

    private companion object {
        /** The settle wait of a node that came back is longer; that is reported, not waited out. */
        const val LOOK_MS = 10_000L

        const val MEMORY_LINE = 0.80

        const val COMPACTING = "COMPACTING"
        const val MEMORY = "MEMORY"

        /** The holds that say the marker was looked for: a memory hold shows only while the corpus has none. */
        val SETTLED = setOf(COMPACTING, MEMORY)
    }
}

private const val USAGE =
    "usage: vespa-compaction status             what each content node could hand back, whether writes are held, and what to do next\n" +
        "       vespa-compaction hold [--anyway]   hold writes in every process, before the deploy that lets Vespa compact\n" +
        "       vespa-compaction release           let writes go on, after the deploy that stops it"
