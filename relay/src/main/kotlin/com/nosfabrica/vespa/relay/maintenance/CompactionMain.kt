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

import kotlinx.coroutines.runBlocking
import kotlin.system.exitProcess

/**
 * `vespa-compaction status|hold|release`: what makes it safe to let Vespa hand back the slots removes left empty.
 * Run beside the relay, with its environment. The deploys between hold and release are the operator's
 * (docs/operations.md, "Handing memory back").
 */
fun main(args: Array<String>) {
    val command = Compaction(BesideRelay(System.getenv()))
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
    private val beside: BesideRelay,
) {
    private val slots = VespaSlots(beside.configUrl)

    fun status(): Int {
        val first = slots.read()
        val from = System.nanoTime()
        val hold = beside.open(readOnly = true).use { runBlocking { beside.holdOf(it) } }
        val report = if (first.needsPace(hold.compaction)) paced(first, from) else first
        report.lines().forEach(::println)
        println("hold: ${hold.words}" + if (beside.gateOff) "; RELAY_WRITE_GATE=false here, so THIS container's process is not held by it" else "")
        println("next: ${report.next(hold.compaction)}")
        return 0
    }

    /** A second look, far enough from [first] at [from] to tell slots that are being vacated from ones that are not. */
    private fun paced(
        first: SlotReport,
        from: Long,
    ): SlotReport {
        Thread.sleep((PACE_MS - (System.nanoTime() - from) / 1_000_000).coerceAtLeast(0))
        return slots.read().since(first, (System.nanoTime() - from) / 1e9)
    }

    fun hold(anyway: Boolean): Int {
        beside.writable()
        check(!beside.gateOff) { "RELAY_WRITE_GATE=false: this container's process would not hold, so do not compact" }
        val report = slots.read()
        report.lines().forEach(::println)
        val refusal = report.notReady(MEMORY_LINE)
        check(refusal == null || anyway) { "$refusal. This changed nothing. --anyway holds regardless" }
        println("Holding writes, in every process on this Vespa. This takes a minute. If it is stopped or fails, the hold stays until release.")
        beside.open(readOnly = false).use { runBlocking { it.holdForCompaction() } }
        println("HELD. Every process whose gate is on now refuses writes. One with RELAY_WRITE_GATE=false, or an older version, does not: stop it.")
        println("next: ${report.next(held = true)}")
        return 0
    }

    fun release(): Int {
        beside.writable()
        // The store refuses while the package could still compact; this adds the nodes' own word.
        val report = slots.read()
        check(!report.compacting) { "Vespa is still compacting. The hold stands" }
        check(!report.down) { "${report.away}, so nothing says it has stopped compacting. The hold stands. Bring it back, or deploy the package without that node" }
        beside.open(readOnly = false).use { store -> runBlocking { store.releaseAfterCompaction(beside.configUrl) } }
        println("RELEASED. Writes resume within a minute. To hand the memory back, flush each content node: vespa-proton-cmd --local triggerFlush")
        return 0
    }

    private companion object {
        const val PACE_MS = 5_000L

        const val MEMORY_LINE = 0.80
    }
}

private const val USAGE =
    "usage: vespa-compaction status             what each content node could hand back, whether writes are held, and what to do next\n" +
        "       vespa-compaction hold [--anyway]   hold writes in every process, before the deploy that lets Vespa compact\n" +
        "       vespa-compaction release           let writes go on, after the deploy that stops it"
