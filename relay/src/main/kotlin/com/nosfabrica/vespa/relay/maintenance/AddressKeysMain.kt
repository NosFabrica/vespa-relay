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

import com.nosfabrica.vespa.eventstore.VespaEventStore
import com.nosfabrica.vespa.relay.server.config.relayFilesFromEnv
import com.nosfabrica.vespa.relay.util.fmtDuration
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeoutOrNull
import java.util.Locale
import kotlin.system.exitProcess

/**
 * `vespa-address-keys start|status|stop`: has the relay beside it move the store's replaceable and addressable events to
 * address keys, and says how far it is (docs/operations.md, "Moving to address keys"). The relay does the work.
 */
fun main(args: Array<String>) {
    val env = System.getenv()
    val code =
        try {
            val command = AddressKeys(BesideRelay(env), MoveFiles(relayFilesFromEnv(env).addressKeys))
            when (args.toList()) {
                listOf("start") -> command.start()
                listOf("status") -> command.status()
                listOf("stop") -> command.stop()
                else -> USAGE.also(System.err::println).let { 2 }
            }
        } catch (e: Exception) {
            System.err.println("address keys: FAILED: ${e.message ?: e}")
            1
        }
    // The store's threads outlive its close.
    exitProcess(code)
}

private class AddressKeys(
    private val beside: BesideRelay,
    private val files: MoveFiles,
) {
    fun status(): Int {
        print(look())
        return 0
    }

    fun start(): Int {
        beside.writable()
        check(!beside.gateOff) { "RELAY_WRITE_GATE=false: the relay would go on moving events while a content node is missing" }
        val look = look()
        if (look.stage == KeyingStage.ADDRESSES || look.wanted) {
            println(if (look.wanted) "Already asked for. Nothing was started twice." else "This store is on address keys already. Nothing to do.")
            print(look)
            return 0
        }
        val refusal = look.notReady() ?: slotsRefusal(VespaSlots(beside.configUrl).read())
        check(refusal == null) { "$refusal. Nothing was started" }
        if (look.stage?.begun == true) println("An earlier move was left unfinished. This one goes on from there.")
        val asked = System.currentTimeMillis()
        files.want()
        repeat(PICKUP_LOOKS) {
            Thread.sleep(PICKUP_LOOK_MS)
            val progress = files.progress()
            if (progress != null && progress.updatedAt >= asked) {
                println("STARTED in the relay, which goes on after a restart until it is done. ${progress.detail}".trim())
                println("next: ask status now and then; stop ends it early")
                return 0
            }
        }
        System.err.println("address keys: asked for, but no relay took it up within ${PICKUP_LOOKS * PICKUP_LOOK_MS / 1_000} s. The request stands, and a relay with this ADDRESS_KEYS_FILE starts it when it boots; stop takes it back")
        return 1
    }

    fun stop(): Int {
        beside.writable()
        if (!files.wanted) {
            println("Nothing was asked for, so there is nothing to stop.")
            return 0
        }
        files.unwant()
        println("STOPPING. The relay stops within seconds. The store works as it is, and start goes on from there: do run it again, or an event deleted as it was being moved may be served meanwhile.")
        return 0
    }

    private fun look(): MoveLook =
        beside.open(readOnly = true).use { store ->
            runBlocking {
                val hold = beside.holdOf(store)
                val memory = withTimeoutOrNull(READ_MS) { store.engineHeadroom() }?.nodes.orEmpty()
                MoveLook(
                    stage = stageOf(store),
                    wanted = files.wanted,
                    progress = files.progress(),
                    held = hold.why,
                    memory = memory.map { it.host to it.memory },
                    now = System.currentTimeMillis(),
                )
            }
        }

    /** Null when Vespa does not say, which is never read as not begun. */
    private suspend fun stageOf(store: VespaEventStore): KeyingStage? =
        withTimeoutOrNull(READ_MS) {
            try {
                store.keyingStage()
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                System.err.println("address keys: the stage could not be read: ${e.message}")
                null
            }
        }

    private fun print(look: MoveLook) = look.lines().forEach(::println)

    private companion object {
        const val READ_MS = 15_000L
        const val PICKUP_LOOKS = 20
        const val PICKUP_LOOK_MS = 1_000L
    }
}

/** Why the move must not start over what the content nodes say, or null: a walk that misses documents ends it too early. */
internal fun slotsRefusal(slots: SlotReport): String? =
    when {
        slots.mayCompact || slots.compacting -> "Vespa may be compacting (allowedlidbloatfactor below 1.0), and searches miss documents while it does"
        slots.down -> slots.away
        else -> null
    }

/** One look at the move: what Vespa says, what was asked for and what the relay last wrote. */
internal class MoveLook(
    val stage: KeyingStage?,
    val wanted: Boolean,
    val progress: MoveProgress?,
    /** Why writes are held, or null. */
    val held: String?,
    /** The share of its memory each content node uses, as proton counts it. */
    val memory: List<Pair<String, Double>>,
    private val now: Long,
) {
    /** Why a move must not start now, or null. */
    fun notReady(): String? =
        when {
            held != null -> "writes are held: $held"
            stage == null -> "Vespa did not say how its events are stored"
            else -> null
        }

    /** The relay writes every two seconds while it is at it. */
    private val silent: Boolean get() = progress == null || now - progress.updatedAt > SILENT_MS

    fun lines(): List<String> =
        buildList {
            add("stage: ${stage?.words ?: "NOT READ"}")
            add("relay: ${relay()}")
            progress?.takeIf { it.runs > 0 }?.let { add("moved: ${moved(it)}") }
            add("writes: " + if (held == null) "not held" else "HELD ($held)")
            add("memory: " + if (memory.isEmpty()) "NOT READ" else memory.joinToString("; ") { (host, used) -> "$host ${percent(used)}" } + " of what proton may use")
            add("next: ${next()}")
        }

    private fun relay(): String =
        when {
            stage == KeyingStage.ADDRESSES -> "nothing left to do"
            !wanted -> if (progress?.state == MoveProgress.State.STOPPED) "stopped" else "not asked to move anything"
            progress == null -> "asked, and has not answered"
            silent -> "asked, and silent for ${fmtDuration(now - progress.updatedAt)}"
            progress.state == MoveProgress.State.WAITING -> "waiting: ${progress.detail.ifEmpty { "about to start" }}"
            progress.state == MoveProgress.State.RETRYING -> "run ${progress.runs} failed and is run again within ten minutes: ${progress.detail}"
            progress.perSecond == null -> "run ${progress.runs}, nothing moved yet: it begins with about three minutes of notice to the other processes"
            else -> "moving, run ${progress.runs}"
        }

    private fun moved(progress: MoveProgress): String =
        buildList {
            add("${progress.moved} events in ${progress.runs} run(s) and ${fmtDuration(progress.spentMs)}")
            if (wanted && !silent) progress.perSecond?.let { add("${it.toLong()} a second over the last five minutes at most") }
            if (progress.spentMs > 0) add("${progress.moved * 1_000 / progress.spentMs} a second on average, notices and the end walk included")
        }.joinToString(", ")

    private fun next(): String =
        when {
            stage == KeyingStage.ADDRESSES -> "done. Never open this store with an older version"
            wanted && silent -> "see that the relay is up; it goes on when it boots"
            wanted && held != null -> "wait: the move goes on once writes are no longer held"
            wanted -> "wait. It ends at stage 3, after a walk that finds nothing left"
            stage?.begun == true -> "UNFINISHED: run start, which goes on from what is left"
            else -> notReady()?.let { "nothing is running, and start would refuse: $it" } ?: "nothing is running. Run start once every process on this Vespa is on this version"
        }

    private fun percent(share: Double): String = String.format(Locale.ROOT, "%.1f%%", share * 100)

    private companion object {
        const val SILENT_MS = 30_000L
    }
}

private const val USAGE =
    "usage: vespa-address-keys status   how the store keeps its events, how many were moved, how fast, and what to do next\n" +
        "       vespa-address-keys start    have the relay move them to address keys; there is no way back\n" +
        "       vespa-address-keys stop     have the relay stop where it is; start goes on from there"
