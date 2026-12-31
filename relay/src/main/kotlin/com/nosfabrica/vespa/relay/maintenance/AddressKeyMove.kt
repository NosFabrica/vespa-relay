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
import com.nosfabrica.vespa.relay.util.fmtDuration
import com.nosfabrica.vespa.relay.util.writeDurably
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.doubleOrNull
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.long
import kotlinx.serialization.json.put
import java.io.File
import java.util.concurrent.atomic.AtomicLong

/** Where the store keeps its replaceable and addressable events, by the store's own `documents.keying.stage`. */
internal enum class KeyingStage(
    val words: String,
) {
    EVENT_IDS("0, every event under its event id"),
    PREPARING("1, every process is being told"),
    MOVING("2, the stored events are being moved"),
    ADDRESSES("3, moved to address keys"),
    ;

    /** Begun and not over, whether or not anybody is at it. */
    val begun: Boolean get() = this == PREPARING || this == MOVING
}

/** Read off Vespa for this call: the gauge alone answers 0 until something has asked. */
internal suspend fun VespaEventStore.keyingStage(): KeyingStage {
    engine.existingIds(listOf(NO_ID))
    return KeyingStage.entries[checkNotNull(metrics().gauges["documents.keying.stage"]) { "this store reports no documents.keying.stage" }.toInt()]
}

private val NO_ID = "0".repeat(64)

/** What the relay last wrote of the move, for `vespa-address-keys status`. */
internal data class MoveProgress(
    val state: State,
    /** Why it waits, or what the last run failed with. */
    val detail: String = "",
    val runs: Long = 0,
    /** Over every run. */
    val moved: Long = 0,
    /** Time spent in runs, the notices to other processes included. */
    val spentMs: Long = 0,
    /** Over the last minutes; null until this run has moved something. */
    val perSecond: Double? = null,
    val updatedAt: Long = 0,
) {
    enum class State { WAITING, RUNNING, RETRYING, STOPPED, DONE }

    fun encode(): String =
        buildJsonObject {
            put("state", state.name)
            put("detail", detail)
            put("runs", runs)
            put("moved", moved)
            put("spentMs", spentMs)
            put("perSecond", perSecond)
            put("updatedAt", updatedAt)
        }.toString()

    companion object {
        fun decode(text: String): MoveProgress {
            val json = Json.parseToJsonElement(text).jsonObject
            return MoveProgress(
                State.valueOf(json.getValue("state").jsonPrimitive.content),
                json.getValue("detail").jsonPrimitive.content,
                json.count("runs"),
                json.count("moved"),
                json.count("spentMs"),
                json["perSecond"]?.jsonPrimitive?.doubleOrNull,
                json.count("updatedAt"),
            )
        }

        private fun JsonObject.count(key: String): Long = getValue(key).jsonPrimitive.long
    }
}

/**
 * The two files the command and the relay share: the request, which stands until the move is done or stopped and so
 * outlives a restart, and the relay's [progress].
 */
internal class MoveFiles(
    val progressFile: File,
) {
    private val request = File(progressFile.path + ".wanted")

    val wanted: Boolean get() = request.exists()

    fun want() = writeDurably(request, "vespa-address-keys start\n")

    fun unwant() = check(request.delete() || !request.exists()) { "$request could not be deleted" }

    /** Null when nothing was written yet, or nothing that can be read. */
    fun progress(): MoveProgress? = runCatching { MoveProgress.decode(progressFile.readText()) }.getOrNull()

    fun save(progress: MoveProgress) = writeDurably(progressFile, progress.encode())
}

/**
 * Runs the store's move to address keys while [files] ask for it: a run that fails is run again, and one that a restart
 * cut short goes on at the next boot. The store lets only one process move it at a time.
 */
internal class AddressKeyMover(
    private val files: MoveFiles,
    /** One run of the store's move, told the events moved so far; returns only once the store is moved. */
    private val move: suspend (onMoved: (Long) -> Unit) -> Unit,
    /** Returns once a run may start, having said through its argument what it waits for. */
    private val ready: suspend (waitingFor: (String) -> Unit) -> Unit = {},
    private val now: () -> Long = System::currentTimeMillis,
    private val log: (String) -> Unit = { println("address keys: $it") },
) {
    @Volatile
    private var progress = MoveProgress(MoveProgress.State.WAITING)
    private var saveFailed = false

    suspend fun watch() {
        while (true) {
            if (files.wanted) moveWhileWanted()
            delay(POLL_MS)
        }
    }

    private suspend fun moveWhileWanted() =
        coroutineScope {
            progress = (files.progress() ?: progress).copy(state = MoveProgress.State.WAITING, detail = "", perSecond = null)
            val work = launch { moveUntilDone() }
            while (work.isActive && files.wanted) {
                save()
                withTimeoutOrNull(POLL_MS) { work.join() }
            }
            if (!work.isActive) return@coroutineScope
            work.cancelAndJoin()
            // It may have finished as it was being stopped.
            if (progress.state == MoveProgress.State.DONE) return@coroutineScope
            progress = progress.copy(state = MoveProgress.State.STOPPED, detail = "", perSecond = null)
            save()
            log("stopped, ${progress.moved} event(s) moved so far. The store works as it is; vespa-address-keys start goes on from here")
        }

    private suspend fun moveUntilDone() {
        var failures = 0
        while (true) {
            ready { why ->
                progress = progress.copy(state = MoveProgress.State.WAITING, detail = why, perSecond = null)
                log("waiting: $why")
            }
            val before = progress.moved
            try {
                run()
                progress = progress.copy(state = MoveProgress.State.DONE, detail = "", perSecond = null)
                save()
                files.unwant()
                log("done: the store is on address keys, ${progress.moved} event(s) moved in ${progress.runs} run(s), ${fmtDuration(progress.spentMs)}")
                return
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                failures = if (progress.moved > before) 1 else failures + 1
                val pause = (FIRST_PAUSE_MS shl (failures - 1).coerceAtMost(5)).coerceAtMost(LONGEST_PAUSE_MS)
                val why = e.message?.take(300) ?: e.toString()
                progress = progress.copy(state = MoveProgress.State.RETRYING, detail = why, perSecond = null)
                log("run ${progress.runs} FAILED after ${progress.moved - before} event(s): $why. Going on in ${fmtDuration(pause)}")
                delay(pause)
            }
        }
    }

    /** One run, with [progress] kept up beside it. */
    private suspend fun run() =
        coroutineScope {
            val base = progress.copy(state = MoveProgress.State.RUNNING, detail = "", runs = progress.runs + 1, perSecond = null)
            val startedAt = now()
            val moved = AtomicLong()
            val rate = MoveRate()

            fun look() {
                val at = now()
                progress = base.copy(moved = base.moved + moved.get(), spentMs = base.spentMs + (at - startedAt), perSecond = rate.at(at, moved.get()))
            }
            look()
            log("run ${base.runs} starts${if (base.moved > 0) ", ${base.moved} event(s) moved before it" else ""}: about three minutes of notice to the other processes, then at least two walks over the store")
            val looking =
                launch {
                    var saidAt = startedAt
                    while (true) {
                        delay(POLL_MS)
                        look()
                        if (now() - saidAt < SAY_EVERY_MS) continue
                        saidAt = now()
                        log("${progress.moved} event(s) moved, ${progress.perSecond?.toLong() ?: 0}/s, ${fmtDuration(progress.spentMs)} so far")
                    }
                }
            try {
                // Pages report as they land, so not in order.
                move { n -> moved.accumulateAndGet(n, ::maxOf) }
            } finally {
                looking.cancel()
                look()
            }
        }

    /** A failed save is said once, until one works: only `status` and the count after a restart depend on it. */
    @Synchronized
    private fun save() {
        progress = progress.copy(updatedAt = now())
        try {
            files.save(progress)
            saveFailed = false
        } catch (e: Exception) {
            if (!saveFailed) log("cannot write ${files.progressFile} (${e.message}): status will not show this move")
            saveFailed = true
        }
    }

    internal companion object {
        const val POLL_MS = 2_000L
        const val SAY_EVERY_MS = 60_000L
        const val FIRST_PAUSE_MS = 30_000L
        const val LONGEST_PAUSE_MS = 600_000L
    }
}

/** Events a second over the last [WINDOW_MS], or since the first one moved: a run begins with minutes of notice. */
internal class MoveRate {
    private val looks = ArrayDeque<Pair<Long, Long>>()

    fun at(
        ms: Long,
        moved: Long,
    ): Double? {
        if (moved == 0L) looks.clear()
        looks.addLast(ms to moved)
        // One look at or past the window's edge stays, so the window is a whole one.
        while (looks.size > 2 && looks[1].first <= ms - WINDOW_MS) looks.removeFirst()
        val (from, before) = looks.first()
        return if (ms > from) (moved - before) * 1_000.0 / (ms - from) else null
    }

    private companion object {
        const val WINDOW_MS = 300_000L
    }
}
