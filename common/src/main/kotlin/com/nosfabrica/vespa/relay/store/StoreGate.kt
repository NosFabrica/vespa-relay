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
package com.nosfabrica.vespa.relay.store

import com.nosfabrica.vespa.eventstore.StoreGateSettings
import com.nosfabrica.vespa.eventstore.StoreGateState
import com.nosfabrica.vespa.eventstore.StoreHold
import com.nosfabrica.vespa.eventstore.VespaEventStore
import com.nosfabrica.vespa.relay.util.BootClock
import com.nosfabrica.vespa.relay.util.strictDecimal
import com.nosfabrica.vespa.relay.util.strictFlag
import com.nosfabrica.vespa.relay.util.strictInt
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonObjectBuilder
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put

/*
 * What this deployment holds off a Vespa that is reloading or short of memory. The store decides and
 * refuses; here are its settings, its log lines and its document. All three processes read the same settings.
 */

private const val GATE = "RELAY_WRITE_GATE"
private const val MEMORY = "RELAY_WRITE_GATE_MEMORY"
private const val RESUME = "RELAY_WRITE_GATE_RESUME"
private const val READ_FLOOR = "RELAY_READ_FLOOR_PERCENT"
private const val ALARM = "RELAY_WRITE_GATE_ALARM_MINUTES"

/** Past a node's whole reload (21 min on 2026-12-08), so the alarm means something else is wrong. */
private const val DEFAULT_ALARM_MINUTES = 30

/**
 * The store's gate as the environment sets it; null with `RELAY_WRITE_GATE=false`. [background] is a process with
 * no clients: its reads wait for the whole corpus instead of being refused, so nothing it does is lost or retried.
 */
fun storeGateFromEnv(
    env: Map<String, String>,
    background: Boolean = false,
): StoreGateSettings? {
    val memory = env.strictDecimal(MEMORY, 0.0..1.0) ?: 0.90
    val resume = env.strictDecimal(RESUME, 0.0..1.0)
    val floor = env.strictInt(READ_FLOOR, 0..100) ?: 50
    gateAlarmMillis(env)
    if (env.strictFlag(GATE) == false) return null
    if (resume != null && memory > 0 && (resume > memory || resume == 0.0)) error("$RESUME=$resume must be above 0 and at most $MEMORY=$memory, or writes held for memory would never resume.")
    return StoreGateSettings(
        readFloor = if (background) 100 else floor,
        memoryHold = memory.takeIf { it > 0 },
        // A lowered line alone keeps the default distance under it.
        memoryResume = resume ?: (memory - 0.02).coerceAtLeast(memory / 2),
        readsWait = background,
    )
}

/** `RELAY_WRITE_GATE_ALARM_MINUTES`: how long writes may be held before the log and the pages call it an alarm. */
fun gateAlarmMillis(env: Map<String, String>): Long = (env.strictInt(ALARM, 1..Int.MAX_VALUE) ?: DEFAULT_ALARM_MINUTES) * 60_000L

/**
 * The gate as `/stats.json` and the pulse carry it: `heldSince` rather than a duration, so an unchanged hold is an
 * unchanged document. [forOperator] adds what names hosts and quotes errors, which the public page must not.
 */
fun gateDocument(
    state: StoreGateState,
    alarmAfterMillis: Long,
    nowMillis: Long = System.currentTimeMillis(),
    forOperator: Boolean = false,
): JsonObject =
    buildJsonObject {
        put("reachablePercent", state.reachable)
        put("contentNodes", state.nodes)
        putHold("writes", state.writes, alarmAfterMillis, nowMillis, forOperator)
        putHold("reads", state.reads, alarmAfterMillis, nowMillis, forOperator)
        if (forOperator) put("memoryUnread", state.memoryUnread)
    }

private fun JsonObjectBuilder.putHold(
    name: String,
    hold: StoreHold?,
    alarmAfterMillis: Long,
    nowMillis: Long,
    forOperator: Boolean,
) = put(
    name,
    buildJsonObject {
        put("held", hold != null)
        if (hold != null) {
            put("reason", hold.reason.name.lowercase())
            put("detail", if (forOperator) hold.detail else hold.reason.words)
            put("heldSince", hold.sinceMillis / 1000)
            put("overdue", nowMillis - hold.sinceMillis >= alarmAfterMillis)
        }
    },
)

/** One line when a hold begins, changes reason or ends, and one every [remindMillis] while it lasts. */
internal class GateLines(
    private val process: String,
    private val alarmAfterMillis: Long,
    private val remindMillis: Long = REMIND_MS,
) {
    private var writes: StoreHold? = null
    private var reads: StoreHold? = null
    private var saidAt = 0L
    private var unread = false
    private var unreadSaidAt = 0L

    fun lines(
        state: StoreGateState,
        nowMillis: Long,
    ): List<String> {
        val out = ArrayList<String>(2)
        val held = state.writes
        val was = writes
        when {
            held == null -> {
                was?.let { out += "OPEN — writes resume after ${spent(it, nowMillis)} held (${state.nodes} content node(s), the whole corpus searchable)" }
            }

            was?.reason != held.reason -> {
                out += "WRITES HELD — ${held.detail}"
                saidAt = nowMillis
            }

            nowMillis - saidAt >= remindMillis -> {
                val alarm = if (nowMillis - held.sinceMillis >= alarmAfterMillis) "ALARM: " else ""
                out += "${alarm}writes STILL HELD after ${spent(held, nowMillis)} — ${held.detail}"
                saidAt = nowMillis
            }
        }
        if (state.memoryUnread != unread) {
            unread = state.memoryUnread
            out += if (unread) MEMORY_UNREAD else "the content nodes' memory is read again"
            unreadSaidAt = nowMillis
        } else if (unread && nowMillis - unreadSaidAt >= remindMillis) {
            out += MEMORY_UNREAD
            unreadSaidAt = nowMillis
        }
        val closed = state.reads
        if (closed != null && reads == null) out += "READS HELD — ${closed.detail}"
        reads?.let { if (closed == null) out += "reads resume after ${spent(it, nowMillis)} (${state.reachable}% of the corpus searchable)" }
        writes = held
        reads = closed
        return out.map { "$process: store gate $it" }
    }

    private fun spent(
        hold: StoreHold,
        nowMillis: Long,
    ): String = ((nowMillis - hold.sinceMillis) / 1000).let { s -> if (s < 120) "${s}s" else "${s / 60} min" }

    private companion object {
        const val REMIND_MS = 5 * 60_000L

        const val MEMORY_UNREAD = "MEMORY UNREADABLE — Vespa's /metrics/v2/values gives no recent memory reading, so writes are not held for memory"
    }
}

/** Logs [store]'s gate until [scope] ends; nothing for a store opened without one. */
fun logStoreGate(
    process: String,
    store: VespaEventStore,
    alarmAfterMillis: Long,
    scope: CoroutineScope,
) {
    val gate = store.gate
    if (gate == null) {
        System.err.println("$process: RELAY_WRITE_GATE=false — nothing is held off a Vespa that is reloading or short of memory")
        return
    }
    scope.launch {
        val lines = GateLines(process, alarmAfterMillis)
        while (true) {
            lines.lines(gate.value, System.currentTimeMillis()).forEach(System.err::println)
            delay(LOOK_MS)
        }
    }
}

/**
 * Gives the gate's first look at a healthy Vespa time to land, so a boot against one refuses nobody. False when
 * Vespa was not whole within it.
 */
fun awaitFirstLook(store: VespaEventStore): Boolean {
    val gate = store.gate ?: return true
    return runBlocking { withTimeoutOrNull(FIRST_LOOK_MS) { gate.first { it.writes == null } } != null }
}

/** Blocks a boot until the whole corpus is searchable, saying so only when it has to wait. */
fun awaitWholeCorpus(
    process: String,
    store: VespaEventStore,
) = runBlocking {
    if (withTimeoutOrNull(FIRST_LOOK_MS) { store.awaitCorpus() } != null) return@runBlocking
    BootClock.mark("$process: Vespa is not whole yet; the engine starts when it is")
    store.awaitCorpus()
}

private const val LOOK_MS = 1_000L

private const val FIRST_LOOK_MS = 3_000L
