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
package com.nosfabrica.vespa.relay.server

import com.nosfabrica.vespa.relay.server.config.defaultRelayLimits
import com.nosfabrica.vespa.relay.server.config.messageBytes
import com.vitorpamplona.quartz.nip01Core.relay.server.policies.RelayLimits
import kotlinx.coroutines.delay
import java.util.concurrent.atomic.AtomicLong

/** Outbound frames a connection may queue on top of one whole stored page before it is treated as a slow consumer. */
internal const val MAX_OUTGOING_BUFFER = 8192

/**
 * One connection's frame bound: the largest stored page [limits] let one REQ ask for, plus [MAX_OUTGOING_BUFFER].
 * The store builds a page whole before a row is sent, so a page the relay agreed to serve never trips it.
 */
internal fun outboundFrameCap(limits: RelayLimits?): Int {
    val filters = (limits?.maxFilters ?: defaultRelayLimits().maxFilters ?: 1).toLong()
    val perFilter = (limits?.maxLimit ?: defaultRelayLimits().maxLimit ?: 0).toLong()
    return (filters * perFilter + MAX_OUTGOING_BUFFER).coerceAtMost(MAX_OUTGOING_FRAMES.toLong()).toInt()
}

/** The most frames any connection may queue, whatever the limits allow one REQ: raised limits do not unbound it. */
internal const val MAX_OUTGOING_FRAMES = 1 shl 20

/**
 * What every connection of the process holds together, against one [limit]; what a connection does while it is
 * [exhausted] is its holder's rule: [PROCESS_OUTBOUND] and [QueuedChars.overBudget] outbound, [NativeInbound.budget] inbound.
 */
internal class ProcessBudget(
    val limit: Long,
) {
    private val held = AtomicLong()

    fun add(amount: Long) {
        held.addAndGet(amount)
    }

    fun held(): Long = held.get()

    /** Whether [more] on top of what is held passes the limit. */
    fun exhausted(more: Long = 0): Boolean = held.get() + more > limit

    /**
     * Takes [amount] only if it fits under [limit], as one step: true when taken. For a reader that must refuse
     * rather than overshoot (the HTTP body budget), where a check-then-[add] would let two callers both pass.
     */
    fun tryAcquire(amount: Long): Boolean {
        while (true) {
            val cur = held.get()
            if (cur + amount > limit) return false
            if (held.compareAndSet(cur, cur + amount)) return true
        }
    }
}

/**
 * Characters queued to every connection: an eighth of the heap, a quarter of it in bytes at worst (UTF-16). No one page
 * the relay agreed to serve is cut for its size ([outboundFrameCap]), but many slow readers each holding a large page
 * would exhaust the heap: past this a connection's commands wait on its unread answers ([QueuedChars.awaitRoom]), and
 * one holding more than [MAX_OUTGOING_CHARS], reading nothing for [PRESSED_STALL_MS], or reading too little of it
 * ([QueuedChars.hoards]), is a slow consumer.
 */
internal val PROCESS_OUTBOUND = ProcessBudget(Runtime.getRuntime().maxMemory() / 8)

/**
 * The bytes every connection may together hold of what clients sent: an eighth of the heap, and room
 * for two messages of the engine's length, so a small heap still takes one.
 */
internal fun defaultInboundBudget(limits: RelayLimits): Long = maxOf(Runtime.getRuntime().maxMemory() / 8, 2 * messageBytes(limits))

/** What one connection may hold of its input however short the process's budget is: every ordinary message fits. */
internal const val INBOUND_SHARE_BYTES = 65_536

/**
 * One connection's queued characters, counted into [budget] as well. Locked, not atomic, so that [release] at
 * close hands back exactly what the connection still held while a writer may be subtracting: a leak here would
 * count against every connection for the life of the process.
 */
internal class QueuedChars(
    private val budget: ProcessBudget,
) {
    private var held = 0L
    private var released = false

    /** Characters the socket has taken from this connection's queue, ever. */
    private var taken = 0L

    /** What the connection holds after [chars] more, or fewer. */
    @Synchronized
    fun add(chars: Long): Long {
        if (released) return 0
        held += chars
        if (chars < 0) taken -= chars
        budget.add(chars)
        return held
    }

    @Synchronized
    fun held(): Long = held

    /** Over [own] while the process is over its [budget]: the share of the shortage this connection must give back. */
    fun overBudget(own: Long): Boolean = held() > own && budget.exhausted()

    /** A socket that took nothing for [waitedMs]: too long at [stallMs] over [own], or at [PRESSED_STALL_MS] while the process is over its budget. */
    fun stalled(
        waitedMs: Long,
        own: Long,
        stallMs: Long,
    ): Boolean = (waitedMs >= stallMs && held() > own) || (waitedMs >= PRESSED_STALL_MS && overBudget(0))

    private var hoardingSince = 0L
    private var hoardedThen = NOT_HOARDING
    private var takenThen = 0L

    /**
     * Asked every second or so: the process has been over its [budget] for [WRITER_STALL_MS] and this connection, over
     * [UNREAD_AT_PRESSURE_CHARS] throughout, has not taken half of what it held. A client reading a trickle never
     * stalls, and a few of them would otherwise keep every other connection under the rules for a shortage. Counted in
     * what it took, not in what is left: pages that arrive meanwhile are not the client's failure to read.
     */
    @Synchronized
    fun hoards(nowMs: Long): Boolean {
        if (held <= UNREAD_AT_PRESSURE_CHARS || !budget.exhausted()) {
            hoardedThen = NOT_HOARDING
            return false
        }
        if (hoardedThen != NOT_HOARDING) {
            if (nowMs - hoardingSince < WRITER_STALL_MS) return false
            if (taken - takenThen < hoardedThen / 2) return true
        }
        hoardingSince = nowMs
        hoardedThen = held
        takenThen = taken
        return false
    }

    /** Before a command runs: while the process is over its budget, a client's next answers wait for it to read these. */
    suspend fun awaitRoom() {
        while (overBudget(UNREAD_AT_PRESSURE_CHARS)) delay(ROOM_CHECK_MS)
    }

    /** At close: whatever is still queued leaves the process budget, once. */
    @Synchronized
    fun release() {
        if (released) return
        released = true
        budget.add(-held)
        held = 0
    }

    private companion object {
        const val NOT_HOARDING = -1L
    }
}

/** Outbound characters a connection may hold queued without question; past it, only a stalled writer is a slow consumer. */
internal const val MAX_OUTGOING_CHARS = 16L * 1024 * 1024

/** How long the writer may wait on one frame before a connection over [MAX_OUTGOING_CHARS] is a slow consumer. */
internal const val WRITER_STALL_MS = 30_000L

/**
 * The same wait while the process is over [PROCESS_OUTBOUND], whatever the connection holds. Not shorter: the kernel asks
 * for more only once about a third of its send buffer, megabytes of it, has gone, so a client reading a steady
 * 200 KB/s takes nothing for 7.5 s at a time, and one at 100 KB/s for 15 s.
 */
internal const val PRESSED_STALL_MS = 30_000L

/** Characters a connection may have unread and still have its commands run while the process is over [PROCESS_OUTBOUND]. */
private const val UNREAD_AT_PRESSURE_CHARS = 64L * 1024
private const val ROOM_CHECK_MS = 50L

/** How long a slow consumer's close frame gets before the session is torn down anyway. */
internal const val CLOSE_GRACE_MS = 5_000L

/** The ping that makes a peer that walked off NAT detectable, and the silence after which its session is reaped. */
internal const val PING_PERIOD_MS = 30_000L
internal const val SILENCE_TIMEOUT_MS = 60_000L

/** How often a connection is pinged, and how long it may say nothing before it is reaped; tests shorten both. */
data class Keepalive(
    val pingPeriodMs: Long = PING_PERIOD_MS,
    val silenceTimeoutMs: Long = SILENCE_TIMEOUT_MS,
)

/** Commands queued from one connection before its reads pause, and the depth at which they resume. */
internal const val PAUSE_READS_AT = 64
internal const val RESUME_READS_AT = 16

/** The same bound in characters, since one message may be megabytes: 64 messages at the engine's default length. */
internal const val PAUSE_READS_AT_CHARS = 16L * 1024 * 1024
internal const val RESUME_READS_AT_CHARS = PAUSE_READS_AT_CHARS / 4

/** Every time a connection's reads paused for its own backlog, and resumed; counted for tests and diagnosis. */
internal object InboundReads {
    val pauses = AtomicLong()
    val resumes = AtomicLong()
}
