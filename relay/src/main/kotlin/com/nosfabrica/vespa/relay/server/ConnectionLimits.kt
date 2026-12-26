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
}

/**
 * Characters queued to every connection: an eighth of the heap, a quarter of it in bytes at worst (UTF-16). No one page
 * the relay agreed to serve is cut for its size ([outboundFrameCap]), but many slow readers each holding a large page
 * would exhaust the heap: past this, a connection holding more than [MAX_OUTGOING_CHARS] of it is a slow consumer.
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

    /** What the connection holds after [chars] more, or fewer. */
    @Synchronized
    fun add(chars: Long): Long {
        if (released) return 0
        held += chars
        budget.add(chars)
        return held
    }

    @Synchronized
    fun held(): Long = held

    /** Over [own] while the process is over its [budget]: the share of the shortage this connection must give back. */
    fun overBudget(own: Long): Boolean = held() > own && budget.exhausted()

    /** At close: whatever is still queued leaves the process budget, once. */
    @Synchronized
    fun release() {
        if (released) return
        released = true
        budget.add(-held)
        held = 0
    }
}

/** Outbound characters a connection may hold queued without question; past it, only a stalled writer is a slow consumer. */
internal const val MAX_OUTGOING_CHARS = 16L * 1024 * 1024

/** How long the writer may wait on one frame before a connection over [MAX_OUTGOING_CHARS] is a slow consumer. */
internal const val WRITER_STALL_MS = 30_000L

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
