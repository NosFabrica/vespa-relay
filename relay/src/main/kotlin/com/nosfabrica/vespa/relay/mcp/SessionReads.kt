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
package com.nosfabrica.vespa.relay.mcp

import com.nosfabrica.vespa.relay.server.PartialNotice
import com.nosfabrica.vespa.relay.server.ReadTimeLimit
import com.vitorpamplona.quartz.nip01Core.relay.commands.toClient.ClosedMessage
import com.vitorpamplona.quartz.nip01Core.relay.commands.toClient.CountMessage
import com.vitorpamplona.quartz.nip01Core.relay.commands.toClient.EoseMessage
import com.vitorpamplona.quartz.nip01Core.relay.commands.toClient.EventMessage
import com.vitorpamplona.quartz.nip01Core.relay.commands.toClient.Message
import com.vitorpamplona.quartz.nip01Core.relay.commands.toClient.NoticeMessage
import com.vitorpamplona.quartz.nip01Core.relay.server.RelayServerBase
import com.vitorpamplona.quartz.nip01Core.relay.server.SessionSink
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.AtomicReference
import kotlin.time.Duration
import kotlin.time.TimeSource

/** How a read through the relay's session stopped. */
internal sealed interface ReadEnd {
    /** EOSE, or the COUNT's answer: everything asked for was sent. */
    data object Answered : ReadEnd

    /** EOSE, but part of the relay's index did not answer: the events sent are right and others may be missing. */
    data object Partial : ReadEnd

    /** The relay refused or ended it, with its NIP-01 reason (`auth-required:`, `rate-limited:`, `error:` …). */
    data class Closed(
        val reason: String,
    ) : ReadEnd

    /** Not finished by the deadline. */
    data object Deadline : ReadEnd

    /** More frames than [SessionReads.req]'s room was given waited on a slow consumer. */
    data object Cut : ReadEnd

    /** The events sent passed the read's byte budget; those within it were handed on. */
    data object TooLarge : ReadEnd
}

/** What a read's session hands its caller, in order. */
internal sealed interface ReadFrame {
    class Event(
        val json: String,
    ) : ReadFrame

    class Notice(
        val text: String,
    ) : ReadFrame

    class Counted(
        val count: Int,
        val approximate: Boolean,
    ) : ReadFrame

    class End(
        val end: ReadEnd,
    ) : ReadFrame
}

/**
 * A read's frames on their way to its caller: at most [room] wait, and the events' JSON stops at [maxBytes]. Frames are
 * offered on the engine's coroutines, which must not block, so a frame that does not fit ends the read; how it ended is
 * kept beside the queue, so the end reaches the caller even when no room was left for it.
 */
internal class FrameQueue(
    room: Int,
    private val maxBytes: Long,
) {
    private val frames = Channel<ReadFrame>(room)
    private val bytes = AtomicLong()
    private val dropping = AtomicBoolean(false)
    private val endedAs = AtomicReference<ReadEnd?>(null)

    /** Completed once the read has ended, or its caller has gone and its end arrived: the session closes then. */
    val ended = CompletableDeferred<Unit>()

    fun offer(
        frame: ReadFrame,
        last: Boolean = false,
    ) {
        if (dropping.get()) {
            if (last) ended.complete(Unit)
            return
        }
        if (frame is ReadFrame.Event && bytes.addAndGet(frame.json.length.toLong()) > maxBytes) return end(ReadEnd.TooLarge)
        val sent = frames.trySend(frame)
        if (sent.isClosed) return
        // Out of room: an event the caller never sees cuts the read, and an end that did not fit is still the end.
        if (sent.isFailure) return end((frame as? ReadFrame.End)?.end ?: ReadEnd.Cut)
        if (last) {
            frames.close()
            ended.complete(Unit)
        }
    }

    private fun end(how: ReadEnd) {
        endedAs.compareAndSet(null, how)
        frames.close()
        ended.complete(Unit)
    }

    /** The next frame within [left], or null past it; once the queued frames are out, the end that found no room. */
    suspend fun next(left: Duration): ReadFrame? {
        val next = withTimeoutOrNull(left) { frames.receiveCatching() } ?: return null
        return next.getOrNull() ?: ReadFrame.End(endedAs.get() ?: ReadEnd.Cut)
    }

    /** Drops every frame from now on; true when the read had already ended. */
    fun abandon(): Boolean {
        dropping.set(true)
        // A frame already queued may have been the end.
        return frames.tryReceive().getOrNull() is ReadFrame.End || endedAs.get() != null || ended.isCompleted
    }
}

/** A COUNT's answer: the count, or how it ended without one. */
internal class CountAnswer(
    val count: Int?,
    val approximate: Boolean,
    val end: ReadEnd,
    val notices: List<String>,
)

/**
 * Reads as a client of [relay]: each one a session of its own, fed the frame a socket would carry, so the
 * limits, the lens rule, the replay gate and the partial notice apply exactly as on the websocket.
 */
internal class SessionReads(
    private val relay: RelayServerBase,
    /** Where a read the caller stopped waiting for runs on to its end, holding its slots ([lingerOn]). */
    private val background: CoroutineScope,
    /** The longest any read may run on after its caller stopped waiting; its own engine limit usually ends it sooner. */
    private val lingerMax: Duration,
) {
    /**
     * A REQ over [filters], each stored event's JSON to [onEvent] in the order the relay sent it, up to EOSE.
     * [room] is the frames that may wait for [onEvent], and [maxBytes] the most event JSON the read takes before it
     * ends [ReadEnd.TooLarge]; a NOTICE goes to [onNotice].
     */
    suspend fun req(
        filters: List<JsonObject>,
        room: Int,
        deadline: Duration,
        maxBytes: Long = Long.MAX_VALUE,
        onNotice: (String) -> Unit = {},
        onEvent: suspend (String) -> Unit,
    ): ReadEnd =
        exchange(frame("REQ", filters), room, deadline, maxBytes) { frame ->
            when (frame) {
                is ReadFrame.Event -> {
                    onEvent(frame.json)
                    null
                }

                is ReadFrame.Notice -> {
                    onNotice(frame.text)
                    null
                }

                is ReadFrame.End -> {
                    frame.end
                }

                is ReadFrame.Counted -> {
                    null
                }
            }
        }

    /** A NIP-45 COUNT over [filters]; a filter without `limit` is counted whole. */
    suspend fun count(
        filters: List<JsonObject>,
        deadline: Duration,
    ): CountAnswer {
        val notices = mutableListOf<String>()
        var counted: ReadFrame.Counted? = null
        val end =
            exchange(frame("COUNT", filters), COUNT_ROOM, deadline, Long.MAX_VALUE) { frame ->
                when (frame) {
                    is ReadFrame.Counted -> {
                        counted = frame
                        ReadEnd.Answered
                    }

                    is ReadFrame.Notice -> {
                        notices += frame.text
                        null
                    }

                    is ReadFrame.End -> {
                        frame.end
                    }

                    is ReadFrame.Event -> {
                        null
                    }
                }
            }
        return CountAnswer(counted?.count, counted?.approximate ?: false, end, notices)
    }

    /**
     * Sends [command] on a fresh session and hands each frame to [step] until it returns how the read ended. A read
     * that has not ended when its caller stops waiting (the deadline, or the caller cancelled) is not closed: the
     * engine goes on working on it up to the limit it was given, so it runs on, its frames dropped, until it ends or
     * that limit passes, and the slots the caller holds wait for it ([lingerOn]).
     */
    private suspend fun exchange(
        command: String,
        room: Int,
        deadline: Duration,
        maxBytes: Long,
        step: suspend (ReadFrame) -> ReadEnd?,
    ): ReadEnd {
        if (!deadline.isPositive()) return ReadEnd.Deadline
        // Past the caller's own wait, so that wait is what names the end, not the engine's error.
        val engineLimit = deadline + RelayMcp.ENGINE_SLACK
        val engineDue = TimeSource.Monotonic.markNow() + engineLimit
        val queue = FrameQueue(room, maxBytes)
        val sink =
            object : SessionSink {
                // The relay sends the notice on the read's own thread before its EOSE, and each read has a connection to itself.
                @Volatile private var partial = false

                override fun message(message: Message) {
                    when (message) {
                        is EventMessage -> queue.offer(ReadFrame.Event(message.event.toJson()))

                        is EoseMessage -> queue.offer(ReadFrame.End(if (partial) ReadEnd.Partial else ReadEnd.Answered), last = true)

                        is ClosedMessage -> queue.offer(ReadFrame.End(ReadEnd.Closed(message.message)), last = true)

                        is CountMessage -> queue.offer(ReadFrame.Counted(message.result.count, message.result.approximate), last = true)

                        is NoticeMessage -> if (message.message == PartialNotice.MESSAGE) partial = true else queue.offer(ReadFrame.Notice(message.message))

                        // The AUTH challenge every session opens with: this one reads anonymously.
                        else -> Unit
                    }
                }

                override fun raw(json: String) = queue.offer(ReadFrame.Event(eventOf(json)))
            }
        // Not a child of the caller: a read the caller stops waiting for has to outlive it.
        val session =
            background.launch {
                try {
                    relay.serve(sink, CLIENT_ADDRESS) { session ->
                        ReadTimeLimit.of(session.policy)?.limit = engineLimit
                        session.receive(command)
                        queue.ended.await()
                    }
                } catch (e: CancellationException) {
                    throw e
                } catch (e: Exception) {
                    // A backend or policy that throws is the relay's failure, answered as one, as NIP-FE does.
                    queue.offer(ReadFrame.End(ReadEnd.Closed("error: the relay failed this read (${e::class.simpleName})")), last = true)
                }
            }
        val due = TimeSource.Monotonic.markNow() + deadline
        var end: ReadEnd? = null
        try {
            end = drain(queue, due, step)
            return end
        } finally {
            if (end == null || end == ReadEnd.Deadline) {
                if (queue.abandon()) session.cancel() else lingerOn(runOn(session, minOf(lingerMax, -engineDue.elapsedNow() + RelayMcp.LINGER_MARGIN)))
            } else {
                session.cancel()
            }
        }
    }

    /** Lets [session] end by itself, within [atMost], and closes it then. */
    private fun runOn(
        session: Job,
        atMost: Duration,
    ): Job =
        background.launch {
            withTimeoutOrNull(atMost) { session.join() }
            session.cancel()
        }

    private suspend fun drain(
        queue: FrameQueue,
        due: TimeSource.Monotonic.ValueTimeMark,
        step: suspend (ReadFrame) -> ReadEnd?,
    ): ReadEnd {
        while (true) {
            val left = -due.elapsedNow()
            if (!left.isPositive()) return ReadEnd.Deadline
            val frame = queue.next(left) ?: return ReadEnd.Deadline
            step(frame)?.let { return it }
        }
    }

    companion object {
        /** The subscription id every read uses; each runs on its own session, so they never meet. */
        const val SUB_ID = "mcp"

        /** Who the policies see asking: no client address, since the agent's is not ours to pass on. */
        private val CLIENT_ADDRESS: String? = null

        private const val COUNT_ROOM = 64
        private const val EVENT_PREFIX = """["EVENT","$SUB_ID","""

        /** The frame a client would send: `["REQ","mcp",{…},…]`. */
        fun frame(
            verb: String,
            filters: List<JsonObject>,
        ): String = JsonArray(listOf(JsonPrimitive(verb), JsonPrimitive(SUB_ID)) + filters).toString()

        /** The event out of an `["EVENT","mcp",{…}]` frame the engine spliced as text. */
        fun eventOf(frame: String): String {
            if (frame.startsWith(EVENT_PREFIX) && frame.endsWith("]")) return frame.substring(EVENT_PREFIX.length, frame.length - 1)
            return (Json.parseToJsonElement(frame) as JsonArray)[2].toString()
        }
    }
}
