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
import kotlin.time.Duration
import kotlin.time.TimeSource

/** How a read through the relay's session stopped. */
internal sealed interface ReadEnd {
    /** EOSE, or the COUNT's answer: everything asked for was sent. */
    data object Answered : ReadEnd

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
    /** The longest a read may run on after its caller stopped waiting; past it the session is closed. */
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
                is Frame.Event -> {
                    onEvent(frame.json)
                    null
                }

                is Frame.Notice -> {
                    onNotice(frame.text)
                    null
                }

                is Frame.End -> {
                    frame.end
                }

                is Frame.Counted -> {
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
        var counted: Frame.Counted? = null
        val end =
            exchange(frame("COUNT", filters), COUNT_ROOM, deadline, Long.MAX_VALUE) { frame ->
                when (frame) {
                    is Frame.Counted -> {
                        counted = frame
                        ReadEnd.Answered
                    }

                    is Frame.Notice -> {
                        notices += frame.text
                        null
                    }

                    is Frame.End -> {
                        frame.end
                    }

                    is Frame.Event -> {
                        null
                    }
                }
            }
        return CountAnswer(counted?.count, counted?.approximate ?: false, end, notices)
    }

    private sealed interface Frame {
        class Event(
            val json: String,
        ) : Frame

        class Notice(
            val text: String,
        ) : Frame

        class Counted(
            val count: Int,
            val approximate: Boolean,
        ) : Frame

        class End(
            val end: ReadEnd,
        ) : Frame
    }

    /**
     * Sends [command] on a fresh session and hands each frame to [step] until it returns how the read ended. A read
     * that has not ended when its caller stops waiting (the deadline, or the caller cancelled) is not closed: the
     * engine would go on working on it anyway, so it runs on, its frames dropped, until it ends or [lingerMax]
     * passes, and the slots the caller holds wait for it ([lingerOn]).
     */
    private suspend fun exchange(
        command: String,
        room: Int,
        deadline: Duration,
        maxBytes: Long,
        step: suspend (Frame) -> ReadEnd?,
    ): ReadEnd {
        if (!deadline.isPositive()) return ReadEnd.Deadline
        val frames = Channel<Frame>(room)
        val ended = CompletableDeferred<Unit>()
        val bytes = AtomicLong()

        val dropping = AtomicBoolean(false)

        // Called on the engine's coroutines, which must not block, so a frame that does not fit ends the read.
        fun offer(
            frame: Frame,
            last: Boolean = false,
        ) {
            if (dropping.get()) {
                if (last) ended.complete(Unit)
                return
            }
            if (frame is Frame.Event && bytes.addAndGet(frame.json.length.toLong()) > maxBytes) {
                frames.trySend(Frame.End(ReadEnd.TooLarge))
                frames.close()
                ended.complete(Unit)
                return
            }
            val sent = frames.trySend(frame)
            if (sent.isClosed) return
            if (sent.isFailure || last) {
                frames.close()
                ended.complete(Unit)
            }
        }
        val sink =
            object : SessionSink {
                override fun message(message: Message) {
                    when (message) {
                        is EventMessage -> offer(Frame.Event(message.event.toJson()))

                        is EoseMessage -> offer(Frame.End(ReadEnd.Answered), last = true)

                        is ClosedMessage -> offer(Frame.End(ReadEnd.Closed(message.message)), last = true)

                        is CountMessage -> offer(Frame.Counted(message.result.count, message.result.approximate), last = true)

                        is NoticeMessage -> offer(Frame.Notice(message.message))

                        // The AUTH challenge every session opens with: this one reads anonymously.
                        else -> Unit
                    }
                }

                override fun raw(json: String) = offer(Frame.Event(eventOf(json)))
            }
        // Not a child of the caller: a read the caller stops waiting for has to outlive it.
        val session =
            background.launch {
                try {
                    relay.serve(sink, CLIENT_ADDRESS) { session ->
                        session.receive(command)
                        ended.await()
                    }
                } catch (e: CancellationException) {
                    throw e
                } catch (e: Exception) {
                    // A backend or policy that throws is the relay's failure, answered as one, as NIP-FE does.
                    offer(Frame.End(ReadEnd.Closed("error: the relay failed this read (${e::class.simpleName})")), last = true)
                }
            }
        val due = TimeSource.Monotonic.markNow() + deadline
        var end: ReadEnd? = null
        try {
            end = drain(frames, due, step)
            return end
        } finally {
            if (end == null || end == ReadEnd.Deadline) {
                dropping.set(true)
                // A frame already queued may have been the end.
                if (frames.tryReceive().getOrNull() is Frame.End || ended.isCompleted) session.cancel() else lingerOn(runOn(session))
            } else {
                session.cancel()
            }
        }
    }

    /** Lets [session] end by itself, within [lingerMax], and closes it then. */
    private fun runOn(session: Job): Job =
        background.launch {
            withTimeoutOrNull(lingerMax) { session.join() }
            session.cancel()
        }

    private suspend fun drain(
        frames: Channel<Frame>,
        due: TimeSource.Monotonic.ValueTimeMark,
        step: suspend (Frame) -> ReadEnd?,
    ): ReadEnd {
        while (true) {
            val left = -due.elapsedNow()
            if (!left.isPositive()) return ReadEnd.Deadline
            val next = withTimeoutOrNull(left) { frames.receiveCatching() } ?: return ReadEnd.Deadline
            // Closed with no ending frame in it: the engine outran the consumer.
            val frame = next.getOrNull() ?: return ReadEnd.Cut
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
