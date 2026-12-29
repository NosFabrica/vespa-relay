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

import com.vitorpamplona.quartz.nip01Core.relay.server.RelaySession
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineExceptionHandler
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.launch
import java.util.concurrent.atomic.AtomicInteger

private val inboundScope =
    CoroutineScope(
        SupervisorJob() + Dispatchers.Default +
            // An Error a reader rethrows is the process's to hear of (watchForFatals), on whichever thread it ran.
            CoroutineExceptionHandler { _, e -> Thread.currentThread().let { it.uncaughtExceptionHandler.uncaughtException(it, e) } },
    )

/**
 * The commands one native connection has sent and the relay has not run: run in order by one coroutine, and while
 * they are many, or the process holds too much input, the socket's reads are paused. Reads pause and resume on the
 * event loop alone.
 */
internal class NativeInbox(
    private val channel: io.netty.channel.Channel,
    private val reads: NativeInbound,
    private val decoder: InboundFrameDecoder,
    /** Suspends while the client leaves too many answers unread for the next command to run. */
    private val awaitRoom: suspend () -> Unit = {},
    private val closing: () -> Boolean,
) {
    /** The relay's own work on the connection, run in its turn among the commands. */
    private class Errand(
        val run: suspend () -> Unit,
    )

    /** What is not yet run, in order: a command read, as a String or an [OversizedMessage], or an [Errand]. */
    private val commands = Channel<Any>(Channel.UNLIMITED)
    private val depth = AtomicInteger()
    private val chars = QueuedChars(reads.budget)

    /** OKs this connection is owed: an EVENT or AUTH read and not yet answered, which a store may answer late. */
    private val oksOwed = AtomicInteger()
    private lateinit var reader: Job

    /** Whether this connection's reads are paused for its own backlog. */
    val paused: Boolean get() = pausedSince != IDLE

    /** Whether every command read has been run and every OK owed was sent. */
    val answered: Boolean get() = depth.get() == 0 && oksOwed.get() <= 0

    /** An OK went out. */
    fun okSent() {
        oksOwed.decrementAndGet()
    }

    /** Runs the commands on [session], which closes after the last of them; what cannot be answered is [fail]ed. */
    fun start(
        session: RelaySession,
        fail: (Throwable) -> Unit,
    ) {
        reader =
            inboundScope.launch {
                try {
                    for (item in commands) {
                        val length = charsOf(item)
                        val held = chars.add(-length.toLong())

                        fun crossed(mark: Long) = held <= mark && held + length > mark
                        if (depth.decrementAndGet() == RESUME_READS_AT || crossed(RESUME_READS_AT_CHARS) || crossed(INBOUND_SHARE_BYTES.toLong())) channel.eventLoop().execute(resumeIfShort)
                        // The command leaves the per-connection queue accounting above so its reads can resume, but
                        // it is still in the heap — parsed, and perhaps parked in the ingest pipeline — until it has
                        // run, so it stays counted against the process budget until then, or a flood of connections
                        // each running one large command would hold megabytes the budget cannot see.
                        reads.budget.add(length.toLong())
                        try {
                            awaitRoom()
                            when (item) {
                                is Errand -> item.run()
                                is OversizedMessage -> session.receive(refusable(item))
                                else -> session.receive(item as String)
                            }
                        } finally {
                            reads.budget.add(-length.toLong())
                        }
                    }
                } catch (e: CancellationException) {
                    throw e
                } catch (e: Throwable) {
                    // A connection that cannot answer its commands ends.
                    fail(e)
                    if (e is Error) throw e
                }
            }
        // Closed only once the reader is done, as serve() does: a close from the loop could land between a REQ starting
        // and its registering, and leave that subscription live, unreachable, in the fan-out index for good.
        reader.invokeOnCompletion { session.close() }
    }

    /** The connection is gone: the commands not yet run are dropped, and the one running is cancelled. */
    fun end() {
        chars.release()
        commands.close()
        reader.cancel()
    }

    /** A command for the reader, counted before it is queued: the reader may take it, and count it out, at once. */
    fun queue(item: Any) {
        val length = charsOf(item)
        val owesOk = owesOk(if (item is OversizedMessage) item.head else item as String)
        val held = chars.add(length.toLong())
        val waiting = depth.incrementAndGet()
        if (owesOk) oksOwed.incrementAndGet()
        if (commands.trySend(item).isFailure) {
            chars.add(-length.toLong())
            depth.decrementAndGet()
            if (owesOk) oksOwed.decrementAndGet()
        } else if (waiting >= PAUSE_READS_AT || held >= PAUSE_READS_AT_CHARS || overShare(held)) {
            pauseReads()
        }
    }

    /** Runs [work] once every command already read has run. */
    fun afterCommands(work: suspend () -> Unit) {
        depth.incrementAndGet()
        if (commands.trySend(Errand(work)).isFailure) depth.decrementAndGet()
    }

    /** Whether [held] characters of waiting commands are more than this connection may hold while the process is short. */
    private fun overShare(held: Long): Boolean = held > INBOUND_SHARE_BYTES && reads.budget.exhausted()

    /** Since when this connection's reads have been paused for its own backlog, or [IDLE]; the loop's own. */
    private var pausedSince = IDLE

    private fun pauseReads() {
        channel.config().isAutoRead = false
        if (pausedSince == IDLE) {
            pausedSince = System.nanoTime()
            InboundReads.pauses.incrementAndGet()
        }
    }

    /** Reads on again, and the time they were paused taken off the held message's clock: it was ours, not the client's. */
    fun resumeReads() {
        channel.config().isAutoRead = true
        val since = pausedSince
        if (since != IDLE) {
            decoder.resumedAfter(since)
            InboundReads.resumes.incrementAndGet()
        }
        pausedSince = IDLE
    }

    /** An EVENT or AUTH, which NIP-01 and NIP-42 owe an OK; one that never gets one is waited for until the grace ends. */
    private fun owesOk(command: String): Boolean {
        var i = 0
        while (i < command.length && command[i].isWhitespace()) i++
        if (i >= command.length || command[i] != '[') return false
        i++
        while (i < command.length && command[i].isWhitespace()) i++
        return command.startsWith("\"EVENT\"", i) || command.startsWith("\"AUTH\"", i)
    }

    private fun charsOf(item: Any): Int =
        when (item) {
            is Errand -> 0
            is OversizedMessage -> item.head.length
            else -> (item as String).length
        }

    /**
     * The head of a message too long for the engine, padded past its length: quartz refuses it on length
     * and reads the id or sub id off the head, so the answer is quartz's own. Remove with [FrameIdScanner].
     */
    private fun refusable(message: OversizedMessage): String = message.head + reads.padding

    /** On the event loop, where reads are also paused, so the two never cross: reads resume once the backlog is short. */
    val resumeIfShort =
        Runnable {
            if (!closing() && depth.get() <= RESUME_READS_AT && chars.held() <= RESUME_READS_AT_CHARS && !overShare(chars.held())) resumeReads()
        }

    private companion object {
        const val IDLE = Long.MIN_VALUE
    }
}
