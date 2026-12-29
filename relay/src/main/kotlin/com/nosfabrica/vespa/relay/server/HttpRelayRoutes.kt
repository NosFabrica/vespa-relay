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

import com.vitorpamplona.quartz.nip86RelayManagement.server.Nip86HttpHandler
import com.vitorpamplona.quartz.nipFERelayOverHttp.HttpRelayHandler
import com.vitorpamplona.quartz.nipFERelayOverHttp.HttpRelayLines
import com.vitorpamplona.quartz.nipFERelayOverHttp.HttpRelayReaderStalled
import com.vitorpamplona.quartz.nipFERelayOverHttp.HttpRelayRequest
import com.vitorpamplona.quartz.nipFERelayOverHttp.HttpRelayResponse
import io.ktor.http.ContentType
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpStatusCode
import io.ktor.server.application.ApplicationCall
import io.ktor.server.http.content.suppressCompression
import io.ktor.server.request.contentLength
import io.ktor.server.request.receiveChannel
import io.ktor.server.response.header
import io.ktor.server.response.respond
import io.ktor.server.response.respondBytesWriter
import io.ktor.server.response.respondText
import io.ktor.server.routing.Route
import io.ktor.server.routing.post
import io.ktor.utils.io.ByteWriteChannel
import io.ktor.utils.io.readBuffer
import io.ktor.utils.io.writeFully
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.withTimeout
import kotlinx.io.readByteArray
import java.io.ByteArrayOutputStream
import java.util.zip.GZIPOutputStream
import kotlin.time.Duration.Companion.milliseconds

/**
 * The HTTP command endpoint's settings. [origins] are the URLs a NIP-98 `u` may name, asked per
 * request because the hidden service can come up after the server did; never derived from the request.
 */
class HttpRelay(
    val gate: HttpRelayGate,
    val deadlineMs: Long,
    val origins: () -> List<String>,
    /** How long an admitted request may take to upload its body; a trickle holds its gate slot no longer. */
    val bodyTimeoutMs: Long = DEFAULT_BODY_TIMEOUT_MS,
    /** The byte ceiling for [bodyBudget]; null for [defaultHttpBodyBudgetBytes]. A test lowers it to refuse sooner. */
    bodyBudgetBytes: Long? = null,
) {
    /**
     * What the bodies of every in-flight HTTP command together may hold, before a new one is refused 503. The
     * gate bounds their COUNT, not their bytes, and each body is now up to tens of MiB: without this a burst of
     * large uploads held just short of their deadline could fill the heap ([receiveBudgeted]).
     */
    internal val bodyBudget = ProcessBudget(bodyBudgetBytes ?: defaultHttpBodyBudgetBytes())

    companion object {
        const val DEFAULT_DEADLINE_SECONDS = 30L
        const val DEFAULT_BODY_TIMEOUT_MS = 10_000L
    }
}

/**
 * An eighth of the heap, as the websocket's inbound and outbound budgets are: enough for many ordinary commands.
 * These three budgets are independent, so in the worst case they commit three eighths of the heap at once; that
 * is the intended headroom, leaving the rest for Netty, the store client and the engine's working set. Give them
 * a shared ceiling here only if that margin proves too thin in practice.
 */
internal fun defaultHttpBodyBudgetBytes(): Long = Runtime.getRuntime().maxMemory() / 8

/**
 * NIP-FE's host half: quartz's [HttpRelayHandler] runs the posted frame on a session of [relay];
 * this admits it, reads the body, and writes the answer with its headers and a line-flushed gzip.
 */
fun httpRelayAnswer(
    relay: NostrRelayServer,
    settings: HttpRelay,
): suspend (ApplicationCall) -> Unit {
    val handler = HttpRelayHandler(relay, settings.origins, settings.deadlineMs.milliseconds)
    return { call -> call.answer(handler, settings) }
}

/**
 * `POST /`, the relay's URL, shared as NIP-FE shares it: NIP-86's `application/nostr+json+rpc` is
 * the admin [rpc], anything else a [commands] frame (a command needs no `Content-Type`). With the
 * commands off every POST is the rpc's, as before NIP-FE; with the rpc off, one typed for it is a 404.
 */
fun Route.relayPosts(
    commands: (suspend (ApplicationCall) -> Unit)?,
    rpc: (suspend (ApplicationCall) -> Unit)?,
) {
    if (commands == null && rpc == null) return
    post("/") {
        val answer = if (commands != null && !call.isNip86Call()) commands else rpc
        if (answer == null) call.respond(HttpStatusCode.NotFound) else answer(call)
    }
}

/** Compared as text: parsing would throw on a malformed header, and a command needs none. */
private fun ApplicationCall.isNip86Call(): Boolean {
    val type = request.headers[HttpHeaders.ContentType] ?: return false
    return type.substringBefore(';').trim().equals(Nip86HttpHandler.CONTENT_TYPE, ignoreCase = true)
}

/** Compressed bytes held back between flushes before they are handed to the socket anyway. */
private const val PENDING_LIMIT = 64 * 1024

internal val NDJSON: ContentType = ContentType.parse("application/x-ndjson")

private suspend fun ApplicationCall.answer(
    handler: HttpRelayHandler,
    settings: HttpRelay,
) {
    // The engine counts characters and a UTF-8 character is up to three bytes, so the handler says how much to read.
    val cap = handler.maxBodyBytes ?: (defaultMaxMessageLength * 3L)
    // The gate first, before the upload: a refused request neither buffers its body nor reaches the NIP-98 check.
    settings.gate.through(refused = { respondBusy(settings.gate) }) {
        val read =
            try {
                withTimeout(settings.bodyTimeoutMs) { receiveBudgeted(cap, settings.bodyBudget) }
            } catch (_: TimeoutCancellationException) {
                response.header(HttpHeaders.Connection, "close")
                return@through respondNotice("invalid: the body did not arrive within ${settings.bodyTimeoutMs / 1000.0}s", HttpStatusCode.RequestTimeout)
            }
        when (read) {
            is BoundedBody.TooLarge -> {
                return@through respondNotice("invalid: the body exceeds $cap bytes", HttpStatusCode.PayloadTooLarge)
            }

            is BoundedBody.NoRoom -> {
                return@through respondNotice("rate-limited: the relay is at its limit of buffered HTTP command bytes", HttpStatusCode.ServiceUnavailable)
            }

            is BoundedBody.Body -> {
                try {
                    handler.handle(HttpRelayRequest(request.headers[HttpHeaders.Authorization], read.bytes), KtorAnswer(this))
                } catch (_: HttpRelayReaderStalled) {
                    // The client stopped reading; its connection is dropped with the answer unfinished.
                } finally {
                    // The body leaves the budget only once the handler is done parsing and running it.
                    settings.bodyBudget.add(-read.charged)
                }
            }
        }
    }
}

/** The handler's answer, written through Ktor: a single frame with its status, or a 200 stream. */
private class KtorAnswer(
    private val call: ApplicationCall,
) : HttpRelayResponse {
    override suspend fun single(
        status: Int,
        frame: String,
    ) = call.respondFrames(frame, HttpStatusCode.fromValue(status))

    override suspend fun stream(lines: suspend HttpRelayLines.() -> Unit) =
        call.streaming { sink ->
            try {
                sink.lines()
                sink.finish()
            } finally {
                // A reader that stalled, or a cancelled write, still frees the native deflater.
                sink.release()
            }
        }
}

/**
 * The 200 answer. Gzipped here rather than by the Compression plugin, which holds output until its
 * buffer fills: each [LineSink.flush] is a sync flush, so a line compressed is a line delivered.
 */
internal suspend fun ApplicationCall.streaming(producer: suspend (LineSink) -> Unit) {
    val gzip = acceptsGzip(request.headers[HttpHeaders.AcceptEncoding])
    suppressCompression()
    if (gzip) response.header(HttpHeaders.ContentEncoding, "gzip")
    response.header(HttpHeaders.Vary, HttpHeaders.AcceptEncoding)
    // A buffering proxy (nginx) would otherwise hold every line until the answer ended.
    response.header("X-Accel-Buffering", "no")
    response.header(HttpHeaders.CacheControl, "no-store")
    respondBytesWriter(NDJSON, HttpStatusCode.OK) { producer(LineSink(this, gzip)) }
}

/** Frames out, one per line, optionally through a gzip stream that is sync-flushed on every [flush]. */
internal class LineSink(
    private val out: ByteWriteChannel,
    gzip: Boolean,
) : HttpRelayLines {
    private val pending = ByteArrayOutputStream()
    private val zip = if (gzip) GZIPOutputStream(pending, true) else null

    override suspend fun line(frame: String) {
        val bytes = (frame + "\n").encodeToByteArray()
        if (zip == null) return out.writeFully(bytes)
        zip.write(bytes)
        // Handed on as it grows, so a burst meets the socket's backpressure instead of piling up here.
        if (pending.size() >= PENDING_LIMIT) drainPending()
    }

    override suspend fun flush() {
        zip?.flush()
        drainPending()
        out.flush()
    }

    /** Ends the gzip stream (and frees its native deflater) and sends what is left. */
    suspend fun finish() {
        zip?.close()
        drainPending()
        out.flush()
    }

    /** Frees the deflater of an answer that did not [finish]; idempotent, and writes nothing to the socket. */
    fun release() {
        zip?.close()
    }

    // Taken before the write suspends: a write cancelled mid-way must not send these bytes twice.
    private suspend fun drainPending() {
        if (pending.size() == 0) return
        val bytes = pending.toByteArray()
        pending.reset()
        out.writeFully(bytes)
    }
}

private suspend fun ApplicationCall.respondFrames(
    frame: String,
    status: HttpStatusCode,
) {
    if (status == HttpStatusCode.Unauthorized) response.header(HttpHeaders.WWWAuthenticate, "Nostr")
    if (status == HttpStatusCode.TooManyRequests || status == HttpStatusCode.ServiceUnavailable) response.header(HttpHeaders.RetryAfter, "1")
    response.header(HttpHeaders.CacheControl, "no-store")
    respondText(frame + "\n", NDJSON, status)
}

/** A refusal before any command runs is one NOTICE line, as NIP-FE has it. */
private suspend fun ApplicationCall.respondNotice(
    reason: String,
    status: HttpStatusCode,
) = respondFrames(HttpRelayHandler.notice(reason), status)

private suspend fun ApplicationCall.respondBusy(gate: HttpRelayGate) = respondNotice("rate-limited: the relay is running its limit of ${gate.total} HTTP commands", HttpStatusCode.ServiceUnavailable)

/**
 * The body, or null when it is over [max]. The +1 read catches a lying Content-Length and chunked uploads.
 *
 * Unlike [receiveBudgeted] this charges no process byte budget, so its callers (the NIP-86, OpenRanking, MCP and
 * blocked-ids POST routes) must keep [max] small; the NIP-FE path, whose cap is tens of MiB, uses [receiveBudgeted]
 * instead. Route a caller through [receiveBudgeted] if its [max] ever grows large or its concurrency is unbounded.
 */
internal suspend fun ApplicationCall.receiveBounded(max: Long): ByteArray? {
    if ((request.contentLength() ?: 0) > max) return null
    return receiveChannel().readBuffer(max + 1).readByteArray().takeIf { it.size <= max }
}

/** The outcome of [receiveBudgeted]: the body with what it took from the budget, or why it was refused. */
internal sealed interface BoundedBody {
    class Body(
        val bytes: ByteArray,
        /** What this body holds in the budget until the caller releases it. */
        val charged: Long,
    ) : BoundedBody

    /** Over [receiveBudgeted]'s `max`: a 413. Nothing is left in the budget. */
    object TooLarge : BoundedBody

    /** The budget could not take it: a 503. Nothing is left in the budget. */
    object NoRoom : BoundedBody
}

/** How much body is read and charged at a time, so an over-budget or over-cap upload is cut off early. */
private const val HTTP_BODY_CHUNK = 64L * 1024

/**
 * The body, read and charged to [budget] chunk by chunk so a flood of large uploads cannot outrun the heap:
 * over [max] bytes is [BoundedBody.TooLarge], a chunk the budget cannot take is [BoundedBody.NoRoom], and both
 * release whatever was charged before returning. A [BoundedBody.Body] keeps its [BoundedBody.Body.charged]
 * bytes in [budget] until the caller gives them back, so the body is counted while the handler still holds it.
 *
 * A declared Content-Length over [max] is refused before anything is read; a chunked upload (no Content-Length)
 * has no size to check up front, so it is read and charged a chunk at a time until it crosses [max], buffering up
 * to [max] (plus one [chunk]) before the [BoundedBody.TooLarge]. Either way [budget] bounds the total held.
 */
internal suspend fun ApplicationCall.receiveBudgeted(
    max: Long,
    budget: ProcessBudget,
    chunk: Long = HTTP_BODY_CHUNK,
): BoundedBody {
    val declared = request.contentLength()
    if ((declared ?: 0) > max) return BoundedBody.TooLarge
    val channel = receiveChannel()
    // Sized to the declared length when it is known and fits, so the stream never doubles its backing array as it
    // fills (which would hold up to ~2x the body on each regrow); an unknown length starts at one chunk.
    val body = ByteArrayOutputStream(declared?.takeIf { it in 0..max }?.toInt() ?: chunk.toInt())
    var charged = 0L
    try {
        while (true) {
            val piece = channel.readBuffer(chunk)
            val n = piece.size
            if (n == 0L) break
            if (body.size() + n > max) {
                budget.add(-charged)
                return BoundedBody.TooLarge
            }
            if (!budget.tryAcquire(n)) {
                budget.add(-charged)
                return BoundedBody.NoRoom
            }
            charged += n
            body.write(piece.readByteArray())
        }
    } catch (t: Throwable) {
        budget.add(-charged)
        throw t
    }
    return BoundedBody.Body(body.toByteArray(), charged)
}

/** Unset limits are the defaults', so the body cap and the engine's cap never disagree. */
private val defaultMaxMessageLength: Int =
    checkNotNull(
        com.nosfabrica.vespa.relay.server.config
            .defaultRelayLimits()
            .maxMessageLength,
    )

/**
 * Whether an `Accept-Encoding` admits gzip. A `gzip` entry decides on its own; `*` speaks only for
 * codings the header does not name (RFC 9110 12.5.3).
 */
internal fun acceptsGzip(header: String?): Boolean {
    val weights =
        header
            .orEmpty()
            .split(',')
            .map { it.trim() }
            .filter { it.isNotEmpty() }
            .associate { entry ->
                val parts = entry.split(';').map { it.trim() }
                val q =
                    parts
                        .drop(1)
                        .firstOrNull { it.startsWith("q=", ignoreCase = true) }
                        ?.substring(2)
                        ?.toDoubleOrNull() ?: 1.0
                parts[0].lowercase() to q
            }
    val q = weights["gzip"] ?: weights["*"] ?: return false
    return q > 0
}
