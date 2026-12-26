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

import com.nosfabrica.vespa.relay.server.NDJSON
import com.nosfabrica.vespa.relay.server.streaming
import io.ktor.http.ContentType
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpStatusCode
import io.ktor.server.application.ApplicationCall
import io.ktor.server.response.header
import io.ktor.server.response.respondText
import io.ktor.server.routing.get
import kotlinx.coroutines.Deferred
import kotlinx.coroutines.async
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.coroutineScope
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import kotlin.time.TimeSource

/**
 * `GET /mcp/search`: a search's every event as NDJSON, one signed event per line, streamed with gzip when
 * accepted. Stateless, so it runs the search again under a call's own limits; an answer cut short, or read from
 * part of the index, ends with a [truncation] line, which a whole one never carries.
 */
internal suspend fun ApplicationCall.export(mcp: RelayMcp) {
    val q =
        try {
            exportQuery(mcp, request.queryParameters)
        } catch (e: AgentQuery.Refused) {
            return respondPlain(HttpStatusCode.BadRequest, e.message!!)
        } catch (_: AgentQuery.Empty) {
            return respondEmptyExport()
        }
    // The link of a call made on an npub URL carries that npub as its observer, so the export counts against the same allowance.
    val npub = request.queryParameters["observer"]?.let { Nip19.observerHex(it) }
    val ran =
        mcp.slots.inSlot(McpClient(clientOf(mcp.config.trustedProxyHops), npub), export = true) {
            mcp.slots.inDeepSlot(q) { streamExport(mcp, q) }
        }
    val busy = (ran as? Slotted.Busy) ?: ((ran as? Slotted.Ran)?.value as? Slotted.Busy) ?: return
    response.header(HttpHeaders.RetryAfter, CallSlots.RETRY_SECONDS.toString())
    respondPlain(HttpStatusCode.ServiceUnavailable, busy.reason)
}

/**
 * The export's lines: a newest-first search page by page ([ExportPages]), so a slow reader holds one page; any other
 * in one read (no cursor resumes a relevance order, and words expand on every page), held to [EXPORT_RANKED_BYTES].
 */
private suspend fun ApplicationCall.streamExport(
    mcp: RelayMcp,
    q: AgentQuery,
) = coroutineScope {
    val due = TimeSource.Monotonic.markNow() + mcp.exportDeadline
    val lines = Channel<String>(Channel.RENDEZVOUS)
    val read: Deferred<ReadEnd> =
        if (!q.pageable) {
            val seen = HashSet<String>()
            async {
                try {
                    // The engine's frames wait in the read's own buffer, up to the byte budget; these wait for the socket.
                    mcp.reads.req(q.filters, mcp.room(q), mcp.exportDeadline, EXPORT_RANKED_BYTES) { json ->
                        val id = EVENT_ID.find(json)?.groupValues?.get(1)
                        if (id == null || seen.add(id)) lines.send(json)
                    }
                } finally {
                    lines.close()
                }
            }
        } else {
            async {
                try {
                    val pages = ExportPages(mcp.reads, q.filters, mcp.maxLimit, due)
                    while (true) lines.send(pages.next() ?: break)
                    pages.end
                } finally {
                    lines.close()
                }
            }
        }
    val first = lines.receiveCatching().getOrNull()
    if (first == null) {
        when (val end = read.await()) {
            ReadEnd.Answered -> respondEmptyExport()
            ReadEnd.Partial -> respondPlain(HttpStatusCode.ServiceUnavailable, "Part of the relay's index did not answer and the rest holds no match; try again later.")
            is ReadEnd.Closed -> respondPlain(statusOf(end.reason), "The relay refused this export: ${end.reason}")
            ReadEnd.Deadline -> respondPlain(HttpStatusCode.ServiceUnavailable, "No answer within ${mcp.exportDeadline.inWholeSeconds} s; narrow the query.")
            ReadEnd.Cut -> respondPlain(HttpStatusCode.ServiceUnavailable, "The export was cut short; try again with a smaller limit.")
            ReadEnd.TooLarge -> respondPlain(HttpStatusCode.ServiceUnavailable, "The export's first events passed its size budget; narrow the query or lower limit.")
        }
        return@coroutineScope
    }
    exportHeaders()
    streaming { sink ->
        try {
            val pace = ReaderPace()
            var written = 0
            var next: String = first
            var slow = false
            while (true) {
                pace.timed(next.length) { sink.line(next) }
                written++
                if (pace.tooSlow()) {
                    slow = true
                    read.cancel()
                    break
                }
                next = lines.tryReceive().getOrNull() ?: run {
                    pace.timed(0) { sink.flush() }
                    lines.receiveCatching().getOrNull()
                } ?: break
            }
            val end = if (slow) null else read.await()
            if (slow || end != ReadEnd.Answered) {
                mcp.log("mcp: an export ended incomplete (${if (slow) "SlowReader" else end!!::class.simpleName}) after $written event(s)")
                sink.line(truncation(end, written, mcp))
            }
            sink.finish()
        } finally {
            sink.release()
        }
    }
}

/**
 * How fast the reader takes an export: the time spent waiting on its socket and what was written meanwhile. A reader
 * that took less than [MIN_BYTES] over [WINDOW_NANOS] of such waiting holds a slot for nothing.
 */
private class ReaderPace {
    private var nanos = 0L
    private var bytes = 0L
    private var slow = false

    suspend fun timed(
        size: Int,
        write: suspend () -> Unit,
    ) {
        val t0 = System.nanoTime()
        write()
        nanos += System.nanoTime() - t0
        bytes += size
        if (nanos >= WINDOW_NANOS) {
            slow = bytes < MIN_BYTES
            nanos = 0
            bytes = 0
        }
    }

    fun tooSlow() = slow

    companion object {
        private const val WINDOW_NANOS = 30_000_000_000L
        const val MIN_BYTES = 256L * 1024
    }
}

/** The most event JSON a ranked export holds: its page arrives whole, so this is what it can cost the heap. */
internal const val EXPORT_RANKED_BYTES = 64L * 1024 * 1024

/** The last line of an export that is not whole: no `id`, so it cannot be read as an event, and what stopped it. */
internal fun truncation(
    end: ReadEnd?,
    returned: Int,
    mcp: RelayMcp,
): String =
    buildJsonObject {
        put("truncated", true)
        put(
            "reason",
            when (end) {
                null -> "slow: the reader took less than ${ReaderPace.MIN_BYTES / 1024} KB in 30 s of waiting on it"
                ReadEnd.TooLarge -> "size: the export passed its budget of ${EXPORT_RANKED_BYTES / (1024 * 1024)} MB; narrow the query or lower limit"
                is ReadEnd.Closed -> end.reason
                ReadEnd.Deadline -> "deadline: the export did not finish within ${mcp.exportDeadline.inWholeSeconds} s; narrow the query or lower limit"
                ReadEnd.Cut -> "cut: the relay sent faster than the export could buffer; lower limit"
                ReadEnd.Partial -> "partial: part of the relay's index did not answer, so events may be missing anywhere in the export; try again later"
                ReadEnd.Answered -> "answered"
            },
        )
        put("returned", returned)
    }.toString()

private suspend fun ApplicationCall.respondEmptyExport() {
    exportHeaders()
    respondText("", NDJSON)
}

private fun ApplicationCall.exportHeaders() {
    response.header(HttpHeaders.ContentDisposition, "attachment; filename=\"events.ndjson\"")
}

private suspend fun ApplicationCall.respondPlain(
    status: HttpStatusCode,
    text: String,
) {
    response.header(HttpHeaders.CacheControl, "no-store")
    respondText(text + "\n", ContentType.Text.Plain, status)
}

/** A refusal's NIP-01 prefix as an HTTP status, as NIP-FE maps it. */
private fun statusOf(reason: String): HttpStatusCode =
    when (reason.substringBefore(':')) {
        "rate-limited" -> HttpStatusCode.TooManyRequests
        "invalid" -> HttpStatusCode.BadRequest
        "auth-required", "restricted", "blocked" -> HttpStatusCode.Forbidden
        else -> HttpStatusCode.ServiceUnavailable
    }
