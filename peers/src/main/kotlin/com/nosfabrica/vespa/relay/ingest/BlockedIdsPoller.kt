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
package com.nosfabrica.vespa.relay.ingest

import com.nosfabrica.vespa.relay.blocked.BlockedAuthor
import com.nosfabrica.vespa.relay.blocked.BlockedLedger
import com.nosfabrica.vespa.relay.blocked.HeldDays
import com.nosfabrica.vespa.relay.blocked.LedgerCopy
import com.nosfabrica.vespa.relay.blocked.LedgerManifest
import com.vitorpamplona.quartz.nip01Core.core.HexKey
import com.vitorpamplona.quartz.nip01Core.signers.NostrSigner
import com.vitorpamplona.quartz.nip98HttpAuth.HTTPAuthorizationEvent
import kotlinx.coroutines.runBlocking
import okhttp3.HttpUrl
import okhttp3.HttpUrl.Companion.toHttpUrlOrNull
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody
import okhttp3.RequestBody.Companion.toRequestBody
import okhttp3.Response
import java.io.IOException
import java.util.UUID
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit

/** The relay's `BLOCKED_IDS_PORT` listener; set, `BLOCKED_IDS_DIR` is this process's own copy. */
const val SYNC_BLOCKED_IDS_URL_ENV = "SYNC_BLOCKED_IDS_URL"

/** [SYNC_BLOCKED_IDS_URL_ENV], or null when unset: the ledger is then the directory the relay shares. */
fun blockedIdsUrlFromEnv(env: Map<String, String>): HttpUrl? {
    val raw = env[SYNC_BLOCKED_IDS_URL_ENV]?.trim()?.takeIf { it.isNotEmpty() } ?: return null
    if (env["BLOCKED_IDS_DIR"].isNullOrBlank()) error("$SYNC_BLOCKED_IDS_URL_ENV is set and BLOCKED_IDS_DIR is not: the copy needs a directory of its own.")
    // The relay checks the signature against http://, the only scheme its listener speaks.
    return raw.toHttpUrlOrNull()?.takeIf { it.scheme == "http" && it.encodedPath == "/" && it.query == null }
        ?: error("$SYNC_BLOCKED_IDS_URL_ENV='$raw' is not the relay's ban ledger listener (http://relay:7782).")
}

/**
 * Keeps [ledger], this process's own directory, a copy of the one the relay serves at [url]: who is
 * blocked, and the ids of each. Until it was whole once, [copy] has every reconcile wait. A relay that
 * stops answering leaves the last copy standing.
 */
class BlockedIdsPoller(
    private val url: HttpUrl,
    private val ledger: BlockedLedger,
    private val copy: LedgerCopy,
    /** The relay's own key, the only one its listener answers. */
    private val signer: NostrSigner,
    private val intervalMs: Long = BlockedLedger.REFRESH_MS,
) : AutoCloseable {
    // Idle windows and no deadline: a first copy may be hundreds of MB.
    private val http =
        OkHttpClient
            .Builder()
            .connectTimeout(5, TimeUnit.SECONDS)
            .readTimeout(IDLE_SECONDS, TimeUnit.SECONDS)
            .writeTimeout(IDLE_SECONDS, TimeUnit.SECONDS)
            .followRedirects(false)
            .build()

    private val firstWhole = CountDownLatch(1)

    @Volatile private var poller: Thread? = null

    /** What was said last, so one that stands is not repeated on every poll. */
    private var kept: Set<HexKey> = emptySet()

    fun start(): BlockedIdsPoller {
        System.err.println("router: copying the relay's ban ledger from $url")
        poller =
            Thread({
                var failing = false
                while (!Thread.currentThread().isInterrupted) {
                    try {
                        poll()
                        if (failing) System.err.println("router: the relay's ban ledger answers again; ${ledger.blocked().size} author(s) blocked")
                        failing = false
                    } catch (e: Exception) {
                        if (Thread.currentThread().isInterrupted) return@Thread
                        val cause = "${e.javaClass.simpleName}: ${e.message?.take(200)}"
                        copy.trouble = "the relay's ban ledger at $url cannot be copied ($cause); " + if (copy.whole) "bans since the last copy are not seen" else "no reconcile runs until it is"
                        if (!failing) System.err.println("router: ${copy.trouble}")
                        failing = true
                    }
                    try {
                        Thread.sleep(intervalMs)
                    } catch (_: InterruptedException) {
                        return@Thread
                    }
                }
            }, "sync-blocked-ids-poll").apply {
                isDaemon = true
                start()
            }
        return this
    }

    /** Whether the copy was whole within [seconds]: a visit started before it would only fail its reconcile. */
    fun awaitWhole(seconds: Long): Boolean = firstWhole.await(seconds, TimeUnit.SECONDS)

    /** One round: who is blocked, then the ids of each author this copy is behind on. */
    internal fun poll() {
        val manifest = ask("blocked", null) { LedgerManifest.parse(it.body.string()) }
        // Every one, whatever became of another: an author unblocked meanwhile, or one that failed, must not hold up the rest.
        var current = true
        var failure: IOException? = null
        for (author in ledger.adopt(manifest)) {
            try {
                if (!fetch(author)) current = false
            } catch (e: IOException) {
                if (Thread.currentThread().isInterrupted) throw e
                failure = failure ?: e
            }
        }
        sayKept(ledger.keptBeyond(manifest))
        failure?.let { throw it }
        if (current) copy.whole = true
        if (copy.whole) copy.trouble = null
        // Last: who waits for the first copy reads both.
        if (current) firstWhole.countDown()
    }

    /** False when the ban was lifted since the manifest, which the next round's will say. */
    private fun fetch(blocked: BlockedAuthor): Boolean {
        val stands =
            ask("blocked/${blocked.author}/${blocked.ban}", HeldDays.encode(ledger.held(blocked)).toRequestBody(), mayBeGone = true) {
                if (it.code != HTTP_NOT_FOUND) ledger.receive(blocked, it.body.byteStream())
                it.code != HTTP_NOT_FOUND
            }
        if (!stands) return false
        val held = ledger.held(blocked).values.sum()
        // An answer that ended early between two days looks like a whole one.
        if (held < blocked.bytes) throw IOException("the relay sent $held of ${blocked.bytes} byte(s) of ${blocked.author.take(12)}…")
        return true
    }

    private fun sayKept(now: Set<HexKey>) {
        for (author in now - kept) {
            System.err.println(
                "router: ${author.take(12)}… is blocked here and not in the relay's ban ledger, which is not the one it came from; its ids are kept and " +
                    "its events still dropped. Ban it again, or ban and unban it to let it back",
            )
        }
        kept = now
    }

    private fun <T> ask(
        path: String,
        body: RequestBody?,
        /** Whether [read] takes a 404 as an answer. */
        mayBeGone: Boolean = false,
        read: (Response) -> T,
    ): T {
        val to = url.newBuilder().addPathSegments(path).build()
        val method = if (body == null) "GET" else "POST"
        // The nonce because a token is single-use, and two asks of one second would otherwise be one event.
        val token = runBlocking { signer.sign(HTTPAuthorizationEvent.build(to.toString(), method) { add(arrayOf("nonce", UUID.randomUUID().toString())) }) }.toAuthToken()
        val request =
            Request
                .Builder()
                .url(to)
                .header("Authorization", token)
                .method(method, body)
                .build()
        return http.newCall(request).execute().use { response ->
            if (response.code != 200 && !(mayBeGone && response.code == HTTP_NOT_FOUND)) throw IOException("HTTP ${response.code}: ${response.peekBody(200).string()}")
            read(response)
        }
    }

    override fun close() {
        poller?.interrupt()
        http.dispatcher.cancelAll()
    }

    private companion object {
        const val IDLE_SECONDS = 30L
        const val HTTP_NOT_FOUND = 404
    }
}
