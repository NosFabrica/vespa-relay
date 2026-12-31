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

import com.vitorpamplona.quartz.nip01Core.core.Event
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonPrimitive
import org.junit.jupiter.api.Assumptions.abort
import java.net.URI
import java.net.http.HttpClient
import java.net.http.WebSocket
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CompletionStage
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeUnit

/** What a command in a container said. */
internal class Said(
    val ok: Boolean,
    val said: String,
) {
    fun next(): String = said.lines().firstOrNull { it.startsWith("next: ") }?.removePrefix("next: ") ?: "nothing said: $said"
}

internal class Page(
    val events: List<Event>,
    /** The relay says `partial:` once in ten minutes to each connection. */
    val told: Boolean,
    val refused: Boolean,
)

/** One socket: publishes answered by id, one page at a time. */
internal class Client(
    url: String,
) : WebSocket.Listener,
    AutoCloseable {
    private val oks = ConcurrentHashMap<String, CompletableFuture<String?>>()
    private val text = StringBuilder()

    @Volatile private var page = ArrayList<Event>()

    @Volatile private var toldAt: Long? = null

    @Volatile private var done = CompletableFuture<Boolean>()

    private val http = HttpClient.newHttpClient()
    private val ws: WebSocket = http.newWebSocketBuilder().buildAsync(URI(url), this).get(10, TimeUnit.SECONDS)

    /** Null when the relay took it, and otherwise why not. */
    @Synchronized
    fun publish(event: Event): CompletableFuture<String?> {
        val ok = oks.computeIfAbsent(event.id) { CompletableFuture() }
        ws.sendText("""["EVENT",${event.toJson()}]""", true).get(60, TimeUnit.SECONDS)
        return ok
    }

    fun page(filter: String): Page {
        page = ArrayList()
        done = CompletableFuture()
        ws.sendText("""["REQ","p",$filter]""", true).get(60, TimeUnit.SECONDS)
        val whole = done.get(60, TimeUnit.SECONDS)
        return Page(page, told = toldAt?.let { System.nanoTime() - it < 600_000_000_000 } == true, refused = !whole)
    }

    override fun onText(
        webSocket: WebSocket,
        data: CharSequence,
        last: Boolean,
    ): CompletionStage<*>? {
        text.append(data)
        if (last) {
            val frame = Json.parseToJsonElement(text.toString()).jsonArray
            text.clear()
            when (frame[0].jsonPrimitive.content) {
                "EVENT" -> page.add(Event.fromJson(frame[2].toString()))
                "OK" -> oks.remove(frame[1].jsonPrimitive.content)?.complete(frame[3].jsonPrimitive.content.takeIf { frame[2].jsonPrimitive.content != "true" })
                "NOTICE" -> if (frame[1].jsonPrimitive.content.startsWith("partial:")) toldAt = System.nanoTime()
                "EOSE" -> done.complete(true)
                "CLOSED" -> done.complete(false)
            }
        }
        webSocket.request(1)
        return null
    }

    override fun onClose(
        webSocket: WebSocket,
        statusCode: Int,
        reason: String,
    ): CompletionStage<*>? = null.also { gone() }

    override fun onError(
        webSocket: WebSocket,
        error: Throwable,
    ) = gone()

    private fun gone() {
        done.completeExceptionally(IllegalStateException("the socket closed"))
        oks.values.forEach { it.completeExceptionally(IllegalStateException("the socket closed")) }
    }

    override fun close() {
        ws.abort()
        http.close()
    }
}

internal fun docker(vararg args: String): Said {
    val process = ProcessBuilder(listOf("docker") + args).redirectErrorStream(true).start()
    val said = process.inputStream.bufferedReader().readText()
    return Said(process.waitFor() == 0, said.trim())
}

internal fun await(
    what: String,
    every: Long = 1_000,
    done: () -> Boolean,
) {
    val until = System.nanoTime() + 600_000_000_000
    while (!done()) {
        check(System.nanoTime() < until) { "not within 10 minutes: $what" }
        Thread.sleep(every)
    }
}
