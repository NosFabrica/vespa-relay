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

import io.ktor.http.ContentType
import io.ktor.server.engine.connector
import io.ktor.server.engine.embeddedServer
import io.ktor.server.netty.Netty
import io.ktor.server.response.respondTextWriter
import io.ktor.server.routing.get
import io.ktor.server.routing.routing
import io.netty.channel.EventLoop
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.runBlocking
import java.net.Socket
import java.util.concurrent.CompletableFuture
import java.util.concurrent.TimeUnit
import kotlin.test.Test
import kotlin.test.assertTrue

class StopServerTest {
    @Test
    fun `a call still answering ends while its event loop runs`() {
        val loop = CompletableFuture<EventLoop>()
        val waiting = CompletableFuture<Unit>()
        val endedOnALiveLoop = CompletableFuture<Boolean>()
        val server =
            embeddedServer(Netty, configure = {
                connector { port = 0 }
                channelPipelineConfig = { loop.complete(channel().eventLoop()) }
            }) {
                routing {
                    get("/") {
                        call.respondTextWriter(ContentType.Text.Plain) {
                            write("first")
                            flush()
                            try {
                                waiting.complete(Unit)
                                awaitCancellation()
                            } finally {
                                endedOnALiveLoop.complete(!loop.get().isShuttingDown)
                            }
                        }
                    }
                }
            }.start(wait = false)
        val port =
            runBlocking {
                server.engine
                    .resolvedConnectors()
                    .first()
                    .port
            }
        Socket("127.0.0.1", port).use { socket ->
            socket.getOutputStream().write("GET / HTTP/1.1\r\nHost: x\r\n\r\n".encodeToByteArray())
            // Not the first byte of the answer: the body can still be in its flush, which a cancel makes throw before the try.
            waiting.get(5, TimeUnit.SECONDS)
            server.stopNow()
        }
        assertTrue(endedOnALiveLoop.get(5, TimeUnit.SECONDS))
    }
}
