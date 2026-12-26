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

import java.io.ByteArrayOutputStream
import java.io.IOException
import kotlin.concurrent.thread
import kotlin.test.Test
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/** What clients that send and never read can make the relay hold for them. */
class UnreadAnswersTest {
    /** Runs [block] with [budget] past its limit, as many other connections would leave it. */
    private fun <T> pressed(
        budget: ProcessBudget,
        block: () -> T,
    ): T {
        val over = budget.limit + 1
        budget.add(over)
        return try {
            block()
        } finally {
            budget.add(-over)
        }
    }

    private fun ping(n: Int) =
        ByteArrayOutputStream()
            .apply {
                write(0x89)
                write(0x80 or 125)
                write(ByteArray(4))
                write("$n".padStart(125).toByteArray())
            }.toByteArray()

    @Test
    fun `pings from a client that does not read are answered by the latest, not queued`() {
        val pings = 150_000
        withRawRelay(soTimeoutMs = 15_000, receiveBufferBytes = 4_096) { ws ->
            val batch = ByteArrayOutputStream()
            for (n in 1..pings) {
                batch.write(ping(n))
                if (n % 500 == 0) {
                    ws.socket.getOutputStream().write(batch.toByteArray())
                    batch.reset()
                }
            }
            var pongs = 0
            while (true) {
                val frame = ws.next() ?: break
                if (frame.opcode != 0xA) continue
                pongs++
                if (frame.text.trim() == "$pings") break
            }
            assertTrue(pongs < pings / 2, "$pongs of $pings pongs were held for a client that was not reading")
            ws.stillServes()
        }
    }

    @Test
    fun `past the process's outbound budget a client that reads nothing is ended before it holds much`() {
        withRawRelay(soTimeoutMs = 20_000, receiveBufferBytes = 4_096) { ws ->
            pressed(PROCESS_OUTBOUND) {
                // Each is answered with a NOTICE; past what the sockets buffer, the answers wait on this client.
                val batch = ByteArrayOutputStream()
                val command = "x".repeat(120).toByteArray()
                repeat(500) {
                    batch.write(0x81)
                    batch.write(0x80 or command.size)
                    batch.write(ByteArray(4))
                    batch.write(command)
                }
                val sender =
                    thread {
                        try {
                            while (true) ws.socket.getOutputStream().write(batch.toByteArray())
                        } catch (_: IOException) {
                        }
                    }
                // Its limit, and as long again: the sockets' buffers fill before the clock starts.
                sender.join(2 * PRESSED_STALL_MS)
                assertFalse(sender.isAlive, "still connected, its answers unread for twice what the relay waits")
            }
        }
    }

    @Test
    fun `past the process's outbound budget a client that reads is still served`() {
        withRawRelay { ws -> pressed(PROCESS_OUTBOUND) { repeat(50) { ws.stillServes() } } }
    }
}
