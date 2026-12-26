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

import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerSync
import java.io.ByteArrayOutputStream
import java.io.IOException
import kotlin.concurrent.thread
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/** What clients that send and never read, or never finish, can make the relay hold for them. */
class UnreadAnswersTest {
    /** Runs [block] with [budget] past its limit, as many other connections would leave it. */
    private fun <T> pressed(
        budget: ProcessBudget,
        times: Int = 1,
        block: () -> T,
    ): T {
        val over = budget.limitChars * times + 1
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
        withRawRelay(native = true, soTimeoutMs = 15_000, receiveBufferBytes = 4_096) { ws ->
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
        for (native in listOf(true, false)) {
            withRawRelay(native, soTimeoutMs = 20_000, receiveBufferBytes = 4_096) { ws ->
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
                    sender.join(30_000)
                    assertFalse(sender.isAlive, "native=$native: still connected, its answers unread for 30 s")
                }
            }
        }
    }

    @Test
    fun `past the process's outbound budget a client that reads is still served`() {
        for (native in listOf(true, false)) {
            withRawRelay(native) { ws -> pressed(PROCESS_OUTBOUND) { repeat(50) { ws.stillServes() } } }
        }
    }

    @Test
    fun `past the process's inbound budget a publisher's reads pause and every EVENT is still answered`() {
        val events = (0 until 40).map { NostrSignerSync().sign<Event>(1_700_000_000L + it, 1, emptyArray(), "pressed $it") }
        for (native in listOf(true, false)) {
            withRawRelay(native, ingest = SlowIngest(20), soTimeoutMs = 15_000) { ws ->
                pressed(PROCESS_INBOUND) {
                    val before = InboundReads.pauses.get()
                    for (e in events) ws.text("""["EVENT",${e.toJson()}]""")
                    ws.textsUntil { seen -> events.all { e -> seen.any { it.startsWith("""["OK","${e.id}",true""") } } }
                    assertTrue(InboundReads.pauses.get() > before, "native=$native: forty commands waited unpaused")
                }
            }
        }
    }

    @Test
    fun `past the process's inbound budget a message that stops arriving is not held for the whole deadline`() {
        withRawRelay(native = true, soTimeoutMs = 20_000) { ws ->
            pressed(PROCESS_INBOUND) {
                ws.send("[\"EVENT\"".toByteArray(), declared = 500_000)
                assertEquals(1008, ws.untilClose().last().closeCode)
            }
        }
    }

    @Test
    fun `on Ktor the parts of an unfinished message count, and are refused at twice the process's inbound budget`() {
        withRawRelay(native = false) { ws ->
            val before = PROCESS_INBOUND.queued()
            ws.send("[\"EVENT\"".toByteArray() + ByteArray(100_000) { 'x'.code.toByte() }, opcode = 1, fin = false)
            val deadline = System.nanoTime() + 5_000_000_000
            while (PROCESS_INBOUND.queued() < before + 100_000 && System.nanoTime() < deadline) Thread.sleep(10)
            assertTrue(PROCESS_INBOUND.queued() >= before + 100_000, "a part is held uncounted")
            pressed(PROCESS_INBOUND, times = 2) {
                ws.send(ByteArray(1_000) { 'x'.code.toByte() }, opcode = 0, fin = false)
                assertEquals(1013, ws.untilClose().last().closeCode)
            }
        }
    }

    @Test
    fun `at twice the process's inbound budget a large message is refused and a small one served`() {
        withRawRelay(native = true) { ws ->
            pressed(PROCESS_INBOUND, times = 2) {
                ws.stillServes()
                ws.send(ByteArray(100_000), declared = 500_000)
                assertEquals(1013, ws.untilClose().last().closeCode)
            }
        }
    }
}
