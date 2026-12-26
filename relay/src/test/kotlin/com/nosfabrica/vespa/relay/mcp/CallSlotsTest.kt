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

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.time.Duration.Companion.milliseconds

/** Which limit turns a caller away, and that a slot comes back. */
class CallSlotsTest {
    private val config = McpConfig(concurrency = 2, clientConcurrency = 1, exportConcurrency = 1, publicUrl = "https://relay.example/mcp")

    /** Runs [block] while [client] holds a slot. */
    private fun whileHeld(
        client: McpClient,
        export: Boolean = false,
        block: suspend CoroutineScope.(CallSlots) -> Unit,
    ) = runBlocking {
        val slots = CallSlots(config, 20.milliseconds, this)
        val held = CompletableDeferred<Unit>()
        val done = CompletableDeferred<Unit>()
        val holder =
            launch {
                slots.inSlot(client, export) {
                    held.complete(Unit)
                    done.await()
                }
            }
        held.await()
        block(slots)
        done.complete(Unit)
        holder.join()
        assertEquals("free", assertIs<Slotted.Ran<String>>(slots.inSlot(client, export) { "free" }).value)
    }

    @Test
    fun `a client at its own limit is refused while another runs`() =
        whileHeld(McpClient("1.2.3.4")) { slots ->
            val busy = assertIs<Slotted.Busy>(slots.inSlot(McpClient("1.2.3.4")) {})
            assertContains(busy.reason, "https://relay.example/mcp/<your npub>")
            assertIs<Slotted.Ran<Unit>>(slots.inSlot(McpClient("1.2.3.4", npub = "aa")) {})
        }

    @Test
    fun `an export past the exports' limit leaves room for a call`() =
        whileHeld(McpClient("1.2.3.4"), export = true) { slots ->
            assertContains(assertIs<Slotted.Busy>(slots.inSlot(McpClient("5.6.7.8"), export = true) {}).reason, "at most 1 exports")
            assertIs<Slotted.Ran<Unit>>(slots.inSlot(McpClient("5.6.7.8")) {})
        }
}
