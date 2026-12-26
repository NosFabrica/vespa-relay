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
package com.nosfabrica.vespa.relay.store

import com.nosfabrica.vespa.eventstore.StoreGateState
import com.nosfabrica.vespa.eventstore.StoreHold
import com.nosfabrica.vespa.eventstore.engine.client.EngineGate
import kotlinx.serialization.json.boolean
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

/** The gate's settings, log lines and document. */
class StoreGateTest {
    private fun hold(
        reason: EngineGate.Reason,
        since: Long = 0,
    ) = StoreHold(reason, "node c3 is at 91% of its memory", since)

    private fun state(
        writes: StoreHold? = null,
        reads: StoreHold? = null,
    ) = StoreGateState(100, 6, corpus = null, reads = reads, writes = writes)

    @Test
    fun `the gate is on by default, and lowering one line keeps the other under it`() {
        val plain = assertNotNull(storeGateFromEnv(emptyMap()))
        assertEquals(listOf<Any?>(50, 0.90, false), listOf(plain.readFloor, plain.memoryHold, plain.readsWait))
        assertEquals(0.88, plain.memoryResume, 1e-9)
        assertEquals(0.68, storeGateFromEnv(mapOf("RELAY_WRITE_GATE_MEMORY" to "0.70"))!!.memoryResume, 1e-9)
        assertNull(storeGateFromEnv(mapOf("RELAY_WRITE_GATE_MEMORY" to "0"))!!.memoryHold)
        assertNull(storeGateFromEnv(mapOf("RELAY_WRITE_GATE" to "false")))
    }

    @Test
    fun `a process with no clients waits for the whole corpus`() {
        val background = storeGateFromEnv(mapOf("RELAY_READ_FLOOR_PERCENT" to "10"), background = true)!!
        assertEquals(100, background.readFloor)
        assertTrue(background.readsWait)
    }

    @Test
    fun `a setting that could never open the gate, or is no share, stops the boot`() {
        for (bad in listOf(
            mapOf("RELAY_WRITE_GATE_MEMORY" to "90"),
            mapOf("RELAY_WRITE_GATE_MEMORY" to "0.8", "RELAY_WRITE_GATE_RESUME" to "0.85"),
            mapOf("RELAY_WRITE_GATE_RESUME" to "0"),
            mapOf("RELAY_READ_FLOOR_PERCENT" to "101"),
            mapOf("RELAY_WRITE_GATE_ALARM_MINUTES" to "0"),
            mapOf("RELAY_WRITE_GATE" to "maybe"),
        )) {
            assertFailsWith<IllegalStateException>("$bad") { storeGateFromEnv(bad) }
        }
    }

    @Test
    fun `one line closes the gate, one opens it, and a long hold is an alarm`() {
        val lines = GateLines("relay", alarmAfterMillis = 600_000, remindMillis = 300_000)
        assertEquals(emptyList(), lines.lines(state(), 0))
        val held = state(writes = hold(EngineGate.Reason.MEMORY))
        assertEquals(listOf("relay: store gate WRITES HELD — node c3 is at 91% of its memory"), lines.lines(held, 0))
        assertEquals(emptyList(), lines.lines(held, 299_999))
        assertTrue("STILL HELD" in lines.lines(held, 300_000).single())
        assertTrue("ALARM" in lines.lines(held, 600_000).single())
        assertTrue("OPEN" in lines.lines(state(), 660_000).single().also { assertTrue("11 min" in it, it) })
        assertEquals(emptyList(), lines.lines(state(), 670_000))
    }

    @Test
    fun `a new reason is said, a new detail is not`() {
        val lines = GateLines("relay", 600_000)
        lines.lines(state(writes = hold(EngineGate.Reason.MEMORY)), 0)
        assertEquals(emptyList(), lines.lines(state(writes = StoreHold(EngineGate.Reason.MEMORY, "node c3 is at 92% of its memory", 0)), 1))
        assertEquals(1, lines.lines(state(writes = hold(EngineGate.Reason.FEED_BLOCKED)), 2).size)
        assertEquals(1, lines.lines(state(writes = hold(EngineGate.Reason.FEED_BLOCKED), reads = hold(EngineGate.Reason.UNREACHABLE)), 3).size)
    }

    @Test
    fun `the document says what is held, since when, and whether it is overdue`() {
        val doc = gateDocument(state(writes = hold(EngineGate.Reason.MEMORY, since = 5_000)), alarmAfterMillis = 60_000, nowMillis = 65_000)
        val writes = doc["writes"]!!.jsonObject
        assertEquals("memory", writes["reason"]!!.jsonPrimitive.content)
        assertEquals("5", writes["heldSince"]!!.jsonPrimitive.content)
        assertTrue(writes["overdue"]!!.jsonPrimitive.boolean)
        assertEquals("""{"held":false}""", doc["reads"].toString())
    }

    @Test
    fun `only the operator's document names a node or quotes an error`() {
        val held = state(writes = hold(EngineGate.Reason.MEMORY), reads = hold(EngineGate.Reason.UNREACHABLE))
        assertFalse("c3" in gateDocument(held, 60_000, 1).toString())
        assertTrue("c3" in gateDocument(held, 60_000, 1, forOperator = true).toString())
    }

    @Test
    fun `memory nobody can read is said once, reminded of, and said to be back`() {
        val lines = GateLines("relay", 600_000, remindMillis = 300_000)
        val blind = state().copy(memoryUnread = true)
        assertTrue("MEMORY UNREADABLE" in lines.lines(blind, 0).single())
        assertEquals(emptyList(), lines.lines(blind, 299_999))
        assertEquals(1, lines.lines(blind, 300_000).size)
        assertTrue("read again" in lines.lines(state(), 300_001).single())
    }
}
