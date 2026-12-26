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

import io.netty.channel.embedded.EmbeddedChannel
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/** When one native connection's reads pause for what it has sent. */
class NativeInboxTest {
    private val channel = EmbeddedChannel()

    private fun inbox(budget: ProcessBudget = ProcessBudget(Long.MAX_VALUE)): NativeInbox {
        val limits = InboundLimits(1_000_000, null)
        return NativeInbox(channel, NativeInbound(limits, null, OPEN_MESSAGE_DEADLINE_MS, Keepalive(), budget), InboundFrameDecoder(limits)) { false }
    }

    @AfterTest
    fun tearDown() {
        channel.finishAndReleaseAll()
    }

    @Test
    fun `reads pause at the command bound, and stay paused while the backlog stands`() {
        val inbox = inbox()
        repeat(PAUSE_READS_AT - 1) { inbox.queue("[]") }
        assertFalse(inbox.paused)
        inbox.queue("[]")
        assertTrue(inbox.paused && !channel.config().isAutoRead)
        inbox.resumeIfShort.run()
        assertTrue(inbox.paused, "no command has run")
        inbox.resumeReads()
        assertTrue(!inbox.paused && channel.config().isAutoRead)
    }

    @Test
    fun `while the process is short of room a connection over its share pauses, and one under it does not`() {
        val short = ProcessBudget(limit = 1)
        val small = inbox(short)
        small.queue("x".repeat(INBOUND_SHARE_BYTES))
        assertFalse(small.paused)
        small.queue("x")
        assertTrue(small.paused)
        assertEquals(INBOUND_SHARE_BYTES + 1L, short.held())
    }
}
