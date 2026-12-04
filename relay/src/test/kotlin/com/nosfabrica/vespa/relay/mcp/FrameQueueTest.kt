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

import kotlinx.coroutines.runBlocking
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.time.Duration.Companion.seconds

/** How a read's frames reach its caller when the engine outruns it: what was queued, then how the read ended. */
class FrameQueueTest {
    private fun FrameQueue.drained(): List<String> =
        runBlocking {
            buildList {
                while (true) {
                    when (val f = next(1.seconds)) {
                        is ReadFrame.Event -> {
                            add(f.json)
                        }

                        is ReadFrame.End -> {
                            add(f.end.toString())
                            return@buildList
                        }

                        else -> {
                            add(f.toString())
                        }
                    }
                }
            }
        }

    @Test
    fun `a read past its byte budget ends too large even when no room is left for its end`() {
        val q = FrameQueue(room = 2, maxBytes = 25)
        q.offer(ReadFrame.Event("x".repeat(10)))
        q.offer(ReadFrame.Event("y".repeat(10)))
        q.offer(ReadFrame.Event("z".repeat(10)))
        assertEquals(listOf("x".repeat(10), "y".repeat(10), ReadEnd.TooLarge.toString()), q.drained())
    }

    @Test
    fun `an end of stored events that finds the queue full still ends the read answered`() {
        val q = FrameQueue(room = 2, maxBytes = Long.MAX_VALUE)
        q.offer(ReadFrame.Event("a"))
        q.offer(ReadFrame.Event("b"))
        q.offer(ReadFrame.End(ReadEnd.Answered), last = true)
        assertEquals(listOf("a", "b", ReadEnd.Answered.toString()), q.drained())
    }

    @Test
    fun `an event that finds the queue full cuts the read`() {
        val q = FrameQueue(room = 2, maxBytes = Long.MAX_VALUE)
        q.offer(ReadFrame.Event("a"))
        q.offer(ReadFrame.Event("b"))
        q.offer(ReadFrame.Event("c"))
        q.offer(ReadFrame.End(ReadEnd.Answered), last = true)
        assertEquals(listOf("a", "b", ReadEnd.Cut.toString()), q.drained())
    }
}
