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

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.joinAll
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.sync.Semaphore
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/** A permit taken within a wait is held by whoever was told so, and by nobody else. */
class AcquireWithinTest {
    /** The cancel lands anywhere around the permit's arrival; between it and the caller's resuming is where one was lost. */
    @Test
    fun `a caller cancelled as its permit arrives gives it back`() =
        runBlocking(Dispatchers.Default) {
            repeat(5_000) { i ->
                val slots = Semaphore(1)
                slots.acquire()
                val waiter = launch { if (slots.acquireWithin(60_000)) slots.release() }
                val releaser = launch { slots.release() }
                repeat(i % 200) { Thread.onSpinWait() }
                waiter.cancel()
                joinAll(waiter, releaser)
                assertEquals(1, slots.availablePermits, "the cancelled caller kept the permit, try $i")
            }
        }

    @Test
    fun `a wait that runs out holds nothing, and one that does not holds one`() =
        runBlocking {
            val slots = Semaphore(1)
            assertTrue(slots.acquireWithin(1_000))
            assertFalse(slots.acquireWithin(20))
            slots.release()
            assertEquals(1, slots.availablePermits)
        }
}
