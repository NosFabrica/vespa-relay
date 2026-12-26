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

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.async
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.sync.Semaphore
import kotlin.coroutines.AbstractCoroutineContextElement
import kotlin.coroutines.Continuation
import kotlin.coroutines.ContinuationInterceptor
import kotlin.coroutines.CoroutineContext
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.minutes

class TimedPermitTest {
    /** Calls [before] as each suspended step resumes, ahead of the step itself. */
    private class OnResume(
        private val before: () -> Unit,
    ) : AbstractCoroutineContextElement(ContinuationInterceptor),
        ContinuationInterceptor {
        override fun <T> interceptContinuation(continuation: Continuation<T>): Continuation<T> =
            object : Continuation<T> {
                override val context: CoroutineContext = continuation.context

                override fun resumeWith(result: Result<T>) {
                    before()
                    continuation.resumeWith(result)
                }
            }
    }

    @Test
    fun `a permit won just as its caller is cancelled goes back`() {
        val permits = Semaphore(1, acquiredPermits = 1)
        var won: Job? = null
        // The cancel lands once the permit is this waiter's and before acquireWithin has heard of it.
        val taking = CoroutineScope(OnResume { won?.cancel() }).async { permits.acquireWithin(1.minutes) }
        won = taking
        permits.release()
        assertTrue(taking.isCancelled, "the caller never learns it held one")
        assertEquals(1, permits.availablePermits, "so nobody is left to release it")
    }

    @Test
    fun `a permit is taken within the wait or not at all`(): Unit =
        runBlocking {
            val permits = Semaphore(1)
            assertTrue(permits.acquireWithin(1.minutes))
            assertFalse(permits.acquireWithin(20.milliseconds))
            permits.release()
            assertEquals(1, permits.availablePermits)
        }
}
