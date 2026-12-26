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
package com.nosfabrica.vespa.relay.util

import java.io.ByteArrayOutputStream
import java.io.PrintStream
import java.util.concurrent.atomic.AtomicLong
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals

class FatalWatchTest {
    @Test
    fun `a thread killed by a VirtualMachineError is counted, and an ordinary exception is not`() {
        val before = Thread.getDefaultUncaughtExceptionHandler()
        try {
            val fatals = AtomicLong()
            watchForFatals("test", fatals)
            Thread { throw OutOfMemoryError("staged") }.apply { start() }.join()
            Thread { throw IllegalStateException("ordinary") }.apply { start() }.join()
            assertEquals(1L, fatals.get())
        } finally {
            Thread.setDefaultUncaughtExceptionHandler(before)
        }
    }

    @Test
    fun `an uncaught exception is printed whole, once, when no handler was there before`() {
        val before = Thread.getDefaultUncaughtExceptionHandler()
        val stderr = System.err
        val printed = ByteArrayOutputStream()
        try {
            Thread.setDefaultUncaughtExceptionHandler(null)
            watchForFatals("test")
            System.setErr(PrintStream(printed, true))
            Thread({ throw IllegalStateException("staged", RuntimeException("why")) }, "staged-thread").apply { start() }.join()
        } finally {
            System.setErr(stderr)
            Thread.setDefaultUncaughtExceptionHandler(before)
        }
        val text = printed.toString()
        assertEquals(1, text.split("Exception in thread \"staged-thread\"").size - 1, text)
        assertContains(text, "Caused by: java.lang.RuntimeException: why")
    }
}
