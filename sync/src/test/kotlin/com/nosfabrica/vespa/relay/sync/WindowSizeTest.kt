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
package com.nosfabrica.vespa.relay.sync

import com.vitorpamplona.quartz.nip01Core.relay.client.accessories.NegentropySyncResult
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import kotlin.test.Test
import kotlin.test.assertEquals

/** How a window's size follows one peer's answers, and is still there for the next sweep. */
class WindowSizeTest {
    private val url = RelayUrlNormalizer.normalize("wss://relay.example")
    private val state = SweepState(null)
    private val tuning = NegPageTuning(target = 1_000, minTarget = 100, maxTarget = 10_000)

    private fun answer(
        windows: Int = 1,
        cap: Long? = null,
    ) = NegentropySyncResult(0, 0, 0, windows, cap)

    @Test
    fun `it grows on a clean window, halves on a split and stays under a stated cap`() {
        val size = WindowSize(url, state, tuning)
        size.learn(answer())
        assertEquals(1_250, size.target)
        size.learn(answer(windows = 2))
        assertEquals(625, size.target)
        size.learn(answer(cap = 500))
        assertEquals(400, size.target, "four fifths of the cap")
        size.learn(answer())
        assertEquals(400, size.target, "and it never grows past that")
        assertEquals(400, WindowSize(url, state, tuning).target, "the next sweep starts there")
    }

    @Test
    fun `a refusal naming no cap halves, down to the floor`() {
        val size = WindowSize(url, state, tuning)
        size.refused(cap = null)
        assertEquals(500, size.target)
        repeat(5) { size.refused(cap = null) }
        assertEquals(100, size.target)
    }
}
