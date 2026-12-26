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
package com.nosfabrica.vespa.relay.monitor

import kotlin.test.Test
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class FoldCooldownsTest {
    private val cooldowns = FoldCooldowns(cooldownMs = 100)

    @Test
    fun `an undecided host is left alone until its window lapses and no longer`() {
        cooldowns.settle("a", undecided = true, nowMs = 1_000)
        assertTrue(cooldowns.holds("a", 1_099))
        assertFalse(cooldowns.holds("a", 1_100))
        assertFalse(cooldowns.holds("b", 1_000))
    }

    @Test
    fun `a decided host is freed and one with nothing to say keeps what it had`() {
        cooldowns.settle("a", undecided = true, nowMs = 1_000)
        cooldowns.settle("a", undecided = null, nowMs = 1_050)
        assertTrue(cooldowns.holds("a", 1_050))
        cooldowns.settle("a", undecided = false, nowMs = 1_050)
        assertFalse(cooldowns.holds("a", 1_050))
    }

    @Test
    fun `a host that left the world is forgotten`() {
        for (host in listOf("a", "b")) cooldowns.settle(host, undecided = true, nowMs = 1_000)
        cooldowns.retainOnly(setOf("a"), nowMs = 1_001)
        assertTrue(cooldowns.holds("a", 1_001))
        assertFalse(cooldowns.holds("b", 1_001))
    }
}
