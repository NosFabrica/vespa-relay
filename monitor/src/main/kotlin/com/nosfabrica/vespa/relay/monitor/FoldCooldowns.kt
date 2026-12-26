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

/**
 * Hosts a fold pass dialled and could not decide anything about, and when each is worth trying again.
 * In memory, not signed: "we could not measure this" is a fact about our pass. Keyed by host, since the
 * server is what could not be measured. Read before a pass's groups and written after they join.
 */
internal class FoldCooldowns(
    /** How long a host that could not be decided is left alone. */
    private val cooldownMs: Long,
) {
    private val until = HashMap<String, Long>()

    /** Is [host] still inside the window a failed pass bought it? */
    fun holds(
        host: String,
        nowMs: Long,
    ): Boolean {
        val lapsesAt = until[host] ?: return false
        // Lapsed: dropped so the map cannot grow without bound.
        if (nowMs >= lapsesAt) {
            until.remove(host)
            return false
        }
        return true
    }

    /** [undecided] true starts [host]'s cooldown at [nowMs], false lifts it, null leaves it. */
    fun settle(
        host: String,
        undecided: Boolean?,
        nowMs: Long,
    ) {
        when (undecided) {
            true -> until[host] = nowMs + cooldownMs
            false -> until.remove(host)
            null -> Unit
        }
    }

    /** Drop the cooldowns that have lapsed or whose host is not in [hosts]. */
    fun retainOnly(
        hosts: Set<String>,
        nowMs: Long,
    ) {
        until.entries.removeIf { (host, lapsesAt) -> host !in hosts || nowMs >= lapsesAt }
    }
}
