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

import com.nosfabrica.vespa.relay.progress.Processors

/** Why a pass ended a group with nothing written down. */
internal enum class Undecided(
    val reason: String,
) {
    /** Held back by the cooldown from a pass that already failed on it. */
    COOLDOWN("cooling down from an earlier failed pass"),

    /** Our own transport declined every url. */
    TRANSPORT("declined by our own transport"),

    /** Its site's earlier dials had used up the site's share of the pass, so nothing was dialled. */
    SITE_SPENT("left for the next pass: its domain's other relays kept us waiting"),

    /** Nothing on the host answered enough to be a yardstick. */
    NO_YARDSTICK("no url that could be a yardstick"),

    /** A yardstick, but every other url was silent or too thin to compare. */
    NOTHING_COMPARED("nothing to hold up against the yardstick"),

    /** The yardstick would not give the same window twice. */
    NOT_REPRODUCIBLE("a host that cannot repeat itself"),

    /** The store stopped taking this pass's writes, so nothing was dialled to prove. */
    WRITES_STOPPED("left for the next pass: the store stopped taking writes"),
}

/** The hosts one fold pass left undecided and why, for its log line and its row. */
internal class UndecidedHosts {
    private val reasons = HashMap<String, Undecided>()

    fun add(
        host: String,
        why: Undecided,
    ) {
        reasons[host] = why
    }

    /** The reasons that occurred, in [Undecided]'s declaration order, each with its hosts sorted so two reports of one pass agree. */
    private fun byReason(): List<Pair<Undecided, List<String>>> =
        reasons.entries
            .groupBy({ it.value }, { it.key })
            .map { (why, hosts) -> why to hosts.sorted() }
            .sortedBy { it.first }

    /** One line naming why hosts ended undecided, a few examples per reason; null when none did. */
    fun line(label: String): String? {
        if (reasons.isEmpty()) return null
        return "monitor: $label alias pass left ${reasons.size} host(s) undecided — " +
            byReason().joinToString("; ") { (why, hosts) -> "${hosts.size} ${why.reason} (e.g. ${hosts.take(NAMED_PER_REASON).joinToString()})" }
    }

    /** The same as publishable rows. */
    fun rows(): List<Processors.Undecided> =
        byReason().map { (why, hosts) ->
            Processors.Undecided(reason = why.reason, hosts = hosts.size, examples = hosts.take(Processors.MAX_UNDECIDED_EXAMPLES))
        }

    private companion object {
        const val NAMED_PER_REASON = 3
    }
}
