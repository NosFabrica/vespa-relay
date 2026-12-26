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

import com.nosfabrica.vespa.relay.fold.RelayAliases
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import java.util.concurrent.ConcurrentHashMap

/**
 * Whoever answers for [url]'s name: its last two labels, or its /24 for an IPv4 address. A wildcard name mints
 * servers for nothing, so what counts or bounds strangers counts sites. A shared suffix (`co.uk`) merges many into one.
 */
internal fun siteOf(url: NormalizedRelayUrl): String {
    val host = RelayAliases.hostOf(url.url).trimEnd('.')
    return when {
        host.startsWith("[") -> host
        IPV4.matches(host) -> host.substringBeforeLast('.')
        else -> host.split('.').takeLast(2).joinToString(".")
    }
}

private val IPV4 = Regex("""\d{1,3}(\.\d{1,3}){3}""")

/**
 * The permit time one site's unheard dials may cost one pass. Past it the rest of the site waits for the next
 * pass, so a wildcard of relays that never finish an answer costs a pass minutes rather than hours.
 */
internal class SiteBudget(
    private val deadlineMs: (NormalizedRelayUrl) -> Long,
) {
    private val spentMs = ConcurrentHashMap<String, Long>()

    /** Has [url]'s site had its share; asked with the permit in hand, since the dials ahead of it decide. */
    fun spent(url: NormalizedRelayUrl): Boolean = (spentMs[siteOf(url)] ?: 0L) >= DEADLINES * deadlineMs(url)

    /** A dial of [url] that held a permit for [ms] and heard nothing it could use. */
    fun charge(
        url: NormalizedRelayUrl,
        ms: Long,
    ) {
        spentMs.merge(siteOf(url), ms, Long::plus)
    }

    companion object {
        /** In whole per-url deadlines, or sixty dials that time out twice: more quiet servers than any honest site lists. */
        const val DEADLINES = 10
    }
}
