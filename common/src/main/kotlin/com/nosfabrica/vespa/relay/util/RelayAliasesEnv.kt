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

import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer

/** Other clearnet urls that reach this same relay, besides `RELAY_URL`: a second domain pointed at it. */
const val RELAY_ALIASES_ENV = "RELAY_ALIASES"

/**
 * `RELAY_ALIASES`, comma- or space-separated: every other url this relay answers at. The relay accepts
 * NIP-42 AUTH for each, and the sync and the monitor treat each as this relay itself, so a domain
 * moved onto this server is never measured, nor mirrored into the store it already serves. Unset is
 * none; one entry that is not a relay url refuses the boot, since a typo here would dial ourselves.
 */
fun relayAliasesFromEnv(env: Map<String, String>): Set<NormalizedRelayUrl> {
    val raw = env[RELAY_ALIASES_ENV]?.trim()?.takeIf { it.isNotEmpty() } ?: return emptySet()
    return raw
        .split(',', ' ', '\t', '\n')
        .map { it.trim() }
        .filter { it.isNotEmpty() }
        .mapTo(LinkedHashSet()) {
            RelayUrlNormalizer.normalizeOrNull(it)
                ?: throw IllegalArgumentException("$RELAY_ALIASES_ENV entry '$it' is not a valid relay url.")
        }
}

/**
 * This relay under every name it answers at: `RELAY_URL` and its `RELAY_ALIASES`. Matched by HOST,
 * not by url: every scheme, port and path at a hostname pointed at this server reaches this server,
 * and a spelling the roster has not seen (`ws://` for `wss://`, `:443`, `/relay`) is still us. No
 * stream mirrors a url in here, and the monitor measures none.
 */
class OurRelay(
    /** The names as configured; what an exact-url filter can skip before the host check. */
    val urls: Set<NormalizedRelayUrl>,
) {
    private val hosts: Set<String> = urls.mapTo(HashSet()) { relayHostOf(it.url) }

    operator fun contains(url: NormalizedRelayUrl): Boolean = hosts.isNotEmpty() && relayHostOf(url.url) in hosts

    override fun toString(): String = urls.joinToString { it.url }

    companion object {
        val NONE = OurRelay(emptySet())
    }
}

/** The host of a relay url, lowercased: what stands between its scheme and any port, path or query. */
fun relayHostOf(url: String): String {
    val authority = url.substringAfter("://").substringBefore('/').substringBefore('?')
    // An IPv6 literal keeps its brackets; only a colon after them starts a port.
    val host = if (authority.startsWith("[")) authority.substringBefore(']') + "]" else authority.substringBefore(':')
    return host.lowercase()
}
