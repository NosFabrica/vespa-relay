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
 * Why a url never answered, read off the transport's terminal message. The text is not a
 * contract, so text the table does not recognise is [UNKNOWN] and never forced into a bucket.
 */
enum class Silence(
    val reason: String,
) {
    /** `UnknownHostException`. */
    NAME("the name does not resolve"),

    /** `ConnectException`: something answered the port and said no. */
    REFUSED("the connection was refused"),

    /** `NoRouteToHostException` / `PortUnreachableException`. */
    NO_ROUTE("no route to the host"),

    /** `SSLHandshakeException` and friends. */
    TLS("the TLS handshake failed"),

    /** Reachable, but what answered is not a websocket. */
    UPGRADE("the websocket upgrade was refused"),

    /** The window lapsed with nothing on it. */
    TIMEOUT("it never answered in time"),

    /** 429, or the words for it. */
    RATE_LIMITED("we were rate limited"),

    /** Text this table has not been taught. */
    UNKNOWN("gave up for a reason we do not recognise"),
    ;

    companion object {
        private const val TOR_UNREACHABLE = "socks: host unreachable"

        /** Did Tor itself answer that it cannot reach the hidden service. */
        fun torUnreachable(raw: String?): Boolean = raw?.contains(TOR_UNREACHABLE, ignoreCase = true) == true

        /** In match order: first hit wins. */
        private val PATTERNS: List<Pair<Silence, List<String>>> =
            listOf(
                RATE_LIMITED to listOf("too many requests", "rate limit"),
                NAME to
                    listOf(
                        "unknownhost",
                        "unable to resolve",
                        "name or service not known",
                        "nodename nor servname",
                        "no address associated",
                        "temporary failure in name resolution",
                    ),
                // The SOCKS replies are Tor's: "Host unreachable" is a hidden service it could not
                // reach (offline, or no descriptor), the cause behind most silent `.onion` urls.
                NO_ROUTE to
                    listOf(
                        "no route to host",
                        "noroutetohost",
                        "network is unreachable",
                        "portunreachable",
                        TOR_UNREACHABLE,
                        "socks: network unreachable",
                        "socks server couldn't reach destination",
                    ),
                TLS to listOf("sslhandshake", "sslexception", "sslpeerunverified", "certificate", "trust anchor"),
                UPGRADE to listOf("unexpected response code", "expected http 101", "not a websocket"),
                // Timeout before refused: a refusal's only evidence is the `(ConnectException)` suffix.
                // Tor answers "TTL expired" when a circuit or rendezvous outlasts its own clock.
                TIMEOUT to listOf("timeout", "timed out", "sockettimeout", "socks: ttl expired"),
                REFUSED to listOf("connection refused", "econnrefused", "connectexception"),
            )

        /** The HTTP status a refused upgrade answered with, as OkHttp words it: `but was '503 Service Unavailable'`. */
        fun upgradeStatus(raw: String?): Int? =
            raw?.let {
                UPGRADE_STATUS
                    .find(it)
                    ?.groupValues
                    ?.get(1)
                    ?.toIntOrNull()
            }

        private val UPGRADE_STATUS = Regex("""but was '(\d{3})""")

        /** The wait a refusal's words name as a `Retry-After` in seconds, or null; an HTTP date is not read. */
        fun retryAfterSeconds(raw: String?): Long? =
            raw?.let {
                RETRY_AFTER
                    .find(it)
                    ?.groupValues
                    ?.get(1)
                    ?.toLongOrNull()
            }

        /** A 429 standing alone, never a piece of a host, a port, a path or a longer number. */
        private val BARE_429 = Regex("""(?<![\w.:/-])429(?!\w|[.-]\w)""")

        private val RETRY_AFTER = Regex("""retry-after\W{0,3}(\d{1,9})""", RegexOption.IGNORE_CASE)

        /** Null is [UNKNOWN], not a cause of its own. An HTTP status outranks the words beside it. */
        fun of(raw: String?): Silence {
            val text = raw?.lowercase() ?: return UNKNOWN
            upgradeStatus(raw)?.let { return if (it == 429) RATE_LIMITED else UPGRADE }
            if (BARE_429.containsMatchIn(text)) return RATE_LIMITED
            return PATTERNS.firstOrNull { (_, needles) -> needles.any { it in text } }?.first ?: UNKNOWN
        }
    }
}
