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

import java.net.InetAddress
import java.net.UnknownHostException
import java.net.spi.InetAddressResolver
import java.net.spi.InetAddressResolver.LookupPolicy
import java.net.spi.InetAddressResolverProvider
import java.util.stream.Stream

/** The tests' system resolver: a name under [SUFFIX] is this box, or nowhere where it opens with [GONE], and every other name is the platform's to answer. */
class LoopbackNames : InetAddressResolverProvider() {
    override fun name() = "loopback names"

    override fun get(configuration: Configuration): InetAddressResolver {
        val system = configuration.builtinResolver()
        return object : InetAddressResolver {
            override fun lookupByName(
                host: String,
                policy: LookupPolicy,
            ): Stream<InetAddress> =
                when {
                    !host.endsWith(SUFFIX) && !host.endsWith(STRESS) -> system.lookupByName(host, policy)

                    host.startsWith(GONE) || missing(host) -> throw UnknownHostException("$host: Name or service not known")

                    unresolved(host) -> throw UnknownHostException("$host: Temporary failure in name resolution")

                    // Loopback too, and nothing listens there: the port refuses.
                    down(host) -> Stream.of(InetAddress.getByAddress(host, byteArrayOf(127, 0, 0, 2)))

                    else -> Stream.of(InetAddress.getByAddress(host, byteArrayOf(127, 0, 0, 1)))
                }

            override fun lookupByAddress(address: ByteArray): String = system.lookupByAddress(address)
        }
    }

    companion object {
        const val SUFFIX = ".loopback.example"

        /** Resolved the same; a name right under it is a domain of its own, as [SUFFIX]'s are not. */
        const val STRESS = ".stress"

        /** A name under either opening with this does not exist. */
        const val GONE = "gone-"

        /** Whether the resolver says, falsely, that a name does not exist. */
        @Volatile
        var missing: (String) -> Boolean = { false }

        /** Whether the resolver itself fails a name just now, as one with no network does. */
        @Volatile
        var unresolved: (String) -> Boolean = { false }

        /** Whether the server behind a name is down just now, so its port refuses. */
        @Volatile
        var down: (String) -> Boolean = { false }
    }
}
