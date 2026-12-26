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

import com.nosfabrica.vespa.relay.config.RouterConfigLoader
import com.nosfabrica.vespa.relay.util.OurRelay
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertSame

/** A stream's static `urls` skip the roster, so the drop of this relay's own names happens once, at boot. */
class StaticUrlsOurselvesTest {
    private val config =
        RouterConfigLoader.parse(
            """
            streams {
                pinned { dir = "down", filter = { "kinds": [1] }, urls = [ "wss://scores.example/nip85", "wss://other.example" ] }
                untouched { dir = "down", filter = { "kinds": [1] }, urls = [ "wss://other.example" ] }
            }
            """.trimIndent(),
        )

    @Test
    fun `a pinned url that is this relay is dropped, and every other one kept`() {
        val ours = OurRelay(setOf(RelayUrlNormalizer.normalize("wss://scores.example")))
        val streams = SyncEngine.withoutOurselves(config, ours).streams.associateBy { it.name }

        assertEquals(listOf("wss://other.example/"), streams.getValue("pinned").urls.map { it.url }, "matched by host, whatever the path")
        assertEquals(listOf("wss://other.example/"), streams.getValue("untouched").urls.map { it.url })
        assertEquals(setOf("pinned"), SyncEngine.streamsNaming(config, ours), "still counted as a relay its authors are at")
    }

    @Test
    fun `a config that never names this relay is returned as it was`() {
        assertSame(config, SyncEngine.withoutOurselves(config, OurRelay(setOf(RelayUrlNormalizer.normalize("wss://elsewhere.example")))))
        assertSame(config, SyncEngine.withoutOurselves(config, OurRelay.NONE))
    }
}
