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
package com.nosfabrica.vespa.relay.maintenance

import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.crypto.KeyPair
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerSync
import org.junit.jupiter.api.Assumptions.abort
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLongArray
import kotlin.concurrent.thread
import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * `vespa-address-keys` end to end over a store kept on event ids: refused beside a compaction, stopped, started, its
 * relay killed while events move, and gone on with at the next boot, a client publishing new versions throughout.
 * tools/address-keys-it.sh boots the stack: `-DitAddressKeys=<relay url>,<relay container>`, all disposable.
 */
class AddressKeysIT {
    @Test
    fun `the store is moved across a killed relay and every address keeps its newest version`() {
        val (url, relay) = System.getProperty("itAddressKeys")?.split(',') ?: abort("needs -DitAddressKeys (tools/address-keys-it.sh)")
        Stack(url, relay).run()
    }

    private class Stack(
        val url: String,
        val relay: String,
    ) {
        val authors = List(AUTHORS) { NostrSignerSync(KeyPair()) }
        val start = System.currentTimeMillis() / 1000 - 10_000

        /** The newest version of each address a client was told is stored. */
        val versions = AtomicLongArray(AUTHORS * EACH)
        val running = AtomicBoolean(true)

        fun run() {
            step("feed")
            feed()
            assertContains(keys("status").said, "stage: 0")
            assertContains(keys("status").said, "Run start")

            step("start beside a compaction is refused")
            assertTrue(compaction("hold").ok)
            val refused = keys("start")
            assertTrue(!refused.ok && "compaction" in refused.said, refused.said)
            assertContains(keys("status").said, "relay: not asked")
            assertTrue(compaction("release").ok)
            await("writes resume") { "writes: not held" in keys("status").said }

            step("start, stop")
            started()
            assertContains(keys("start").said, "Already asked for")
            await("announced") { "stage: 1" in keys("status").said }
            assertTrue(keys("stop").ok)
            await("stopped") { "relay: stopped" in keys("status").said }
            assertContains(keys("status").said, "UNFINISHED")

            val writer = thread(name = "writes") { writes() }
            try {
                step("start, and kill the relay as events move")
                started()
                await("events move") { moved() > 0 }
                assertTrue(docker("kill", relay).ok)
                assertTrue(docker("start", relay).ok)
                await("the relay is back") { runCatching { Client(url).close() }.isSuccess }
                val said = keys("status")
                println(said.said.prependIndent("  "))
                assertTrue("stage: 2" in said.said, "killed too late to test anything: ${said.said}")
                step("it goes on by itself")
                await("done", every = 10_000) { keys("status").said.also { println(it.prependIndent("  ")) }.contains("stage: 3") }
            } finally {
                running.set(false)
                writer.join(60_000)
            }
            await("the relay is told") { !docker("exec", relay, "test", "-e", "/var/lib/vespa-relay/address-keys.json.wanted").ok }
            assertContains(keys("start").said, "already")
            settled()
            step("and after a restart")
            assertTrue(docker("restart", relay).ok)
            await("the relay is back") { runCatching { Client(url).close() }.isSuccess }
            assertContains(keys("status").said, "stage: 3")
            settled()
        }

        private fun started() {
            val said = keys("start")
            println(said.said.prependIndent("  "))
            assertTrue(said.ok, said.said)
        }

        private fun moved(): Long =
            Regex("moved: (\\d+) events")
                .find(keys("status").said)
                ?.groupValues
                ?.get(1)
                ?.toLong() ?: 0

        private fun feed() =
            authors
                .indices
                .chunked(AUTHORS / 4)
                .map { part ->
                    thread {
                        Client(url).use { c ->
                            for (a in part) {
                                List(EACH) { c.publish(version(a, it, start)) }.forEach { assertEquals(null, it.get(300, TimeUnit.SECONDS)) }
                                for (i in 0 until EACH) versions[a * EACH + i] = start
                            }
                        }
                    }
                }.forEach { it.join() }

        private fun writes() {
            val random = Random(7)
            while (running.get()) {
                runCatching {
                    Client(url).use { c ->
                        while (running.get()) {
                            val at = random.nextInt(versions.length())
                            val next = versions[at] + 1
                            if (c.publish(version(at / EACH, at % EACH, next)).get(60, TimeUnit.SECONDS) == null) versions[at] = next
                            // An older one is never taken for the newest, wherever that is stored.
                            c.publish(version(at / EACH, at % EACH, start - 1)).get(60, TimeUnit.SECONDS)
                            Thread.sleep(5)
                        }
                    }
                }.onFailure { Thread.sleep(500) }
            }
        }

        private fun settled() =
            Client(url).use { c ->
                for ((a, author) in authors.withIndex()) {
                    val page = c.page("""{"kinds":[30023],"authors":["${author.pubKey}"],"limit":500,"search":"include:spam"}""").events
                    assertEquals(EACH, page.size, "one version of each address")
                    for (e in page) {
                        val i = e.tags.first { it[0] == "d" }[1].toInt()
                        assertTrue(e.createdAt >= versions[a * EACH + i], "address $a/$i is at ${e.createdAt - start}, and ${versions[a * EACH + i] - start} was taken")
                    }
                }
            }

        private fun version(
            author: Int,
            i: Int,
            at: Long,
        ): Event = authors[author].sign(at, 30023, arrayOf(arrayOf("d", "$i")), "address $i at $at")

        private fun keys(vararg args: String): Said = docker("exec", relay, "/app/relay/bin/vespa-address-keys", *args)

        private fun compaction(vararg args: String): Said = docker("exec", relay, "/app/relay/bin/vespa-compaction", *args)
    }

    private companion object {
        const val AUTHORS = 120
        const val EACH = 400

        fun step(name: String) = println("ADDRESS KEYS == $name")
    }
}
