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

import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

/** The answers are shaped as Vespa 8.763.13 gave them. */
class VespaSlotsTest {
    private class Fake(
        val factor: String = "1.0",
        val used: Long = 800,
        val limit: Long = 1_001,
        val highest: Long = limit - 1,
        val running: Boolean = false,
        val blocked: Boolean = false,
        val converged: Boolean = true,
        val down: String? = null,
        val state: String = "ONLINE",
        val memory: String = """{"usage":0.4137}""",
    ) {
        fun get(url: String): String =
            when {
                down != null && down in url -> throw java.net.ConnectException("refused")
                url.endsWith("/serviceconverge") -> """{"services":[{"host":"q0","port":8080,"type":"container"},{"host":"c0","port":19113,"type":"searchnode"},{"host":"c1","port":19113,"type":"searchnode"}],"converged":$converged}"""
                url.endsWith("/services.xml") -> "<services><content id='content'><allowedlidbloatfactor>$factor</allowedlidbloatfactor></content></services>"
                url.endsWith("/component") -> """{"documentdb":{"event":{"status":{"state":"$state"}},"reputation":{"status":{"state":"ONLINE"}}}}"""
                url.endsWith("/resourceusage") -> """{"memory":$memory}"""
                url.endsWith("/maintenancecontroller") -> """{"runningJobs":[${if (running) """{"name":"lid_space_compaction.event.0.ready"}""" else ""}],"allJobs":[{"name":"heart_beat","blocked":true},{"name":"lid_space_compaction.event.0.ready","blocked":$blocked}]}"""
                url.endsWith("event/subdb/ready/documentmetastore") -> """{"usedLids":$used,"lowestFreeLid":1,"highestUsedLid":$highest,"lidLimit":$limit}"""
                url.endsWith("/documentmetastore") -> """{"usedLids":0,"lowestFreeLid":1,"highestUsedLid":0,"lidLimit":1}"""
                else -> error("asked $url")
            }

        fun read(): SlotReport = VespaSlots("http://config:19071/", { url, _ -> get(url) }).read()
    }

    @Test
    fun `every content node is read and an empty type is left out`() {
        val report = Fake().read()
        assertEquals(listOf("c0:19113", "c1:19113"), report.nodes.map { it.name })
        val slots = report.nodes[0].slots.single()
        assertEquals(Slots("event", 800, 1_001, 1_000), slots)
        assertEquals(200, slots.free)
        assertContains(report.lines()[1], "event 800 of 1000 slots used, 19.98% free; memory 41.37%")
    }

    @Test
    fun `each step names the one after it`() {
        assertContains(Fake().read().next(held = false), "run hold first")
        assertContains(Fake().read().next(held = true), "with a lower allowedlidbloatfactor")
        assertContains(Fake("0.05", converged = false).read().next(held = true), "wait")
        // Deployed, and Vespa has not begun: its slots are not a finished compaction's.
        assertContains(Fake("0.05").read().next(held = true), "wait")
        assertContains(Fake("0.05", used = 1_000, running = true).read().next(held = true), "wait")
        assertContains(Fake("0.05", used = 1_000).read().next(held = true), "done")
    }

    @Test
    fun `a compaction that moves documents is told by its highest slot though Vespa calls every job blocked`() {
        fun at(highest: Long) = Fake("0.05", used = 100_000, limit = 300_001, highest = highest, blocked = true).read()
        val report = at(220_000).since(at(240_000), 10.0, starts("c0:19113 event" to 300_000L, "c1:19113 event" to 300_000L), 80_000)
        assertContains(report.lines()[1], "80000 of its 200000 free slots vacated, highest used 220000, falling 2000 a second")
        assertContains(report.lines()[1], "about 2 min left")
        val next = report.next(held = true)
        assertContains(next, "wait: Vespa is compacting, about 2 min to go")
        assertFalse("release" in next, next)
        assertContains(Fake("0.05", used = 1_000, blocked = true).read().next(held = true), "done")
    }

    /** Nodes with 40M of 200M slots free, by where their highest used one is. */
    private fun big(vararg highest: Pair<String, Long>) = SlotReport(0.05, true, highest.map { (name, at) -> SlotNode(name, listOf(Slots("event", 160_000_000, 200_000_001, at))) })

    private fun starts(vararg highest: Pair<String, Long>) = highest.associate { (key, at) -> key to SlotStart(0, at, 200_000_001) }

    private val begun = starts("c0 event" to 200_000_000L, "c1 event" to 200_000_000L)

    @Test
    fun `a dip or a burst just now does not move the time left`() {
        // 13M in 2,000 s, so 27M more in 4,154 s, whatever the last five seconds were.
        for (fell in listOf(0L, 500L, 32_500L, 90_000L)) {
            val next = big("c0" to 187_000_000L).since(big("c0" to 187_000_000L + fell), 5.0, begun, 2_000_000).next(held = true)
            assertContains(next, "about 70 min to go, for c0", message = "after $fell")
        }
    }

    @Test
    fun `the node with the most left is the one waited for though it moved nothing just now`() {
        val report = big("c0" to 170_000_000L, "c1" to 187_000_000L).since(big("c0" to 170_050_000L, "c1" to 187_000_000L), 5.0, begun, 2_000_000)
        val next = report.next(held = true)
        assertContains(next, "about 70 min to go, for c1")
        assertContains(next, "vacated just now on c1.")
        assertContains(report.lines()[1], "about 12 min left")
        assertContains(report.lines()[2], "about 70 min left")
    }

    @Test
    fun `a node that has not begun makes it at least what the others take`() {
        val next = big("c0" to 187_000_000L, "c1" to 200_000_000L).since(big("c0" to 187_050_000L, "c1" to 200_000_000L), 5.0, begun, 2_000_000).next(held = true)
        assertContains(next, "at least about 70 min to go, for c0")
        assertContains(next, "vacated just now on c1.")
    }

    @Test
    fun `one that has just begun is reckoned at the usual pace and says so`() {
        val next = big("c0" to 199_990_000L).since(big("c0" to 200_000_000L), 5.0, begun, 5_000).next(held = true)
        assertContains(next, "about 103 min to go at the usual pace")
    }

    @Test
    fun `a hold says beforehand how long it will be`() {
        assertContains(assertNotNull(big("c0" to 200_000_000L).outlook()), "about 103 min on c0")
        assertNull(Fake(used = 1_000).read().outlook())
    }

    @Test
    fun `under a minute is not called one`() {
        val next = big("c0" to 160_100_000L).since(big("c0" to 160_150_000L), 5.0, begun, 6_000_000).next(held = true)
        assertContains(next, "compacting, under a minute to go")
    }

    @Test
    fun `a node that vacates nothing is named and says when to stop`() {
        val next = big("c0" to 200_000_000L, "c1" to 200_000_000L).since(big("c0" to 200_000_000L, "c1" to 200_000_000L), 5.0, begun, 5_000).next(held = true)
        assertContains(next, "wait: no slot was vacated just now on c0, c1.")
        assertContains(next, "run release")
        assertFalse("done" in next)
    }

    @Test
    fun `a node first read just now is not called still`() {
        val next = Fake("0.05").read().since(Fake("0.05", state = "REPLAY_TRANSACTION_LOG").read(), 5.0, emptyMap(), 0).next(held = true)
        assertContains(next, "wait: Vespa starts")
    }

    @Test
    fun `a second read is only for a held compaction that is under way`() {
        assertTrue(Fake("0.05").read().needsPace(held = true))
        assertFalse(Fake("0.05").read().needsPace(held = false), "UNSAFE is not to be waited for")
        for (fake in listOf(Fake(), Fake("0.05", used = 1_000), Fake("0.05", converged = false), Fake("0.05", down = "c1"))) assertFalse(fake.read().needsPace(held = true))
    }

    @Test
    fun `a package that may compact with nothing held is unsafe whatever else is true`() {
        for (fake in listOf(Fake("0.05"), Fake("0.05", used = 1_000), Fake("0.05", converged = false), Fake("0.05", down = "c1"))) {
            assertContains(fake.read().next(held = false), "UNSAFE")
        }
    }

    @Test
    fun `a node that cannot be read is never taken for a finished one`() {
        val report = Fake("0.05", used = 1_000, down = "c1").read()
        assertNotNull(report.nodes[1].unread)
        assertContains(report.next(held = true), "could not be read")
        assertFalse("done" in report.next(held = true))
    }

    @Test
    fun `a node replaying its log is not read though no slot of it is free`() {
        val report = Fake("0.05", used = 1_000, state = "REPLAY_TRANSACTION_LOG").read()
        assertContains(report.lines()[1], "NOT READ (still loading: REPLAY_TRANSACTION_LOG)")
        assertFalse("done" in report.next(held = true))
        assertNotNull(report.notReady(0.80))
    }

    @Test
    fun `a node that is away is named and not taken for a deploy on its way`() {
        val next = Fake("0.05", down = "c1", converged = false).read().next(held = true)
        assertContains(next, "c1:19113 could not be read")
        assertFalse("c0" in next)
        assertTrue(Fake(down = "c1", converged = false).read().down)
        assertFalse(Fake(down = "c1").read().down, "out of this process's reach only, which must not keep a hold from being released")
    }

    @Test
    fun `a hold that could not be read decides nothing and still names the node that is down`() {
        assertContains(Fake("0.05", used = 1_000).read().next(held = null), "ask again")
        assertContains(Fake("0.05", down = "c1", converged = false).read().next(held = null), "c1:19113 could not be read")
    }

    @Test
    fun `a hold is refused over a node that is missing or full or does not say`() {
        assertNull(Fake().read().notReady(0.80))
        assertContains(assertNotNull(Fake(down = "c1").read().notReady(0.80)), "c1:19113 could not be read")
        assertContains(assertNotNull(Fake().read().notReady(0.41)), "c0:19113, c1:19113 at or over 41%")
        assertNotNull(Fake(memory = "{}").read().notReady(0.80))
    }

    @Test
    fun `the factor is the lowest any content cluster runs with`() {
        fun factor(xml: String) = VespaSlots.allowedBloat("<services>$xml</services>")

        fun lids(value: String) = "<config><allowedlidbloatfactor>$value</allowedlidbloatfactor></config>"
        assertEquals(1.0, factor("<content id='a'>${lids("1.0")}</content>"))
        assertEquals(0.05, factor("<content id='a'>${lids("1.0")}</content><content id='b'>${lids(" 0.05 ")}</content>"))
        assertEquals(1.0, factor("${lids("1.0")}<content id='a'/><content id='b'></content>"), "declared once for every cluster")
        assertEquals(0.01, factor("<content id='a'>${lids("1.0")}</content><content id='b'></content>"), "one cluster has Vespa's own")
        assertEquals(0.01, factor("<content id='a'>${lids("1.0")}${lids("1.0")}</content><content id='b'></content>"), "said twice for one is not said for both")
        assertEquals(0.01, factor("<content id='a'/><content id='b'>${lids("1.0")}</content>"))
        assertEquals(0.01, factor("<content id='a'><!-- ${lids("1.0")} --></content>"))
        assertEquals(0.0, factor("<content id='a'>${lids("one")}</content>"))
        assertTrue(factor("") < 1.0, "nothing said is not a no")
    }
}
