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
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonPrimitive
import org.junit.jupiter.api.Assumptions.abort
import java.net.URI
import java.net.http.HttpClient
import java.net.http.WebSocket
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CompletionStage
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import kotlin.concurrent.thread
import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * `vespa-compaction` end to end, driven by nothing but its own `next:` lines while clients write and read through the
 * relay. tools/compaction-it.sh boots the stack: `-DitCompaction=<relay url>,<relay container>,<vespa container>...`,
 * all disposable. `-DitCompactionScale` multiplies the corpus. With a second Vespa container, a content node of an
 * operator's own package, that node is also killed and crashed while Vespa compacts.
 */
class CompactionIT {
    private val scale = System.getProperty("itCompactionScale")?.toInt() ?: 1

    @Test
    fun `memory is handed back and no read or write is misled`() {
        val (url, relay, vespa, second) = (System.getProperty("itCompaction")?.split(',') ?: abort("needs -DitCompaction (tools/compaction-it.sh)")) + ""
        Stack(url, relay, vespa, second.ifEmpty { null }).run()
    }

    private inner class Stack(
        val url: String,
        val relay: String,
        val vespa: String,
        val second: String?,
    ) {
        val doomed = List(60 * scale) { NostrSignerSync(KeyPair()) }
        val kept = List(50 * scale) { NostrSignerSync(KeyPair()) }
        val writer = NostrSignerSync(KeyPair())
        val start = System.currentTimeMillis() / 1000 - 10_000

        val running = AtomicBoolean(true)
        var secondPort = ""

        /** Set while every write must be refused: from hold's return to release's start. */
        val held = AtomicBoolean(false)
        val acked = ConcurrentHashMap.newKeySet<String>()
        val versions = ConcurrentHashMap<Int, Long>()
        val wrong = ConcurrentLinkedQueue<String>()
        val refused = AtomicInteger()
        val reads = AtomicInteger()
        val short = AtomicInteger()
        val stale = AtomicInteger()

        fun run() {
            step("feed")
            // The doomed first, so they hold the low slots their removal frees.
            feed(doomed.flatMap { a -> List(DOOMED) { a.sign(start + it, 1, emptyArray(), "doomed $it ".repeat(8)) } })
            feed(kept.flatMap { a -> List(KEPT) { a.sign(start + it, 1, emptyArray(), "kept $it ".repeat(8)) } })
            feed(List(ARTICLES) { article(it, start + 1_000) })
            for (i in 0 until ARTICLES) versions[i] = start + 1_000
            step("vanish")
            feed(doomed.map { it.sign(start + 9_000, 62, arrayOf(arrayOf("relay", url)), "") })
            say(command("status"))
            val before = slots()
            assertEquals(if (second == null) 1 else 2, before.size)
            for ((node, slots) in before) assertTrue(slots.second > slots.first * 3 / 2, "the vanish left little to hand back on $node: $slots")

            val load = List(3) { n -> thread(name = "writes-$n") { writes(n) } } + List(4) { n -> thread(name = "reads-$n") { reads(n) } }
            try {
                assertTrue(command("release").ok, "a release with nothing held and nothing compacting is harmless")
                holdStopped()
                hold()
                compact()
                say(command("status"))
                finish()
                Thread.sleep(5_000)
            } finally {
                running.set(false)
                load.forEach { it.join(60_000) }
            }

            val after = slots()
            say(command("status"))
            println("COMPACTION slots $before -> $after (used to limit); ${acked.size} notes stored, ${refused.get()} writes refused, ${stale.get()} older versions offered; ${reads.get()} reads, ${short.get()} of them short")
            assertEquals(before.keys, after.keys)
            // The node lost after `done` leaves the other with free slots again where that one indexed for it meanwhile.
            if (second == null) for ((node, slots) in after) assertTrue(tight(slots), "the slots of $node were not handed back: $slots")
            assertTrue(reads.get() > 0 && refused.get() > 0 && stale.get() > 0, "the load never ran, so nothing was tested")
            assertEquals(emptyList(), wrong.take(20), "${wrong.size} wrong answers")
            settled()
        }

        /** Stopped half-way, the hold stands and says so. */
        private fun holdStopped() {
            step("hold, stopped after 25 s")
            docker("exec", relay, "timeout", "-s", "KILL", "25", COMMAND, "hold")
            await("the stopped hold is on") { "hold: ON" in command("status").said }
        }

        private fun hold() {
            step("hold")
            val said = command("hold")
            say(said)
            assertTrue(said.ok)
            held.set(true)
        }

        /** Deploys the lower factor and follows `next:` until it says done. */
        private fun compact() {
            step("deploy 0.05")
            secondPort = second?.let(::statePort).orEmpty()
            deploy("1.0", "0.05")
            if (second != null) loseSecond(second)
            val early = command("release")
            assertTrue(!early.ok, "released while Vespa may compact: ${early.said}")
            assertTrue("hold: ON" in command("status").said, "the refused release left the hold")
            step("restart the relay half-way")
            docker("restart", relay)
            await("the relay is back") { runCatching { Client(url).close() }.isSuccess }
            await("the relay's gate has looked") { "hold: ON" in command("status").said }
            if (second == null) {
                // Its boot deploys its own package again, which stops the compaction; the hold outlives both.
                assertContains(command("status").said, "allowedlidbloatfactor 1,")
                deploy("1.0", "0.05")
            } else {
                assertContains(command("status").said, "allowedlidbloatfactor 0.05,", message = "an operator's package is left alone")
            }
            step("wait for Vespa")
            await("compacted", ::isDone)
        }

        /** What `status` says next, held against what the nodes really have: done is never said early. */
        private fun isDone(): Boolean {
            val said = command("status")
            println("  " + said.next())
            assertTrue("UNSAFE" !in said.next(), said.said)
            if (!said.next().startsWith("done")) return false
            // A node replaying its log counts up from nothing, with no slot free: that is not a finished compaction.
            if (second != null) assertTrue(docker("exec", second, "curl", "-s", "http://localhost:$secondPort$EVENT_STATE").said.replace(" ", "").contains("\"state\":\"ONLINE\""), "done said over a node that is loading: ${said.said}")
            val nodes = slotsIn(said.said)
            assertTrue(nodes.size == (if (second == null) 1 else 2) && nodes.values.all(::tight), "done said too early: ${said.said}")
            return true
        }

        /** The second node is killed once documents move, is missed, and comes back; nothing is let go meanwhile. */
        private fun loseSecond(second: String) {
            awaitMoving(second)
            docker("kill", second)
            step("the second node was killed while its documents moved")
            val until = System.nanoTime() + DOWN_NANOS
            while (System.nanoTime() < until) {
                val said = command("status")
                println("  " + said.next())
                // Named, whether or not the hold is seen: a finished compaction and a deploy on its way are both wrong.
                assertContains(said.next(), "$second:")
                assertTrue(!command("release").ok, "released with a node away and the factor lowered")
            }
            docker("start", second)
            awaitMoving(second)
            step("back, moving again, and hung")
            docker("pause", second)
            val asked = System.nanoTime()
            val hung = command("status")
            docker("unpause", second)
            assertContains(hung.next(), "$second:")
            assertTrue(System.nanoTime() - asked < 30_000_000_000, "status waited too long for a hung node")
            docker("exec", second, "pkill", "-9", "-f", "vespa-proton-bin")
            step("then its engine crashed")
            await("the hold is seen again") {
                assertTrue(!command("release").ok, "released as the node came back")
                val said = command("status")
                println("  " + said.said.lines().last { it.startsWith("hold: ") })
                isDone() || "hold: ON" in said.said
            }
        }

        private fun finish() {
            step("deploy 1.0 and release")
            deploy("0.05", "1.0")
            if (second != null) {
                step("a node goes before the release")
                docker("kill", second)
                assertContains(command("release").also(::say).said, "$second:")
                assertContains(command("status").said, "$second:$secondPort: NOT READ")
                docker("start", second)
                await("the node is back") { "NOT READ" !in command("status").said }
            }
            held.set(false)
            await("released") { command("release").also { if (!it.ok) say(it) }.ok }
            val from = System.nanoTime()
            val count = acked.size
            await("writes resume") { acked.size > count }
            println("COMPACTION writes resumed ${(System.nanoTime() - from) / 1_000_000_000} s after the release")
            for (node in listOfNotNull(vespa, second)) assertTrue(docker("exec", node, "vespa-proton-cmd", "--local", "triggerFlush").ok)
        }

        /** What a client was told is what is stored. */
        private fun settled() =
            Client(url).use { c ->
                val stored = HashSet<String>()
                for (ids in acked.chunked(400)) stored += c.page("""{"ids":${ids.joinToString("\",\"", "[\"", "\"]")},"limit":500,"search":"include:spam"}""").events.map { it.id }
                assertEquals(emptyList(), (acked - stored).take(5), "${(acked - stored).size} of ${acked.size} notes the relay took are gone")
                for (a in kept) assertEquals(KEPT, c.page(notesOf(a)).events.size)
                for (a in doomed) assertEquals(0, c.page(notesOf(a)).events.size, "a vanished author is back")
                val articles = c.page("""{"kinds":[30023],"authors":["${writer.pubKey}"],"limit":500,"search":"include:spam"}""").events
                assertEquals(ARTICLES, articles.size, "one version of each")
                for (e in articles) {
                    val i = e.tags.first { it[0] == "d" }[1].toInt()
                    assertTrue(e.createdAt >= versions.getValue(i), "article $i is at ${e.createdAt - start}, and ${versions.getValue(i) - start} was taken")
                }
            }

        private fun writes(n: Int) {
            val random = Random(n)
            var at = 0
            reconnecting { c ->
                while (running.get()) {
                    val note = writer.sign<Event>(start + 2_000, 1, emptyArray(), "live $n ${at++}")
                    val was = held.get()
                    val why = c.publish(note).get(60, TimeUnit.SECONDS)
                    if (why == null) {
                        acked += note.id
                        if (was && held.get()) wrong += "a note was stored while writes were held"
                    } else {
                        refused.incrementAndGet()
                        // Only the storage may refuse these, for the hold or for the moment it takes to begin and end.
                        if (!why.startsWith("error:")) wrong += "a note was refused: $why"
                        Thread.sleep(20)
                    }
                    // Each article is one thread's, so its versions are taken in order.
                    val i = random.nextInt(ARTICLES / 3) * 3 + n
                    val newer = versions.getValue(i) + 1
                    if (random.nextBoolean()) {
                        if (c.publish(article(i, newer)).get(60, TimeUnit.SECONDS) == null) versions[i] = newer
                    } else {
                        c.publish(article(i, start + 500)).get(60, TimeUnit.SECONDS)
                        stale.incrementAndGet()
                    }
                }
            }
        }

        private fun reads(n: Int) {
            val random = Random(100 + n)
            reconnecting { c ->
                // A new connection every few pages: one told `partial:` would excuse the next ten minutes.
                repeat(20) {
                    if (!running.get()) return@reconnecting
                    val page = c.page(notesOf(kept[random.nextInt(kept.size)]))
                    if (page.refused) return@repeat
                    reads.incrementAndGet()
                    if (page.events.size != KEPT) {
                        short.incrementAndGet()
                        if (!page.told) wrong += "a page of ${page.events.size} of $KEPT to a reader never told it may be partial"
                    }
                    if (page.events.distinctBy { it.id }.size != page.events.size) wrong += "an event twice on a page"
                }
            }
        }

        /** Runs [work] on a socket, and on another when the relay goes away under it. */
        private fun reconnecting(work: (Client) -> Unit) {
            while (running.get()) runCatching { Client(url).use(work) }.onFailure { Thread.sleep(500) }
        }

        private fun article(
            i: Int,
            at: Long,
        ): Event = writer.sign(at, 30023, arrayOf(arrayOf("d", "$i")), "article $i at $at")

        private fun notesOf(author: NostrSignerSync) = """{"kinds":[1],"authors":["${author.pubKey}"],"limit":${KEPT + 100},"search":"include:spam"}"""

        private fun feed(events: List<Event>) = events.chunked(events.size / 4 + 1).map { part -> thread { Client(url).use { c -> part.chunked(500).forEach { batch -> batch.map(c::publish).forEach { it.get(300, TimeUnit.SECONDS)?.let { why -> wrong += "a fed event was refused: $why" } } } } } }.forEach { it.join() }

        private fun statePort(node: String) = checkNotNull(Regex("node $node:(\\d+)").find(command("status").said)).groupValues[1]

        /** Asked inside the container: the documents of a small corpus have moved before `status` starts its JVM. */
        private fun awaitMoving(node: String) {
            val url = "http://localhost:$secondPort$EVENT_STATE/maintenancecontroller"
            val said = docker("exec", node, "timeout", "120", "sh", "-c", "until curl -s $url | tr -d ' \\n' | grep -o 'runningJobs\":\\[[^]]*' | grep -q lid_space; do sleep 0.05; done")
            assertTrue(said.ok, "$node was not seen compacting: ${said.said}")
        }

        private fun slots(): Map<String, Pair<Long, Long>> = slotsIn(command("status").said)

        /** The used slots of each content node, and all it has. */
        private fun slotsIn(said: String): Map<String, Pair<Long, Long>> = Regex("""node (\S+): .*?event (\d+) of (\d+) slots""").findAll(said).associate { it.groupValues[1].substringBefore(':') to (it.groupValues[2].toLong() to it.groupValues[3].toLong()) }

        private fun tight(slots: Pair<Long, Long>) = slots.second <= slots.first * 106 / 100 + 2

        /** The operator's deploy, as docs/operations.md gives it. */
        private fun deploy(
            from: String,
            to: String,
        ) {
            val said =
                docker(
                    "exec",
                    vespa,
                    "sh",
                    "-ec",
                    "rm -rf /tmp/app; vespa-deploy fetch /tmp/app; sed -i 's#<allowedlidbloatfactor>$from<#<allowedlidbloatfactor>$to<#' /tmp/app/services.xml; " +
                        "grep '<allowedlidbloatfactor>$to<' /tmp/app/services.xml; vespa-deploy prepare /tmp/app; vespa-deploy activate",
                )
            assertTrue(said.ok, said.said)
        }

        private fun command(vararg args: String): Said = docker("exec", relay, COMMAND, *args)
    }

    private class Said(
        val ok: Boolean,
        val said: String,
    ) {
        fun next(): String = said.lines().firstOrNull { it.startsWith("next: ") }?.removePrefix("next: ") ?: "nothing said: $said"
    }

    private class Page(
        val events: List<Event>,
        /** The relay says `partial:` once in ten minutes to each connection. */
        val told: Boolean,
        val refused: Boolean,
    )

    /** One socket: publishes answered by id, one page at a time. */
    private class Client(
        url: String,
    ) : WebSocket.Listener,
        AutoCloseable {
        private val oks = ConcurrentHashMap<String, CompletableFuture<String?>>()
        private val text = StringBuilder()

        @Volatile private var page = ArrayList<Event>()

        @Volatile private var toldAt: Long? = null

        @Volatile private var done = CompletableFuture<Boolean>()

        private val http = HttpClient.newHttpClient()
        private val ws: WebSocket = http.newWebSocketBuilder().buildAsync(URI(url), this).get(10, TimeUnit.SECONDS)

        /** Null when the relay took it, and otherwise why not. */
        @Synchronized
        fun publish(event: Event): CompletableFuture<String?> {
            val ok = oks.computeIfAbsent(event.id) { CompletableFuture() }
            ws.sendText("""["EVENT",${event.toJson()}]""", true).get(60, TimeUnit.SECONDS)
            return ok
        }

        fun page(filter: String): Page {
            page = ArrayList()
            done = CompletableFuture()
            ws.sendText("""["REQ","p",$filter]""", true).get(60, TimeUnit.SECONDS)
            val whole = done.get(60, TimeUnit.SECONDS)
            return Page(page, told = toldAt?.let { System.nanoTime() - it < 600_000_000_000 } == true, refused = !whole)
        }

        override fun onText(
            webSocket: WebSocket,
            data: CharSequence,
            last: Boolean,
        ): CompletionStage<*>? {
            text.append(data)
            if (last) {
                val frame = Json.parseToJsonElement(text.toString()).jsonArray
                text.clear()
                when (frame[0].jsonPrimitive.content) {
                    "EVENT" -> page.add(Event.fromJson(frame[2].toString()))
                    "OK" -> oks.remove(frame[1].jsonPrimitive.content)?.complete(frame[3].jsonPrimitive.content.takeIf { frame[2].jsonPrimitive.content != "true" })
                    "NOTICE" -> if (frame[1].jsonPrimitive.content.startsWith("partial:")) toldAt = System.nanoTime()
                    "EOSE" -> done.complete(true)
                    "CLOSED" -> done.complete(false)
                }
            }
            webSocket.request(1)
            return null
        }

        override fun onClose(
            webSocket: WebSocket,
            statusCode: Int,
            reason: String,
        ): CompletionStage<*>? = null.also { gone() }

        override fun onError(
            webSocket: WebSocket,
            error: Throwable,
        ) = gone()

        private fun gone() {
            done.completeExceptionally(IllegalStateException("the socket closed"))
            oks.values.forEach { it.completeExceptionally(IllegalStateException("the socket closed")) }
        }

        override fun close() {
            ws.abort()
            http.close()
        }
    }

    private companion object {
        const val COMMAND = "/app/relay/bin/vespa-compaction"
        const val DOOMED = 1_000
        const val KEPT = 400
        const val ARTICLES = 300
        const val EVENT_STATE = "/state/v1/custom/component/documentdb/event"
        const val DOWN_NANOS = 20_000_000_000

        fun step(name: String) = println("COMPACTION == $name")

        fun say(said: Said) = println(said.said.prependIndent("  "))

        fun docker(vararg args: String): Said {
            val process = ProcessBuilder(listOf("docker") + args).redirectErrorStream(true).start()
            val said = process.inputStream.bufferedReader().readText()
            return Said(process.waitFor() == 0, said.trim())
        }

        fun await(
            what: String,
            done: () -> Boolean,
        ) {
            val until = System.nanoTime() + 600_000_000_000
            while (!done()) {
                check(System.nanoTime() < until) { "not within 10 minutes: $what" }
                Thread.sleep(1_000)
            }
        }
    }
}
