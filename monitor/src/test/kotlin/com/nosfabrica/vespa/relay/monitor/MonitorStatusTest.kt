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
import com.nosfabrica.vespa.relay.progress.StatusVocabulary
import com.nosfabrica.vespa.relay.store.StoreCalls
import com.nosfabrica.vespa.relay.web.CachedPage
import com.nosfabrica.vespa.relay.web.favicon
import com.nosfabrica.vespa.relay.web.installPageDefaults
import com.nosfabrica.vespa.relay.web.respondPage
import com.nosfabrica.vespa.relay.web.webModules
import io.ktor.client.request.get
import io.ktor.client.statement.bodyAsText
import io.ktor.http.HttpStatusCode
import io.ktor.server.routing.get
import io.ktor.server.routing.routing
import io.ktor.server.testing.testApplication
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.long
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

/** The monitor plane's status document, and the shared page that draws it. */
class MonitorStatusTest {
    private fun rows(): Processors =
        Processors().apply {
            of(MonitorEngine.FOLD_PROCESSOR).let { p ->
                p.phase(Processors.RUNNING)
                p.counts { listOf(Processors.Count("foldedAway", 8), Processors.Count("candidates", 40)) }
            }
        }

    @Test
    fun `the monitor's own store calls are on its page, defined in its words`(): Unit =
        runBlocking {
            val calls = StoreCalls("router")
            calls.track("monitor.verdicts", "query") { Unit }
            val data =
                MonitorStatus(rows(), everySeconds = 30, storeCalls = calls)
                    .document()["monitor"]!!
                    .jsonObject["data"]!!
                    .jsonObject
            val store = assertNotNull(data["progress"]!!.jsonObject["store"]).jsonObject
            assertEquals(1L, store["issued"]!!.jsonPrimitive.long)
            val terms = data["terms"]!!.jsonObject
            assertTrue("store" in terms && "outstanding" in terms && "caller" in terms, "the store section is explained: ${terms.keys}")
        }

    @Test
    fun `the document carries this plane's rows, and the definitions for them alone`() {
        val doc = MonitorStatus(rows(), everySeconds = 30).document()

        assertEquals(MonitorStatus.SCHEMA_VERSION, doc["schema"]!!.jsonPrimitive.content.toInt())
        assertEquals(
            30L,
            doc["tiers"]!!
                .jsonObject[MonitorStatus.TIER]!!
                .jsonObject["everySeconds"]!!
                .jsonPrimitive.long,
        )

        val data = assertNotNull(doc["monitor"]).jsonObject["data"]!!.jsonObject
        val processors = data["progress"]!!.jsonObject["processors"] as JsonArray
        assertEquals(MonitorEngine.FOLD_PROCESSOR, processors[0].jsonObject["name"]!!.jsonPrimitive.content)

        val terms = data["terms"]!!.jsonObject
        assertTrue("foldedAway" in terms, "a member this document carries is defined in it")
        assertTrue("queued" !in terms, "and the mirror's ingest queue is not")
        // Every member the vocabulary knows reaches this document in the monitor's or the shared words.
        val unexplained = members(data) - "terms" - terms.keys
        assertTrue((unexplained intersect StatusVocabulary.TERMS.keys).isEmpty(), "filed under the mirror only: $unexplained")
    }

    /** Every shape a monitor row takes: a pass in flight and what it holds, its work and why some was undecided, the shared-host census. */
    private fun everyRow(): Processors =
        Processors().apply {
            of("fold").let { p ->
                p.begin()
                p.measuring(40, Processors.UNIT_HOST)
                p.attempted(3)
                p.holding("wss://slow.example/", "fingerprint")
                p.nextPassAt { System.currentTimeMillis() + 60_000 }
                p.counts { listOf(Processors.Count("sourced", 900), Processors.Count("recordedOnly", 8)) }
                p.record(
                    Processors.Work(
                        stream = "content",
                        candidates = 850,
                        newUrls = 3,
                        foldedAway = 0,
                        consistent = 700,
                        inconsistent = 12,
                        unmeasured = 138,
                        dialled = 800,
                        decided = 712,
                        undecided =
                            listOf(
                                Processors.Undecided("no TCP answer", parent = "unreachable", hosts = 4, top = listOf(Processors.HostCount("a.example", 2)), urls = 9),
                                Processors.Undecided("quiet", hosts = 1, examples = listOf("b.example")),
                            ),
                    ),
                )
                p.record(Processors.Work(stream = "bare", candidates = 1, unmeasured = 0, dialled = 1, decided = 1))
            }
            of("fitness").let { p ->
                p.begin()
                p.finish()
                p.reasons { listOf(Processors.Breakdown("a reason", 9)) }
                p.sharedHosts(
                    Processors.SharedHosts(
                        hosts = 2,
                        urls = 5,
                        unproven = 1,
                        top = listOf(Processors.SharedHost("c.example", 2, unproven = true, relays = listOf(Processors.FoldOf("wss://c.example/", Processors.FOLD_NONE)))),
                    ),
                )
            }
        }

    /** The bytes the monitor's page reads, member order included. Clocks read zero, and the definitions are the glossary's own business. */
    @Test
    fun `the monitor's document is the golden one, byte for byte`(): Unit =
        runBlocking {
            val calls = StoreCalls("monitor")
            calls.track("monitor.verdicts", "query") { Unit }
            val doc = MonitorStatus(everyRow(), everySeconds = 30, relayUrl = "wss://relay.example/", storeCalls = calls).document()
            val section = doc["monitor"]!!.jsonObject
            val data = JsonObject(section["data"]!!.jsonObject - "terms")
            val served = JsonObject(doc + ("monitor" to JsonObject(section + ("data" to data)))).toString()
            val golden = javaClass.getResource("/golden/monitor.json")!!.readText().trimEnd()
            assertEquals(golden, CLOCKS.replace(served) { "\"${it.groupValues[1]}\":0" })
        }

    private fun members(o: JsonObject): Set<String> =
        o
            .flatMap { (member, value) ->
                listOf(member) +
                    when (value) {
                        is JsonObject -> members(value)
                        is JsonArray -> value.filterIsInstance<JsonObject>().flatMap(::members)
                        else -> emptyList()
                    }
            }.toSet()

    @Test
    fun `a deployment with no monitor publishes no section at all`() {
        // A card of zeroes would read as a monitor that is failing.
        val doc = MonitorStatus(Processors(), everySeconds = 30).document()

        assertNull(doc["monitor"])
        assertEquals(0, (doc["tiers"]!!.jsonObject[MonitorStatus.TIER]!!.jsonObject["sections"] as JsonArray).size)
    }

    @Test
    fun `the shared page is served, and every module it imports resolves`() =
        testApplication {
            val page =
                assertNotNull(
                    MonitorStatus::class.java.getResourceAsStream("/stats.html")?.use { it.readBytes().decodeToString() },
                    "stats.html is not on the classpath from :monitor — no page could be served",
                )
            val cached = CachedPage(page)
            application {
                installPageDefaults()
                routing {
                    get("/") { call.respondPage(cached) }
                    webModules()
                    favicon()
                }
            }

            assertTrue(client.get("/").bodyAsText().contains("""src="./web/stats/page.js""""), "the page loads its entry module")
            assertTrue(client.get("/web/stats/page.js").bodyAsText().contains("mountStatsPage"), "the entry module mounts the page")
            for (asset in IMPORTS) {
                assertEquals(HttpStatusCode.OK, client.get(asset).status, "$asset — imported by the monitor page")
            }
        }

    @Test
    fun `the document names itself, because one page is served by three services`() {
        val doc = MonitorStatus(rows(), everySeconds = 30, relayUrl = "ws://localhost:7777").document()

        assertEquals("Relay monitor", doc["title"]!!.jsonPrimitive.content)
        // Deriving the relay from `location` would dial the status site's own port.
        assertEquals("ws://localhost:7777", doc["relay"]!!.jsonPrimitive.content)
    }

    private companion object {
        /** Every member read off the wall clock. */
        val CLOCKS = Regex(""""(generatedAt|tookMs|phaseForSec|lastPassAt|lastPassSec|nextInSec|etaSec|quietForSec|heldForSec)":("[^"]*"|\d+)""")

        /** What the page imports, listed by hand so a change in the markup fails here. */
        val IMPORTS =
            listOf(
                "/web/shared/stats.css",
                "/web/shared/statspage.js",
                "/web/shared/page.js",
                "/web/shared/processors.js",
                "/web/shared/sync.js",
                "/web/shared/relay.js",
                "/web/shared/verdicts.js",
                "/web/monitor/cards.js",
            )
    }
}
