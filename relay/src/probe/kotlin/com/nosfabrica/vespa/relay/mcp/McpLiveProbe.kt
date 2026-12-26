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
package com.nosfabrica.vespa.relay.mcp

import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.crypto.verify
import com.vitorpamplona.quartz.nip01Core.signers.NostrSignerSync
import com.vitorpamplona.quartz.nip19Bech32.entities.NPub
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.boolean
import kotlinx.serialization.json.booleanOrNull
import kotlinx.serialization.json.int
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import org.junit.jupiter.api.Assumptions.abort
import java.io.InputStream
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.net.http.WebSocket
import java.time.Instant
import java.util.concurrent.CompletionStage
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.TimeUnit
import java.util.zip.GZIPInputStream
import kotlin.test.Test
import kotlin.test.fail

/**
 * The Relay MCP on the wire, against a running relay over a real store: what an agent sends and is told, the
 * export, the guards, the concurrency bound and the read-only refusal. Selected by `-DmcpLiveUrl=<the relay's
 * http base>`, a relay with `MCP_ENABLED` (and, as the chart runs it, `RELAY_READ_ONLY`) over a Vespa holding a
 * corpus with the observer's 10040 and its rank service's cards; docs/instrumentation.md has the local setup.
 * `-DmcpLiveObserver=<hex>` names a ranking observer, which every call names by its `/mcp/<npub>` URL or an `observer:`
 * token, as the server holds no default; `-DmcpLiveWord` a word the corpus is full of,
 * `-DmcpLiveKind` a kind it holds thousands of; `-DmcpLiveDeep=true` adds the 20,000-hit ranked reads, which
 * cost the engine seconds each; `-DmcpLiveClientSlots` the server's `MCP_CLIENT_CONCURRENCY` (2); `-DmcpLiveVespa=<url>` checks that the run wrote no document. It only reads.
 */
class McpLiveProbe {
    private val base = System.getProperty("mcpLiveUrl")?.trimEnd('/')
    private val observer = System.getProperty("mcpLiveObserver") ?: HOUSE

    /** The observer's own URL, where every call that names no lens in its query is made. */
    private val lensPath = "/mcp/${NPub.create(observer)}"
    private val word = System.getProperty("mcpLiveWord") ?: "bitcoin"
    private val kind = (System.getProperty("mcpLiveKind") ?: "1").toInt()
    private val deep = System.getProperty("mcpLiveDeep") == "true"
    private val vespa = System.getProperty("mcpLiveVespa")
    private val http = HttpClient.newHttpClient()
    private val failures = mutableListOf<String>()
    private var checks = 0

    @Test
    fun probe() {
        base ?: abort<Nothing>("run with -DmcpLiveUrl=http://localhost:7777 (see the KDoc)")
        val stored = vespa?.let { documents(it) }
        section("protocol") { protocol() }
        section("search") { search() }
        section("get") { get() }
        section("people") { people() }
        section("export") { export() }
        section("count") { count() }
        section("concurrency") { concurrency() }
        section("read-only") { readOnly() }
        if (deep) section("deep") { deepReads() }
        if (vespa != null) check("no document written while the probe ran", documents(vespa) == stored) { "$stored before, ${documents(vespa)} after" }
        println("MCP-LIVE $checks checks, ${failures.size} failed")
        if (failures.isNotEmpty()) fail(failures.joinToString("\n", prefix = "MCP-LIVE failures:\n"))
    }

    private fun protocol() {
        for (v in listOf("2025-11-25", "2025-06-18", "2025-03-26")) {
            val r = rpc("initialize", """{"protocolVersion":"$v","capabilities":{},"clientInfo":{"name":"probe","version":"1"}}""")
            check("initialize echoes $v", r["result"]!!.jsonObject["protocolVersion"]!!.jsonPrimitive.content == v)
            check(
                "serverInfo names brainstorm-relay",
                r["result"]!!
                    .jsonObject["serverInfo"]!!
                    .jsonObject["name"]!!
                    .jsonPrimitive.content == "brainstorm-relay",
            )
        }
        val old = rpc("initialize", """{"protocolVersion":"2024-11-05"}""")
        check("an unknown version is answered with the newest", old["result"]!!.jsonObject["protocolVersion"]!!.jsonPrimitive.content == "2025-11-25")
        val tools = rpc("tools/list")["result"]!!.jsonObject["tools"]!!.jsonArray.map { it.jsonObject }
        check("tools/list has the four tools", tools.map { it["name"]!!.jsonPrimitive.content }.toSet() == setOf("events_search", "events_count", "events_get", "people_find"))
        check("every tool says it only reads", tools.all { it["annotations"]!!.jsonObject["readOnlyHint"]!!.jsonPrimitive.boolean })
        check("GET on the MCP url is a 405", get("$base/mcp").statusCode() == 405)
        check("a batch is refused", post("$base/mcp", """[{"jsonrpc":"2.0","id":1,"method":"ping"}]""").statusCode() == 400)
        check("a notification is a 202", post("$base/mcp", """{"jsonrpc":"2.0","method":"notifications/initialized"}""").statusCode() == 202)
        val discover = modern("server/discover").second["result"]?.jsonObject
        check("server/discover lists 2026-07-28 and carries the instructions", discover?.get("supportedVersions")?.jsonArray?.any { it.jsonPrimitive.content == "2026-07-28" } == true && "observer:" in discover["instructions"].toString())
        val call = modern("tools/call", """"name":"events_search","arguments":{"query":"$word","limit":3},""", lensPath).second["result"]?.jsonObject
        check("a 2026-07-28 search needs no initialize and its answer is data and text alike", call?.get("resultType")?.jsonPrimitive?.content == "complete" && call["structuredContent"] == call.let { Json.parseToJsonElement(it.text()) })
        val card = get("$base/mcp/server-card")
        check("the server card is served, naming this deployment's /mcp/{npub}", card.statusCode() == 200 && "/mcp/{npub}" in card.body() && card.headers().firstValue("ETag").isPresent)
        val unsupported = modern("tools/list", version = "2099-01-01")
        check("an unknown version is a 400 naming the versions spoken", unsupported.first == 400 && "-32022" in unsupported.second.toString() && "2026-07-28" in unsupported.second.toString())
    }

    /** A request as a 2026-07-28 client sends it, with no initialize: its status and its body. */
    private fun modern(
        method: String,
        params: String = "",
        path: String = "/mcp",
        version: String = "2026-07-28",
    ): Pair<Int, JsonObject> {
        val name = Regex(""""name":"([^"]+)"""").find(params)?.groupValues?.get(1)
        val request =
            HttpRequest
                .newBuilder(URI("$base$path"))
                .POST(HttpRequest.BodyPublishers.ofString("""{"jsonrpc":"2.0","id":1,"method":"$method","params":{$params"_meta":{"io.modelcontextprotocol/protocolVersion":"$version","io.modelcontextprotocol/clientCapabilities":{}}}}"""))
                .header("Content-Type", "application/json")
                .header("Accept", "application/json, text/event-stream")
                .header("MCP-Protocol-Version", version)
                .header("Mcp-Method", method)
        name?.let { request.header("Mcp-Name", it) }
        val r = http.send(request.build(), HttpResponse.BodyHandlers.ofString())
        return r.statusCode() to (runCatching { Json.parseToJsonElement(r.body()).jsonObject }.getOrNull() ?: JsonObject(emptyMap()))
    }

    private fun search() {
        val npub = NPub.create(observer)
        val hex = answer("events_search", """{"query":"observer:$observer $word","limit":20}""")
        val viaNpub = answer("events_search", """{"query":"observer:$npub $word","limit":20}""")
        val viaPath = answer("events_search", """{"query":"$word","limit":20}""")
        check("the query found something to rank", ids(hex).isNotEmpty()) { "nothing for '$word' through $observer" }
        check("observer: as an npub reads as its hex", ids(hex) == ids(viaNpub))
        check("the URL's npub ranks as observer: does", ids(hex) == ids(viaPath))
        check("the URL's npub is named as the lens", "npub in this server's URL" in viaPath["ranked_through"]!!.jsonPrimitive.content)
        val kinded = answer("events_search", """{"query":"kind:$kind $word","limit":50}""")
        check("kind: keeps that kind", rows(kinded).all { it["kind"]!!.jsonPrimitive.int == kind })
        val first = rows(kinded).firstOrNull()
        if (first != null) {
            val author = first["author"]!!.jsonPrimitive.content
            val byAuthor = answer("events_search", """{"query":"from:$author","limit":50}""")
            check("from: keeps that author", rows(byAuthor).isNotEmpty() && rows(byAuthor).all { it["author"]!!.jsonPrimitive.content == author })
            val day = first["created_at"]!!.jsonPrimitive.content.take(10)
            val dated = answer("events_search", """{"query":"$word","kinds":[$kind],"since":"$day","until":"$day","limit":50}""")
            check("since/until keep that UTC day", rows(dated).isNotEmpty() && rows(dated).all { it["created_at"]!!.jsonPrimitive.content.startsWith(day) })
        }
        val tagged = answer("events_search", """{"query":"#$word","limit":50}""")
        check("#tag keeps events tagged with it", rows(tagged).all { r -> r["hashtags"]?.jsonArray?.any { it.jsonPrimitive.content.equals(word, ignoreCase = true) } == true || r["kind"]!!.jsonPrimitive.int in TAG_COMPANIONS })
        val census = answer("events_search", """{"query":"include:spam $word","limit":20}""")
        check("include:spam reads unranked", census["ranked_through"]!!.jsonPrimitive.content.startsWith("nobody"))
        val full = answer("events_search", """{"query":"$word","limit":5,"format":"full"}""")
        check("full rows carry the signed event, and it verifies", rows(full).isNotEmpty() && rows(full).all { r -> Event.fromJson(r["event"].toString()).verify() })
        val none = tool("events_search", """{"query":"$word","limit":5}""", path = "/mcp/npub1notanpub")
        check("a URL that is not an npub is a 404", none.first == 404)
        val unlensed = tool("events_search", """{"query":"$word","limit":5}""", path = "/mcp").second
        check("a search naming no lens on the bare URL is refused, saying there is no default", unlensed?.isError() == true && "no default" in unlensed.text()) {
            unlensed?.text().orEmpty()
        }
        // A key nobody ranks: an agent on its URL must hear why every ranked answer is empty, not just that it is.
        val stranger = answer("events_search", """{"query":"$word","limit":5}""", path = "/mcp/${NPub.create(NostrSignerSync().pubKey)}")
        check("an npub with no kind 10040 here is answered empty, saying why", stranger["returned"]!!.jsonPrimitive.int == 0 && "no kind 10040" in stranger["notes"].toString()) {
            stranger["notes"].toString()
        }
    }

    private fun get() {
        val found = rows(answer("events_search", """{"query":"$word","kinds":[$kind],"limit":3,"format":"full"}"""))
        val asked = found.flatMap { listOf(it["id"]!!, it["nostr"]!!) }.joinToString(",")
        val got = answer("events_get", """{"ids":[$asked],"replies":5}""")
        check("events_get reads each event a search found, by its id and its pointer alike", ids(got) == found.map { it["id"]!!.jsonPrimitive.content })
        check(
            "events_get gives an event's text as stored, or says where to read on",
            rows(got).zip(found).all { (g, f) ->
                val whole = f["event"]!!.jsonObject["content"]!!.jsonPrimitive.content
                val text = g["content"]!!.jsonPrimitive.content
                if ("next_offset" in g) whole.startsWith(text) else whole == text
            },
        )
        check("replies come through the URL's npub", "npub in this server's URL" in got["replies_ranked_through"]!!.jsonPrimitive.content)
        val lost = answer("events_get", """{"ids":["${"0".repeat(64)}"]}""")
        check("an event not held is named missing", rows(lost).isEmpty() && lost["missing"]!!.jsonArray.size == 1)
    }

    private fun people() {
        val named = answer("people_find", """{"query":"$PERSON","limit":5}""")["people"]!!.jsonArray.map { it.jsonObject }
        check("people_find finds somebody called $PERSON", named.isNotEmpty() && named.any { PERSON in it.toString().lowercase() }) { named.toString() }
        val npub =
            named
                .firstOrNull()
                ?.get("npub")
                ?.jsonPrimitive
                ?.content ?: return
        check("and events_get reads their profile", rows(answer("events_get", """{"ids":["$npub"]}""")).single()["author"]!!.jsonPrimitive.content == npub)
        val refused = tool("events_search", """{"query":"from:$PERSON"}""").second
        check("a from: that names no npub is refused, naming people_find", refused?.isError() == true && "people_find" in refused.text())
    }

    private fun export() {
        val big = answer("events_search", """{"query":"","kinds":[$kind],"limit":$EXPORT_LIMIT}""")
        val returned = big["returned"]!!.jsonPrimitive.int
        val link =
            big["export"]
                ?.jsonObject
                ?.get("url")
                ?.jsonPrimitive
                ?.content
        check("an answer past the budget carries an export link", link != null) { "returned $returned, no export" }
        link ?: return
        val local = base + "/mcp/search?" + link.substringAfter('?')
        val plain = lines(get(local, gzip = false).body())
        check("the export holds what the call returned", plain.size == returned) { "${plain.size} lines, the call returned $returned" }
        check("no export line is a truncation trailer", plain.none { "\"truncated\"" in it && "\"id\"" !in it })
        check("each line is a signed event", plain.take(200).all { Event.fromJsonOrNull(it)?.verify() == true })
        val asked = big["asked"]!!.jsonArray
        val viaSocket = socketIds(asked)
        check("the export is the websocket's read, in its order", plain.map { Event.fromJson(it).id } == viaSocket) { "${plain.size} exported, ${viaSocket.size} by REQ" }
        val zipped = get(local, gzip = true)
        check("an export is gzipped when asked", zipped.headers().firstValue("Content-Encoding").orElse("") == "gzip")
        check("the gzipped export is the same lines", lines(GZIPInputStream(zipped.body()).readBytes().inputStream()) == plain)
        check("an export link with no q is refused", get("$base/mcp/search").statusCode() == 400)
        val unlensed = get("$base/mcp/search?q=$word")
        check("an export link naming no lens is refused, saying there is no default", unlensed.statusCode() == 400 && "no default" in unlensed.body()) { unlensed.body() }
    }

    private fun count() {
        val total = answer("events_count", """{"query":"$word"}""")["total"]!!.jsonPrimitive.int
        check("a count totals the search", total > 0)
        val today = Instant.now().toString().take(10)
        val month =
            Instant
                .now()
                .minusSeconds(25 * DAY)
                .toString()
                .take(10)
        val week =
            Instant
                .now()
                .minusSeconds(6 * DAY)
                .toString()
                .take(10)
        val queries =
            mapOf(
                "kind" to """{"query":"","kinds":[$kind],"group_by":"kind","since":"$month"}""",
                "day" to """{"query":"","kinds":[$kind],"group_by":"day","since":"$month"}""",
                "author" to """{"query":"#$word","kinds":[$kind],"group_by":"author","since":"$month"}""",
                "hashtag" to """{"query":"","kinds":[$kind],"group_by":"hashtag","since":"$week"}""",
            )
        queries.forEach { (by, args) ->
            val g = answer("events_count", args)
            check("group_by $by answers groups", g["groups"]!!.jsonArray.isNotEmpty())
            check("group_by $by says it is unranked", "unranked" in g["grouped_over"]!!.jsonPrimitive.content)
            if (by == "hashtag") check("group_by hashtag counts hashtags only", g["groups"]!!.jsonArray.none { ':' in it.jsonObject["key"]!!.jsonPrimitive.content })
        }
        val refusals =
            mapOf(
                "words" to """{"query":"$word","kinds":[$kind],"group_by":"day","since":"$month"}""",
                "no since" to """{"query":"","kinds":[$kind],"group_by":"day"}""",
                "91 days" to """{"query":"","kinds":[$kind],"group_by":"day","since":"${Instant.now().minusSeconds(95 * DAY).toString().take(10)}"}""",
                "no scope" to """{"query":"","group_by":"kind","since":"$month"}""",
                "author over 31 days" to """{"query":"","kinds":[$kind],"group_by":"author","since":"${Instant.now().minusSeconds(40 * DAY).toString().take(10)}"}""",
                "an empty window" to """{"query":"","kinds":[$kind],"group_by":"day","since":"$today","until":"$month"}""",
                "no such grouping" to """{"query":"","kinds":[$kind],"group_by":"month","since":"$month"}""",
                "four kinds" to """{"query":"","kinds":[1,6,7,16],"group_by":"kind","since":"$month"}""",
                "authors with no tag scope" to """{"query":"","kinds":[$kind],"group_by":"author","since":"$week"}""",
                "hashtags over a month unscoped" to """{"query":"","kinds":[$kind],"group_by":"hashtag","since":"$month"}""",
            )
        refusals.forEach { (what, args) -> check("group_by refuses $what", tool("events_count", args).second?.isError() == true) }
    }

    /**
     * This client's every slot held by an export read slowly, then one call and one export more. A client is its address
     * and the npub of the URL it calls; an export link counts as the URL of its `observer`, so the call goes to that URL.
     */
    private fun concurrency() {
        val slots = (System.getProperty("mcpLiveClientSlots") ?: "2").toInt()
        val url = "$base/mcp/search?q=&kinds=$kind&limit=$EXPORT_LIMIT&observer=$observer"
        val held = (1..slots).map { http.send(HttpRequest.newBuilder(URI(url)).build(), HttpResponse.BodyHandlers.ofInputStream()).body() }
        try {
            held.forEach { it.read(ByteArray(1024)) }
            val busy = tool("events_search", """{"query":"$word","limit":1}""").second
            check("one call past this client's slots is told busy", busy?.isError() == true && "busy" in busy.text()) { busy?.text().orEmpty() }
            val refused = get(url)
            check("one export past the slots is a 503 with Retry-After", refused.statusCode() == 503 && refused.headers().firstValue("Retry-After").isPresent)
        } finally {
            held.forEach { it.close() }
        }
    }

    /**
     * The read-only refusal, asked only of a relay whose NIP-11 says its writes are restricted. Behind an ingress that
     * routes only `/mcp` to the MCP process (search.brainstorm.world), the websocket at the base is the WRITABLE serving
     * relay, and a probe that "only reads" must not publish its test note there.
     */
    private fun readOnly() {
        val nip11 = Json.parseToJsonElement(http.send(HttpRequest.newBuilder(URI(base!!)).header("Accept", "application/nostr+json").build(), HttpResponse.BodyHandlers.ofString()).body()).jsonObject
        val restricted =
            nip11["limitation"]
                ?.jsonObject
                ?.get("restricted_writes")
                ?.jsonPrimitive
                ?.booleanOrNull == true
        if (!restricted) {
            // Not a failure of the MCP: the base's websocket is another process here, and the probe publishes nothing to it.
            println("MCP-LIVE skip the read-only refusal: NIP-11 at $base says writes are open, so its websocket is not the /mcp process; nothing was published")
            return
        }
        check("NIP-11 says writes are restricted", restricted)
        val note = NostrSignerSync().sign<Event>(System.currentTimeMillis() / 1000, 1, emptyArray(), "mcp live probe")
        val answer = socket(listOf("""["EVENT",${note.toJson()}]"""), until = { it.startsWith("[\"OK\"") }).last()
        check("a publish is refused as read-only", "blocked: read-only" in answer) { answer }
    }

    private fun deepReads() {
        val ranked = answer("events_search", """{"query":"$word","limit":$EXPORT_LIMIT}""")
        check("a deep ranked answer completed", ranked["complete"]?.jsonPrimitive?.boolean == true) { ranked["notes"].toString() }
    }

    // ---- the wire ----------------------------------------------------------------------------------

    private fun post(
        url: String,
        body: String,
    ): HttpResponse<String> =
        http.send(
            HttpRequest
                .newBuilder(URI(url))
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .header("Content-Type", "application/json")
                .header("MCP-Protocol-Version", "2025-06-18")
                .build(),
            HttpResponse.BodyHandlers.ofString(),
        )

    private fun get(url: String): HttpResponse<String> = http.send(HttpRequest.newBuilder(URI(url)).build(), HttpResponse.BodyHandlers.ofString())

    private fun get(
        url: String,
        gzip: Boolean,
    ): HttpResponse<InputStream> {
        val request = HttpRequest.newBuilder(URI(url))
        if (gzip) request.header("Accept-Encoding", "gzip")
        return http.send(request.build(), HttpResponse.BodyHandlers.ofInputStream())
    }

    private fun rpc(
        method: String,
        params: String = "{}",
    ): JsonObject = Json.parseToJsonElement(post("$base/mcp", """{"jsonrpc":"2.0","id":1,"method":"$method","params":$params}""").body()).jsonObject

    /** A tools/call: the HTTP status, and the result when there is one. */
    private fun tool(
        name: String,
        args: String,
        path: String = lensPath,
    ): Pair<Int, JsonObject?> {
        val r = post("$base$path", """{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"$name","arguments":$args}}""")
        return r.statusCode() to runCatching { Json.parseToJsonElement(r.body()).jsonObject["result"]?.jsonObject }.getOrNull()
    }

    private fun answer(
        name: String,
        args: String,
        path: String = lensPath,
    ): JsonObject {
        val result = tool(name, args, path).second ?: error("$name $args: no result")
        if (result.isError()) error("$name $args: ${result.text()}")
        return Json.parseToJsonElement(result.text()).jsonObject
    }

    private fun JsonObject.isError() = this["isError"]?.jsonPrimitive?.boolean == true

    private fun JsonObject.text() =
        this["content"]!!
            .jsonArray[0]
            .jsonObject["text"]!!
            .jsonPrimitive.content

    private fun rows(answer: JsonObject) = answer["results"]!!.jsonArray.map { it.jsonObject }

    private fun ids(answer: JsonObject) = rows(answer).map { it["id"]!!.jsonPrimitive.content }

    private fun lines(body: InputStream): List<String> = body.bufferedReader().readLines().filter { it.isNotEmpty() }

    /** The ids a websocket REQ of [filters] is sent, in order. */
    private fun socketIds(filters: JsonArray): List<String> =
        socket(listOf("""["REQ","p",${filters.joinToString(",")}]"""), until = { it.startsWith("[\"EOSE\"") || it.startsWith("[\"CLOSED\"") })
            .filter { it.startsWith("[\"EVENT\"") }
            .map {
                Json
                    .parseToJsonElement(it)
                    .jsonArray[2]
                    .jsonObject["id"]!!
                    .jsonPrimitive.content
            }.distinct()

    /** Sends [frames] on a fresh socket and gathers what comes back until [until] holds. */
    private fun socket(
        frames: List<String>,
        until: (String) -> Boolean,
    ): List<String> {
        val got = LinkedBlockingQueue<String>()
        val listener =
            object : WebSocket.Listener {
                private val buffer = StringBuilder()

                override fun onText(
                    webSocket: WebSocket,
                    data: CharSequence,
                    last: Boolean,
                ): CompletionStage<*>? {
                    buffer.append(data)
                    if (last) {
                        got.add(buffer.toString())
                        buffer.setLength(0)
                    }
                    webSocket.request(1)
                    return null
                }
            }
        val ws = http.newWebSocketBuilder().buildAsync(URI(base!!.replaceFirst("http", "ws")), listener).get(10, TimeUnit.SECONDS)
        try {
            frames.forEach { ws.sendText(it, true).get(10, TimeUnit.SECONDS) }
            val out = mutableListOf<String>()
            while (true) {
                val frame = got.poll(120, TimeUnit.SECONDS) ?: error("the relay went quiet after ${out.size} frames")
                out += frame
                if (until(frame)) return out
            }
        } finally {
            ws.abort()
        }
    }

    private fun documents(vespa: String): Long {
        val body = get("$vespa/search/?yql=select+*+from+sources+*+where+true&hits=0").body()
        return Json
            .parseToJsonElement(body)
            .jsonObject["root"]!!
            .jsonObject["fields"]!!
            .jsonObject["totalCount"]!!
            .jsonPrimitive.content
            .toLong()
    }

    // ---- reporting ---------------------------------------------------------------------------------

    private fun check(
        name: String,
        ok: Boolean,
        detail: () -> String = { "" },
    ) {
        checks++
        println("MCP-LIVE ${if (ok) "ok  " else "FAIL"} $name")
        if (!ok) failures += name + detail().takeIf { it.isNotBlank() }?.let { ": $it" }.orEmpty()
    }

    /** One section; a section that throws is one failure, and the others still run. */
    private fun section(
        name: String,
        body: () -> Unit,
    ) {
        runCatching(body).onFailure { check("section '$name' completed", false) { "${it::class.simpleName}: ${it.message}" } }
    }

    private companion object {
        /** A name any corpus of profiles has. */
        const val PERSON = "jack"

        /** Brainstorm's House observer, whose `/mcp/<npub>` URL the Brainstorm MCP hands out. */
        const val HOUSE = "be7bf5de068c1d842ed34a7c270507ec940f5ea51671cfd062a95e9d09420d0a"

        /** The kinds a `#tag` query also asks for: labels and comments that tag the word rather than carry it. */
        val TAG_COMPANIONS = setOf(1985, 1111)

        /** Deep enough to overflow an answer and to give an export the weight of a real one. */
        const val EXPORT_LIMIT = 20_000
        const val DAY = 86_400L
    }
}
