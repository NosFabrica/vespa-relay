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

import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.contentOrNull
import kotlinx.serialization.json.doubleOrNull
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.longOrNull
import java.io.IOException
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration
import java.util.Locale
import kotlin.math.ceil

/**
 * The document slots of one type on one content node; [limit] is what its memory is sized for, [used] what is stored.
 * Only [highest], the last slot in use, follows a compaction: [limit] falls once, at its end.
 */
internal data class Slots(
    val type: String,
    val used: Long,
    val limit: Long,
    val highest: Long,
    val pace: Pace? = null,
) {
    val free: Long get() = (limit - 1 - used).coerceAtLeast(0)

    /** The free slots already at the end, where the limit can come down over them. */
    val vacated: Long get() = (limit - 1 - highest).coerceIn(0, free)

    /** The share Vespa holds against `allowedlidbloatfactor`. */
    val bloat: Double get() = if (limit > 0) free.toDouble() / limit else 0.0
}

/** How [Slots.highest] comes down: slots a second [now], between two reads, and [vacated] over [seconds] since the compaction began. */
internal data class Pace(
    val now: Double,
    val vacated: Long,
    val seconds: Double,
)

/** The time a node still takes; not [measured], it is reckoned from [SlotReport.USUAL_PACE]. */
internal data class TimeLeft(
    val seconds: Double,
    val measured: Boolean,
)

/** One content node as its own state port tells it, or [unread]: why that could not be read. */
internal data class SlotNode(
    val name: String,
    val slots: List<Slots> = emptyList(),
    /** The share of the node's memory in use, as Vespa counts it. */
    val memory: Double? = null,
    /** Seen at work. False says little: a job waiting for its own moves to land, or for another's turn, is not listed as running. */
    val compacting: Boolean = false,
    val unread: String? = null,
)

/** What Vespa has to hand back, and whether the application it runs lets it; [allowed] is that application's lowest bloat factor. */
internal class SlotReport(
    val allowed: Double,
    val converged: Boolean,
    val nodes: List<SlotNode>,
) {
    val mayCompact: Boolean get() = allowed < 1.0

    val unread: Boolean get() = nodes.any { it.unread != null }

    /** A node this process alone cannot reach is [unread] too; Vespa's own word tells the two apart. */
    val down: Boolean get() = unread && !converged

    /** Who is [unread]. */
    val away: String get() = nodes.filter { it.unread != null }.joinToString { it.name } + " could not be read, or is still loading"

    val compacting: Boolean get() = nodes.any { it.compacting }

    private val back: String get() = "$away: bring it back, then ask again. For good without it, deploy the package without that node"

    /** Whether a node still has more free slots than the active factor allows, so Vespa has yet to finish, or to start. */
    private val overAllowed: Boolean get() = nodes.any { over(it).isNotEmpty() }

    /** Whether [next] turns on how fast the slots are vacated, which takes a second read. */
    fun needsPace(held: Boolean?): Boolean = held == true && mayCompact && converged && !unread && overAllowed

    private fun over(node: SlotNode): List<Slots> = node.slots.filter { it.free > 0 && it.bloat >= allowed }

    /** This report, read at [atMillis], with each [Slots.pace]: [earlier] was read [seconds] before it, and [starts] are its [CompactionStarts]. */
    fun since(
        earlier: SlotReport,
        seconds: Double,
        starts: Map<String, SlotStart>,
        atMillis: Long,
    ): SlotReport {
        val before = earlier.nodes.flatMap { node -> node.slots.map { CompactionStarts.key(node.name, it.type) to it.highest } }.toMap()

        fun paced(
            node: SlotNode,
            s: Slots,
        ): Slots {
            val key = CompactionStarts.key(node.name, s.type)
            val was = before[key] ?: return s
            val start = starts[key] ?: return s
            return s.copy(pace = Pace((was - s.highest).coerceAtLeast(0) / seconds, (start.highest - s.highest).coerceAtLeast(0), (atMillis - start.atMillis) / 1e3))
        }
        return SlotReport(allowed, converged, nodes.map { node -> node.copy(slots = node.slots.map { paced(node, it) }) })
    }

    /** What compacting every free slot would take, for whoever is about to hold writes that long; null with none to speak of. */
    fun outlook(): String? {
        val node = nodes.maxByOrNull { it.free } ?: return null
        val seconds = node.free / USUAL_PACE
        return if (seconds < 60) null else "Compacting takes ${minutes(seconds)} on ${node.name}, which has the most free slots, and writes stay held throughout"
    }

    private val SlotNode.free: Long get() = slots.sumOf { it.free }

    /** Why holding now would end badly, or null: a node missing, or one with too little memory to compact in. */
    fun notReady(memoryLine: Double): String? {
        val full = nodes.filter { it.unread == null && (it.memory ?: 1.0) >= memoryLine }
        return when {
            unread -> "$away, and a hold needs every node"
            full.isNotEmpty() -> "${full.joinToString { it.name }} at or over ${(memoryLine * 100).toInt()}% of memory, or not saying, and compacting takes more until it is flushed. Restart it first (docs/operations.md)"
            else -> null
        }
    }

    fun lines(): List<String> =
        buildList {
            add("package: allowedlidbloatfactor ${allowed.short()}, so Vespa ${if (mayCompact) "MAY COMPACT" else "does not compact"}" + if (converged) "" else "; not every service runs it yet")
            for (node in nodes) add("node ${node.name}: " + (node.unread?.let { "NOT READ ($it)" } ?: node.words()))
        }

    /** What to do now, in one line an agent can act on; [held] is null when that could not be read. */
    fun next(held: Boolean?): String =
        when {
            held == null && down -> back
            held == null -> "the hold could not be read, so nothing here is safe to decide; ask again"
            !held && mayCompact -> "UNSAFE: Vespa may compact and nothing is held. Run hold now, or deploy the package with allowedlidbloatfactor 1.0"
            !held -> "nothing is running. To compact, run hold first"
            down -> back
            !converged -> "wait: a deploy is still reaching the services"
            compacting || (overAllowed && mayCompact && !unread) -> "wait: ${progress()}"
            !mayCompact -> "to compact, deploy the package with a lower allowedlidbloatfactor. If it is done, or to give up, run release"
            unread -> "$away from here, though Vespa has it: look for lidspace.compaction.complete in its vespa.log before deploying allowedlidbloatfactor 1.0"
            else -> "done: deploy the package with allowedlidbloatfactor 1.0, then run release"
        }

    /** Null for a node with nothing left to vacate, or that has vacated nothing yet: then there is no telling. */
    private fun left(node: SlotNode): TimeLeft? {
        val slots = over(node)
        val paces = slots.mapNotNull { it.pace }
        // A node's jobs take turns, so its types share one pace, since the first of them began.
        val vacated = paces.sumOf { it.vacated }
        if (vacated == 0L) return null
        val seconds = paces.filter { it.vacated > 0 }.maxOf { it.seconds }
        val measured = seconds >= SETTLED_SECONDS
        return TimeLeft(slots.sumOf { it.free - it.vacated } / if (measured) vacated / seconds else USUAL_PACE, measured)
    }

    private fun progress(): String {
        val busy = nodes.filter { node -> over(node).any { it.pace != null } }
        val left = busy.mapNotNull { node -> left(node)?.let { node.name to it } }
        val last = left.maxByOrNull { it.second.seconds }
        val still = busy.filter { node -> over(node).sumOf { it.pace?.now ?: 0.0 } == 0.0 }.map { it.name }
        return buildList {
            when {
                last != null -> add("Vespa is compacting, ${if (left.size < busy.size) "at least " else ""}${last.second.words("to go")}, for ${last.first}")
                compacting -> add("Vespa is compacting")
                still.isEmpty() -> add("Vespa starts within 10 s on every node over the factor")
            }
            if (still.isNotEmpty()) add("no slot was vacated just now on ${still.joinToString()}. Vespa takes 10 s to start and pauses between passes; if status says this of the same node for ten minutes, that node is short of memory or disk: deploy allowedlidbloatfactor 1.0 and run release")
        }.joinToString("; ")
    }

    private fun TimeLeft.words(ending: String) = "${minutes(seconds)} $ending" + if (measured) "" else " at the usual pace (it has just begun, ask again in a few minutes)"

    private fun minutes(seconds: Double) = if (seconds < 60) "under a minute" else "about ${ceil(seconds / 60).toLong()} min"

    private fun SlotNode.words(): String =
        buildList {
            for (s in slots) {
                add("${s.type} ${s.used} of ${s.limit - 1} slots used, ${(s.bloat * 100).short()}% free")
                if (mayCompact && s in over(this@words)) add("${s.vacated} of its ${s.free} free slots vacated, highest used ${s.highest}" + s.pace?.let { ", falling ${it.now.toLong()} a second" }.orEmpty())
            }
            left(this@words)?.let { add(it.words("left")) }
            memory?.let { add("memory ${(it * 100).short()}%") }
            if (compacting) add("COMPACTING")
        }.joinToString("; ")

    private fun Double.short(): String = String.format(Locale.ROOT, "%.2f", this).trimEnd('0').trimEnd('.')

    companion object {
        /** Slots a second a node's highest used one comes down by, with others compacting beside it. */
        const val USUAL_PACE = 6_500.0

        /** Before this, a node's own average says less than [USUAL_PACE]. */
        const val SETTLED_SECONDS = 60.0
    }
}

/**
 * Reads a [SlotReport] off the config server at [configUrl] and each content node's state port, which it names.
 * Nothing the query container serves carries the slots.
 */
internal class VespaSlots(
    private val configUrl: String,
    private val get: (String, Duration) -> String = ::httpGet,
) {
    fun read(): SlotReport {
        val app = configUrl.trimEnd('/') + INSTANCE
        val converge = json("$app/serviceconverge", CONFIG_PATIENCE)
        val nodes =
            converge.getValue("services").jsonArray.map { it.jsonObject }.filter { it.text("type") == "searchnode" }.map {
                "${it.text("host")}:${it.text("port")}"
            }
        check(nodes.isNotEmpty()) { "the config server at $configUrl names no content node" }
        return SlotReport(allowedBloat(get("$app/content/services.xml", CONFIG_PATIENCE)), converge["converged"]?.jsonPrimitive?.contentOrNull == "true", nodes.parallelStream().map(::node).toList())
    }

    private fun node(address: String): SlotNode {
        val root = "http://$address$COMPONENT"
        return try {
            val databases = json(root).getValue("documentdb").jsonObject
            // One replaying its log counts its slots up from nothing, none of them free: what a finished compaction looks like.
            val loading = databases.values.map { it.jsonObject["status"]?.jsonObject?.text("state") }.firstOrNull { it != "ONLINE" }
            check(databases.isNotEmpty() && loading == null) { "still loading${loading?.let { ": $it" }.orEmpty()}" }
            val types = databases.keys
            val jobs = types.map { json("$root/documentdb/$it/maintenancecontroller") }
            SlotNode(
                name = address,
                slots = types.sorted().flatMap { type -> SUBDBS.map { slots(root, type, it) } }.filter { it.used + it.free > 0 },
                memory =
                    json("$root/resourceusage")["memory"]
                        ?.jsonObject
                        ?.get("usage")
                        ?.jsonPrimitive
                        ?.doubleOrNull,
                compacting = jobs.any { job -> job.getValue("runningJobs").jsonArray.any { COMPACTION_JOB in it.jsonObject.text("name") } },
            )
        } catch (e: Exception) {
            SlotNode(address, unread = e.message ?: e.toString())
        }
    }

    private fun slots(
        root: String,
        type: String,
        subdb: String,
    ): Slots {
        val store = json("$root/documentdb/$type/subdb/$subdb/documentmetastore")
        return Slots(if (subdb == "ready") type else "$type ($subdb)", store.count("usedLids"), store.count("lidLimit"), store.count("highestUsedLid"))
    }

    private fun json(
        url: String,
        patience: Duration = NODE_PATIENCE,
    ): JsonObject = Json.parseToJsonElement(get(url, patience)).jsonObject

    private fun JsonObject.text(key: String): String = this[key]?.jsonPrimitive?.contentOrNull.orEmpty()

    private fun JsonObject.count(key: String): Long = checkNotNull(this[key]?.jsonPrimitive?.longOrNull) { "no $key" }

    companion object {
        private const val INSTANCE = "/application/v2/tenant/default/application/default/environment/prod/region/default/instance/default"
        private const val COMPONENT = "/state/v1/custom/component"
        private const val COMPACTION_JOB = "lid_space_compaction"

        /** The third, `removed`, holds only the ids Vespa remembers removals by. */
        private val SUBDBS = listOf("ready", "notready")

        /** What Vespa allows a content cluster whose configuration does not say. */
        private const val VESPA_DEFAULT = 0.01

        private val COMMENT = Regex("<!--.*?-->", RegexOption.DOT_MATCHES_ALL)
        private val FACTOR = Regex("<allowedlidbloatfactor>([^<]*)</allowedlidbloatfactor>")
        private val CLUSTER = Regex("<content\\b[^>]*/>|<content[\\s>].*?</content>", RegexOption.DOT_MATCHES_ALL)

        /** The lowest factor any content cluster of [servicesXml] runs with; one that is no number counts as 0. */
        fun allowedBloat(servicesXml: String): Double {
            val xml = COMMENT.replace(servicesXml, "")
            val inherited = lowest(CLUSTER.replace(xml, "")) ?: VESPA_DEFAULT
            return CLUSTER.findAll(xml).map { lowest(it.value) ?: inherited }.minOrNull() ?: inherited
        }

        private fun lowest(xml: String): Double? = FACTOR.findAll(xml).map { it.groupValues[1].trim().toDoubleOrNull() ?: 0.0 }.minOrNull()

        /** The config server asks every service before it answers, and waits 10 s for a host that has just gone. */
        private val CONFIG_PATIENCE = Duration.ofSeconds(30)

        /** A hung node takes the connection and never answers; a live one answers in milliseconds. */
        private val NODE_PATIENCE = Duration.ofSeconds(5)

        private val http: HttpClient by lazy { HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build() }

        private fun httpGet(
            url: String,
            patience: Duration,
        ): String {
            val answer =
                try {
                    http.send(HttpRequest.newBuilder(URI(url)).timeout(patience).build(), HttpResponse.BodyHandlers.ofString())
                } catch (e: IOException) {
                    // A ConnectException names nobody.
                    throw IOException("$url did not answer (${e::class.simpleName})", e)
                }
            check(answer.statusCode() == 200) { "$url answered ${answer.statusCode()}" }
            return answer.body()
        }
    }
}
