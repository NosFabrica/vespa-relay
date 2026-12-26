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
package com.nosfabrica.vespa.relay.arch

import java.io.File
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * The module graph and the package map, pinned. Both erode silently: a dependency added for one
 * call compiles, and a package that starts spanning two modules only shows up when somebody
 * looks for a file and cannot say which module holds it.
 */
class ModuleBoundariesTest {
    /** Scopes that put a module on another's compile classpath. */
    private val compileScopes = setOf("api", "implementation", "compileOnly", "runtimeOnly")

    /** …and the ones that put it on the test classpath only. */
    private val testScopes = setOf("testImplementation", "testCompileOnly", "testRuntimeOnly", "testFixtures", "testFixturesImplementation", "testFixturesApi")

    private fun projectDeps(module: String): List<Pair<String, String>> =
        PROJECT_DEP
            .findAll(Repo.buildFile(module))
            .map { it.groupValues[1] to it.groupValues[2] }
            .toList()

    /** The packages a module declares in its main sources, which is what depending on it can reach. */
    private fun owned(module: String): Set<String> = Repo.packages(module, "main")

    /**
     * The package an import names. Not `substringBeforeLast`: a nested class imports as
     * `pkg.Outer.Inner`, and cutting one segment would call `pkg.Outer` the package and match
     * nothing any module declares.
     */
    private fun packageOf(name: String): String =
        name
            .removeSuffix(".*")
            .split('.')
            .dropLastWhile { it.firstOrNull()?.isUpperCase() == true }
            .joinToString(".")

    /** The packages one source set of a module imports from. */
    private fun importedPackages(
        module: String,
        sourceSet: String,
    ): Set<String> = Repo.imports(module, sourceSet).map(::packageOf).toSet()

    @Test
    fun `a dependency only ever points backwards along the include order`() {
        // settings.gradle.kts includes the modules in layering order, and that order is the rule.
        val rank = Repo.modules.withIndex().associate { (i, m) -> m to i }
        val forwards =
            Repo.modules.flatMap { module ->
                projectDeps(module)
                    .map { (_, target) -> target }
                    .filter { rank.getValue(it) >= rank.getValue(module) }
                    .map { ":$module depends on :$it, which comes later in settings.gradle.kts" }
            }

        assertTrue(forwards.isEmpty(), "the include order is the layering:\n" + forwards.joinToString("\n"))
    }

    @Test
    fun `the processes never depend on each other`() {
        // Each is a process of its own so the mirror, the monitor and the relay restart without the others noticing.
        val processes = Repo.modules.filter { Repo.buildFile(it).contains("\n    application\n") }
        assertEquals(setOf("relay", "sync", "monitor"), processes.toSet(), "a new process module belongs in this rule")
        processes.forEach { module ->
            val named = projectDeps(module).map { it.second }.filter { it in processes }
            assertTrue(named.isEmpty(), ":$module names $named, and a process is not a library")
        }
    }

    @Test
    fun `web depends on no module of ours`() {
        // The seam is /stats.json: engines produce the document, :web renders it. A dependency
        // either way puts Ktor in an engine or the store behind a route.
        assertEquals(emptyList(), projectDeps("web"), ":web renders documents and knows nothing that makes them")
    }

    @Test
    fun `no engine module compiles against Ktor`() {
        val offenders =
            (Repo.modules - "web" - "relay").flatMap { module ->
                Repo
                    .sources(module, "main")
                    .filter { it.readText().contains("\nimport io.ktor.") }
                    .map { "$module: ${it.relativeTo(Repo.dir(module))}" }
            }

        assertTrue(offenders.isEmpty(), "Ktor lives in :web, and in :relay behind it:\n" + offenders.joinToString("\n"))
    }

    @Test
    fun `web never opens the store`() {
        val offenders =
            Repo.SOURCE_SETS.flatMap { set ->
                importedPackages("web", set).filter { it.startsWith(STORE) }
            }

        assertTrue(offenders.isEmpty(), ":web is handed a document and never reads one:\n" + offenders.joinToString("\n"))
    }

    @Test
    fun `common never takes quartz's relay client`() {
        // :common is what the serving relay also reads. Talking to other relays is :peers.
        val offenders =
            Repo.SOURCE_SETS.flatMap { set ->
                importedPackages("common", set).filter { it.startsWith(CLIENT) || it.startsWith(SOCKETS) }
            }

        assertTrue(offenders.isEmpty(), "the relay client belongs to :peers:\n" + offenders.joinToString("\n"))
    }

    /** The modules [module]'s main sources can reach, through every project dependency behind it. */
    private fun reached(module: String): Set<String> {
        val seen = mutableSetOf<String>()

        fun walk(at: String) {
            projectDeps(at).forEach { (scope, target) -> if (scope in compileScopes && seen.add(target)) walk(target) }
        }
        walk(module)
        return seen
    }

    @Test
    fun `the serving relay dials nobody`() {
        // Its publishes take :ingest's path. A route to :peers brings the relay client, Tor and the router's HOCON with it.
        assertEquals(setOf("common", "web", "ingest"), reached("relay"), ":relay's main sources stay clear of :peers")
        val offenders =
            listOf("relay", "ingest").flatMap { module ->
                Repo
                    .imports(module, "main")
                    .filter { name -> OUTBOUND.any(name::startsWith) && name != COVERAGE }
                    .map { ":$module imports $it" }
            }
        assertTrue(offenders.isEmpty(), "talking to other relays is :peers:\n" + offenders.joinToString("\n"))
        val declared = listOf("relay", "ingest").filter { OUTBOUND_LIBRARY.containsMatchIn(Repo.buildFile(it)) }
        assertTrue(declared.isEmpty(), "$declared declare OkHttp or HOCON for their main sources")
    }

    @Test
    fun `main sources reach the store's engine only where they already did`() {
        // The engine is the store's own layer; a consumer that needs one of its names is missing a facade member.
        val found =
            Repo.modules
                .flatMap { module ->
                    Repo.sources(module, "main").flatMap { f -> engineNames(f.readText()).map { fileKey(module, f) to it } }
                }.toSet()
        val grown = found.filter { (file, name) -> name !in ENGINE_ALLOWED[file].orEmpty() }
        val stale = ENGINE_ALLOWED.flatMap { (file, names) -> names.map { file to it } }.filter { it !in found }

        assertTrue(
            grown.isEmpty(),
            "ask vespa-eventstore for a facade member instead of reaching into its engine:\n" + grown.joinToString("\n"),
        )
        assertTrue(stale.isEmpty(), "no longer imported, so take it off ENGINE_ALLOWED:\n" + stale.joinToString("\n"))
    }

    /** Every engine name a source imports, and any line that spells one out inline. */
    private fun engineNames(text: String): List<String> =
        text.lines().mapNotNull { line ->
            val trimmed = line.trim()
            when {
                trimmed.startsWith("import $ENGINE.") -> trimmed.removePrefix("import ").substringBefore(' ')
                trimmed.startsWith("*") || trimmed.startsWith("//") -> null
                "$ENGINE." in trimmed -> "inline: $trimmed"
                else -> null
            }
        }

    /** `module:path` under the package root, the key [ENGINE_ALLOWED] is written in. */
    private fun fileKey(
        module: String,
        file: File,
    ): String = "$module:" + file.relativeTo(File(Repo.dir(module), "src/main/kotlin/com/nosfabrica/vespa/relay")).path

    @Test
    fun `every declared module dependency is used`() {
        // A dependency nothing imports is a false edge on the graph, and it re-exports whatever
        // that module exports: :monitor carried :web, and with it Ktor, on one test's import.
        val unused =
            Repo.modules.flatMap { module ->
                projectDeps(module).mapNotNull { (scope, target) ->
                    // Named, not defaulted: bucketing an unrecognised scope as "test" is how a
                    // `compileOnly(project(…))` used in main got reported as reaching nothing.
                    val sets =
                        when (scope) {
                            in compileScopes -> listOf("main")
                            in testScopes -> listOf("test", "testFixtures", "probe")
                            else -> error("unknown dependency scope `$scope(project(\":$target\"))` in :$module — put it in one of the two buckets")
                        }
                    val reached = sets.flatMap { importedPackages(module, it) }.intersect(owned(target))
                    "$scope(project(\":$target\")) in :$module, imported by nothing in src/${sets.joinToString(" or src/")}".takeIf { reached.isEmpty() }
                }
            }

        assertTrue(unused.isEmpty(), "declare the dependency where it is used:\n" + unused.joinToString("\n"))
    }

    @Test
    fun `a process module exports nothing`() {
        // `api` is for a module something else compiles against; a process is the end of the graph.
        val exporting =
            Repo.modules
                .filter { Repo.buildFile(it).contains("\n    application\n") }
                .filter { API.containsMatchIn(Repo.buildFile(it)) }

        assertTrue(exporting.isEmpty(), "$exporting use `api(` for a dependency nothing can consume")
    }

    @Test
    fun `every package belongs to one module`() {
        val owners = mutableMapOf<String, MutableSet<String>>()
        Repo.modules.forEach { module ->
            Repo.SOURCE_SETS.flatMap { Repo.packages(module, it) }.forEach {
                owners.getOrPut(it) { mutableSetOf() } += module
            }
        }
        val split =
            owners
                .filterValues { it.size > 1 }
                .filterKeys { it != ROOT }
                .map { (pkg, modules) -> "$pkg is declared by ${modules.sorted()}" }

        assertTrue(
            split.isEmpty(),
            "a package spanning modules cannot be navigated to from its name:\n" + split.joinToString("\n"),
        )
    }

    @Test
    fun `the root package holds one entrypoint per process and nothing else`() {
        val stray =
            Repo.modules.flatMap { module ->
                Repo.SOURCE_SETS.flatMap { set ->
                    Repo
                        .sources(module, set)
                        .filter { f -> ROOT_PACKAGE.containsMatchIn(f.readText()) && !f.name.endsWith("Main.kt") }
                        .map { "$module: ${it.relativeTo(Repo.dir(module))}" }
                }
            }

        assertTrue(stray.isEmpty(), "$ROOT is for the entrypoints; everything else names its subsystem:\n" + stray.joinToString("\n"))
    }

    private companion object {
        const val ROOT = "com.nosfabrica.vespa.relay"
        const val STORE = "com.nosfabrica.vespa.eventstore"
        const val ENGINE = "$STORE.engine"
        const val CLIENT = "com.vitorpamplona.quartz.nip01Core.relay.client"
        const val SOCKETS = "com.vitorpamplona.quartz.nip01Core.relay.sockets"

        /** What dialling a relay or reading the router's config takes. */
        val OUTBOUND = listOf(CLIENT, SOCKETS, "okhttp3", "com.typesafe.config")

        /** Coverage arithmetic beside quartz's client, and no part of one: `RefusedIds` takes its floor. */
        const val COVERAGE = "$CLIENT.accessories.SyncCoverage"
        val OUTBOUND_LIBRARY = Regex("""^\s+(api|implementation|compileOnly|runtimeOnly)\(libs\.(okhttp|typesafe\.config)\)""", RegexOption.MULTILINE)
        val ROOT_PACKAGE = Regex("""^package $ROOT$""", RegexOption.MULTILINE)
        val PROJECT_DEP = Regex("""(\w+)\(project\(":([A-Za-z0-9_-]+)"\)\)""")

        /**
         * The engine names main sources import today. It only shrinks: a new one fails the build,
         * and one no longer imported has to be taken off.
         */
        val ENGINE_ALLOWED: Map<String, Set<String>> =
            mapOf(
                "common:pulse/PulseDocument.kt" to
                    setOf("$ENGINE.client.EngineResources", "$ENGINE.metrics.CostLedger", "$ENGINE.metrics.IngestStats"),
                "common:pulse/StoreMetricsLog.kt" to setOf("$ENGINE.metrics.CostLedger", "$ENGINE.metrics.IngestStats"),
                "relay:server/TrustDocument.kt" to setOf("$ENGINE.metrics.DegradedReads"),
                // EngineReads.group's own parameter type: the store's facade names it.
                "relay:maintenance/StatsVespa.kt" to setOf("$ENGINE.query.EventQuery"),
                "ingest:ingest/IngestPipeline.kt" to
                    setOf("$ENGINE.async.QUERY_FANOUT", "$ENGINE.async.mapBounded", "$ENGINE.metrics.IngestStats"),
                "sync:sync/SyncEngine.kt" to setOf("$ENGINE.metrics.IngestStats"),
            )

        /** `api(` at the start of a dependency line, so a comment mentioning it does not count. */
        val API = Regex("""^\s+api\(""", RegexOption.MULTILINE)
    }
}
