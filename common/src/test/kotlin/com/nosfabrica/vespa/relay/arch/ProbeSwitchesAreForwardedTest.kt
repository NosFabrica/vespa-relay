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

import kotlin.test.Test
import kotlin.test.assertTrue

/**
 * Every `-D` switch a module's probes read is forwarded by that module's `tasks.probe`: an
 * unforwarded switch reaches the Gradle daemon, not the test JVM, and the probe skips itself.
 */
class ProbeSwitchesAreForwardedTest {
    @Test
    fun `every property a module's probes read is forwarded by that module's probe task`() {
        val missing = mutableListOf<String>()

        for (module in Repo.modules) {
            val read =
                Repo
                    .sources(module, "probe")
                    .flatMap { PROPERTY.findAll(it.readText()).map { m -> m.groupValues[1] } }
                    .toSortedSet()
            if (read.isEmpty()) continue
            val forwarded =
                FORWARDED
                    .findAll(Repo.buildFile(module))
                    .flatMap { NAME.findAll(it.groupValues[1]) }
                    .map { it.groupValues[1] }
                    .toSet()
            read.filterNot { it in forwarded }.forEach {
                missing += ":$module reads -D$it in a probe and never forwards it"
            }
        }

        assertTrue(
            missing.isEmpty(),
            "a probe switch that is not forwarded reaches the Gradle daemon and not the test JVM, " +
                "so the probe skips itself and the build goes green:\n" + missing.joinToString("\n"),
        )
    }

    @Test
    fun `a file named for a probe sits in the probe source set`() {
        // In `test` it runs with every build, skips itself, and adds a case that checked nothing.
        val misplaced =
            Repo.modules.flatMap { module ->
                Repo
                    .sources(module, "test")
                    .filter { PROBE_FILE.containsMatchIn(it.name) }
                    .map { "$module: ${it.name}" }
            }

        assertTrue(misplaced.isEmpty(), "move these to src/probe:\n" + misplaced.joinToString("\n"))
    }

    private companion object {
        val PROBE_FILE = Regex("""(Probe|Bench|IT)\.kt$""")

        /** `System.getProperty("name")`, how every probe reads its switch. */
        val PROPERTY = Regex("""System\.getProperty\("([A-Za-z0-9_]+)"\)""")

        /** The argument list of `forwardProbeSwitches(...)` in a build file, build-logic's one forwarding call. */
        val FORWARDED = Regex("""forwardProbeSwitches\(([^)]*)\)""")
        val NAME = Regex(""""([A-Za-z0-9_]+)"""")
    }
}
