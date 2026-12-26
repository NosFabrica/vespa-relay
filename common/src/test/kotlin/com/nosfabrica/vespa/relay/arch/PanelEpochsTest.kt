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

/** The verdict panel draws a record as expired by its own copy of the rules epochs, so a bump the panel missed draws every current verdict as expired. */
class PanelEpochsTest {
    private fun epochs(
        path: String,
        declaration: String,
    ): Map<String, String> =
        Regex("""$declaration (\w+_EPOCH) = "(\d+)"""")
            .findAll(File(Repo.root, path).readText())
            .associate { it.groupValues[1] to it.groupValues[2] }

    @Test
    fun `the panel's epochs are the record's`() {
        val signed = epochs("peers/src/main/kotlin/com/nosfabrica/vespa/relay/peers/RelayVerdictRecord.kt", "const val")

        assertEquals(setOf("FOLD_EPOCH", "CONSISTENCY_EPOCH", "FITNESS_EPOCH"), signed.keys)
        assertEquals(signed, epochs("web/src/main/resources/web/shared/verdicts.js", "export const"))
    }
}
