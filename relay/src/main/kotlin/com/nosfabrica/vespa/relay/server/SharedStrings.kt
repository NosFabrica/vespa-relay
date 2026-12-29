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
package com.nosfabrica.vespa.relay.server

import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter

/**
 * This filter with its tag NAMES shared across every open subscription. The handful of distinct names a REQ
 * repeats ("e", "p", "t", ...) are interned, so one copy serves every filter that names them; the JVM's string
 * table is weak, so a name leaves it with the last filter that holds it.
 *
 * Ids, authors and tag VALUES are deliberately left as the parser made them. They are the high-cardinality,
 * client-controlled fields: interning unique 64-char hex saves no heap (the open subscription references each
 * one regardless of the table) and floods the JVM's global, lock-guarded string table, which an abusive
 * connection could drive on its own.
 */
internal fun Filter.sharingStrings(): Filter =
    copy(
        tags = tags?.internNames(),
        tagsAll = tagsAll?.internNames(),
    )

private fun Map<String, List<String>>.internNames(): Map<String, List<String>> = mapKeys { (name, _) -> name.intern() }
