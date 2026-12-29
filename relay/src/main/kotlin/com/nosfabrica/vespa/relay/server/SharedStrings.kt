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
 * This filter with one copy, across every open subscription, of each id, author, tag name and tag value. The parser
 * makes a new string for each, and an open REQ keeps them until it closes. The JVM's own table is weak, so a string
 * leaves it with the last filter that names it.
 */
internal fun Filter.sharingStrings(): Filter =
    copy(
        ids = ids?.interned(),
        authors = authors?.interned(),
        kinds = kinds,
        tags = tags?.interned(),
        tagsAll = tagsAll?.interned(),
        since = since,
        until = until,
        limit = limit,
        search = search,
    )

private fun List<String>.interned(): List<String> = map(String::intern)

private fun Map<String, List<String>>.interned(): Map<String, List<String>> = entries.associate { (name, values) -> name.intern() to values.interned() }
