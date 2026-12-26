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

/** The spellings one tag value is stored under, best first: a tag filter matches exactly, so each has to be asked for. */
internal object Spellings {
    /** Every spelling of [tag] worth asking a tag filter for, best first. */
    fun tagValues(tag: String): List<String> {
        if (tag.isEmpty()) return emptyList()
        val lower = tag.lowercase()
        return listOf(tag, lower, lower.take(1).uppercase() + lower.drop(1), tag.uppercase()).distinct()
    }

    /** Every spelling of one NIP-73 scope worth a tag filter's while, canonical first. */
    fun scopeIds(
        field: String,
        value: String,
    ): List<String> {
        if (value.isEmpty()) return emptyList()
        return when {
            field == "site" -> {
                siteIds(value)
            }

            field == "isbn" -> {
                listOf("isbn:${value.replace("-", "")}", "isbn:$value").distinct()
            }

            field == "geo" || field == "doi" -> {
                listOf("$field:${value.lowercase()}", "$field:$value").distinct()
            }

            field == "isan" -> {
                val parts = value.split("-")
                val root = if (parts.size == 8) parts.take(5).joinToString("-") else value
                listOf("isan:${root.uppercase()}", "isan:$root", "isan:${value.uppercase()}", "isan:$value").distinct()
            }

            field == "podcast:publisher" && !value.startsWith("guid:", ignoreCase = true) -> {
                listOf(
                    "podcast:publisher:guid:$value",
                    "podcast:publisher:guid:${value.lowercase()}",
                    "podcast:publisher:$value",
                    "podcast:publisher:${value.lowercase()}",
                ).distinct()
            }

            else -> {
                listOf("$field:$value", "$field:${value.lowercase()}").distinct()
            }
        }
    }

    /** The NIP-73 web ids a `site:` value may be written as, canonical first. */
    private fun siteIds(value: String): List<String> {
        val bare = value.replace(FRAGMENT, "")
        if (bare.isEmpty()) return emptyList()
        val typed = if (HAS_SCHEME.containsMatchIn(bare)) listOf(bare) else listOf("https://$bare", "http://$bare")
        val cased =
            typed.flatMap { u ->
                val m = URL_PARTS.matchEntire(u) ?: return@flatMap listOf(u)
                listOf(m.groupValues[1].lowercase() + m.groupValues[2].lowercase() + m.groupValues[3], u)
            }
        return cased.flatMap { u -> listOf(u, if (u.endsWith("/")) u.dropLast(1) else "$u/") }.distinct()
    }

    private val FRAGMENT = Regex("#.*\\z", RegexOption.DOT_MATCHES_ALL)
    private val HAS_SCHEME = Regex("^[a-z][a-z0-9+.-]*://", RegexOption.IGNORE_CASE)
    private val URL_PARTS = Regex("^([a-z][a-z0-9+.-]*://)([^/]*)(.*)\\z", setOf(RegexOption.IGNORE_CASE, RegexOption.DOT_MATCHES_ALL))
}
