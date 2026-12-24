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

import java.text.Normalizer

/** The stretch of a long text an answer quotes: around the words searched, so the row shows why it matched. */
internal object Excerpts {
    /** The words before the match kept, so it reads as a sentence. */
    private const val LEAD = 60

    /** Text past this is not looked at; a word first found there is quoted from the start instead. */
    private const val SCANNED = 100_000

    /** Occurrences of one word weighed: enough to find where several words meet. */
    private const val PER_WORD = 20
    private const val MAX_WORDS = 10

    /** Words this long also match by their stem, as the store's do ("relays" on "relay"). */
    private const val STEMMED_FROM = 5

    /** The endings a stem loses: "s" or "ed" of a short word, "ing" of a longer one. */
    private const val SHORT_ENDING = 2
    private const val LONG_ENDING = 3
    private const val LONG_FROM = 8

    /**
     * [text] whole when it fits [max] code points; else the window of at most [max], ellipses included, that holds the
     * most distinct [words], the earliest of equals, or the start when none is found.
     */
    fun around(
        text: String,
        words: List<String>,
        max: Int,
    ): String {
        if (text.codePointCount(0, text.length) <= max) return text
        val cps = text.codePoints().toArray()
        val start = bestStart(cps, words, max)
        val end = endOf(cps, start, max)
        return (if (start > 0) "…" else "") + String(cps, start, end - start) + (if (end < cps.size) "…" else "")
    }

    /** Where the window from [start] ends: the text's end when it reaches it, else a place short of [max] for the ellipsis. */
    private fun endOf(
        cps: IntArray,
        start: Int,
        max: Int,
    ): Int {
        val room = max - (if (start > 0) 1 else 0)
        return if (start + room >= cps.size) cps.size else start + room - 1
    }

    private fun bestStart(
        cps: IntArray,
        words: List<String>,
        max: Int,
    ): Int {
        val needles =
            words
                .map(::needle)
                .filter { it.isNotEmpty() }
                .distinctBy { it.toList() }
                .take(MAX_WORDS)
        if (needles.isEmpty()) return 0
        val folded = IntArray(minOf(cps.size, SCANNED)) { fold(cps[it]) }
        val hits = needles.map { occurrences(folded, it) }

        fun held(start: Int): Int {
            val end = endOf(cps, start, max)
            return hits.indices.count { i -> hits[i].any { it >= start && it + needles[i].size <= end } }
        }
        var best = 0
        var most = held(0)
        for (at in hits.flatMap { it.toList() }.sorted()) {
            val start = startFor(cps, at, max)
            val n = held(start)
            if (n > most) {
                best = start
                most = n
            }
        }
        return best
    }

    /** Where a window showing [at] starts: a little before it, at a word, and no later than fills the window. */
    private fun startFor(
        cps: IntArray,
        at: Int,
        max: Int,
    ): Int {
        val early = (at - LEAD).coerceAtLeast(0).coerceAtMost(cps.size - max + 1)
        if (early == 0) return 0
        val space = (early until at).firstOrNull { cps[it] == ' '.code } ?: return early
        return (space + 1).coerceAtMost(cps.size - max + 1)
    }

    /** Where [needle] begins a word, else where its stem does, else where it is found at all (a URL, a script without spaces). */
    private fun occurrences(
        folded: IntArray,
        needle: IntArray,
    ): List<Int> {
        val whole = find(folded, needle, atWords = true)
        if (whole.isNotEmpty()) return whole
        if (needle.size >= STEMMED_FROM) {
            val stem = needle.copyOf(needle.size - (if (needle.size >= LONG_FROM) LONG_ENDING else SHORT_ENDING))
            find(folded, stem, atWords = true).ifEmpty { null }?.let { return it }
        }
        return find(folded, needle, atWords = false)
    }

    /** The first [PER_WORD] places [needle] is at, [atWords] only those that begin a word. */
    private fun find(
        folded: IntArray,
        needle: IntArray,
        atWords: Boolean,
    ): List<Int> {
        val found = ArrayList<Int>()
        val first = needle[0]
        for (at in 0..folded.size - needle.size) {
            if (folded[at] != first) continue
            if (atWords && at > 0 && Character.isLetterOrDigit(folded[at - 1])) continue
            var i = 1
            while (i < needle.size && folded[at + i] == needle[i]) i++
            if (i < needle.size) continue
            found += at
            if (found.size == PER_WORD) break
        }
        return found
    }

    /** [word] as it is looked for: folded, without the quotes and punctuation around it; empty for an exclusion. */
    private fun needle(word: String): IntArray {
        if (word.startsWith("-")) return IntArray(0)
        return word
            .trim { !it.isLetterOrDigit() && !it.isSurrogate() }
            .codePoints()
            .map(::fold)
            .toArray()
    }

    /**
     * Lower case, without its accent: one code point for one, so a position in the folded text is one in the text. Only
     * alphabets have accents to lose: past them a character's first part stands for others too (a Hangul syllable's).
     */
    private fun fold(cp: Int): Int = if (cp < FOLDED.size) FOLDED[cp] else Character.toLowerCase(cp)

    private const val ALPHABETS_END = 0x3000
    private val FOLDED =
        IntArray(ALPHABETS_END) { cp ->
            val lower = Character.toLowerCase(cp)
            if (lower < 0x80) lower else Normalizer.normalize(String(Character.toChars(lower)), Normalizer.Form.NFD).codePointAt(0)
        }
}
