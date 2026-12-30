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
import kotlinx.serialization.json.JsonObject

/** The answer budget: past it a search shows its first rows, a summary and an export link. */
internal const val ANSWER_CHARS = 60_000

/** The budget of each copy of an answer: a client reading `structuredContent` gets it twice, as data and as text. */
internal fun answerChars(ctx: CallContext): Int = if (ctx.structured) ANSWER_CHARS / 2 else ANSWER_CHARS

/** Rows built for the answer; however short a row is, no more than this many fit [ANSWER_CHARS]. */
private const val ROWS_CONSIDERED = 500

/**
 * The rows an answer may show, built as events arrive: at most [ROWS_CONSIDERED], and only while their text together
 * fits the answer's [budget], so a read of large events keeps none of them past what could be shown. A name, or a list
 * item's fields, only lengthens a row, so rows measured without them are every row that can be shown; [mostThatFit] cuts
 * them to the answer.
 */
internal class HeadRows(
    private val full: Boolean,
    private val budget: Int,
    private val words: List<String>,
) {
    val rows = mutableListOf<JsonObject>()
    val authors = mutableListOf<String>()

    /** For each row a list item whose fields wait for its list's header, else null. */
    val items = mutableListOf<ListItem?>()

    /** A profile among the rows names its own author. */
    val profileNames = HashMap<String, String>()
    private var chars = 0L
    private var closed = false

    /** Whether a [full] row went compact because its signed event would take most of the answer. */
    var compacted = false
        private set

    fun offer(
        event: Event,
        json: String,
    ) {
        if (closed || rows.size >= ROWS_CONSIDERED) return
        val whole = full && json.length <= budget / 2
        compacted = compacted || (full && !whole)
        // The signed event has its tags already.
        val item = if (whole) null else ListItem.of(event)
        val row = EventRows.row(event, json, emptyMap(), whole, words, if (whole || item != null) null else EventFields.of(event))
        chars += row.toString().length + 1 // and its comma
        if (chars > budget) {
            closed = true
            return
        }
        rows += row
        authors += event.pubKey
        items += item
        if (event.kind == 0) EventRows.nameOf(event)?.let { profileNames.putIfAbsent(event.pubKey, it) }
    }
}

/**
 * How many of the rows, of [lengths], fit the answer [render] (shown, rows) makes of [total] events and the first rows.
 * The cut answer is sized saying the widest `shown` it can, so the number it ends up saying never overruns the [budget].
 */
internal fun rowsThatFit(
    total: Int,
    lengths: List<Int>,
    budget: Int = ANSWER_CHARS,
    render: (shown: Int, rows: Int) -> String,
): Int = mostThatFit(lengths, whole = lengths.size == total, emptyWhole = render(total, 0), emptyCut = render(maxOf(total - 1, 0), 0), budget)

/**
 * How many of the rows, of [lengths], fit the answer: [emptyWhole] and [emptyCut] are the answer rendered with no rows
 * when every event is a row ([whole]) and when they are not, so each row only adds its length and a comma. The cut
 * answer carries the summary and link, so it is what applies below all of them.
 */
internal fun mostThatFit(
    lengths: List<Int>,
    whole: Boolean,
    emptyWhole: String,
    emptyCut: String,
    budget: Int = ANSWER_CHARS,
): Int {
    fun size(
        base: String,
        n: Int,
        sum: Long,
    ) = base.length + sum + maxOf(n - 1, 0)
    val total = lengths.sumOf { it.toLong() }
    if (whole && size(emptyWhole, lengths.size, total) <= budget) return lengths.size
    var sum = 0L
    lengths.forEachIndexed { i, len ->
        if (size(emptyCut, i + 1, sum + len) > budget) return i
        sum += len
    }
    return lengths.size.let { if (whole) it - 1 else it }.coerceAtLeast(0)
}
