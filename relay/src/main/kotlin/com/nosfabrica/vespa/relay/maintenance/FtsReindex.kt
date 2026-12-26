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

import com.nosfabrica.vespa.eventstore.LensedEventStore
import com.nosfabrica.vespa.eventstore.isStoreRefusingWrites
import com.nosfabrica.vespa.relay.util.fmtDuration
import com.nosfabrica.vespa.relay.util.writeDurably
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.store.FtsReindexProgress
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import java.io.File

/**
 * Re-puts every event of [kinds] (null: all) in the background so its fed search fields are re-derived;
 * a column Vespa derives at index time needs a Vespa reindex instead (docs/migrations.md). The cursor
 * saved to [cursorFile] per page records its scope, and a mismatched scope starts over, as does a
 * saved cursor the store refuses ([readFtsPage]).
 */
fun launchFtsReindex(
    scope: CoroutineScope,
    store: LensedEventStore,
    cursorFile: String,
    kinds: List<Int>? = null,
    /** Waited on before each page: a store holding writes takes none. */
    ready: suspend () -> Unit = {},
) {
    scope.launch {
        val startedMs = System.currentTimeMillis()
        val what = if (kinds == null) "the whole corpus" else "${kinds.size} kind(s)"
        println("fts: reindexing $what in the background — search results may be incomplete until it finishes")
        var total = 0L
        var lastLineMs = startedMs
        val saver = FtsCursorSaver(File(cursorFile))
        val saved =
            runCatching {
                File(cursorFile)
                    .takeIf { it.isFile }
                    ?.readText()
                    ?.let(::decodeFtsCursor)
            }.onFailure { e ->
                System.err.println("fts: the saved cursor in $cursorFile is unreadable (${e.message?.take(80)}) — starting over")
            }.getOrNull()
        var cursor: String? = resumableCursor(saved, kinds)
        if (cursor != null) {
            println("fts: resuming from a saved cursor")
        } else if (saved?.cursor != null) {
            println("fts: the saved cursor belongs to ${ftsScopeLabel(saved.kinds)}, not this run's ${ftsScopeLabel(kinds)} — starting over")
        }
        // On a resumed run `total` counts only the remainder, so no denominator is honest.
        val expected =
            if (cursor != null) null else runCatching { store.count(Filter(kinds = kinds)) }.getOrNull()?.toLong()
        // Only the walk's first page reads a cursor this process did not just get from the store.
        var fromSavedFile = cursor != null
        try {
            do {
                val page =
                    readFtsPage(cursor, fromSavedFile, read = { at ->
                        if (kinds == null) store.reindexFullTextSearch(at) else store.reindexFullTextSearch(kinds, at)
                    }, ready = ready)
                fromSavedFile = false
                val progress = page.progress
                cursor = progress.cursor
                saver.save(kinds, cursor)
                total += progress.processedThisBatch
                // On wall time, not pages: a scoped walk is a few dozen sparse pages, each of which
                // may take seconds, so a page count would leave it nearly silent.
                val nowMs = System.currentTimeMillis()
                if (nowMs - lastLineMs >= FTS_PROGRESS_EVERY_MS) {
                    lastLineMs = nowMs
                    val secs = (nowMs - startedMs) / 1000
                    val rate = if (secs > 0) total / secs else 0
                    val pct = expected?.takeIf { it > 0 }?.let { " (${total * 100 / it}%)" } ?: ""
                    val eta =
                        if (expected != null && rate > 0 && expected > total) {
                            ", ETA ~${fmtDuration((expected - total) / rate * 1000)}"
                        } else {
                            ""
                        }
                    println(
                        "fts: reindexed ${total}${expected?.let { "/$it" } ?: ""} event(s)$pct" +
                            " in ${fmtDuration(secs * 1000)}, $rate/s$eta",
                    )
                }
            } while (!progress.done)
            println("fts: reindex complete — $total event(s) in ${fmtDuration(System.currentTimeMillis() - startedMs)}")
            // A leftover cursor would resume a finished walk from its tail on the next boot.
            val _ = runCatching { File(cursorFile).delete() }
        } catch (e: CancellationException) {
            // Shutdown mid-walk: the cursor is saved and the next boot resumes.
            throw e
        } catch (e: Exception) {
            val resume =
                if (cursor != null) {
                    "the cursor is saved, so restarting with REINDEX_FTS_ON_START resumes here"
                } else {
                    "no page completed, so a restart starts from the beginning"
                }
            System.err.println("fts: reindex FAILED after $total event(s): ${e.message} — $resume")
        }
    }
}

/** A page of the walk, and whether reading it started the walk over ([readFtsPage]). */
internal class FtsPage(
    val progress: FtsReindexProgress,
    val restarted: Boolean,
)

/**
 * One page of the walk from [cursor], retried [FTS_PAGE_RETRIES] times before giving up. A store that
 * takes no writes just now has not failed the page: it is asked again until it does.
 *
 * A cursor read back from the cursor file ([fromSavedFile]) that the store REFUSES starts the walk
 * over instead: an [IllegalArgumentException] on that first page means the cursor is not one this
 * deployment can resume, not a page that failed. The store throws it for a cursor Vespa answers
 * 400 to, and, under author sharding (vespa-eventstore `docs/author-shards.md`), for a cursor saved
 * under another shard count or before sharding. Retrying such a cursor fails the same way on every
 * boot, and the reindex never runs again until someone deletes the file. A walk is a re-put of
 * every event, so starting over costs time only.
 */
internal suspend fun readFtsPage(
    cursor: String?,
    fromSavedFile: Boolean,
    read: suspend (String?) -> FtsReindexProgress,
    log: (String) -> Unit = System.err::println,
    pause: suspend (Long) -> Unit = { delay(it) },
    ready: suspend () -> Unit = {},
): FtsPage {
    var at = cursor
    var restarted = false
    var attempt = 0
    var held = false
    while (true) {
        try {
            ready()
            return FtsPage(read(at), restarted)
        } catch (e: CancellationException) {
            // A shutdown mid-page is not a failed page.
            throw e
        } catch (e: Exception) {
            if (fromSavedFile && !restarted && at != null && e is IllegalArgumentException) {
                log("fts: the store refused the saved cursor (${e.message?.take(80)}): it is not one this deployment can resume (a cluster redeployed, an author-shard change) — starting over")
                at = null
                restarted = true
                continue
            }
            if (e.isStoreRefusingWrites()) {
                if (!held) log("fts: the store takes no writes (${e.message?.take(80)}) — the reindex waits here until it does")
                held = true
                pause(FTS_HELD_PAUSE_MS)
                continue
            }
            if (++attempt > FTS_PAGE_RETRIES) throw e
            log("fts: page failed (${e.message?.take(80)}) — retry $attempt/$FTS_PAGE_RETRIES in ${attempt * 5}s")
            pause(attempt * 5_000L)
        }
    }
}

private const val FTS_PAGE_RETRIES = 5
private const val FTS_HELD_PAUSE_MS = 30_000L
private const val FTS_PROGRESS_EVERY_MS = 60_000L

/**
 * Persists the walk's position after each page. A failed save is said on its first occurrence and
 * then once per [everyMillis], since the walk goes on and only a restart would lose the position.
 */
internal class FtsCursorSaver(
    private val file: File,
    private val everyMillis: Long = FTS_PROGRESS_EVERY_MS,
    private val now: () -> Long = System::currentTimeMillis,
    private val log: (String) -> Unit = System.err::println,
) {
    private var failures = 0L
    private var lastSaidAt: Long? = null

    fun save(
        kinds: List<Int>?,
        cursor: String?,
    ) {
        try {
            writeDurably(file, encodeFtsCursor(kinds, cursor))
            if (failures > 0) log("fts: the cursor saves to $file again after $failures failed save(s)")
            failures = 0
            lastSaidAt = null
        } catch (e: Exception) {
            failures++
            val t = now()
            if (lastSaidAt.let { it == null || t - it >= everyMillis }) {
                lastSaidAt = t
                log("fts: could not save the cursor to $file ($failures failed save(s); ${e::class.simpleName}: ${e.message?.take(80)}) — a restart would start this walk over")
            }
        }
    }
}

/** A saved reindex position: the scope it was taken under (null = whole corpus) and the store's cursor. */
internal data class FtsCursor(
    val kinds: List<Int>?,
    val cursor: String?,
)

private const val FTS_SCOPE_PREFIX = "kinds="

/** The cursor file's text: a scope line, then the store's opaque cursor. */
internal fun encodeFtsCursor(
    kinds: List<Int>?,
    cursor: String?,
): String = FTS_SCOPE_PREFIX + (kinds?.joinToString(",") ?: "*") + "\n" + (cursor ?: "")

/**
 * Reads [encodeFtsCursor]'s text. A file with no scope line predates scoping and was written by the
 * whole-corpus walk, so it resumes that walk and nothing else.
 */
internal fun decodeFtsCursor(text: String): FtsCursor {
    val lines = text.trim().lines()
    val first = lines.firstOrNull().orEmpty()
    if (!first.startsWith(FTS_SCOPE_PREFIX)) return FtsCursor(null, text.trim().ifBlank { null })
    val scope = first.removePrefix(FTS_SCOPE_PREFIX).trim()
    val kinds = if (scope == "*") null else scope.split(',').map { it.trim().toInt() }
    return FtsCursor(
        kinds,
        lines
            .drop(1)
            .joinToString("\n")
            .trim()
            .ifBlank { null },
    )
}

/** The saved cursor if it was taken under [kinds]; the store's cursor is only valid for the scope that produced it. */
internal fun resumableCursor(
    saved: FtsCursor?,
    kinds: List<Int>?,
): String? = saved?.takeIf { it.kinds == kinds }?.cursor

private fun ftsScopeLabel(kinds: List<Int>?): String = if (kinds == null) "the whole corpus" else "kinds ${kinds.joinToString(",")}"

/**
 * `REINDEX_FTS_KINDS`: unset or blank is the whole corpus (null). Anything else must be a list of
 * kind numbers, and a value that is not stops the boot: falling back to the whole corpus would turn
 * a typo into a walk of every document, the very cost the scope exists to avoid.
 */
fun parseReindexKinds(raw: String?): List<Int>? {
    val text = raw?.trim()?.takeIf { it.isNotEmpty() } ?: return null
    val tokens = text.split(',', ' ', '\n', '\t').map { it.trim() }.filter { it.isNotEmpty() }
    // Separators alone are not "every kind": the store refuses an empty scope page by page.
    if (tokens.isEmpty()) error("REINDEX_FTS_KINDS='$text' names no kinds. Unset it to reindex the whole corpus.")
    val kinds =
        tokens.map { token ->
            token.toIntOrNull()?.takeIf { it in 0..65535 }
                ?: error("REINDEX_FTS_KINDS='$text': '$token' is not a kind number (0-65535). Unset it to reindex the whole corpus.")
        }
    return kinds.distinct().sorted()
}
