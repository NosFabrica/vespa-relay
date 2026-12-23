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
package com.nosfabrica.vespa.relay.blocked

import com.vitorpamplona.quartz.nip01Core.core.HexKey
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.store.IdAndTime
import com.vitorpamplona.quartz.utils.Hex
import java.io.File
import java.io.IOException
import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.nio.file.DirectoryIteratorException
import java.nio.file.Files
import java.nio.file.NoSuchFileException
import java.nio.file.StandardCopyOption
import java.nio.file.StandardOpenOption.CREATE
import java.nio.file.StandardOpenOption.READ
import java.nio.file.StandardOpenOption.WRITE
import java.util.concurrent.ConcurrentHashMap

/** One event of a blocked author, as remembered after it is gone. */
class BlockedId(
    val id: HexKey,
    val createdAt: Long,
    val kind: Int,
)

/**
 * The blocked authors and the ids of their events, in a directory the relay and the sync share: the
 * relay blocks an author and records what it erases, the sync counts those ids as held when it
 * reconciles, so no peer's copy is ever needed again. An author is blocked while its directory exists.
 * One append-only file per author, day of `created_at` and [writer], so each file has one writer.
 */
class BlockedLedger(
    private val root: File,
    /** This process's name on the files it appends to. */
    private val writer: String,
    private val refreshMs: Long = REFRESH_MS,
    private val nowMs: () -> Long = System::currentTimeMillis,
    /** Ids whose prefixes stay in memory for [recordIfNew], at most 32 bytes each. */
    private val maxCachedIds: Long = MAX_CACHED_IDS,
) {
    @Volatile private var authors: Set<HexKey> = emptySet()

    @Volatile private var refreshAtMs = Long.MIN_VALUE

    /** What each file held by kind at a given length; an append changes the length. */
    private val tallies = ConcurrentHashMap<File, Tally>()

    private class Tally(
        val bytes: Long,
        val byKind: Map<Int, Int>,
    )

    /** Recently used days of ids, for [recordIfNew]; guarded by this. */
    private val days = LinkedHashMap<Pair<HexKey, Long>, IdPrefixes>(16, 0.75f, true)

    /** The ids in [days]; guarded by this. */
    internal var cachedIds = 0L
        private set

    private var listingFailed = false

    /** The authors blocked now, at most [refreshMs] behind the other process. */
    fun blocked(): Set<HexKey> {
        if (nowMs() >= refreshAtMs) refresh()
        return authors
    }

    @Synchronized
    private fun refresh() {
        refreshAtMs = nowMs() + refreshMs
        val listed =
            try {
                list(root).map { it.name }.filter(Hex::isHex64).toSet()
            } catch (e: IOException) {
                // The last answer stands: read as nobody blocked, it would have every erased event fetched again.
                if (!listingFailed) System.err.println("blocked ids: cannot list $root (${e::class.simpleName}: ${e.message}); keeping the ${authors.size} author(s) known")
                listingFailed = true
                return
            }
        listingFailed = false
        if (listed != authors) {
            days.clear()
            cachedIds = 0
            tallies.keys.removeIf { it.parentFile.name !in listed }
            authors = listed
        }
    }

    /** The relay's mark that this directory is the one it blocks in, for [relayWritesHere]. */
    fun markRelay() {
        Files.createDirectories(root.toPath())
        Files.write(File(root, RELAY_MARK).toPath(), ByteArray(0))
    }

    /** False while no relay has marked this directory: its bans are kept elsewhere, or nowhere. */
    fun relayWritesHere(): Boolean = File(root, RELAY_MARK).exists()

    fun block(author: HexKey) {
        Files.createDirectories(File(root, checked(author)).toPath())
        refresh()
    }

    /** Forgets [author] and every id remembered of it, so the mirror fetches its events again. */
    fun unblock(author: HexKey) {
        val dir = File(root, checked(author))
        if (dir.exists()) {
            // Renamed first: the other process must never see an author half forgotten, nor append into it.
            val leaving = File(root, ".unblocked-$author-${System.nanoTime()}")
            Files.move(dir.toPath(), leaving.toPath(), StandardCopyOption.ATOMIC_MOVE)
        }
        // Whatever a crash left of an earlier one goes too.
        root.listFiles { f -> f.name.startsWith(".unblocked-") }.orEmpty().forEach { it.deleteRecursively() }
        refresh()
    }

    /** Appends [ids] to [author]'s ledger; throws when they could not be written, or the author is no longer blocked. */
    @Synchronized
    fun record(
        author: HexKey,
        ids: Collection<BlockedId>,
    ) {
        val dir = File(root, checked(author))
        for ((day, events) in ids.filter { keeps(it.createdAt) }.groupBy { dayOf(it.createdAt) }) append(File(dir, "$day.$writer"), events)
    }

    /**
     * Whether [id] is remembered of [author], asking [genuine] and recording it when it is not: a
     * forged event must not get another author's id into the ledger.
     */
    @Synchronized
    fun recordIfNew(
        author: HexKey,
        id: BlockedId,
        genuine: () -> Boolean,
    ): Boolean {
        if (!keeps(id.createdAt)) return false
        val held = cachedDay(author, dayOf(id.createdAt))
        val prefix = Hex.toLong64(id.id)
        if (prefix in held) return true
        if (!genuine()) return false
        try {
            record(author, listOf(id))
        } catch (_: NoSuchFileException) {
            // Unblocked since the last refresh.
            return false
        }
        held.add(prefix)
        cachedIds++
        return true
    }

    /**
     * No walk asks for the future, and each day of it would be a file of its own: an author chooses
     * its stamps, so without this one it could have its own ban fill the volume with files.
     */
    private fun keeps(createdAt: Long): Boolean = createdAt in 0..nowMs() / 1000 + DAY_SECONDS

    /** At least how many remembered events [filter] matches; an id recorded twice counts twice. */
    fun count(filter: Filter): Int {
        var count = 0L
        forEachDay(filter) { file, whole ->
            if (whole) {
                val byKind = tally(file)
                count += filter.kinds?.distinct()?.sumOf { byKind[it] ?: 0 } ?: byKind.values.sum()
            } else {
                read(file) { createdAt, kind, _, _ -> if (matches(filter, createdAt, kind)) count++ }
            }
        }
        return count.coerceAtMost(Int.MAX_VALUE.toLong()).toInt()
    }

    /** The remembered events [filter] matches; an id recorded twice comes twice. */
    fun entries(filter: Filter): List<IdAndTime> {
        val out = ArrayList<IdAndTime>()
        forEachDay(filter) { file, _ ->
            read(file) { createdAt, kind, bytes, at ->
                if (matches(filter, createdAt, kind)) out += IdAndTime(createdAt, Hex.encode(bytes, at, at + ID_BYTES))
            }
        }
        return out
    }

    /** Every day file [filter] can match, and whether the window takes the day whole. */
    private inline fun forEachDay(
        filter: Filter,
        onDay: (File, Boolean) -> Unit,
    ) {
        if (!answers(filter)) return
        val since = filter.since ?: Long.MIN_VALUE
        val until = filter.until ?: Long.MAX_VALUE
        for (author in filter.authors?.toSet()?.intersect(blocked()) ?: blocked()) {
            for (file in list(File(root, author))) {
                val day = file.name.substringBefore('.').toLongOrNull() ?: continue
                if (day < dayOf(since) || day > dayOf(until)) continue
                onDay(file, day > dayOf(since) && day < dayOf(until))
            }
        }
    }

    private fun matches(
        filter: Filter,
        createdAt: Long,
        kind: Int,
    ): Boolean = (filter.since?.let { createdAt >= it } ?: true) && (filter.until?.let { createdAt <= it } ?: true) && (filter.kinds?.contains(kind) ?: true)

    private fun tally(file: File): Map<Int, Int> {
        val bytes = file.length()
        tallies[file]?.takeIf { it.bytes == bytes }?.let { return it.byKind }
        val byKind = HashMap<Int, Int>()
        read(file) { _, kind, _, _ -> byKind.merge(kind, 1, Int::plus) }
        // The length from before the read: an append during it only costs another read.
        tallies[file] = Tally(bytes, byKind)
        return byKind
    }

    /** The ids of one day, evicting the longest unused days to make room for it. */
    private fun cachedDay(
        author: HexKey,
        day: Long,
    ): IdPrefixes {
        days[author to day]?.let { return it }
        val loaded = loadDay(author, day)
        val oldest = days.values.iterator()
        while (cachedIds + loaded.size > maxCachedIds && oldest.hasNext()) {
            cachedIds -= oldest.next().size
            oldest.remove()
        }
        days[author to day] = loaded
        cachedIds += loaded.size
        return loaded
    }

    private fun loadDay(
        author: HexKey,
        day: Long,
    ): IdPrefixes {
        val ids = IdPrefixes()
        for (file in list(File(root, author)).filter { it.name.startsWith("$day.") }) {
            read(file) { _, _, bytes, at -> ids.add(ByteBuffer.wrap(bytes, at, Long.SIZE_BYTES).long) }
        }
        return ids
    }

    /** What [dir] holds, nothing when it does not exist; throws where `File.list` would answer null. */
    private fun list(dir: File): List<File> =
        try {
            Files.newDirectoryStream(dir.toPath()).use { entries -> entries.map { it.toFile() } }
        } catch (_: NoSuchFileException) {
            emptyList()
        } catch (e: DirectoryIteratorException) {
            throw e.cause!!
        }

    private inline fun read(
        file: File,
        onEntry: (createdAt: Long, kind: Int, bytes: ByteArray, idAt: Int) -> Unit,
    ) {
        val bytes =
            try {
                Files.readAllBytes(file.toPath())
            } catch (_: NoSuchFileException) {
                // Unblocked meanwhile.
                return
            }
        val entries = ByteBuffer.wrap(bytes)
        // A torn last entry is one being written, or cut by a crash.
        for (at in 0..bytes.size - ENTRY_BYTES step ENTRY_BYTES) {
            onEntry(entries.getLong(at), entries.getInt(at + Long.SIZE_BYTES), bytes, at + ID_OFFSET)
        }
    }

    private fun append(
        file: File,
        events: List<BlockedId>,
    ) {
        val entries = ByteBuffer.allocate(events.size * ENTRY_BYTES)
        for (e in events) entries.putLong(e.createdAt).putInt(e.kind).put(Hex.decode(e.id).also { if (it.size != ID_BYTES) throw IOException("'${e.id}' is not an event id") })
        entries.flip()
        FileChannel.open(file.toPath(), CREATE, READ, WRITE).use { channel ->
            // Over a torn entry a crash left, or everything after it would be misread.
            var at = channel.size() / ENTRY_BYTES * ENTRY_BYTES
            while (entries.hasRemaining()) at += channel.write(entries, at)
        }
    }

    companion object {
        /** `created_at`, kind, id. */
        private const val ID_OFFSET = Long.SIZE_BYTES + Int.SIZE_BYTES
        private const val ID_BYTES = 32
        private const val ENTRY_BYTES = ID_OFFSET + ID_BYTES

        private const val DAY_SECONDS = 86_400L

        private const val RELAY_MARK = ".relay"

        /** How far behind the other process's blocks and unblocks this one may be. */
        const val REFRESH_MS = 5_000L

        private const val MAX_CACHED_IDS = 4_000_000L

        private fun dayOf(createdAt: Long): Long = Math.floorDiv(createdAt, DAY_SECONDS)

        /** A name that reaches the file system. */
        private fun checked(author: HexKey): HexKey = author.also { require(Hex.isHex64(it)) { "'$it' is not a hex pubkey" } }

        /**
         * Whether the ledger can tell what [filter] matches: it keeps no tags, no text and no trust,
         * so a filter that asks for one is answered with nothing rather than with too much.
         */
        fun answers(filter: Filter): Boolean =
            filter.ids == null &&
                filter.tags.isNullOrEmpty() &&
                filter.tagsAll.isNullOrEmpty() &&
                filter.limit == null &&
                filter.search.let { it.isNullOrBlank() || it.trim() == "include:spam" }

        /** The ledger at `BLOCKED_IDS_DIR`, or null when unset: nothing is remembered. */
        fun fromEnv(
            env: Map<String, String>,
            writer: String,
        ): BlockedLedger? = env["BLOCKED_IDS_DIR"]?.trim()?.takeIf { it.isNotEmpty() }?.let { BlockedLedger(File(it), writer) }
    }
}
