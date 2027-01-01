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

import com.nosfabrica.vespa.relay.util.syncDirectory
import com.nosfabrica.vespa.relay.util.writeDurably
import com.vitorpamplona.quartz.nip01Core.core.HexKey
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.store.IdAndTime
import com.vitorpamplona.quartz.utils.Hex
import java.io.DataInputStream
import java.io.DataOutputStream
import java.io.EOFException
import java.io.File
import java.io.IOException
import java.io.InputStream
import java.io.OutputStream
import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.nio.file.DirectoryIteratorException
import java.nio.file.Files
import java.nio.file.NoSuchFileException
import java.nio.file.StandardCopyOption
import java.nio.file.StandardOpenOption.CREATE
import java.nio.file.StandardOpenOption.READ
import java.nio.file.StandardOpenOption.SYNC
import java.nio.file.StandardOpenOption.TRUNCATE_EXISTING
import java.nio.file.StandardOpenOption.WRITE
import java.security.SecureRandom
import java.util.concurrent.ConcurrentHashMap

/** One event of a blocked author, as remembered after it is gone. */
class BlockedId(
    val id: HexKey,
    val createdAt: Long,
    val kind: Int,
)

/**
 * The blocked authors and the ids of their events, in a directory the relay and the sync share, or
 * that the sync keeps a [copy] of: the relay blocks an author and records what it erases, the sync
 * counts those ids as held when it reconciles, so no peer's copy is ever needed again. An author is
 * blocked while its directory exists. One append-only file per author, day of `created_at` and
 * [writer], so each file has one writer, and its length says how much of it a copy has.
 */
class BlockedLedger(
    private val root: File,
    /** This process's name on the files it appends to. */
    private val writer: String,
    private val refreshMs: Long = REFRESH_MS,
    private val nowMs: () -> Long = System::currentTimeMillis,
    /** Ids whose prefixes stay in memory for [recordIfNew], at most 32 bytes each. */
    private val maxCachedIds: Long = MAX_CACHED_IDS,
    /** Set where this directory is the sync's own copy of the relay's; null where it is the relay's. */
    private val copy: LedgerCopy? = null,
    /** Puts a file's appended bytes on the device. */
    private val sync: (FileChannel) -> Unit = { it.force(false) },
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

    /** The relay's mark that this directory is the one it blocks in, for [relayWritesHere]; it holds the ledger's own id. */
    fun markRelay() {
        Files.createDirectories(root.toPath())
        idIn(File(root, RELAY_MARK)) ?: writeDurably(File(root, RELAY_MARK), newId())
    }

    /** False while no relay has marked this directory: its bans are kept elsewhere, or nowhere. */
    fun relayWritesHere(): Boolean = File(root, RELAY_MARK).exists()

    /** Why this ledger may not be the relay's bans as they stand; null while it is. */
    fun trouble(): String? =
        when {
            copy != null -> copy.trouble
            relayWritesHere() -> null
            else -> "BLOCKED_IDS_DIR holds no mark of the relay: it must be the relay's own directory, or its bans are not seen here"
        }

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

    /**
     * Appends [ids] to [author]'s ledger, on the device before this returns, since the caller erases the events next.
     * Throws when they could not be written, or the author is no longer blocked.
     */
    @Synchronized
    fun record(
        author: HexKey,
        ids: Collection<BlockedId>,
    ) {
        val dir = File(root, checked(author))
        for ((day, events) in ids.filter { keeps(it.createdAt) }.groupBy { dayOf(it.createdAt) }) append(File(dir, "$day.$writer"), events, durably = true)
        syncDirectory(dir)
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
            // Not synced: an id lost here is one more download, and this runs per event on the ingest path.
            append(File(File(root, checked(author)), "${dayOf(id.createdAt)}.$writer"), listOf(id), durably = false)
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

    /**
     * The remembered events [filter] matches among [ids], each once. Only these are built, so this holds what
     * [ids] does, where [entries] holds the window: tens of millions for one busy spammer.
     */
    fun among(
        filter: Filter,
        ids: Collection<HexKey>,
    ): List<IdAndTime> {
        if (ids.isEmpty()) return emptyList()
        val asked = ids.toHashSet()
        val prefixes = IdPrefixes()
        for (id in asked) prefixes.add(Hex.toLong64(id))
        val found = HashMap<HexKey, IdAndTime>()
        forEachDay(filter) { file, _ ->
            read(file) { createdAt, kind, bytes, at ->
                // The prefix first: nearly every entry ends there, before its kind is looked up or its id encoded.
                if (prefixAt(bytes, at) in prefixes && matches(filter, createdAt, kind)) {
                    val id = Hex.encode(bytes, at, at + ID_BYTES)
                    if (id in asked) found[id] = IdAndTime(createdAt, id)
                }
            }
        }
        return found.values.toList()
    }

    /** Every day file [filter] can match, and whether the window takes the day whole. */
    private inline fun forEachDay(
        filter: Filter,
        onDay: (File, Boolean) -> Unit,
    ) {
        if (!answers(filter)) return
        // Never answered short: an id left out here is an event downloaded again.
        if (copy?.whole == false) throw IOException("the relay's ban ledger is not copied yet")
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

    /**
     * What the relay blocks and how much it holds of each author, for a sync that keeps a [copy].
     * Throws where the directory cannot be read: an author left out reads as unblocked.
     */
    fun manifest(): LedgerManifest {
        val ledger = idIn(File(root, RELAY_MARK)) ?: throw IOException("$root carries no mark of the relay")
        return LedgerManifest(
            ledger,
            list(root).map { it.name }.filter(Hex::isHex64).mapNotNull { author ->
                try {
                    BlockedAuthor(author, banOf(author), daysOf(author, writer).values.sum())
                } catch (_: NoSuchFileException) {
                    // Unblocked since the listing; a file missing from an author still there is not that.
                    if (File(root, author).exists()) throw IOException("$author changed while it was read")
                    null
                }
            },
        )
    }

    /** Whether [ban] is the block [author] is under now. */
    fun isUnder(
        author: HexKey,
        ban: String,
    ): Boolean = idIn(File(File(root, checked(author)), BAN_MARK)) == ban

    /** The id of [author]'s present block, made on the first ask: an unblock deletes it, so a later block has another. */
    @Synchronized
    private fun banOf(author: HexKey): String {
        val mark = File(File(root, author), BAN_MARK)
        idIn(mark)?.let { return it }
        // Not writeDurably, which would make an unblocked author's directory again. Synced, since a copy reads a new id as a new ban.
        return newId().also { Files.write(mark.toPath(), it.toByteArray(), CREATE, TRUNCATE_EXISTING, WRITE, SYNC) }
    }

    /**
     * Writes to [out] what this ledger holds of [author] past [held], a copy's bytes by day: for each
     * day that differs its number, the offset, the length and the entries. A day the copy holds more
     * of than this ledger does comes whole, from 0.
     */
    fun send(
        author: HexKey,
        held: Map<Long, Long>,
        out: OutputStream,
    ) {
        val here = daysOf(checked(author), writer)
        val data = DataOutputStream(out.buffered())
        for (day in (here.keys + held.keys).sorted()) {
            val size = here[day] ?: 0L
            val theirs = held[day] ?: 0L
            if (size == theirs) continue
            val from = if (theirs < size) theirs else 0L
            data.writeLong(day)
            data.writeLong(from)
            data.writeLong(size - from)
            if (size > from) {
                Files.newInputStream(File(File(root, author), "$day.$writer").toPath()).use { file ->
                    file.skipNBytes(from)
                    file.copyExactly(size - from) { bytes, n -> data.write(bytes, 0, n) }
                }
            }
        }
        data.flush()
    }

    /**
     * Makes this copy block who [relay] blocks, and returns the authors whose ids it is behind on. An
     * author the relay's ledger no longer names, or names under another ban, was unblocked there and is
     * forgotten here. One that came from another ledger is kept: a relay that lost its directory
     * unblocked nobody, and nothing can rebuild the ids.
     */
    fun adopt(relay: LedgerManifest): List<BlockedAuthor> {
        if (relayWritesHere()) throw IOException("$root is the relay's own directory, and a copy needs one of its own")
        val named = relay.authors.associateBy { it.author }
        val here = list(root).map { it.name }.filter(Hex::isHex64).associateWithTo(HashMap(), ::originOf)
        for ((author, origin) in here.toMap()) {
            val lifted = if (origin == null) author !in named else origin.ledger == relay.ledger && named[author]?.ban != origin.ban
            if (!lifted) continue
            unblock(author)
            here.remove(author)
        }
        // Only what changed touches the disk, and the listing is read again once: this runs on every poll.
        val changed = relay.authors.filter { here[it.author] != Origin(relay.ledger, it.ban) }
        for (blocked in changed) {
            val dir = File(root, checked(blocked.author))
            Files.createDirectories(dir.toPath())
            writeDurably(File(dir, BAN_MARK), "${relay.ledger} ${blocked.ban}")
        }
        if (changed.isNotEmpty()) refresh()
        return relay.authors.filter { held(it).values.sum() != it.bytes }
    }

    /** The authors this copy blocks that [relay] does not: kept from a ledger the relay no longer has. */
    fun keptBeyond(relay: LedgerManifest): Set<HexKey> = blocked() - relay.authors.mapTo(HashSet()) { it.author }

    /** The bytes this copy has of [blocked], by day, as [send] takes them. */
    fun held(blocked: BlockedAuthor): Map<Long, Long> = daysOf(checked(blocked.author), blocked.ban)

    /** Appends what [send] wrote; an answer cut short keeps what came, and the next one goes on from there. */
    fun receive(
        blocked: BlockedAuthor,
        input: InputStream,
    ) {
        val data = DataInputStream(input)
        while (true) {
            val day = data.readLongOrNull() ?: return
            val from = data.readLong()
            val length = data.readLong()
            if (day < 0 || from < 0 || length < 0 || from % ENTRY_BYTES != 0L || length % ENTRY_BYTES != 0L) throw IOException("not a ban ledger's answer")
            val file = File(File(root, checked(blocked.author)), "$day.${blocked.ban}")
            val size = if (file.exists()) whole(Files.size(file.toPath())) else 0L
            if (from != size) {
                if (from != 0L) throw IOException("asked for day $day from $size and was sent it from $from")
                // The relay lost the end of this day. Kept under another name, still read: those ids were erased.
                Files.move(file.toPath(), File(file.parentFile, "${file.name}-${System.nanoTime()}").toPath())
                tallies.remove(file)
            }
            if (length == 0L) continue
            try {
                FileChannel.open(file.toPath(), CREATE, WRITE).use { channel ->
                    var at = from
                    data.copyExactly(length) { bytes, n ->
                        val chunk = ByteBuffer.wrap(bytes, 0, n)
                        while (chunk.hasRemaining()) at += channel.write(chunk, at)
                    }
                }
            } finally {
                // Cut short too: what came is on disk, and the ids cached for the day lack it.
                forgetCached(blocked.author, day)
            }
        }
    }

    @Synchronized
    private fun forgetCached(
        author: HexKey,
        day: Long,
    ) {
        days.remove(author to day)?.let { cachedIds -= it.size }
    }

    private data class Origin(
        val ledger: String,
        val ban: String,
    )

    /** The ledger and ban this copy has [author] from; null where a crash came before it was written. */
    private fun originOf(author: HexKey): Origin? =
        readMark(File(File(root, author), BAN_MARK))
            ?.split(' ')
            ?.takeIf { it.size == 2 && it.all(LedgerManifest::isId) }
            ?.let { (ledger, ban) -> Origin(ledger, ban) }

    private fun idIn(mark: File): String? = readMark(mark)?.takeIf(LedgerManifest::isId)

    private fun readMark(mark: File): String? =
        try {
            Files.readAllBytes(mark.toPath()).decodeToString().trim()
        } catch (_: NoSuchFileException) {
            null
        }

    /** The whole entries of each of [author]'s days under [suffix], in bytes. */
    private fun daysOf(
        author: HexKey,
        suffix: String,
    ): Map<Long, Long> =
        list(File(root, author))
            .mapNotNull { file ->
                val day =
                    file.name
                        .removeSuffix(".$suffix")
                        .takeIf { it != file.name }
                        ?.toLongOrNull() ?: return@mapNotNull null
                day to whole(Files.size(file.toPath()))
            }.toMap()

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
            read(file) { _, _, bytes, at -> ids.add(prefixAt(bytes, at)) }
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

    /** Every entry of [file], a chunk at a time: a spammer's busiest day is hundreds of megabytes. */
    private inline fun read(
        file: File,
        onEntry: (createdAt: Long, kind: Int, bytes: ByteArray, idAt: Int) -> Unit,
    ) {
        val input =
            try {
                Files.newInputStream(file.toPath())
            } catch (_: NoSuchFileException) {
                // Unblocked meanwhile.
                return
            }
        input.use {
            // Most days are small, and there are thousands of them.
            val bytes = ByteArray(file.length().coerceIn(ENTRY_BYTES.toLong(), READ_BYTES.toLong()).toInt() / ENTRY_BYTES * ENTRY_BYTES)
            val entries = ByteBuffer.wrap(bytes)
            while (true) {
                val n = it.readNBytes(bytes, 0, bytes.size)
                // A torn last entry is one being written, or cut by a crash.
                for (at in 0..n - ENTRY_BYTES step ENTRY_BYTES) {
                    onEntry(entries.getLong(at), entries.getInt(at + Long.SIZE_BYTES), bytes, at + ID_OFFSET)
                }
                if (n < bytes.size) return
            }
        }
    }

    private fun append(
        file: File,
        events: List<BlockedId>,
        durably: Boolean,
    ) {
        val entries = ByteBuffer.allocate(events.size * ENTRY_BYTES)
        for (e in events) entries.putLong(e.createdAt).putInt(e.kind).put(Hex.decode(e.id).also { if (it.size != ID_BYTES) throw IOException("'${e.id}' is not an event id") })
        entries.flip()
        FileChannel.open(file.toPath(), CREATE, READ, WRITE).use { channel ->
            // Over a torn entry a crash left, or everything after it would be misread.
            var at = channel.size() / ENTRY_BYTES * ENTRY_BYTES
            while (entries.hasRemaining()) at += channel.write(entries, at)
            if (durably) sync(channel)
        }
    }

    companion object {
        /** `created_at`, kind, id. */
        private const val ID_OFFSET = Long.SIZE_BYTES + Int.SIZE_BYTES
        private const val ID_BYTES = 32
        private const val ENTRY_BYTES = ID_OFFSET + ID_BYTES

        private const val READ_BYTES = 1 shl 18

        private const val DAY_SECONDS = 86_400L

        private const val RELAY_MARK = ".relay"

        /** In an author's directory: the id of its ban, and in a copy the ledger's before it. */
        private const val BAN_MARK = ".ban"

        private const val COPY_BUFFER_BYTES = 1 shl 16

        private val random = SecureRandom()

        private fun newId(): String = Hex.encode(ByteArray(LedgerManifest.ID_BYTES).also(random::nextBytes))

        /** An id's first eight bytes, without a buffer for each of millions. */
        private fun prefixAt(
            bytes: ByteArray,
            at: Int,
        ): Long {
            var prefix = 0L
            for (i in at until at + Long.SIZE_BYTES) prefix = (prefix shl 8) or (bytes[i].toLong() and 0xff)
            return prefix
        }

        /** [bytes] without the torn entry at their end. */
        private fun whole(bytes: Long): Long = bytes / ENTRY_BYTES * ENTRY_BYTES

        private inline fun InputStream.copyExactly(
            length: Long,
            onChunk: (ByteArray, Int) -> Unit,
        ) {
            val buffer = ByteArray(minOf(length, COPY_BUFFER_BYTES.toLong()).toInt())
            var left = length
            while (left > 0) {
                val n = read(buffer, 0, minOf(left, buffer.size.toLong()).toInt())
                if (n < 0) throw EOFException("$left byte(s) short")
                onChunk(buffer, n)
                left -= n
            }
        }

        /** Null at a clean end; an end inside the number throws. */
        private fun DataInputStream.readLongOrNull(): Long? {
            val first = read()
            if (first < 0) return null
            val rest = ByteArray(Long.SIZE_BYTES - 1).also(::readFully)
            return rest.fold(first.toLong()) { value, byte -> (value shl 8) or (byte.toLong() and 0xff) }
        }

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
            copy: LedgerCopy? = null,
        ): BlockedLedger? = env["BLOCKED_IDS_DIR"]?.trim()?.takeIf { it.isNotEmpty() }?.let { BlockedLedger(File(it), writer, copy = copy) }
    }
}
