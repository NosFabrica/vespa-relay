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
package com.nosfabrica.vespa.relay.monitor

import com.nosfabrica.vespa.relay.fold.Fingerprint
import com.nosfabrica.vespa.relay.fold.RelayAliases
import com.nosfabrica.vespa.relay.fold.RelayAliases.Learned
import com.nosfabrica.vespa.relay.util.nowSeconds
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import kotlin.random.Random

/**
 * One host's urls and which of them are one relay: finds a yardstick, holds the rest up against it, and
 * has what that proves written. Runs once, on one coroutine; [learned], [undecided] and [cooldown] are its outcome.
 */
internal class HostFold(
    private val label: String,
    /** The standing verdicts, the same for every host of the pass. */
    private val view: RelayAliases,
    private val urls: List<NormalizedRelayUrl>,
    private val dials: HostDials,
    private val writes: FoldWriter,
    /** Fold a group every url answered and none would serve from. */
    private val foldUnreadableGroups: Boolean,
) {
    val name: String = RelayAliases.hostOf(urls.first().url)

    /** Dials the host took. */
    val dialled: Int get() = dials.taken

    /** Why the host ended with nothing written down, if it did. */
    var undecided: Undecided? = null
        private set

    /** True starts the host's cooldown, false lifts it, null leaves it. */
    var cooldown: Boolean? = null
        private set

    /** What the host proved and the store took. */
    var learned = Learned()
        private set

    /** What the search for a yardstick found, and what it learned about the urls it asked. */
    private class Search {
        var found: NormalizedRelayUrl? = null
        var foundPrint: AliasProbe.Leader? = null

        /** Answered, but too thinly to be a yardstick; held for the scheme-twin exit. */
        var thin: NormalizedRelayUrl? = null
        var thinPrint: AliasProbe.Leader? = null

        /** Asked and answered nothing; a url the transport declined was never asked. */
        val exhausted = HashSet<NormalizedRelayUrl>()

        /** Urls the search asked, and the subset that answered other than by refusing our key. */
        val asked = HashSet<NormalizedRelayUrl>()
        val spoke = HashSet<NormalizedRelayUrl>()
    }

    /** Find a yardstick, then hold the rest up against it and write what that proves. */
    suspend fun decide() {
        if (writesStopped()) return
        val wanted = view.toProbe(urls)
        // One anchor for the whole group, taken before any of it is dialled.
        val anchor = AliasProbe.settledAnchor(nowSeconds())
        val search = searchYardstick(wanted, anchor)
        if (writesStopped()) return
        var members = wanted
        // A window too thin to be a yardstick still settles its own scheme twin, and no further:
        // nothing else can be measured against it.
        val thin = search.thin
        val thinPrint = search.thinPrint
        if (search.found == null && thin != null && thinPrint != null) {
            view.plainTwinIn(urls, thin)?.let { twin ->
                search.found = thin
                search.foundPrint = thinPrint
                members = listOf(twin)
            }
        }
        // Too small a store to sample is still a whole store, and a server serving it at any path is one relay.
        if (search.found == null && foldedOnWholeStore(wanted, search, anchor)) return
        // A group nothing would read from folds onto its preferred survivor: a policy, not a
        // measurement, and only while every url asked so far answered.
        val unreadable = search.found == null && thin == null && foldUnreadableGroups && search.asked.isNotEmpty() && search.asked.all { it in search.spoke }
        if (unreadable && foldedOnName(wanted, search, anchor)) return
        val leader = search.found
        val lead = search.foundPrint
        if (writesStopped()) return
        if (leader == null || lead == null) {
            // Cooled down only when something was asked: a group the transport declined was never measured.
            if (search.asked.isNotEmpty()) leaveUndecided(Undecided.NO_YARDSTICK) else undecided = if (dials.siteSpent) Undecided.SITE_SPENT else Undecided.TRANSPORT
            return
        }
        // Not the yardstick or the exhausted; a url the transport declined is still worth a dial.
        compareAgainst(members.filter { it != leader && it !in search.exhausted }, leader, lead, anchor)
    }

    /** The host was measured and proved nothing, so it is left alone for a while. */
    private fun leaveUndecided(why: Undecided) {
        cooldown = true
        undecided = why
    }

    /**
     * Has the pass's writer stopped: then nothing this host could prove would be written, so it is left
     * unresolved for the next pass, with no cooldown, since the store failed and not the host.
     */
    private fun writesStopped(): Boolean {
        if (!writes.stopped) return false
        undecided = Undecided.WRITES_STOPPED
        return true
    }

    /**
     * The yardstick goes first, alone: it decides the filter the whole group is asked through. The
     * search walks down the preference order while urls stay silent or thin.
     */
    private suspend fun searchYardstick(
        wanted: List<NormalizedRelayUrl>,
        anchor: Long,
    ): Search {
        val search = Search()
        // Two budgets: silence costs a whole deadline, a thin answer one short page.
        var fruitless = 0
        var thinAnswers = 0
        for (candidate in wanted) {
            if (fruitless >= YARDSTICK_ATTEMPTS || thinAnswers >= THIN_ATTEMPTS) break
            val attempt = dials.leaderPrint(candidate, anchor)
            if (attempt.asked) search.asked += candidate
            if (attempt.answer?.answeredForFold == true) search.spoke += candidate
            val print = attempt.answer?.leader
            if (print == null) {
                // Asked and silent, or cut by the deadline: a second dial this pass buys the same silence.
                if (attempt.asked) search.exhausted += candidate
                fruitless++
                continue
            }
            if (view.usableWindow(print.ids, print.kinds)) {
                search.found = candidate
                search.foundPrint = print
                break
            }
            // A thin window is a fact about the path, not the host: a path-routing host serves a quiet
            // path beside a busy one. The first is kept for the twin exit.
            thinAnswers++
            if (search.thin == null) {
                search.thin = candidate
                search.thinPrint = print
            }
        }
        return search
    }

    /**
     * Ask the rest of a group nothing has served from, before concluding anything about the whole of
     * it. A usable window found becomes the yardstick; true when the group was folded on its name instead.
     */
    private suspend fun foldedOnName(
        wanted: List<NormalizedRelayUrl>,
        search: Search,
        anchor: Long,
    ): Boolean {
        val swept = dials.each(wanted.filter { it !in search.asked }) { url -> dials.leaderPrint(url, anchor).answer }
        for ((url, attempt) in swept) {
            if (attempt.answeredForFold) search.spoke += url
            if (attempt.leader == null) search.exhausted += url
        }
        // Taken in preference order, so the leader does not depend on which dial finished first.
        wanted.firstOrNull { url -> swept[url]?.leader?.let { view.usableWindow(it.ids, it.kinds) } == true }?.let { better ->
            search.found = better
            search.foundPrint = swept.getValue(better).leader
            search.exhausted -= better
        }
        // Anything served, thin windows included, disqualifies the shared-name default.
        if (search.found != null || swept.values.any { it.leader != null }) return false
        // Every url, not most: one our transport could not reach makes this "we do not know".
        if (wanted.size < 2 || !wanted.all { it in search.spoke }) return false
        val survivor = wanted.first()
        val folds = view.foldOnto(wanted, survivor)
        val landed = folded(folds) { writes.unreadable(folds, survivor, wanted.size) }
        if (landed > 0) {
            System.err.println(
                "monitor: $label ${RelayAliases.hostOf(survivor.url)} served nothing at any of " +
                    "${wanted.size} url(s) and every one answered — $landed folded onto ${survivor.url} " +
                    "on the shared name, WITHOUT a measurement",
            )
        }
        return true
    }

    /**
     * A group whose first thin window is the whole of its relay's store: a path on the host that no
     * list names is asked through the same filter, and only if it serves that same complete store
     * does the server ignore the path, so every member serving it too folds onto the preferred of them.
     */
    private suspend fun foldedOnWholeStore(
        wanted: List<NormalizedRelayUrl>,
        search: Search,
        anchor: Long,
    ): Boolean {
        val thin = search.thin ?: return false
        val store = search.thinPrint?.takeIf { it.drained && it.ids.isNotEmpty() } ?: return false
        val control = controlPathOf(thin) ?: return false
        val seen = dials.window(control, anchor, store.kinds)
        if (seen == null || !servesStore(seen, store)) return false
        val stores = dials.each(wanted.filter { it != thin }) { url -> dials.window(url, anchor, store.kinds) }
        val same = listOf(thin) + wanted.filter { url -> stores[url]?.let { servesStore(it, store) } == true }
        if (same.size < 2 || writesStopped()) return false
        val survivor = view.preferred(same) ?: return false
        val folds = view.foldOnto(same, survivor)
        val landed = folded(folds) { writes.wholeStore(folds, survivor, store.ids.size) }
        if (landed > 0) {
            System.err.println(
                "monitor: $label ${RelayAliases.hostOf(survivor.url)} serves one complete store of ${store.ids.size} event(s) " +
                    "at every path, a made-up one included — $landed url(s) folded onto ${survivor.url}",
            )
        }
        return folds.folded.isNotEmpty()
    }

    /** Has [write] sign [folds] and settles the host on them. Returns how many landed. */
    private suspend fun folded(
        folds: Learned,
        write: suspend () -> Learned,
    ): Int {
        learned = write()
        if (folds.folded.isNotEmpty()) cooldown = false
        if (learned.folded.size < folds.folded.size) writesStopped()
        return learned.folded.size
    }

    /** The same complete store, id for id: a sample would not do, and nor would an empty one. */
    private fun servesStore(
        window: AliasProbe.Window,
        store: AliasProbe.Leader,
    ): Boolean = window.drained && window.ids == store.ids

    /** Fingerprint [members] through the yardstick's filter and write what the group proved. */
    private suspend fun compareAgainst(
        members: List<NormalizedRelayUrl>,
        leader: NormalizedRelayUrl,
        lead: AliasProbe.Leader,
        anchor: Long,
    ) {
        val prints = mapOf(leader to Fingerprint.of(lead.ids)) + dials.each(members) { url -> dials.fingerprint(url, anchor, lead.kinds) }
        // Before anything is learned: a member the stopped writer kept us from asking is not a silent one.
        if (writesStopped()) return
        val proved = view.learn(urls, leader, prints, lead.kinds)
        if (proved.distinct.isNotEmpty() && !yardstickHolds(leader, lead, prints.getValue(leader), anchor, proved.distinct.size)) return
        // A leader that compared nothing ends with no verdict and takes the cooldown.
        if (proved.folded.isEmpty() && proved.distinct.isEmpty()) return leaveUndecided(Undecided.NOTHING_COMPARED)
        cooldown = false
        learned = writes.compared(proved, leader, prints, lead.kinds)
    }

    /**
     * Prove the yardstick before making a negative claim: a second walk from the same anchor through
     * the same filter. False, with nothing learned and the host cooled down, when it cannot.
     */
    private suspend fun yardstickHolds(
        leader: NormalizedRelayUrl,
        lead: AliasProbe.Leader,
        leaderPrint: Fingerprint,
        anchor: Long,
        distinct: Int,
    ): Boolean {
        val again = dials.fingerprint(leader, anchor, lead.kinds)
        if (again != null && view.reproducible(leaderPrint, again)) return true
        val self = again?.let(leaderPrint::shared) ?: 0
        if (writesStopped()) return false
        leaveUndecided(Undecided.NOT_REPRODUCIBLE)
        System.err.println(
            "monitor: $label ${RelayAliases.hostOf(leader.url)} cannot reproduce its own window " +
                "($self of ${leaderPrint.size} id(s) on a second walk from the same anchor, " +
                // A short second walk is a relay or our transport cutting it; a full one, a window that moved.
                "${again?.let { "which returned ${it.size}" } ?: "which never answered"}) — " +
                "${urls.size} url(s) left unmeasured rather than published as $distinct separate relay(s)",
        )
        return false
    }

    companion object {
        /**
         * A url on [url]'s host and port that no relay list names: a path made up for this ask alone,
         * so a server answering it as it answers the listed ones is not routing by path.
         */
        fun controlPathOf(
            url: NormalizedRelayUrl,
            token: String = randomToken(),
        ): NormalizedRelayUrl? {
            val origin = Regex("^(wss?://[^/?#]+)").find(url.url)?.value ?: return null
            return RelayUrlNormalizer.normalizeOrNull("$origin/$token")
        }

        private fun randomToken(): String = (1..CONTROL_TOKEN_BYTES).joinToString("") { "%02x".format(Random.nextInt(256)) }

        private const val CONTROL_TOKEN_BYTES = 8

        /** How many urls of a group the sequential search for a yardstick may find silent or declined. */
        const val YARDSTICK_ATTEMPTS = 3

        /** How many thin answers it may walk past; each costs one short page, not a deadline. */
        const val THIN_ATTEMPTS = 12
    }
}
