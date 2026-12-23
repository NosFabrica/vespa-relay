# Dependency pins

Why each pin in `gradle/libs.versions.toml` is what it is, moved out of the
catalog so a bump is a one-line diff. Newest notes first within each pin, as
they were written. The rule that matters on every bump is the first section.

## Building against a local checkout

`-PvespaEventStoreDir` and `-PquartzDir` (`settings.gradle.kts`) include that
checkout as a composite build and substitute its projects for the pinned
coordinates, both group spellings, as quartz's own `-PcryptoKmpDir` does. That
is how a change wanted from upstream is compiled and tested here before a pin
can name it. Both apply together, and the quartz checkout then also stands in
for the store's quartz. Neither moves a pin: a bump is still the catalog line
and the store's integration gate.

## The two JitPack pins carry no order (and `kotlin`, after this note)

```text

A NOTE ON THE TWO JITPACK PINS BELOW, because every comment on them mentions
how the hash sorts and that is easy to read as more than it is.

A JitPack version is a git commit hash. Hashes carry NO order. `c43339e92b`
is not newer than `a5507f9a4d`, not ahead of it, not a superset of it — the
two strings simply sort a particular way, decided by the first hex digit,
which is uniformly random. A commit from last year sorts above one from today
roughly half the time.

Gradle does not know that. It sees version STRINGS, and when two parts of the
graph ask for different ones it keeps the lexicographically higher — so for
hashes it keeps an arbitrary one, and says nothing. That is the whole reason
for `resolutionStrategy { force(libs.quartz) }` in every module.

So when a comment below says a bump "sorts the safe way", read it as: THIS
bump would survive a conflict if one arose. It is not a property of the pin
and it will not hold for the next bump of the same dependency. And it is not
evidence the pin took effect — ordering only decides who wins a conflict, not
whether one happened. The proof of that is always the resolved graph:
  ./gradlew :relay:dependencies --configuration runtimeClasspath
with no `->` on the line, checked per module.

The relation that does mean something between two hashes is ancestry, and git
is the only thing that can answer it: `git merge-base --is-ancestor A B`.
Dates cannot — a commit authored earlier can land on main later.

```

## `app` (versions)

```text
The relay application's version (image tag / --version display).
```

## `quartz` (versions)

```text
2.35.0 = com.vitorpamplona.quartz:quartz from NOSTR + BLOSSOM through Magpie, vitorpamplona/quartz's release
2.35.0 (the v2.35.0 tag f1956528f), over 2.34.0 (below), which it descends from: 18 commits and 11 merges. No API this
relay calls changes; what moves under it:
  NIP-42 (quartz#194): a request to answer a relay's stored challenge that lands while a round that declined it is
    still signing is queued and signed when the round ends, where it used to be dropped as "an AUTH is in flight".
    This is the race behind GatedPeerTest's timeouts on loaded runners: a gated peer declines the connect challenge
    (LensWaivers reads anonymously first), and AuthGateListener's reauthenticate after a refusal could land in that
    window and never sign. A second pass never prompts again, and a signer that throws is not a decline.
  PUBLISH: publishAwaitingOkThroughAuth keeps its relays connected until it returns, so a pool update can't close
    the socket between the AUTH and the retry. UrlDetector no longer loops on `ws://rñ:`. ReqStatsRepository's
    recency stamp moves forward by compare-and-set; nothing here builds one.
  RELAY SERVER: LiveEventStore recognises Quartz's SQLite store through an internal function instead of
    `is EventStore`; this relay passes FilterLocality's predicates and a VespaEventStore, so every answer is the same.
    NostrClient and NegSessionRegistry take Dispatchers.IO through ioDispatcher, the same dispatcher on the JVM.
  Nothing this relay calls in the rest: the js and wasmJs targets, a pure-Kotlin zlib and gzip for them,
    libsecp256k1 behind an internal backend (still ACINQ's secp256k1-kmp on the JVM), and JVM number notation in
    tags written by the web targets. IEventStore, filter matching, the NIP-77 client and nip50Search have no diff,
    and quartz's JVM API dump has none either.
  DEPENDENCIES: quartz is built with Kotlin 2.5.0, so its POM brings kotlin-stdlib 2.5.0 (over this build's Kotlin
    2.4.0, which reads it) and kotlinx-serialization 1.13.0 (over this catalog's 1.11.0); crypto-kmp 2.1.2,
    libschnorr256k1-kotlin 1.1.0, negentropy-kmp v1.3.0 and secp256k1-kmp 0.25.0 move up with it.
gradle/magpie.lock gains 2.35.0's quartz files and those crypto-kmp, libschnorr256k1-kotlin and negentropy-kmp
releases under the release key it already trusts. Every module resolves one quartz, 2.35.0, over the store pin's
2.34.0 (force(libs.quartz)).

2.34.0 = com.vitorpamplona.quartz:quartz from NOSTR + BLOSSOM through Magpie, vitorpamplona/quartz's release
2.34.0 (the v2.34.0 tag 51ba92d2b), over 2.28.0 (below), which it descends from: 69 commits and 31 merges, through
2.29.0, 2.30.0, 2.31.0, 2.32.0, 2.32.1, 2.33.0 and 2.33.1, never pinned. No API this relay calls changes; what moves under it:
  RELAY CLIENT (quartz#167, 2.31.0): NostrClient's relay-set watcher reacts to a change instead of sampling every
    300 ms for the client's whole life, so an idle PeerClient or RelayWriter no longer wakes the scheduler three times
    a second. A change reaches the pool 300 ms after it lands, what lands meanwhile conflated into it, where the
    sample took 0-300 ms. INostrClient.disconnect's KDoc now says a throwaway client is close()d; both clients here
    already are.
  PUBLISH (quartz#182, 2.33.0): publishAndCollectResults (the Healer's push) keeps an AUTH `blocked:` refusal that
    arrives before the client's onSent, which it used to lose and then wait out the timeout (AuthBlockTracker).
  SEARCH: kind 30029, a NIP-51 mute set (quartz#178, 2.33.0), is a SearchableEvent, title and description, its `t`
    tags no hashtag role. The store this relay pins decides what it indexes; this relay only parses it.
  KIND NAMES: KindNames names 10029 "Subscribed Mute Sets" and 30029 "Mute Sets", which StatsRollup's kind names read.
  Nothing this relay calls in the rest: the NIP-5F socket signer, NIP-55 large payloads, the NIP-34 git client on
    every target, NIP-30 emoji validation, Cashu / NIP-60 fixes, kinds.ContentFormats, the committed ABI dumps.
    IEventStore, the relay server (LiveEventStore, RelaySession, NegentropySnapshotCache), filter matching and the
    NIP-77 client have no diff. quartz-jvm's POM names the same runtime dependencies as 2.28.0's.
gradle/magpie.lock gains 2.34.0's quartz and quartz-jvm files under the release key it already trusts. Every module
resolves one quartz, 2.34.0, over the store pin's 2.28.0 (force(libs.quartz)).

2.28.0 = com.vitorpamplona.quartz:quartz from NOSTR + BLOSSOM through Magpie, vitorpamplona/quartz's release
2.28.0 (the v2.28.0 tag 0756eabe7), over 2.26.0 (below), which it descends from: 8 commits, through 2.27.0
(v2.27.0, 762cf50d8).
  2.27.0 (quartz#158): EsploraClient moves to common code behind an EsploraHttpTransport, OkHttp's on the JVM. NIP-BC
    on-chain zaps only; nothing here calls it.
  2.28.0 (quartz#160): LiveEventStore gains a five-argument primary constructor whose last parameter is
    searchIsFilterLocal, for a store to say which NEG-OPEN search filters it judges by their other fields; the
    four-argument constructor this relay calls stays, passing null, which for any store but quartz's SQLite one keeps
    2.26.0's rule (every write drops a search snapshot). DEFAULT_MAX_HELD_BEFORE_EOSE is public, so the relay's
    copied 1,000 goes. Quartz's SQLite EventStore keeps search snapshots by default; this relay runs none.
    IEventStore changes only in KDoc.
gradle/magpie.lock gains 2.28.0's quartz and quartz-jvm files under the release key it already trusts (2.27.0 is never
resolved, so it has no lines). Every module resolves one quartz, 2.28.0.
  Gated: ./gradlew build here is green (the pre-push check).

2.26.0 = com.vitorpamplona.quartz:quartz from NOSTR + BLOSSOM through Magpie, vitorpamplona/quartz's release
2.26.0 (the v2.26.0 tag a84b9b161), over 2.25.2 (below), which it descends from: 7 commits, the last two the
release's own (VERSION_NAME, Package.swift). The NIP-77 snapshot cache (quartz#154): several slots, bounded by count and by the ids they hold, one walk shared by opens of
one key that arrive together, and a write drops only the snapshots it can change. That last part needs the store's
word for any store but quartz's SQLite one: LiveEventStore's new writeIsFilterLocal, which this relay passes
(FilterLocalWrites, its own commit). Also a store fix: a filter union holding the empty filter matches everything.
gradle/magpie.lock gains 2.26.0's quartz and quartz-jvm files under the release key it already trusts. Every
module resolves one quartz, 2.26.0.
  Gated: ./gradlew build here is green (the pre-push check).

2.25.2 = com.vitorpamplona.quartz:quartz from NOSTR + BLOSSOM through Magpie, vitorpamplona/quartz's release
2.25.2 (the v2.25.2 tag ddc66ff18, main's head on 2026-11-25), over 2.25.0 (below), which it descends from: 7 commits,
through 2.25.1. Relay-client fixes only, in RelayPool: a replaced client's late close no longer disconnects its
successor, and the pool's flows are snapshots of its state taken one at a time. No relay-server, store or event
change; this relay's sync and peers use the relay client. gradle/magpie.lock gains 2.25.2's quartz and quartz-jvm
files under the release key it already trusts. Every module resolves one quartz, 2.25.2.
  Gated: ./gradlew build here is green (the pre-push check).

2.25.0 = com.vitorpamplona.quartz:quartz from NOSTR + BLOSSOM through Magpie, vitorpamplona/quartz's release
2.25.0 (the v2.25.0 tag 2e60d4eb9, main's head on 2026-11-24), over 4456c57f0640 (below), which it descends from: 72
commits. Back to a release, the reverse of 671ce89: the catalog names com.vitorpamplona.quartz again, build-logic
forces it and arrows quartz's JitPack group (what the store's POM names at 9c3426f: 4456c57f06) onto it, Magpie
serves the quartz group again and JitPack no longer does. That also undoes 671ce89's trust trade: quartz is again
a key-signed, hash-locked release; gradle/magpie.lock gains 2.25.0's quartz and quartz-jvm files under the release
key it already trusts, and nothing else in it changed.
Every module resolves one quartz, quartz:2.25.0, with every com.github.vitorpamplona.quartz line arrowed onto it.

  RELAY SERVER: a cancelled COUNT frees its slot at once, and a COUNT beside a REQ skips the cap; NEG-OPEN
    snapshot builds run on the IO pool, are cancelled with their session, capped, and never answer stale; SQLite
    NEG-OPEN snapshots are cached for every caller (not this relay's store); FullAuthPolicy leaves the AUTH
    signature to VerifyPolicy again (a revert).
  ALSO IN THE RANGE: store fixes (the removal generation moves after the commit; a kind 5's id delete stays on the
    id index), kite (text with emoji on the copy-as-is path), nip46, concord, buzz and relay-client work.
  Gated: ./gradlew build here is green (KtorTransportTest's "closes on a message past the engine's length" failed
    once in a full build, then passed 3 of 3 on its own: a timing flake, not the bump).

4456c57f0640 = com.github.vitorpamplona.quartz:quartz from JITPACK, vitorpamplona/quartz main @ 2026-11-24 (the
quartz#151 merge), over 2.22.1 (below), which it descends from: 53 commits, through the 2.23.0 and 2.24.0 releases.
Back on JitPack, the reverse of dd3d292: the catalog names the JitPack group, build-logic forces it and arrows the
release group (com.vitorpamplona.quartz, what the store's POM still names at 2.22.1) onto it, and settings lets
JitPack serve quartz's group. Magpie keeps serving the crypto, schnorr256k1 and negentropy groups quartz depends on.
Every module resolves one quartz, quartz:4456c57f0640, with each com.vitorpamplona.quartz line arrowed onto it.

  TRUST, traded down. A Magpie release was signed by the key vitorpamplona.com names as `releases`, and
    gradle/magpie.lock pinned that key and each release's files by hash: a changed artifact failed the build.
    A JitPack build is unsigned, built by JitPack from the commit, and pinned only by a 12-character commit
    prefix in the catalog; nothing here checks the jar's bytes. That is the trust the store pin (below) has
    always had, taken for quartz because the fixes this relay needs are on quartz main before any release.
    Back to a release when one carries them. settings.gradle.kts no longer hands the quartz group to Magpie
    (2026-11-24); gradle/magpie.lock keeps its quartz lines, unused, as it keeps every release it once pinned.

  COUNT AND REQ ON AN ID (quartz#146 and the relay-server commits before it), the reason for this bump. A COUNT runs off the connection's command
    loop, so a slow ranked COUNT no longer stalls the EVENT, REQ and CLOSE behind it (it waited inline before). A
    CLOSE, a replacement (re-COUNT or re-REQ) and a refusal on an id end whatever runs there at once, COUNT and
    REQ alike, and nothing stale follows on that id: a cancelled COUNT never answers, even from a store that
    ignores the cancellation; a closed REQ sends no further rows, EOSE or live event. Per-id ordering is a FIFO
    (no stack cost under a burst of CLOSEs). A failed REQ gives its max_subscriptions slot back. An unparsable
    REQ, COUNT or CLOSE is answered with CLOSED on its sub id instead of a NOTICE. A backend Throwable (a TODO(),
    a timeout of its own) answers CLOSED error: instead of escaping. The subscription cap runs before the policy,
    so a refused REQ spends no rate-limit token. Concurrency stays the backend's to bound (SearchGate here).
  NIP-85 TRUST UPDATES (up to the quartz#151 merge): the hourly catch-up is one paged REQ, REQ before negentropy, windows
    cut by count; RelayReqStats keeps the 1,000 most recently active subscriptions.
  Gated: ./gradlew build here is green (all modules, archTest and jsTest) against the JitPack jars.

2.22.1 = com.vitorpamplona.quartz:quartz from NOSTR + BLOSSOM through Magpie, vitorpamplona/quartz's release
2.22.1 (the v2.22.1 tag 273155b3d over the quartz#141 merge d0effdd1a), over 2.21.0 (below), which it descends
from; 2.21.1 and 2.22.0 between them were never pinned.

  UNPARSABLE AUTH / EVENT (quartz#139), the reason for this bump. RelaySession answers a frame it cannot parse
    but whose event id it can read with ["OK", id, false, "invalid: could not parse message"] instead of a NOTICE:
    NIP-42 owes every AUTH an OK, and an AUTH whose event is not kind 22242 fails to parse before any policy sees
    it. relay-tester's required "Auth event kind is verified" errored on this relay with "Could not get AUTH to
    work". Both websocket paths (NativeWebSocket.kt, RelayWebSocket.kt) hand frames to session.receive, so both get it.
  PUBLISH THROUGH AUTH (2.22.0, quartz#138). publishAwaitingOkThroughAuth / warmUpAuth, and the pool waiting
    IN_FLIGHT_OK_GRACE_MS for the OK of a copy still being applied. New client API this relay does not call yet.
  Also in the range, nothing this relay calls: Concord channel/role fields, Buzz pinned messages, the build on JDK
    25 for JVM 21, and two racy relay-client tests (quartz#141) that held the 2.22.1 release.
  RUNTIME CLASSPATH (:relay, :sync): quartz-jvm 2.21.0 -> 2.22.1, the release the store pin (below) names, so no
    quartz line is arrowed. gradle/magpie.lock gains 2.22.1's files under the release key it already trusts.

Prev 2.21.0 = com.vitorpamplona.quartz:quartz from NOSTR + BLOSSOM through Magpie, vitorpamplona/quartz's release
2.21.0 (the v2.21.0 tag bc98eb406 over the quartz#131 merge 0cfd8bdd5), over 2.20.2 (below), which it descends from.

  STREAMED NEGENTROPY SNAPSHOTS (quartz#134), the reason for this bump with the store's (below). IEventStore gains
    sealedNegentropyStorage(filters, maxEntries), and LiveEventStore builds every NEG-OPEN's storage through it
    instead of sealing snapshotIdsForNegentropy's list; the store overrides it to stream. The default snapshot
    also takes a cap at Int.MAX_VALUE as no cap, where maxEntries + 1 had wrapped and thrown.
  Also in the range, nothing this relay calls: Observer params `publish` and `place` (quartz#135) and a NIP-46
    nostrconnect name reading `+` as a space (quartz#136).
  RUNTIME CLASSPATH (:relay, :sync): quartz-jvm 2.20.2 -> 2.21.0, the release the store pin (below) names, so no
    quartz line is arrowed. gradle/magpie.lock gains 2.21.0's files under the release key it already trusts.

Prev 2.20.2 = com.vitorpamplona.quartz:quartz from NOSTR + BLOSSOM through Magpie, vitorpamplona/quartz's release
2.20.2 (the v2.20.2 tag 14c8c263f over the quartz#133 merge df4930979), 19 commits over 2.20.1 (below), which it
descends from.

  NIP-77 CLIENT FRAMES (quartz#132), the reason for this bump. The client reconciled with no frame size limit,
    so a diff spread across a large set went out as one NEG-MSG: ~570 KB per frame from NegentropyPager's
    100k-event windows, 3.78 MB from one whole-filter window, against strfry's default 131,072-byte
    maxWebsocketPayloadSize and the 262,144 this relay advertises. strfry closed the socket mid-reconcile, so
    two windows in a row dropped, the sweep paged the rest of the leg over REQ and marked the peer paging-only
    for a day. Measured with NegentropyBenchProbe (1.01M events a side, 10k unique each way, strfry defaults):
    on 2.20.1 the sweep paged 650,619 events for that 10,000-event diff; on 2.20.2 it reconciles all 8 windows,
    pages none and downloads 10,000. Each frame is now at most 60,000 raw bytes, strfry's own client default.
  ALSO IN THE RANGE: Concord Roles v2 and Buzz / NIP-29 work, in packages nothing here imports.
  RUNTIME CLASSPATH (:relay, :sync): quartz-jvm 2.20.1 -> 2.20.2. The store pin (below) still names 2.20.1;
    force(libs.quartz) arrows it onto 2.20.2, a patch with no change on any path the store calls.
    gradle/magpie.lock gains 2.20.2's files under the key it already trusts.

Prev 2.20.1 = com.vitorpamplona.quartz:quartz from NOSTR + BLOSSOM through Magpie, vitorpamplona/quartz's release
2.20.1 (the v2.20.1 tag e3a43e852 over the quartz#129 merge 2884f8548), 8 commits over 2.20.0 (below), which it
descends from.

  LIVE EVENTS AFTER EOSE (quartz#127), the reason for this bump. LiveEventStore registered a REQ's live
    listener before its stored replay (so nothing accepted meanwhile is missed) but forwarded what it accepted
    at once: ahead of the stored rows and the EOSE, outside the filter's `limit`. Measured on
    search.brainstorm.world while the mirror ingested: {"search":"nostr include:spam","limit":1} came back with
    40 events before EOSE, 39 notes accepted during the search and the one ranked hit last. Quartz now holds
    them and forwards them right after the replay's EOSE, in acceptance order, so everything before EOSE is the
    stored answer `limit` bounds. NostrRelayServer builds LiveEventStore with the two-argument constructor, so
    the cap is quartz's default: a REQ holds at most 1,000 live events, past which they go out ahead of EOSE as
    before (a slow replay under heavy ingest loses its clean limit, never an event). ObserverBackend's HeldLive
    still holds live events until the trust gate is read, which now happens before quartz releases anything;
    GatedSubscription always runs the inner replay or throws (RelaySession then cancels), which is what quartz
    now requires of a wrapper.
  MAGPIE. The settings plugin 0.2.1 -> 0.2.3, as quartz's (quartz#128). gradle/magpie.lock gains quartz
    2.20.1's files under the release key it already trusts; no existing entry changes.
  RUNTIME CLASSPATH (:relay, :sync): quartz-jvm 2.20.0 -> 2.20.1, with the store pin (below) naming the same
    release; nothing else moves.

Prev 2.20.0 = com.vitorpamplona.quartz:quartz from NOSTR + BLOSSOM through Magpie, vitorpamplona/quartz's release
2.20.0 (main @ 2026-11-19, the quartz#126 merge e69dd07a67), 18 commits over 74c6a4a (below), which it descends
from. The first quartz this relay takes from Magpie rather than JitPack: quartz releases only there.

  MAGPIE. settings.gradle.kts now serves com.vitorpamplona.quartz and com.vitorpamplona.negentropy beside crypto
    and schnorr256k1, through the Magpie settings plugin 0.2.1 (was 0.2.0, as quartz's). negentropy-kmp moves
    v1.2.1 (Maven Central) -> v1.2.3 (Nostr + Blossom only); libschnorr256k1-kotlin 1.0.2 -> 1.0.3.
    gradle/magpie.lock gains the two new groups under the same release key, and their files. JitPack now serves
    the store alone.
  GROUPS. The store pinned at a276f3e28676 still names quartz's JitPack group (com.github.vitorpamplona.quartz:
    quartz:74c6a4a); build-logic substitutes it with this release, so the graph holds one quartz module, and
    `./gradlew :relay:dependencies --configuration runtimeClasspath` shows that line arrowed onto 2.20.0.
  WHAT THIS RELAY REACHES (quartz#122, quartz#124): IRelayClient.lastDisconnect and NegentropySyncException's
    typed `failure`, `disconnect`, `sent` and `rounds`. NegentropyDrops reads them instead of the SocketEnds
    wrapper around quartz's socket builder, which is gone with its per-message cost; RelaySockets closes with
    disconnect("released").
  Not reached: llama.garden's model-torrent kinds (parsed, stored as before).

Prev 74c6a4a = com.github.vitorpamplona.quartz:quartz from JITPACK, vitorpamplona/quartz main @ 2026-11-18 (the
quartz#121 merge, 74c6a4ae66), 84 commits over ce558d9 (below), which it descends from. The same commit as the
store's pin at a276f3e28676 (vespaEventStore, below), which audits it against the store. JitPack builds it
(quartz-jvm's POM answers 200). What this relay reaches:

  MAGPIE. quartz's crypto-kmp (2.1.0 -> 2.1.1) and libschnorr256k1-kotlin (JitPack 867bb13 -> 1.0.2) are
    released on Nostr + Blossom only, under com.vitorpamplona.crypto and com.vitorpamplona.schnorr256k1;
    neither is on Maven Central. settings.gradle.kts resolves both groups through the Magpie settings plugin
    (0.2.0), trusting only the key vitorpamplona.com names as `releases`; gradle/magpie.lock pins that key
    and every resolved file (commit its changes with the bump that causes them; a lock failure means a key
    or a release changed). JitPack serves the store and quartz only. The image build resolves through
    Magpie too: it needs the network to the key's relays and Blossom servers, and its Gradle cache mount
    keeps Magpie's cache (/root/.gradle/magpie) between builds.
  SEARCH (through the store): a decentralized list's own tag values are indexed, keywords included
    (quartz#121); 38421 (Routstr nodes) is searchable. See the store pin's note.
  Not reached: INostrClient's refused kinds and filter cap (19cd46e, opt-in), NIP-85's TrustNetworkIndex
    keyed by the whole pubkey, NIP-51 private tags, Namecoin, the new NIP-FA/FB/FC kinds (parsed, stored
    as before).
  RUNTIME CLASSPATH (:relay, :sync): quartz moves; crypto-jvm 2.1.0 -> 2.1.1 and schnorr256k1-kotlin-jvm
    867bb13 (JitPack) -> 1.0.2 (Magpie). The one `->` is crypto 2.1.0 -> 2.1.1 inside schnorr256k1's own
    graph (a version conflict Gradle settles upward); quartz and the store resolve with none.
  ./gradlew build archTest: 1,763 tests, 0 failed, 2 skipped.

Prev ce558d9 = com.github.vitorpamplona.quartz:quartz from JITPACK, vitorpamplona/quartz main @ 2026-11-10 (the
quartz#106 merge, ce558d90e7): 288217a (below) plus one catalog line. The same commit as the store's pin on its
claude/kind-archimedes-jcwe4q branch. quartz's libschnorr256k1-kotlin moves 1d851c2 -> 867bb13, from JitPack in
the group settings.gradle.kts already routes: BIP-340 signing with no aux randomness, field compares on
unreduced values and FieldP.add's double carry fixed, plus batch-verify and field speedups. This relay reaches
none of it: Event.verify() on the JVM stays on ACINQ's libsecp256k1. No quartz source moves.
  RUNTIME CLASSPATH (:relay, :sync): quartz and schnorr256k1-kotlin-jvm (1d851c2 -> 867bb13) move, nothing else.
  ./gradlew build archTest: 1,759 tests, 0 failed, 2 skipped. The runtime graph (:relay, :sync) holds one quartz,
    ce558d9 (`0102e83c81 -> ce558d9` for the store's request, the force), and schnorr256k1-kotlin-jvm:867bb13.
  NOT RE-GATED: the store's integration gate ran with 288217a (the store pin's note); the one line between
    them reaches no path the store runs, and the store's own build passes on ce558d9 (1,043 tests).

Prev 288217a = com.github.vitorpamplona.quartz:quartz from JITPACK, vitorpamplona/quartz main @ 2026-11-09 (the
quartz#102 merge, 288217a0e4), 21 commits over 0102e83c81 (below), which it descends from. The same commit as
the store's pin on its claude/kind-archimedes-jcwe4q branch, which audits it against the store; the store
pinned here (bfbb581c56cf) still names 0102e83c81, and the force moves it (one quartz). JitPack builds it
(quartz-jvm's POM and jar answer 200). What this relay reaches:

  A NEW JITPACK GROUP. quartz#99 moves quartz's pure-Kotlin secp256k1 into its own library,
    com.github.vitorpamplona.libschnorr256k1-kotlin:schnorr256k1-kotlin-jvm (1d851c2, from JitPack until
    its 1.0.1 is on Central), a runtime dependency of quartz-jvm. settings.gradle.kts routes that group to
    JitPack beside quartz's and the store's; without it the graph does not resolve. Only Cashu, RoboSats
    ratings and the deprecated utils.secp256k1.Secp256k1 shim call it: Event.verify() on the JVM stays on
    ACINQ's libsecp256k1, so ingest checks every signature as before.
  JVM 21 BYTECODE (quartz#100); every module's toolchain is 21 already.
  Not reached: CachingEventDecoder's whitespace scan and knownEvents (quartz#96, #97; PeerClient passes
    MessageDecoder.Default), NIP-60 Cashu's swap fee (#103), Namecoin's ElectrumX trust-on-first-use
    (#102). No event class, filter, store or search file moved: the parse table is 0102e83c81's.
  RUNTIME CLASSPATH (:relay, :sync): quartz moves and schnorr256k1-kotlin-jvm:1d851c2 joins; the POM's
    other dependency versions are 0102e83c81's.
  ./gradlew build archTest: 1,759 tests, 0 failed, 2 skipped. The runtime graph (:relay, :sync) holds one
    quartz, 288217a, and reads `com.github.vitorpamplona.quartz:quartz:0102e83c81 -> 288217a` for the store's
    request, the force at work; schnorr256k1-kotlin-jvm:1d851c2 resolves from JitPack.

Prev 0102e83c81 = com.github.vitorpamplona.quartz:quartz from JITPACK, vitorpamplona/quartz main @ 2026-11-06 (the
quartz#95 merge, 0102e83c814c), 112 commits over v2.13.0 through 2.14.0, 2.14.1, 2.15.0, 2.15.1 and 2.16.0. The
same commit as the store's pin on its claude/amazing-maxwell-5zralm branch (94604c04bbee), which audits it
against the store. Back on JitPack for a commit past the last release; JitPack builds it, Android variant
included (the artifact file answers 200, not the status API). What this relay reaches:

  THE DIRECTION OF THE GROUP MAPPING FLIPS. The pin is JitPack's group now, so build-logic maps CENTRAL'S
    com.vitorpamplona.quartz (quartz, quartz-jvm) onto it: the store at b21f996c1849 names Central's
    2.13.0, and the graph reads `com.vitorpamplona.quartz:quartz:2.13.0 ->
    com.github.vitorpamplona.quartz:quartz:0102e83c81`, one quartz jar per process. settings.gradle.kts
    routes com.github.vitorpamplona.quartz to JitPack beside the store. A hash has no order (the note
    above): the force decides, as before 2.4.0.
  THE SERVING RELAY'S INGEST. IngestQueue verifies a batch in core-sized chunks that workers pull
    from, not one coroutine per event (de16cd3, 525b48e), and takes the dispatcher its verify hook
    runs on (a2d932a). NostrRelayServer passes none, so it stays Dispatchers.Default. Event.verify()
    reuses per-thread buffers (c6fdd8e): the same answer, no allocation per event.
  THE SYNC'S RELAY CLIENT. Every live subscription resumes after a reconnect, and the pool asks a
    SubscriptionListener for its filters as it re-sends a REQ (filtersForSync, null by default:
    RelayReads' tail overrides nothing, so it re-sends what it sent). No per-message allocation on an
    EVENT (fc5b6ed); a listener's failure no longer reaches a socket that does not catch it (ffa93b4).
    NegentropyLocalIndex gains withRelayCount (windows split on the relay's COUNT too), opt-in and not
    used here. New and not called: fetchEvents / fetch, subscribeEvents / subscribeEventBatches and
    their ResumePolicy, CachingEventDecoder's forged-copy scrutiny.
  THE PARSE TABLE, two shapes, neither searchable: kind 30078 with drss.io's listening-progress tags is a
    DrssListenProgressAppDataEvent (2.13.0 already), and kind 7321 is a GitReviewEvent, named in
    KindNames. The store stores both as before; no reindex.
  Not reached: the rest of NIP-34, NIP-30's renderer, NIP-44 / gift-wrap buffers, the native hash.
  RUNTIME CLASSPATH (:relay, :sync): quartz moves and kmp-negentropy v1.2.0 -> v1.2.1; the POM's other
    dependency versions are 2.13.0's.
  ./gradlew build: 1730 tests, 0 failed, 2 skipped.

Prev 2.13.0 = com.vitorpamplona.quartz:quartz from Maven Central, tag v2.13.0 (d99aae0), 44 commits over v2.9.0 through
2.10.0, 2.10.1, 2.11.0, 2.12.0 and 2.12.1. The same release as the store's pin (2e4f323c4aad), which audits it
against the store. What this relay reaches:

  THE SYNC'S RELAY CLIENT, three fixes it runs into. A subscription made at start is dialed once, not
    redialed by a full reconnect on the first tick, and a fleet joins the pool in one membership
    change instead of one republish per relay (e699a7a: NostrClient). No AUTH goes out after
    RelayAuthenticator.destroy(), even from a signer that never suspends (e151c32). SurgeDns no longer
    caches a resolver that did not answer as a dead domain, and dials a cold cache through a bounded
    resolver (bda9740: BoundedDns), so a pool reconnecting at once stops parking healthy relays for five
    minutes. Each is a fix in the direction this relay wanted; no signature it calls changed.
  THE PARSE TABLE, one shape. A kind 30078 carrying drss.io's listening-progress tags parses as
    DrssListenProgressAppDataEvent, not AppSpecificDataEvent: both addressable, neither searchable, so
    the store treats it the same (no reindex).
  Not reached: NIP-03 calendars, Namecoin's ElectrumX, Jester chess, RelayOfflineTracker.
  RUNTIME CLASSPATH (:relay, :sync): quartz and quartz-jvm alone move; quartz's build files have no diff
    in the range. The store at 2e4f323c4aad names 2.13.0 itself, so no arrow.

Prev 2.9.0 = com.vitorpamplona.quartz:quartz from Maven Central, tag v2.9.0 (9b070bd: main @ 1813390 plus the
release's Package.swift, 22 commits over v2.8.0). It makes public what this relay had copied. What this relay reaches:

  THE LOCAL COPIES, RETIRED OR WRAPPED. Deleted for quartz's: DefaultPort.withoutDefaultPort (the
    normalizer drops wss:443 / ws:80), the monitor's Unreachability (quartz's reads the same words and
    walks the cause chain for our own side), Nip86Route's precheck (Nip86HttpHandler.preauthorize),
    AdminGate's second verifier (Nip98AuthVerifier.verify(..., acceptsAuthor)), MultiAddressAuthPolicy's
    restated relay check (OptionalAuthPolicy over a set), the 64-hex checks (Hex.isHexKey). Moved onto
    quartz and kept as thin wrappers: RelayVerdictRecord.edit (RelayDiscoveryEvent.edit, nextCreatedAt),
    RelayFacts / RelayDocument (the NIP-66 tag codecs, RequirementTag.fromNip11), StoreWindowIndex
    (NegentropyLocalIndex.of(store), still booked on StoreCalls), BanListFile (BanStore.toJson /
    seedFromJson; the file now also keeps the event allow list, roles and claims), PubKeys
    (decodePublicKeyOnlyAsHexOrNull). Kept, pointers updated: RelayPages and AliasProbe (PageReport
    counts only the page's subscription and does not split off-kind from off-window), FilterWidths.
  STRICTER WHERE QUARTZ IS LOOSER. decodePublicKeyOnlyAsHexOrNull takes bare hex, prose and an npub glued
    to an nsec, so PubKeys requires one whole npub/nprofile token (the old code also took trailing junk);
    seedFromJson takes a quoted kind and a null reason, so BanListFile refuses both first. FullAuthPolicy
    accepting any naming relay tag matches what MultiAddressAuthPolicy already did. Unreachability lacks
    musl's "Name does not resolve", as the copy did; the image is glibc (Ubuntu resolute).
  UPSTREAMPUSH IS NegentropyStoreSync. Up only, no deletion settle, over the pass's gated snapshot
    (syncGroup with localEntries, not shareSnapshots), uploads beside the session, PUSH_WINDOW = 4
    awaiting their OK, one interval's uploadDeadlineMs per url (counted from the reconcile's start).
    `pushed` now counts events an upstream accepted, not events sent; the log names what was left.
  RUNTIME CLASSPATH (:relay, :sync): quartz and quartz-jvm alone move. With the store at 596c78a862be
    the graph showed `com.vitorpamplona.quartz:quartz:2.8.0 -> 2.9.0`, the force winning; the store at
    9fc501742650 and since d75be63d9db0 (vespaEventStore) names 2.9.0 itself, and no arrow is left.

Prev 2.8.0 = com.vitorpamplona.quartz:quartz from Maven Central, tag v2.8.0 (89ae60a; its JVM code is the merge of
quartz#61, c2c73e7), 15 commits over v2.7.3. All of it is the relay server's live fan-out, written against this
relay's measurements (docs/live-feeds.md). What this relay reaches:

  FAN-OUT PER DELIVERY THREAD (159f7e5). A SessionSink may declare liveExecutor, the thread that
    delivers its live frames; LiveEventStore keeps one FilterIndex partition per executor, and the
    ingest thread only probes each partition and hands the event once to every executor that may
    match. NativeWebSocket declares its event loop (EventLoopSessions is the FanoutExecutor, one
    per loop): the match and the writes run on the loop that owns those sockets, a frame goes
    into a socket's one buffer when nothing is queued ahead of it, and that buffer is written by a
    flush task queued behind the fan-outs already on the loop (one write per socket per flush, not
    per event: a flush per event missed the target at 50 events/s). The Ktor transport declares
    nothing and keeps the inline path.
    Quartz's own benchmark, 12,000 feeds x 200 events on 4 loops: handing frames over cost 6,601 ns
    a delivery on the ingest thread; with the loops declared, 80 ns. Measured here (docs/live-feeds.md):
    the same CPU at 12,000 feeds x 5 events/s, the work moved rather than shrunk; with every note to
    every feed, delivery p99 at 128,000 feeds 449 ms against 2.7.3's 787 ms.
  THE PUBLISHER'S OK BEFORE THE FAN-OUT (358221c). The OK still waits for the write to be durable,
    no longer for delivery to every live subscriber (quartz's paced benchmark: OK p50 80 ms ->
    0.84 ms inline, 0.23 ms with executors). Here the OK p50 stayed 17-18 ms from 32,000 to 144,000
    feeds matching every note, where 2.7.3's grew from 87 ms to 408 ms.
  REPLAY DEDUPE KEPT HONEST ACROSS EOSE (159f7e5, 839b56b). An event committed during a replay
    but not yet fanned out is no longer delivered twice; ids still in flight at EOSE are kept and
    released when their submission leaves.
  A REQ'S LIVE TAIL IS A REGISTRATION (1b21f0d). RelaySession prefers
    LiveSubscriptionBackend.openSubscription over a parked queryRaw, but only for a backend that
    implements it; ObserverBackend implemented plain SessionBackend and would have stayed on the
    parked path, one coroutine per open REQ, without a test noticing. It implements it now, gating
    the live listener and wrapping replay/replayRaw (docs/decisions/relay-server.md);
    LiveGateDeliveryTest fails if the registration skips the gate.
  RUNTIME CLASSPATH (:relay, :sync): quartz alone moves. With the store at fec452107fe8 the graph
    showed `com.vitorpamplona.quartz:quartz:2.7.3 -> 2.8.0`, the force winning; the store at
    7e05038862db (vespaEventStore) names 2.8.0 itself, and no arrow is left.

Prev 2.7.3 = com.vitorpamplona.quartz:quartz from Maven Central, tag v2.7.3 (fbe0912), 81 commits over v2.4.0.
What this relay reaches:

  RELAY URLS ARE THE APP'S CALL (quartz c1e23a7). isLocalHost now covers 100.64.0.0/10 (CGNAT,
    Tailscale), single-label hosts, .lan/.home/.home.arpa/.internal/.intranet/.localdomain and
    IPv4-mapped IPv6, and quartz adds isDialableFromOthers, the policy for a url found in someone
    else's data. RelayUrlCache.decide, which every discovery read goes through and which only ever
    reads other people's relay lists, moves from isLocalHost to it: it also refuses documentation,
    benchmarking and multicast literals and names that cannot be a host (`wss://wss/nos.lol`).
    Measured on production's 49,184 relay-list urls: 305 Tailscale addresses had been dialled and
    graded `silent`, 456 single-label and local-suffix hosts graded `dead`; none is a candidate now.
    The urls this deployment declares itself (sync.conf `urls`) are never filtered, as before.
  PARSERS KEEP LOCAL RELAYS; the filtered accessors (readRelaysNorm, writeRelaysNorm, the DM and
    KeyPackage relays()) are deprecated and keep filtering until 3.0.0. Nothing here calls them:
    discovery reads raw tags through RelayDiscovery.
  CHEAPER LIVE FAN-OUT (4f7f84d, 2e83e22; written against this relay's measurements,
    docs/live-feeds.md). FilterMatcher matches kinds without boxing the event's kind; FilterIndex
    returns a lone bucket's subscriber set uncopied instead of a fresh LinkedHashSet per event; and
    LiveFrameSink hands a live EVENT frame to a sink as its prefix and the event's body, one String
    instance across every subscription, which NativeWebSocket encodes once per event loop. Together
    about a fifth off the relay's user CPU per live frame at 12,000 feeds.
  Inert here: drss.io kinds and the kind-30054 split (the store's own pin note).
  RUNTIME CLASSPATH (:relay, :sync): quartz alone moves. With the store at 493fe01d9ea7 the graph
    showed `com.vitorpamplona.quartz:quartz:2.4.0 -> 2.7.3`, the force winning; the store at
    fec452107fe8 (vespaEventStore) names 2.7.3 itself, and no arrow is left.
  SEARCH: the drss.io kinds, the kind-30054 split and the napplets' source url move the
    derivation; the reindex list is in docs/migrations.md.

Prev 2.4.0 = com.vitorpamplona.quartz:quartz from MAVEN CENTRAL: the same code as c63c35ca76 (below), which
is tag v2.4.0 (git rev-parse v2.4.0^{commit} = c63c35ca7629), published by quartz's release workflow.
The first quartz this relay takes from a release rather than a JitPack commit:

  A RELEASE VERSION ORDERS. The note at the top of this file is about JitPack hashes; a Central
    version is a real version, so a conflict would resolve to the higher one meaningfully. The force
    stays anyway (build-logic), so nothing transitive can move it.
  JITPACK'S QUARTZ GROUP IS SUBSTITUTED, NOT EXCLUDED. Central's group is com.vitorpamplona.quartz;
    JitPack's was com.github.vitorpamplona.quartz. Different groups are different MODULES, so a
    graph naming both holds two copies of every quartz class and no version conflict ever fires.
    The store at 343926b68850 still named JitPack's c63c35ca76, so build-logic maps that group's
    quartz and quartz-jvm onto Central's (dependencySubstitution); with it the graph read
    `com.github.vitorpamplona.quartz:quartz:c63c35ca76 -> com.vitorpamplona.quartz:quartz:2.4.0`,
    one quartz jar per process. The store at 493fe01d9ea7 (vespaEventStore) names Central's itself,
    so the substitution now maps nothing and stays as the guard.
  settings.gradle.kts stops routing quartz to JitPack: it serves the store alone.
  RUNTIME CLASSPATH (:relay, :sync): identical to c63c35ca76's apart from quartz's coordinates (the
    Central POM names the same dependency versions).

Prev c63c35ca76 = vitorpamplona/quartz v2.4.0 (main @ 2026-10-27, the merge of quartz#38), a descendant of
4be44f71c0 (below): 72 commits. What this relay reaches:

  ONE JSON ENGINE: KITE (quartz d445157, BREAKING upstream). Jackson, JacksonMapper and JsonEngine
    are gone; every frame, event, filter and id preimage is read and written by Kite in both
    processes. So QUARTZ_JSON_ENGINE is removed (a value still set is ignored, configuration.md) and
    with it the Kite audit, whose rescue and cross-check were Jackson's reading: its frames were
    the trial's evidence, and the trial is over. A deployment that ran the old default, Jackson,
    now runs Kite: the same events, ids, answers and cursors on valid input (the 65,050-frame
    comparison below); on malformed input Kite refuses what Jackson coerced (the differences below).
  CONTROL CHARACTERS IN LOWERCASE HEX (79f1802). Kite kept Jackson's uppercase `\u00XX` in the id
    preimage, so an event whose content or tags hold, say, U+001B got an id no other client computes
    and was refused as a bad id; the lowercase every other implementation writes is now the one
    computed, and those events verify.
  THE PAGER'S IDLE CLOCK STOPS WHILE OUR HOOK RUNS (quartz#32, #33). A walk whose onEvent is parked
    on a full ingest queue is no longer ended as an idle relay, nor a reconcile whose hand-off waits
    on a full download pipeline; the sync's pause (docs/decisions/visit-pool.md) is now the fallback
    it was written to become. receiveWithinIdle also takes an already-queued item before arming a
    timer (82805a9): one timeout coroutine fewer per reply on a busy stream.
  RELAY CLIENT AND SERVER FIXES: a reconnect request debounced with others is merged rather than
    replaced, a stale desired-relay snapshot is never emitted last, a publish retry redials only the
    relay that hung up, ParallelEventVerifier's counters are visible across threads; the server
    delivers an event accepted mid-replay once (RelayServerBase), and a live negentropy index that
    outgrows its serve cap is dropped instead of held.
  Inert here: the PressStr kinds (33953, 34609, 39731) are new searchable kinds for the store
    (its own pin note: reindexFullTextSearch(listOf(33953, 34609, 39731))); NIP-09/17/22/46/92
    fixes in APIs this relay does not call; Marmot and cordn moved out (mls leaves).
  RUNTIME CLASSPATH (:relay, :sync): jackson-databind, jackson-annotations and mls 1.0.0 leave;
    jackson-core falls from 2.22.4 to 2.22.0, the version the Vespa feed client declares, now its
    only user; crypto-kmp 1.0.0 -> 2.1.0. With the store at b8984b0d0851 its quartz pin
    (dfe281430a) showed `-> c63c35ca76`, the force winning; the store at 343926b68850 (below) names
    c63c35ca76 itself, and no arrow is left. The store's integration gate ran against this commit.

Prev 4be44f71c0 = vitorpamplona/quartz main @ 2026-10-23 (the merge of quartz#15), a descendant of dfe281430a
(below). What this relay reaches:

  KITE, QUARTZ'S OWN JSON ENGINE, OPT-IN (quartz#4, #7-#13). JsonEngine.current picks the code that
    reads and writes every frame, event, filter and id preimage; Jackson stays the default. Both
    processes set it from QUARTZ_JSON_ENGINE (common/util/QuartzJsonEngine.kt) before anything parses.
    Tested here before a deploy turns it on: the whole suite under each engine (1,632 tests, the same
    results); 65,050 distinct EVENT frames off search.brainstorm.world, nos.lol, damus and primal read
    to the same events, written to the same bytes and verified the same way by both; the relay's answers
    to a 34-ask battery (REQ, COUNT, NIP-50, malformed frames) byte-identical over one frozen store; the
    mirror's band file written under one engine resumed under the other with the same keys; a NIP-77
    audit against search.brainstorm.world verified under Kite. Kite read that corpus 2.7x faster.
    Where they differ, on malformed input only: Kite refuses a non-string `content` or `pubkey` Jackson
    coerces, and matches an event key by its length and first and last characters, so an extra key
    such as `comment` after `content` is read as the content and the event fails its id check where
    Jackson ignored it (no such key in 80,929 real events).
  JACKSON'S TAG READER IS STRICTER under either engine: tags that are not an array of arrays of
    scalars are refused instead of read past.
  NIP-19 REWRITTEN for speed (single-pass Bech32, in-place TLV), with fixes for TLV values over 255
    bytes, lone surrogates and non-hex keys.
  RUNTIME CLASSPATH (:relay, :sync): kotlin-stdlib 2.4.21, kotlinx-serialization 1.12.0, okhttp 5.5.1,
    jackson 2.22.4. The store's own quartz pin (dfe281430a) now shows `-> 4be44f71c0`: the force, winning.

Prev dfe281430a = vitorpamplona/quartz @ 2026-10-21, the first pin from Quartz's own repo: it left Amethyst
that day, so the coordinates move from com.github.vitorpamplona.amethyst:quartz to
com.github.vitorpamplona.quartz:quartz, and settings.gradle.kts's JitPack filter names the new group.
It is the first commit of vitorpamplona/quartz#6 (on main since its merge, 4a0fb57, whose only later change
is a test rename), over vitorpamplona/quartz#3. What this relay reaches:

  A FAILED CONNECTION NO LONGER DROPS THE OUTBOX (quartz#3). PoolEventOutbox.onCannotConnect answered
    every pending event as a refusal, and since amethyst#4589 any OK ends delivery, so a relay that
    restarted under RelayWriter lost its whole 2,000-event window: the fault test here (relay
    SIGKILLed mid-backfill, back in 5 s) stalled the mirror about 100 s, until those events failed
    "no response within timeout" and were re-fetched upstream (278 s to parity against 142 s with
    no fault). Now the events stay pending, are re-sent on the next connection, and are given up
    (onEventGaveUp, which publishStream settles as DISCONNECTED) only after two minutes unreachable.
  JITPACK BUILDS QUARTZ AGAIN (quartz#6). JitPack's builders point Maven Central at a Google mirror
    ($MAVEN_CENTRAL_MIRROR) that lags by days and had no crypto-kmp or mls-kmp 1.0.0, so no Quartz
    commit after the crypto split built there; its jitpack.yml now runs Gradle without the variable.
  EVERYTHING ELSE the relay or the store imports changed only its imports: the crypto primitives
    moved to crypto-kmp, MLS to mls-kmp, the chess engine to Amethyst (a tree diff of quartz/src
    between the pins, recorded with the store's pin).
  RUNTIME CLASSPATH (:relay): + com.vitorpamplona.crypto:crypto and com.vitorpamplona.mls:mls 1.0.0
    (MIT, Maven Central); - kchesslib, kotlinx-datetime. No new `->`: the ones on the graph
    (kotlin-stdlib -> 2.4.20, okhttp 5.4.0 -> 5.5.0, annotations) were there before.

SPELLED WITH 10 HEX DIGITS, as JitPack built it: com.github.vitorpamplona.quartz serves quartz and
  quartz-jvm at dfe281430a.

Prev e7f23068e0 = amethyst main @ 2026-10-21, the merge of vitorpamplona/amethyst#4591, whose two commits
are the only ones over 98089642eb (below) touching quartz/. What this relay reaches:

  NostrClient.keepConnected / releaseConnection: a relay held connected between bursts. RelayWriter
    holds its relay with it, in place of a subscription that matched no event; RelayWriterTest
    shows the socket surviving a 1.5s quiet signed in, and losing it without the hold.
  AN auth-required: NOBODY CAN ANSWER ENDS DELIVERY: it kept the event, and reset its retry budget,
    forever. Now only while an AUTH can land, and at most 10 times.
  publishStream OPENS ITS WINDOW AT ONCE ON AN OPEN SOCKET: no lone first event and its round trip
    per batch, which RelayWriter paid on every one.
  SEARCH DERIVATION, through the store: none; quartz/build.gradle.kts and amethyst's catalog are
  unchanged.

NO ARROW: the store at 46131c23b8e8 (below) names e7f23068e0 too.

DIRECTION: 98089642eb is a strict ancestor of this.
  git merge-base --is-ancestor 98089642eb e7f23068e0   # verified

Prev 98089642eb:

98089642eb = amethyst main @ 2026-10-20, the merge of vitorpamplona/amethyst#4589. 42 commits over
99d05ee122 (below) touching quartz/. What this relay reaches:

  AN OK, TRUE OR FALSE, ENDS AN EVENT'S DELIVERY TO THAT RELAY (#4589). The client outbox kept an
    OK-false event that was not invalid:/pow:/replaced:/deleted: until three refusals piled up,
    which only reconnects produce, so a publisher on a long-lived socket held every refused event
    for the life of the socket. RelayWriter (SYNC_INGEST=relay) is that publisher: 50 events the
    relay refused as a denied kind were all still in its outbox after their batch returned.
    auth-required: and a rate-limited: that states its back-off still stay pending.
  RELAY URLS ARE INTERNED AND NORMALIZE IDEMPOTENTLY (#4578): one NormalizedRelayUrl
    object per relay, which the pool, the bands and the roster all key on; equality is unchanged.
  THE PARSER STOPS INTERNING (#4583): ids, pubkeys and tag values parse as plain strings; Amethyst's
    cache interns what it keeps. Nothing here relied on identity.
  Also: Event.shareStrings (unused here), VerifyAndInsert checks for cancellation, in-house
  SHA-2/HMAC/AES for the native targets (JVM ids still hash through MessageDigest).
  SEARCH DERIVATION, through the store: none. nip50Search, relay.filters and tags have no diff in
  the range.

NO ARROW: the store then pinned, a40d97620920 (now inside b42e78695a8a, below), named 98089642eb too.

DIRECTION: 99d05ee122 is a strict ancestor of this.
  git merge-base --is-ancestor 99d05ee122 98089642eb   # verified

Prev 99d05ee122:

99d05ee122 = amethyst main @ 2026-10-17, the merge of vitorpamplona/amethyst#4522. 38 commits over
e5bdf1bd37 (below), 12 of them touching quartz/, all in the relay client and its OkHttp socket
(#4517, #4521, #4522). What this relay reaches, through peers (NostrClient over
BasicOkHttpWebSocket), sync's walks (RelayReads.page = fetchAllPages) and the monitor:

  A WALK LOSES NO EVENT WHEN ITS RELAY HANGS UP (#4517). Events of a page the relay dropped mid-way
    were skipped as already seen, and the socket's backlog was thrown away at the close: the
    socket now delivers every message received before the end (#4521), and a relay that hung up
    on a page it was serving is redialed at once.
  A FRESH CONNECTION REPLAYS ITS SUBSCRIPTIONS FIRST (#4521): what was sent while the socket was
    opening no longer races the replay, and a replaced socket's late EOSE no longer reaches the new
    session.
  AN EXCEPTION FROM A WALK'S onEvent REACHES THE CALLER (#4522); it was logged as an unparseable
    frame and the walk went on without the event. Sync's onEvent throws only on cancellation
    (IngestPipeline.submit absorbs a closed channel), so this changes nothing it does today.
  availableRelaysFlow EMITS (#4522): it held the pool's live key view and stopped emitting after
    the first relay. RelaySockets.close reads its value, which stays current.
  Also #4522: a tagsAll-only filter change is re-sent; fetchAsFlow/subscribeAsFlow stop copying
  per event; RelayStat counters are atomic. Unused here: EventCache (commons).
  SEARCH DERIVATION, through the store: none. nip50Search, nip01Core.store/core and relay.filters
  have no diff in the range.

NO ARROW: the store at 0aed31fda8e8 (below) names 99d05ee122 too, so every quartz line in all six
  modules reads it.
  ./gradlew :relay:dependencies --configuration runtimeClasspath | grep -E "quartz|eventstore"

DIRECTION: e5bdf1bd37 is a strict ancestor of this.
  git merge-base --is-ancestor e5bdf1bd37 99d05ee122   # verified

Spelled with 10 hex digits: `com.github.vitorpamplona.amethyst` serves quartz and quartz-jvm at
  99d05ee122.

LEXICOGRAPHIC: '99d0…' < 'e5bd…': would lose a conflict unforced; moot under force(libs.quartz),
  and with the store naming the same string there is no conflict.

Prev e5bdf1bd37, on this branch only (never on main): the merge of vitorpamplona/amethyst#4515.
60 commits over ce7f4db1b6, 21 of them touching quartz/. What this relay reached:

  EventIngest (#4510). LiveEventStore takes it instead of the concrete IngestQueue, which is how
    the relay's publishes reach IngestPipeline (RELAY_INGEST). IngestQueue implements it unchanged.
  OK FOR AN OVERSIZED EVENT (#4510). A frame over max_message_length got a NOTICE and no OK, so a
    publisher pipelining EVENTs waited each one out; it now gets `OK false invalid: … too large`.
  THE CLIENT POOL, reached by the mirror and the monitor (#4515). NostrClient no longer drops a
    relay from its pool on a stale sample of what it wants: that disconnected the socket under an
    EVENT just sent, whose OK never came (a one-at-a-time publisher stalled ~45 s per drop until
    the keep-alive redialed). And a relay that drops soon after its dial is redialed when its
    backoff ends, not at the next 60 s sweep. Also from #4514: listener and auth-responder
    registrations no longer lost under concurrency; fetchAsFlow completes on a refusal.
  NEGATIVE LIMITS (#4514, LimitsPolicy). `"limit":-1` is served like an absent limit (the
    default page) instead of reaching the store, where "no limit" would walk past max_limit.
  NIP-11 (#4514). A document with kind ranges in its retention or a fee above Int range parses
    instead of failing whole; the monitor reads other relays' documents.
  SEARCH DERIVATION, through the store. Additive: the OpenAgents kinds 30184 (extension listing),
    3184 (extension release) and 30180 (capability discovery) become searchable, read from their
    JSON bodies, their protocol-marker `t` tags kept out of the hashtag role. No kind already
    searchable extracts differently. Owed and written: docs/migrations.md ("OpenAgents kinds
    become searchable"). The cards (web/.../cards/openagents.js) came with #264.
  Unused here: publishStream / publishRawStream / publishRaw, fetchAllPagesResuming; the SQLite
  store's fixes in the range (this relay's store is Vespa).

(ce7f4db1b6 is a strict ancestor of e5bdf1bd37, as are 020e714858 and 96100f4309, this branch's
earlier pins.)

Prev 020e714858, on this branch only (never on main): the amethyst #4510 merge, the ingest
series above without #4514 and #4515.

Prev ce7f4db1b6 = amethyst main @ 2026-10-16, the merge of vitorpamplona/amethyst#4506: Open Markets
Prev 96100f4309200bca4a9cbacfa7bd4ab9bceaf1d1, on this branch only (never on main): the first
three commits of the #4510 series (EventIngest, OK false for an oversized EVENT, publishStream)
over main d7df3040; superseded by their merge above.


Quartz from JitPack (amethyst @ commit) — the Nostr protocol engine (RelayServerBase).

ce7f4db1b6 = amethyst main @ 2026-10-16, the merge of vitorpamplona/amethyst#4506: Open Markets
product collections (30405), shipping options (30406) and product reviews (31555), the kinds the
Conduit recommendation plan reads and the web cards (cards/market.js) render. 58 commits over
25a3f37c83, 5 of them touching quartz/: that series, an SNO (cyberspace) size-cap fix and a
dial-race test.

SCANNED PER PACKAGE THIS RELAY IMPORTS: none of them changes. What moves is reached through the
store and the parser:

  SEARCH DERIVATION. Additive: 30405, 30406 and 31555 become searchable (collection: title,
    summary, content; shipping option: title, carrier, content; review: content, catch-all),
    and no kind already searchable extracts differently in this range. 30405 and 30406 are
    tag-split in EventFactory: Shopstr's tagless encrypted carts and its escrow records on the
    same numbers parse as UnrecognizedKind30405Event / UnrecognizedKind30406Event, addressable
    (supersession and NIP-09 by `d` unchanged) and never indexed.
    Owed: docs/migrations.md ("Open Markets kinds become searchable"), which also carries the
    NIP-15 kinds the 25a3f37c83 entry missed.
  KindNames names the three kinds; StatsRollup's per-kind labels pick them up.

NO ARROW: the store at 28a6020ca1c4 (below) names ce7f4db1b6 too, so every quartz line in all six
  modules reads it. Before that store pin, 94aad0feea7e carried `quartz:68268da413 -> ce7f4db1b6`,
  checked safe then: all 124 quartz members its two jars reference resolved against
  quartz-jvm-ce7f4db1b6 (javap over every class in both jars, inherited members followed).

DIRECTION: 25a3f37c83 is a strict ancestor of this, as is 68268da413.
  git merge-base --is-ancestor 25a3f37c83 ce7f4db1b6   # verified, full-depth clone

LEXICOGRAPHIC: 'ce7f…' > '6826…' ('c' > '6'): would win the store's conflict unforced; moot under
  force(libs.quartz) regardless.

Prev 25a3f37c83 = amethyst main @ 2026-10-15, the merge of vitorpamplona/amethyst#4491. 781 commits
over 68268da413, 149 of them touching quartz/. Taken for the client's rate-limit work, which
the monitor's fold walks run through (see docs/decisions/aliases.md):

  NIP-01 BACK-OFFS (nostr-protocol/nips#2498). OK and CLOSED carry an optional params element;
    for `rate-limited:` it is the back-off in ms. Each BasicRelayClient owns a RateLimitGate fed
    every message before its listener and asked before every write, so a refused REQ, EVENT or
    COUNT is held and re-sent once the back-off passes, however it was sent, reconnects included.
  PAGED WALKS. fetchAllPages pages by page size, re-asks a throttled or suspiciously short page
    after a back-off (PageRetryBackoff), keeps a walk on one connection, and reads limit,
    throttle and concurrency notices apart. RelayReads is its one caller here.
  ONE-SHOT FETCHES. fetchAllWithHooks, the call under every AliasProbe page, re-asks a relay that
    refuses a filter's `limit` at the limit it states (up to 6 times) before ending it `closed:`.
    The probe's own FALLBACK_PROBE_PAGE retry now meets that refusal only once quartz gives up,
    and a limit refusal no longer reaches the shape ladder as a refused shape.

SCANNED PER PACKAGE THIS RELAY IMPORTS (42): what moves besides the client:

  SEARCH DERIVATION. Purely additive: 9 kinds become searchable (1624, 5128, 30024, 30031,
    30301, 30302, 33402, 36767, 38385) and no searchable kind extracts differently. The store
    calls SearchFieldExtractor at runtime, so new writes derive on arrival; a kind-scoped
    reindex is owed for what is stored, docs/migrations.md ("nine kinds become searchable").
  NIP-85. ServiceType gains GrapeRank's 30382:hops, :reporters and :muters; both example
    configs' 10040 scans name them (RouterConfExamplesTest pins the vocabulary).
  Relay side, additive: RelayServerBase.connect / RelaySession take a clientAddress,
    PolicyResult.Rejected and OK/CLOSED a params, and RateLimitPolicy / RateLimiter are new and
    unused here. Each signature gained a DEFAULTED parameter, which removes the old JVM
    overload; this relay is recompiled, and the store's two jars reference none of them (all
    107 quartz methods they call resolve against quartz-jvm-25a3f37c83, checked with javap).

DIRECTION: 68268da413 is a strict ancestor of this.
  git merge-base --is-ancestor 68268da413 25a3f37c83   # verified

ONE ARROW, TO THE PIN: the store (94aad0feea7e, its main) still names 68268da413, so its
modules carry `quartz:68268da413 -> 25a3f37c83`; `force(libs.quartz)` settles it, and the
binary scan above is why that is safe.

LEXICOGRAPHIC: '25a3…' < '6826…' ('2' < '6'): the losing direction, moot under force().

Prev 68268da413 = amethyst main @ 2026-10-06, THE STORE'S OWN PIN: vespa-eventstore 14d8c7eeed (below)
names it, and this line follows it so the graph carries one quartz. It is the hint-provider /
NIP-50 / tag-relationship series (amethyst 9c34a3bc..d0cbdaf0) plus its review follow-ups; not
amethyst's tip 3e8137ab4e, whose Crowdin-sync commits fail on JitPack (the store's note has the
detail). 515 commits over bf2fefc621, 134 of them touching quartz/.

SCANNED PER PACKAGE THIS RELAY IMPORTS (47 of them, all six modules): the relay server, its
policies and backend, NIP-11, NIP-42, NIP-65, NIP-77, NIP-86, NIP-98 and NIP-FE have NO diff in
the range. What does move:

  SEARCH DERIVATION. SearchFieldExtractor / SearchableKinds: 42 kinds become searchable and 19
    extract differently (the store's note lists both); DeletionRequestEvent (5) and
    RequestToVanishEvent (62) are SearchableEvents now, their reasons indexed — shouldVanishFrom
    is unchanged. EventFactory builds 31890 as FeedDefinitionEvent. All fed `search_*` columns:
    a re-feed is owed, docs/migrations.md ("66 kinds re-derived").
  Event.dTag() defers to AddressableEvent.dTag(). RouterRefusalSink, the one caller, asks it only
    for an addressable kind, where the two read the same `d` tag.
  RelayUrlNormalizer gains a STRICT normalizeHintOrNull for relay hints; normalizeOrNull, the
    lenient one every call site here uses (config, verdicts, relay lists), is unchanged.
  Client side, additive and unused here: RelayAuthenticator.reauthenticate(url), the pool's
    RelayReqRefusals. DeletionIndex's comparator stops comparing a pubkey to itself; unused here.

DIRECTION: bf2fefc621 is a strict ancestor of this.
  git merge-base --is-ancestor bf2fefc621 68268da413   # verified

NO ARROW: with the store on 14d8c7eeed every quartz line in all six modules reads 68268da413,
clearing the `quartz:fcd76d2075 -> bf2fefc621` the previous store pin carried.
  ./gradlew :relay:dependencies --configuration runtimeClasspath | grep -E "quartz|eventstore"

LEXICOGRAPHIC: '6826…' < 'bf2f…' ('6' < 'b'): the losing direction, moot with no conflict left
and `force(libs.quartz)` regardless.

Prev bf2fefc621 = amethyst main @ 2026-09-28, the merge of vitorpamplona/amethyst#4243 — SAME TREE as
its head cba4a2d990, which this pin held before the merge (`git diff cba4a2d990 bf2fefc621` is
empty; the merge's parents are 77cb10e and cba4a2d990). Two fixes this relay's contract IT
(RelayContractIT) found, over amethyst main 77cb10e (42 commits over fcd76d2075):

  NIP-62 MATCHES THE URL A CLIENT WRITES. RelayTag.shouldVanishFrom compared the tag to
    RELAY_URL's normalized form as a STRING, so `["relay","wss://host"]` never matched
    `wss://host/`: OK true, nothing deleted, the "vanished" events republishable. Now compared
    as NormalizedRelayUrl.
  A NIP-77 RECONCILE IS NOT A REQ PAGE. NEG-OPEN ran through the REQ policy hook, so
    LimitsPolicy stamped DEFAULT_LIMIT on it and a reconcile covered the newest 500 ids of its
    filter and called that the set. IRelayPolicy.accept(NegOpenCmd) now runs the REQ rules by
    default (LensRequiredPolicy governs NEG-OPEN unchanged) and LimitsPolicy leaves the page
    limits out: NEG_MAX_SYNC_EVENTS (1,000,000) is the one bound, answered with NEG-ERR.

THE REST OF THE RANGE, for this relay: relay-server additions (EOSE completeness hints,
EventCommandHandler, RelaySession for them, #4238's kind-not-allowed narrowing) and NIP work the
relay does not serve. No searchable kind's indexableContent moves (the diff has none), so
nothing is re-derived and no re-feed is owed.

DIRECTION: fcd76d2075 and cba4a2d990 are both strict ancestors of this.
  git merge-base --is-ancestor fcd76d2075 bf2fefc621   # verified
  git merge-base --is-ancestor cba4a2d990 bf2fefc621   # verified

ONE ARROW, TO THE PIN: the store (ff54c9beb1 -> 5379e572dc below) still names fcd76d2075, so
its modules carry `quartz:fcd76d2075 -> bf2fefc621`; `force(libs.quartz)` settles it and the
store calls nothing the range changes (full build, archTest and the contract IT ran on the
identical tree as cba4a2d990).

LEXICOGRAPHIC: 'bf2f…' < 'fcd7…' ('b' < 'f'): the losing direction, moot under force().

Prev fcd76d2075 = amethyst main @ 2026-09-27, the merge of #4231 (39 commits over a53cafd577;
quartz/ moves in nipFERelayOverHttp, RelaySession, NIP-49 and a new Bech32Transcription, the
rest is app, geode and translations). MOVED FOR THIS RELAY: NIP-FE was simplified to the text at
https://nostrhub.io (kind 30817, d=nip-fe-nostr-over-http), and quartz's handler follows it:

  ONE ENDPOINT, WHOLE FRAMES. A request is a POST to the relay's URL whose body is one client
    frame as sent on the socket (`["REQ","q1",{...}]`, COUNT or EVENT), and the answer is the
    socket's own frames, subscription id included. /req, /count, /event and the id stripping are
    gone; HttpRelayRequest has no command, HttpRelayCommand no paths.
  ONE PARSE. The handler parses the frame once (fromJsonToCommand) to refuse what HTTP does not
    carry and to know what ends the answer, and hands text and command to the new
    RelaySession.receive(text, parsed), which still runs acceptMessage on the text.
  REFUSALS BEFORE A COMMAND RUNS ARE A NOTICE LINE (400/413/429/503); a refused NIP-98 token is
    the command's own refusal (CLOSED for REQ/COUNT, OK false for EVENT), 401.
  NIP-86 SHARES THE URL, told apart by `Content-Type: application/nostr+json+rpc`; this relay's
    relayPosts does the split, geode's KtorRelay the same.
  The client side (HttpRelayClient, HttpRelayTransport, OkHttpRelayTransport) is new and unused here.

THE STORE MOVED WITH IT (vespa-eventstore #153, 9522ee0768 below), for the graph's sake only:
neither its store nor engine jar references a class in any package the range touches (scanned),
so e62745df71 ran on this jar too, with the arrow below.

DIRECTION: a53cafd577 is a strict ancestor of this.
  git merge-base --is-ancestor a53cafd577 fcd76d2075   # verified

LEXICOGRAPHIC: 'fcd7…' > 'a53c…' ('f' > 'a'), and `force(libs.quartz)` settles it regardless.
NO ARROW: with the store on 9522ee0768 every quartz line in all six modules reads fcd76d2075. For
one commit (e6a71f2) the store still named a53cafd577 and five modules carried
`quartz:a53cafd577 -> fcd76d2075`, an arrow TO the pin, which #153 cleared.
  ./gradlew :relay:dependencies --configuration runtimeClasspath | grep -E "quartz|eventstore"

Prev a53cafd577 (2026-09-27, #4214: NIP-FE's review fixes; the relay's HTTP commands moved onto
quartz's HttpRelayHandler, NIP-98 signing the session in through authenticateByTransport and the
policy chain, MultiAddressAuthPolicy overriding authorizeTransport).
Prev ec16988e3a (2026-09-27, #4222: a stale replaceable is `replaced:` / OK
false again, which this relay's store had never left; #4215 re-derives three
kinds' search fields, see docs/migrations.md).
Prev 28bf170f92 (2026-09-26, PR #4212: NIP-FE's engine half, SessionSink and
receive(Command); 110 event classes renamed to their NIP names, which moved the
store pin with it; the engine acks `duplicate:` with OK true; 142 -> 150
searchable kinds; jackson-module-kotlin, and with it kotlin-reflect, left the
classpath).
Prev a8e8778265 (2026-09-10, PR #4069: the searchable set 133 -> 144 by that
note's count, SearchableEvent's read path, the allocation-free FilterMatcher).
```

## `vespaEventStore` (versions)

```text
ca0529cd32a8 = vespa-eventstore main @ 2026-12-23, the merge of PR #248, one change over 19557f29f9f4 (below); its tree
is the PR head's (278c7c2be952), byte for byte (`git diff --quiet 278c7c2be952 ca0529c`). It adds `eraseAuthor`, which erases one author in
batches, releasing the writer locks between them and naming each batch before it goes. No schema, services.xml, query
profile or bundle change, so nothing to redeploy and no reindex; no new setting.
GATED HERE on that same tree, as 278c7c2be952, 2026-12-23: `-Pintegration` against real Vespa, 68 tests, 0 failures, 2 skipped
(StagingCorpusIT, FuzzParityIT), EraseAuthorIT among those that ran.

19557f29f9f4 = vespa-eventstore main @ 2026-12-10, the merge of PR #247, over 9f7b464d75cf (below), which it descends
from (`git merge-base --is-ancestor 9f7b464d75cf 19557f29f9f4`); its tree is the PR head's (9d038c8), byte for byte
(`git diff --quiet 9d038c8 19557f2`). Through JitPack's lowercase spelling, as the pins below (the POM and both jars
fetched); its POM names quartz-jvm 2.35.0, the relay's own pin. No schema, services.xml, query profile or bundle
change, so there is nothing to redeploy and no reindex. One new store setting, `VESPA_RECOVERY_SETTLE_SECS` (default
120, `0` off; listed in configuration.md). What it changes for the relay, both measured on a two-node Vespa 8.763.13
in Docker by killing and stopping one content node:
  - A node dying: for 70 ms to about 1 s Vespa answers HTTP 200 with the live node's hits, a coverage hole and a
    code-10 `Backend communication error`. REQs (and profile search) that took that moment were CLOSED; they are now
    served the live node's events with the `partial:` notice, booked `errors` "served" in `DegradedReads`. Strict
    reads still refuse it. Trial: all 107 REQs in the error second served, 0 of ~1,560 closed.
  - A node rejoining after writes landed while it was out: every answer reported coverage 100 with no degraded
    block while the rejoined node's documents were not yet active (19.5 to 27.5 s on ~44k documents a node), so a
    COUNT or a write's checks decided from a short count. The first whole answer over more nodes than the outage's
    answers now opens a window of `VESPA_RECOVERY_SETTLE_SECS`: strict reads, writes included, refuse with
    `settling`, REQs are served marked partial, and `DegradedReads` gains a `settling` row. So a node outage keeps
    EVENTs refused about two minutes past the node's return, and the trust drain and snapshot walk retry through it.
    A process started after the node was back, inside the window, is not guarded.
  Gated: the store's `:benchmark:test -Pintegration` on 19557f2 itself passed (35 min, 67 tests
    over 45 classes, 0 failures) with every IT but the two that need external inputs (`FUZZ_VESPA_URL`,
    `STAGING_CORPUS`). CI on 19557f2: `lint`, `build` and `integration` passed. The PR head passed the store's full
    `test -PwarningsAsErrors=true` (1,411 engine and store tests) and the two Docker trials above.

9f7b464d75cf = vespa-eventstore main @ 2026-12-09, the merge of PR #246, over d1b569c3f31c (below), which it descends
from (`git merge-base --is-ancestor d1b569c3f31c 9f7b464d75cf`); its tree is the PR head's (71f3375), byte for byte
(`git diff --quiet 71f3375 9f7b464`). Through JitPack's lowercase spelling, as the pins below (the POM and both jars
fetched); its POM names quartz-jvm 2.35.0, the relay's own pin. No schema, services.xml, query profile or bundle
change, so there is nothing to redeploy and no reindex, and no new setting. What it changes for the relay (#245):
  - A limit-less read the deployed hits cap (`maxHits` / `VESPA_UNBOUNDED_HITS`, 100,000 on staging) cuts is read in
    pages under the cap instead: a `complete` one (the trust drain's derive fetch, which failed every round on a chunk
    of 145,562 cards) with its walked ids held to the engine's count, and any one the id walk serves in its order (no
    terms, unranked or recency) without that check. `search.complete.paged` / `search.paged` tick once a read.
  - A ranked or searching limit-less read the cap cuts is still served the cap, and is booked: `search.cut` ticks and
    `DegradedReads` (the pulse's degraded reads, `/trust.json`) gains a `hits-cap` row, or `sized-short` where an
    uncapped read ran out of re-asks.
  - Under a cap above 10,000, a read that pages is asked at 10,000 first, then at its count: one matching between
    10,000 and the cap takes two queries where it took one.
  Gated: the store's `:benchmark:test -Pintegration` on 2741f7e, whose engine and store sources 9f7b464's are (`git diff
    --stat 2741f7e 9f7b464` names only the new IT and AGENTS.md), passed with every IT but the two that need external
    inputs (`FUZZ_VESPA_URL`, `STAGING_CORPUS`); the new `HitsCapPagingIT` (`maxHits` 50, two content nodes) passed
    on 71f3375's tree and fails with the paging disabled. CI on the PR head and on 9f7b464: `lint` and `build` passed,
    `integration` was still running when pinned.

d1b569c3f31c = vespa-eventstore main @ 2026-12-09, the merge of PR #244, over e4b3c10db1bd (the merge of PR #243, pinned
by b9369da without an entry here), which it descends from (`git merge-base --is-ancestor e4b3c10db1bd d1b569c3f31c`);
its tree is the PR head's (4824c38), byte for byte (`git diff --quiet 4824c38 d1b569c`). Through JitPack's lowercase
spelling, as the pins below; its POM names quartz-jvm 2.35.0, the relay's own pin. No schema, services.xml or bundle
change; the query profile (`default.xml`) gains a comment and nothing else, so there is nothing to redeploy and no reindex,
and no new setting. What it changes for the relay:
  - A read with no limit never asks Vespa for `hits=2147483647`, which killed the query container on two or more content
    nodes ("Requested array size exceeds VM limit"). It asks 10,000, then the size the engine counted plus an eighth
    (`search.sized.reask` ticks once a read). Requests up to 1,000,000 hits are sent as asked.
  - A ranked REQ no longer fails before reading while a node is down and the provider map is cold: `liveGate` no longer
    resolves lenses up front.
  - `explainTrust` honors `AcceptPartial`, which `/trust/explain` now passes (#366).
  Checked on a two-content-node Vespa 8.763.13 in Docker, with the relay built against 4824c38 and every `/search/`
  request's `hits` logged: the largest was 20,064, healthy, with a node down and recovered, and the query container never
  restarted; a raw `hits=2147483647` curl still crashed it.
  Gated: on 4824c38, whose tree d1b569c is, CI's `lint`, `build` and `integration` (`:benchmark:test -Pintegration`)
    passed.

c82db7522b62 = vespa-eventstore main @ 2026-12-06, the merge of PR #241, over bfa7992ce787 (below), which it descends
from (`git merge-base --is-ancestor bfa7992ce787 c82db7522b62`); its tree is the PR head's (4bdbcce), byte for byte
(`git diff --quiet 4bdbcce c82db75`). Through JitPack's lowercase spelling, as the pins below; its POM names
quartz-jvm 2.35.0, the relay's own pin, so `force(libs.quartz)` has no lower quartz to lift. No bundle, schema or
deploy-time change (no .sd, services.xml or app-package file moves); no new setting. The store's change is its quartz
bump, 2.34.0 -> 2.35.0, which moves nothing in what it indexes: no kind joins or leaves the searchable set and no
extractor reads a field differently, so there is no migration and no reindex. Quartz's SQLite store, which the
store's benchmark compares against, moves to quartz's nonWebMain unchanged and is still in quartz-jvm.
  Gated: on 4bdbcce, whose tree c82db75 is, CI's `lint`, `build` and `integration` (`:benchmark:test -Pintegration`)
    passed.

bfa7992ce787 = vespa-eventstore main @ 2026-12-04, the merge of PR #239, over fe5a58101f22 (below), which it descends
from (`git merge-base --is-ancestor fe5a58101f22 bfa7992ce787`); its tree is the PR head's (7de9b3f), byte for byte
(`git diff --quiet 7de9b3f bfa7992`). Through JitPack's lowercase spelling, as the pins below; its POM names
quartz-jvm 2.34.0, the relay's own pin, so `force(libs.quartz)` no longer has a lower quartz to lift. No bundle, schema
or deploy-time change (no .sd, services.xml or app-package file moves); no new setting. The store's change is its
quartz bump, 2.28.0 -> 2.34.0, and what that moves in what it indexes:
  MUTE SETS (#239): kind 30029, a NIP-51 mute set, is searchable on its title and description; its `t` tags (hashtags
    to mute) take no hashtag role and its `word` tags are never indexed. Quartz found no relay holding a 30029, so no
    reindex is needed; a deployment that holds some indexes them after a kind-scoped reindex of 30029
    (REINDEX_FTS_KINDS=30029 with REINDEX_FTS_ON_START; docs/migrations.md).
  EMOJI BADGES (#239): an `emoji` tag whose shortcode breaks NIP-30's ASCII alphabet or whose url is not an image no
    longer declares a badge, so its `:run:` indexes as the words it is. New writes only.
  Gated: on 7de9b3f, whose tree bfa7992 is, CI's `lint`, `build` and `integration` (`:benchmark:test -Pintegration`)
    passed; a local integration run there was 66 tests, 1 failed, 2 skipped, the failure BadgeTermIT's first feed
    refused with "No storage nodes available" under a concurrent build, which passed alone.

fe5a58101f22 = vespa-eventstore main @ 2026-12-01, the merge of PR #238, over 356e75786b2e (below), which it descends
from (`git merge-base --is-ancestor 356e75786b2e fe5a58101f22`); its tree is the PR head's (c5dbeb1), byte for byte
(`git diff --quiet c5dbeb1 fe5a581`). Through JitPack's lowercase spelling, as the pins below. The store changed no
dependency, so quartz stays 2.28.0. No bundle, schema or deploy-time change (no .sd, services.xml or app-package file
moves); no new setting. Engine-only change: VespaEventIndex (docs/upgrading.md):
  RERUN READS DOCUMENTS (#238): an id-first recency read (over 200 rows) whose match-phase answer must be rerun exact
    now has that rerun ask for documents, so no hydration follows: one sequential query fewer. Only for a one-band read
    (limit <= 2,000) carrying no earlier speculative attempt's rows, a rerun of at most 2,500 hits, and a FULL first
    answer whose limit-th hit is newer than its oldest second (a heuristic: a page a node's cut misjudged reads its
    documents for nothing and is completed as before; its shape then keeps ids). A streamed REQ's 2,000-row head is the
    read it was for. Local, one Vespa node, the 4.3M-event corpus, 50 ms added per Vespa query, two alternating rounds
    of 3 runs: first event 0.23-0.29 -> 0.16-0.18 s, 20k cards 1.24-1.53 -> 1.19-1.22 s, 100k cards 2.88-3.22 ->
    2.82-2.97 s, content-node CPU the same or lower; 23 REQ cases matched id for id, in order. Not measured on a
    deployment, and a read whose match set stays under the profile's depth on every node never reruns, unchanged.
  Gated: #238 merged while CI's jobs were still running on its head. On fe5a5810 itself `lint` and `build` passed;
    `integration` (`:benchmark:test -Pintegration`) was still running when this pin was written (actions run
    46769721243): PENDING. ./gradlew check here is green against the JitPack jars: 1,949 tests, 0 failed, 2 skipped.
    :relay:dependencies resolves the store and engine at fe5a58101f22 and quartz at 2.28.0, with no `->` on either.

356e75786b2e = vespa-eventstore main @ 2026-12-01, the merge of PR #237, over 0bbdda555ade (below), which it descends
from (`git merge-base --is-ancestor 0bbdda555ade 356e75786b2e`); its tree is the PR head's (06d9408), byte for byte
(`git diff --quiet 06d9408 356e757`). Through JitPack's lowercase spelling, as the pins below. The store changed no
dependency, so quartz stays 2.28.0. No bundle, schema or deploy-time change (no .sd, services.xml or app-package file
moves); one new setting, VESPA_STREAM_READS (default on). Engine and store changes: VespaEventIndex, EventIndex,
MeteredEventIndex, EventYql, VespaResponses, ClientTuning; EngineTuning, NostrSemanticsStore and the decorators
(docs/upgrading.md):
  STREAMED REQS (#237): a termless recency REQ filter with a limit (anonymous or recency-gated) is handed on as it is
    read (EventIndex.rawStream): the first min(limit, 2,000) rows by the ordinary read, the rest by the NIP-77 cursor
    walk, each page hydrated while the next is read; several such filters stream into bounded lanes merged newest
    first, each event once. A REQ with any other filter reads whole, as before. Local, one Vespa node, a 150,000-card
    corpus, medians of 7 runs: a 100,000-card page's first event 80-90 ms (was the whole page), whole page 1,830 ms
    (was 3,760) with include:spam and 1,850 ms (was 2,125) signed in; signed-in 5,000 and 20,000-card pages slower in
    total, 270 ms (was 215) and 600 ms (was 490). 23 REQ cases matched the previous store id for id, in order. An
    engine error mid-page now reaches the relay after some rows, always a prefix of the answer.
  DECODER: a relevance Vespa writes as the string "-Infinity" (seen past ~19,700 hits of a recency_gated_exact page)
    no longer fails the read; the same kotlinx switch admits NaN, not seen from Vespa.
  Gated: #237 merged while CI's `build` and `integration` were still running on its head; all four jobs then passed
    on 356e7578 itself (actions run 46697013013): `lint`, `build`, and `integration` (`:benchmark:test -Pintegration`
    against real Vespa, 16:55-17:40 UTC, 45 m; an all-skipped run takes seconds, so the ITs ran). The job prints no
    per-test counts and uploads no reports, so the counts are not recorded here. ./gradlew check here is green
    against the JitPack jars: 1,949
    tests, 0 failed, 2 skipped (counted from this run's test-results). :relay:dependencies resolves the store and
    engine at 356e75786b2e and quartz at 2.28.0, with no `->` on either.

0bbdda555ade = vespa-eventstore main @ 2026-11-30, the merge of PR #236, over 8929a2fd2134 (below), which it descends
from (`git merge-base --is-ancestor 8929a2fd2134 0bbdda555ade`); its tree is the PR head's (4d26ab8), byte for byte
(`git diff --quiet 4d26ab8 0bbdda55`). Through JitPack's lowercase spelling, as the pins below. The store changed no
dependency, so quartz stays 2.28.0. No bundle, schema or deploy-time change (no .sd, services.xml or app-package file
moves); no new setting. Store-only changes: NostrSemanticsStore, WriteLocks, TrustProjection, ProjectionLedger,
ProviderRefresher, a new ingest/CrossPathIds (docs/upgrading.md):
  TRUST GATE ALONE (#236): a kind-30382 card or kind-10040 list commits under the trust gate without `writes`, where it
    held `writes` for its whole commit (marker write-ahead, card puts, cell updates, marker clear) and a plain insert
    waited for any card commit in flight. Shown in memory (CardCommitLockTest: a plain insert and batch time out at
    5 s behind a parked card before, complete after); the share of production's burst-time ingest stall it was is
    NOT measured, and the lock panel after the deploy is what says. The expiry sweep's and reindex's trust passes and
    the provider refresher take the gate alone too; kinds 5/62, filter deletes, mixed batches, transactions keep both.
    Plain-only writes pass through the projection with no commit (no ledger work). lock.providers.* is gone.
  SAME-ID GUARD: the store never checks ids, and this relay stores events from TRUSTED sync streams unchecked
    (stream.trusted). Two different events under one id, one a card/list and one not, offered at once are no longer
    ordered by one lock; the second is refused as Failed(`error: insert failed`) instead of overwriting the first.
    Each new store test was verified to fail without its fix.
  Gated: #236 merged while CI's `build` and `integration` were still running on its head; both then passed on
    0bbdda55 itself (actions run 46475936791): `:benchmark:test -Pintegration` against real Vespa in 41 m 25 s (an
    all-skipped run takes seconds, so the ITs ran), then VespaParityIT and FilterMatrixIT again on two author-shard
    clusters. The job prints no per-test counts and uploads no reports, so the counts are not recorded here.
    ./gradlew check here is green against the JitPack jars: 1,964 tests, 0 failed, 2 skipped.

8929a2fd2134 = vespa-eventstore main @ 2026-11-27, the merge of PR #235, over 406b7466 (the merge of #234, over
e08c9bd0943b (below), which it descends from: `git merge-base --is-ancestor e08c9bd0943b 8929a2fd2134`); its tree is
the PR head's (d0382dde), byte for byte (`git diff --quiet d0382dde 8929a2fd`). Through JitPack's lowercase spelling,
as the pins below. Every module resolves one quartz, 2.28.0, as at e08c9bd0943b, with no `->` on quartz or the store.
No bundle, schema or deploy-time change (no .sd, services.xml or app-package file moves); no new setting. Only
engine/client changes: VespaHttp, VespaBatchFeed, VespaEventIndex (docs/upgrading.md):
  WRITER LOCK (#234, #235): a send under the store's writer lock (WriterLockHeld) asks once on a 5xx or a transport
    failure, where it retried three times over 3 s with every other writer queued behind it; a 429 is asked again
    after 50, 100 and 150 ms. A batch-feed POST under the lock names ?timeout=5s and is given up on after 11 s plus
    one second per 10 MB of body (it named no timeout, so BatchFeedHandler waited its 30 s default, with no client
    bound). The feed-client fallback under the lock waits 5 s plus 2 ms per document of its chunk, at most 30 s; a
    parked or absent batch path keeps 30 s, as the feed client is then the write path. Outside the lock nothing
    changes. Mock engine (WriterLockRetryHoldTest): a second writer behind a 503'd batch POST waited 3,060-3,067 ms
    before, 59 ms after. Each new store test was verified to fail without its fix.
  Gated: the store's integration gate passed on d0382dde, whose tree 8929a2fd is, against vespaengine/vespa:latest:
    66 tests, 0 failed, 2 skipped (StagingCorpusIT, which needs an export; FuzzParityIT, which needs FUZZ_VESPA_URL).
    ./gradlew check here is green against the JitPack jars: 1,949 tests, 0 failed, 2 skipped.

e08c9bd0943b = vespa-eventstore main @ 2026-11-27, the merge of PR #233, over db3b32a9df94 (below), which it descends
from (`git merge-base --is-ancestor db3b32a9df94 e08c9bd0943b`); its tree is the PR head's (70e3a2a4), byte for byte
(`git diff --quiet 70e3a2a4 e08c9bd0`). Through JitPack's lowercase spelling, as the pins below. Every module resolves
one quartz, 2.28.0, as at db3b32a9df94. The PACKAGE CHANGES (services.xml gains `<search><chain id="lean">`), so the
first boot redeploys it, live; no schema change, one new setting, `VESPA_LEAN_CHAIN` (docs/upgrading.md):
  LEAN CHAIN: a text-free `select` read on one content cluster names the package's `lean` search chain, which inherits
    `content`'s own chain (no federation, which copied every query to fan it out to its one source) and excludes the
    15 searchers only query text needs. YQL and sharded stores never use it; a package without it answers 400 and the
    store reads on the default chain, parking the chain for five minutes. Profiled under REQ load through this relay,
    federation was 13% of the query container's CPU and those searchers ~15%. Through this relay, the same package
    with and without the chain, alternated, two rounds, nostr-bench req --limit 10: 200 clients 2,202 / 2,164 / 1,904
    / 2,082 -> 2,316 / 2,388 / 2,300 / 2,262 REQ/s (+11%), 1,000 clients 2,115 / 2,042 / 2,017 / 2,177 -> 2,305 /
    2,238 / 2,251 / 2,257 (+8%), the query container's CPU per REQ 638-738 -> 541-570 us (-18%). Vespa's own query
    metrics stop counting these reads; the relay's pulse counts them itself.
  Gated: the store's integration gate passed on 70e3a2a4, whose tree e08c9bd0 is, against vespaengine/vespa:latest:
    66 tests, 0 failed, 2 skipped (StagingCorpusIT, which needs an export; FuzzParityIT, which needs FUZZ_VESPA_URL).
    SelectQueryIT there reads every shape on the lean and the default chain and requires the same ids in the same order.
    ./gradlew build here is green against the JitPack jars: 1,933 tests, 0 failed, 2 skipped. A boot against a running
    Vespa deployed the package live (config generation 18), the lean chain answered, and 50 nostr-bench readers ran
    with no error and no chain refusal.

db3b32a9df94 = vespa-eventstore main @ 2026-11-27, the merge of PR #232, over ddc6472237a9 (below), which it descends
from (`git merge-base --is-ancestor ddc64722 db3b32a9`); its tree is the PR head's (0edc128f), byte for byte
(`git diff --quiet 0edc128f db3b32a9`). Through JitPack's lowercase spelling, as the pins below. Every module resolves
one quartz, 2.28.0, the store's own request, so the runtime classpath carries no `->` on quartz or the store. No
bundle, schema or deploy-time change (no .sd, services.xml or app-package file moves); no new setting.
  READS (#232): a search answer past STRING_DECODE_MAX_BYTES (192 KB) is decoded by kotlinx's stream decoder again;
    #228's byte-level split took every DM and Concord page here, whose events carry kilobytes of ciphertext, and ran
    14x kotlinx's stream on 500 gift wraps (1 MB: 23.9 ms against 1.7 ms). Two bench runs each of this relay at
    74b0082e (store ddc64722) against a13c2483 (store 1475ada0) read DM inboxes 11% slower, DM catch-up 16%, Concord
    pages 13%, Concord paging 23%, beyond each run pair's spread. A hit's `tags` string, on the typed paths (search,
    sync, hydrate, version reads), is read by Quartz's Kite reader instead of a kotlinx JSON tree (2-6x per hit);
    REQs read `tags` raw and never parse it. Through this relay at 74b0082e built against #232's head, one run on
    the same bench: DM inbox 127 -> 151 req/s, DM catch-up 194 -> 236, Concord paging 57 -> 77, and +12.7% over all
    24 workloads (geometric mean) against 74b0082e on ddc6472237a9.
  Gated: the store's integration gate passed on 00db331c, whose code db3b32a9 is (0edc128f, the PR's second
    commit, adds only benchmark/README.md), against vespaengine/vespa:latest: 66 tests, 0 failed, 2 skipped
    (StagingCorpusIT, which needs an export; FuzzParityIT, which needs FUZZ_VESPA_URL).
    ./gradlew check here is green against the JitPack jars: 1,948 tests, 0 failed, 2 skipped.

ddc6472237a9 = vespa-eventstore main @ 2026-11-26, the merge of PR #231, over fbd2548b (the merge of #229, over
1475ada0c8d0 (below), which it descends from); its tree is the PR head's (6d473fdf), byte for byte
(`git diff --quiet 6d473fdf ddc64722`). This relay pinned 6d473fdf26f1 itself while #231 was open.
Through JitPack's lowercase spelling, as the pins below. The store's own quartz request is 2.28.0, as this relay's.
One deploy-time change rides in from main: the container's access log is off unless asked for (8e18e31c,
`VESPA_ACCESS_LOG`; services.xml). No schema (.sd) change.
  STORE MAIN since 1475ada0 (#228, #229): a recency read's search answer and large pages are decoded by hand
    (808f0c34, 6be44f75); the feed client compresses nothing unless asked (536614e9); a ranked or gated COUNT fills
    its one hit from the attribute-only `idtime` summary; the per-event dup probe asks for the id field only (16.5 ->
    2.1 ms of writer-lock hold per duplicate 3,000-tag kind 3); an a-tag deletion reads its victims as stubs;
    `ReadShape.answersEveryConnectionAlike` is held to the REQ and COUNT too, with no change to what it answers. The
    by-author gated COUNT was built, measured slower than the gate everywhere and not merged (docs/gated-count.md).
  #231: a kind 5's e-tag targets are read as stubs (new port member `EventIndex.stubs`; 30382/10040 still whole);
    the separate write client from #229 is reverted (no read gain under BENCH_MIXED or recencyLoadProbe); the dup
    probe is metered as `Insert x exists`, not `get` (the store's docs/upgrading.md).
  Gated: the store's integration gate passed on 6d473fdf, whose tree ddc64722 is, against vespaengine/vespa:latest: 44 classes,
    66 tests, 0 failed, 2 skipped (StagingCorpusIT, which needs an export; FuzzParityIT, which needs FUZZ_VESPA_URL).
    ./gradlew build here is green against the JitPack jars: 1,933 tests, 0 failed, 2 skipped.

1475ada0c8d0 = vespa-eventstore main @ 2026-11-26, the merge of PR #230, over 6c9eef63f27b (below), which it descends
from (`git merge-base --is-ancestor 6c9eef63f27b 1475ada0c8d0`); its tree is the PR head's (e66b15f6), byte for byte
(`git diff --quiet e66b15f6 1475ada0`). Through JitPack's lowercase spelling, as the pins below. Every module resolves
one quartz, 2.28.0, and the store's own request is 2.28.0, so the runtime classpath carries no `->` on quartz or the
store. No bundle, schema or deploy-time change (no .sd, services.xml or app-package file moves); no new setting.
  READS (#230), measured with the store's simpleReadsProbe on the nostr-relay-bench 300k corpus, 42 days behind the
    clock, three passes in order: every common simple read is one engine query, 1.8-5.2 ms p50 on pass three (2.5-12.6 ms
    and up to four queries on 6c9eef63); through this relay at 2ac8de97 built against the PR's second commit, with no
    permessage-deflate, 2.3-6.0 ms. A speculative read anchors where the stored data ENDS once a read anchored at the
    clock found every window empty, and a read whose `until` lies below where the data STARTS is one unwindowed query
    (two `hitLimit` reads of `created_at`, at most one each per 5 s, sent only by a store that needs them: a live one
    sends neither). A window is remembered as the span its page needed; a read its filter bounds (a profile, a contact
    list at the default limit of 500) is one direct query, not ids then a hydrate; a recency read sizes its
    match-phase depth to its limit only while Vespa reports one content node; narrow reads keep the count ladder past
    the recency profile's 30-day horizon.
  Gated: the store's integration gate passed on e66b15f6, whose tree 1475ada0 is, against vespaengine/vespa:latest:
    66 tests, 0 failed, 2 skipped (StagingCorpusIT, which needs an export; FuzzParityIT, which needs FUZZ_VESPA_URL).
    recencyStrategyProbe and recencyEdgeProbe served identical pages under every strategy on the loaded corpus.
    ./gradlew build here is green against the JitPack jars: 1,925 tests, 0 failed, 2 skipped.

6c9eef63f27b = vespa-eventstore main @ 2026-11-25, the merge of PR #226, over b19d76c60e30 (below), which it descends
from (`git merge-base --is-ancestor b19d76c60e30 6c9eef63f27b`); its tree is the PR head's (20486c12), byte for byte
(`git diff --quiet 20486c12 6c9eef63`). Through JitPack's lowercase spelling, as the pins below. Every module resolves
one quartz, 2.28.0, and the store's own request is 2.28.0, so the runtime classpath carries no `->` on quartz or the
store. No bundle, schema or deploy-time change (no .sd, services.xml or bundle file moves); no new setting.
  WRITES (#226), measured through this relay (the store's benchmark/README.md): a lone publish with nothing else in
    flight is one /document/v1 POST instead of a trip through the feed client's dispatcher (110 -> 127 /s for one
    client, 8 -> 7 ms); a narrow batch reads its NIP-09/NIP-62 guards beside its dedup, so writes under 200-client
    read load ran 75 -> 96 /s, and only while recent batches have something new, so a sync stream of events already
    stored costs one engine read per batch, not three.
  COLD READS: a quiet shape's learned tie slack floor is 3, not 8 (MIN_TIE_SLACK): a direct page reads 48 KB from
    disk where it read 88 KB at limit 3, +16-22% cold REQ/s on unthrottled and slow disks, hot reads level.
  AUDIT FIXES (#226), each with a test that failed first. Data loss: a delete whose filter was only search
    extensions (include:spam, observer:) or a blank search wiped the store, now deletes nothing (no relay path sends
    one: MirrorDelete names ids, quartz's NIP-86 purge authors, ids or kinds); SWEEP_ORPHAN_SCORES_ON_START deleted
    the cards of providers a 10040 delegates under a 30382 metric other than rank/followers, which search reads, now
    keeps them; a limited multi-filter delete removed more than the union. Search: words reached userInput with
    Vespa syntax live (`-bar` and `created_at:>0` matched every note), now plain words; a search is bounded at 16
    words, 8 quoted phrases and 32 exclusions (the heaviest allowed one is 8,617 Vespa items, under the 10,000
    limit), the live gate reading the same words; a lone surrogate in a tag value matched notes tagged `?`, now
    nothing. Narrower: a boundary second wider than VESPA_UNBOUNDED_HITS keeps its lowest ids; an `until` near
    Long.MIN_VALUE serves nothing; a guard written and then failing is still flagged; the second copy of a refused
    event in a batch gets the first copy's verdict, not `duplicate:`; a NIP-62 vanish erases strictly before its
    second, as quartz's STORE-D07 (an earlier event at that very second now stays); the exact trust derive reads
    each service's newest card only. Operator-visible changes: docs/upgrading.md, "The store's audit fixes".
  Gated: the store's integration gate passed on 6c9eef63 itself against vespaengine/vespa:latest (8.788.13): 44 IT
    classes, 66 tests, 0 failed, 2 skipped (StagingCorpusIT, which needs an export; FuzzParityIT, which needs
    FUZZ_VESPA_URL and passed on the PR head before main's last merge, 9,000 random filters in each read mode).
    ./gradlew build here is green against the JitPack jars: 1,922 tests, 0 failed, 2 skipped.

b19d76c60e30 = vespa-eventstore main @ 2026-11-25, the merge of PR #223, over 03bc72e8e459 (below), which it descends
from (`git merge-base --is-ancestor 03bc72e8e459 b19d76c60e30`); its tree is the PR head's (827a1c0d), byte for byte
(`git diff --quiet 827a1c0d b19d76c6`). Through JitPack's lowercase spelling, as the pins below. Every module resolves
one quartz, 2.28.0, and the store's own request is 2.28.0 now, so the runtime classpath carries no `->` on quartz.
  GATED NEG-OPEN SNAPSHOTS (59d541d), the reason for this bump. A NEG-OPEN snapshot reads through the connection's
    lens (StoreQueryContext), so a signed-in reconcile answers the set that connection's REQ of the same filter serves;
    before, a signed-in reconcile was answered the whole corpus. 604fede: while a degraded cluster leaves the provider
    map cold, a NEG-OPEN read through a lens is a NEG-ERR, not a set read through an empty lens. 5e048a1: a connection's
    lens is resolved only for a query that can read it, so a waived read never fails on the lookup.
  READSHAPE.answersEveryConnectionAlike (0111d9c): the store's own statement of which filters read the same set for
    every caller, held against its compiled queries; the relay's answersEveryCallerAlike bridge goes (its own commit).
  FILTERLOCALITY (c3261450): writeIsFilterLocal and searchIsFilterLocal, the NEG-OPEN snapshot predicates quartz 2.28.0's
    LiveEventStore takes; the relay's copy of the write half goes (its own commit). Termless include:spam and
    observer: reconciles keep their snapshot across unrelated writes; text never does.
  QUARTZ 2.28.0 (597fb289): the store now builds against the quartz this relay already forces.
  #225's topical ranking reaches the store through 03bc72e8e459 (below); nothing of it changes here.
  ROLLOUT: docs/upgrading.md, "Mirrors read gated peers whole": upgrade every router before any peer it mirrors takes
    this store, or an old router reads a peer's lens-gated reconcile as a peer holding nothing.
  Gated: the store's integration gate passed on 934c91d4 (827a1c0d after it is one README line): 43 IT classes, 65
    tests, 0 failed, 1 skipped (StagingCorpusIT); VespaParityIT 156/156. ./gradlew build here is green.

03bc72e8e459 = vespa-eventstore main @ 2026-11-25, the merge of PR #225, over e2acf591fb13 (below), which it descends
from (`git merge-base --is-ancestor e2acf591fb13 03bc72e8e459`), through #224 and #221; its tree is the PR head's
(539f90d), byte for byte (`git diff --quiet 539f90d 03bc72e`). Through JitPack's lowercase spelling, as the pins below;
the runtime classpath carries the same `->` lines as on e2acf591fb13, none on the store, engine or quartz.
  TOPICAL INTENT (#225), the reason for this bump. A ranked search first asks whether a NOTABLE entity the reader trusts
    is named exactly its words (one quoted-phrase probe over kinds 0 and 31990 under the lens, min_rank 30, 50 deep; an
    app handler, or a profile with 1 000+ followers). When none is, the query is topical and the `search` profile stops
    paying the perfect-match rung to entities named the topic, keeping it on wiki (30818) and long-form (30023)
    articles titled exactly it. Navigational queries and profiles-only reads rank as before. Measured under
    production's probe decisions: +0.056 [+0.027, +0.088] nDCG@10 on the store's 54 cases (topical +0.123), +0.176 on
    147 new queries whose page changed; the probe 77 ms p50 / 653 ms p95 from outside on production, cached ten
    minutes per lens and text, failing open. The relay's NIP-01 REQ path pays it (SearchReferenceExpansionTest names it
    as the one extra query); counts, live gates and the Open Ranking route skip it.
  SCHEMA, deploy-only: event.sd's `search` profile gains query(topical) (default 0), reference_kind() and
    topical_perfect_drop(). Deployed onto a cluster holding 84 events fed under e2acf591fb13's package:
    configChangeActions restart, refeed and reindex all empty, no warning, every event read back, and a
    topical=1 search answered with the new match-feature. An older schema ignores the input (docs/migrations.md
    needs nothing).
  #224: a text-free read is sent as Vespa's JSON select and names its language (query-container CPU per such read
    -14 to -20%); a write Vespa refuses for want of disk or memory fails at once (EngineRefusesWrites) instead of
    retrying for seconds.
  #221: author shards (PROTOTYPE, off by default: VESPA_AUTHOR_SHARDS / VESPA_AUTHOR_BUCKETS, already documented
    here, now in the pin) and the deploy guard. No change with the settings unset.
  NEW SETTINGS: VESPA_INTENT_PROBE (relay only, docker-compose.yml) and VESPA_SELECT_QUERIES, read through
    EngineTuning.fromEnv (configuration.md, the store's settings, which also gains the older VESPA_EXPIRY_SWEEP_PAGE).
  Gated: the store's integration gate passed on 03bc72e itself against vespaengine/vespa:latest (8.788.13): 43 IT
    classes, 65 tests, 64 passed, 1 skipped (StagingCorpusIT), 0 failed.

e2acf591fb13 = vespa-eventstore main @ 2026-11-25, the merge of PR #220, over 51fa05e44fae (below), which it descends
from; its tree is the PR head's (d08167f5), byte for byte (`git diff --quiet d08167f5 e2acf591`). Through JitPack's
lowercase spelling, as the pins below.
  ONE QUERY PER FEED READ (#220), the reason for this bump. A recency read whose first query plans at most
    VESPA_ID_FIRST_MAX_DIRECT_HITS hits (default 200) is served in ONE query asking for documents, where it was an
    ids-only query plus a hydrate; a crowded boundary second is read as ids and only the page's members of it are
    fetched; a shape whose pages were cut before stays id-first; 0 restores the old path. Every mode serves the
    same page. Measured through this relay (the store's benchmark/README.md, "One query or id-first, per read"):
    REQ/s +43% (limit 10) and +55% (limit 100) hot, +17% cold, level on crowded feeds.
  SCHEMA, deploy-only: event.sd gains a `nip01` document-summary holding the served event's fields, and full reads
    are sent as `select *` on it (no field list for the query container to parse or filter hits by: its CPU per
    REQ 921/835 -> 768/738 us). Deployed onto a cluster holding 108,010 events here: configChangeActions restart,
    refeed and reindex all empty, no warning, and an event fed before the deploy read back whole through it. A
    schema without `nip01` (AUTO_DEPLOY=false and the class not copied in) costs one refused read: the store falls
    back to naming the fields, so nothing breaks, it only forgoes the saving (docs/migrations.md needs nothing).
  NEW SETTING: VESPA_ID_FIRST_MAX_DIRECT_HITS, read through EngineTuning.fromEnv (configuration.md, the store's
    settings).
  Gated: the store's integration gate passed on d08167f5, whose tree this merge is, against vespaengine/vespa:latest
    (8.788.13): 57 tests, 56 passed, 1 skipped, 0 failed.

51fa05e44fae = vespa-eventstore main @ 2026-11-25, the merge of PR #222, over 9c3426fe552c (below), which it descends
from; its tree is the PR head's (80e26de), byte for byte (`git diff --quiet 80e26de 51fa05e`). Through JitPack's
lowercase spelling, as the pin below. No bundle, schema or deploy-time change, and no store source change.
  QUARTZ (#222): the store pins quartz's 2.25.2 release through Magpie again, instead of the JitPack commit
    4456c57f06, so its POM names com.vitorpamplona.quartz:quartz-jvm:2.25.2, the same release this relay pins.
    Every module resolves quartz 2.25.2 with no com.github.vitorpamplona.quartz line at all: build-logic's
    JitPack-to-release arrow has nothing to map now, and stays for a future commit pin.
  Gated: the store's integration gate runs on 80e26de, whose tree this merge is (the 9c3426f gate above passed on
    the same store code, 38 IT classes, 57 tests); its result is recorded on NosFabrica/vespa-relay#337.

9c3426fe552c = vespa-eventstore main @ 2026-11-24, the merge of PR #219, over 23843fca9b9c (below), which it descends
from. Through JitPack's lowercase spelling (com.github.nosfabrica.vespa-eventstore): the NosFabrica spelling's
first build failed on JitPack's side (a 502 from Magpie fetching crypto-kmp 2.1.1) and JitPack caches that per
spelling. No bundle, schema or deploy-time change.
  ENGINE: a cold read of a narrow family skips the speculative attempt (c427965).
  QUARTZ: the store now names quartz's JitPack commit 4456c57f06 instead of 2.22.1 (9297245); this relay arrows it
    onto its quartz pin, 2.25.0 (above).
  Gated: the store's integration gate passed on 9c3426f against vespaengine/vespa:latest (38 IT classes, 57
    tests: 56 passed, 1 skipped, 0 failed).

23843fca9b9c = vespa-eventstore main @ 2026-11-24, the merge of PR #218, over f5a026d9903a (the merge of PR #217),
over 4c2128d258bf (below); each descends from the one before. No bundle, schema or deploy-time change.
  WRITE PATH (#218 and the commits before it): every batch wider than one event takes the bulk path (it was 16+, so
    a small batch paid a GET and a put per event under the writer lock); supersession versions and a replaceable's
    winner are read without their documents, off one grouping; the write path's independent locked reads run
    together; NIP-09 guard probes count instead of reading a document; the mixed preload reads stubs; one write
    for a mixed batch's records and guards when nothing is erased. Supersession fixes for address-keyed stores.
  READ PATH: less transport and decode overhead per query, and the recency tie slack is learned per read shape.
  #217: live NIP-50 subscriptions share one read of each event's words (13-17x less fan-out work at 100-500 open
    search feeds), and the NIP-40 expiry sweep walks due ids once and holds the writer locks 1,000 ids at a time
    instead of for the whole sweep (VESPA_EXPIRY_SWEEP_PAGE, new).
  QUARTZ: the store still names quartz 2.22.1; this relay arrows it onto its quartz pin (above).
  Gated: the store's integration gate passed on 23843fc against vespaengine/vespa:latest (38 IT classes, 57
    tests: 56 passed, 1 skipped, 0 failed); ./gradlew build here is green against the JitPack jars.

4c2128d258bf = vespa-eventstore main @ 2026-11-23, the merge of PR #215 (over 4c73195f7d3d, below), whose tree is
the PR head's (a2bd95d), byte for byte (`git diff --quiet a2bd95d 4c2128d`), and which descends from 4c73195f7d3d.
  QUARTZ 2.22.1 (6ba412e, above), the same release this relay pins: every module resolves store:4c2128d258bf and
    quartz:2.22.1 with no `->`. This is the only change of substance: the branch's other commits (078c9de,
    a020089, 6a37117) stored unstorable text exactly, and a2bd95d reverts all three.
  UNSTORABLE TEXT STILL REFUSED, BY DESIGN. An event whose content or tags hold a code point a Vespa string field
    refuses (C0 controls such as NIP-01's \b and \f, U+FDD0-FDDF, U+xFFFE/F, lone surrogates) hears `OK false
    blocked: text carries a code point the engine cannot store`, as on 4c73195f7d3d. The store's VespaText says
    why, and docs/decisions/ingest.md ("Text a Vespa string field cannot hold is refused, by design").
  No engine/app, bundle or schema change, no deploy-time migration; the only source change is VespaText's KDoc.

GATED: the store's integration gate (`:benchmark:test -Pintegration`) passed locally on a2bd95d, this tree, against
  vespaengine/vespa 8.763.13: 30 IT classes, 56 tests, 0 failures (StagingCorpusIT, skipped, needs an export).
  Here, ./gradlew build against a2bd95d's JitPack jars: 1,748 tests, 0 failures, 2 skipped. On 4c2128d's every test
  task was UP-TO-DATE (Gradle fingerprints the classpath by content: the same classes), and every module resolves
  store:4c2128d258bf and quartz:2.22.1 with no `->`.

Prev a2bd95d155bb = #215's head, this tree, pinned until the merge.
Prev 6ba412e9671d and 078c9de5c484 = #215 while it stored such text exactly; withdrawn before the merge (the store's main
holds them only as history, reverted by a2bd95d).

Prev 4c73195f7d3d = vespa-eventstore main @ 2026-11-20, the merge of PR #214 (over d002f5920024, below), whose tree is
the PR head's (0dd7136), byte for byte: four commits over d002f5920024, which it descends from. JitPack builds it
on JDK 25 (store pom and jar).
  STREAMED SNAPSHOTS. NostrSemanticsStore overrides quartz 2.21.0's sealedNegentropyStorage and inserts each
    walked page straight into the negentropy storage; snapshotIdsForNegentropy shares the walk, so both answer the
    same set through the same engine queries. Measured here, 1.01M ids, four concurrent distinct-filter NEG-OPENs:
    peak heap after GC 1,146-1,729 MB on d002f5920024, 371-481 MB on this, same wall time and have/need counts.
    The cap at Int.MAX_VALUE is no cap there too.
  JDK 25. The store's bytecode is Java 25 (its Vespa bundle stays --release 17), so this pin needs this relay's
    25 toolchain (docs/decisions/build.md).
  QUARTZ 2.21.0 (above), the same release this relay pins: every module resolves store:4c73195f7d3d and
    quartz:2.21.0 with no `->`. No engine/app, bundle or schema change, no deploy-time migration.

GATED: the store's integration gate (`:benchmark:test -Pintegration`) passed in vespa-eventstore CI on the PR head
  0dd7136, this tree.

Prev d002f5920024 = vespa-eventstore main @ 2026-11-19, the merge of PR #213 (over 514a45384152, below), whose tree is
the PR head's (277eaa29), byte for byte: one commit over 514a45384152, which it descends from
(`git merge-base --is-ancestor 514a45384152 d002f5920024`, verified). JitPack builds it (store pom and jar, 200).
  QUARTZ 2.20.1 (above): the store's pin moves 2.20.0 -> 2.20.1 and its POM names
    com.vitorpamplona.quartz:quartz-jvm:2.20.1, the same release this relay pins, so every module resolves
    store:d002f5920024 and quartz:2.20.1 with no `->` on either line. Its Magpie settings plugin moves to 0.2.3.
  No store source moves (build files, its pin note and its copy of quartz's skill only): no engine/app, bundle
    or schema change, no deploy-time migration. The store constructs no LiveEventStore; this relay does.

GATED: the store's integration gate ran against this tree (`TESTCONTAINERS_RYUK_DISABLED=true ./gradlew
  :benchmark:test -Pintegration --rerun`, Vespa `latest` as of 2026-11-10): 30 IT classes, 56 tests (34 IT, 22
  unit), 0 failures, 1 skipped (StagingCorpusIT, which runs only on a STAGING_CORPUS export).
  Here, ./gradlew check archTest against the JitPack jars: 1,783 tests, 0 failures, 2 skipped.

Prev 514a45384152 = vespa-eventstore main @ 2026-11-19, the merge of PR #212 (over a276f3e28676, below), whose tree is
the PR head's (5e33185), byte for byte: one commit over a276f3e28676, which it descends from
(`git merge-base --is-ancestor a276f3e28676 514a45384152`, verified). JitPack builds it (store pom and jar, 200,
under both group spellings); JitPack's build resolved quartz through Magpie.
  QUARTZ 2.20.0 (above) FROM MAGPIE: the store pins quartz's release, not a JitPack commit, and its POM names
    com.vitorpamplona.quartz:quartz-jvm:2.20.0. build-logic's substitution of quartz's JitPack group no
    longer fires: every module's runtime classpath resolves store:514a45384152 and quartz:2.20.0 with no `->`
    on either line. gradle/magpie.lock does not move (2.20.0's files were already in it).
  No store source moves (build files, docs and its copy of quartz's skill only): no engine/app, bundle or
    schema change, no deploy-time migration.

GATED: the store's integration gate ran against this tree (`TESTCONTAINERS_RYUK_DISABLED=true ./gradlew
  :benchmark:test -Pintegration`, Vespa `latest` pulled 2026-11-19): 30 IT classes, 56 tests, 0 failures, 1
  skipped (StagingCorpusIT, which runs only on a STAGING_CORPUS export).
  Here, ./gradlew check archTest against the JitPack jars: 1,762 tests, 0 failures, 2 skipped.

Prev a276f3e28676 = vespa-eventstore main @ 2026-11-18, the merge of PR #211 (over 9b28001b7071, below), whose tree is
the PR head's (fc1dea38d5a0), byte for byte: two commits over 9b28001b7071, which it descends from
(`git merge-base --is-ancestor 9b28001b7071 a276f3e28676`, verified). JitPack builds it (store pom and jar, 200).
  QUARTZ 74c6a4a (above), resolved through Magpie: the store's settings.gradle.kts adopts the same plugin and
    lock, and its POM names quartz-jvm:74c6a4a.
  LIST KEYWORDS. IndexableFields.Tiered.keywords (a decentralized list item's usernames, codes, numbers) is
    appended to the body text after the prose values, as quartz's SQLite reference indexes them. A REINDEX
    of kinds 9998 / 9999 / 39998 / 39999 rolls it out (reindexFullTextSearch); until then old rows keep
    their old text.
  RELEASES TO NOSTR TOO: the store's release workflow gains publishToNostr (Magpie). Build-only here.
  No engine/app, bundle or schema file moves: no deploy-time migration.

NOT GATED: the store's integration gate (`:benchmark:test -Pintegration`) has NOT run against this tree:
  the container it was bumped in has no Docker. Its unit build passes (`./gradlew build`). Run the gate
  before deploying this pin (AGENTS.md, Commands).
  Here, ./gradlew build archTest against the JitPack jars: 1,763 tests, 0 failures, 2 skipped; common,
  monitor, peers, relay and sync all resolve store:a276f3e28676 and quartz:74c6a4a with no `->`.

Prev 9b28001b7071 = vespa-eventstore main @ 2026-11-18, the merge of PR #210 (over 5bea99939020, below). Its tree is
the PR head's (1af0363), byte for byte. Closes the store's #209.
  SLICED ID WALKS. The snapshot cursor (VespaEventIndex.visitIdsByCursor, NIP-77 `Snapshot`) lowered only
    `until` between pages, so every page re-matched the rest of its window: on staging 2026-11-17 the
    sync's `Snapshot / unranked / kinds,since,until` row matched 15.8 documents per id served and was
    91.5% of the sync's engine + summary time. Every page after the first now asks for a slice of about
    one page, sized from the density the previous page showed; the next walk of a shape starts on a slice
    too (a remembered width, switched by VESPA_RECENCY_MEMORY). Same ids, same NIP-01 order. Measured in
    the store's MockVespaEngine only: 5.21-8.44 documents matched per hit served -> 1.69-2.07 on a cold
    walk. Staging is NOT measured: whether engine time falls with documents matched is what to read.
  Slices are booked under the walk's own clause shape, so `engineByCaller` rows keep their meaning. New
    IngestStats stages: `walk.slice.short`, `walk.slice.empty`.
  No quartz move. No engine/app, bundle or schema file moves; no coverage key or filter changes, so no
    sync state migration.
  git merge-base --is-ancestor 5bea99939020 9b28001b7071   # verified

DEPLOY: the sync is the caller #209 measured (its negentropy snapshots, through vespa-4's container), so
  the gain needs the sync on this image; the relay reads through the same client. Read after deploy: the sync's `/pulse.json` `engineByCaller`,
  two readings minutes apart, row `Snapshot / unranked / kinds,since,until`: docsMatched / hitsServed
  (was 15.8-16.8) and engineMs; and per-process CPU of vespa-4's container and proton.

GATED: the store's integration gate PASSED on the PR head 1af0363, whose tree is this merge's:
  `:benchmark:test -Pintegration` against vespaengine/vespa:latest, 32m 54s: 34 ITs, 33 ran, 0 failures,
  0 errors, 1 skipped (StagingCorpusIT, no STAGING_CORPUS export), plus the module's 22 unit tests. Its unit
  build: 1,073 tests, 0 failures. JitPack built it (store pom, 200).
  Here, ./gradlew build archTest against the JitPack jars: 1,763 tests, 0 failures, 2 skipped; common,
  monitor, peers, relay and sync all resolve store:9b28001b7071 with no `->`.

Prev 5bea99939020 = vespa-eventstore main @ 2026-11-13, the merge of PR #208 (over 63c67e078f88, below). Its tree is
the PR head's (33ea9532), byte for byte.
  UNCOMPRESSED READS. VespaHttp sends `Accept-Encoding: identity` on every read (search, document get,
    visit). Before, OkHttp added `gzip` on its own and Vespa compressed every answer on its container's
    four rendering threads; on staging 2026-11-13 gzip was their top frame, all four were taken in 7 of 8
    thread dumps, and rendering was 42% of the container's CPU while feed reads took up to 5.5 s. A
    3,000-hit page is 17.8 MB plain against 3.2 MB gzipped, inside the cluster. Writes are untouched.
    The latency it removes is not measured yet; read it after deploy.
  No quartz move. No engine/app, bundle or schema file moves.
  git merge-base --is-ancestor 63c67e078f88 5bea99939020   # verified

DEPLOY: the relay and the sync both read through this client. The sync does most of the large reads
  (negentropy snapshots), so most of the gain needs the sync on this image too.

GATED: the store's integration gate PASSED on 5bea99939020 itself, `:benchmark:test -Pintegration`
  against vespaengine/vespa:latest, 18m 37s: 56 tests, 0 failures, 0 errors, 1 skipped (StagingCorpusIT, no
  STAGING_CORPUS export). JitPack built it (store pom, 200). Here, ./gradlew build archTest against the
  JitPack jars: 1,763 tests, 0 failures, 2 skipped; common, monitor, peers, relay and sync all resolve
  store:5bea99939020 with no `->`.

Prev 63c67e078f88 = vespa-eventstore main @ 2026-11-11, the merge of PR #207 (over 81056281ee52, below). Its tree is
the PR head's (10e072773603), byte for byte.
  PARTIALSERVED. A facade marker installed beside AcceptPartial that says whether THIS read was served
    part of the corpus; ObserverBackend reads it to send the partial NOTICE (relay-server.md). Only
    documents missing mark it, never a recency profile's own match-phase cut, which also restores the
    recency window memory for AcceptPartial reads whose attempt the match phase cut on a healthy cluster.
  No quartz move. No engine/app, bundle or schema file moves.
  git merge-base --is-ancestor 81056281ee52 63c67e078f88   # verified

DEPLOY: nothing.

GATED: the store's integration gate PASSED on 10e072773603, whose tree this merge is, `:benchmark:test
  -Pintegration` against vespaengine/vespa:latest, 36m 40s: 56 tests, 0 failures, 0 errors, 1 skipped (StagingCorpusIT, no
  STAGING_CORPUS export). JitPack built it (store pom, 200). Here, ./gradlew build archTest against the
  JitPack jars: 1,763 tests, 0 failures, 2 skipped.

Prev 81056281ee52 = vespa-eventstore main @ 2026-11-11, the merge of PR #205 (over 6776b070e269, below). Its tree is
the PR head's (cbe08c9f403f), byte for byte. #204's follow-ups, all inside the store:
  A COLD LENS DURING AN OUTAGE. An AcceptPartial read whose provider map is cold (a restart, a 10040 write)
    resolves the lens from the lists the cluster can still search, a pass held 30 s and never cached; an
    observer whose list is on the missing node is refused (`PartialAnswer.LENS`), not ranked as trusting
    nobody. Before, every AUTH'd REQ and `observer:` search on a restarted relay refused for the outage.
  The recency window memory learns nothing from a page served partial, and the grouping funnel books its
    served and refused partials in DegradedReads.
  No quartz move. No engine/app, bundle or schema file moves.
  git merge-base --is-ancestor 6776b070e269 81056281ee52   # verified

DEPLOY: nothing.

GATED: the store's integration gate PASSED on cbe08c9f403f, whose tree this merge is, `:benchmark:test
  -Pintegration` against vespaengine/vespa:latest, 35m 53s: 56 tests, 0 failures, 0 errors, 1 skipped
  (StagingCorpusIT, no STAGING_CORPUS export). JitPack built it under `NosFabrica` (store pom, 200).

SPELLED WITH 12 HEX DIGITS.

Prev 6776b070e269 = vespa-eventstore main @ 2026-11-11, the merge of PR #204 (over d132e72adfe8, below). Its tree is
the PR head's (d26cc38c7890), byte for byte.
  ACCEPTPARTIAL. With a Vespa content node offline every response came back below 100% with
    `non-ideal-state` (production: 75% over 624M documents, one of four nodes down), the store refused
    each one, and every REQ and NIP-50 search closed with "the response is a PARTIAL answer". The store
    now serves a read the consumer runs under `withContext(AcceptPartial)` from the part of the corpus
    that answered, and only for a cluster missing documents (non-ideal-state, or a shortfall with no
    reason named, over at least one searched document); timeouts, unasked match-phase cuts, backend
    errors, counts, negentropy and every write path's reads still refuse. Served partials are booked
    `served` in DegradedReads. This relay wraps only the store call that replays a REQ's stored rows,
    and OpenRanking's scoredProfileSearch (relay-server.md).
  No quartz move (the store pom still names ce558d9). No engine/app, bundle or schema file moves.
  git merge-base --is-ancestor d132e72adfe8 6776b070e269   # verified

DEPLOY: nothing.

GATED: the store's integration gate PASSED on d26cc38c7890, whose tree this merge is, `:benchmark:test
  -Pintegration` against vespaengine/vespa:latest, 37m 13s: 56 tests, 0 failures, 0 errors, 1 skipped
  (StagingCorpusIT, no STAGING_CORPUS export). JitPack built it under `NosFabrica` (store pom, 200).

SPELLED WITH 12 HEX DIGITS.

Prev d132e72adfe8 = vespa-eventstore main @ 2026-11-10, the merge of PR #203 (over bfbb581c56cf, below): the store's
quartz pin moves 0102e83c81 -> ce558d9, the same commit as this relay's. Its tree is the PR head's (3a0a3250).
  ONE QUARTZ, NO ARROW. The store pom names ce558d9, which is this relay's pin, so the force has nothing to
    move: the runtime graph reads `com.github.vitorpamplona.quartz:quartz:ce558d9` with no `->`.
  The store's settings.gradle.kts routes com.github.vitorpamplona.libschnorr256k1-kotlin to JitPack, as this
    relay's already does (the quartz note above). No store source, engine/app, bundle or schema file moves.
  git merge-base --is-ancestor bfbb581c56cf d132e72adfe8   # verified

DEPLOY: nothing.

GATED: the store's integration gate PASSED on d132e72adfe8 itself (checked out detached),
  `:benchmark:test -Pintegration` against vespaengine/vespa:latest, 33m 45s: 56 tests, 0 failures, 0 errors,
  1 skipped (StagingCorpusIT, no STAGING_CORPUS export). Here, ./gradlew build archTest against the JitPack
  jars: 1,759 tests, 0 failures, 2 skipped; the runtime graph (:relay, :sync) holds one quartz (ce558d9),
  schnorr256k1-kotlin-jvm:867bb13 and the store at d132e72adfe8, no arrow on any.

SPELLED WITH 12 HEX DIGITS. JitPack built it under `NosFabrica` (store and engine jars, 200).

Prev bfbb581c56cf = vespa-eventstore main @ 2026-11-10, the merge of PR #202 (over 0287c3a21df8, below): visits off
the shared h2c connection.
  VISITS OVER HTTP/1.1 (f78c3f7). A visit page now and then took 121 s instead of ~0.3 s: multiplexed on the
    store's busy h2c connection, the container sent the first bytes of the body and then stopped writing
    that one stream until the 120 s read timeout reset it (not flow control: the stream had credit, and
    other streams' DATA flowed meanwhile). VespaHttp.visitHttp now speaks HTTP/1.1 on a connection pool of
    its own: 0 stalls in 30 walks against 4 in 15, walk time unchanged. Queries stay on h2c. This relay's
    reindex pages, NIP-77 snapshots and paged walks are visits.
  QUARTZ: the store pom names 0102e83c81; the quartz pin (above) moves it to 288217a.
  No build file moves.
  git merge-base --is-ancestor 0287c3a21df8 bfbb581c56cf   # verified

DEPLOY: nothing. No file under engine/app, bundle or the schemas moves.

GATED: the store's integration gate PASSED on its claude/kind-archimedes-jcwe4q branch, whose code is
  bfbb581c56cf's with quartz 288217a (only pins and docs differ), so the combination this relay ships:
  `:benchmark:test -Pintegration` against vespaengine/vespa:latest, 35m 18s: 56 tests, 0 failures, 0 errors,
  1 skipped (StagingCorpusIT, no STAGING_CORPUS export). Here, ./gradlew build archTest against the JitPack
  jars: 1,759 tests, 0 failures, 2 skipped (the quartz note above has the graph).

SPELLED WITH 12 HEX DIGITS. JitPack built it under `NosFabrica` (store and engine jars, 200).

Prev 0287c3a21df8 = vespa-eventstore main @ 2026-11-10, the merge of PR #201 (over 37e4794, the merge of PR #200,
over 116f12e1c87a, below): the feed-client thread leak of the store's issue #199, and the fixes of an audit.
  NO MORE LEAKED FEED-CLIENT THREADS (2f31399). While Vespa refused writes, this relay gained ~500 Jetty
    threads an hour and never lost them (#199: 4,809 threads, RSS 5.0 GB against a 4.2 GB heap). The feed
    client's default breaker half-opened after 10 s without a success, and every half-open made it replace
    its whole Jetty cluster; a replaced cluster idle at the swap was never closed, not even by close()
    (vespa-feed-client 8.781.11, HttpRequestStrategy.ResettableCluster). The breaker is now FUSED: nothing
    is replaced. Retries stay bounded at 5; the breaker never opened anyway (no doom period was set).
  FEED WRITES OFF THE CALLER'S THREAD (420e60f). The client's acquireSlot sleeps on the enqueuing thread
    until a throttle slot frees; writes now hand over on Dispatchers.IO and stop when cancelled.
  OKHTTP CLOSED WITH ITS INDEX (709c72f): its non-daemon dispatcher threads no longer outlive close().
  THE OBSERVER GATE KEPT on a gated id walk's scan fallback, visitTags, visitDocsPage and an
    observer-declared distinctTagValues (38d8ec0, d8b85d8): a NIP-77 snapshot or COUNT with `observer:`
    could hand a peer below-floor authors.
  READS INSIDE A DEPLOYED HITS CAP (4f377ea, 92a3838): the id walk and the recency read no longer over-ask
    VESPA_UNBOUNDED_HITS, which Vespa refused outright below 20,064.
  INGEST: a raced replaceable duplicate answers `duplicate:` instead of being removed and re-put (a00a63d);
    a mixed batch's vanish erases through the paged sweep, not an unlimited preload a cap could cut
    (cd8bc53); verdicts that need no I/O are answered without the writer lock (aa7bbd6).
  TRUST: a 10040 re-signed through the bulk path walks only services it newly names (7e825af); the keying
    sweep keeps cells of services named during its run (c297d47); a clean commit clears its own marker
    cells while other work is pending (1cef5f5); a live-gate waiter never inherits a cancelled cold read
    (3631b9d, this relay's ColdAuthorChecks waiter rethrew it and dropped the event).
  PULSE: the lock-wait split is keyed by a closed shape (c76d51d), so its holder rows read `derive`,
    `cell update`, `project service` instead of a sentence with per-call counts. Rendered generically here.
  SEARCH: words split on every Unicode space, U+3000 included (391d349); stored text gains the new tokens
    only on re-feed. Quartz's SearchQuery still splits on \s+ and needs the same fix upstream.
  PR #200 (027ece5, b18221b): a reindex page is read with no write lock held and re-put by a conditional
    put, batched (EventIndex.putAllIfStored).
  QUARTZ UNCHANGED at 0102e83c81 (the store pom names it). Of the build files only benchmark/build.gradle.kts
    moves.
  git merge-base --is-ancestor 116f12e1c87a 0287c3a21df8   # verified

DEPLOY: nothing. No file under engine/app, bundle or the schemas moves, so the boot's AUTO_DEPLOY finds
  the package unchanged and nothing is reindexed. The keying sweep's removed-keys count moves to
  follower_counts on its progress document (b7744bb), an existing field.

GATED: the store's integration gate PASSED on 0287c3a21df8 itself (checked out detached, so PR #200 and
  #201 together), `:benchmark:test -Pintegration` against vespaengine/vespa:latest, 32m 20s: 56 tests,
  0 failures, 0 errors, 1 skipped (StagingCorpusIT, no STAGING_CORPUS export). Here, ./gradlew build
  archTest against the JitPack jar: 1,759 tests, 0 failures, 2 skipped; the runtime graph holds one
  quartz (0102e83c81) and the store at 0287c3a21df8, no arrow on either.

SPELLED WITH 12 HEX DIGITS. JitPack built it under `NosFabrica` (store and engine jars, 200).

Prev 116f12e1c87a = vespa-eventstore main @ 2026-11-08, the merge of PR #198 (over 4470ea789669, below): a mirror's
startup no longer re-walks the cards it is ingesting, found by the same stress test of this mirror.
  WALKS ONLY WHERE A LIST FINDS CARDS (bbbde33, 4fda9b6). A 10040 naming a service for the first time
    queued a walk of that service's cards; a walk reads them when it runs, so a mirror taking a
    provider's lists and cards together re-applied every card stored since, each of which had already
    written its cell (974 services named in 16 s, one with cards; walks of 58k, 33k and 110k cards).
    Once the list is stored and the provider map dropped, one grouping counts the services' stored
    cards and only a service with cards beyond the call's own is walked. Every fresh service is still
    insured, so a list write that lands and then throws queues its walks and the map is dropped.
  ONE GATED DRAIN AT A TIME (bbbde33). The background drainer and the boot reconcile's drain walked
    the same services side by side; a second gated drain now waits, then drains what is left. An
    inline drain, whose caller holds the writer lock, keeps its old path.
  A PEER'S CARDS LANDING AFTER THE COUNT ARE THE PEER'S TO WALK, through its skip memory, which does
    not survive a restart (the store's docs/multi-node-consistency.md). The walk this used to queue
    caught such a card only by its timing.
  Measured on one service's day of kind 30382 plus its lists (4 cores, 11 min, the store alone
    changed): steady ingest 3,473 -> 5,304 cards/s, 2.18M -> 3.25M cards stored, cards re-read by
    repair walks ~950k -> 5.8k.
  QUARTZ UNCHANGED at 0102e83c81, and no build file moves in the range. de2294b is test-only (the
    mock engine's request counters made atomic).
  git merge-base --is-ancestor 4470ea789669 116f12e1c87a   # verified

DEPLOY: nothing. No file under engine/app, bundle or the schemas moves, so the boot's AUTO_DEPLOY finds
  the package unchanged and nothing is reindexed.

GATED: the store's integration gate PASSED on 116f12e1c87a's tree: its CI run 42424461221, job
  `integration`, `:benchmark:test -Pintegration` against vespaengine/vespa:latest, 33m 14s (PR #198's
  merge ref, de2294b over an unchanged main, which is the tree 116f12e1c87a merged). Here,
  ./gradlew build archTest against the JitPack jar: 1,753 tests, 0 failures, 2 skipped; the runtime graph
  holds one quartz (0102e83c81) and the store at 116f12e1c87a, no arrow on either.

SPELLED WITH 12 HEX DIGITS.

Prev 4470ea789669 = vespa-eventstore main @ 2026-11-07, the merge of PR #197 (over 0c39dd5ba955, below): cheaper
trust ingest, found by stress-testing this mirror on a day of NIP-85 cards.
  RECALLS NARROWED BY ID AND AUTHOR (5e79b50, a0eaff7). InMemoryEventIndex reads only the named ids' or
    authors' docs and tests scalar fields before tag pairs: BulkMixedInsert's replay asked it per event over
    its whole snapshot, O(batch^2 x tags), ~47% of the relay's ingest threads' CPU under the writer lock.
  CELL UPDATES THROUGH THE BATCH HANDLER (eb90efd, a0eaff7). BatchFeedHandler takes `update` operations, and
    VespaReputationIndex sends a document's only update in a call through it; a handler that predates
    updates refuses them, and the update path parks for five minutes as a 404 parks the batch path.
  CELLS BESIDE THEIR DOCUMENTS (b9bd430, 44dd33b). A putAll insured subject by subject writes its cells
    while its documents are written; a coarse commit, one past DIRT_SUBJECT_CAP, or one carrying a 10040
    keeps the old order. Measured on one service's day of kind 30382 (4 cores): a commit's lock hold
    306 -> 167 ms, steady ingest ~1,810 -> ~4,450 cards/s.
  QUARTZ UNCHANGED at 0102e83c81; the graph's arrows are the transitive ones noted below. PR #196 in the
    range is test and docs only.
  git merge-base --is-ancestor 0c39dd5ba955 4470ea789669   # verified

DEPLOY: the application package changes, schemas and services.xml do not: components/eventstore-bundle.jar
  carries the new handler. The boot's AUTO_DEPLOY finds the package changed and deploys it; nothing is
  reindexed. Until it serves, cell updates take the feed client, so either order of rollout is safe.

GATED: the store's integration gate PASSED on 4470ea789669's tree: its CI run 42402710542, job
  `integration`, `:benchmark:test -Pintegration` against vespaengine/vespa:latest, BUILD SUCCESSFUL in
  31m 20s (PR #197's merge ref, a0eaff7 over an unchanged main, which is the tree 4470ea789669 merged).
  Gradle prints no counts on success; the job's duration is the proof it did not skip. Here,
  ./gradlew build archTest against the JitPack jar: 1,753 tests, 0 failures, 2 skipped; the runtime graph
  holds one quartz (0102e83c81) and the store at 4470ea789669, no arrow on either.

SPELLED WITH 12 HEX DIGITS.

Prev 0c39dd5ba955 = vespa-eventstore main @ 2026-11-06, the merge of PR #195 (over b21f996c1849, below): every
dependency to its latest release, and quartz from JitPack at the relay's own pin.
  QUARTZ IS JITPACK'S, AT 0102e83c81 (94604c0). The store's POM names
    com.github.vitorpamplona.quartz:quartz-jvm:0102e83c81, the commit and group this relay pins, so the
    build-logic substitution maps nothing and the force agrees: one quartz, no arrow on it.
  THE STORE'S OWN DEPENDENCIES (43445b2). Kotlin 2.4.21, kotlinx-serialization 1.12.0, okhttp 5.5.1,
    vespa-feed-client 8.781.11, Lucene 9.12.3 (held on 9.x: Lucene 10 hides the light stemmers),
    Testcontainers 2.0.5 and Gradle 9.8.2 on its side. Here the graph's arrows are the transitive ones the
    quartz pin already brought (kotlin-stdlib -> 2.4.21, kotlinx-serialization -> 1.12.0, okhttp
    5.4.0 -> 5.5.1); nothing the relay declares moves.
  No main source and no file under engine/app moves in the range: the same reads, writes and search.
  git merge-base --is-ancestor b21f996c1849 0c39dd5ba955   # verified

DEPLOY: nothing. The schema and services.xml have no diff, so the boot's AUTO_DEPLOY finds the package
  unchanged and nothing is reindexed.

GATED: the store's integration gate at 0c39dd5ba955 is RUNNING (Docker, Vespa 8.781.11); this line is
  replaced with its counts when it finishes. Here,
  ./gradlew build archTest against the JitPack jar: 1,743 tests, 0 failures, 2 skipped; the runtime graph
  holds one quartz (0102e83c81) and the store at 0c39dd5ba955, no arrow on either.

SPELLED WITH 12 HEX DIGITS.

Prev b21f996c1849 = vespa-eventstore main @ 2026-11-05, the merge of PR #194 (over 2e4f323c4aad, below): an answer
Vespa reports errors beside is refused, a multi-filter COUNT holds one page, and the phrase band.
  A RESPONSE THAT REPORTS ERRORS IS REFUSED (466efb0, PR #194). With its content node down, Vespa answers a
    grouping HTTP 200: no groups, totalCount 0, coverage full at 100% over nodes: 0, and one error,
    "Backend communication error". Both read funnels took that as an empty corpus, so a NIP-45 COUNT read 0
    for every kind and the sync's relay discovery read no `prime` verdicts: in an end-to-end run here
    (Vespa's content node OOM-killed three times) the roster fell from 974 relays to the 5 declared ones and
    closed the visits to the rest, until the next rebuild. searchRoot and queryRoot now refuse any response
    carrying root.errors, as a PartialAnswer labelled `errors`; a rebuild then keeps the roster it had.
  A MULTI-FILTER COUNT HOLDS ONE PAGE (abc51c3, PR #193). It deduplicated across filters by holding every
    served id, about 110 bytes a match, so one anonymous COUNT over two kinds could exhaust the relay's heap.
    Disjoint filters are now counted apart by the engine and summed; overlapping ones are walked a page at a
    time. Still exact (STORE-C01).
  THE PHRASE BAND (320ad81 .. 272a4db, PR #191). A NIP-50 query as typed outranks its words scattered: new
    fieldsets and rank functions in event.sd, and EventYql sends the phrase (none on a half-typed last word,
    and for 3-5 words the phrase with one adjacent pair joined). Graded against production over 54 cases in
    the store's docs/search-evaluation.md: nDCG@10 +0.040 [+0.011, +0.074].
  git merge-base --is-ancestor 2e4f323c4aad b21f996c1849   # verified

DEPLOY: the schema moves (fieldsets and rank functions over existing fields, no new field), so the relay's
  boot redeploys it (AUTO_DEPLOY) and nothing is reindexed.

GATED: the store's build at b21f996 (engine 377, store 585, benchmark 22 unit tests, 0 failures); and its
  integration gate against Vespa 8.763.13 in Docker at the same commit (36 classes, 54 tests, 0 failures, 1
  skipped for want of a STAGING_CORPUS export; parity 155/155, Vespa and in-memory against SQLite). Here,
  ./gradlew build archTest against the JitPack jar: 1,732 tests, 0 failures; the runtime graph holds one
  quartz (2.13.0) and the store at b21f996c1849, no arrow.

SPELLED WITH 12 HEX DIGITS.

Prev 2e4f323c4aad = vespa-eventstore branch claude/compassionate-turing-3snl48 @ 2026-11-03 (over d75be63d9db0, below):
the cause of the search.brainstorm.world score drift, the audit that repairs it, and quartz 2.13.0.
  A COLD PROVIDER PASS NO LONGER DELETES SCORE DOCUMENTS (1185e0e). The ledger drain re-derives the
    subjects a dying process left marked, after dropping the provider pass; on a cold engine the 10040
    read comes back empty (ProviderMap returns it, uncached), every subject derives empty, and
    removeEmpties deleted each document. Measured live: dd664d5e lacked 422 of 698 named providers'
    cells, every one older than 2026-11-02 07:40 UTC. recomputeBatch and writeDerived now refuse an
    empty pass while a subject holds a scored document (ProviderPassUnserved); the drain keeps the
    marker and retries. verify refuses the same way.
  VERIFY, WHICH VERIFY_TRUST_ON_START RUNS (18ff819, e3014db). Its confirm holds the writer lock per
    GATE_SLICE (500) instead of for a whole suspect batch (up to 20,000): the longest wait a trust write
    saw behind a 1,200-subject repair went from 2.8 s to 1.1 s. Repair writes the derivation it judged
    instead of deriving again. Its seen-subject bloom is capped at 16M subjects (~58 MB), where it was
    sized by every stored card (164M here: ~590 MB). It shows on /trust.json's steps as trust-verify.
  TrustDriftRepairIT (6b3b829): the drift built on a real Vespa, found by a check, repaired.
  QUARTZ 2.13.0 (2e4f323), as this relay's pin above.
  git merge-base --is-ancestor d75be63d9db0 2e4f323c4aad   # verified

DEPLOY: nothing moves (engine/app has no diff in the range). After it: VERIFY_TRUST_ON_START=check for
  one boot, then repair (docs/configuration.md); the guard has to be running before the repair, or the
  next restart can delete what it fixed.

GATED: the store's build at 2e4f323 on quartz 2.13.0 from Central (971 unit tests, 0 failures); and its
  integration gate against Vespa in Docker at the same commit (28 classes, 53 tests, 0 failures, 1
  skipped for want of a STAGING_CORPUS export; parity 155/155; TrustDriftRepairIT among them). Here, ./gradlew build archTest against the JitPack jar: 1,706 tests, 0 failures; the
  runtime graph holds one quartz (2.13.0) and the store at 2e4f323c4aad, no arrow.

SPELLED WITH 12 HEX DIGITS.

Prev d75be63d9db0 = vespa-eventstore main @ 2026-10-30, the merge of PR #190 (parents fec452107fe8, main before,
and 9fc501742650, below). Its tree is 9fc501742650's (git diff 9fc5017 d75be63 is empty), so nothing a
deployment runs moves; the pin is on main's history, where a branch hash is not promised to stay.
  git merge-base --is-ancestor 9fc501742650 d75be63d9db0   # verified

DEPLOY: nothing moves.

GATED: the tree is the one gated at 9fc501742650 (below); here, ./gradlew build archTest against the
  JitPack jar of d75be63d9db0.

SPELLED WITH 12 HEX DIGITS.

Prev 9fc501742650 = vespa-eventstore branch ccr-dd7e4f54-qc6gf6 @ 2026-10-30 (over 596c78a862be, below): the store on
quartz 2.9.0, its local copies retired for quartz's.
  QUARTZ 2.9.0 (29d63b9), the same release as this relay's quartz pin. The store's HexKeys.isHexKey,
    Event.addressOrNull, boundedRank, the NIP-85 subject and provider walks, search expansion's References
    and the observer:/language: readers give way to Hex.isHexKey, addressTagOrNull, the NIP-85 accessors,
    SubjectReferences and SearchQuery. docIdSegment and the StemText.LANGUAGES gate stay the store's.
  WHAT THIS RELAY CAN SEE. A 30382 subject must be 64 lowercase hex (an upper-case d never ranked anyone;
    the reconciler now reports such a stored cell as an orphan). Search expansion serves upper-case e/p
    list members, lowercased, where it used to look them up and drop them. A NIP-62 vanish naming
    wss://relay:443 now covers a store opened as wss://relay (quartz's url normalizer).
  PARITY IS QUARTZ'S BATTERY. ParityCheck gives way to StoreConformance over ConformanceCorpus; NostrCorpus
    stays as the benchmarks' workload.
  git merge-base --is-ancestor 596c78a862be 9fc501742650   # verified

DEPLOY: nothing moves (engine/app has no diff in the range).

GATED: the store's build at 9fc5017 (engine 371, store 572, benchmark 22 unit tests, 0 failures) and its
  integration gate against Vespa in Docker, with quartz 2.9.0 from Central (29 run, 0 failures, 1 skipped
  for want of a STAGING_CORPUS export; parity 155/155); here, ./gradlew build archTest against the
  JitPack jar.

SPELLED WITH 12 HEX DIGITS.

Prev 596c78a862be = vespa-eventstore branch ccr-dd7e4f54-qc6gf6 @ 2026-10-30 (over 4e2e8657819b, below): one fix.
  A DOCUMENT GET NEVER LEAVES ITS DOCID SEGMENT (596c78a). The engine's event and reputation gets put
    the id straight into the document-API url, and a kind 5's e tags reach get() having passed only
    quartz's length check: a signed deletion naming "../../../../../search/?ranking=…&yql=…" (64
    characters) sent the store's own GET to /search/ with an unbounded query, and a 4xx failed the
    whole deletion. An event get now answers absent for anything but 64 hex, and both gets allow-list
    the segment. Reachable here through every kind 5 the relay or the mirror accepts.
  git merge-base --is-ancestor 4e2e8657819b 596c78a862be   # verified

DEPLOY: nothing moves (engine/app has no diff in the range).

GATED: the store's build at 596c78a (935 unit tests, 0 failures; DocIdPathTest failed before the
  fix with the injected yql reaching the mock's search handler); here, ./gradlew build archTest
  against the JitPack jar.

SPELLED WITH 12 HEX DIGITS.

Prev 4e2e8657819b = vespa-eventstore branch ccr-dd7e4f54-qc6gf6 @ 2026-10-30 (over 7e05038862db, below): one fix
and one docs commit.
  A KEY IS EXACTLY 64 HEX BEFORE IT REACHES AN EXPRESSION (92a6bae). quartz's Hex.isHex64 reads only the
    first 64 characters, and every check in the engine and the store used it alone, so an author,
    owner or trust key of 64 hex plus a tail passed the injection rule and was quoted into a document
    selection, a trust-cell YQL or a putIfNewer condition; a NIP-85 d tag "<pk>:v2" counted as a
    subject. The store's isHexKey adds the length check. This relay's own checks
    (RelayDiscovery, OpenRankingRoutes, common's isHex64) already tested the length.
  The copied quartz skills are queued to give way to quartz's distributed skill (4e2e865, docs only).
  git merge-base --is-ancestor 7e05038862db 4e2e8657819b   # verified

DEPLOY: nothing moves (engine/app has no diff in the range).

GATED: the store's build (engine and store unit suites) at 92a6bae, with the two failing tests it
  adds; here, ./gradlew build archTest against the JitPack jar.

SPELLED WITH 12 HEX DIGITS.

Prev 7e05038862db = vespa-eventstore branch ccr-dd7e4f54-qc6gf6 @ 2026-10-30 (over fec452107fe8, below): the
facade this relay's engine reach-throughs asked for, and quartz 2.8.0 (b5a8b12), which this relay forces
in the same release. What this relay reaches, each in its own commit after this bump:
  EngineReads.newestVersions (a31772a): the stored winner per (kind, author), one attribute-only
    grouping per 500 authors, for StoreProbes' replaceable drop; existingIds now books to the
    BatchInsert activity, so the mirror's dedup probes show on /pulse.json where they read as nothing.
  LensedEventStore (4458669): liveGate, scoredProfileSearch, the kind-scoped reindex,
    distinctTagValues and lensOf on both handles, so `as? LensedEventStore` replaces each switch.
  ReadShape (5db3c33): the mapping's own reading of a filter's lens and ranking.
  EngineTuning (01cd643): every VESPA_* setting, typed, with a strict fromEnv; open(tuning =) pins six
    per-process knobs. deriveConfigUrl is public.
  EngineReads.group (23fcef8): a metered, coverage-checked grouping read over an EventQuery.
  SchemaDeploy and deploySchema (8afbe69): the relay's compare-deploy-converge, in the store.
  lensOf / TrustChain (37c4cf7, 0cfec0e) and telemetry() / StoreTelemetry (07537e9).
  Not reached: authorsMissingOutbox from author scans (8e17c5e; nothing here calls it), and two
    refactors onto quartz (7854025 FilterMatcher, f97694b MemberTagFields.score), which the store
    holds equal to the code they replace.
  git merge-base --is-ancestor fec452107fe8 7e05038862db   # verified

DEPLOY: nothing moves (engine/app has no diff in the range).

GATED, the store at 7e05038862db itself: its integration suite against a real Vespa, 51 tests,
  0 failures, 1 skipped (StagingCorpusIT, which needs a STAGING_CORPUS export). JitPack built the
  commit (store-7e05038862db.jar, 962 KB, and engine; the POM names quartz-jvm 2.8.0). Here,
  ./gradlew test against it before any call site moved: 1,674 tests, 2 skipped, 0 failures; runtime
  classpath (:relay, :sync) otherwise identical, no `->` on a quartz or eventstore line.

SPELLED WITH 12 HEX DIGITS.

Prev fec452107fe8 = vespa-eventstore main @ 2026-10-29, the merge of PR #189 (over 493fe01d9ea7, below):
the store takes quartz 2.7.3, which this relay already forced, so the graph carries one quartz with
no arrow. Also on main since 493fe01d9ea7:
  A DENSE created_at SECOND IS SPLIT BY ID PREFIX, NOT SCANNED (#186, e8bc99c, 2c1bd5e). A second
    holding more ids than the walk's cursor carries (80,000) went to a document-API visit over the
    whole corpus: 22-51 minutes per scan on staging's 516M documents, so a NIP-77 snapshot over a
    NIP-85 provider's run (whole runs signed on one second) never finished, and with it the content
    and retraction audits (#185). It is now read through the attribute index in id-prefix buckets,
    and a limited walk through such a second keeps NIP-01's lowest ids: a captured provider run's
    `limit: 100000` snapshot returned 95,337 ids (4,760 missing, 97 extra) before and is exact now.
  A RESPONSE BODY THAT STALLS MID-STREAM IS CUT (#188, c0a5fae; this relay's #289). The query client
    bounds silence inside a body at 120 s, where one newestVersions probe had waited 4 h 40 min on a
    healthy HTTP/2 connection; the cut is an IOException the client already retries.
  TRUST COMMITS (#184, 535c827, a3d0df8): a clean commit makes 2 crash-marker calls instead of 3
    (about 15% of the ingest lock on a loaded 3-node cluster, #183), and a batch's untyped 10040 now
    counts when planning its cover, which had left some cards uninsured on the address-keyed path.
  git merge-base --is-ancestor 493fe01d9ea7 fec452107fe8   # verified

DEPLOY: the schema moves by a comment only (AUTO_DEPLOY redeploys once, no field moves); the
  search re-derivation is docs/migrations.md's entry for this pin.

GATED, the store at 3f931f5 (PR #189's head): its integration suite against a real Vespa
  (vespaengine/vespa:latest ed696aa1c9fc): 49 tests in 31 classes, 1 skipped (StagingCorpusIT),
  0 failures. The merge's tree is the head's (git rev-parse fec452107fe8^{tree} == 3f931f5^{tree}).
  JitPack built the commit (store-fec452107fe8.jar, 891 KB; its POM names quartz-jvm 2.7.3). Here,
  ./gradlew build against it: 1,653 tests, 2 skipped, 0 failures. Runtime classpath (:relay, :sync)
  otherwise identical: the store's two modules alone move.

SPELLED WITH 12 HEX DIGITS.

Prev 493fe01d9ea7 = vespa-eventstore main @ 2026-10-27, the merge of PR #182 (over 343926b68850, below):
the store takes quartz 2.4.0 from Maven Central (com.vitorpamplona.quartz) instead of JitPack's
c63c35ca76, the same code. Its published POMs now name a coordinate any Central consumer resolves,
and its build reads nothing from JitPack. Nothing else changed: libs.versions.toml,
settings.gradle.kts and docs only.
  ONE QUARTZ GROUP IN THE GRAPH: no com.github.vitorpamplona.quartz line is left in :relay or :sync,
    so build-logic's substitution (quartz, below) maps nothing; it stays as the guard against a
    dependency that names JitPack's group again. Runtime classpath otherwise identical; one quartz
    jar per process.
  git merge-base --is-ancestor 343926b68850 493fe01d9ea7   # verified

DEPLOY: nothing moves (no main-source change in the store).

GATED, the store at cbc0affd30a6 (PR #182's head): its integration suite against a real Vespa
  (48 tests, 1 skipped (StagingCorpusIT), 0 failures). The merge's tree is the head's
  (git rev-parse 493fe01d9ea7^{tree} == cbc0affd30a6^{tree}). Here, ./gradlew build against it:
  1,625 tests, 2 skipped, 0 failures.

SPELLED WITH 12 HEX DIGITS.

Prev 343926b68850 = vespa-eventstore main @ 2026-10-27, the merge of PR #181 (over b8984b0d0851, below,
through the merge of PR #180):
  - THE TRUST PROJECTION REACTS ONCE PER STORE COMMIT (#181). Every trust-gated ingest commit runs
    inside TrustProjection.commit: its puts and removes record per card address and the commit
    applies them in one pipelined cell write under one crash-ledger bracket. Per-call reaction
    was the ~17 minutes this relay took to store one 150,000-card GrapeRank run (address-keyed:
    one proj.write and three marker round trips PER CARD, the marker ones 32 deep on one
    document). Measured in the store (benchmark/README.md, "One assistant run"; cardRunProbe, 150k
    cards, the superseding run): address-keyed 139 -> 1,290 cards/s, default 952 -> 1,244. A
    rejected insert is a verdict, not a failed commit; a duplicate-only trust batch now settles
    the ledger like any trust write.
  - LESS ALLOCATION ON EVERY READ AND WRITE (#180): responses decoded as a stream, query and feed
    bodies streamed into the socket, one cell-add update per document (the marker write-ahead
    never reads), merged cell updates bounded at 1,024 cells.
  - VESPA_FEED_BATCH DEFAULTS TO 100 IN THE STORE (#180): unset or blank means 100, not off; a value
    that is not a number means off. compose already set 100, so nothing moves under compose; a bare
    run now batches. feedBatch's boot check is unchanged (it still refuses a bad value first).
  - QUARTZ IS ONE PIN NOW: the store at this commit names c63c35ca76 too, so the graph has no
    `->` on any quartz or eventstore line (./gradlew :relay:dependencies, :sync:dependencies).
  Nothing this relay calls changed signature: ./gradlew build compiles and passes unchanged.
  git merge-base --is-ancestor b8984b0d0851 343926b68850   # verified

DEPLOY: the application package does NOT move (engine/app has no diff in the range), so
  deployBundledSchema finds it unchanged; no reindex for the store's own change. The quartz pin
  beside it adds three searchable kinds (docs/migrations.md, PressStr).

GATED, the store at f858863d8e72 (PR #181's head): its integration suite against a real Vespa
  (./gradlew :benchmark:test -Pintegration: 48 tests, 1 skipped (StagingCorpusIT, no corpus),
  0 failures), and CI's run on that head (lint, build, integration: success). The merge's tree is
  the head's (git rev-parse 343926b68850^{tree} == f858863d8e72^{tree}), so the gate is this
  pin's. Here, ./gradlew build against it and quartz c63c35ca76: 1,625 tests, 2 skipped,
  0 failures.

SPELLED WITH 12 HEX DIGITS; JitPack serves it under both NosFabrica and nosfabrica.

Prev b8984b0d0851 = vespa-eventstore main @ 2026-10-23, the merge of PR #179 (over 9adf43c4bede, below):
search ranking judged by a graded evaluation protocol, and three changes confirmed with it.
  - ON BY DEFAULT, all in the `search` profile (an observer's NIP-50 search), each pre-registered and
    confirmed once on held-out topics (the store's docs/search-evaluation.md, section 9):
    - name-frequency damping: on a ONE-word query, a word common as a name (bitcoin, nostr) no
      longer gives every profile carrying it the perfect-match rung. Read from the node's own index,
      and off below 100 000 documents per node, so a fresh or small store ranks as before.
    - split-coverage floor: a naming field carrying under half the typed words scores on the body
      rung, not the split rung. This relay's `book of daniel` report (titles holding only `of`).
    - weak body-phrase band: a body holding the typed words adjacent and in order. It needs a
      rank-only phrase item EventYql adds to multi-word searches on that profile only.
  - KILL SWITCH, per request and without a redeploy: query(w_phrase_pop)=0,
    query(w_split_min_coverage)=0, query(perfect_df_hi)=0.
  - COST, measured in the store against its prior app: within noise on its evaluation cluster, a
    few ms per node at most on a 150k-event production sample where a common word fills the
    1 000-document rerank window (nostr 31 -> 36 ms median). This relay's slow common-word
    searches are seconds of matching, which no change touches.
  Quartz unchanged (dfe281430a). Nothing the relay calls moves: the only main-source change is
  EventYql's query text.
  git merge-base --is-ancestor 9adf43c4bede b8984b0d0851   # verified

DEPLOY: the application package MOVES. event.sd's rank profiles gain query inputs and functions
  (no field, no indexing), so no reindex and no validation override: deployBundledSchema finds the
  package changed on the first boot, deploys it and waits for convergence; later boots find it
  unchanged.

GATED, the store at b9f71841e4e2 (PR #179's head): its integration suite against a real Vespa
  (./gradlew :benchmark:test -Pintegration: 24 classes, 27 tests, 0 failures; StagingCorpusIT skips
  without its corpus), and CI's integration job, the full suite against a real Vespa, plus lint and
  build (all success). The merge's tree is the head's
  (git rev-parse b8984b0d0851^{tree} == b9f71841e4e2^{tree}), so the gate is this pin's. Here,
  ./gradlew build against it and 4be44f71c0: 1,641 tests, 0 failures; no `->` on an eventstore
  line, and quartz's dfe281430a -> 4be44f71c0 is the force, as above.

SPELLED WITH 12 HEX DIGITS.

Prev 9adf43c4bede = vespa-eventstore main @ 2026-10-23, the merge of PR #178 (over ff78c0838e6b, below):
search ranking, fresher note searches and the trusted-engagement rerank.
  - ON BY DEFAULT, NOTES RANK FRESHER: a search whose kinds are exactly [1] ranks at w_recency 30
    (the store's NOTE_RECENCY_WEIGHT) instead of the schema's 0.1. Every other search stays at 0.1,
    and so does every search of a REQ whose searches disagree (notes beside profiles), since their
    scores are merged into one order. Blind-judged on 20 real note searches from this relay (the
    store's benchmark/README.md, "Does the order make sense?"): the 0.1 pages were ~2 years old.
  - OPT-IN, `sort:links`: a search's top 100 reranked by the observer's trusted engagement, links
    by e / a / q, per person, zaps by their P zapper, capped at x3. EventIndex.scoreLinks is a new
    port member with a default body, so this relay's test indexes compile unchanged.
  - COST, measured read-only on this relay: widening a search from 20 to 100 hits costs nothing
    measurable (bitcoin ~2.8 s, nostr ~11 s either way); a gated COUNT of the top 100's links takes
    59-85 ms against a ~50 ms empty-COUNT floor. Only a `sort:links` search pays it.
  Quartz unchanged (dfe281430a). Nothing else the relay calls moves.
  git merge-base --is-ancestor ff78c0838e6b 9adf43c4bede   # verified

DEPLOY: the application package MOVES. event.sd gains the rank profile link_trust and reputation.sd
  trust_cell, both additive (no reindex), so deployBundledSchema finds the package changed on the
  first boot, deploys it and waits for convergence; later boots find it unchanged.

GATED, the store at 93cf1e155845 (PR #178's head): CI's integration job, the full suite against a
  real Vespa (success), plus lint and build. The merge's tree is the head's (git rev-parse
  9adf43c4bede^{tree} == 93cf1e155845^{tree}), so the gate is this pin's. Here, ./gradlew build
  against it and dfe281430a: 1,617 tests, 0 failures; no `->` on a quartz or eventstore line.

SPELLED WITH 12 HEX DIGITS.

Prev ff78c0838e6b = vespa-eventstore main @ 2026-10-22, the merge of PR #177 (two commits over 5f2dd9182c1a,
below): a store opens without needless deploys and feed clients.
  - SCHEMA: SchemaDeployer.serves / generationOf / awaitConverged, which this relay's
    deployBundledSchema now uses: deploy only when the active package differs, then wait for every
    Vespa service to run it. deployIfAbsent and open() are unchanged.
  - FEED CLIENT: an inert SSLContext for http endpoints (its own builder loaded BouncyCastle, ~1 s of
    a store open), none built for a read-only store (the sync), and the reputations' built on its
    first write.
  - The second commit reads the active package by path, so a config server behind a proxy or a
    config url with a trailing slash no longer reads as changed on every boot.
  git merge-base --is-ancestor 5f2dd9182c1a ff78c0838e6b   # verified

DEPLOY: nothing in the application package moves, so the boot finds it unchanged and does not deploy.

GATED: the merge's tree is PR #177's head's (git rev-parse ff78c0838e6b^{tree} == e4290cb5f1ba^{tree}).
  At e6d348a26b0d (the first commit; the second touches only SchemaDeployer.serves, which no
  integration test calls, and is covered by SchemaDeployerTest): the store's integration suite against a real Vespa (./gradlew :benchmark:test
  -Pintegration: 22 classes, 25 tests, 0 failures; StagingCorpusIT skips without its corpus) and its
  ./gradlew build. Here, ./gradlew build against it and dfe281430a, and boots of the image on a
  compose stack, measured in docs/operations.md, "Boot".

SPELLED WITH 12 HEX DIGITS, which built first time.

Prev 5f2dd9182c1a = vespa-eventstore main @ 2026-10-22, the merge of PR #176 (two commits over 46131c23b8e8,
the #175 merge below): Quartz from its own repo.
  - QUARTZ dfe281430a (see `quartz` above), its pin moved with this relay's, so the store's pom and
    this catalog name the same coordinates; the old com.github.vitorpamplona.amethyst:quartz would
    sit beside the new one on the classpath, not be forced over by it.
  - JITPACK: the store's jitpack.yml runs Gradle without $MAVEN_CENTRAL_MIRROR, for the same two
    artifacts; without it JitPack could not build the store against the new Quartz.
  Nothing else the relay calls moves.
  git merge-base --is-ancestor 46131c23b8e8 5f2dd9182c1a   # verified

DEPLOY: nothing in the application package moves, so the boot deploy is a no-op.

GATED, the store at 59a181e1b926 (PR #176's head): CI's integration job, the full suite against a real
  Vespa (success), plus ./gradlew build (838 tests) locally. The merge's tree is identical to the
  head's (git rev-parse 5f2dd9182c1a^{tree} == 59a181e1b926^{tree}), so the gate is this pin's. Here,
  ./gradlew build: 1,613 tests against it and dfe281430a.

SPELLED WITH 12 HEX DIGITS, which built first time: com.github.NosFabrica serves store and engine at
  5f2dd9182c1a.

Prev 46131c23b8e8 = vespa-eventstore main @ 2026-10-21, the merge of PR #175 (two commits over
b42e78695a8a, the #174 merge below):
  - LIVE GATE: A LENSED SUBSCRIPTION FOLLOWS ITS OBSERVER'S 10040. The LiveGate was compiled with
    the rank service the observer's list named when the REQ arrived, so a REQ opened before its
    observer had a list (a new user, or a relay still backfilling the list) trusted nobody for as
    long as it stayed open, and one whose observer moved providers kept the old one. Found by the
    fan-out test here: 100 lensed REQs open through a 200k production backfill received 0 live
    events; a lensed REQ opened before its observer's 10040 and cards were published got 0 of 300
    notes, one opened after got 300. The gate now looks the lens up per event, off the newest
    provider pass (a volatile read; one shared rebuild after a 10040 write).
  - The live read keeps lists through a refresh that reads none, as the cache does.
  Quartz unchanged (e7f23068e0). Nothing else the relay calls moves.
  git merge-base --is-ancestor b42e78695a8a 46131c23b8e8   # verified

DEPLOY: nothing in the application package moves, so the boot deploy is a no-op.

GATED, the store at 712e45ee (PR #175's head): CI's integration job, the full suite against a real
  Vespa (success), plus ./gradlew build (838 tests) locally. The merge's tree is identical to the
  head's (git rev-parse 46131c23b8e8^{tree} == 712e45e^{tree}), so the gate is this pin's. End to
  end, the relay built against a548a3116ecc (the first commit) in compose: the REQ opened before
  the 10040 got 300 of 300, and the lensed REQs of the 200-subscriber backfill received live
  events, at no change in backfill time or relay CPU.

SPELLED WITH 12 HEX DIGITS, which built first time: com.github.NosFabrica serves store and engine at
  46131c23b8e8, and the store's pom names engine at it and quartz-jvm at e7f23068e0.

Prev b42e78695a8a:

b42e78695a8a = vespa-eventstore main @ 2026-10-21, the merge of PR #174 (three commits over 3e68ee1cbb37,
the #173 merge below), only Quartz moving:
  - Quartz 99d05ee122 -> 98089642eb (amethyst #4589: an OK ends an event's delivery), with a
    corrected PR number in that note;
  - Quartz 98089642eb -> e7f23068e0 (amethyst #4591: keepConnected, auth-required: bounded,
    publishStream's window on an open socket). Nothing the store calls moves in either: no kind
    extracts or matches differently, no reindex.
  git merge-base --is-ancestor 3e68ee1cbb37 b42e78695a8a   # verified

DEPLOY: nothing in the application package moves, so the boot deploy is a no-op.

GATED, the store at 2076493e0823 (25 tests, StagingCorpusIT skipped by design, 0 failures) and at
  a40d97620920 before it, run locally. The merge's tree is identical to 2076493e0823's
  (git rev-parse b42e78695a8a^{tree} == 2076493e0823^{tree}), so the gate is this pin's.

SPELLED WITH 12 HEX DIGITS, which built first time: com.github.NosFabrica serves store and engine at
  b42e78695a8a, and the store's pom names engine at it and quartz-jvm at e7f23068e0.

Prev 3e68ee1cbb37:

3e68ee1cbb37 = vespa-eventstore main @ 2026-10-20, the merge of PR #173 (one commit over b3d22b54aa74,
the #172 merge below):
  - open(readOnly = true): a store for a process that only reads. Every write the port, the
    facade and the trust maintenance offer throws ("refused: this store was opened read-only"),
    no trust drainer and no keying migration start, and SINGLE_WRITER with it is refused. The
    sync opens its store this way when SYNC_INGEST=relay, since the relay then writes for it.
  git merge-base --is-ancestor b3d22b54aa74 3e68ee1cbb37   # verified

DEPLOY: nothing in the application package moves, so the boot deploy is a no-op.

GATED, the store at f1e54d544b4c, the PR's head: its full integration suite against a real Vespa in
  Docker (25 tests, StagingCorpusIT skipped by design, 0 failures), run locally. The merge's tree
  is identical to that commit's (git rev-parse 3e68ee1cbb37^{tree} == f1e54d544b4c^{tree}), so the
  gate is this pin's.

SPELLED WITH 12 HEX DIGITS, which built first time: com.github.NosFabrica serves store and engine at
  3e68ee1cbb37, and the store's pom names engine at it and quartz-jvm at 99d05ee122.

NO ARROW: every quartz line reads 99d05ee122, and nothing else in the graph names the store.

Prev b3d22b54aa74:

b3d22b54aa74 = vespa-eventstore main @ 2026-10-20, the merge of PR #172 (three commits over 3a6076d48f9d,
the #171 merge below):
  - a reputation update (a retraction, a cell removal) swallows only a missing document: a 404
    in Vespa's {"pathId","id"} shape. It used to swallow any failure whose message held "404" or
    "not found", so a container without the document API, a field the schema lacks, or any
    error worded that way left the cell it was meant to drop. Vespa 8.763 answers an update of a
    missing document 200, so that case never reached the check (measured);
  - a 404 from the batch handler parks the batch path for five minutes on a monotonic clock, then
    the next batch tries again. It used to switch batching off for the life of the process,
    silently. feedStatus() now ends "batch N sent" or "batch PARKED (404 xN), retry in Ns", and a
    feed.batch.parked gauge reads 1 while parked; this relay's sync card shows the parked line as
    a "feed unbatched" warning (feedOf, web/shared/sync.js), and docs/configuration.md's
    VESPA_FEED_BATCH row says what keeps it parked.
  git merge-base --is-ancestor 3a6076d48f9d b3d22b54aa74   # verified

DEPLOY: nothing in the application package moves (git diff of engine/app and bundle over
  3a6076d48f9d is empty), so the boot deploy is a no-op and nothing needs a restart.

GATED, the store at b3d22b54aa74: its full integration suite against a real Vespa in Docker (25
  tests, StagingCorpusIT skipped by design, 0 failures), run locally.

END TO END, this relay on this pin over a Vespa split into feed and query clusters
  (AUTO_DEPLOY=false, one container per list, PULSE_PUBLIC on): relay/tools/nipfe-e2e.mjs passed all
  70 checks (gzip block taken out, as for 3a6076d48f9d). 400 notes published at once on one socket
  went through the batch handler ("batch 4 sent"); with the handler deployed away, the next 400
  were all OK true, written one per request (feed ok 409 -> 809), and /pulse.json read "batch
  PARKED (404 x4), retry in 300s" with feed.batch.parked at 1.

SPELLED WITH 12 HEX DIGITS, which built first time: com.github.NosFabrica serves store and engine at
  b3d22b54aa74, and the store's pom names engine at it and quartz-jvm at 99d05ee122.

NO ARROW: every quartz line reads 99d05ee122, and nothing else in the graph names the store.

Prev 3a6076d48f9d:

3a6076d48f9d = vespa-eventstore main @ 2026-10-20, the merge of PR #171 (two commits over 907e9d847ad0,
the #170 merge below):
  - feedEndpoints / queryEndpoints on VespaEventStore.open(), VespaEventIndex and
    VespaReputationIndex: every /document/v1 request and the batch handler's (writes, the get by
    id, every visit) to the containers serving <document-api/>, every /search/ request and the
    metrics read to those serving <search/>. Both default to `endpoints`, empty to the url, so a
    single-cluster deployment is unchanged. This relay sets them from VESPA_FEED_URLS /
    VESPA_QUERY_URLS (vespaEndpoints, StoreTopology.kt), in both processes, and points the stats
    rollup's own /search/ at the first query container;
  - a 404 on a document get reads as "not stored" only in Vespa's missing-document shape (JSON
    with no error-code). A container without the document API also answers 404, and both gets
    used to read any 404 as absent: one query container in the feed list made half the gets null,
    so a kind 5 skipped the targets it could not find. Those now throw.
  git merge-base --is-ancestor 907e9d847ad0 3a6076d48f9d   # verified

DEPLOY: nothing in the application package moves (schemas, services.xml and the bundle as at
  907e9d847ad0), so the boot deploy is a no-op and nothing needs a restart. A cluster that runs
  separate feed and query containers runs its own package and sets AUTO_DEPLOY=false.

GATED, the store at 3a6076d48f9d: its full integration suite against a real Vespa in Docker (25
  tests, StagingCorpusIT skipped by design, 0 failures), run locally. Before the merge, the store
  over a split Vespa 8 (feed and query as two container clusters on one host): every request on
  its own role's cluster by Vespa's access logs, and a mixed feed list throwing where it used to
  read null. This relay's own gate is in the commit that set this line.

END TO END, this relay on this pin over that split Vespa (AUTO_DEPLOY=false, VESPA_FEED_URLS and
  VESPA_QUERY_URLS one container each): relay/tools/nipfe-e2e.mjs passed all 70 of its checks with
  the gzip block taken out (an empty store answers too little to compress), EVENT's accept,
  read-back, duplicate, forged and stale-replaceable cases among them. The access logs: the feed
  cluster served only /document/v1 (its 9 404s the markers and new ids a fresh store does not
  hold, read as absent), the query cluster 235 /search/ and nothing else, the stats rollup's
  included.

SPELLED WITH 12 HEX DIGITS, which built first time: com.github.NosFabrica serves store and engine at
  3a6076d48f9d, the store's pom names engine at it and quartz-jvm at 99d05ee122, and the engine jar's
  vespa-app.zip still carries components/eventstore-bundle.jar and the handler (checked).

NO ARROW: every quartz line reads 99d05ee122, and nothing else in the graph names the store.

Prev 907e9d847ad0:

907e9d847ad0 = vespa-eventstore main @ 2026-10-19, the merge of PR #170 (over d37c1fb2eea3, the #168 merge
below, through #169):
  - #169, #170: benchmark/README.md's "The fixed cost of a put, on a warm engine" and "More than
    one document per request" (documentation);
  - #170: a batch feed handler. A container bundle (the store's new :bundle module) packed into
    the application package under components/ and bound at /eventstore/v1/feed: one request
    carries many /document/v1-shaped puts, dispatched through the container's own document API,
    answered once every one is. VespaEventIndex.putAll uses it when VESPA_FEED_BATCH > 1, re-puts
    anything not confirmed through the feed client, and falls back to /document/v1 for good on a
    404. 100 per request: 28-31% less Vespa CPU per live-relay event, 40-60% more docs/s on three
    cores; stored fields and every store query's hits, relevance and rank features identical.
    docker-compose.yml turns it on at 100 for both processes; the boot checks the value
    (feedBatch, StoreTopology.kt), since the store reads it leniently.
  git merge-base --is-ancestor d37c1fb2eea3 907e9d847ad0   # verified

DEPLOY: both processes deploy the bundled application package at every boot (AUTO_DEPLOY), so the
  handler reaches Vespa with the restart that brings this pin. Until it serves, the store gets 404
  and writes one per request. No reindex, no re-feed: nothing stored changes.

GATED, the store at 73e71a1 (the #170 head; the merge's tree is the same): its unit build and the
  full integration suite against a real Vespa in Docker (25 tests, StagingCorpusIT skipped by
  design, 0 failures), run locally, every IT deploying the package with the bundle. This relay's
  own gate is in the commit that set this line.

END TO END, this relay on this pin (relay/tools/ingest-bench/bench.sh, the first 20,000 events of a
  live-relay slice, a fresh store per arm, one host): VESPA_FEED_BATCH=0 published 269 ev/s at 9,000
  us of Vespa CPU and 3,350 us of relay CPU per event; VESPA_FEED_BATCH=100 published 391 ev/s at
  6,650 and 1,750, with the p99 OK 20.8 s -> 9.4 s. Both arms accepted 19,999 and refused one (an
  expired event). Vespa's access log counted 0 requests to /eventstore/v1/feed in the first arm and
  464 in the second. Short runs on fresh engines: the ratios carry, the absolutes do not.

SPELLED WITH 12 HEX DIGITS, which built first time: com.github.NosFabrica serves store and engine at
  907e9d847ad0, the store's pom names engine at it and quartz-jvm at 99d05ee122, and the engine jar's
  vespa-app.zip carries components/eventstore-bundle.jar and the handler in services.xml (checked).

NO ARROW expected: nothing else in the graph names the store.

Prev d37c1fb2eea3:

d37c1fb2eea3 = vespa-eventstore main @ 2026-10-18, the merge of PR #168: five commits over store
main 0aed31fda8 (below), and no change over its head 7d635159d7fe (git diff is empty):
  - the feed body written into a char array (JsonChars): the relay's CPU per published kind 3
    fell from 550/523 us to 513/490 (docs/ingest-benchmark.md's harness);
  - event.sd pins the document language ("en") instead of having Vespa detect it: Vespa's CPU
    per event 1,701-1,767 us -> 1,310-1,533 on a 404k-event slice of the live relay. Deploys
    with no validation override and no reindex;
  - 3-character CJK words and voiced kana reach a note body (exact recall of 3-character
    Japanese and Chinese words 3.6% / 8.3% -> 100%);
  - language:pt / language:es: the store stems Portuguese and Spanish bodies into
    search_text_pt / search_text_es (Lucene 9.12.2 light stemmers, Apache-2.0, now on this
    relay's runtime classpath via the store's engine), so a search with the hint reaches a
    word's other forms, ranked below the typed form. Two new index fields: the schema deploy is
    additive;
  - the review fixes on top: the language guess no longer lets URL pieces, bech32 strings or
    words shared with French/German/Italian vote, stemFields costs 4 us per kind 1 instead of
    26 (the relay's feed writer runs it), and language:pt-BR names Portuguese.

DEPLOY STEP: the stems of notes stored before the deploy come from the FTS reindex, which now
  re-puts every body that reads as Portuguese or Spanish (about 1% of kind 1s; on every walk,
  since the columns cannot be read back). After the schema deploy:
    REINDEX_FTS_ON_START=true REINDEX_FTS_KINDS=1   # or unset KINDS for every body kind
  git merge-base --is-ancestor 0aed31fda8e8 d37c1fb2eea3   # verified

GATED, the store with quartz 99d05ee122: its CI on the merged head 7d635159d7fe, lint, build
and integration against a real Vespa, all green; locally, the full integration suite on
04495876a406 and, on 7d635159d7fe, the unit build plus SearchBodyGramIT, RankRegressionIT and
VespaParityIT, green. This relay's own gate is in the commit that set this line.

SPELLED WITH 12 HEX DIGITS, which built first time: com.github.NosFabrica serves store and engine
at d37c1fb2eea3, and the store's pom names engine at it and quartz-jvm at 99d05ee122. The branch
pins before it were spelled with 40, because the 12- and 10-digit spellings of 04495876a406 hit
the transient maven-publish resolution failure on their first builds (com.vanniktech.maven.publish
0.37.0 not found), which JitPack keeps per version string.

NO ARROW expected: nothing else in the graph names the store.

Prev 7d635159d7fed1aaab82b6979f7ba59b6a003c45 and 04495876a406f0a5f88268f7445a80b2c47113f6 (this
branch only: PR #168's head, and its first four commits without the review fixes). Prev 0aed31fda8e8:

Prev 437712208b = vespa-eventstore branch claude/awesome-edison-x5mb5y, one commit over 94aad0feea7e:
the feed body written in one pass instead of through a JsonObject tree (EventDoc.feedJson,
byte-identical to the tree, checked over all 65,536 UTF-16 units). Engine code only; the relay's
CPU per published kind 3 fell 3-5% (docs/ingest-benchmark.md).
  git merge-base --is-ancestor 94aad0feea7e 437712208b   # verified

GATED, on this pin with quartz 96100f4309200bca4a9cbacfa7bd4ab9bceaf1d1: the store at 437712208b,
its unit build (799 tests, 0 failures) and its integration suite against a real Vespa 8.763.13
in Docker (23 tests, 22 passed, StagingCorpusIT skipped by design, 0 failures), read off the
result XML. This relay's own gate is in the commit that set this line.

SPELLED WITH 10 HEX DIGITS: the full 40-digit spelling's first build hit the same transient
maven-publish resolution failure as 94aad0feea; `com.github.NosFabrica` serves store and engine
at 437712208b.

LEXICOGRAPHIC: '4377…' < '94aa…': the losing direction, moot — nothing else names the store.


0aed31fda8 = vespa-eventstore main @ 2026-10-17, the merge of PR #167: store main 28a6020ca1c4
(above) plus the one-pass feed writer (437712208b, below), VESPA_FEED_COMPRESSION (the feed
client's compression switch; its default stays `auto`, docker-compose.yml sets `none`,
docs/ingest-benchmark.md), and the store's own quartz pin moved to 99d05ee122, this relay's.
Store code over 28a6020ca1c4 is the feed writer and that switch; over ece7b81ca8 (this branch's
previous pin) only the quartz pin and its notes.
  git merge-base --is-ancestor 28a6020ca1c4 0aed31fda8   # verified
  git merge-base --is-ancestor ece7b81ca8 0aed31fda8     # verified

GATED, the store at 307e83f (its merged head) with quartz 99d05ee122: its unit build (803 tests,
0 failures, run locally) and its CI on that commit, lint, build and integration against a real
Vespa, all green (integration finished after the merge). The integration suite last ran locally
at ece7b81ca8 (23 tests, 22 passed, StagingCorpusIT skipped by design, 0 failures); nothing the
store calls moved between the two quartz pins. This relay's own gate is in the commit that set
this line.

SPELLED WITH 12 HEX DIGITS: the 10-digit spelling's first JitPack build hit the transient
maven-publish resolution failure again (com.vanniktech.maven.publish 0.37.0 not found), and JitPack
keeps a failed build per version string. com.github.NosFabrica serves store and engine at
0aed31fda8e8, and the store's pom names engine at 0aed31fda8e8 and quartz-jvm at 99d05ee122.

LEXICOGRAPHIC: '0aed…' < 'ece7…': the losing direction, moot — nothing else names the store.

Prev ece7b81ca8 and 75be510686 (this branch only): PR #167's head with quartz e5bdf1bd37, and
before that 020e714858. Prev 28a6020ca1c4, 437712208b (above), 94aad0feea7e.

The event store this relay serves, from JitPack (vespa-eventstore @ commit).

e1ecd7f23e = store main through PR #97, ten commits over 2bc79f5f40, and the
INVERSE of the last one. That bump moved where rows land and left the cluster
alone until the corpus was re-derived; this one moves no row and re-derives
nothing, and its one deployment step is a RESTART that the deploy reports
success without doing. What it changes is what a read COSTS — a NIP-45 COUNT
that was recalling the page it summarizes, and a NIP-50 search that was
matching on one core — plus one gate that a search operator this relay
documents had stopped reaching.

IT ASKS FOR NO NEW QUARTZ. e1ecd7f23e's own libs.versions.toml still names
cecc3287b2, the string pinned above, so the store line moves alone this time
and the note over the quartz line stands exactly as written.

WHAT MOVED, in the store's own commits — the first two are what this relay
pays for:

  A SEARCHING COUNT NO LONGER RECALLS THE PAGE IT SUMMARIZES. A ranked or
    searching NIP-45 COUNT answered with `index.rawSearch(q).size` — a full
    document summary per counted event (id, pubkey, created_at, kind, tags,
    content, sig, owner) over the wire and through the JSON decoder, to
    produce an integer — and a COUNT reaches the store carrying
    `limit: 100000`, so that is 100 000 documents at ~0.7ms each. Measured on
    the production relay (2026-09-01): `bitcoin` cost 76.0s to COUNT against
    4.9s to SEARCH the same thing, `nostr` 84.7s against 19.2s. The tell that
    the excess was DOCUMENTS and not matching is that nostr's match set is
    three times bitcoin's while the excess on both rows is the same minute.

    `EventIndex.count` now asks the engine for hits=0 and reads the response's
    own `totalCount`, which already has the trust gate's subtraction applied
    — the property that makes this legal at all, since a lensed REQ serves
    less than it matches and the plain grouping counts the UNGATED set.
    Measured against a real Vespa on 360k staging events under a real
    65k-pubkey web of trust, totalCount equalled the documents actually served
    at every floor from 0 to 95 (12 215 ungated, 4 950 at floor 20, 530 at
    floor 95) — 39ms against 4 559ms, with zero documents crossing the wire.
    Two profiles stay off that path for OPPOSITE reasons, and
    `EventYql.countProfileOf` is that decision: `recency` gates nothing, so
    the grouping already counts it exactly; `recency_gated` does gate, so it
    counts on its full-scan twin — a match phase CAPS totalCount. The
    STORE-C01 clamp to the filter's limit is unchanged, so every answer is the
    number it already was.

    WHAT IS NOT AFFECTED, because it is easy to read this as a stats change:
    /stats.json's rows are StatsYql groupings and never were NIP-45 counts,
    and readiness.js and the monitor page count plain `kinds`/`authors`
    filters, which took the grouping path before this bump and take it after.
    The 76-second row is a SEARCHING count — something a client sends us.

  THE MATCH THREADS GO TO THE ONE QUERY THAT CANNOT BE MADE SMALL, and this
    is the half that does NOT arrive by deploying — see step 2 below.
    `services.xml` moves `numthreadspersearch` from 1 to 4, but as a CEILING
    rather than as the setting every query gets: it is a per-query parameter a
    query may only lower, and `EventYql.MATCH_THREADS` asks for a single
    thread on every shape that is not a relevance search over an unbounded
    match set — plain recall, both match-phase profiles, counts, groupings,
    the snapshot walk, and the expansion's keyed lookups.

    The shape that keeps the headroom is the one no request can shrink: a
    NIP-50 search for a common word matches millions of postings and SCORES
    every one of them, and measured read-only against staging the same `nostr`
    costs 19.4s at limit 1, 19.2s at limit 50 and 23.0s at limit 500.
    `searchTrace`, new in this range, is the harness that says which half is
    the cost: it ablates one clause family at a time off EventYql's own
    assembled query and prints totalCount beside every row, so a variant that
    got fast by matching LESS cannot pass for a speedup. Its answer is that
    every loose matcher is load-bearing recall — the body's trigram phrase net
    is 12% of the plan for `nostr`, the near-attribute prefix/fuzzy clauses
    32% for `bitcoin` — so what is left to take is parallelism, which changes
    no answer.

    MEASURED (4-core container, 360k staging events, query instant pinned):
    bitcoin 44.6ms -> 25.1ms, nostr 84.3ms -> 44.1ms, lightning 23.9 -> 17.0,
    zap 12.8 -> 10.1. The served page is byte-identical at every thread count
    across 20 terms at both page depths, which MatchThreadPageIT pins against
    a real Vespa. The price is 3.8% of throughput — 85.0 q/s at one thread
    against 81.8 at four, eight concurrent clients.

  `filter:rank:gte:N` NOW DELETES A SPLICED ROW. README.md documents that
    operator, and it was being honoured for every row on a page except the
    ones a Trusted List spliced in — the one place a reader cannot see it
    failing. It is fallout from the pin this replaces: §13.1 deliberately
    stopped multiplying a member's placement by `wot_mult()`, and that
    multiply was the only thing suppressing a member below the floor.
    `spliced_member` declares no rank-score-drop-limit, so `wot_mult()=0`
    never DELETED a hit even then — it pinned the score to 0, which was at
    least the bottom of the page, and `max(member_rung(), …)` now floors that
    straight back up into the affiliation band.

    The gate returns as its own number rather than by restoring the multiply,
    because `query(min_rank)` has the other job on that profile: it anchors
    the trust curve inside `delegated_place()`, so raising it to gate would
    MOVE every member it did not drop. `query(member_floor)` gates and does
    nothing else, defaults fail-open below every real user_score, and pairs
    with a drop-limit only that sentinel can reach. It travels only when the
    reader ASKED for a floor: the default one this relay stamps on every
    lensed read deliberately does not, since a member is on the page because a
    provider the reader enrolled vouched for it, and gating that on the
    reader's own opinion of a stranger would leave the delegation serving
    nothing — the same reading, and the same DEFAULT_MIN_RANK line,
    RelayProtocolTest already pins for the declaration companion.

  THE EXPANSION'S LOOKUPS ARE PLANNED BEFORE THEY ARE SENT. A pointer's own
    relevance is a query-level rank feature, so two Trusted Lists that ranked
    differently cannot share a subject lookup — on a ranked page that is one
    lookup per list, and they went out INLINE, one after another: up to 64
    SEQUENTIAL engine queries on a single searching REQ. Every lookup a lens
    needs is now planned first, sent at QUERY_FANOUT, and folded back IN PLAN
    ORDER (`mapBounded`, not `forEachBounded`, precisely because it preserves
    list order — `putIfAbsent` still files a subject two pointers name under
    the better-ranked one, so the answer is identical). The budget moves from
    a private `MAX_LOOKUPS` to `SearchExpansionLimits.maxLookups`, still 64,
    and now cuts a DEFINED place: plan order is page order, which on any page
    that can be sorted is relevance order, so a page too wide for the budget
    loses the subjects of its worst-ranked pointers rather than of whichever
    family the loop nesting happened to reach last.

  AND TWO GUARDS ON PATHS NOTHING REACHES YET. `EventSelection.build` returns
    null for a query carrying `idWeights`/`authorWeights`: a dotProduct is a
    RECALL constraint a selection has no form for, so omitting it handed back
    a selection that streams the whole corpus while looking like it named a
    few hundred keys — the silent-superset failure that builder returns null
    to avoid. And `isPureIdLookup` no longer sends a weighted id set down the
    document-API get path, which sees neither the dotProduct nor the rawScore
    the member rung ranks on. Neither is reachable from the store today (the
    expansion's weighted lookups go to searchRanked), which is the argument
    for guarding them now rather than after something wires them up.

WHAT IT COSTS THIS REPO.

NOTHING TO COMPILE. `EventQuery.memberFloor` is defaulted and the store fills
it in itself, off the `minRank` this relay already sends;
`SearchExpansionLimits.maxLookups` is defaulted; and `EventIndex.count` gained
KDOC ONLY, no new abstract member — which is worth checking rather than
assuming, because RelayProtocolTest implements `EventIndex` by hand.

TWO DEPLOYMENT STEPS, AND THE SECOND IS THE ONE `AUTO_DEPLOY` CANNOT DO.
Both report success while doing nothing if skipped — docs/migrations.md
carries this bump as its own entry:

  1. THE SCHEMA DEPLOYS ITSELF. `event.sd` changed, and it is rank-profile
     work only — one rank input (`query(member_floor)`), one first-phase
     expression and one `rank-score-drop-limit`, all inside `spliced_member`;
     not one `field`, `indexing`, `attribute` or `match-features` line moves.
     `AUTO_DEPLOY` on boot is the whole migration and `configChangeActions`
     should carry nothing to act on. Read it anyway, per docs/migrations.md.

  2. RESTART VESPA. THIS IS THE STEP. `numthreadspersearch` is
     `restart`-flagged in Vespa's own proton.def (`numthreadspersearch int
     default=1 restart`), so the deploy NAMES the change and does not make
     it. Measured by deploying the store's package at 2bc79f5f40 and then at
     e1ecd7f23e onto one Vespa (2026-09-02): the second answers
     `activated: true` carrying
     `configChangeActions.restart[0].serviceType = "searchnode"` with the
     message `proton.numthreadspersearch has changed from 1 to 4`, and 95
     seconds later the `vespa-proton-bin` process still carried its original
     start time. (`refeed` and `reindex` came back EMPTY on that same
     response, which is step 1 confirmed rather than assumed.) That is
     exactly the trap AGENTS.md records for `<jvm options>`, one store bump
     later and on the CONTENT side rather than the container — and here
     skipping it is a silent NO-OP rather than an outage:
     `ranking.matching.numThreadsPerSearch` may only LOWER the configured
     ceiling, so EventYql's ask for four threads is clamped back to one, the
     search keeps the latency this bump exists to halve, and every log line
     and every answer stays correct. `docker compose restart vespa`,
     deliberately, after the deploy — and confirm it by the searchnode's
     START TIME, since `vespa-get-config` and proton's own `/state/v1/config`
     both report the new value on a node that never restarted
     (docs/migrations.md has all three).

  AND NO RE-FEED, unlike the two pins before it. Nothing changes what a put
  derives: quartz is unmoved, no feed-side tokenization moved, and no column
  here is written differently. `REINDEX_FTS_ON_START` stays off.

THE GATE AT THIS COMMIT, per AGENTS.md's rule — the relay's own tests run on
InMemoryEventIndex and cannot see a Vespa-only regression:
  git clone https://github.com/NosFabrica/vespa-eventstore && cd vespa-eventstore
  git checkout e1ecd7f23e
  DOCKER_MIN_API_VERSION=1.24 dockerd &          # AGENTS.md: no daemon by default
  TESTCONTAINERS_RYUK_DISABLED=true ./gradlew test -Pintegration --max-workers=1 --no-daemon
Run HERE: 48 suites, 520 tests, 0 skipped, 0 failures, 24m27s (`skipped="0"`
read off the result XML, not off `BUILD SUCCESSFUL`, per AGENTS.md — a run
whose ITs all abort on `assumeTrue(dockerAvailable())` prints the same line).
FIFTEEN ITs stood up a real Vespa, and TWO of them are this bump's own.
MatchThreadPageIT reads the page back at one, two and four match threads and
requires the same ids in the same positions, with the query instant PINNED on
every arm — without that the recency multiplier moves under the runs and a
difference proves nothing about threads, which is the trap that test was
written after walking into. SearchCountIT pins the count in PAIRS: it must
equal the page the same query serves AND be strictly smaller than the raw
match set wherever the floor bites — a grouping count passes the first half
and fails the second, which is the whole anti-regression. SplicedMemberWeightsIT
grew the case the gate above exists for: at a floor of 20 exactly the member
this observer trusts at 90 survives, placed exactly where it was (the gate
admits, it does not rank), and the floorless read still returns all four. Up
from 46 suites / 510 tests at 2bc79f5f40 — the two new suites and ten tests
are exactly this range's.

DIRECTION: 2bc79f5f40 is a strict ancestor of this (`git merge-base
--is-ancestor`, not the dates).

LEXICOGRAPHIC: '2bc7…' < 'e1ec…' ('2' < 'e'), so this sorts ABOVE the pin it
replaces — the SAFE direction, the way the last one did not go. Read it for
exactly what the note at the top of this file says it is and no further: it
records that THIS bump would survive a conflict, not that one happened and
not that the pin took. Nothing else in the graph names vespa-eventstore, all
four `api(...)` declarations take this one version ref, and there is no
`force(libs.vespa.eventstore.store)` anywhere because no conflict has ever
been possible. The proof stays the resolved graph — every eventstore line
reads e1ecd7f23e with no `->`:
  ./gradlew :relay:dependencies --configuration runtimeClasspath | grep -E "quartz|eventstore"

9f07b0b30a = vespa-eventstore main @ 2026-09-04 (PR #98, the trust descent).
THE BUMP THE SEARCH LATENCY WORK WAITED ON: a ranked search under an observer
now walks the trusted authors' documents (`author_max_rank >= T`, a rung
the store PROVES is the exact page from the profile's own constants) instead
of a common word's postings — measured on a 1.28M-note slice of staging
page-identical to this pin's, `the` 154ms -> 46ms, and estimated 0.5-1s on
staging where it is 16s. docs/search-latency.md has the whole account. On
the wire NOTHING moves: a REQ still answers its events in final rank order,
then EOSE, so no relay code changes with this line. What DOES happen at boot
is the store's own one-time walk writing `max_rank` onto every reputation
document (~340k on staging), with the descent off until it returns — the
`trust descent:` boot line in RelayMain says when.

Quartz stays at cecc3287b2: the range e1ecd7f23e..9f07b0b30a touches no
quartz pin (one commit, the descent, plus its merge).

The store's integration gate ran against c89ed18 — the branch head, whose
tree the merge commit 9f07b0b30a carries UNCHANGED (`git diff c89ed18
9f07b0b30a` is empty; main was its ancestor) — 18 tests, 0 failures,
16m42s, on 2026-09-04.

DIRECTION: e1ecd7f23e is a strict ancestor of this (`git merge-base
--is-ancestor`).

LEXICOGRAPHIC: '9f07…' < 'e1ec…' ('9' < 'e'), so this sorts BELOW the pin it
replaces — the direction that would LOSE a conflict, exactly as the note at
the top of this file warns a hash may. It costs nothing here for the reason
the previous note gives: nothing else in the graph names vespa-eventstore,
so there is no conflict to lose. It is written down so the next reader does
not take the previous bump's "safe direction" as a property of the pin.

e0e638d73f = vespa-eventstore main @ 2026-09-04 (PR #99, the descent after
its first deploy). THREE THINGS, all learned on staging the day 9f07b0b30a
went out: the `max_rank` walk RETRIES a refused engine instead of leaving
the descent off for the life of the process (the walk started as Vespa was
being OOM-killed and died on its first page); a read the trust projection
WRITES FROM — the card fetch under every derivation, the 10040 read under
the attribution map — now refuses an answer the engine cannot call full or
served short of its count (17k reputation documents were removed by a
boot-time recompute derived from a fetch that missed cards; the read path's
rounded-100 carve-out is right for a page and wrong for a delete); and
`VESPA_TRUST_DESCENT=off`, the operator's switch, because with the descent
ON staging's descending shape got SLOWER (`bitcoin` 2.7-4.4s -> 8.4-14s,
text-only and recency controls unchanged): on that two-node cluster Vespa
walks the word's postings and filters by the imported range instead of
driving by it, so each rung costs a full walk. docs/search-latency.md and
docs/configuration.md carry both accounts; the boot line in RelayMain now
says which way the switch is set, which is the one relay change here.

Quartz stays at cecc3287b2: the range 9f07b0b30a..e0e638d73f touches no
quartz pin (three commits and their merge).

The merge commit e0e638d73f carries the branch head b139c57's tree
UNCHANGED (`git diff b139c57 e0e638d73f` is empty; main was its ancestor).
Engine 174 and store 343 unit tests ran on b139c57; the integration gate's
standing on this pin is recorded below the bump that ran it, if one did.

DIRECTION: 9f07b0b30a is a strict ancestor of this (`git merge-base
--is-ancestor`).

LEXICOGRAPHIC: 'e0e6…' > '9f07…' ('e' > '9'), so this sorts ABOVE the pin it
replaces — the safe direction, and as the previous two notes say, one that
has never been needed: nothing else in the graph names vespa-eventstore.
ec2976b679 = vespa-eventstore main @ 2026-09-04, the merges of PR #104 and
#105 (the lock audit) over #103's grouping aggregate.

WHY THIS BUMP: the trust-gate split shipped with the locks in the wrong
order. A card took `writes` and then waited for `trustGate` WHILE HOLDING IT,
so for the length of a drain slice every plain writer in the process queued
behind the card — measured here at a 20s hold on `lock.ingest.hold` with
`lock.ingest.trust.wait` at 13,645,290ms. `cedd2aa` inverts it: the gate is
taken first, holding nothing, then `writes` for one short hold. It also
splits pure-record batches so only the card portion pays the gate at all,
and `364d419` makes the dirt ledger lock-free.

WHAT IT DOES NOT FIX, so the next reader does not expect it to: the trust
derive still reads inside the gate, ~25,000 documents per 50 subjects
(FETCH_CHUNK), ~14.5s per 500-subject slice. One kind-10040 provider-list
change re-derives every subject its services ever scored — three of them in
24h produced ~4 hours of gate time here. Cards stay slow; what this bump
frees is everything that is NOT a card, above all the monitor's kind-30166
verdicts, which had fallen to ~1/min with 18,157 grades still to restore.
Superseded: 8a643d4e27 = the merge of PR #103 — the grouping aggregate the
discovery fast path calls.

ON A MAIN COMMIT AGAIN. #196 merged while this line still named
`claude/distinct-tags-grouping`'s own sha, which resolved (that commit is an
ancestor of the merge) but left `main` carrying a branch dependency. The two
repos land in one order — store PR first, then re-pin, then the relay PR —
and this is the step that gets skipped when both merge together.

Superseded: 3cadb285d5 = the merge of PR #102, which
fixes a bug #101 shipped: the trust gate was taken by `insert` but not by
`batchInsert`, `transaction` or the sweeps, so the mirror's BULK card ingest —
which writes reputation cells inline — ran with no exclusion against the trust
drain. Do not pin ea7077fbbc (the #101 merge): it carries that bug. Back
on a MAIN commit: the three pins before this one named branch commits while
that PR was open, which is a dependency `main` must never carry.

What it brings, in the order it happened: the lock instrumentation
(`IngestStats.snapshot()` with calls/mean/max, a live `heldNow()` holder,
`proj.fetch` split into `.derive`/`.maxrank`), the per-slice write gate it
found, and the trust-gate split that followed. Measured on staging: a client
write 32-42s -> 0.05s, mirror ingest 0 -> 2,884 ev/s.
27d43f84c1 = vespa-eventstore main @ 2026-09-06, the merge of PR #121 — the
service walk falls back to the document-API scan when the engine cuts its
sorted read. THE FIX for the projection that stopped at 236 of 342 services.

WHAT WAS HAPPENING. The walk lists a service's card ids through SEARCH with
`order by created_at desc`. A sorted read is one Vespa is PERMITTED to
truncate — `sorting.degrading` defaults true — and it reports the truncation
as `match-phase`. The coverage guard then correctly refuses the partial
THE PULSE CAN NAME WHO MADE THE ENGINE WORK (#132), plus the package
restructuring (#131) this pin already carried.

#132 answers two questions this deployment could not, each of which cost real
time here:

WHO ASKED. CostLedger booked engine cost per rank PROFILE and nothing said
who made it do that, so attributing load meant an ablation — on 2026-09-06
the only way to find what drove ~20M docs/s was to scale the mirror to zero
and watch it fall. engineQuery now also books (activity, profile, shape),
heaviest first. Shape, never terms: the pulse page is admin-gated BECAUSE it
quotes searches, and attribution must not become a second search log.

WHAT THE ENGINE HAS LEFT. EngineResources reads proton memory/disk and
feed-block per content node from /metrics/v2/values — the SAME endpoint the
store already queries, so no new port or config. This deployment lost two
content nodes to OOM on 2026-09-07/08 (one on an app-package activation at
0.810, one on a routine restart at 0.808) and in both cases the numbers that
would have predicted it were only reachable by hand.

DIRECTION: b767bdb7a8 is a strict ancestor of this — main plus #132.
  git merge-base --is-ancestor b767bdb7a8 58011b670c   # verified

ALSO #133, which wires the headroom probe: #132 shipped EngineResources as
DEAD CODE — parsed, tested, and constructed nowhere, so the feature did not
exist and every test still passed because they drove the parser seam. The
store now references the index accessor, so deleting either end breaks the
build; the guard is the compiler, not an assertion.

LEXICOGRAPHIC: '5801…' < 'b767…' ('5' < 'b'), the unsafe direction. No
`force(…)`: nothing else in the graph names vespa-eventstore. Every
eventstore line must read 58011b670c with no `->`:
  ./gradlew :relay:dependencies --configuration runtimeClasspath | grep -E "quartz|eventstore"

Superseded: b767bdb7a8 = #131, the package restructuring (every package one
owning module, a read-only engine handle on the front door), published 1.0.1.
d0e25c3325 = #130, the trust descent removed — measured 1.6-4x SLOWER than
no descent because the rung was a range over an imported field with no
posting list to seek. ab90b08f02 = #128 (the streamed visit's server
deadline, which is what finally let the projection finish).

Superseded: 4c2b026cfc = #127. 61b39e7280 = #125. a2499fa4c1 = #126.
cba205940b = #124. 1211420526 = #122 + #123. 27d43f84c1 = #121.
52ac77e5ac = #120. 34fb127523 = #119. 02b528a85a = #118. 8f353d8d05 = #117.
2fa2b67141 = #116. a23a6a3a68 = #113/#114. aca0552c4e = #112.
53441182f5 = #108.
WIDER CURSOR PAGES (#134). An id walk is billed per PAGE, not per id: a page
is `order by created_at desc` with a limit, and proton matches every document
in the cursor's remaining range, sorts, and returns the top N — the limit
never touches the matching, which is nearly all of the cost. PAGE_IDS went
2,000 -> 20,000, which is ~5.4x less work on the largest consumer this
cluster has.

WHY IT MATTERED HERE: read off the mirror's own pulse (`engineByCaller`, made
reachable by relay #230), the Snapshot walks were 79.3% of ALL engine time on
staging — 10.9 of 13.7 core-hours in 14.5h, across 653,476 pages that matched
148,493,275,456 documents between them, on a cluster with NO USERS.

Measured on staging, same shape, only the limit varying (totalCount 2,809,568
and coverage.full at every size): 2,000 -> 0.122s/page, 20,000 -> 0.227s,
50,000 -> 0.363s, 100,000 -> 0.643s. Ten times the rows for 1.86x the time.
100,000 is not a value it may take: the fetch is PAGE_IDS + TIE_SLACK and a
page over the query profile's maxHits cap is refused outright, not trimmed.

DIRECTION: 58011b670c is a strict ancestor of this.
  git merge-base --is-ancestor 58011b670c 2e05757a41   # verified

LEXICOGRAPHIC: '2e05…' < '5801…' ('2' < '5'), the UNSAFE direction — this
sorts BELOW the pin it replaces, so a conflict would resolve away from it. No
`force(…)`: nothing else in the graph names vespa-eventstore. Every
eventstore line must read 2e05757a41 with no `->`:
  ./gradlew :relay:dependencies --configuration runtimeClasspath | grep -E "quartz|eventstore"

THE SCAN WALK IS TIMED (#135). `visitIdsByScan` had no instrumentation of any
kind while every sibling branch had it -- walk.cursor.decide, walk.ids.page,
walk.ids.tiegroup, walk.cursor.countat -- and a document-API visit is not a
query either, so it books no engine time against any caller on the pulse. A
walk could read every document in the corpus and look, on every instrument the
process has, like a walk doing nothing.

Taken to close a 44x hole in the accounting. On staging with NO USERS: sync
drives ~15.5 cores of Vespa (proved by scaling sync to 0 -- CPU fell to 0.26
cores in 90s and stayed), Vespa matches ~7.0M docs/s on the event doctype, and
the store's query ledger accounts for 160k/s. The scan is the only path to
Vespa that is neither a recorded query nor a timed stage.

It is also the standing explanation for two fixes that moved no CPU: the
age-banded schedules and #134's wider pages both touch the CURSOR path only,
and the scan cannot narrow -- a selection is evaluated per document, so
`created_at` bounds shrink what is RETURNED, never what is READ.

NEW STAGES: `walk.scan`, `walk.scan.page`, `walk.scan.unselectable`. Read them
with `walk.cursor.decide`, which counts every choice: decide-minus-scan is how
often the cursor won. MEASURES, DOES NOT FIX -- shipped to kill or confirm the
hypothesis, not on the assumption it is right.

DIRECTION: 2e05757a41 is a strict ancestor of this.
  git merge-base --is-ancestor 2e05757a41 3c6f651a1c   # verified

LEXICOGRAPHIC: '3c6f…' > '2e05…' ('3' > '2'), so this sorts ABOVE the pin it
replaces -- the SAFE direction, unlike the last two bumps. Every eventstore
line must still read 3c6f651a1c with no `->`:
  ./gradlew :relay:dependencies --configuration runtimeClasspath | grep -E "quartz|eventstore"

ELEVEN KINDS BECOME SEARCHABLE (#136). The first store pin in this file that
carries no store code at all: `git diff 3c6f651a1c..c11472eb18` is five files,
and the only one under `src` is a test. What it carries is the QUARTZ pin
above — the store's own libs.versions.toml moves cecc3287b2 -> a8e8778265, and
`force(libs.quartz)` means this repo has to move with it or the bump is a
no-op. Read the quartz note for what upstream changed; this one is about what
the relay has to DO about it.

WHAT THE RELAY GETS: kinds 31, 32, 33, 818, 30040, 30041, 30045, 30142, 31987,
32176 and 34259 now parse as `SearchableEvent`, so `SearchExtractors.extract`
derives search columns for them on put where it derived none before. Nothing
else about a put changes, no column is written differently for any other kind,
and `event.sd` does not move — so there is no deploy step, nothing for
`configChangeActions` to report, and no restart.

RECALL IS FORWARD-ONLY UNTIL THE WALK RUNS, and that is the one thing about
this bump that is not free. An event of those kinds stored BEFORE it carries
no search fields at all — not the wrong tier, none — because when it was
ingested nothing parsed it as searchable. It is therefore invisible to NIP-50,
and unlike the last two bumps' backfill that is a RECALL hole rather than a
ranking one: the search does not rank it low, it does not return it.

`REINDEX_FTS_ON_START` is the repair, for the same reason it was the repair
for the Trusted List titles: the store's drift check re-puts a document whose
extracted columns differ from the stored ones, `visitDocsPage(EventQuery())`
walks EVERY document rather than the searchable ones, and a pre-bump kind-30040
doc differs by all of them. docs/migrations.md carries the entry and the
procedure; the walk is resumable and the cursor survives a restart.

It is also the CHEAPEST such repair this file has recorded, because of the
other half of this change: no stream ever fetched these kinds, so the back
catalogue is whatever arrived by direct write to this relay, not a mirrored
corpus. sync.conf.example's `contentViaOutbox` now asks for all eleven — the
same shape as the three NIP-34 git statuses that were missing there, searchable
kinds no stream fetched — so the corpus this walk is worth running against is
the one that arrives AFTER the router is restarted with the new list.

THE GATE AT THIS COMMIT, per AGENTS.md's rule — the relay's own tests run on
InMemoryEventIndex and cannot see a Vespa-only regression:
  git clone https://github.com/NosFabrica/vespa-eventstore && cd vespa-eventstore
  git checkout c11472eb18
  DOCKER_MIN_API_VERSION=1.24 dockerd &          # AGENTS.md: no daemon by default
  TESTCONTAINERS_RYUK_DISABLED=true ./gradlew test -Pintegration --max-workers=1 --no-daemon
Run HERE on 2026-09-10: 78 suites, 685 tests, 0 failures, 27m25s. EIGHTEEN of
those suites are ITs against a real Vespa and SEVENTEEN of them ran —
VespaParityIT, SearchCountIT, SearchExactTextIT, SearchPrefixLadderIT,
SearchBodyGramIT, RankRegressionIT, FieldCoverageRankIT, MatchThreadPageIT and
the rest. `skipped="1"` read off the result XML rather than off `BUILD
SUCCESSFUL`, per AGENTS.md, and the one skip is StagingCorpusIT declining on
`Assumption failed: set STAGING_CORPUS to a capture_staging.py export` — an
absent corpus export, NOT the `assumeTrue(dockerAvailable())` abort that makes
a whole green run meaningless.

DIRECTION: 3c6f651a1c is a strict ancestor of this.
  git merge-base --is-ancestor 3c6f651a1c c11472eb18   # verified

LEXICOGRAPHIC: 'c114…' > '3c6f…' ('c' > '3'), so this sorts ABOVE the pin it
replaces — the SAFE direction, as the last one was. No `force(…)`: nothing
else in the graph names vespa-eventstore. Every eventstore line must read
c11472eb18 with no `->`:
  ./gradlew :relay:dependencies --configuration runtimeClasspath | grep -E "quartz|eventstore"

A REFUSED PROBE NO LONGER BUYS A CORPUS (#137), AND THE PROBE IS GONE (#138).

A partial answer used to be swallowed into the same `false` a dense tie group
returns, and both went to the document-API scan -- a visit with NO INDEX
behind it, whose cost is the corpus whatever the filter says. Measured on
staging: 7.1s of visiting found 4 of 8,765 matches that one indexed query
answered completely in 6ms. A full scan takes ~17.9 minutes and at ~24/hour
was holding ~7.3 of 16 cores with NO USERS on the cluster.

#138 then removed the predicting probe outright. The cursor loop MEETS the
boundary group it was guessing about and asks for it with a bound, so the
measurement replaces the guess for a query that was going to be issued anyway
-- one probe per walk saved, plus the exact-count query it paid on every tie,
on walks that were 79.3% of all engine time.

And a refusal now WAITS (four asks over 4.2s) and then THROWS, instead of
falling back to the scan. It is safe to throw because the walk cannot be
refused for size: `buildIdTime` ranks `unranked`, and `event.sd` declares
match-phase on `recency`/`recency_gated` alone. Confirmed twice against a real
Vespa -- 120,000 matches at 100% coverage upstream, 100,000 hits with no
degradation here, same shape. What is left to be refused for is a node
redistributing, which clears on its own.

WHAT THAT THROW MEANS FOR US, checked because it crosses the repo boundary:
`StoreWindowIndex.entriesFor` does not catch, so a PartialAnswer reaches
`guardedVisit`, which records VisitAborts.Reason.FAILED and retries on the
next roster pass. One visit aborts, nothing crashes, and it shows up in
`abortedFailed`.

READ AFTER DEPLOY: `walk.ties.dense` (the only thing that still reaches the
scan), `walk.scan` beside it, and `walk.refused.<degradation>` -- which names
the state that keeps reaching this walk. `walk.cursor.decide` is GONE; nothing
books it.

DIRECTION: c11472eb18 is a strict ancestor of this.
  git merge-base --is-ancestor c11472eb18 c79d2fdb2d   # verified

LEXICOGRAPHIC: 'c79d…' > 'c114…', so this sorts ABOVE the pin it replaces --
the SAFE direction. Quartz is untouched by the range (a8e8778265 both sides),
and no eventstore or quartz line may carry a `->`:
  ./gradlew :relay:dependencies --configuration runtimeClasspath | grep -E "quartz|eventstore"

THE GATE AT THIS COMMIT: 20 of 21 ITs ran against a real Vespa, 0 failures.
The skip is StagingCorpusIT, which needs a STAGING_CORPUS export.
A CUT MATCH SET TAKES THE SCAN AGAIN (#140). #138 made every refusal wait four
asks over 4.2s and then throw, on the premise that this walk cannot be refused
for SIZE. That premise holds only for a BOUNDED walk. Measured on staging
within minutes of deploying it:

  kind in (0,10002,10040), order by created_at desc, ranking=unranked
    limit  2064 -> cov=1%  docs=2,251,965 of 362M  degraded={match-phase:true}
    limit 20064 -> cov=1%  docs=2,251,965 of 362M  degraded={match-phase:true}

while the SAME shape windowed answers completely (943,949 matches at 100% over
23 hours). It is `order by created_at desc` over a wide range that trips the
limiter, not the match count -- so the walks that most needed the fallback
were the ones refused, and `match-phase` is the one refusal waiting cannot
clear. Staging aborted 7 of 146 visits in three minutes, each after sleeping
4.2s first.

Now: one ask, then the document-API visit, BOUNDED AT the cursor's own
position so nothing already emitted arrives twice. `non-ideal-state` and a
bare coverage shortfall keep #138's behaviour exactly -- full backoff, then
throw for the caller's own retry loop.

#138's win is intact and is the reason for all of this: `walk.scan` went from
583 calls and 383 CORE-HOURS a day to zero, and the cluster from ~16 cores to
~5.5, on a deployment with no users.

DIRECTION: c79d2fdb2d is a strict ancestor of this.
  git merge-base --is-ancestor c79d2fdb2d 369a3f8e1c   # verified

LEXICOGRAPHIC: '369a…' < 'c79d…', the UNSAFE direction -- this sorts BELOW the
pin it replaces, so the resolved graph is the proof. Quartz untouched by the
range (a8e8778265 both sides); no eventstore or quartz line may carry a `->`.

THE GATE AT THIS COMMIT: 20 of 21 ITs ran against a real Vespa, 0 failures.
The skip is StagingCorpusIT, which needs a STAGING_CORPUS export.

NARROW THE CUT (#141) AND SAY WHERE THE TIME WENT (#142).

#140 sent every match-phase cut to the whole-corpus visit. #141 halves the
window instead, because a cut is about the RANGE and not the match set --
measured on staging, `kind in (0,10002,10040)` ending at one instant with only
the window varying:

    30d     189,623 matches  100% coverage  UNCUT
    90d     529,357 matches   54% coverage  cut
     1y   1,106,187 matches    7% coverage  cut

A 23-hour window with 944,000 matches answers whole, so COUNT does not drive
it. The halving carries a budget counted in SPLITS, not depth: a depth of six
permits 63 splits and 64 leaves, and every leaf that still refuses scans, so a
depth bound bought up to 64 corpus reads. Six splits bound it at seven.

AND #142 IS WHY THIS ONE IS DIFFERENT. Four passes over this path today each
inferred a cause from aggregate stage totals and each landed somewhere else.
Staging had 19 calls open, the oldest 1081s, over a 15.7-HOUR window on three
kinds -- a query that answers 3,560 matches at 100% coverage in 0.05s by hand.
A SIGQUIT dump found 27 of 30 threads in `VespaVisits.streamOnce:294`,
mid-scan. Nothing joined "which call" to "which stage", and the hold registry
cannot: it is keyed by stage, one slot per name, so concurrent walks overwrite
each other by design.

WHAT TO READ, AND WHAT WOULD CONDEMN #141. `walk.cut.width.<bucket>` counts
the width of every refused window; `walk.cut.narrowed` against
`walk.cut.budget` says whether halving CONVERGES. Cuts that come back `1h`
with the budget firing mean narrowing cannot help and #141 should be reverted.
Cuts at `1y+` with the budget near zero mean it is right. #141 could not be
measured before it shipped -- it is upstream of the instrument -- so this is
the check that settles it after.

AND #144 ANSWERED IT, from the other end. The check above asked whether
halving converges; the real question was why an `unranked` walk was being cut
at all, when `event.sd` declares `match-phase` on `recency`/`recency_gated`
alone. The answer is that the cut was never the schema's: Vespa activates
match-phase degradation on ANY query whose primary sort key is a single-value
numeric fast-search attribute -- `created_at` -- on EVERY profile, `unranked`
included (`sorting.degrading`, default true, docs.vespa.ai). It is a SORTING
optimisation, which is why no rank profile exempts it and why four passes
over this path looked for it in the wrong place, this repo's comments
included ("it cannot be refused for size" is now corrected in the store).

The A/B, one query shape, only the flag varying (store PR #144, staging
2026-09-12):

  30d                            coverage   3%, cut
  30d, sorting.degrading=false   coverage 100%, 12.8M matches

WHAT THIS RELAY WAS PAYING, measured on the sync pod before the bump:
`unranked/kinds,since,until match-phase x16325 REFUSED` -- the id walk's
exact shape -- and `walk.scan calls=2345 mean=22min`, 864 hours of
document-store fallback, with both content nodes at 17.3 cores and no users.
#141's halving stays, as insurance against a serving query profile or a Vespa
release that turns the degrader back on; it is no longer the hot path.

STILL ON THE DEGRADER BY DECISION: client recall. `requireComplete` throws on
`unranked`, so a deep-past REQ errors in 0.03s today rather than answering in
4.05s. #144 leaves that alone and asks for its own measurement of what
clients would then pay; this bump does not change it either way.

DIRECTION: 6747f3ad4f is a strict ancestor of this.
  git merge-base --is-ancestor 6747f3ad4f bb25c8b15c   # verified

LEXICOGRAPHIC: 'bb25…' > '6747…', so this sorts ABOVE the pin it replaces --
the SAFE direction. Quartz untouched by the range (a8e8778265 both sides, and
bb25c8b15c's own toml names it), and no eventstore or quartz line may carry
a `->`. Resolved graph checked after the bump: every store and engine line
reads bb25c8b15c, every quartz line a8e8778265, zero arrows.

NOT GATED BY THE STORE'S INTEGRATION SUITE: Docker was down on the pinning
machine, and that suite reports BUILD SUCCESSFUL in six seconds with every
test skipped when it is. #144 carries its own staging A/B above and a mock
that reproduces the degrader; the gate is still owed.

faa18dfba1 = vespa-eventstore main @ 2026-09-26, the merge of PR #146 (two
commits over bb25c8b15c; its tree is the 1c0bfbd2df this PR first pinned):
the kind-10040 provider pass gets a bounded age
(NosFabrica/vespa-eventstore#145, #243 here). Until now each process's pass
learned only from 10040s written through its own store, so a list the sync
mirrored in reached the relay's lenses and Trusted List gate only at the
relay's next restart or socket-written 10040 -- nine days on staging, where
24 of 47 recent observers resolved no lens and got EMPTY ranked pages. The
store now rebuilds the pass every `providerRefreshSeconds` under any topology
but SINGLE_WRITER (both processes pass TRUST_PROVIDER_REFRESH_SECONDS, default
60), keeps the old pass when a rebuild fails or reads nothing, and walks a
signer whose cards THIS process skipped as unnamed once a pass names it --
so the sync projects cards for a service first named on the relay's socket,
and neither process re-walks a service the other already walked.

DEPLOYMENT: a restart of BOTH processes; no schema change, nothing re-derived.
WHAT IT DOES NOT REPAIR: cards the sync skipped BEFORE this deploy. The skip
memory starts empty at boot, so those stay unprojected; the boot reconcile
samples each service's oldest cards and is not guaranteed to find them. The
exact repair is the store's `rebuildTrust()`, which this relay does not
expose yet.

DIRECTION: bb25c8b15c is a strict ancestor of this.
  git merge-base --is-ancestor bb25c8b15c faa18dfba1   # verified

LEXICOGRAPHIC: 'faa1...' > 'bb25...' ('f' > 'b'), so this sorts ABOVE the pin
it replaces -- the safe direction, though nothing else in the graph names
vespa-eventstore (see the e1ecd7f23e note). The proof stays the resolved
graph -- every eventstore line reads faa18dfba1 with no `->`.

ebb09fa0d4 = vespa-eventstore PR #150's head (branch claude/quartz-28bf170f92),
pinned BEFORE its merge because the quartz pin above cannot move without it and
JitPack builds a branch commit as readily as a merged one; move this to #150's
merge commit when it lands (same tree). The whole change is quartz 28bf170f92:
the five renamed classes the store names, kotlin-reflect declared by the two
tests that read members by reflection, and the pin note that records the
searchable-set growth (142 -> 150, recall forward-only until
reindexFullTextSearch) and the OK-true duplicate. No schema change, nothing
re-derived; deploying it is a restart of both processes.

GATED: the store's `./gradlew build` (696 tests) and its integration suite
against a real Vespa (21 tests: 20 passed, StagingCorpusIT skipped by design,
0 failures, VespaParityIT / RankRegressionIT / ObserverGateIT / OrphanSweepIT
among them), and this relay's full build + archTest run against that tree
(1249 tests, 0 failures) before either pin moved.

DIRECTION: faa18dfba1 is a strict ancestor of this.
  git merge-base --is-ancestor faa18dfba1 ebb09fa0d4   # verified

LEXICOGRAPHIC: 'ebb0...' < 'faa1...' ('e' < 'f'), so this sorts BELOW the pin it
replaces -- the losing direction, and harmless here: nothing else in the graph
names vespa-eventstore. The proof stays the resolved graph -- every eventstore
line reads ebb09fa0d4 with no `->`.

748dc5b8c6 = vespa-eventstore main @ 2026-09-27, the merge of PR #151. It
SUPERSEDES #150, the branch the previous pin was: #151 did the same quartz
28bf170f92 bump on its own branch, took two audit rounds, then moved on to
ec16988e3a, and #150 never merged. So the previous pin is not an ancestor;
its base is.
  git merge-base --is-ancestor faa18dfba1 748dc5b8c6   # verified (#150's base)

WHAT THIS RELAY GETS over ebb09fa0d4:

  THE SAME RENAMES and the same kotlin-reflect for the two reflective tests,
    written independently; no store API this relay calls changes shape.
  A STALE REPLACEABLE STAYS `replaced:` / OK false. The branch had briefly
    followed quartz 28bf170f92 into SUPERSEDED (OK true), then went back
    (f7eeeaf) when quartz #4222 did; the net answer is what ebb09fa0d4 gave.
  MEDIA FOLLOW PACKS EXPAND (661f0ab): a reader's own kind 39092 now splices its
    members into a search the way a 30000 or 39089 does, under the same
    DECLARATIONS gate; a stranger's stays an ordinary hit. No stored data moves.
  QUARTZ #4215's three re-derived kinds (the quartz note above): the store's
    SearchExtractors takes them from the jar, so the re-feed is this relay's to
    run. event.sd and services.xml are untouched, so AUTO_DEPLOY has a no-op
    and nothing restarts for config.

DEPLOYMENT: a restart of both processes, then one boot with
REINDEX_FTS_ON_START=true (docs/migrations.md).

GATED HERE: this relay's full build + archTest on both new pins (1247 tests,
0 failures; RelayProtocolTest's declaration-kind set gains 39092, the one
behaviour change a test here can see), and the resolved graph of all six
modules: every quartz line ec16988e3a, every eventstore line 748dc5b8c6, zero
arrows.
And the store at 748dc5b8c6 itself: `./gradlew build` (719 tests, 1 skipped,
0 failures) and its integration suite against a real Vespa in Docker
(`TESTCONTAINERS_RYUK_DISABLED=true ./gradlew :benchmark:test -Pintegration`:
21 tests, 20 passed, StagingCorpusIT skipped by design, 0 failures, VespaParityIT
/ RankRegressionIT / ObserverGateIT / OrphanSweepIT among them), read off the
result XML.

LEXICOGRAPHIC: '748d…' < 'ebb0…' ('7' < 'e'), so this sorts BELOW the pin it
replaces -- the losing direction, and harmless here: nothing else in the graph
names vespa-eventstore. The proof stays the resolved graph -- every eventstore
line reads 748dc5b8c6 with no `->`.

e62745df71 = vespa-eventstore main @ 2026-09-27, the merge of PR #152 (one commit over
748dc5b8c6, same tree as its head df62335): the store's own quartz pin moves ec16988e3a ->
a53cafd577 to match the one above, and nothing else. No store code, no schema, nothing
re-derived; nothing to deploy beyond the relay's own restart.
  git merge-base --is-ancestor 748dc5b8c6 e62745df71   # verified

GATED: the store at #152's head -- `./gradlew build` (719 tests, 1 skipped, 0 failures)
and its integration suite against a real Vespa in Docker (21 tests, 20 passed,
StagingCorpusIT skipped by design, 0 failures) -- and this relay's full build + archTest
on both pins with every quartz line a53cafd577 and every eventstore line e62745df71, zero
arrows.

LEXICOGRAPHIC: 'e627…' > '748d…' ('e' > '7'), so this sorts ABOVE the pin it
replaces -- the safe direction, and moot: nothing else in the graph names vespa-eventstore.

9522ee0768 = vespa-eventstore main @ 2026-09-27, the merge of PR #153 (one commit over
e62745df71, same tree as its head 48f537b): the store's own quartz pin moves a53cafd577 ->
fcd76d2075 to match the one above, and its pin note gets back three history lines #152 dropped.
No store code, no schema, nothing re-derived; nothing to deploy beyond the relay's own restart.
  git merge-base --is-ancestor e62745df71 9522ee0768   # verified

GATED: the store at #153's head -- `./gradlew build` (719 tests, 1 skipped, 0 failures) and its
integration suite against a real Vespa in Docker (21 tests, 20 passed, StagingCorpusIT skipped by
design, 0 failures) -- and this relay's full build + archTest on both pins, every quartz line
fcd76d2075 and every eventstore line 9522ee0768, zero arrows.

LEXICOGRAPHIC: '9522…' < 'e627…' ('9' < 'e'), so this sorts BELOW the pin it replaces -- the
losing direction, and moot: nothing else in the graph names vespa-eventstore.

ff54c9beb1 = vespa-eventstore main @ 2026-09-27, the merge of PR #148 (one commit over
9522ee0768, b87910c): A GATED COUNT NOW GATES. At 9522ee0768 a ranked count asked Vespa for
`hits=0`, and Vespa 8.731 answers that without running first-phase ranking at all, so
`rank-score-drop-limit` never fired and `totalCount` came back UNGATED. A term-less COUNT through
an observer (`observer:<hex>`, with or without `filter:rank:gte:N`) therefore answered the
whole match set whatever the lens or floor. Measured on staging (2026-09-28, since=1790468839):
963,042 with the observer alone, 963,042 at gte:50, 963,043 at gte:90, against 964,435 under
`include:spam`; kind 1 alone 410,344 gated vs 410,345 unranked. A count with terms was gated
only partly (the store's note: 3,714 vs 2,676 served). The store now asks for one hit, which
forces the ranking pass the gate lives in, for one document summary. No schema, no quartz
move, nothing re-derived; nothing to deploy beyond the relay's own restart.
  git merge-base --is-ancestor 9522ee0768 ff54c9beb1   # verified

GATED: vespa-eventstore's FilterMatrixIT (its branch claude/relaxed-bohr-4h9lp3, 14043ec) -- 10,305
REQ+COUNT pairs through `open()` against an in-test oracle: NIP-01 shapes x token / NIP-42 / lens-
less observers x every `filter:rank` / `include:spam` form x `sort:` x term / phrase / exclusion.
On Vespa 8.754.14: ff54c9beb1 0 failing; 9522ee0768 1,890 failing, every one a COUNT over the
page its own REQ served, membership never wrong. So an AUTHENTICATED plain COUNT was ungated too
(kind 1 through the connection's lens: COUNT 42, served 30), not only the `observer:` token form.
And this relay's full build + archTest on the new pin: every quartz line fcd76d2075, every eventstore
line ff54c9beb1, zero arrows.

NOT main's head: 0dea23e (#147, #149) adds the speculative recency strategies on top (~2.8k
lines, a new default read plan). That is its own bump, not a count fix.

LEXICOGRAPHIC: 'ff54…' > '9522…' ('f' > '9'), so this sorts ABOVE the pin it replaces -- the
safe direction, and moot: nothing else in the graph names vespa-eventstore.

5379e572dc = vespa-eventstore main @ 2026-09-28, the merge of #155 — SAME TREE as its head
6b9a1a8d3b, which this pin held before the merge (`git diff 6b9a1a8d3b 5379e572dc` is empty; the
merge's parents are 81f2286 and 6b9a1a8d3b), over eventstore main 81f2286. The head had moved
from dfd8226ad0 to fix an audit of the PR: one
gating rule (EventYql.gateFloor) for the page, the walk, the snapshot and LiveGate; LiveGate checks
a searching rule's TEXT (quartz's Filter.match ignores `search`, so an ungated search filter
vouched for a gated sibling's below-floor events, and a live "pizza" subscription streamed every
note); a limit'd walk takes a cut tie group's lowest ids; a limit'd trust sort snapshots as its
ranked REQ. Being over main 81f2286, this bump also brings #147 / #149 (the speculative
recency strategies ff54c9beb1 deliberately left out: VESPA_RECENCY_STRATEGY, default
`speculative`, `match_phase` the escape hatch) and #154 (recency pages resolved from ids, each
document read once). Its internal existence probes now stamp RANK_UNRANKED, which is why
RelayProtocolTest's and HttpRelayTest's recording indexes skip that profile. Three commits of its own:

  FilterMatrixIT (14043ec): 10,305 REQ+COUNT(+snapshot) cases through open() against an oracle.
  A NIP-77 SNAPSHOT IS THE SET ITS REQ SERVES (80433e7): a limit'd filter walked one bounded
    search page (25 of 28 in the contract IT), and an `observer:` NEG-OPEN ran its gate with no
    lens resolved and reconciled NOTHING (0 of 20). Now every termless snapshot walks, through
    the resolved lens: the engine's id walk runs a lensed query on recency_gated_exact.
  LiveGate (e6bccf8): the observer gate for events after EOSE, which ObserverBackend now holds
    live deliveries to — a signed-in feed no longer streams an author its replay dropped.

No schema change (event.sd untouched: recency_gated_exact already exists), nothing to re-feed.
  git merge-base --is-ancestor ff54c9beb1 5379e572dc   # verified
  git merge-base --is-ancestor 6b9a1a8d3b 5379e572dc   # verified

GATED, on this pin (6b9a1a8d3b, the same tree) with quartz bf2fefc621: this relay's full build +
archTest (262 relay tests, LiveGateDeliveryTest among them); the store's `./gradlew build`, its
integration suite (23 tests, 0 failures), and FilterMatrixIT with its LIVE and LIMIT'D SNAPSHOT
columns (10,305 cases, 0 failing; 6,222 failing on dfd8226ad0); and RelayContractIT over the wire
against a relay built from both pins: 8,191 checks, 0 failing (5 on ff54c9beb1 + fcd76d2075,
1,741 on 9522ee0768).

LEXICOGRAPHIC: '5379…' < 'ff54…': the losing direction, moot — nothing else names the store.

14d8c7eeed = vespa-eventstore main @ 2026-10-06, the merge of #159, over the merges of #156
(gated-COUNT benchmark studies), #157 (live hostname in docs) and #158 — 20 commits over
5379e572dc, none in event.sd or services.xml. It moves the store's quartz pin twice
(fcd76d2075 -> d792ebc4bf in #158 -> 68268da413 in #159), and the quartz line above follows
it. What it changes for this relay:

  SEARCH FIELDS RE-DERIVED (#158, #159; quartz's SearchFieldExtractor). d792ebc4bf: 38000 split by
    tags (the d-only spam that is most of the kind stays addressable but is no longer searchable),
    decentralized lists (9998/9999/39998/39999) gain a text tier, 30267 indexes its title.
    68268da413: 42 kinds become searchable, 19 extract differently; 30030 stops indexing its
    NIP-44 ciphertext. Fed columns, so the repair is a re-feed: docs/migrations.md, "66 kinds
    re-derived". The store adds a kind-scoped reindexFullTextSearch(kinds) for exactly this;
    REINDEX_FTS_ON_START still runs the unscoped walk, which reaches the same documents.
  NIP-50 QUERIES VESPA USED TO REFUSE (#159). A phrase repeating a term six times in a row or
    eleven in all was an HTTP 400 for the whole REQ ("noooooooo" through the gram net, a quoted
    sentence, `-no-no-no-no-no-no`); a trailing `*` was a 400 ("bitcoin*"). Now cut, split into
    required pieces, or stripped. EMOJI ARE WORDS: Vespa indexes every So code point, so "⚡"
    finds notes and "-🔥" excludes, where both were dropped before; a lone U+FE0F is stripped.
    LiveGate judges streamed events by the same pieces, without allocating per word.

No schema change, nothing to deploy beyond the relay's restart; the re-feed above is the step.
  git merge-base --is-ancestor 5379e572dc 14d8c7eeed   # verified

GATED, on this pin with quartz 68268da413: this relay's full build (1,250 tests, 2 skipped,
0 failures) + archTest, every quartz line 68268da413 and every eventstore line 14d8c7eeed in all
six modules, zero arrows; and RelayContractIT over the wire against a relay built from both pins
on Vespa 8.763.13: 8,191 checks, 0 failing. And the store at 14d8c7eeed itself: its integration
suite against a real Vespa in Docker (23 tests, 22 passed, StagingCorpusIT skipped by design,
0 failures), read off the result XML.

LEXICOGRAPHIC: '14d8…' < '5379…': the losing direction, moot — nothing else names the store.

a995519bef = vespa-eventstore main @ 2026-10-08, the merge of #162 — SAME TREE as its head
8762d85ce6 (`git diff 8762d85ce6 a995519bef` is empty), one commit over 14d8c7eeed. NIP-50 ON
BODY-LESS KINDS STOPS PAYING FOR THE BODY PHRASE (vespa-eventstore #161, fix 1): a kind 0
document never carries search_text, so `search_text_gram` is empty on all of them, yet a
`kinds:[0]` search ran the trigram phrase anyway and paid 1.4-1.9 s on production (445M docs)
for it — `kind = 0 and <phrase>` took 1.77 s to match 0 documents, because Vespa drives the AND
from the phrase's smaller estimate. The compiler now leaves the phrase out when every kind a
compiled query names is in EventYql.BODYLESS_KINDS (kind 0 alone), judged per compiled query so
a reference-expansion companion keeps its body reach; the exact search_text clause still runs.
Engine query code only: no schema, no services.xml, no quartz move (the store still names
68268da413), nothing re-derived; nothing to deploy beyond the relay's own restart.
  git merge-base --is-ancestor 14d8c7eeed a995519bef   # verified

SPELLED `com.github.nosfabrica` (below): JitPack's `NosFabrica` entry for this commit holds a
failed infra build (JAVA_HOME pointing at a missing JDK, exit 1) and 404s the jar, while the
lowercase entry serves it — docs/traps.md, "JitPack caches builds per group-spelling".

GATED, on this pin with quartz 68268da413: this relay's full build (1,257 tests, 2 skipped,
0 failures) + archTest, every quartz line 68268da413 and every eventstore line a995519bef in all
six modules, zero arrows; and RelayContractIT over the wire against a relay built from both pins
on Vespa 8.763.13: 8,191 checks, 0 failing. And the store at a995519bef itself: its integration
suite against a real Vespa 8.763.13 in Docker (23 tests, 22 passed, StagingCorpusIT skipped by
design, 0 failures; SearchBodyGramIT among them), read off the result XML.

LEXICOGRAPHIC: 'a995…' > '14d8…': the safe direction, moot — nothing else names the store.

Prev 14d8c7eeed, 5379e572dc and ff54c9beb1 before it (all above).

d1adf0ff91 = vespa-eventstore main @ 2026-10-13, the merge of #164 — SAME TREE as its head
a1dd4b28fb (`git diff a1dd4b28fb d1adf0ff91` is empty), two merges over a995519bef:
 - #164, ScoredSearch + NostrSemanticsStore.scoredProfileSearch: kind-0 hits with their own
   engine score under a named observer, and that observer's lens (READY / NO_LIST / NO_CARDS),
   which OpenRankingRoutes answers ORE-05 from. Store code only.
 - #163, the body edge n-gram PROTOTYPE (#161), OFF by default: ONE ADDITIVE SCHEMA FIELD,
   `search_text_edge` (index only, no attribute, no summary), plus its matchCount() in
   tier_body_match and offname_match. The relay's SchemaDeploy carries it on the next boot; it
   is fed only under VESPA_BODY_EDGE and queried only under EventQuery.bodyEdgeMatching, neither
   of which this relay sets, so the field stays empty and both expressions add 0. Nothing to
   re-feed; SchemaFallbacks demotes the column if a serving schema predates it.
No quartz move (the store still names 68268da413), nothing re-derived.
  git merge-base --is-ancestor a995519bef d1adf0ff91   # verified

SPELLED `com.github.nosfabrica` (below): the lowercase entry serves store and engine at
d1adf0ff91, and its pom names engine under `nosfabrica` too.

GATED, on this pin with quartz 68268da413: this relay's full build (1,409 tests, 2 skipped,
0 failures) + archTest, every quartz line 68268da413 and every eventstore line d1adf0ff91 in all
six modules, zero arrows. And the store at d1adf0ff91 itself: its integration suite against a
real Vespa 8.763.13 in Docker (23 tests, 22 passed, StagingCorpusIT skipped by design,
0 failures; the schema with search_text_edge deploys), read off the result XML. Not run:
RelayContractIT; and no store IT drives scoredProfileSearch on a real Vespa (its tests are unit).

LEXICOGRAPHIC: 'd1ad…' > 'a995…': the safe direction, moot — nothing else names the store.

8c95193705 = vespa-eventstore branch claude/eloquent-cannon-4nj7p8, ONE commit over d1adf0ff91;
re-pin to its merge commit before this merges. scoredProfileSearch STOPS ASKING WHETHER THE
OBSERVER'S SCORES ARE READY: each call used to sample the rank service's 8 newest kind-30382
cards (a second engine query, sorted over every card the service publishes) and could not tell
from 8 cards anyway. Now it is one query; the observer's 10040 resolving a rank service (the
cached provider map, no query) is the whole lens. ScoredSearch carries `rankService` in place of
Lens/LensStatus, so OpenRankingRoutes has no 202 and no grace. Store code only: no schema, no
quartz move, nothing re-derived.
  git merge-base --is-ancestor d1adf0ff91 8c95193705   # verified

SPELLED `com.github.NosFabrica` (below) for this pin: the lowercase entry holds a failed infra
build (the maven-publish plugin unresolvable, 15 s in), the capitalized one serves store and
engine, and its pom names engine under `NosFabrica` too.

GATED, on this pin with quartz 68268da413: this relay's full build (1,412 tests, 2 skipped,
0 failures) + archTest, every quartz line 68268da413 and every eventstore line 8c95193705 in all
six modules, zero arrows. And the store at 8c95193705 itself: its unit build (795 tests,
0 failures) and its integration suite against a real Vespa 8.763.13 in Docker (23 tests, 22
passed, StagingCorpusIT skipped by design, 0 failures), read off the result XML. Not run:
RelayContractIT; still no store IT drives scoredProfileSearch on a real Vespa.

LEXICOGRAPHIC: '8c95…' < 'd1ad…': the losing direction, moot — nothing else names the store.

a34cc5df39 = the same branch, one commit over 8c95193705, from the audit of both PRs: the lens is
resolved ONCE (a 10040 write between two lookups could query under another service than the
rankService the answer reports), and the store's own require checks the observer's length too
(quartz's isHex64 ignores everything past 64). Store code only. Both group spellings serve it;
the capitalized one stays. Re-pin to the merge commit of NosFabrica/vespa-eventstore#165.
  git merge-base --is-ancestor 8c95193705 a34cc5df39   # verified

GATED, on this pin with quartz 68268da413: this relay's full build (1,412 tests, 2 skipped,
0 failures) + archTest, every eventstore line a34cc5df39 and every quartz line 68268da413 in all
six modules, zero arrows. And the store at a34cc5df39: its unit build (796 tests, 0 failures) and
its integration suite against a real Vespa 8.763.13 in Docker (23 tests, 22 passed,
StagingCorpusIT skipped by design, 0 failures), read off the result XML.

94aad0feea7e = vespa-eventstore main @ 2026-10-14, the merge of #165 — SAME TREE as its head
a34cc5df39 (`git diff a34cc5df39 94aad0feea` is empty; the store jar is byte-for-byte the same
size), so everything GATED above for a34cc5df39 holds for it.
  git merge-base --is-ancestor a34cc5df39 94aad0feea   # verified

SPELLED WITH 12 HEX DIGITS, not the usual 10: JitPack holds a failed infra build for
`94aad0feea` under BOTH group spellings (the maven-publish plugin unresolvable, as for
8c95193705's lowercase entry), and the version string is part of its cache key, so the longer
spelling of the same commit is a fresh build. `com.github.NosFabrica` serves store and engine
at 94aad0feea7e, and its pom names engine at 94aad0feea7e too.

LEXICOGRAPHIC: '94aa…' < 'a34c…': the losing direction, moot — nothing else names the store.

Prev a34cc5df39, 8c95193705, d1adf0ff91 (above).

28a6020ca1c4 = vespa-eventstore main @ 2026-10-16, the merge of #166 — SAME TREE as its head
00da4d38f1 (`git diff 00da4d38f1 28a6020ca1c4` is empty). That PR only moves the store's quartz
pin to ce7f4db1b6, this relay's own (above): 12 kinds become searchable, among them the Open
Markets 30405 / 30406 / 31555, and NIP-15 bodies parse leniently. No store code changes. Taken
so the graph carries one quartz: it clears the `quartz:68268da413 -> ce7f4db1b6` arrow.
  git merge-base --is-ancestor 94aad0feea7e 28a6020ca1c4   # verified

GATED, the store at 00da4d38f1 with quartz ce7f4db1b6: its unit build (796 tests, 0 failures)
and its integration suite against a real Vespa in Docker (23 tests, 22 passed, StagingCorpusIT
skipped by design, 0 failures), read off the result XML. Same tree here, so it holds for the
merge commit.

Spelled with 12 hex digits like the pin it replaces. com.github.NosFabrica serves store and engine
at 28a6020ca1c4, and the store's pom names engine at 28a6020ca1c4 and quartz-jvm at ce7f4db1b6.

LEXICOGRAPHIC: '28a6…' < '94aa…': the losing direction, moot — nothing else names the store.

Prev 94aad0feea7e (above).
```

## `okhttp` (versions)

```text
The router mirrors kinds from upstream relays. OkHttp drives the outbound
websockets (quartz's BasicOkHttpWebSocket) and typesafe-config parses the
strfry-style `streams { }` HOCON. Both already ride in transitively from
quartz / vespa-eventstore; pinned here so the router's direct use is explicit.
```

## `vespa-eventstore-store` (libraries)

```text
The event store, from JitPack. `store` is the IEventStore + open() front door + the
ObserverContext/OriginalFilters this relay stamps; it api-exposes the `vespa` engine
jar transitively (InMemoryEventIndex, EventYql — used by the relay's protocol test).
The group's SPELLING is per pin: JitPack caches builds per spelling, and either
entry can permanently hold a failed infra build while the other serves fine.
Lowercase served the pins through 5379e572dc (the capitalized entry had failed);
for 14d8c7eeed it is the reverse — `nosfabrica` failed opening gradle-wrapper.jar,
`NosFabrica` built (its pom also names engine under `NosFabrica`). For a995519bef
it flips back: `NosFabrica` failed (JAVA_HOME at a missing JDK), `nosfabrica` built
(its pom names engine under `nosfabrica`), and d1adf0ff91 too. For 8c95193705 it flips
again: `nosfabrica` failed (the maven-publish plugin unresolvable), `NosFabrica` built.
For 94aad0feea BOTH failed, and a 12-digit version of the same commit built: the version
string is part of the key too. Same repo, same artifacts — different cache key. On the next
bump, check both spellings, and a longer hash if both fail.
```

## `ktor-server-cors` (libraries)

```text
NIP-11 tells relays to serve the info doc with CORS headers, and browser-based
NIP-86 admin tools need the Authorization header preflighted.
```

## `ktor-server-compression` (libraries)

```text
gzip/deflate for the pages and ES modules — ~117KB of text over the wire otherwise.
```

## `ktor-server-test-host` (libraries)

```text
serveRelay bundles the Netty engine (batteries-included) so a consumer — or the
standalone main() — can bind a port without wiring an engine itself.
testApplication drives the /web route in-process — the module directory is the
whole page, so its route, its 304 and its content type are worth asserting
rather than eyeballing.
```

## `okhttp` (libraries)

```text
Outbound upstream websockets for the router (quartz's BasicOkHttpWebSocket
takes an OkHttpClient factory) and the HOCON parser for the streams config.
```

## `json-schema-validator` (libraries), `jsonSchemaValidator` (versions)

```text
Tests only. McpMetadataTest validates server.json, the MCP Registry entry, against
the registry's 2025-12-11 schema (draft-07) and the server card against the
server-card extension's generated schema (2020-12), both vendored under
relay/src/test/resources/mcp. networknt's validator reads both dialects; the 3.x
line (SchemaRegistry, Jackson 3) was the current one on 2026-12-04.
```
