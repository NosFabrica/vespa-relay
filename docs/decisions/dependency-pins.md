# Dependency pins

Why each pin in `gradle/libs.versions.toml` is what it is, and what a bump has
to do. One entry per pin, for the version pinned now: a bump replaces the entry
and puts what moved, and how it was gated, in the commit message. What a
deployment notices goes to [upgrading.md](../upgrading.md), and what needs a
reindex to [migrations.md](../migrations.md). The notes for every pin before
2026-12-26 are in this file's history:
`git show 48b7dd8:docs/decisions/dependency-pins.md`.

## Bumping `vespaEventStore`

1. Pin a commit on the store's `main`, never a branch head: 12 hex digits, in
   the group spelling the catalog uses.
2. Ask JitPack for the artifact itself, pom and jar. Its build-status API lies.
   JitPack caches a build per group spelling (`com.github.nosfabrica`,
   `com.github.NosFabrica`) and per version string, and either can hold a failed
   infrastructure build for good: try the other spelling, then a longer hash of
   the same commit.
3. Record the new artifacts' checksums and delete the old version's component:

   ```bash
   ./gradlew :relay:dependencies --configuration runtimeClasspath --write-verification-metadata sha256
   ```

4. Check the graph names one quartz and one store, no unexpected `->`:
   `./gradlew :relay:dependencies --configuration runtimeClasspath`.
5. Run the store's integration gate on the pinned commit (AGENTS.md, Commands).
   The relay's own tests use an in-memory index and cannot see a Vespa-only
   regression. `tools/contract-it.sh` then runs the relay's wire contract over a
   real Vespa; CI does the same on every change under `gradle/`.
6. Read the store's changes for a new setting (`docs/configuration.md` and
   compose must name it; `EnvReadsAreDocumentedTest` fails otherwise), a schema
   change and a changed searchable kind.

`git merge-base --is-ancestor <old> <new>` says whether the new pin contains the
old one. Nothing else does.

## Bumping `quartz`

A release on Nostr and Blossom, through Magpie. The build adds the version's
files to `gradle/magpie.lock` under the release key it already trusts: commit
it. A changed publisher line is a changed signer, and a reason to stop. Then
step 4 above. The store names a quartz of its own and is compiled against it, so
take the store that names the new one, or check that the APIs the store calls
did not move.

## Checksums

`gradle/verification-metadata.xml` holds SHA-256 sums for what JitPack builds
(`com.github.nosfabrica.*`), and trusts every other group unlisted. JitPack compiles a
commit on request and signs nothing, so the sum is the only thing tying a build
to the jar that was tested. Maven Central and the Gradle portal publish
immutable releases, and Magpie pins quartz's manifests itself: listing those too
would put a page of hashes into every routine bump.

## A commit hash has no order

A JitPack version is a commit hash. When two parts of the graph ask for
different ones Gradle keeps the lexicographically higher, which for hashes is an
arbitrary one, and says nothing. Hence `force(libs.quartz)` in the
`vespa-relay.kotlin-module` convention, and step 4: only the resolved graph shows
which version won.

## Building against a local checkout

`-PvespaEventStoreDir` and `-PquartzDir` (`settings.gradle.kts`) include that
checkout as a composite build and substitute its projects for the pinned
coordinates, both group spellings, as quartz's own `-PcryptoKmpDir` does. That
is how a change wanted from upstream is compiled and tested here before a pin
can name it. Both apply together, and the quartz checkout then also stands in
for the store's quartz. Neither moves a pin.

## The pins

**`quartz` 2.45.0** (tag `v2.45.0`). Over 2.43.1 (through 2.44.0), what this repo meets, in the
client the sync reads peers with: a negentropy sync whose by-id downloads went unanswered
throws `DOWNLOADS_FAILED`, after delivering everything that did arrive, where it returned short; a
drop under many overlapping downloads counts once towards giving up; a batch may sign in again
after a drop, and on an EOSE with NIP-67's `auth` hint; and the responder answers a refusal that
asks for a login without `auth-required:`. Catallax arbiters (33400) become searchable, and a 33401
that is neither a task nor an exercise template stops being ([migrations.md](../migrations.md)). No
API the relay calls moved. The store pinned below names the same version. Over 2.42.1 (through 2.43.1): kind 33401 also parses as a Catallax task
proposal (`CatallaxTaskEvent`) when its
tags say so, which the store indexes for search — nothing the relay serves itself changes; and
the NIP-46 remote signer hears an EOSE that arrives before it opens, a client this relay does not
run. Over 2.35.0, what this repo meets: the session
enforces NIP-70 itself, ahead of the policies (`ProtectedEventAnswer`), and refuses
a repost that embeds a protected event; `Filter.isEmpty()` no longer counts an empty
list as absent; the client never sends a filter with one, and splits a REQ past a
relay's filter cap into sibling REQs; a wrongly-typed profile field is skipped
without a log line (`ParseAudit` asks the old serializers); three kinds become
searchable ([migrations.md](../migrations.md)); `mute:` is a named OK prefix, read
like `duplicate:`; its `IngestQueue` answers what a shutdown leaves unstored. A relay url whose host has an empty label (`relay..example.com`) no longer
normalizes to another server. Quartz can answer an
ephemeral event nobody heard with `mute:` (`reportEphemeralListeners`), and it is left off.

**`vespaEventStore` `aeb256ded726`** (`main`, January 2027, vespa-eventstore#277). The same replay also asks whether each
event's owner vanished, which read every document it had loaded for that owner; it now finds them by kind: 1,000 events
against 10,000 stored deletions, about 1 s to under 0.1 s. No schema change, no new setting, and no API the relay calls moved.
The store's integration gate is its CI's, on that commit, and had not finished when this was pinned.
Still held from `ef9e3c35f374` (vespa-eventstore#276): a batch carrying a kind 5 or 62 is
replayed in memory under both writer locks, and each event in it re-read every tag of its author's stored deletions; the
replay now finds them by what they name ([upgrading.md](../upgrading.md)). No schema change, no new setting, and no API the
relay calls moved.
The store's integration gate is its CI's, on that commit, and had not finished when this was pinned. Expect one red step there
that this pin did not bring: on `a2992cb713f3` the whole battery passed on one cluster, and `FilterMatrixIT` failed only in
the rerun on two author-shard clusters (a prototype, off here), where 2,497 id pages were handed over to the old decoder.
Still held from `a2992cb713f3` (vespa-eventstore#275): a page of event ids is decoded without a
summary per hit: about 180 bytes of garbage an id where there were 1,230, which is most of what the sync's audits
allocate (sync-engine.md, "The sync's heap"). A page that decoder cannot read is counted as `walk.ids.handed-over` among
the status document's stages. No schema change, no new setting, and no API the relay calls moved. The `store` jar
is the same, byte for byte. Of the store's integration gate, `FilterMatrixIT` was run on that tree by hand (10,305 cases, no
page handed over); the whole gate is its CI's, on that commit.
Still held from `6070b6affa0a` (vespa-eventstore#274): it names quartz 2.45.0, the version the
relay forces, and is compiled against it. Both jars are the previous pin's (`6101b21f3a8812`, vespa-eventstore#273), byte for byte.
Still held from that pin, over `fa15d14c2014` (vespa-eventstore#271): one more command in the
`engine` jar, `PackageWriter`, which writes the Vespa package for a chosen form of event ids; the `store` jar is the same,
byte for byte. The store's integration gate, run on that commit: one failure, `QuietAuthorFeedIT`, where a feed read
under a capped query profile was refused as partial. It passed three times of three run alone, on that commit and on the
pin before it, and nothing it runs differs between them. `RelayContractIT` and `AddressKeysIT` pass.
Still held from the pins before it, over vespa-eventstore#269, all of it in how the store
writes and reads around a node that is gone, returning or busy: a node left alone is no longer taken for the whole
corpus while the other one returns, and a store being moved to address keys answers a write only once no node was
missing (vespa-eventstore#270); a strict read that lands on hits being removed waits up to 1.3 s for them instead of
failing (vespa-eventstore#271). No schema change, no new setting, and no API the relay calls moved. The store's
integration gate was its own CI's, green on that tree. Still held from the pins before it: a search over threaded kinds,
kind 1 together with 11 or 1111, favours recent posts as strongly as a kind-1 search (vespa-eventstore#269). Earlier, over vespa-eventstore#265: event ids are kept as four longs in memory
rather than a hex string, about 9 GiB less at 200M documents (vespa-eventstore#261) — a **staged Vespa redeploy**,
the steps in the store's `docs/upgrading.md`; a feed page the engine cut is always re-read exact, and a list of
ids answers only the ids asked for (vespa-eventstore#266); a bucket move keeps the fields the schema derives
(vespa-eventstore#267); and supersession is address-keyed, with a live move for existing stores
(vespa-eventstore#268). Still held from the pins before it: the trust derive reads its cards in pages of 2,000 (vespa-eventstore#257): read whole, two
groups of ~36,000 killed staging's query container on every retry. The pages are read side by
side, four in flight for all groups together (vespa-eventstore#259). The schema gains the
`eventheader` document summary: a deploy and no re-feed, and a store on a schema without it reads
full documents in the same pages. Trust cards and provider lists are read off it, without their
bodies, by the provider pass and before a replacement or removal (vespa-eventstore#263): 150 lists
of 3 MB, which anyone may publish, killed a 512 MB query container. Reads and writes are sized by
bytes, and every search asks each content node for the whole page, without which a node holding
more than its share was cut in silence (vespa-eventstore#265). The engine gate can hold every process
while an operator has Vespa compact its lid space (vespa-eventstore#262); nothing compacts by default. No new setting. Still held from the pins before it: a NEG-OPEN's
sealed set takes about 43 bytes an id, which is what `NegSessions` counts open sessions at (44):
move the two together.

**`kotlin`, `coroutines`, `serialization`, `ktor`, `okhttp`, `spotless`,
`ktlint`** follow their releases. Kotlin is the one to check with care: warnings
are errors here, and a new compiler brings new ones.

**`okhttp`, `typesafeConfig`** ride in transitively from quartz and the store,
and are named because `:peers` uses them directly: OkHttp drives the outbound
websockets, typesafe-config parses `sync.conf`.

**`ktor-server-cors`**: NIP-11 asks for CORS headers on the info document, and
browser NIP-86 tools need `Authorization` preflighted. **`ktor-server-compression`**:
the pages and modules are about 117 KB of text uncompressed.
**`ktor-server-test-host`**: drives the `/web` routes in process, so their
content types and 304s are asserted.

**`jsonSchemaValidator`**: tests only. `McpMetadataTest` validates `server.json`
(draft-07) and the server card (2020-12) against vendored schemas, and
networknt's validator reads both dialects.
