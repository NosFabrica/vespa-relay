# Configuration reference

All configuration is through environment variables. `.env.example` in the repo
root is a commented, copyable starting point for docker compose; this file is
the complete reference. The router's stream config format is documented in
[`router.md`](router.md).

There are three processes. The **relay** (`vespa-relay`, `RelayMain`) serves; the
**sync process** (`vespa-sync`, `SyncMain`) — the router — mirrors upstream
relays into the same store, as its own container so it can be restarted or
retuned without the relay dropping a client; the **monitor** (`vespa-monitor`,
`MonitorMain`) measures relays and signs the kind-30166 verdicts the mirror reads
back, as a container of its own for the same reason. The sections below say which
process reads what: Core and everything through Admin is the relay (the sync
process also reads `VESPA_URL`, `VESPA_FEED_URLS`, `VESPA_QUERY_URLS`, `RELAY_URL`,
`RELAY_NSEC`, `AUTO_DEPLOY`, `VESPA_CONFIG_URL`, `VESPA_QUERY_FANOUT` and
`JAVA_TOOL_OPTIONS`); the Router
section and the parse audit are the sync process, and the Monitor section is the monitor. Aiming `SYNC_CONFIG`/`SYNC_CONFIG_FILE` at the
relay fails its boot on purpose — the setting would once have started the
mirror there, and accepting-but-ignoring it is the silent inertness this
codebase forbids.

Unset or blank is the default. A number that does not parse, or falls outside
its range, stops the boot and names the variable, as does a switch that is not
`true`/`false` (`1`/`0`, `yes`/`no` and `on`/`off` also work, in any case). A
typo read as the default would be a setting nobody can see is not applied. The
ranges are listed under [Ranges the boot enforces](#ranges-the-boot-enforces).
`SWEEP_ORPHAN_SCORES_ON_START` is the one exception: it deletes data, so only
the exact word `true` deletes and every other value is a dry run.
`VERIFY_TRUST_ON_START` follows the same rule: only the exact word `repair`
writes, and every other value is the check that writes nothing.

## Core

| var | meaning | default |
|---|---|---|
| `RELAY_URL` | this relay's own ws url — its NIP-42 identity and NIP-62 vanish scope | **required** |
| `RELAY_ALIASES` | other urls that reach this same relay — a second domain pointed at it, comma/space-separated. The relay accepts NIP-42 AUTH (and NIP-98) for each; the **sync and the monitor treat each as this relay itself**: matched by host, so any scheme, port or path on that domain counts: never measured (a grade the monitor took before the domain moved here is retracted at boot), never mirrored (nor a url the fold folds onto it, nor one pinned in a stream's `urls`), and a reader naming one as their write relay reads as synced on `/coverage`. A NIP-62 vanish naming one erases here. Set it on all three processes. Malformed ⇒ startup fails | unset |
| `VESPA_URL` | the Vespa query endpoint | `http://localhost:8080` |
| `VESPA_FEED_URLS` | for a Vespa that runs its feed and query containers as separate clusters (vespa-eventstore's `docs/scaling.md`, "Feed and query containers"): the containers serving `<document-api />`, comma-separated (`http://feed-0:8080,http://feed-1:8080`). The store sends them every `/document/v1` request and the batch handler's: every write, but also the get by id and every visit, which are reads through the document API. Read by both processes, the same on both: the sync opens its store read-only and writes through the relay, but its get by id and its visits still go through the document API. Such a cluster runs its own application package, so it also wants `AUTO_DEPLOY=false`. A container listed here that serves no document API makes the store throw on the first request that reaches it, never answer "not stored". An entry that is not an `http(s)` URL with a host stops the boot | unset: `VESPA_URL` |
| `VESPA_QUERY_URLS` | the other half: the containers serving `<search />`, comma-separated. Every `/search/` request goes to them: client reads, counts, the writer's own dedup and deletion checks, and the relay's stats rollup, rotated across them by the store. Read by both processes; set it the same on both | unset: `VESPA_URL` |
| `RELAY_PORT` | port to listen on | `7777` |
| `FTS_CURSOR_FILE` | where the reindex saves its position, so a restart resumes rather than redoing the corpus. A saved position the store refuses on the first page (one Vespa answers 400 to, or one saved under another author-shard count) starts the walk over rather than failing every boot | `/var/lib/vespa-relay/fts-cursor.txt` |
| `ADDRESS_KEYS_FILE` | where the relay keeps how far the move to address keys is, for `vespa-address-keys status`. The request `vespa-address-keys start` makes lies beside it (`.wanted`) until the move is done or stopped, so a restart goes on with it: keep it on a volume ([operations.md](operations.md#moving-to-address-keys)). Nothing is moved unless asked | `/var/lib/vespa-relay/address-keys.json` |
| `REINDEX_FTS_ON_START` | re-derive every event's search fields once, in the background. Needed after a store upgrade that changes `SearchExtractors` or adds *fed* search fields — a Vespa reindex cannot produce those, only a re-put can. Walks the whole corpus, so leave it off except for the boot that performs the migration. **It is the wrong tool for a *derived* column, and the failure is silent**: a field Vespa builds at index time rather than one we feed — `search_text_gram`, the body's partial-word reach, added in store `e3be81564d` — is left empty on the whole back catalogue by the deploy that adds it, and this walk does not repair it. The store's drift check sees identical columns, re-puts nothing, and the run reports success having fixed nothing while whole-word search keeps working normally. That case needs a **Vespa reindex** or a genuine full re-feed, and the POST that requests one only queues it — a redeploy is what dispatches it. Procedure: [migrations.md](migrations.md) | `false` |
| `REINDEX_FTS_KINDS` | scope `REINDEX_FTS_ON_START` to these kinds (comma- or space-separated), using the store's kind-scoped walk: the engine selects the kinds server-side, so every other document is never shipped, parsed or re-extracted. For a pin bump that names the kinds it moved (docs/migrations.md lists them per entry) — the unscoped walk reaches the same documents at the cost of the whole corpus. Only as complete as the list: a kind left out is not repaired. A value that is not a list of kind numbers, or that names none (`","`), **stops the boot** before the schema deploy rather than falling back to the whole corpus. The cursor file records the scope, so a saved position from a different list (or from the unscoped walk) is discarded and the walk starts over. Does nothing unless `REINDEX_FTS_ON_START=true` | unset ⇒ whole corpus |
| `TRUST_RECONCILE_ON_START` | reconcile the trust projection at startup, in the **background** — the relay serves immediately and ranked search returns less until it finishes. `false` skips it entirely | `true` |
| `AUTO_DEPLOY` | at **every** boot the relay makes the cluster run the bundled Vespa schema, so it always matches the schema this build expects: it compares the application Vespa has active with its own, file for file through the config server's content API (~80 ms), deploys only on a difference, and then waits until every Vespa service reports the new config generation (`serviceconverge`), since activation returns before the content nodes run it. **The relay alone:** the sync never deploys, and only says so if this is set in its environment. It is the relay's schema, since the relay is the only writer, and a package deploys whole, so a sync of another build (a staggered upgrade, a bare install) deploying its own would replace the relay's and the relay's writes carrying fields it lacks would be refused. The sync instead waits, up to 10 minutes, until an application serves at `VESPA_URL` (`/ApplicationStatus`, no config server needed), so on a fresh Vespa it starts once the relay's deploy lands. An unchanged package is not redeployed: that took 2-3 s of every restart and activated a new config generation each time. If the deploy fails while Vespa is already serving a schema, the process warns and keeps running on it — an unreachable config server must not take down a relay that ran fine yesterday — and writes carrying fields that schema lacks stay rejected until a deploy succeeds. On a fresh Vespa there is nothing to fall back to, so it is fatal. What a deploy does **not** do is restart anything: a package whose `<jvm options>` changed — the store's direct-memory ceiling is one — comes back `activated: true` carrying a `configChangeActions.restart` for `default/container.0`, and Vespa leaves the running process alone. The boot log reads as a clean deploy while the old JVM keeps serving, so applying that class of change is `docker compose restart vespa`, deliberately, not a relay restart. The content side has the same shape and the same silence: store `e1ecd7f23e` moves `numthreadspersearch`, which proton reads once at startup, and an un-restarted node keeps serving correct answers at the old value — see [migrations.md](migrations.md). **Set it `false` when you deploy your own application package** — a multi-node cluster, or separate feed and query containers. The deploy posts the WHOLE bundled package (one container cluster, one content node, `redundancy` 1, no `hosts.xml`), and Vespa takes a package whole: a deploy that succeeds replaces your `services.xml` with it, on every boot of either process. With it off, each store bump is yours to deploy: copy the new store's `schemas/`, `search/` and `components/` (the batch handler's bundle) into your package and deploy that (vespa-eventstore's `docs/scaling.md`, "Workflow"), then read `configChangeActions` as [migrations.md](migrations.md) says. The boot logs `schema: AUTO_DEPLOY=false` so a skipped deploy is never mistaken for a clean one | `true` |
| `VESPA_CONFIG_URL` | Vespa's config server, for the deploy above | `VESPA_URL` on `:19071` |
| `VESPA_PORT` / `VESPA_CONFIG_PORT` | ports published on the **host** for the two above. Compose only — nothing inside the containers moves | `8080` / `19071` |
| `VESPA_QUERY_FANOUT` | concurrent queries the store issues per bulk operation. Higher makes ingest faster; lower leaves more of the engine for the people searching | `4` |
| `VESPA_ACCESS_LOG` | the container's HTTP access log, which the application package the relay deploys leaves **off** unless asked for: `default` ships the package as built, with Vespa's own log; unset, blank or `disabled` turns it off. Read by the relay when it deploys the schema (`AUTO_DEPLOY`; the sync never deploys), never by Vespa, and it does nothing under `AUTO_DEPLOY=false`, where the package is yours. The store feeds and dedups over the same HTTP port, so on an ingesting deployment the log is mostly this deployment talking to itself: on relay.ditto.pub's kind 3s it cost 12% of publish throughput ([ingest-benchmark.md](ingest-benchmark.md)); under REQ load about 1% of the container's CPU. Set `default` where you want per-request forensics. Changing it is a deploy that Vespa applies live: no restart, refeed or reindex, and no query failed across the switch (vespa-eventstore#228). Every relay deploying to one Vespa must agree on it, or each boot redeploys the other's package | off (since vespa-eventstore `701d852563a1`; Vespa's default, on, before) |
| `VESPA_FEED_COMPRESSION` | how the store's feed client sends each document: `none`, `gzip`, or `auto`, which gzips every body over 512 bytes. Only the relay's store writes, so only it applies this; anything else stops either process's boot. It reaches only the feed client's share of the writes: a batch through the store's batch handler (`VESPA_FEED_BATCH`) and a lone put with nothing in flight are always sent uncompressed. On a Vespa on the same host, `none` bulk-published ~4% faster than `auto` (vespa-eventstore's benchmark README, "Feed compression"; 14-15% before batching, [ingest-benchmark.md](ingest-benchmark.md)); across a WAN, `gzip` keeps tag-heavy bodies to ~40% | `none` (the store's default since vespa-eventstore `701d852563a1`; `auto` before); `none` in `docker-compose.yml` |
| `VESPA_FEED_BATCH` | documents per HTTP request through the batch handler the store ships in its application package (deployed at every boot, as `AUTO_DEPLOY` does), instead of one per request through `/document/v1`. Measured on live-relay events, 100 per request cut Vespa's CPU per event by 28-31% and raised what three cores absorb by 40-60% (vespa-eventstore's benchmark README, "More than one document per request"); the stored documents and every search over them are identical. It pays where batches are full, so on the mirror lane above all, where the sync's backfill arrives; a publish batch holds whatever is queued, which is one event on a quiet relay and more in a burst. A container serving a package without the handler answers 404, and the store parks batching for five minutes and writes one per request meanwhile, then tries the handler again: a handler that arrives with a deploy, or a container back from a restart, is picked up without restarting this process. While parked, the store's feed line ends `batch PARKED (404 xN), retry in Ns` (the sync status card shows it as a `feed unbatched` warning) and `/pulse.json`'s `feed.batch.parked` gauge reads 1; an operator-owned package missing the store's `components/` and handler, or a query container listed in `VESPA_FEED_URLS`, keeps it there. `0` or `1` turns it off; the boot stops on anything outside `0`–`4096` | `100` (the store's default since vespa-eventstore `343926b68850`; off before); `100` in `docker-compose.yml` |
| `VESPA_AUTHOR_SHARDS` / `VESPA_AUTHOR_BUCKETS` | **PROTOTYPE, deletes data if changed carelessly** (vespa-eventstore PR #221, in the pinned store since `03bc72e8e459`; `docs/author-shards.md`). Splits the corpus by author across that many Vespa content clusters (`1`–`256`), or by an explicit bucket map (`00-99=0,9a-ff=1`), so each node holds only its authors' events and their reputation documents instead of a full copy of every trust assertion. **Set it the same on the relay and the sync**: the deployed package and every store client must agree, and a store whose count does not match the deployment refuses its first visit or author-scoped read rather than miss documents. A cluster's selection is also what Vespa keeps, so a package that makes a cluster keep fewer buckets over existing data deletes them: the store's deploy guard refuses one (`AUTO_DEPLOY`), and a multi-node deployment with its own package builds and checks it with the store's `shardPackage` tool before deploying. Changing it on a fed corpus is a bucket move (the store's `BucketMove`), never an edit here. The relay needs no other change: its statistics are exact on any count, and a saved `FTS_CURSOR_FILE` from before a change starts the walk over | unset ⇒ one cluster, the package as built |
| `JAVA_TOOL_OPTIONS` / `RELAY_JAVA_TOOL_OPTIONS` / `SYNC_JAVA_TOOL_OPTIONS` | each JVM's own flags, in practice its heap. The bare name reaches the relay and the sync under compose (the monitor has only `MONITOR_JAVA_TOOL_OPTIONS`); the prefixed spellings override per process — the two JVMs are sized 2× apart, so an absolute `-Xmx` tuned for the sync's reconcile heap would kill the smaller relay container. For the sync process this is what decides whether a large reconcile finishes or dies with `OutOfMemoryError`. The percentage is of the container's own mem limit, because `MaxRAMPercentage` reads the cgroup. Compose adds `-XX:InitialRAMPercentage=35` to the relay's flags, after the shared ones and capped by any `-Xmx` among them: G1 left to grow a serving heap keeps it small and collects several times a second. `RELAY_JAVA_TOOL_OPTIONS` replaces both | `-XX:MaxRAMPercentage=70`, plus `-XX:InitialRAMPercentage=35` on the relay |
| `QUARTZ_JSON_ENGINE` | **removed** with quartz 2.4.0, which has one JSON engine: Kite, quartz's own reader and writer, for every Nostr frame, event, filter and event-id preimage in both processes. A value still set is ignored. A deployment that ran the old `default` (Jackson) gets the same events, ids, answers and persisted cursors on valid input (65,050 real frames read and written identically, `git show 48b7dd8:docs/decisions/dependency-pins.md` has the runs); it differs only on malformed input: Kite refuses a non-string `content` or `pubkey` that Jackson coerced, and it recognizes an event key by its length and first and last characters, so an event carrying an extra key spelled like a NIP-01 one (`comment` beside `content`) reads that value as the field and fails its id check where Jackson ignored it | — |
| `HTTP_RELAY_PER_CLIENT` / `HTTP_RELAY_CLIENT_HEADER` / `HTTP_RELAY_TRUSTED_PROXIES` | **removed**: HTTP commands have no per-address cap, since Tor, the `.onion`, carrier NAT and proxies put many people behind one address; `HTTP_RELAY_TOTAL` is the one bound. Set, the boot says they do nothing ([upgrading.md](upgrading.md)) | — |
| `SWEEP_ORPHAN_SCORES_ON_START` | **deletes data.** Removes every kind-30382 signed by a provider that no stored kind-10040 delegates kind 30382 to, under any metric (a provider named only for `30382:hops` keeps its cards: search reads them) — cards nothing can rank with and nobody reads, which a by-kind mirror accrues by the million. Any value other than `true` is a **dry run** that reports what it would remove and removes nothing. Pair it with narrowing the sync (see [Binding filter fields to a relay](router.md#binding-filter-fields-to-a-relay)) or the next pass re-downloads what it freed | unset ⇒ off |
| `VERIFY_TRUST_ON_START` | audit **every** reputation document against the kind-10040 and kind-30382 records stored behind it, in the background, once the startup reconcile (`TRUST_RECONCILE_ON_START`) has finished. The reconcile only samples a few cards per named provider, so it catches a provider that was never projected but not one whose cells drifted in part: a card stored with no cell, or a cell left at an older card's score. A ranked read trusts the cell, so such a subject vanishes from every observer whose 10040 names that provider (`filter:rank:gte:1` hides it, `include:spam` shows it) while the card says otherwise. `repair` re-derives each drifted subject in place; **any other value is a check** that only reports. Both log `trust-verify:` lines: progress every 30 s, then the drift count and three drifted pubkeys with what was wrong (`missing`, `orphan`, `stale: N cell(s) differ`), each ready for `/trust/explain/{pubkey}`. It walks the subject of every stored kind 30382, named provider or not: screening takes no lock and only the suspects are re-judged under the writer lock, so the relay keeps serving, but on a corpus of tens of millions of cards it runs for hours (the store measured 280,603 subjects in 259 s on one local node). Leave it set for one boot, read the result, then unset it | unset ⇒ off |
| `TRUST_PROVIDER_REFRESH_SECONDS` | how often **each** process rebuilds the store's kind-10040 provider pass — the cache every observer's rank lens and Trusted List gate read. The relay needs it so a list the router mirrored in applies to searches; the router needs it so cards it mirrors for a service first named on the relay's socket get projected. One read of every stored 10040 per tick. At most `86400`; a bad value stops the boot before the schema deploy. `0` restores the old behaviour, where a list another process stored applied only at this process's next restart or own 10040 write — see [Search: the subject travels with the pointer](#search-the-subject-travels-with-the-pointer) | `60` |
| `GUARD_OWNERS_DISABLE` | **nothing to set.** Both processes tell the store their writer topology in code (`STORE_WRITERS` = `SHARED_STRICT`), so NIP-09 and NIP-62 are checked against the store on every insert — see [Mirroring the deletions themselves](router.md#mirroring-the-deletions-themselves). This variable can only force that same floor, never weaken it, and the store now fails to open on a value it cannot parse | unset ⇒ the code's choice stands |
| `LOG_CONNECTIONS` | log the live connection count on connect/disconnect | `false` |
| `STORE_METRICS_LOG_SECONDS` | how often **each** process (relay, sync, monitor) logs its store's counters as one `store-metrics[…]` line (and a `store-background[…]` line when the store has background work to report): the pulse page's operational numbers, cumulative since boot, and never the client-derived half. `0` or below logs none | `300` |
| `WEBSOCKET_COMPRESSION` | answer permessage-deflate (RFC 7692) for a client that offers it, as browsers do: about half the bytes on the wire (52% less over a session of reads and a live feed on production events, [decisions/relay-server.md](decisions/relay-server.md)). A socket holds a 256 KiB compression window only while it is being answered, 512 at most across the process; live events are compressed once per event loop. A client's compressed message is inflated as it arrives and judged by its inflated size against `MAX_MESSAGE_LENGTH` and `MAX_FRAME_BYTES`, so a small message that inflates past the engine's length is answered by id and one that inflates past `MAX_FRAME_BYTES` closes the connection. `false` serves every socket uncompressed. | `true` |
| `NATIVE_WEBSOCKET` | **removed**: every websocket is served on Netty directly (`NativeWebSocket.kt`), and the Ktor path `false` chose is gone. Set, the boot says it does nothing ([upgrading.md](upgrading.md)) | — |

## Corpus statistics (`GET /stats.json`, `/stats.html`)

A background rollup counts what this relay's store holds with Vespa grouping
queries, publishes it as a public JSON document, and charts it on a page:

- **corpus** — events, and how many are dated in the *future* (clock skew and
  spam; every freshness number excludes them)
- **authors** — distinct pubkeys the store holds events from
- **trust** — observers, score providers, stored scores, and pubkeys carrying
  projected trust state. The one section reading a second document type, and the
  only place a silently-empty web of trust shows up: `scoredPubkeys` at zero
  means every ranked search is falling back to unranked, which looks identical
  to a healthy relay on every other panel
- **kinds** — EVERY kind in the store, with its events and `created_at` span. This replaced `/kind_stats.html` (whose url now 301s to the
  page): that page asked one NIP-45 `COUNT` per kind it already knew to name, so
  a kind nobody had registered was invisible on the only page that would have
  revealed it — a grouping histogram enumerates instead
- **activity** — events and publishing pubkeys per UTC day, week and month, plus
  the hour-of-day shape. Three granularities and not one re-aggregated: events
  sum across buckets, distinct authors do not, so a weekly author count has to
  be asked of the engine per week
- **kindActivity** — a daily series per kind, for the largest few
- **relayDistribution** — the relays this store's NIP-65 lists name
- **zaps** — kind-9735 receipt counts, and the wallets that signed them
- **No `sync` section.** It carried `mirrors`, the kinds the router's streams
  pull down, read off the router's manifest file, so the search page could scope
  a count of a reader's posts here against the count on their own relay. The
  page now asks the sync itself how far it has got with that reader
  (`SYNC_PUBLIC_URL`, below), and the relay reads nothing the sync writes. The
  document went to schema 4 with it.

  **How far the mirror has walked, and what it is doing, are not here.** They
  were — two cards drawn from `SYNC_STATE_FILE`, `SYNC_SWEEP_STATE_FILE` and
  `SYNC_PROGRESS_FILE`, read off the shared volume — and they moved to the sync
  service's own status page at `SYNC_STATUS_PORT` (7778). A file cannot say
  whether the process writing it is alive, so that arrangement needed a
  heartbeat in the document and a staleness reading on the relay's side, and a
  mirror down for a day still published the card a mirror mid-cycle did. A
  request answers it

Per-kind `lastSeen` is bounded to the present, and the page renders it as an
**age** rather than a date: "kind 1 four minutes ago, kind 30023 six days ago"
localises which stream stalled, where a column of timestamps makes the reader do
the subtraction. The age is measured from the rollup's own time, under an
"As of" line, so a table computed hours ago does not read every kind as hours
quiet. How fresh the store is *now* is not in the document at all: the page's
*Right now* panel asks the relay itself, over its websocket.

Everything is counted **anonymously**: the store gates an authenticated reader to
authors that reader has scored, so the same query under an operator's lens would
answer a smaller, different question under an identical label.

The numbers describe **this relay's store**, not the Nostr network. Read against
a network-wide dashboard they are a coverage ratio, which is the useful number
for a mirroring relay — but a total below one is not a fault, and the document
says so in its own `scope` field.

Two sections are computed but incomplete, and carry a `note` saying what they leave
out. **Zaps** has receipt counts but no satoshis: the amount lives in the
`bolt11` tag and in the kind-9734 request nested in `description`, both
multi-character tag names that `tag_index` cannot address, and `content` is
summary-only — so no grouping query can reach it. **Relay distribution** counts
how many lists name each relay but cannot split read from write: that marker is
an `r` tag's *third* element, and `tag_index` stores only `<letter>:<value>`.
Both want a walk over their kind, which is the job neither has yet.

The document is computed in **one pass**, `charts`, because every section's cost
scales with the store or with a populous kind.

**What a query costs is what it matches, not what it groups by.** A content node
holds 16 bytes for every document a grouping matches, a bare `count()` included:
3 GB for a query over the 190M events of one node. So the pass counts the store
by kind **a calendar month at a time** (from January 2023, with what is older and
what is dated past now as two slices more), and reads the event total, the kind
table, the monthly bars and the score and receipt totals off those counts. The
distinct authors of a month, the weekly series and the signers of scores and zap
receipts are asked in slices of about a month too. A node then holds the busiest
month's events at 16 bytes each. A month that fails leaves the totals out, with
its name in the kinds section's `errors`, rather than short of it.

One number cannot be added up from months: the distinct pubkeys of the whole
store. `STATS_ALL_TIME_AUTHORS=false` leaves it out. Distinct pubkeys, per
bucket and in all, are the engine's estimate, within a few percent; the score
and zap services are counted by name.

There is no `corpus.newestEvent` (it left in schema 3): as fresh as the pass meant minutes to
hours old, so the page counts freshness live over the relay's websocket.

A daily or weekly series covers whole UTC days, or Monday weeks, up to and
including the current one, which is the only bucket still filling.

Each section states its own `generatedAt`, the pass its
`tiers.charts.{generatedAt,tookMs,everySeconds}`, and every query its own
`queryMs`, so what each costs on your corpus is there to read.

| var | meaning | default |
|---|---|---|
| `STATS_INTERVAL_SECONDS` | how often the **charts** pass runs — every engine query, the corpus totals and trust chain included, and the setting that has always meant the corpus-wide groupings, up to a week. `0` disables it — a legitimate choice on a busy box, since the walks compete with client reads, at the cost of every corpus number on the page; when it is off, `/stats.json` answers 503 with `"off": true` and the page says the statistics are turned off. The document is held in memory only. The first pass on a large corpus takes minutes and runs **behind** the server, so a restart never waits on it: the page shows its waiting card until that pass lands | `21600` (6 hours) |
| `STATS_ALL_TIME_AUTHORS` | count the distinct pubkeys of the whole store, the page's Pubkeys tile. It is the one query that matches every event at once, and takes about 16 bytes on each content node for every event that node holds while it runs. `false` skips it: the tile shows a dash, `authors.data` is empty and its `note` says why | `true` |
| `SYNC_PUBLIC_URL` | where a reader's **browser** reaches the sync process, written into the search page as `<meta name="sync-url">`. The page asks `<this>/coverage/<pubkey>` how far the mirror has got with the reader's own posts, and says so under the search box; it is the only thing the relay knows of the sync. It must be reachable from the internet (TLS, through your proxy), and only that path needs to be. Unset ⇒ the page skips the question. Anything but an `http`/`https` url with a host and no query stops the boot | unset |

`GET /stats.json` is public, like `GET /pressure` and the other stats pages, and
publishing it is most of the point — anyone can chart this relay's coverage
without scraping the page's markup. It carries an `ETag` and answers `304` to a
conditional request, which is what makes polling it cheap. The one rule to hold
when adding fields: everything in the document is a fact about **stored events**,
never about clients. `/pressure` caps its `samples` field for exactly that
reason. Beside it, `/pressure`'s `liveGate` counts the live events dropped
since boot because their author's trust check failed (`failed`) or got no
store read in time (`shed`); either growing means gated live feeds are missing
events. `racedAccepts` counts the publishes answered `duplicate:` because the
other lane accepted the same id while both were in flight, each one a live
delivery that would otherwise have gone out twice. `replays` is the
`REPLAY_CONCURRENCY` and `SEARCH_CONCURRENCY` gate, reads Vespa is finishing for clients that left included: `running` and `waiting` now, and since boot how many
replays `waited` for a permit and how many REQs were `refused` for a full queue.
`publishes` is the `PUBLISH_IN_FLIGHT_PER_CONNECTION` bound: publishes `held`
at it now, each one connection's socket, and how many `waited` since boot.

## Relay identity (NIP-11)

| var | meaning | default |
|---|---|---|
| `RELAY_NAME` / `RELAY_DESCRIPTION` / `RELAY_ICON` / `RELAY_BANNER` | how the relay presents itself. **`RELAY_ICON` is the browser favicon too** — one icon, everywhere the relay is pictured: the pages link it, `/favicon.ico` 302s to it (302, so a later change is never cached forever), and it is what NIP-11 publishes. It REPLACES the built-in icon links rather than joining them, because Chrome, Firefox and Edge all prefer the bundled SVG to an `.ico` and an override beside it would lose everywhere but Safari. Unset, the NIP-11 `icon` defaults to **this relay's own `/favicon.ico`** (origin from `RELAY_HTTP_URL`, else `RELAY_URL`), so a stock deployment advertises the icon its own tab shows instead of advertising none — but only when that origin is one a stranger can reach (`wss://` or a `.onion`); a plain-http or localhost relay publishes no icon, as before. Also **published as the relay's own kind 0** when `RELAY_NSEC` is set — `name` and `display_name` from the name, `about` from the description, `picture`/`banner` from the two urls — so a reader who meets this key anywhere else than on this host still gets a name. Mirrored, not copied once: change one and the next boot rewrites the profile, unset one and the field is removed from it — except `RELAY_NAME`, which has a default, so unset publishes the `vespa-relay` the doc itself serves. A NIP-86 `changerelayname` / `changerelaydescription` / `changerelayicon` rewrites the profile without waiting for a restart. Anything else in that kind 0 (a `nip05`, a `lud16`, a NIP-39 identity claim an operator published by hand) is carried across untouched | — |
| `RELAY_CONTACT` | a human contact | — |
| `RELAY_CONTACT_PUBKEY` | the human operator's pubkey, for NIP-11 contact. The relay's own `self` is derived from `RELAY_NSEC`, not set here | — |
| `RELAY_VERSION` | overrides the build version | — |
| `RELAY_POSTING_POLICY` / `RELAY_PRIVACY_POLICY` / `RELAY_TERMS_OF_SERVICE` | policy urls | — |

## Limits

| var | meaning | default |
|---|---|---|
| `MAX_MESSAGE_LENGTH` / `MAX_SUBSCRIPTIONS` / `MAX_FILTERS` / `MAX_LIMIT` / `DEFAULT_LIMIT` / `MAX_SUBID_LENGTH` / `MAX_EVENT_TAGS` / `MAX_CONTENT_LENGTH` / `MIN_POW_DIFFICULTY` / `CREATED_AT_LOWER_LIMIT` / `CREATED_AT_UPPER_LIMIT` | protection limits, enforced by the engine and shown in the NIP-11 `limitation` block. `CREATED_AT_LOWER_LIMIT` and `CREATED_AT_UPPER_LIMIT` are absolute Unix times in seconds, not an age or a margin: `1577836800` refuses what is dated before 2020, `31536000` only what is dated before 1971, and a fixed upper limit refuses every new event once the clock passes it (`REJECT_FUTURE_SECONDS` is the one that moves with it; NIP-11 does not show it, since `created_at_upper_limit` is this absolute time). `MAX_FILTERS` x `MAX_LIMIT` also sizes a websocket's outbound queue (one whole stored page plus 8,192 frames), so a page the limits allow never closes its client as a slow consumer. A REQ naming no `limit` is served `DEFAULT_LIMIT` events. The size limits judge mirrored events too, where a refusal is final: at 2,000 tags a follow list over 2,000 follows is never stored | `MAX_MESSAGE_LENGTH` 15,728,640, `MAX_CONTENT_LENGTH` 10,485,760, `MAX_EVENT_TAGS` 20,000, `MAX_SUBSCRIPTIONS` 50, `MAX_FILTERS` 20, `MAX_LIMIT` 5,000, `DEFAULT_LIMIT` 500, `MAX_SUBID_LENGTH` 256; no proof of work and no date limits |
| `MAX_FRAME_BYTES` | the most bytes one websocket message may carry, judged from the header of the frame that passes it (fragments count together). A message over `MAX_MESSAGE_LENGTH` but under this is answered by id the way quartz refuses an oversized one (`OK false` for an EVENT or AUTH, `CLOSED` on a REQ or COUNT sub id, else a NOTICE) and the connection carries on; such a message is scanned as it arrives, never held. What all connections hold of their input together is bounded by an eighth of the heap (at least two messages of the engine's length): past it, one holding over 64 KiB is paused, or closed with 1013 after a NOTICE if its message has yet to finish. One over this closes the connection with 1009 after a NOTICE. Not advertised in NIP-11, which has no field for it. See [the decision](decisions/relay-server.md) | 3 x `MAX_MESSAGE_LENGTH` (`47185920` at its default), and never under `16777216` (16 MiB) |
| `NEG_FRAME_SIZE_LIMIT` / `NEG_MAX_SYNC_EVENTS` / `NEG_MAX_SESSIONS_PER_CONNECTION` | NIP-77 negentropy tuning. `NEG_MAX_SYNC_EVENTS` is the ONE bound on a reconciliation: how many ids it walks before answering NEG-ERR `blocked: too many query results`. `DEFAULT_LIMIT` / `MAX_LIMIT` size a REQ's page and never reach a NEG-OPEN, so keep this far above them. What all open sessions hold together is bounded too, by an eighth of the heap or one reconciliation of `NEG_MAX_SYNC_EVENTS` ids if that is more; past it a NEG-OPEN is answered NEG-ERR `error: … try again later`. A session its client leaves unanswered for 30 minutes is ended with NEG-ERR `closed: …` | strfry-parity (1,000,000) |

## Access control

| var | meaning | default |
|---|---|---|
| `ALLOW_PUBKEYS` / `DENY_PUBKEYS` | write authorization by pubkey — allowlist (empty ⇒ everyone) minus denylist. `npub1…`, comma/space-separated (bare hex is refused — it has no checksum). An entry that cannot be read stops the relay instead of being dropped: a ban that is not enforced looks exactly like one that was never configured | — |
| `ALLOW_KINDS` / `DENY_KINDS` | write authorization by kind — allow (empty ⇒ all) minus deny | — |
| `RELAY_INGEST` | how publishes reach the store. `pipeline` writes them through the mirror's `IngestPipeline`: several workers, each batch dropping what the store already holds or has a newer version of before checking a signature, each publish answered with the store's verdict. `queue` keeps quartz's single-writer `IngestQueue`, which verifies every event and commits one batch at a time. Anything else stops the boot. See [ingest-benchmark.md](ingest-benchmark.md) | `pipeline` |
| `RELAY_INGEST_CONCURRENCY` | the pipeline's workers. The store serializes commits, so a second worker buys overlap (one plans while the other commits), not parallel writes, and that overlap needs a deep queue: publishes are mostly many clients each awaiting their OK, a shallow queue two workers only split into narrow writes that wait on each other. 20 publishers ran at 202-322 ev/s with 2 workers against 316-462 with 1, and a 100k bulk publish was level ([ingest-benchmark.md](ingest-benchmark.md)). Raise it for a relay fed by bulk importers on a box whose Vespa has CPU to spare. `1`-`64` | `1` |
| `RELAY_INGEST_QUEUE_MB` | the most parsed publishes the pipeline may hold, waiting or in a worker's pass, in megabytes of a deliberately high estimate. A publish past it waits, which holds back that connection the way a full queue does. The count alone was no bound on memory: a 256 KB frame parses to ~476 KB, so a flood of full frames could hold ~1.9 GB, against ~0.55 GB under quartz's queue; 512 is ~840 such events, ~400 MB of real heap, and ordinary traffic meets the count first. One event larger than the whole budget is still taken, alone. `16`-`65536` | `512` |
| `RELAY_INGEST_LINGER_MS` | how long a narrow batch of publishes may wait for more while they keep arriving, and so the most the pipeline adds to any publish's OK. A stream of publishes that arrives slower than the store writes (a compressed upload, a publisher across a WAN) otherwise goes out as one narrow write per worker pass, and each write pays the store's per-batch work whatever it carries; resends below 128 a batch also miss the dedup probe and have their signatures checked. A batch waits only when events were already queued behind its first, only while it is under half of `RELAY_INGEST_BATCH`, and only while recent waits were fed: publishers that each await their OK stop sending while a batch waits, so after a few waits that went unfed the pipeline stops waiting for them, trying one batch in 256 to notice a stream again. A lone EVENT on an idle relay is never held. `0` writes whatever is waiting at once, as before. The mirror lane does not linger. See [ingest-benchmark.md](ingest-benchmark.md). `0`-`1000` | `20` |
| `RELAY_INGEST_BATCH` | how many published events one store write may take. Every write costs its Vespa round trips however few events it carries, and the write lock serializes them, so this is the ceiling on publishing: quartz's 64, sized for SQLite, held staging near 200-380 events/s under a bulk publish on 2026-10-13 (lock held 93-98%, batches at the cap, 170-320 ms each). With the pipeline, one batch per worker may wait in front of the workers (the queue path holds four); each waiting publish is a parsed event in the heap. `1`-`8192`; anything else stops the boot | `1000` with the pipeline, `64` with the queue |
| `RELAY_INGEST_VERIFY_THREADS` | how many threads one batch's signature checks may run on, the worker's own among them, for a batch with at least 32 to check; fewer stay on the worker. Each contest's first candidate (one event id, or the newest version of one replaceable address) is checked ahead in parallel, and the batch is still decided in order on the worker, so no event's answer, outcome or answering order changes. The checks are about 12% of a fresh batch's time ([instrumentation.md](instrumentation.md), `verify` on the `ingest stages` line), so the most it can save is that share; on a box where Vespa already uses every core the extra threads take CPU from it and may save nothing. Not measured: `ingest-bench/bench.sh` bulk arms with Vespa pinned to other cores (`CPUS=`) and this at `1` and at the core count would. `1`-`64` | `1` |
| `RELAY_MIRROR_INGEST_LINGER_MS` | how long a narrow batch on the mirror lane waits for the rest of what the sync forwarded with it, which arrives a frame at a time. The wait for the events themselves is the sync's (`SYNC_INGEST_LINGER_MS`). `0`-`1000`; `0` writes whatever is waiting at once | `10` |
| `RELAY_MIRROR_INGEST_VERIFY_THREADS` | the same for the mirror lane, whose batches are wide and whose events the sync forwards unchecked | `1` |
| `PUBLISH_IN_FLIGHT_PER_CONNECTION` | how many publishes one connection may have unanswered (sent, no `OK` yet). At it, the relay reads nothing more from that socket until one is answered, so TCP pushes back on that publisher alone; nothing is refused. Every connection's publishes share one ingest queue (`RELAY_INGEST_BATCH` x `RELAY_INGEST_CONCURRENCY`, 1,000 events by default), and without the bound one flooding socket filled it: every other connection's `EVENT` waited for room, and so did whatever that connection sent next, its `REQ`s included. A load of 64 in flight per socket (relay-bench: 8 sockets x 64) never meets it. A single-socket bulk import that keeps more in flight does (`amy publish`, 2,048 in `relay/tools/ingest-bench/bench.sh`): its writes are at most this wide, so it runs slower than the rows in [ingest-benchmark.md](ingest-benchmark.md) (not measured); raise this, or `0`, on a relay fed by such an importer. Another connection's `OK` still waits for the batch being written and its own, each up to this many events per busy connection, and about `queue / this` flooding connections (8 at the defaults), or fewer whose events fill `RELAY_INGEST_QUEUE_MB`, fill the queue again. `/pressure`'s `publishes` counts the publishes waiting at it. The mirror lane is not bounded here; the sync's own window bounds it. `0` turns it off. `0`-`16384` | `128` |
| `RELAY_MIRROR_INGEST_CONCURRENCY` / `RELAY_MIRROR_INGEST_BATCH` / `RELAY_MIRROR_INGEST_QUEUE_MB` | the MIRROR LANE: where the relay queues what a connection signed in (NIP-42) as its own key publishes, which is the sync process: every write it makes. Those events meet the same policies as any client's publish (bans, `ALLOW_PUBKEYS`, the kind lists, the size and tag limits) and fan out to live subscribers like any other; the lane only gives them a pipeline of their own, so a backfill filling its queue never makes a client's publish wait, and it yields to slow client reads (`SERVING_PRESSURE_THRESHOLD_MS`), so the sync's own ingest no longer does. Workers, events per store write and the parsed-event budget, as for `RELAY_INGEST_*`. Needs `RELAY_NSEC`: without an identity there is no lane and no delete hook, and the sync refuses to boot against the relay. Out of range stops the boot | `2` workers of `1000`, `512` MB: the sync's own `SYNC_INGEST_*` defaults |
| `RELAY_PUBLISHER_PUBKEYS` | the PUBLISHER LANE: `npub1…` keys, comma/space-separated, of the bulk publishers you run. What a connection signed in (NIP-42) as one of them publishes, whoever signed the events, queues in a pipeline of its own, so a bulk publish never fills the queue clients share. It meets the same policies and fans out like any publish. While client reads are slow (`SERVING_PRESSURE_THRESHOLD_MS`) each batch waits up to 2 s, so the lane slows and never stops answering. `PUBLISH_IN_FLIGHT_PER_CONNECTION` does not hold it: its own queue does, shared by every listed key. An event sent before the sign-in completes takes the clients' lane. The key gives nothing else: no delete hook, no administration. An entry that cannot be read, or this relay's own npub (its writes are the mirror lane's), stops the boot | empty: no lane |
| `RELAY_PUBLISHER_INGEST_CONCURRENCY` / `RELAY_PUBLISHER_INGEST_BATCH` / `RELAY_PUBLISHER_INGEST_QUEUE_MB` / `RELAY_PUBLISHER_INGEST_LINGER_MS` / `RELAY_PUBLISHER_INGEST_VERIFY_THREADS` | the publisher lane's pipeline, each as its `RELAY_MIRROR_INGEST_*` twin. The batch is wider because a bulk publisher fills it; wider still writes a little faster, but the `OK`s of a batch come together, so on a slow store a very wide one can keep a publisher waiting past its timeout. Set with no key listed, they do nothing and the boot says so | `2`, `2000`, `512`, `10`, `1` |
| `REJECT_FUTURE_SECONDS` | refuse events dated more than N seconds ahead of the relay's clock (`invalid: created_at is … seconds in the future`), published or mirrored; the mirror asks for a refused one again until its date is near enough. `0` accepts any date. Whatever this says, a kind outside `0`–`65535` and a negative `created_at` are refused | `900` (15 minutes) |
| `EXPIRATION_SWEEP_SECONDS` | how often to prune NIP-40 expired events | `3600` (0 ⇒ off) |
| `RELAY_WRITE_GATE` | hold work off a Vespa that is reloading or short of memory; see [below](#while-vespa-reloads). Read by all three processes; give them the same values | `true` |
| `RELAY_WRITE_GATE_MEMORY` | the share of any content node's memory at which writes hold, kept under Vespa's own feed block; `0` holds none for memory | `0.90` |
| `RELAY_WRITE_GATE_RESUME` | the share every node must be under before they resume | `0.02` under the line above |
| `RELAY_WRITE_GATE_ALARM_MINUTES` | how long writes may be held before the log says `ALARM` and the documents say `overdue` | `30` |
| `RELAY_READ_FLOOR_PERCENT` | the share of the corpus that must be searchable for the relay to answer reads at all; `0` always answers | `50` |

### While Vespa reloads

A content node that restarts replays its transaction log before it serves, for 15 minutes and more on a
large corpus. Each process asks Vespa one tiny query every few seconds and holds its own work by the answer.

| | a node missing (or back for less than `VESPA_RECOVERY_SETTLE_SECS`) | under `RELAY_READ_FLOOR_PERCENT` searchable | a node over `RELAY_WRITE_GATE_MEMORY`, or the feed blocked |
|---|---|---|---|
| `EVENT` | `OK false`, `error: … try again later` | the same | the same |
| `REQ` | answered with a `partial:` notice | `CLOSED`, `rate-limited: …` | answered |
| `COUNT`, `NEG-OPEN` | refused by the store | `CLOSED`, `rate-limited: …` | answered |
| MCP, `/search/pubkeys` | partial, or an error where the answer must be whole | an error that says to retry | answered |
| the sync | every store read waits; no batch is written | the same | no batch is written; its queue fills and the walks pause. What the relay still refuses is kept and sent again |
| the monitor | every store read waits | the same | its records are refused and retried |
| expiry sweep, statistics, ban erases, trust work, reindexing | wait | wait | the ones that free space or only read go on; trust writes and reindexing wait |

Ephemeral events store nothing and always pass. A process that starts while a node is missing waits the same
way. The state is `storeGate` in `/stats.json` (also in its 503) and in the pulse document, both pages print it,
and each process logs `store gate WRITES HELD — <reason and node>`, a reminder every five minutes, and `OPEN`.
`/stats.json` and the errors clients hear give the reason alone; node names, figures and Vespa's own errors are in
the log and the pulse.

A node that hangs without going away holds everything after three probes in a row with no usable answer (about 25
seconds). A dead query container does not, while another in `VESPA_QUERY_URLS` answers. When a hold ends, what waited
resumes over up to a minute, and the statistics, sweeps, ban erases, trust reconcile and reindex over the few minutes
after. If Vespa's metrics cannot be read for a minute, writes go on with nothing watching the memory, the log says
`MEMORY UNREADABLE`, and the pulse says so too.

## Reads before AUTH

| var | meaning | default |
|---|---|---|
| `REQUIRE_READ_LENS` | refuse a REQ or COUNT from a connection that has not authenticated unless every filter declares its web-of-trust lens. `false`/`0`/`no`/`off` turns it off; any other value that is not a switch — a typo included — stops the boot | on |

With it on, an undeclared read is answered with

```
["CLOSED","<subid>","auth-required: this relay answers through a web of trust …"]
```

and there are three ways to be answered: sign a NIP-42 AUTH (the connection's
pubkey becomes the lens), name one with the NIP-50 `observer:<64-hex>` token,
or waive one with `include:spam` and take the whole corpus unranked. Only the
first involves a key — trust scores here are public, so an `observer:` ranks on
a socket that signs nothing. NIP-11 `limitation.auth_required` therefore stays
`false`: it would claim a door that is not locked.

**Why it defaults on.** This relay keeps no house observer, so a read with no
lens is not the same answers unranked — it is a different corpus with the trust
switched off, and the engine does not even send the trust floor without an
observer to anchor it. Every client that never heard of the feature was
silently getting that corpus, with no way to tell it from the ranked one.

**What is NOT gated:** publishing (`EVENT`), `AUTH`, and NIP-11.

**NIP-77 IS gated.** Quartz runs a `NEG-OPEN`'s filters through the same policy
hook as a REQ, so a reconcile declares a lens exactly as a read does and a
refusal comes back as `NEG-ERR <subid> "auth-required: …"`. That is the right
default — a reconcile hands over the ids and timestamps of everything matching
the filter, the corpus's whole shape — but it means **an anonymous peer cannot
mirror from this relay without declaring one.** A peer has three ways in: put
`include:spam` in the NEG-OPEN filter (measured: admitted), sign a NIP-42 AUTH,
or ask the operator for `REQUIRE_READ_LENS=false`. From store
59d541d (NosFabrica/vespa-eventstore, pinned from b19d76c) a signed-in
reconcile is answered through the signer's lens, the same set that connection's
REQ of the same filter serves (quartz takes the NEG-OPEN snapshot under the
caller's identity and caches it per caller); `include:spam` waives the floor on
both. Before that store a signed-in reconcile is answered the whole set. A
reconcile whose filters read the same set for every caller shares one cached
snapshot, taken as no caller: one naming an `observer:<64-hex>` (it wins over the
connection), or `include:spam` with no words, no `sort:` the store recognises and
no `filter:rank:` floor. Which tokens those are is the store's call
(`ReadShape.answersEveryConnectionAlike`): one it compiles to nothing (an unknown
`sort:`, `language:` with no words, `nsfw:`, `domain:`) leaves the reconcile
shared. Words, a recognised `sort:` or a floor are taken as the caller, since a
caller's lens might act on them.

A cached snapshot (quartz keeps several, for up to 30 seconds each) survives an
ordinary publish: a note, a reaction or a profile drops only the snapshots whose
filters it could join, replace or delete from. Which writes and which searches
that holds for is the store's call (vespa-eventstore `FilterLocality`), and the
relay passes it to quartz unchanged. A write the trust gate reads drops every
snapshot, because it can change what any caller's lens admits: a NIP-85 card
(kind 30382), a provider list (10040), a request to vanish (62), and a deletion
(5) unless it names only addresses of other kinds, since the store deletes an `e`
target whatever its kind. A search that only narrows by facts in each event or by
the trust gate is judged like a plain filter, so a peer mirroring with a
termless `include:spam` or `observer:<64-hex>` (with `filter:rank:`,
`sort:recent` or `-word` exclusions too) reuses its snapshot across unrelated
writes. Text never does: any words or a quoted phrase, `sort:links`, or a trust
sort with a `limit` is dropped by every write, because the store cuts text by a
relevance floor built from bm25, whose term statistics move with every document
written anywhere in the corpus, and a ranked page cuts by scores other writes
move. Changes made to the store outside a publish (expiry sweeps, NIP-86 and
retraction-audit purges, the boot-time trust reconcile and score sweep, the
store's background trust drain after a 10040 names a new service) drop no
snapshot and are bounded by the 30 seconds alone.

A snapshot is never served partial, because a peer acts on what a reconcile
leaves out. On a cluster missing part of its content every NEG-OPEN is a
`NEG-ERR`, anonymous ones included, where the same REQ is served from what the
cluster can still search: the snapshot walk never takes a partial answer. And
from store 604fede (likewise pinned from b19d76c), while a degraded
cluster leaves the provider map cold, a NEG-OPEN read through a lens is a
`NEG-ERR` as well: a signed-in caller's on its own snapshot, and a named
`observer:`'s on the shared path, which still resolves that observer's lens. A
termless `include:spam` reconcile on the shared path reads no lens, so the
provider map does not stop it.

**Turn it off** where there is nothing to gate on: a relay whose readers are
all mirrors, or a store with no NIP-85 trust data behind it, would only be
refusing every client for a lens it cannot apply. The boot log says so when you
do.

**Peering with another vespa-relay.** The router reads every relay anonymously
first, even with `RELAY_NSEC` set: a gated relay reads a signed-in key through
that key's lens, which on a key nobody has scored is an EMPTY answer and never a
refusal, so only an anonymous read can hear the gate. It answers a relay's NIP-42
challenge only once a refusal asks for AUTH without naming a waiver (a paid or
whitelisted relay) or an EOSE carries NIP-67's `auth` hint (served, with more
held back for a signed-in reader), and a refusal that names `include:spam` — this relay's
`auth-required:` sentence does — teaches the waiver instead. From then on every
read the router makes of that relay carries `include:spam`, merged into any
`search` the stream's filter already holds, signed in or not (a filter that names
its own lens, `observer:<hex>`, is sent as it is: its floor is the stream's
choice, and the gate does not refuse it): the catch-up's
paged REQs (re-asked at once), the live tail, every NEG-OPEN, the by-id fetches
after a reconcile, the retraction audit and the upstream push's reconciles. Every
other relay is asked exactly what the stream says: a relay without NIP-50 refuses
any filter carrying `search` (strfry answers `unrecognised filter item: search`),
and one with NIP-50 but not the extension may read the token as words. What a
relay taught is held per url for the process (`waivedRelays` counts the waived
ones) and relearned after a restart on the first refusal; a relay that drops off
the roster loses its waiver, unless it ever signed us in, since a signed-in socket
can outlive the roster entry and would no longer be refused; a waiver is forgotten
only when the relay refuses the `search` field itself (`unrecognised filter item:
search`, `search not supported`), never on a complaint about what a stream's own
search says (`unsupported search extension`). Where learning fails, `sync.conf`'s
`peers` block forces the waiver per relay: `includeSpam = "always"` sends it on
every read from boot and never forgets it, `"never"` never sends or learns it, so
the refusal that would have taught it signs us in instead (docs/router.md,
"peers"). A gate that offers no
waiver still ends the visit loudly (`WalkEnding.refusedOutright`, counted under
`abortedAuthRequired`).

**And it never acts on an answer it cannot believe.** A relay that signed us in
because it refused a read, and that we hold no waiver for, may be reading us
through a lens; one that signed us in only to take our EVENTs (an `OK false
"auth-required: …"`) said nothing of how it reads, and is believed as before. So a retraction audit
deletes nothing when the relay's reconciled set holds none of ours, under a
tenth of ours, or under a tenth of what it held at the last audit
(`retractionsWithheld`), and an upstream push sends nothing when the upstream's
set for that stream fell under a tenth of what it held, or, on such a signed-in
relay, under a tenth of ours (`pushesWithheld`). The push reads what the upstream
holds off the previous pass's own reconcile, so a pass costs one reconcile per
upstream; it reconciles once more only on the first pass, after a withheld or
failed one, or when the relay has since signed us in or taught us its waiver. A
collapse that arrives between passes unannounced is therefore pushed into once,
and held back from the pass after. A real mass retraction lands there too, and is
the operator's to apply.

## Commands over HTTP (NIP-FE)

| var | meaning | default |
|---|---|---|
| `HTTP_RELAY` | answer one client command per HTTP request, beside the websocket. `false`/`0`/`no`/`off` turns them off (a POST to `/` is then only ever the NIP-86 rpc); anything else that is not a boolean stops the boot | on |
| `HTTP_RELAY_TOTAL` | commands the whole relay may run at once; the next is a `503`. `0` lifts the cap. There is no per-address cap: Tor, the `.onion`, carrier NAT and a proxy put many people behind one address | `64` |
| `HTTP_RELAY_DEADLINE_SECONDS` | how long one answer may run, first byte to last, `1`–`3600` | `30` |

A command is a `POST` to the relay's own URL (`/`, where the websocket and the
NIP-11 document live) whose body is one client frame exactly as it would go on
the socket: a `REQ`, a `COUNT` or an `EVENT`, the subscription id the client's
own. A POST with `Content-Type: application/nostr+json+rpc` is the
[NIP-86](#admin-nip-86) admin rpc instead; a command needs no
`Content-Type` at all, so a browser sends one without a CORS preflight.

| body | the answer ends on |
|---|---|
| `["REQ","<id>",<filter>,…]` | `EOSE` (a REQ with its live tail cut off), or `CLOSED` |
| `["COUNT","<id>",<filter>,…]` | `COUNT`, or `CLOSED` |
| `["EVENT",<signed event>]` | `OK` |

The answer is the relay's own frames as `application/x-ndjson`, one per line,
exactly as the socket would carry them:

```
$ curl -N --compressed -X POST https://relay.example/ -d '["REQ","q1",{"kinds":[1],"limit":2,"search":"include:spam"}]'
["EVENT","q1",{"id":"…",…}]
["EVENT","q1",{"id":"…",…}]
["EOSE","q1"]
```

Every command runs on its own connection to the same session, limits, policies
and store the websocket uses, and nothing outlives the request. A REQ's lines go
out as the store produces them, so a client can act on the first event before
the last one is found; gzip is applied by the route itself and flushed with
every batch, so asking for it costs no latency.

**No negentropy over HTTP.** NIP-77 reconciliation stays on the websocket,
where a session keeps its snapshot across rounds; see
[the decision](decisions/relay-server.md).

**Status.** The status waits for the first frame. An answer the relay refuses
before sending anything is an HTTP error whose body is that one frame — a
`CLOSED`, an `OK` with `false`, or a `NOTICE` for a command that
never ran — its NIP-01 prefix picking the code: `auth-required:` is `401` (with
`WWW-Authenticate: Nostr`), `restricted:`/`blocked:` `403`, `rate-limited:`
`429`, `error:` `500`, anything else `400`. An `OK` for a `duplicate:` is `200`:
the event is stored, which is what was asked. A request refused before its
command runs is one `NOTICE` line: the gate's refusal `503` (the gate
admits a request before its body is read, so a refused one uploads nothing), a
body that does not arrive within 10 seconds `408`, one that is not one `REQ`,
`COUNT` or `EVENT` frame `400`, one over `MAX_MESSAGE_LENGTH` `413`, and no frame
within the deadline `503`. Once a REQ's events are flowing the status is `200` and can no
longer change, so a failure after that is a last `CLOSED` line, a deadline
passed mid-answer included. **A body that does not end on its command's answer
frame or a refusal was cut off**, not finished.

**Who acts.** The lens rules are [Reads before AUTH](#reads-before-auth)'s:
`observer:` or `include:spam` in the filter, or a NIP-98 `Authorization: Nostr …`
header, whose pubkey then ranks the read exactly as a NIP-42 AUTH would on the
socket. The token's `u` is `RELAY_HTTP_URL` (or the http form of `RELAY_URL`,
or of the `.onion` address), with or without its trailing slash, its `method` is `POST`,
and it must carry the body's `payload` hash — a token authorizes one command.
It is not single-use: inside its 60-second window it may repeat that command,
since a request can land on any instance and no one instance can remember every
token spent. An `Authorization` in any
other scheme (a proxy's `Basic`, a client's `Bearer`) is not addressed to the
relay and is ignored.

**Limits.** The per-connection search gate (`SEARCH_CONCURRENCY_PER_CONNECTION`)
cannot hold here, because every request is its own connection; the total cap
above stands in for it. A reader slower than the network holds the relay's
writes, not its memory; one more than quartz's bound (8,192 frames)
behind the store is cut off with a `CLOSED` line, and one that stops reading
altogether is dropped five seconds past the deadline. Browsers may call it from
any origin; the CORS rules are the ones every route on this port shares. Behind
nginx, `X-Accel-Buffering: no` on the response keeps the proxy from holding
lines back; another buffering proxy needs the same off.

The wire format is NIP-FE as published on NostrHub (kind 30817,
`d=nip-fe-nostr-over-http`); [proposals/nip-fe-relay-over-http.md](proposals/nip-fe-relay-over-http.md)
carries a copy, and `relay/tools/nipfe-e2e.mjs` drives a running relay through it.

## Search backend for Brainstorm's Open Ranking

`POST /search/pubkeys` (README, "Search backend for Brainstorm's Open Ranking"):
the backend `api.brainstorm.world` proxies ORE-05 to. Public, like the relay's
NIP-50 search, on every address the relay answers at.

| var | meaning | default |
|---|---|---|
| `ORE_ENABLED` | mount the route. `true`/`1`/`yes`/`on` turns it on; anything else that is not a boolean stops the boot | off |
| `ORE_CONCURRENCY` | searches the relay may run at once, `1` or more; the next waits up to 2 s for a slot, then is a `503`. Each is a ranked read. It is the whole bound: there is no per-client cap, so one busy caller can hold every slot | `8` |

## The Relay MCP for AI agents

`POST /mcp`, `POST /mcp/<npub>` and `GET /mcp/search` (README, "MCP for AI
agents"): an [MCP](https://modelcontextprotocol.io) server on the relay's own
port, so an AI agent can search, count, read and export the events this relay holds, and find people by name.
Streamable HTTP, stateless, one JSON-RPC message per POST answered as JSON (a
GET or DELETE on an MCP URL is a `405`), protocol versions `2026-07-28`,
`2025-11-25`, `2025-06-18` and `2025-03-26`. A `2026-07-28` client sends no
`initialize`: each request names its version in `_meta` and the
`MCP-Protocol-Version`, `Mcp-Method` and `Mcp-Name` headers, which must match the
body (`400`, `-32020` otherwise), and `server/discover` carries the server's
instructions; `subscriptions/listen` is acknowledged with nothing to send and ends
at once, the one answer sent as an SSE stream. A 2025 client is served as before,
after its `initialize`. A version this server does not speak is a `400` whose
`-32022` error lists those it does. Public: there is no sign-in, and nothing it
does writes. The server names itself `brainstorm-relay`; its title, description,
website and icons come from `server.json` at the repository root, its MCP Registry
entry (`world.brainstorm/relay`), copied into the jar at build.
`GET /mcp/server-card` answers its server card, unauthenticated and taking no
slot: those fields and the two URLs under `MCP_PUBLIC_URL`, `/<npub>` and the
bare one, each with the versions above.

| var | meaning | default |
|---|---|---|
| `MCP_ENABLED` | mount the three routes. `true`/`1`/`yes`/`on` turns them on; anything else that is not a switch stops the boot | off |
| `MCP_CONCURRENCY` | tool calls and exports running at once, `1` or more. The next waits up to 2 s for a slot, then a call answers a tool error (`busy … retry in 5 s`) and an export a `503` with `Retry-After: 5`. It is the whole bound: there is no per-client cap. Each call is also one session on the relay, so `REPLAY_CONCURRENCY` and the per-connection search gate apply to it as to a socket | `8` |
| `MCP_CLIENT_CONCURRENCY` | of those, the most one client holds, calls and exports together, refused at once past it ("this client already runs …"). A client is its address (see `MCP_TRUSTED_PROXY_HOPS`) and the npub of the `/mcp/<npub>` URL it calls, and an export link from such a call carries that npub as its `observer`, so it draws on the same allowance. Hosted AI apps call from a few shared addresses: everyone on the bare `/mcp` URL from one address shares one allowance, and the busy answer and the server's instructions tell them to use their own `/mcp/<npub>` URL for one of their own. The npub is unproven, so a client can name many to get more; `MCP_CONCURRENCY` per replica and the deep and export pools still bound the total. People behind one address on the bare URL (carrier NAT, Tor, a company proxy) share it too. At most `MCP_CONCURRENCY` | `2` (or `MCP_CONCURRENCY` if lower) |
| `MCP_EXPORT_CONCURRENCY` | of those, the exports running at once; past it an export is a `503` with `Retry-After`. At most `MCP_CONCURRENCY` | `2` (or `MCP_CONCURRENCY` if lower) |
| `MCP_TRUSTED_PROXY_HOPS` | proxies in front of this server that each append the address they saw to `X-Forwarded-For` (an nginx ingress is 1). `0` keys a client by the socket's peer; `N` by the entry `N` from the right, what the outermost trusted proxy saw, since entries left of it are the client's own word. Set it to the real count: too high and clients pick their own key, too low and every client is the proxy, `0` to `8` | `0` |
| `MCP_DEEP_CONCURRENCY` | of those, the reads ordered by relevance (words, or a `sort:` other than `recent`, which is newest first) with a `limit` above 1,000, the profiles' rerank window, running at once, calls and exports together; at most `MCP_CONCURRENCY`, anything above it stops the boot. The store asks Vespa for such a page in one request: a 20,000-hit page of long-form articles cost a content node about 15 s of CPU and, four at once, OOM-killed a 6 GB single-node Vespa (docs/decisions/mcp.md). The next waits up to 2 s, then is refused like a busy call, saying to retry or to ask for 1,000 or fewer. Reads without words stream in small pages and are not bounded by it | `2` (or `MCP_CONCURRENCY` if lower) |
| `MCP_BRAINSTORM_URL` | the Brainstorm MCP, which the server's instructions send trust scores, follows, paths, alerts and account questions to, and which a read naming no lens is told hands out `/mcp/<npub>` URLs | `https://brainstorm.world/mcp` |
| `MCP_PUBLIC_URL` | this server's own public MCP URL, which export links are built under (`<MCP_PUBLIC_URL>/search?…`). An `http(s)` url with a host and no query | `RELAY_HTTP_URL` (or the http form of `RELAY_URL`) plus `/mcp` |

**Every read is a relay read.** A tool call opens a session on the relay and
sends the frame a client would (`REQ` or `COUNT`), so the engine's limits
(`MAX_LIMIT`, `DEFAULT_LIMIT`, `MAX_FILTERS`), the read lens
([Reads before AUTH](#reads-before-auth)), the replay gate and the partial
notice apply exactly as on the websocket. A call's `limit` follows
`DEFAULT_LIMIT` and `MAX_LIMIT`; one above `MAX_LIMIT` is cut to it and the
answer says so. A call has 55 s from its arrival to its answer, inside the 60 s an MCP client commonly waits: its slot waits, its read (a ranked page arrives whole, so the read has most of it), the author names (10 s at most), an empty answer's trust check (5 s at most) and a count's grouping (20 s at most, beside the count) all come out of it, and a read that runs to the end of it is answered with what it read, unnamed. An export has 300 s.

**Whose trust ranks it.** An `observer:` in the query (hex or npub; the npub is
converted, since the store reads hex only) wins; else `include:spam`, which reads
the corpus unranked; else the npub in the URL (`/mcp/<npub>`). There is no
default: a search or count naming none of them is a tool error, and an export
link naming none a `400`, saying how to name one: the `/mcp/<npub>` URL (the
Brainstorm MCP at `MCP_BRAINSTORM_URL` hands out the person's own and
Brainstorm's), an `observer:` in the query, or `include:spam`. The relay holds
no House key (docs/decisions/mcp.md).

**The query** is the search box's language (`web/…/shared/query.js`), ported to
Kotlin and held to it by a shared fixture, with bounds in UTC that take a day or a
time (`YYYY-MM-DDThh:mmZ`, or an offset), plus `kind:N`
and the ranking tokens (`sort:`, `observer:`, `include:spam`, `filter:rank:`),
which pass through into the NIP-50 string. A prefix that cannot be read (`from:jack`,
`kind:1,30023`, `sort:newest`), an excluded prefix (`-from:…`) and a
`since` after its `until` are tool errors saying how to write it; any other
`word:value` the store would ignore is searched without, and the answer names it.

**Answers.** Each tool's answer is a JSON object, sent as text to every client
and, from `2025-06-18`, also as `structuredContent` described by the tool's
`outputSchema` (a tool error is text alone). `events_search` answers inline up
to about 60 KB of text, half that for each copy when the answer is sent twice;
past it, the first rows, a summary (counts by kind, top authors, time span) and
an export link, as a `resource_link` item for clients from `2025-06-18` and as
plain text in the answer for all. `events_count` totals through NIP-45 `COUNT`, through the
same lens; its `group_by` (`kind`, `day`, `author`, `hashtag`) runs through the
store's grouping seam, unranked, and is refused unless its scope is bounded: a
`since` and a window of at most 90 days, at most 3 kinds, and kinds named or a
`from:`/`to:` scope; `author` and `hashtag` also need kinds and at most 31 days,
`author` a `#hashtag` or `to:` in the query, and `hashtag` a `from:`/`to:` or else
one kind over at most 7 days. Those two ask the engine for their 2,000 largest
groups only (the hashtag one only the index's `t:` values, each spelling its own
group), each content node returning its 10,000 largest so the kept counts are
whole, so their answer is bounded before it is built; on an author-sharded store that limit is refused, and
so are they. A grouping runs beside the count and answers within 20 s, or what is left of the call, and shows at most the 100 largest
groups. A read the caller stopped waiting for (a deadline, a client gone) keeps
its slots until it ends on the engine. Every read carries its limit to the engine as Vespa's own `timeout`
(what is left of the call or export plus 2 s; 22 s for a grouping), so that wait is a few seconds. A call's read stops past 64 MB
of event JSON and says so. Why each bound: [decisions/mcp.md](decisions/mcp.md).

`events_get` reads up to 20 events by id, `note`, `nevent`, `naddr`, address or `npub`,
whoever wrote them (an exact lookup takes no lens), with `replies` the newest replies
to them through the lens (`observer`, else the URL's). A text past the answer's budget
is cut, and `next_offset` reads on. `people_find` is the store's profile search, the one
the Open Ranking route serves, and always takes a lens. Both take a slot like any call.
Every answer has `took_ms`; a search by words whose read took over 3 s also says what
would be faster, and is never changed into it.

**The export** is `GET /mcp/search?q=<query>&observer=<hex|npub>&kinds=1,30023&limit=N&since=…&until=…`
(only `q` is required): `application/x-ndjson`, one signed event per line,
`Content-Disposition: attachment; filename="events.ndjson"`, gzipped for a client
that accepts it. It runs the search again under the same limits and the same
slots, so it needs no key and holds no state. A refusal before the first line is
an HTTP status with the reason as text (`400` for a query the agent can fix);
an export that stops after its first line (a deadline, a relay that ends the
read) ends with one more line, `{"truncated":true,"reason":"…","returned":n}`,
and then a clean end of stream; it has no `id`, so it cannot be read as an
event, and a complete export never carries it. A reader that stops reading is
dropped by the server's write timeout (Ktor's 10 s), and one that takes less than
256 KB over 30 s of waiting on it is ended with the truncation line, which frees
its slot. A newest-first export without words (`sort:recent` included) is read page by
page, so a slow reader holds a page and not the answer; any other is one read
held to 64 MB. A query too long
to put in a link (over 3,500 characters encoded) gets no export link, and the
answer says so.

## The pulse page (`GET /pulse.json`, `/pulse.html`)

Where the store's resources go, off the store's own counters: administrators only, on a port of its
own, one page per process. What it shows is [operator-pages.md](operator-pages.md); compose publishes
the ports on `127.0.0.1` only.

| var | meaning | default |
|---|---|---|
| `PULSE_PORT` / `SYNC_PULSE_PORT` | the relay's page and the sync's. A port with no `RELAY_ADMIN_PUBKEYS` stops the boot, unless the page is public | unset ⇒ no page |
| `PULSE_PUBLIC_URL` / `SYNC_PULSE_PUBLIC_URL` | the origin NIP-98 tokens are signed against, never taken from the `Host` header. Set it only behind a reverse proxy, to the origin the browser reaches | `http://localhost:<port>` |
| `PULSE_CLIENT_DETAIL` / `SYNC_PULSE_CLIENT_DETAIL` | whether the store keeps the sections about the people using it: the heaviest observer lenses and search terms, and a slow-read log that quotes the query | `false` |
| `PULSE_SLOW_READ_MS` / `SYNC_PULSE_SLOW_READ_MS` | how slow a read enters that log. Ignored, with a boot line, while client detail is off | unset ⇒ no log |
| `PULSE_PUBLIC` / `SYNC_PULSE_PUBLIC` | serve the page with no sign-in. Refused at boot together with client detail | `false` |

## A read-only relay

| var | meaning | default |
|---|---|---|
| `RELAY_READ_ONLY` | serve reads over a store another relay writes. The store opens read-only (as the sync and the monitor open it) after waiting for the schema the writing relay deploys; every `EVENT` is refused by id with `blocked: read-only relay`, and NIP-11 says `restricted_writes`; no ingest, mirror or publisher lane, delete hook, profile publish or NIP-86 admin rpc runs (`RELAY_ADMIN_PUBKEYS` then gates only the pulse page). `AUTO_DEPLOY`, `TRUST_RECONCILE_ON_START`, `STATS_INTERVAL_SECONDS` and `EXPIRATION_SWEEP_SECONDS` default off under it, and setting any of them on, or `REINDEX_FTS_ON_START`, `SWEEP_ORPHAN_SCORES_ON_START` or `VERIFY_TRUST_ON_START` at all, stops the boot naming each: the writing relay runs them. The write path's own settings (`RELAY_INGEST*`, `RELAY_MIRROR_INGEST_*`, `RELAY_PUBLISHER_*`, `PUBLISH_IN_FLIGHT_PER_CONNECTION`, `REJECT_FUTURE_SECONDS`, the allow and deny lists) are named at boot as doing nothing. A live subscription on it hears no new event, since nothing is published to it; `/stats.json` answers `503` and says why. Independent of `MCP_ENABLED`; the chart runs the MCP on such an instance so an agent's reads never share the writing relay's process | off |

## Search: the subject travels with the pointer

| var | meaning | default |
|---|---|---|
| `SEARCH_EXPAND_REFERENCES` | a NIP-50 search also answers with the records its hits point at. `false`/`0`/`no`/`off` turns it off | on |
| `SEARCH_EXPAND_MAX_PER_EVENT` | how many subjects one hit may bring with it | `100` |
| `SEARCH_EXPAND_MAX_TOTAL` | how many subjects a whole REQ may collect | `1000` |
| `SEARCH_CONCURRENCY_PER_CONNECTION` | how many ranked reads (a NIP-50 search, a `sort:` order the store recognises, or a COUNT of either; an unknown `sort:` is plain recall, as the store serves it) one connection may run at once; the rest queue behind them in arrival order. Ranked reads share the engine's match threads, so two on one socket both finish later than one — measured on staging, `bitcoin` alone 3.8s, three at once 5.0s each, six 6.8s each. Plain NIP-01 reads and lens-only (`include:spam`, `observer:`) filters are never held. `0` turns the gate off | `1` |
| `REPLAY_CONCURRENCY` | how many plain REQ replays and COUNTs (every one that ranks nothing, lens-only ones included) the whole relay runs against the store at once. The rest wait, and each permit freed goes to the next connection in turn, so a connection with many REQs waiting delays another by one of them; a waiting REQ sees its stored rows and EOSE once its turn comes. A reconnect wave otherwise sends every socket's replay to Vespa together, which answers past saturation from part of the corpus (`vespa searched only 50%`) and the relay CLOSES those REQs ([live-feeds.md](live-feeds.md)). A client that leaves gives its permit back when Vespa has finished its read, which it does either way, or after 10 s. NEG-OPEN is not held. While a REQ waits, live events matching it are held for it, up to 1,000 past quartz's own 1,000, then it is CLOSED with `error: more than 1000 live events matched while this REQ waited for its turn to read; send it again`. The default assumes a Vespa about as large as the relay's machine and was measured on four cores, where 32 answered a reconnect wave as fast as 128 and other clients several times sooner ([decisions/relay-server.md](decisions/relay-server.md)); raise it when Vespa has more cores and `/pressure`'s `replays.waiting` stays above 0. `0` turns the gate off | 8 for each core the relay sees, from `32` to `128` |
| `REPLAY_LARGE_CONCURRENCY` | how many of those replays may be large pages, a REQ that could return over 2,000 rows, and how many middle ones, over 500: each size has this many. Rows are counted over a REQ's filters as each one's `limit` (after `DEFAULT_LIMIT` and `MAX_LIMIT`), or its number of `ids`, or `authors` x `kinds` when every kind is replaceable, whichever is least. The two bounds are one page of `DEFAULT_LIMIT` rows, taken as no less than 500 and no more than 1,000, and four of them, so an ordinary client's few filters do not wait behind a queue of 5,000-row pages. Such a REQ waits for one of its size first, then for an ordinary permit; the middle size gets fewer, or shares the large one's, where that would leave small REQs none. Measured on four cores with 32 clients asking for four pages of 5,000 rows each: without it a one-id REQ beside them took 9 s to over 20 s, with `8` 35-42 ms ([decisions/relay-server.md](decisions/relay-server.md)). `0`, or a value no lower than `REPLAY_CONCURRENCY`, sets no separate cap | `8`, or half of `REPLAY_CONCURRENCY` if that is less |
| `REPLAY_QUEUE` | how many replays may wait for a `REPLAY_CONCURRENCY` or `SEARCH_CONCURRENCY` permit, plain and ranked, and each size, counted apart, so a queue full of large pages refuses no small REQ; with none free and this many waiting, a new REQ is refused at once with `CLOSED "rate-limited: this relay is answering as many stored reads as it can; send the REQ again shortly"` and a retry-after of 5000 ms in its params. A waiting REQ the client CLOSEs, or whose socket drops, leaves the queue. `0` refuses whenever no permit is free | `8192` |
| `SEARCH_CONCURRENCY` | how many ranked replays and COUNTs the whole relay runs against the store at once, beside the plain ones and under the same turns; each connection still runs `SEARCH_CONCURRENCY_PER_CONNECTION`. A quarter of them may be REQs that could return over a page of `DEFAULT_LIMIT` rows (500 to 1,000), and a quarter over 100. Without it, 32 connections asking for 5,000 ranked rows held a 50-row feed for 15 s on four cores. `0` bounds ranked reads per connection only | half of `REPLAY_CONCURRENCY` |

Three families of event carry text that is **about something else**: a Tapestry
Trusted List (kinds 30392-30395) is found by its `title`, a NIP-85 Trusted
Assertion (30382-30385) by its `petname` or `summary`, a NIP-32 label (1985) by
its label value. The record on the other end of the pointer holds none of that
text, so no amount of ranking will ever recall it from the same search —
searching "podcaster" finds the *Podcaster Trust List* and cannot find a single
podcaster.

With this on, it finds both. Each hit of those kinds also brings the records it
names, placed at the hit's own rank discounted by the confidence the hit
expressed about that record — so a Trusted List's members spread out below it by
how sure the publisher was, rather than all riding directly behind it (see the
placement note below):

* a **pubkey** — a list's `p` member, a label's `p` target, a 30382's `d` —
  resolves to that author's **kind-0 profile**,
* an **event id** (`e`, a 30393 member, a 30383's `d`) and an **a-coordinate**
  (`a`, a 30394 member, a 30384's `d`) resolve to that event.

A list's `p`/`a` tags on the *other* kinds are metadata (the observer it was
computed under, the tag coordinate it covers), never membership, and are not
followed. NIP-73 external identifiers (30385, 30395, `i` tags) name things that
are not nostr events, and neither are a label's `r` (relay) and `t` (hashtag)
targets; none of them expand.

**A list or an assertion expands only for the reader who enrolled it.** The two
provider-published families are a trust service's computed *output*, and NIP-85
says how a reader chooses services: they publish a kind-10040 naming them. So a
Trusted List or a Trusted Assertion is unpacked only when it is signed by one of
**this read's observer's** services, or by the observer themselves. A list from a
service nobody named is a stranger's computation, and splicing its members into a
feed would put it in front of a reader as if they had asked for it.

The observer is the connection's NIP-42 pubkey, or the filter's own
`observer:<64-hex>` where it names one (the filter wins, exactly as it does for
ranking) — **per searching filter, never pooled across the subscription**. A
filter saying `include:spam` beside one saying `observer:X` does not lend its
waiver to the other's subjects: each hit's subjects are recalled under the lens
of the searching filter that found it, so a search asking to be ranked through X
can never come back carrying records X's web of trust excludes. A subscription
that genuinely declares two lenses pays one subject lookup per lens, which is the
honest price of asking two questions at once. *Every* service its 10040 names counts, not only `30382:rank` — a list
of events is published by a `30383:` service and a list of addresses by a
`30384:` one. The private half of a 10040 is NIP-44 encrypted and names nothing a
relay can read, the same limit the store's own provider map has.

The consequence, and it is the intended one: **an anonymous `include:spam` read
gets no list or assertion expansion at all** — there is nobody whose services to
check. Its hits are served as always; only the splice is withheld. NIP-32 labels
are *not* gated this way: a label is a first-class public annotation anyone may
publish, distributed moderation is the NIP's stated purpose, and it had to
survive this relay's trust-ranked search to be a hit in the first place.

The 10040 lookup is the one recall here that is deliberately **ungated**
(`include:spam`): reading a reader's own statement of whom they trust *through*
the trust that statement establishes is circular, and it fails in the worst
direction — a reader whose provider has not scored the reader personally would
silently lose the whole feature. Being lensless is also what makes its answer
the same for everybody and so safe to cache, which is why an expanded search
costs one extra store round trip rather than two.

**The enrolment is cached, exactly for a write this relay took and for
`TRUST_PROVIDER_REFRESH_SECONDS` (60) for anyone else's.** A reader publishing a
provider list *here* has it applied on their very next search; one mirrored in
by the router — a different process, whose writes this one cannot see —
applies at the relay's next refresh of the store's provider pass, within the
minute. That is the window in both directions: a newly-enrolled service's lists
take up to a minute to start unpacking, a dropped one's up to a minute to stop.
The same pass carries the reader's **rank lens**, so the window applies to
ranking too.

Before store `226db24694` the second half of that promise did not hold: the
pass was rebuilt only when this process wrote a 10040 or restarted, so a list
the router mirrored in could wait days. An observer missing from the pass
resolves no lens, and under the observer gate that is an **empty** ranked page,
not an unranked one (NosFabrica/vespa-relay#243, where search-staging had 24 of
47 recent observers in that state). `providerPassAgeSecs` on `/trust.json` is
the pass's age, measured from when its read was issued, so it runs up to the
interval plus one read; well above that means refreshes are failing, and the
`store-background[relay|sync|monitor]` log line (every `STORE_METRICS_LOG_SECONDS`)
says why.

**A subject must still match the REQ.** It is added only when it matches at
least one of the subscription's own filters with the `search` field taken out of
the test — `ids`, `authors`, `kinds`, `#tags`, `since` and `until` all still
apply, and the filters are ORed as NIP-01 says. The consequence is worth stating
because it looks like a bug from the outside:

```
["REQ","s",{"kinds":[1985],"search":"medical"}]     -> labels, and nothing else
["REQ","s",{"kinds":[0,1,1985],"search":"medical"}] -> labels, and what they label
```

A `kinds`-constrained subscription is the client saying what it is prepared to
receive; a relay that answered it with other kinds would be lying about its own
protocol. Clients that want the subjects ask for their kinds too.

**The lens travels with it.** The subject lookup is answered through the same
web-of-trust lens as the search that produced it: the REQ's `include:spam`,
`observer:` and `filter:rank:` tokens are carried onto it (and a NIP-42
connection's own pubkey applies as it always does). So the expansion is neither
a hole in the trust gate on a ranked read nor needlessly empty on an
`include:spam` one.

**Only a filter that actually searches drives any of this**, and "searches" means
free text or a quoted phrase — **not** merely a non-empty `search` field. With
`REQUIRE_READ_LENS` on, every anonymous read has to carry one: a mirror's paging,
a NIP-77 catch-up and the dozen plain reference reads the web page makes all
carry `include:spam`, so gating on non-empty would put exactly the traffic that
must not pay for this behind it. A REQ carrying no searching filter takes the
untouched path, and so does the plain half of a REQ that mixes the two — a hit
that only a plain-recall filter could have produced is served exactly as it was
before this feature existed. Leaving those alone costs nothing in *answers*
either: a termless recall already matches the very predicate the admission rule
uses, so there was never anything for an expansion to add to one.

**What it does not touch.** A hit whose expansion is withheld — no observer, an
unenrolled signer, a subject that fails the filter, a filter that does not search
— is still served in full; nothing is ever dropped from the page by any of this.
Only a REQ with real search *text* is expanded — a
lens token is not text. A mirror's paging, a NIP-77 catch-up and a plain `#p`
recall all carry `search:"include:spam"` under `REQUIRE_READ_LENS` and none of
them pays for any of this. Nor does it change what a *termless* read returns: a
termless recall already matches exactly the predicate the admission rule uses,
so there is nothing an expansion could add to it. Only the stored page expands;
an event that arrives live on an open subscription is delivered as-is, because
the live fanout runs on the ingest writer's coroutine, where a lookup would
stall the batch for every other subscriber.

**`limit` bounds the hits, and `COUNT` counts them.** A `limit:10` search still
gets ten hits; the subjects ride in over and above them, bounded by the two caps
instead — a page of ten labels serving nine labels and one note would be the
client's question answered less well, not more. For the same reason a NIP-45
`COUNT` reports the hits alone and under-reports what the REQ will deliver:
counting exactly would mean resolving the subjects of the whole match set rather
than of one page, which is the work a COUNT exists to avoid.

**The caps truncate the splice, never the page.** The hit itself is always
served; a 2,000-member list past `SEARCH_EXPAND_MAX_PER_EVENT` simply brings
fewer members, and the client still has every member tag and the `#p`/`#e`/`#a`
recall that served them before this existed. A cap of `0` means zero — use
`SEARCH_EXPAND_REFERENCES=false` to turn the feature off, and the boot log says
so either way.

Which members survive that truncation is the list's OWN ORDER — the first N it
names, not the N with the highest scores. Those coincide for a publisher who
sorts, and the store's default of 100 is above every list in production today,
so this is latent rather than live. It is worth knowing anyway: of the 33
member-bearing Trusted Lists in the corpus sampled from the Tapestry relay, 14
are **not** sorted by score (`[73, 72, 89]` and `[95, 100, 84, 98, 96]` are real
ones) and 6 score their first member not at all. On a list long enough to
truncate, one of those would drop a member scored 89 and keep one scored 72.

A spliced member lands where the confidence its publisher expressed puts it: a
Trusted List scores each member 0..100 for how sure it is that the list's NAME
applies, and a member the publisher doubts sinks past the organic hits it would
otherwise have sat above. There is no switch for that — it is what the scores
mean. A label and a NIP-85 assertion express no confidence (neither claim is
probabilistic), so their subjects stay directly behind them.

What a spliced member is **not** exempt from, since store `e1ecd7f23e`, is the
reader's own floor. A `filter:rank:gte:N` typed into the search box now deletes
a spliced row whose author the reader does not trust to `N`, exactly as it
already did every organic row. It never did before: such a member used to sink
to the bottom of the page rather than leave it, and since store `2bc79f5f40`
placed a member by what its list said about it, it stopped sinking too — so the
operator was honoured for every row on a page except the spliced ones, which is
the one place a reader cannot see it failing. The DEFAULT floor still does not reach them, deliberately: a
member is on the page because a provider the reader enrolled vouched for it, and
gating that on the reader's own opinion of a stranger would leave the delegation
serving nothing.

The splice itself runs in the event store now (vespa-eventstore
`store/search/`), and these settings are handed to it at startup. Nothing about
that changes what a REQ sees: the expansion only ever engages on a read
carrying search TERMS, so a plain NIP-01 recall, a mirror's paging and a NIP-77
catch-up are untouched.

## Admin (NIP-86)

| var | meaning | default |
|---|---|---|
| `RELAY_ADMIN_PUBKEYS` | comma/space-separated admin keys, `npub1…`; when set, enables the NIP-86 management API (`POST /`, NIP-98 auth). An unreadable entry fails startup rather than yielding an admin who silently cannot administer | unset ⇒ off |
| `RELAY_STATE_FILE` | path where NIP-86 ban/allow lists are persisted (survives restart). A file that exists but cannot be read as a ban list stops the boot, naming the bad entry; move it aside to start empty | unset ⇒ in-memory; `docker-compose.yml` sets `/var/lib/vespa-relay/relay-state.json` |
| `RELAY_HTTP_URL` | the http(s) url NIP-98 auth events must be tagged with, here and on the [HTTP commands](#commands-over-http-nip-fe). Anything but an `http(s)` url with a host and no query stops the boot | derived from `RELAY_URL` |
| `BLOCKED_IDS_DIR` | a directory the relay and the sync share, holding the banned authors and the ids of their erased events, so the mirror never downloads them again. See [Blocking an author](#blocking-an-author) | compose: `/var/lib/vespa-relay/blocked`; bare: unset (events still erased, but downloaded again) |
| `BLOCKED_IDS_PORT` | serves that directory over HTTP on a port of its own, for a sync that shares no disk with the relay (`SYNC_BLOCKED_IDS_URL`). Answers only the relay's own key (NIP-98), so it needs `RELAY_NSEC` as well as `BLOCKED_IDS_DIR`; the boot stops without either. Keep it inside the cluster: do not route or publish it. Nothing is served on a `RELAY_READ_ONLY` relay | unset (off) |

A call is a `POST /` with `Content-Type: application/nostr+json+rpc`, as NIP-86
has it. The [HTTP commands](#commands-over-http-nip-fe) answer every other POST
to `/`, so with them on (the default) an admin tool that leaves the type off gets
a `400` `NOTICE` rather than the rpc; before NIP-FE any POST reached the rpc.
The token is checked before the body is read: a call not signed by an admin, for
another url, or more than 60s off the relay's clock is a `401`/`403` from its
headers alone. Four admin calls may upload their bodies at once (a fifth is a
`503`; a long purge behind a ban holds none of them), and a body still arriving
after 10s is a `408`.

### Blocking an author

`banpubkey` refuses an author's writes, erases everything they published here, and keeps the mirror
from fetching it back. Set `RELAY_ADMIN_PUBKEYS`, `RELAY_STATE_FILE` and `BLOCKED_IDS_DIR` first,
then, with `ADMIN_NSEC` an admin's key and [nak](https://github.com/fiatjaf/nak):

```bash
nak admin banpubkey --sec "$ADMIN_NSEC" --pubkey npub1... --reason "encrypted spam" wss://your.relay
```

The call answers at once. The erase runs in the background in small batches, so other writes go on
between them, and logs `ban sweep:` lines until `done`; millions of events take hours. A restart
resumes it. `nak admin unbanpubkey` forgets the remembered ids, and the mirror fetches the author again.

- **`BLOCKED_IDS_DIR` must be one directory, not one path**, unless the sync copies it over HTTP
  (below). Two pods with a volume each do not share it, and the sync then downloads banned authors as
  before. The relay marks the directory at boot; while the sync sees no mark, its health line says so.
- A relay that boots without its ban list keeps the remembered ids and logs `is in BLOCKED_IDS_DIR
  and not in the ban list`. Only an `unbanpubkey` forgets them.
- The remembered ids take 44 bytes each on disk, about 500 MB for ten million events.
- They count as held in every NIP-77 reconcile, except in a stream whose filter has tags or search
  words, which the ids cannot be matched against.
- Paging cannot leave an author out, so a `refetchThePastSeconds` / `refetch` pass, or a first read
  of a relay, still downloads what that relay serves of them. It is dropped before it is forwarded.
- `DENY_PUBKEYS` only refuses writes: it erases nothing and the mirror still downloads the author.

#### When the relay and the sync share no disk

On two nodes with node-local volumes, give each process a `BLOCKED_IDS_DIR` on its own volume and let
the sync copy the relay's:

```bash
# relay
BLOCKED_IDS_DIR=/var/lib/vespa-relay/blocked
BLOCKED_IDS_PORT=7782
# sync
BLOCKED_IDS_DIR=/var/lib/vespa-sync/blocked
SYNC_BLOCKED_IDS_URL=http://relay:7782
```

The sync asks every 5 seconds and fetches only what it lacks, so a ban, its ids and an unban each
arrive within a poll, and a restart fetches only what was added meanwhile. It signs each ask with
`RELAY_NSEC`, which both processes already hold, so there is no other key to hand out.

- **Until the first copy since boot is whole, no reconcile runs**: each fails and is tried again,
  rather than downloading the erased history. The sync's start waits up to a minute for it.
- **A relay that stops answering changes nothing**: the last copy stays in use, and the health line says why.
- **The sync's directory must not be the relay's.** The sync refuses to boot with the url set on a
  directory the relay marked.
- **A relay that comes back with an empty `BLOCKED_IDS_DIR` unblocks nobody.** The sync keeps the ids
  it had and logs `is blocked here and not in the relay's ban ledger` for an author the new directory
  does not name; ban it again, or ban and unban it to let it back.
- The ids the sync learns from peers stay in its own directory. The relay does not need them.

## Serving over Tor (a `.onion` endpoint)

The relay can answer on a Tor hidden service as well as on its clearnet url —
the same port, the same store, the same web UI, reachable by any client that
speaks Tor and without a certificate or a public IP. Under docker compose it is
one profile:

```bash
docker compose --profile onion up -d
docker compose logs tor-onion | grep 'reachable at'
# onion: this relay is reachable at ws://<56 chars>.onion (published to /var/lib/onion/hostname)
```

That address is the public half of a key the `tor-onion` container generates on
first start and keeps in its own volume: it survives restarts and rebuilds, and
`docker compose down -v` — which removes volumes — is what changes it. Nothing
publishes the address for you; hand it to clients yourself.

The `tor-onion` service is separate from the `tor` service the router dials
`.onion` **upstreams** through (`--profile sync`, `SYNC_TOR_SOCKS`). They are
wanted independently: a serving-only relay can have a front door on Tor without
mirroring anything, and a mirror can reach hidden services without being one.

Clients dial `ws://<address>.onion` — port 80, no TLS. Tor's own encryption is
what TLS would have provided, and no CA issues certificates for `.onion` names,
so there is no `wss://` to offer.

| var | meaning | default |
|---|---|---|
| `RELAY_ONION_HOSTNAME_FILE` | file the hidden service's container writes its hostname into. The relay reads it to accept NIP-42 from Tor clients, who sign the address they dialled and have never heard of `RELAY_URL` — without it those clients still read and publish, but every AUTH fails and their search silently loses its web-of-trust lens. Looked at on demand rather than once at boot, so an address minted after the relay started is picked up within a second of the next connection; absent is normal and says nothing | compose: `/var/lib/onion/hostname`; bare: unset |
| `RELAY_ONION_ADVERTISE` | whether the clearnet endpoint names the hidden service in `Onion-Location` (below). `false` keeps an onion unlisted — the relay still authenticates clients that dial it, it just stops handing out the address, which clients cache for a day | `true` |
| `RELAY_ONION_URL` | the same thing declared by hand, for a hidden service run outside this compose file. Malformed ⇒ startup fails, rather than costing Tor clients their ranking lens for a reason nothing reports | unset |

Both may be set; the relay answers to `RELAY_URL` and to every address either
one names. The published file is re-read when its timestamp moves, at most once
a second however much traffic asks, so an address minted after boot — or
rotated by a new key — lands within a second rather than at the next restart.

### Telling clients the address exists

The clearnet endpoint advertises the hidden service on **every** response —
`Onion-Location: http://<address>.onion/`, the Tor Project's header. Nothing to
configure: it appears as soon as the relay knows its own address and names
whatever the `tor-onion` container published.

Two things read it. Tor Browser turns it into the ".onion available" button on
the web UI. Amethyst records it from any response its OkHttp client sees —
including the **WebSocket 101 handshake**, which is often the only request a
Nostr client makes — and, when the user has Tor enabled, dials the `.onion`
instead, so the connection never crosses an exit node. The value is an `http`
url rather than `ws` because both parse it with an http url parser; a `ws://`
value parses to null in okhttp and the advertisement would vanish silently.

A request that already arrived over the hidden service is not told about it,
and `RELAY_ONION_ADVERTISE=false` turns the whole advertisement off for an
onion meant to stay unlisted.

Clients that move a connection this way keep signing NIP-42 with the address
they were configured with — Amethyst rewrites the host at the transport layer,
not the relay's identity — so the relay has to accept the clearnet url on a
connection that arrived through the onion, and the reverse. It accepts any
address it answers at, whichever door the connection came through.

One thing does **not** follow the relay onto Tor: the NIP-86 management API.
Its NIP-98 tokens are bound to the single `RELAY_HTTP_URL`, deliberately — the
alternative is trusting the `Host` header, which would let anyone bind a signed
admin token to any url. An admin working over Tor either administers through
the clearnet url or points `RELAY_HTTP_URL` at the `.onion`; it is one or the
other, and a token minted for the wrong one is refused rather than ignored.

### Tuning the hidden service

Anything the bundled torrc does not carry goes in a mounted file, appended to
the generated config: copy [`tor/onion.extra.conf.example`](../tor/onion.extra.conf.example),
uncomment what you want, and point `ONION_EXTRA_LOCAL` at your copy. It
documents the three worth knowing about — **single-hop mode**, which roughly
halves latency by dropping the service's own three hops to one (and is a
one-way door on that key: tor refuses to launch a service from a directory
whose anonymity mode changed), tor's **proof-of-work defenses** against
introduction flooding, and the **number of introduction points**. A file of
only comments is skipped, so the default mount changes nothing.

## Router (the sync process)

These configure `vespa-sync`, the mirror's own process — under docker compose,
the `sync` service behind the `--profile sync` switch. Restarting it (say,
after a `sync.conf` edit) never touches the relay, and `SYNC_STATE_FILE`
makes the re-run resume instead of re-downloading.

| var | meaning | default |
|---|---|---|
| `SYNC_CONFIG` | the router `streams { }` config, inline (HOCON). **Required** (or `SYNC_CONFIG_FILE`): a sync process with nothing to sync refuses to start rather than idle in a way that reads as "syncing" | — |
| `SYNC_CONFIG_FILE` | path to a file holding that config, as an alternative to `SYNC_CONFIG` | compose: `/etc/vespa-relay/sync.conf` |
| `SYNC_CONFIG_LOCAL` | compose only: the **host** path mounted at `SYNC_CONFIG_FILE` — point it at your copy, or the sync reads the example rather than your config | `./sync.conf.example` |
| `SYNC_PRESSURE_URL` | the relay's `GET /pressure` endpoint, polled every 5s so this process's repairs (the healer's pushes upstream) yield when client reads slow down, and the status page reports it. Ingest does not read it: the relay's mirror lane already yields to the same reads, and pausing here too put the back-off twice on every batch. After ~15s of failed polls the throttle resets (a relay that is down has no clients to protect) and the log says so. Unset ⇒ repairs run at full speed, stated at boot | compose: `http://relay:7777/pressure`; bare: unset |
| `SYNC_INGEST_URL` | the relay websocket every write this process makes goes to: ingest's batches and the retraction audit's deletes, over a socket signed in (NIP-42) as the relay's key, so the relay is the index's only writer. Its mirror lane (`RELAY_MIRROR_INGEST_*`) writes them under the same policies and the same signature check as any publish (this process checks a signature only to choose between two copies or versions in one batch), and live subscribers whose filters match see backfilled history too. The retraction audit's deletes go as signed requests the relay answers itself (`MirrorDelete`, kind 29391, by id only). The store is opened read-only (every probe and band clock still reads it directly). `RELAY_NSEC` is required and must be the relay's own: the boot reads the relay's NIP-11 `self` and stops on a mismatch, or on a relay that states no key (it would answer the audit's deletes OK and run none). An OK that is not a final refusal (`error:`, `rate-limited:`, no answer) withholds the band from that event's `created_at` down, so the walk asks again there. The relay's write rules apply to mirrored events as to anyone's: with `ALLOW_PUBKEYS` or `ALLOW_KINDS` set it stores only the authors and kinds they allow, and its limits (`max_event_tags`, `max_message_length`) refuse what they refuse for anyone. With refused-id suppression on (`SYNC_REFUSED_DIR`) such a final refusal counts as permanent, so the event is not asked for again on every re-fetch and reconcile; relaxing a list takes effect for those ids only as their suppression ages out. The AUTH names `RELAY_URL` whatever this says, so an internal address needs nothing on the relay side. `SYNC_INGEST`, which chose between this and writing the store from here (`local`), is gone: `local` stops the boot with the reason, and a leftover `relay` is accepted | compose: `ws://relay:7777`; bare: `RELAY_URL` |
| `SYNC_UP_INTERVAL_SECONDS` | how often `up`/`both` streams re-reconcile to push newly-arrived local events upstream | `300` |
| `VESPA_MEM_LIMIT` / `RELAY_MEM_LIMIT` / `SYNC_MEM_LIMIT` / `MONITOR_MEM_LIMIT` / `TOR_MEM_LIMIT` | container memory limits. Not cosmetic: `MaxRAMPercentage` reads the **cgroup**, so without a limit a JVM sizes its heap against the whole host — 70% of 47 GiB — while the engine independently grows to 32 GiB, entitling the set to more than the machine has. The sync process carries the largest JVM share because its audits' id windows live there (at most about 270 MB an audit: 208 bytes an id, `SYNC_NEG_PAGE_MAX` ids, and its downloads; as many at once as the streams' `negentropyConcurrency` add up to, and a stream naming none is not capped); size it by `heapAfterGcMb` on its `/stats.json`, not by what the container uses, which is whatever it is given. Bounding it also makes ingest backpressure work instead of letting it grow into the engine's memory | `34g` / `6g` / `8g` / `6g` |
| `RELAY_NOFILE` | compose only: the relay container's open-files limit, soft and hard. Each client socket holds one, and a relay out of files refuses new connections until some close (docs/traps.md has what that once did to the acceptor). The engine must be able to grant it: rootless Docker cannot go past the user's own hard limit, and then the container is not created | `524288` |
| `SYNC_NOFILE` | compose only: the sync container's open-files limit, soft and hard. Each upstream relay socket holds one, and the router holds the whole prime list live at once (up to `PeerClient.MAX_CONCURRENT_SOCKETS`, 4096); a container left on an engine's 1024 soft limit stops dialling at its files. The same ceiling as `RELAY_NOFILE`: rootless Docker cannot go past the user's own hard limit | `524288` |
| `RELAY_NSEC` | the relay's own keypair (`nsec1…` only), used everywhere it acts as itself: the NIP-11 `self` it advertises (**derived**, so it is provable rather than merely asserted), the NIP-42 challenges it answers, the NIP-66 kind-30166 liveness records it signs, and the **kind 0 and kind 10002 it publishes for itself at boot** — the NIP-11 name and description as a profile, and this relay as its own NIP-65 inbox and outbox, written into this store only when they are missing or would say something new (see `RELAY_NAME`). The sync process **requires** the same key: every write it makes goes to the relay signed in as it (`SYNC_INGEST_URL`), and its upstream AUTH answers and monitor records speak as the relay it feeds. It refuses to boot without one. For the relay, unset ⇒ anonymous, with no mirror lane and no delete hook, so no sync can run against it — reading other monitors' 30166s still works and needs no key. Malformed ⇒ startup fails | relay: unset ⇒ anonymous; sync: required |
| `SYNC_STATE_FILE` | where the synced `created_at` band is kept, nested `{stream: {filter: {relay: {…}}}}`. A relay without NIP-77 has no memory of what it already sent, so without this every restart re-downloads its whole corpus; with it the router asks only for what falls outside the band it already walked. Keyed by filter — edit a stream's filter and that stream starts over — and by stream, so two streams asking one relay the same filter each keep their own progress. A file written before the format nested still loads, but its flat keys are PRUNED rather than adopted: a key that names no stream can never be claimed by one (measured — of 1,578 flat urls under one filter, zero were reclaimable), so keeping them left frozen `reconciled=0` groups on the coverage card that no reader could tell from a stream that had stopped. A url the alias fold has since proved is another url's relay is left out of it entirely — nothing dials that url any more, so its band can only go stale, and keeping it means the coverage card goes on listing a relay nothing syncs; the band it earned is dropped rather than moved onto the url that stands in for it, so the survivor's own legs still close only over ground the survivor was walked for. If that verdict later expires the url returns to the fan-out and to this file. Charted as the Sync coverage card on **this service's own status page** (`SYNC_STATUS_PORT`). The serving relay used to read it off the shared `/var/lib/vespa-relay` mount to draw that card, which meant the same path had to be set on both services; it does not any more | unset ⇒ in memory only |
| `SYNC_INGEST_BATCH` / `SYNC_INGEST_CONCURRENCY` | mirrored events are drained in batches and forwarded to the relay a batch at a time. Batch width also decides whether a batch is wide enough to earn its dedup probe (128 events needing verification): each batch drops what the store already holds *before* signature-checking it, so a narrow batch verifies more copies. Lower the batch to cut memory: up to four batches wait, at most 16,384 events; their bytes are bounded by `SYNC_INGEST_QUEUE_MB` | `8192` / `2` |
| `SYNC_INGEST_QUEUE_MB` | what the mirrored events waiting in the ingest pipeline may hold together, in megabytes of a deliberately high estimate, before the upstream reads back off — the sync's own `RELAY_INGEST_QUEUE_MB`. The batch-and-concurrency count alone was no bound on bytes: a flood of frame-sized events pulled from upstream could hold far more than the heap before back-pressure. One event larger than the whole budget is still taken, alone. `16`-`65536` | `512` |
| `SYNC_INGEST_LINGER_MS` | how long a narrow batch of mirrored events waits for more before it is forwarded, a lone event included, and so what a live event's arrival here may be delayed by. Every write costs its round trips however few events it carries, so a live stream slower than the store otherwise writes one event at a time. A batch already half of `SYNC_INGEST_BATCH` does not wait, so a backfill rarely does. `0` writes whatever is waiting at once | `100` |
| `SYNC_DYNAMIC_REFRESH_SECONDS` | default period between **rediscoveries** of a `relaySource = [...]` stream — how often its relay list is read out of the store again | `21600` (6h) |
| `SERVING_PRESSURE_THRESHOLD_MS` | mean client-read latency above which mirroring and bulk publishing yield to clients. The relay yields its mirror lane (`RELAY_MIRROR_INGEST_*`) and its publisher lane (`RELAY_PUBLISHER_PUBKEYS`) on it, measuring the mean itself; the sync yields its repairs on it, with the mean arriving over `SYNC_PRESSURE_URL`. The sync's own ingest never waits on it. Reads against a 50M-event store run ~400ms healthy | `2000` |
| `SYNC_WIRE_LOG` | what to log of the upstream conversation. Empty still logs `NOTICE`, `CLOSED` and failed sends — the relay's own account of why it stopped. `sent` adds every command sent; `full` adds every message received (one line per event) | *(errors only)* |
| `SYNC_NEG_PAGE_TARGET` | how many events one negentropy reconcile window aims to hold. A stream where we hold more than this is swept in windows instead of one whole-filter pass, which is what keeps the local id snapshot bounded (measured at 14.9M ids for a single stream otherwise) and what makes a killed sync resumable. It is a **starting** size: the sweep shrinks it when a peer refuses or has to split a window itself, and grows it back on clean ones, per peer. `0` turns windowing off and restores the single shared snapshot per stream | `100000` |
| `SYNC_NEG_PAGE_MIN` / `SYNC_NEG_PAGE_MAX` | floor and ceiling for that learned per-peer size. A peer that refuses the floor is refusing negentropy, not sizing it | `1000` / `1000000` |
| `SYNC_NEG_PAGE_SLACK_SECONDS` | how far below `now` a sweep stops. A window is only checkpointable while it is immutable, and the top of the range is still receiving events — this is the seam between the sweep and the live subscription that covers the head | `60` |
| `SYNC_SWEEP_STATE_FILE` | where the per-peer window size (and the cap a peer stated in a rejection, and since when its sweeps page without negentropy) and the in-progress sweep cursor are kept — cursors nested `{stream: {filter: {relay: {…}}}}` like the bands, window sizes flat under `peers` because a peer's cap belongs to its config and not to any ask. Distinct from `SYNC_STATE_FILE`: bands are the long-lived record of what a relay has given us, this is working state a finished sweep throws away. Unset, both are re-learned on every boot — correct, but it pays the sizing ladder again and restarts a partial sweep from the top. Read on the same terms as `SYNC_STATE_FILE` — it is what draws the in-flight sweeps on the coverage card, on this service's own status page | unset ⇒ in memory only |
| `SYNC_SWEEP_CURSOR_STALE_AFTER_SECONDS` | how old an INTERRUPTED sweep's resume cursor may be and still be resumed from; past it the sweep starts over. Costs at most one sweep either way, which is why it keeps a default. NOT how often a whole history is re-read — that is `refetchThePastSeconds` per stream in `sync.conf`, and the env names the two used to share are refused at boot | `604800` (7 days) |
| `SYNC_STATUS_PORT` | where this service serves **its own status page** — one entry per stream with its phase, how long it has been in it, and the disposition of every url the current cycle took on, beside how far the walk has reached and what the background passes are measuring. The url counts are a partition that sums to the number discovered — `discovered = foldedOntoAnother + excluded + taken`, and the ten outcomes under `taken` sum to `taken`, with `pending` derived so it closes mid-pass. Each outcome states its own retry policy, which is what `skipped as dead` never did. Beside the cycle, `inFlight` NAMES the relays a stream has workers on, longest-held first, with what each has delivered and how long it has been quiet — the counts alone could not say which relay was holding a slot, and a stalled leg earns no band, so it appears nowhere else. A stream may also report the phase `holding`: its refresh interval came round and it declined to start the next pass because fewer than half its transfer slots were free. **This replaces `SYNC_PROGRESS_FILE`, which is now refused at boot.** That file was written for the serving relay to read off the shared volume and re-narrate on its `/stats.html`, which could not answer the first question an operator asks — a file says nothing about whether the process writing it exists, hence the `writtenAt` heartbeat it carried and the staleness the relay computed from it. A request answers that. The same port serves `GET /coverage/<pubkey>`: for one author, every (relay, stream) pair that mirrors their events of the kinds named with `?kind=` (kind 1 when none is), bound to them or bound to nobody on the write relays the asker names with `?relay=`, and how far it has got (`complete`, `paging`, `notStarted`, `refused`), plus the named relays nothing reads. The relay's search page asks it from readers' browsers to say whether the mirror has their posts yet, so that one path, not the page, has to be reachable publicly (`SYNC_PUBLIC_URL` on the relay); it answers any origin and caches an answer for 30 s. Set to 0 to serve no page | `7778` |
| `SYNC_STATUS_INTERVAL_SECONDS` | how often the status document is rebuilt. It is a fold over maps this process already holds — no query and no dial — so it is cheap; the default matches the mirror's own progress tick. The page polls on whatever this says, because the document publishes its own cadence. The document lives in memory only: for one interval after a boot the page answers "not computed yet" (`SYNC_STATUS_FILE`, which kept the last one across restarts, was removed and is named at boot if set) | `30` |
| `SYNC_STORE_SLOW_SEC` / `SYNC_STORE_REWARN_SEC` | when a store call this process is still waiting on gets a `store call SLOW` line in the log, and how long before a call still running gets another. The line names the **caller** (`ingest.dedup`, `visit.negentropy`, `heal.resolve`, …), the store method, and a summary of what it asked for — which is the fact `oldestBatchSec` never carried: a batch pass makes three different store calls against three different engine paths, and the ingest row reports all three as one number. In the log and not only on the status page because a wedge happens while nobody is watching: the page answers *what is stuck now*, and only a repeated line answers *since when*. Nothing in this router ends such a call — the store's query client sets no read timeout on purpose, because it cannot tell "engine still matching" from "connection dead" — so this is the router saying so, not something it is about to fix. Deliberately far below the ten minutes `wedged` needs: that word decides a verdict and a false one retires it, this decides a log line and costs nothing. The first is also **published** as `store.slowAfterSec`, so the status page marks a row past the bound *you* set rather than a copy of the default — move it to five minutes and the card stops marking rows the log has stopped naming, and says on its own line that it is doing so. `0` on the first turns the warning off and leaves both the `store` section and the page's marking alone. Not a number ⇒ startup fails | `60` / `300` |
| `SYNC_REFUSED_DIR` | where the sync remembers the ids the store has twice refused as permanently unstorable (an older version of a replaceable event, a NIP-09 target, a vanished author's history), so a reconcile stops asking upstreams for them every cycle. Per-epoch memory-mapped filters, so it costs page cache rather than heap. **Unset is off**: nothing is remembered and nothing suppressed. Under compose, point it into the mounted volume | unset (off) |
| `BLOCKED_IDS_DIR` | the relay's directory of banned authors and their erased ids: the sync drops those authors' events and counts the ids as held, so no reconcile downloads them again. Must be the same directory as the relay's, or with `SYNC_BLOCKED_IDS_URL` one of this process's own. See [Blocking an author](#blocking-an-author) | compose: `/var/lib/vespa-relay/blocked`; bare: unset (off) |
| `SYNC_BLOCKED_IDS_URL` | the relay's `BLOCKED_IDS_PORT` listener (`http://relay:7782`), polled every 5s to keep `BLOCKED_IDS_DIR` a copy of the relay's when the two share no disk. See [When the relay and the sync share no disk](#when-the-relay-and-the-sync-share-no-disk) | unset (the directory is shared) |
| `SYNC_REFUSED_EPOCH_SECONDS` / `SYNC_REFUSED_EPOCH_CAPACITY` | the `created_at` span one of those filters covers, and how many ids it holds. An epoch that fills says so on the log and records nothing more | `7776000` (90 days) / `8000000` |
| `SYNC_STREAMS` | run only these streams (comma-separated), to tune one part of the sync without the rest competing for the same sockets, heap and ingest queue. The router prints which streams it is *not* running on startup | every stream in the config |
| `SYNC_TOR_SOCKS` | a Tor SOCKS5 proxy (`host:port`) — the transport `.onion` upstreams are dialled through, and the only way one is reachable at all. The hostname is resolved **inside** Tor rather than here, which is what makes a hidden service resolve and what keeps the local resolver from learning which ones this relay syncs with. Unset ⇒ discovery drops every `.onion` it finds and a `.onion` in a stream's `urls` **refuses to boot**, naming the urls — a stream that quietly mirrors nothing is indistinguishable from one that is failing. Malformed ⇒ startup fails rather than degrading to "no Tor". Only hidden services take this route; clearnet relays keep the direct client | compose: `tor:9050`; bare: unset |
| `SYNC_TOR_ALL` | send **every** upstream through Tor, not only the hidden services. A different deployment — no relay learns this box's address — rather than a stronger default: a 20,000-relay dynamic cycle over Tor is a fraction of the throughput, and some large relays refuse exit traffic outright | `false` |
| `SYNC_TOR_CONNECT_TIMEOUT_SECONDS` | connect timeout for Tor dials. A circuit plus a rendezvous is seconds of work before the first byte, where `connectionTimeout` in `sync.conf` sizes a clearnet TCP handshake. Transfers are governed by idle windows that reset per message, so they need no Tor-specific value — **except the duplicate-url fold's fingerprint**, whose idle window starts before the connect and so is this value *plus* `connectionTimeout` for anything routed through the proxy. Given only the clearnet window, an onion fingerprint lapses before the relay has answered and comes back empty, which is no verdict at all: every url of that hidden service stays in the fan-out forever | `90` |
| `SYNC_TOR_MAX_SOCKETS` | how many dials Tor carries at once. Deliberately its own budget rather than a share of the clearnet fan-out's 1024: Tor builds a circuit per stream, and onion relays are a handful, not a fan-out. An open websocket counts for as long as it is open, so the sync keeps live tails on at most three quarters of them and reads every other relay on its revisits (5 minutes apart, sooner for a busy one): raise it to hold more onion relays live, or with `SYNC_TOR_ALL` | `128` |

## Monitor

The monitor process: `vespa-monitor`, the `monitor` service under the `sync`
profile. It reads the store read-only, dials the relays its own `monitor.conf`
names, and writes the verdicts it signs through the relay. Set on the sync
process, `MONITOR_CONFIG`, `MONITOR_CONFIG_FILE` and `MONITOR_STATUS_PORT` stop
its boot, because there they would configure nothing.
It also reads `VESPA_URL`, `VESPA_FEED_URLS`, `VESPA_QUERY_URLS`, `VESPA_CONFIG_URL`,
`RELAY_URL`, `RELAY_NSEC`, `RELAY_ICON`, `QUARTZ_LOG_LEVEL`, `STORE_METRICS_LOG_SECONDS` and the
`SYNC_TOR_*` settings below, under the same names as the sync.

| var | meaning | default |
|---|---|---|
| `MONITOR_CONFIG` | what this deployment **measures**, inline (HOCON): the relay lists the monitor scans and the clocks its passes run on. The `monitor { }` block's contents at the top level, no wrapper — a wrapper is refused, because read past it would parse to a monitor with no sources. Its own declaration on purpose: every url it derives becomes a signed, public kind-30166 claim about somebody else's relay, so nothing in the streams config widens it and nothing in it names a stream. A `monitor { }` block inside `SYNC_CONFIG` is still supported; declaring both is refused. A deployment whose streams discover their relays and which declares no monitor at all is refused at boot — `sources = []` is how you mirror those streams and deliberately measure nothing | — |
| `MONITOR_CONFIG_FILE` | path to a file holding that config, as an alternative to `MONITOR_CONFIG`. Under compose it is set **only** when `MONITOR_CONFIG_LOCAL` names a file of yours: the mount always has something at the path, and defaulting to it would start signing public claims about strangers' relays for a deployment that never asked | compose: `/etc/vespa-relay/monitor.conf` when `MONITOR_CONFIG_LOCAL` is set, **empty** otherwise |
| `MONITOR_CONFIG_LOCAL` | compose only: the **host** path mounted at `/etc/vespa-relay/monitor.conf`, and the opt-in that sets `MONITOR_CONFIG_FILE`. Unset ⇒ the monitor service says it measures nothing and exits cleanly, and is not restarted | unset (the mount falls back to `./monitor.conf.example`, which nothing then reads) |
| `MONITOR_INGEST_URL` | the relay websocket the verdicts go to, signed in (NIP-42) as the relay's key, on the same terms as `SYNC_INGEST_URL`: the boot reads the relay's NIP-11 `self` and stops on a mismatch | compose: `ws://relay:7777`; bare: `RELAY_URL` |
| `MONITOR_STATUS_PORT` | where the monitor serves **its own status document**, on the one stats page every service serves — the round-up that finds candidate urls, the alias fold, the consistency gate and the fitness grades, plus a panel that reads the signed kind-30166 records themselves out of the relay over its own websocket. Its own page rather than a panel on the mirror's, because it answers a different question in a different unit: sync coverage is measured in EVENTS and asks whether the mirror is keeping up, this is measured in RELAY URLS and asks which of them may be dialled at all. It is also what the eventual process split needs — when this plane moves into its own container, the port it is read at does not change. The document publishes the served relay's ws url so the verdict panel knows what to dial: this page is not served by the relay, and deriving the socket from `location` would open one against the status site. Set to 0 to serve no monitor page | `7779` |
| `MONITOR_STATUS_INTERVAL_SECONDS` | how often the monitor's status document is rebuilt; in memory only, as the mirror's | `30` |
| `MONITOR_WIRE_LOG` | what to log of the conversation with the relays measured, as `SYNC_WIRE_LOG` | *(errors only)* |
| `MONITOR_NOFILE` | compose only: the monitor container's open-files limit, soft and hard | `65536` |
| `MONITOR_JAVA_TOOL_OPTIONS` | compose only: the monitor JVM's options, in place of `JAVA_TOOL_OPTIONS` | `-XX:MaxRAMPercentage=70` |

A probe's dial budget is `connectionTimeout` in `monitor.conf` (default 20 s),
beside the sync's own in `sync.conf`.

## Parse audit (what quartz cannot read)

The audit rides ingest, so these belong to the **sync process** —
`QUARTZ_LOG_LEVEL` alone is read by every process.

Mirroring profiles replays every malformed kind 0 ever published through quartz's
profile reader, because `SearchableEvent.indexableContent()` is what
builds the NIP-50 search text. Quartz reports what it cannot read, one line per
event, which buries the router's own logging:

```
[MetadataEvent] Content Parse Error: 3f1c… expected '{' at offset 0
[TolerantStringSerializer] Ignoring non-primitive string field (JsonObject)
[BirthdayTolerantSerializer] Ignoring non-object birthday (JsonLiteral)
```

| var | meaning | default |
|---|---|---|
| `PARSE_AUDIT_FILE` | collect those failures into a JSON report at this path instead of logging each one. Unset ⇒ off | unset |
| `PARSE_AUDIT_LOCAL_DIR` | compose only: a **host** directory to mount so the report can be read. Without it the file is written inside the container, which is the one place it is no use | unset |
| `PARSE_AUDIT_SAMPLES` | raw events kept per distinct failure, for a quartz regression test | `5` |
| `PARSE_AUDIT_INTERVAL_SECONDS` | how often the report is rewritten while running | `60` |
| `QUARTZ_LOG_LEVEL` | quartz's own log floor — `DEBUG` / `INFO` / `WARN` / `ERROR`. `DEBUG` prints a line for every event quartz cannot read; an unknown name is reported and runs at `WARN`. Works with or without the audit | `WARN` |

The report groups by failure rather than by event, so "the same quartz gap" is one
entry with a count however many events hit it, each carrying a few whole events:

```json
{
  "inspected": 412330, "eventsWithFindings": 1876, "distinctFindings": 4,
  "findings": [
    { "tag": "MetadataEvent", "count": 1204,
      "message": "Content Parse Error: <hex> expected '{' at offset N",
      "samples": [ { "eventId": "…", "pubkey": "…", "event": { "…the whole event…" } } ] }
  ]
}
```

Note the severity split. `MetadataEvent Content Parse Error` means the content was
not a JSON object at all, so there is no metadata to index and that profile is not
findable by name. The tolerant-serializer entries mean the parse *succeeded* and one
wrongly-typed field was skipped by design — noise, unless quartz should be widening
what it accepts. Only the audit reports those: quartz's own reader skips them silently.

The audit runs each parse itself, on the ingest worker, because a `LogSink` receives
only `(level, tag, message, throwable)` — no event. That is also why it is opt-in: it
costs one extra parse per mirrored event, two for a profile. See `ParseAudit`.

## Ranges the boot enforces

Each of these stops its process at boot, naming the variable, when set to
anything outside the range. "Any" is a whole number of any size; a switch is
`true`/`false`, `1`/`0`, `yes`/`no` or `on`/`off`.

| var | process | accepted |
|---|---|---|
| `RELAY_PORT` | relay | `1`–`65535` |
| `BLOCKED_IDS_PORT` / `PULSE_PORT` / `SYNC_PULSE_PORT` / `SYNC_STATUS_PORT` / `MONITOR_STATUS_PORT` | relay / relay / sync / sync / monitor | `0`–`65535` |
| `SEARCH_CONCURRENCY_PER_CONNECTION` / `SEARCH_EXPAND_MAX_PER_EVENT` / `SEARCH_EXPAND_MAX_TOTAL` | relay | `0` or more |
| `REPLAY_CONCURRENCY` / `REPLAY_LARGE_CONCURRENCY` / `SEARCH_CONCURRENCY` | relay | `0`–`65536` |
| `REPLAY_QUEUE` | relay | `0`–`1000000` |
| `HTTP_RELAY_TOTAL` | relay | `0` or more |
| `HTTP_RELAY_DEADLINE_SECONDS` | relay | `1`–`3600` |
| `REJECT_FUTURE_SECONDS` | relay | `0` (off) or more |
| `MAX_MESSAGE_LENGTH` | relay | `512`–`715827882`, so that 3 x it, the frame floor, is a whole number `MAX_FRAME_BYTES` can hold |
| `MAX_FRAME_BYTES` | relay | 3 x `MAX_MESSAGE_LENGTH` or more (47185920 at its default 15728640), up to `2147483647`; the refusal names `MAX_MESSAGE_LENGTH` |
| `MAX_SUBSCRIPTIONS` / `MAX_FILTERS` / `MAX_LIMIT` / `MAX_SUBID_LENGTH` / `MAX_EVENT_TAGS` / `MAX_CONTENT_LENGTH` | relay | `1` or more |
| `DEFAULT_LIMIT` | relay | `1`–`MAX_LIMIT`; unset, it is lowered to a smaller `MAX_LIMIT` |
| `MIN_POW_DIFFICULTY` | relay | `0`–`256` |
| `CREATED_AT_LOWER_LIMIT` / `CREATED_AT_UPPER_LIMIT` | relay | `0` or more, lower at most upper; Unix seconds |
| `NEG_FRAME_SIZE_LIMIT` | relay | `0` (no limit) or `4096` or more, the smallest frame negentropy builds |
| `NEG_MAX_SYNC_EVENTS` / `NEG_MAX_SESSIONS_PER_CONNECTION` | relay | `0` or more |
| `STATS_INTERVAL_SECONDS` | relay | `0`–`604800` (`0` turns the rollup off) |
| `SYNC_PUBLIC_URL` | relay | an `http`/`https` url with a host and no query, or unset |
| any setting in seconds without a smaller limit | every process | at most `1000000000000` |
| `EXPIRATION_SWEEP_SECONDS` | relay | any |
| `STORE_METRICS_LOG_SECONDS` | every process | any |
| `SYNC_UP_INTERVAL_SECONDS` | sync | `10` or more |
| `SYNC_DYNAMIC_REFRESH_SECONDS` | sync | `60` or more |
| `RELAY_INGEST` | relay | `pipeline` or `queue` |
| `RELAY_INGEST_CONCURRENCY` | relay | `1`–`64` |
| `RELAY_INGEST_QUEUE_MB` | relay | `16`–`65536` |
| `RELAY_INGEST_BATCH` | relay | `1`–`8192` |
| `RELAY_INGEST_LINGER_MS` | relay | `0`–`1000` |
| `RELAY_INGEST_VERIFY_THREADS` / `RELAY_MIRROR_INGEST_VERIFY_THREADS` / `RELAY_PUBLISHER_INGEST_VERIFY_THREADS` | relay | `1`–`64` |
| `RELAY_MIRROR_INGEST_CONCURRENCY` / `RELAY_PUBLISHER_INGEST_CONCURRENCY` | relay | `1`–`64` |
| `RELAY_MIRROR_INGEST_BATCH` / `RELAY_PUBLISHER_INGEST_BATCH` | relay | `1`–`20000` |
| `RELAY_MIRROR_INGEST_QUEUE_MB` / `RELAY_PUBLISHER_INGEST_QUEUE_MB` | relay | `16`–`65536` |
| `RELAY_MIRROR_INGEST_LINGER_MS` / `RELAY_PUBLISHER_INGEST_LINGER_MS` | relay | `0`–`1000` |
| the store's settings: `VESPA_FEED_BATCH`, `VESPA_FEED_CONNECTIONS`, `VESPA_FEED_COMPRESSION`, `VESPA_FEED_STREAMS`, `VESPA_FEED_INFLIGHT_FACTOR`, `VESPA_VISIT_SLICES`, `VESPA_VISIT_CONCURRENCY`, `VESPA_VISIT_STREAM`, `VESPA_QUERY_PLANNER`, `VESPA_RECENCY_STRATEGY`, `VESPA_ID_FIRST`, `VESPA_ID_FIRST_MAX_DIRECT_HITS`, `VESPA_ID_FORM`, `VESPA_RECENCY_MEMORY`, `VESPA_SELECT_QUERIES`, `VESPA_LEAN_CHAIN`, `VESPA_STREAM_READS`, `VESPA_BODY_EDGE`, `VESPA_ADDRESS_KEYED`, `VESPA_UNBOUNDED_HITS`, `GUARD_OWNERS_DISABLE`, `VESPA_INTENT_PROBE`, `VESPA_QUERY_FANOUT`, `VESPA_PUT_FANOUT`, `VESPA_MATCH_PHASE_MAX_HITS`, `VESPA_DEDUP_CHUNK`, `VESPA_TRUST_WALK_PAGE`, `VESPA_TRUST_GATE_SLICE`, `VESPA_EXPIRY_SWEEP_PAGE`, `VESPA_RECOVERY_SETTLE_SECS`, `VESPA_ACCESS_LOG` | all three (compose passes each to all of them) | the store's own ranges (vespa-eventstore's `EngineTuning.fromEnv`): `VESPA_FEED_BATCH` `0`–`4096`, `VESPA_VISIT_CONCURRENCY` `1`–`100`, `VESPA_ID_FIRST_MAX_DIRECT_HITS` `0` or more (default 200: a feed read planned at most that many hits is served in one query, `0` keeps every read id-first), `VESPA_ID_FORM` one of `string`/`both`/`ready`/`longs` (unset keeps the serving form; the string→both→longs migration that moves event ids to four longs is staged, the steps in vespa-eventstore's `docs/upgrading.md`), `VESPA_RECOVERY_SETTLE_SECS` `0` or more (default 120: for that long after a content node rejoins, Vespa may count its documents short while reporting full coverage, so strict reads, writes included, are refused and REQs are served with a `partial:` notice; `0` turns it off), every other number `1` or more; `VESPA_FEED_COMPRESSION` `auto`/`gzip`/`none`, `VESPA_RECENCY_STRATEGY` one of the store's strategies, `VESPA_ACCESS_LOG` `default`/`disabled`, the rest switches (`VESPA_INTENT_PROBE=false` ranks every search as before the topical intent, and skips its probe; `VESPA_SELECT_QUERIES=false` sends text-free reads as YQL; `VESPA_LEAN_CHAIN=false` sends them on Vespa's default search chain instead of the package's `lean` one, which skips federation and the text-only searchers, so Vespa's own query metrics count them again; `VESPA_STREAM_READS=false` reads a termless REQ with a limit whole before its first EVENT, as before the store streamed it). Every bad one is named in one refusal |
| `VESPA_FEED_URLS` / `VESPA_QUERY_URLS` | both | comma-separated `http(s)` URLs with a host, no empty entry |
| `VESPA_AUTHOR_SHARDS` / `VESPA_AUTHOR_BUCKETS` | both | `1`–`256`; a bucket map naming every bucket `00`–`ff` exactly once, cluster `0` serving. The two must agree on the cluster count (store versions with author shards only) |
| `SYNC_INGEST_CONCURRENCY` | sync | `1`–`64` |
| `SYNC_INGEST_BATCH` | sync | `1`–`20000` |
| `SYNC_INGEST_QUEUE_MB` | sync | `16`–`65536` |
| `SYNC_INGEST_LINGER_MS` | sync | `0`–`10000` |
| `SYNC_NEG_PAGE_TARGET` / `SYNC_NEG_PAGE_SLACK_SECONDS` | sync | `0` or more |
| `SYNC_NEG_PAGE_MIN` | sync | `1` or more |
| `SYNC_NEG_PAGE_MAX` | sync | `SYNC_NEG_PAGE_MIN` or more |
| `SYNC_TOR_CONNECT_TIMEOUT_SECONDS` | sync | `5` or more |
| `SYNC_TOR_MAX_SOCKETS` | sync | `1`–`512` |
| `SYNC_REFUSED_EPOCH_SECONDS` / `SYNC_REFUSED_EPOCH_CAPACITY` / `SYNC_SWEEP_CURSOR_STALE_AFTER_SECONDS` / `SYNC_STATUS_INTERVAL_SECONDS` | sync | `1` or more |
| `SERVING_PRESSURE_THRESHOLD_MS` | both | `100` or more |
| `RELAY_WRITE_GATE` | all three | a switch |
| `RELAY_WRITE_GATE_MEMORY` | all three | `0` to `1` |
| `RELAY_WRITE_GATE_RESUME` | all three | above `0`, up to `RELAY_WRITE_GATE_MEMORY` |
| `RELAY_WRITE_GATE_ALARM_MINUTES` | all three | `1` or more |
| `RELAY_READ_FLOOR_PERCENT` | relay | `0` to `100` |
| `PARSE_AUDIT_SAMPLES` | sync | `1`–`100` |
| `PARSE_AUDIT_INTERVAL_SECONDS` | sync | `5` or more |
| `SYNC_WIRE_LOG` | sync | `sent` or `full`, in any case |
| `AUTO_DEPLOY` | relay | a switch |
| `MCP_ENABLED` / `RELAY_READ_ONLY` | relay | a switch |
| `MCP_CONCURRENCY` | relay | `1` or more |
| `MCP_CLIENT_CONCURRENCY` / `MCP_EXPORT_CONCURRENCY` | relay | `1` to `MCP_CONCURRENCY` |
| `MCP_TRUSTED_PROXY_HOPS` | relay | `0` to `8` |
| `PULSE_SLOW_READ_MS` | relay, with `MCP_ENABLED` | unset: the ring would quote what agents searched |
| `MCP_DEEP_CONCURRENCY` | relay | `1` to `MCP_CONCURRENCY` |
| `MCP_PUBLIC_URL` / `MCP_BRAINSTORM_URL` | relay | an `http`/`https` url with a host and no query, or unset |
| `AUTO_DEPLOY` / `TRUST_RECONCILE_ON_START` / `REINDEX_FTS_ON_START` / `STATS_INTERVAL_SECONDS` / `EXPIRATION_SWEEP_SECONDS` / `SWEEP_ORPHAN_SCORES_ON_START` / `VERIFY_TRUST_ON_START` | relay, with `RELAY_READ_ONLY=true` | off, `0` or unset (see [A read-only relay](#a-read-only-relay)) |
| `REQUIRE_READ_LENS` / `SEARCH_EXPAND_REFERENCES` / `HTTP_RELAY` / `RELAY_ONION_ADVERTISE` / `LOG_CONNECTIONS` / `WEBSOCKET_COMPRESSION` / `REINDEX_FTS_ON_START` / `TRUST_RECONCILE_ON_START` / `PULSE_PUBLIC` / `PULSE_CLIENT_DETAIL` | relay | a switch |
| `SYNC_PULSE_PUBLIC` / `SYNC_PULSE_CLIENT_DETAIL` / `SYNC_TOR_ALL` | sync | a switch |
