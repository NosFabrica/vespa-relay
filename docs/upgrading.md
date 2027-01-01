# Upgrading a running deployment

What a deployment notices when it moves to a release, newest first. Schema
changes that need a reindex are in [migrations.md](migrations.md); this file is
about everything else an operator has to do or will see.

## The statistics pass takes far less of Vespa's memory (January 2027)

Nothing to do. The pass behind `/stats.html` asked Vespa about the whole store in one query after another, and each took
about 16 bytes on a content node for every event it holds: 3 GB at 190M. It now asks a month at a time.

- **One number still takes that much**: the distinct pubkeys of the whole store. On a store short of memory, or with the
  statistics off for that reason, set `STATS_ALL_TIME_AUTHORS=false` and the page shows a dash for it.
- **Service keys and zap services are now exact**; they were an estimate, so they may move by a few percent.
- **`errors` and `queryMs` in `/stats.json` name months** (`events.2026-12`, `months.2026-12.pubkeys`) and the first day of four weeks (`weeks.2026-07-06.events`).

## A batch carrying a deletion no longer stalls every write (January 2027)

Nothing to do: restart the relay. A batch with a deletion or a vanish request in it held both of the store's locks while
each of its events re-read every stored deletion of its author. On one live relay both were held for up to 5.4 s at a
time with no store call finishing. While writes are that slow the sync's queue stays full: most rows on `/sync` read
`walk read, waiting for the store's verdicts on its events`, and audits and re-fetches come due and do not start. On the
relay's pulse page `lock.ingest.hold` and `lock.ingest.trust.hold` should fall; if this was what held the sync back,
ingest's `queued` on `/sync` leaves its `capacity`.

## The sync no longer runs out of heap during audits (January 2027)

Nothing to do: restart the sync. If you went back to an older sync over this, return to the relay's own version. Since
the release that reads audits by the relay's list, the sync could exit on `OutOfMemoryError` in two ways:

- **With `BLOCKED_IDS_DIR` set and a banned author of millions of events**, within a minute of every start. An audit
  built the whole remembered history in memory; it now takes only the ids the relay listed.
- **With several audits of relays full of long lists or large events**, while ingest was busy. An audit now asks such a
  relay for fewer events at a time.

## The sync's container takes 8 GB, not 12 (January 2027)

Nothing to do. `SYNC_MEM_LIMIT` defaults to `8g`. If your `.env` sets it to `12g` (a copy of an older `.env.example`
does), lower it yourself: most of the 12 GB was garbage the JVM had no reason to collect.

- **Keep 12 GB or more** if you set `SYNC_NEG_PAGE_TARGET=0` or raised `SYNC_NEG_PAGE_MAX`, or if more than about 15
  audits can run at once: the streams' `negentropyConcurrency` added up, where a stream naming none is not capped.
- **To size it yourself**, read `heapAfterGcMb` in `health` on the sync's `/stats.json`, or `after the last of N GC(s)` on
  its health line, over a few hours with audits running. Give the heap (70% of the container) about half as much again.
- **`AT THE CEILING` on the health line now means it**: it was also said of a heap merely due a collection.

## Quartz 2.45.0: a sync that missed events says so (December 2026)

Nothing to do, unless `COUNT` finds Catallax events (kinds 33400 and 33401, [migrations.md](migrations.md)).

- **A window whose events a peer named and would not send is not recorded as synced.** It was, with the events missing. A
  window marked before the upgrade keeps its mark, so an audit of the past is what finds those.
- **A peer that asks for a login in its own words is signed in to**, as one that says `auth-required:` is.
- **Expect more writes while audits catch up**: they now close, and bring what was left out.

## Protected events from the mirror update and delete what the relay holds, and nothing else is forwarded (December 2026)

Nothing to do; upgrade the relay and the sync together.

- **A protected (NIP-70) profile, list or other replaceable is mirrored when the relay already holds a version of it**,
  so an author who starts protecting one no longer leaves the old version served here. With none held it is still refused.
- **A protected deletion (kind 5) or vanish (62) is mirrored when it erases something the relay holds**, so an event its
  author deleted elsewhere is no longer served here.
- **Every other protected event is dropped by the sync before it is queued**, unless the relay's own key signed it. The
  `restricted:` count on the `router: ingested` line falls, and the drops are counted as `protected (NIP-70) … not
  mirrored, by design` there and `protectedNotMirrored` on `/stats.json`, whose `protectedBy` says which relays and kinds.
- **With `SYNC_REFUSED_DIR` set, a dropped event's id is remembered at once**, and a negentropy sync does not download it
  again. Unset, it is downloaded again on every pass.
- **If `SYNC_REFUSED_DIR` was already set, delete its `refused-e*.cf` files once, with the sync stopped.** They may
  remember protected profiles and deletions the relay refused before this, which would never be offered to it again.
  They fill up again on their own; the cost is one more download of what they held.
- **A repair never sends a protected event to an upstream that serves an old copy**: it would refuse it, and the sync
  would then send that upstream no repairs for six hours.
- **An `up` stream no longer pushes other authors' protected events.** An upstream you keep as a full copy of this relay
  will not receive them. They still count among what the `router: up … pushed` line says it lacks.

## A write lane for bulk publishers you run (December 2026)

Nothing to do: with `RELAY_PUBLISHER_PUBKEYS` empty, the default, nothing changes. To move a bulk publisher off the
queue your clients share, give it a key used for nothing else, list the key's npub there and restart the relay; the
publisher signs in with it (NIP-42) before its first event. Taking the npub out puts it back on the clients' lane. See
[configuration.md](configuration.md).

## `vespa-address-keys` moves an older store to address keys (December 2026)

Nothing to do. A store that began before December 2026 goes on as it was until you ask for the move, and there is no way
back from it. The image has the command beside the relay, `/app/relay/bin/vespa-address-keys start|status|stop`; the steps
are in [operations.md](operations.md#moving-to-address-keys).

- **The relay does the work**, and goes on with it after a restart. Its request and progress are in `ADDRESS_KEYS_FILE`,
  which `docker-compose.yml` keeps on the state volume. Elsewhere, keep `/var/lib/vespa-relay` or that file on one.
- **Upgrade the relay, the sync and the monitor together first**: an older one looks for events where they no longer are.
- **The image carries the store's `engine` jar** at `/app/relay/lib/*`, so a deployment that deploys its own package
  can write each step's with `PackageWriter` and check it with `DeployGuard`. The commands are in
  [operations.md](operations.md#writing-a-vespa-package-by-hand).

## `vespa-compaction` hands back the memory a mass delete frees (December 2026)

Nothing to do. The image has a second command beside the relay, `/app/relay/bin/vespa-compaction status|hold|release`,
which holds every process's writes while an operator lets Vespa compact. The steps, and what to try before them, are in
[operations.md](operations.md#handing-memory-back). Upgrade the relay, the sync and the monitor together before using
it: a process on an older build holds nothing.

## New defaults: larger events, wider sync batches, fewer statistics passes (December 2026)

Nothing to do if your `.env` came from `.env.example`, which already set all of these. Only a setting you leave unset
changes; set the old value to keep it.

| Setting | Was | Now |
|---|---|---|
| `MAX_EVENT_TAGS` | 2000 | 20000 |
| `MAX_CONTENT_LENGTH` | 131072 | 10485760 |
| `MAX_MESSAGE_LENGTH` | 262144 | 15728640 |
| `SYNC_INGEST_BATCH` | 1000 | 8192 |
| `SYNC_TOR_MAX_SOCKETS` | 32 | 128 |
| `STATS_INTERVAL_SECONDS` | 900 | 21600 |
| `QUARTZ_LOG_LEVEL` | quartz's `DEBUG` | `WARN` |
| `RELAY_STATE_FILE`, in `docker-compose.yml` | in memory | `/var/lib/vespa-relay/relay-state.json` |

- **Follow lists over 2,000 follows, and longer posts, are now stored**, from clients and the mirror alike. Those the
  mirror was refused before come back only on a stream that audits its past (`negentropySyncThePastSeconds`).
- **A `MAX_FRAME_BYTES` you set must now be at least 47185920**, three times the new `MAX_MESSAGE_LENGTH`, or the relay
  does not start. Raise it, unset it, or set `MAX_MESSAGE_LENGTH` too.
- **A client may hold more memory**: up to about 140 MB for one message. Lower `MAX_MESSAGE_LENGTH` on a small heap, and
  `SYNC_INGEST_BATCH` on a small sync: up to 16,384 mirrored events now wait there, where it was 4,096.
- **NIP-86 bans survive a restart under compose.** Elsewhere, set `RELAY_STATE_FILE` yourself.
- **`/stats.html` is up to six hours old**, and the parse reports are quiet unless you ask for `DEBUG`.

## Large requests no longer kill the query container, and reads no longer come back short (December 2026)

Nothing to do.

- **Large reads and writes are cut to size.** A few readers of long follow lists, or a batch of notes of megabytes,
  could fill the query container's heap and restart it. A page of large events is now read in parts, for one round
  trip more, and `search.split` counts those reads; a relay process has at most about 128 MB of them in flight.
- **A read could miss stored events without a sign** on a Vespa of several content nodes, when one held more of the
  answer than its even share: 75 of 100 ids that all sat on one of two nodes. Nothing was lost from storage. Every
  search now asks each node for the whole page. A small or unevenly spread store is likeliest to have been affected.
- **`MAX_CONTENT_LENGTH` and `MAX_EVENT_TAGS` still matter**: a single huge event is read and stored whole, and each
  process counts its own bytes in flight.

## The relay statistic counts `r` tags alone, and at most 100,000 (December 2026)

Nothing to do. `/stats.json`'s `relayDistribution` made Vespa group every tag of every stored relay list to count the
relays among them. Someone publishing 60 lists of 20,000 tags could have killed the query container on every pass.

- **Past 100,000 relays**, `total` is a floor and the section says `totalAtLeast: true`.
- **An author-sharded store takes no such limit**, so there every relay named is still grouped, without the other tags.

## Large trust events no longer fill the query container's heap (December 2026)

Nothing to do if the Vespa package with the `eventheader` summary (the entry below) is deployed; if not, deploy it first.

- **Trust cards and provider lists (kinds 30382 and 10040) are read without their bodies** when the relay projects,
  replaces or removes them. Every process reads every stored list again on a timer and after each new one, so a few
  hundred published with bodies of megabytes could have killed the container over and over.
- **A process that found the summary missing tries it again after five minutes**; before, only a restart did.
- **`MAX_CONTENT_LENGTH` and `MAX_EVENT_TAGS` still matter**, for the reason above.

## The trust drain no longer kills the query container: the Vespa package changed (December 2026)

Re-deriving subjects with tens of thousands of trust cards could fill the Vespa query container's heap. It died, came
back, and died again on the same cards, and the relay stored nothing meanwhile.

- **The cards are now read at most 2,000 a request**, so the memory a derive takes no longer grows with them.
- **The package adds a document summary**, `eventheader`: no re-feed. It is deployed as usual; where you deploy the
  package yourself, redeploy it. Until then the drain still reads in pages, with more bytes in each.
- **On the pulse** these reads count as `Visit`, where they were `Search`.

## Quartz 2.42.1: reposts of protected events are refused, three kinds become searchable (December 2026)

Nothing to do, unless `COUNT` finds events of the three kinds ([migrations.md](migrations.md)).

- **A repost (kinds 6 and 16) that embeds a protected event (NIP-70) is refused**, `invalid:`, whoever sends it. The
  mirror's refusals of those count as relay policy, and its bands still close.
- **A protected event is refused before the ban and allow lists are read**, so a banned author's, sent by a connection
  not signed in, hears `auth-required:` first.
- **A relay url with an empty host label (`wss://relay..example.com`) is refused**, where it was read as another server
  (`example.com`), in configuration, relay lists and NIP-62 requests alike.
- **Vespa no longer runs out of memory on a wide id walk.** Several at once (a NEG-OPEN over a large set) could OOM-kill
  every content node. The ids served are the same; a large walk is now several smaller queries.

## A forgotten NEG session is closed after 30 minutes (December 2026)

Nothing to do. A NIP-77 client that sends nothing on a session for 30 minutes gets NEG-ERR `closed: …` for it and has to
open it again; its connection stays. That is room for a slow client to download what a round named before it answers.

## Events with impossible values are refused, and dates are limited to 15 minutes ahead (December 2026)

Nothing to do before the boot, unless you want future-dated events.

- **`REJECT_FUTURE_SECONDS` now defaults to `900`, where it was `0` (off).** An event dated further ahead is answered
  `OK false` with `invalid: created_at is … seconds in the future (max 900)`. Set `0` for the old behaviour. The limit
  is read against the relay's own clock: one running 15 minutes slow refuses everything.
- **A kind outside 0-65535 and a negative `created_at` are always refused**, `invalid:` too.
- **The mirror meets the same rules.** A future-dated event it finds is refused, asked for again on later visits, and
  stored once its date is within the limit, if the upstream still serves it. Expect such refusals among the sync's
  rejection counts. Upgrade the sync with the relay: an older one with `SYNC_REFUSED_DIR` set remembers an event
  refused twice for its date, and then never stores it.
- **Events already stored stay.** `corpus.futureDated` on `/stats.json` counts the ones dated ahead.

## Reads no longer miss documents after a mass delete: the Vespa package changed (December 2026)

- **The first boot redeploys the application package**, with no restart of Vespa and no reindex. Under
  `AUTO_DEPLOY=false`, deploy it yourself: until then reads can miss documents for about half a second after a
  mass delete, and writes decided in that gap stay wrong.
- **What earlier runs stored wrongly is not repaired.**
- **Vespa's memory stays at its peak document count after a mass delete**, until the store grows into it again.
- **On two or more content nodes**, writes and strict reads are refused for longer around a node loss, and clients'
  pages are marked partial where they were silently short. Before adding or removing a node, read the store's
  `docs/scaling.md`: while documents move, reads can still be silently wrong.

## Clients take turns at the store, and stalled HTTP connections are closed (December 2026)

Nothing to do before the boot, unless Vespa has many more cores than the relay's machine.

- **`REPLAY_CONCURRENCY` now defaults to 8 per core the relay sees, 32 to 128, where it was 128.** On four cores that
  was as fast and far fairer. If Vespa runs on larger machines than the relay, set it: `128` is the old value.
- **Searches have a bound across the relay, `SEARCH_CONCURRENCY`**, half of `REPLAY_CONCURRENCY` unless set. `0` restores
  the old behaviour. COUNTs now wait for the same permits.
- **A freed permit goes to the next connection in turn**, not to whoever asked first.
- **`replays.running` in `/pressure` includes reads whose client has left**, until Vespa finishes them.
- **`REPLAY_LARGE_CONCURRENCY` counts two sizes apart**, over 500 rows and over 2,000, that many of each.
- **An HTTP connection that stalls is closed**, on every port: 60 s for a request or the rest of one, 60 s reading none
  of an answer, 3 minutes idle between requests. Websockets, and answers the relay is still making, are not. A proxy
  that keeps idle connections to the relay for longer than 3 minutes should be set below that.

## The Ktor websocket path is gone (December 2026)

- **Drop `NATIVE_WEBSOCKET` from your configuration.** Every websocket is served on Netty directly, as
  by default since November; set, it does nothing. If you ran with `false`, compression
  is now on (`WEBSOCKET_COMPRESSION=false` turns it off) and `MAX_FRAME_BYTES` applies.
- **A websocket handshake with no `Sec-WebSocket-Key` is answered 400.** It used to be let in.
- **`Route.nostrRelay` is removed.** An app that mounted the relay in its own Ktor server calls
  `serveRelay`, which binds a port of its own.

## An exception nothing caught is logged (December 2026)

- **The log can show `Exception in thread …` with a stack trace where it showed nothing.** The relay, the
  sync and the monitor dropped every uncaught exception that was not fatal. A line you have not
  seen before is not necessarily a new fault.

## The monitor takes every verdict again, and the mirror's roster is thin until it has (December 2026)

A throttled, half-silent or dropped relay used to be graded, folded or declared without NIP-77 on that
evidence. The rules changed, so no verdict signed under the old ones is read.

- **At the monitor's first boot every grade is retired in the background and every host is
  fingerprinted again.** A stream gated on `prime` discovers few relays until the first sweep has gone
  round; streams with `urls` of their own are untouched. Upgrade the monitor at a quiet hour.
- **Following another deployment's monitor (`verdictsFrom`), nothing changes until that one upgrades.**
- **A relay that turns every read down with a bare `error:` stays ungraded**, where it was `restricted`.

## The relay bounds what connections hold of their input, and says when an answer is partial (December 2026)

- **Unfinished messages and waiting commands share an eighth of the heap**, over every connection. Past
  it a connection holding more than 64 KiB gets a `NOTICE` starting `rate-limited:` and close code
  1013. A relay taking many large messages at once needs more heap.
- **MCP and ORE answers read while part of the index is away say so**: `complete` is false, an export
  ends with a truncation line, and a partial ORE answer is cached for seconds.
- **An MCP call to an unknown tool is a JSON-RPC error, `-32602`,** not a tool result.

## The sync claims only what the store took (December 2026)

- **A long negentropy sweep keeps its place** when a relay refuses a window or the process restarts,
  and never skips events that were still queued.
- **A stream with several `negentropySyncThePastSeconds` bands audits all of them.** The youngest used
  to be due every time and the older ones never ran, so expect audits of old ranges to appear.
- **`deleteMissing` judges fewer authors.** One whose sources name a second relay is left alone even
  while the gate holds that relay out, when it is this relay itself, and for two days after a source
  stops naming it.
- **A repair a relay did not answer is tried again**, five visits at most, instead of being dropped.
- **Sweep cursors from before state was kept per stream are dropped.** That costs at most the rest of one
  sweep.

## Discovered relays are dialled at public addresses only (December 2026)

- **A relay read out of an event that resolves to a private, loopback, link-local, CGNAT or metadata
  address is no longer dialled**, by the sync or the monitor. Urls you wrote, in a stream's `urls` or
  under `peers`, still are. If a relay you want is discovered and lives on your network, give it a
  `peers` entry in `sync.conf` (`includeSpam = "auto"` changes nothing else about it) **and** name it in
  `privateRelays` in `monitor.conf`. Without the second the monitor signs no verdict on it, and a
  stream gated on `prime` stops mirroring it once the last one expires.
- **No websocket dial follows a redirect.** An upstream written as `ws://` that answers with a redirect
  to `wss://` has to be written as `wss://`.
- **A stream filter's `#e`, `#p`, `#E` and `#P` must be 64 hex characters.** An `npub` there stops the
  boot; it used to match nothing, silently.
- **The relay's log gains `relay: publish ingest …` and `relay: mirror lane ingest …` lines, only while
  that lane is in trouble**, and `store call SLOW` lines for its own writes.

## Compose makes the state directory writable, and passes the store's settings (December 2026)

- **A `state-init` container runs before the relay, the sync and the monitor** and exits. On a fresh
  Linux checkout `./.audit` was created by Docker as root, so nothing the relay saved survived a
  restart unless you had run `chown` by hand. What root owns there now goes to uid 10001; an existing
  directory keeps its files and any other owner.
- **A store setting in `.env` now takes effect.** `VESPA_MATCH_PHASE_MAX_HITS`,
  `VESPA_FEED_CONNECTIONS` and the other store settings
  ([configuration.md](configuration.md)) used to stop at compose for some or all of the three
  processes. Check `.env` for one you set and forgot.
- **The three JVMs run with no Linux capability** and `no-new-privileges`. A volume of your own needs
  no more than uid 10001 being able to write it.
- **The relay has a healthcheck**: `docker compose up -d --wait relay` returns once it answers NIP-11.
- `SYNC_DIAGNOSE` is gone from compose. Nothing had read it.
- The images Vespa, Temurin and Alpine come from are pinned by digest; a bump is an edit to
  `docker-compose.yml` or a Dockerfile.

## Large pages no longer hold every REQ replay (December 2026)

Nothing to do before the boot.

- **At most `REPLAY_LARGE_CONCURRENCY` (8) of the relay's `REPLAY_CONCURRENCY` replays may be large**: a REQ that
  could return over 500 rows. The rest of the large ones wait for each other, so a burst of 5,000-row
  pages no longer stops small REQs, and holds less of Vespa's heap at once.
- **A client that pages with a large `limit` can see its EOSE later when many do so at once.** On a machine with
  more than four cores, raise it if `/pressure`'s `replays.waiting` stays above 0. `0` restores the old behaviour.
- **`REPLAY_QUEUE` counts large pages and the rest apart**, so up to twice as many REQs may wait.

## Work is held off a Vespa that is reloading (December 2026)

On by default. While a content node is down or replaying, or one is at 90% of its memory, the relay refuses
writes itself instead of passing them on, and the sync, the monitor and the relay's own maintenance wait. Under
half the corpus searchable, it refuses reads too. See
[configuration.md](configuration.md#while-vespa-reloads).

- **Nothing to set.** `RELAY_WRITE_GATE=false`, on all three processes, turns it off. A deployment that
  normally runs its nodes above 0.90 of memory must raise `RELAY_WRITE_GATE_MEMORY` or its writes stop.
- **Writes resume about two minutes after the last node is back** (`VESPA_RECOVERY_SETTLE_SECS`), as before.
- **It does not make a replay smaller**, and it holds nothing for the few seconds before a probe notices.
- **A write gate would not have prevented an OOM that reads or Vespa's own work caused.** The log line that
  closes the gate says what was happening when it did.

## The sync can copy the ban ledger over HTTP (December 2026)

`BLOCKED_IDS_DIR` no longer has to be one directory both processes mount. Set `BLOCKED_IDS_PORT` on the
relay and `SYNC_BLOCKED_IDS_URL` on the sync, each with a `BLOCKED_IDS_DIR` of its own; see
[configuration.md](configuration.md#when-the-relay-and-the-sync-share-no-disk).

- **Nothing changes unless you set them.** A shared directory, compose's default, works as before.
- **Upgrade the relay first.** A sync with the url set runs no reconcile until the relay answers it.
- **An existing ledger is served as it is.** Give the sync an empty directory, not a copy of the relay's:
  the sync refuses one the relay marked.

## Banning an author erases in the background, and the mirror stops downloading them (December 2026)

A NIP-86 `banpubkey` used to erase the author in one delete that held every writer until it ended,
and the sync, never told of the ban, downloaded the erased events again on each reconcile. The erase
now runs in batches in the background, and the relay leaves the erased ids in `BLOCKED_IDS_DIR` for
the sync, which counts them as held. See
[configuration.md](configuration.md#blocking-an-author).

### What to do

- **Outside compose, set `BLOCKED_IDS_DIR`** to one directory both processes can write, on both.
  Compose sets it on the shared volume. Two Kubernetes pods need one volume mounted in both, or the
  HTTP copy above.
- **Keep `RELAY_STATE_FILE` set.** Without it a restart lifts every ban on the relay, while the mirror
  still drops those authors. The relay says so at boot.

### What you will see

- **Bans already in the state file are swept once at boot**, which erases what slipped in since.
  Ids erased by an earlier version were not kept: the sync downloads those once more, drops them
  and remembers them.
- **`banpubkey` answers at once**, before the events are gone. `ban sweep: done` in the relay's log
  is the end of it.
- **The sync's health line gains `blocked N author(s), …`** while anyone is banned, and names
  `BLOCKED_IDS_DIR` while the relay has not marked the directory as its own.
- No schema change and no reindex.

## A dying content node no longer closes REQs; a returning one refuses writes for two minutes (December 2026)

The store pin moves to NosFabrica/vespa-eventstore#247. Both were measured on a two-node Vespa by
killing one content node.

**The moment a node dies** (70 ms to about 1 s, before Vespa's cluster controller marks it down),
Vespa answers with the other node's hits and a "Backend communication error". REQs in that moment
were CLOSED; they are now served what the live node holds, with the usual `partial:` notice.

**When a node comes back** after writes landed while it was out, Vespa reported full coverage for
20 to 30 seconds while counting the returned node's documents short. A COUNT, or a write's checks
(replaceable and deletion guards), could decide from that short count with nothing to say so. For
`VESPA_RECOVERY_SETTLE_SECS` (default 120, `0` turns it off) after the store sees a node return,
those reads now refuse, and REQs are served with the `partial:` notice.

### What you will see

- **After a content node outage ends, EVENTs are refused for about two more minutes** (`OK false`,
  `error:` naming a node that rejoined moments ago and `VESPA_RECOVERY_SETTLE_SECS`), as COUNT is.
  Writes were already refused while the node was out; this extends it past the return. Clients
  retry; nothing to do. On a corpus slower to activate, raise the setting.
- **New row on the degraded reads** (the pulse, `/trust.json`): `settling`, REFUSED for strict
  reads, served for REQs. `errors` rows now show "served" for a dying node's answers.
- **Trust drain and NIP-77 snapshots** refuse during the window like any strict read, and retry.
- A relay restarted after the node was already back, inside the window, is not guarded.

## The trust drain reads past the hits cap; reads it cuts are counted (December 2026)

The store pin moves to NosFabrica/vespa-eventstore#246 (#245). With `maxHits` capped (100,000 on
staging, `VESPA_UNBOUNDED_HITS` to match), the trust drain's card fetch for a dense chunk matched
more than one request may return, was refused as it must be (a partial card set derives a wrong
reputation), and was refused again every round: `trust.drain … consecutive` climbed for over a day
with ~37k subjects queued. The store now reads such a read in pages under the cap and checks that
the pages add up to the engine's count. A read with no limit that was not held to everything used
to be served the cap's worth with nothing said; where the store can page it (no search terms), it
now does.

### What you will see

- **`trust.drain` recovers**: its `consecutive` count on the `store-background` line returns to 0
  and its queued units drain, with `maxHits` unchanged. Keep the cap.
- **New store stages:** `search.complete.paged` and `search.paged`, once per read paged.
- **New rows on the degraded reads** (the pulse, `/trust.json`, the trust page's "Why reads come
  back short"): `hits-cap`, *served*, for a ranked or searching read with no limit that the cap
  still cuts; its percentage is the share of the match set served and its document count is the
  matches counted. `sized-short` is the same on an uncapped deployment. `search.cut` ticks for each.
  None is expected from the relay's own client reads, which carry a limit.
- **Cost:** a read with no limit that the store pages is asked at 10,000 hits first and then at its
  count, so one matching between 10,000 and the cap takes two queries where it took one.

## Large reads lose a query when Vespa reruns their first answer (December 2026)

The store pin moves to NosFabrica/vespa-eventstore#238. A read of more than 200 events reads
their ids first and fetches the events after. When Vespa's first, approximate answer has to be
checked with an exact rerun (a degraded answer on more than one content node, or one whose oldest
second is shared by many events, as a provider's cards are), that rerun now fetches the events
itself, and the separate fetch is skipped: one query fewer, before the first EVENT on a large REQ.
Locally, with 50 ms added per Vespa query, a 2,000-row head's first EVENT came 0.16-0.18 s after
the REQ instead of 0.23-0.29 s; whole pages were 2-9% faster. Not measured on this deployment. A
read whose answer Vespa gives exactly the first time never reruns and is unchanged.

### What you will see

- **A new store stage, `recency.fetch.rerun`,** counting reruns that fetched events. Most remove
  one id-lookup (`id in (…)`) query each; the event-summary time moves onto the rerun query.
- **Rarely, a rerun's events are read for nothing:** where a content node's first answer missed
  a crowded second, the page is still completed by its tie read and id fetch, as before. Answers
  are unchanged either way.

## Large REQs stream their events as they are read (December 2026)

The store pin moves to NosFabrica/vespa-eventstore#237. A REQ filter with a
`limit`, no search terms and the ordinary newest-first order (anonymous, or
signed in and filtered by the observer's trust) was read whole before its first
EVENT went out. A 100,000-card page was silent for its entire read: on search.brainstorm.world
its first EVENT reached a client 17–33 s after the REQ (two runs), past `amy`'s
8 s idle timeout. The store now hands such a read on as it reads it:
the first 2,000 rows by the ordinary read, the rest by the NIP-77 cursor walk.
A REQ with several such filters streams them side by side, merged newest first,
each event once. A REQ where any filter has search terms or no limit, or is an
id lookup, reads as before.

Measured on a local copy (one Vespa node, a 150,000-card provider corpus, medians
of 7 runs against 10 before), not on this deployment:

| Read | First EVENT | Whole page, before → after |
|---|---|---|
| 100,000 cards, `include:spam` | 3.6 s → 80 ms | 3,760 → 1,830 ms |
| 100,000 cards, signed in | the whole page → 90 ms | 2,125 → 1,850 ms |
| 20,000 cards, signed in | the whole page → 90 ms | 490 → 600 ms |
| 5,000 cards, signed in | the whole page → 100 ms | 215 → 270 ms |

Signed-in pages of a few thousand to a few tens of thousands are slower in
total: the walk gates every id it matches below its cursor, where the read it
replaces stops early. Their first EVENT still comes sooner. The same events go
out in the same order: 23 REQ cases were compared id for id against the
previous pin.

### What you will see

- **`VESPA_STREAM_READS=false` turns it off** (the default is on). It is the only
  switch for the walked part: `VESPA_ID_FIRST` and `VESPA_RECENCY_STRATEGY` shape
  only the first 2,000 rows.
- **An engine error in the middle of a page** now arrives after some EVENTs, not
  before any. The EVENTs already sent are always the newest of the answer, in
  order.
- **More walk traffic in the store's `walk.*` stages**, which used to be NIP-77
  snapshots alone. A large REQ's tail is that walk.
- **One `Search` port call per streamed REQ** in the store's cost panel, timed
  over the whole stream, including this relay's writing of each EVENT. It used
  to book one per filter, timed on the engine alone.
- **Queries in flight:** up to N + 4 for a REQ of N streaming filters, against
  4 to about 16 before. A REQ whose events run out between 2,000 and its limit
  pays about 9 cheap empty walk queries to reach the start of time.
- **A relevance Vespa writes as `"-Infinity"`** no longer fails the read. It was
  seen past about 19,700 hits of a signed-in page.

## Contact cards no longer hold up other publishes (November 2026)

The store pin moves to NosFabrica/vespa-eventstore#236. A kind-30382 card or a
kind-10040 provider list now commits under the store's trust lock alone. It used
to take the writer lock as well, for its whole commit, so a plain publish (a note,
a reaction, a zap) waited for any card commit in flight. That wait is shown gone
in the store's tests, in memory. How much of the ingest stall under a provider's
card bursts it accounted for has not been measured: the lock panel after this
deploy is what says.

- **The expiry sweep, the reindex and the provider refresher** do the same for
  their card work: the sweep used to hold the writer lock for each 1,000-card
  batch of expired cards.
- **Kinds 5 and 62** still take both locks.

### What you will see

- **On the operator page's Locks panel**, plain publishes should stop queueing
  behind "cell update over N card(s)", and `lock.ingest.wait` should lose that
  share during card bursts. A card commit's whole hold is now booked as
  `lock.ingest.trust.hold`, so read it together with `lock.ingest.hold`, not on
  its own. The sweep's and reindex's card batches move to `lock.sweep.trust.*`
  and `lock.reindex.trust.*`; `lock.providers.*` is gone.
- **Cards still wait for the trust drain** (a newly named service's walk, a
  repair): `lock.ingest.trust.wait`. If ingest is still slow during bursts and
  that number is high, cards are waiting on the drain, not on plain writers.
- **A new transient `error: insert failed`, expected to be rare:** the store
  refuses the second of two different events offered at once under one id, one
  a card or list and one of another kind (before, the single lock answered the
  second `duplicate:`; split, the later put would have overwritten the earlier).
  The store never checks ids. This relay checks them on client publishes and on
  untrusted sync streams, but events from a TRUSTED sync stream are stored
  unchecked, so an id there is only as good as that relay's. A refused event
  is not stored, and shows as a `store failed: error: insert failed` rejection
  counted in `lostToStore`.
- **No setting, schema or package change.**

## A store write under a degraded Vespa fails fast (November 2026)

The store pin moves to NosFabrica/vespa-eventstore#235 (with #234). A commit no
longer waits out a sick engine while it holds the store's writer lock, with every
other publish queued behind it:

- **A 5xx or a dropped connection is asked once** under the lock, not three times
  over 3 s of back-off; a 429 (Vespa's queue full) is asked again after 50, 100 and
  150 ms. Reads keep their retries.
- **A batch write names a 5 s deadline** (`?timeout=5s`) and is given up on after
  11 s plus one second per 10 MB of body, where it used to wait the handler's 30 s
  default with no client bound. What it hands back is re-put through the feed client
  with 5 s plus 2 ms per document (at most 30 s).

### What you will see

- **Under a degraded engine, more batches fail whole and sooner:** their publishes are
  answered `OK false` `error:` and the client sends them again, where they used to
  hold the lock for up to minutes and then succeed or fail. The store measured a
  second writer behind a 503'd batch waiting 59 ms instead of 3,060 ms.
- **A healthy engine sees no change.** No setting, schema or package change.

## Publishes held per connection; ephemeral events answered apart; NIP-70 enforced (November 2026)

- **A connection may have 128 publishes unanswered** (`PUBLISH_IN_FLIGHT_PER_CONNECTION`). Past
  that the relay stops reading that socket until one is answered; nothing is refused. A client
  keeping 64 or fewer in flight sees no change. A single-socket bulk import keeping more (`amy
  publish`, 2,048) is slower than before; raise the setting, or `0`, on a relay fed by one.
  `/pressure` gains `publishes` (`held`, `waited`).
- **An ephemeral event (a NIP-46 request) is answered and fanned out once verified,** no longer
  after the store write of the notes batched with it, nor refused with them during a feed block.
  The store's own admission tally on `/pulse.json` stops counting these events.
- **A protected event (NIP-70, tagged `["-"]`) is taken from its author only.** A connection not
  signed in hears `auth-required:`; one signed in as another key hears `restricted:`. NIP-11 lists 70.
  The mirror signs in as the relay's own key, so a protected event it pulls from another relay is now
  refused and recorded as a relay-policy refusal; its band still closes.

## Feed reads skip Vespa's text searchers (November 2026)

The store pin moves to NosFabrica/vespa-eventstore#233. The application package
gains a `lean` search chain, and every text-free REQ is sent through it. It skips
federation and the searchers only a text search needs, so Vespa's query container
spends about 18% less CPU per REQ, and the relay served 8-11% more REQ/s on one
4-core box (`git show 48b7dd8:docs/decisions/dependency-pins.md` has the numbers). Answers are unchanged.

### What you will see

- **The first boot redeploys the application package**, since it changed. Vespa
  applies it live: no restart, refeed or reindex.
- **Vespa's own query metrics** (`queries`, `query_latency`, `hits_per_query`
  from the query container) stop counting these reads, because the counter
  sits in the default chain. The relay's pulse page and the store's cost ledger
  count them as before. A dashboard built on Vespa's metrics sets
  `VESPA_LEAN_CHAIN=false` to keep them.
- **Under `AUTO_DEPLOY=false`**, a package without the chain answers the first
  such read 400; the store sends it again on the default chain and tries the
  chain again five minutes later. Copy the `<search>` element from the store's
  `services.xml` into your package to use it.
- **With author shards** (`VESPA_AUTHOR_SHARDS` above 1) nothing changes: the
  chain reads one cluster, so a sharded store never uses it.

## The store's #229 and #231 (November 2026)

The store pin moves to NosFabrica/vespa-eventstore main at the merge of #231,
which carries #229 and #228 before it (`git show 48b7dd8:docs/decisions/dependency-pins.md` has the
list). No schema change, and no new setting.

- **The Vespa container's access log is off unless asked for.** With
  `VESPA_ACCESS_LOG` unset or blank the store now deploys the package with the
  log disabled, as `disabled` does. `.env.example` already sets `disabled`, so
  a deployment built from it sees no change. One that left the line out and
  reads the log must set `VESPA_ACCESS_LOG=default` to keep it. The store
  accepts `default` before and after this pin, so it can be set ahead of the
  upgrade.
- **The first boot redeploys the application package** wherever the log was
  on, since the package now differs from what Vespa runs. Vespa applies it
  live: the store measured empty `configChangeActions` (no restart, refeed or
  reindex) and not one failed query across the switch, in either direction.
  Under `AUTO_DEPLOY=false` nothing is deployed and nothing changes. Every
  relay deploying to one Vespa must agree on the setting: two on different
  store pins (a staggered upgrade), or with the variable set on only one, each
  redeploy the other's package on every boot. The sync never deploys.
- **The store's feed client compresses nothing unless asked:**
  `VESPA_FEED_COMPRESSION` now defaults to `none` (it was `auto`).
  `docker-compose.yml` already set `none`, so a compose deployment sees no
  change. One with Vespa across a WAN that relied on `auto` sets `gzip`. It
  only ever reached the feed client's share of the writes: batches and a lone
  put are sent uncompressed either way.
- **The per-event dup probe reports under `exists`, not `get`,** in the store's
  port metrics (`Insert × exists`). A dashboard comparing `get` before and
  after will see it fall away; nothing was lost.
- A duplicate publish of a large replaceable (a 3,000-tag kind 3) holds the
  store's writer lock about 2 ms instead of 16.5 ms, and a kind 5 no longer
  reads its targets' whole documents. Answers are unchanged.

## Compose passes every setting the code reads (November 2026)

`docker-compose.yml` hands a container only what its service maps, and these
settings were read by the code, documented in docs/configuration.md and never
mapped, so under compose a value in `.env` did nothing. They now reach the
container. **Nothing to do, but if you set any of them in `.env`, it takes
effect on the next boot**, after however long it sat there ignored:

- relay: `MAX_LIMIT`, `DEFAULT_LIMIT`, `MAX_SUBSCRIPTIONS`, `MAX_FILTERS`,
  `MAX_SUBID_LENGTH`, `MIN_POW_DIFFICULTY`, `CREATED_AT_LOWER_LIMIT`,
  `CREATED_AT_UPPER_LIMIT`, `NEG_FRAME_SIZE_LIMIT`, `NEG_MAX_SYNC_EVENTS`,
  `NEG_MAX_SESSIONS_PER_CONNECTION`, `REQUIRE_READ_LENS`,
  `SEARCH_CONCURRENCY_PER_CONNECTION`, `SEARCH_EXPAND_REFERENCES`,
  `SEARCH_EXPAND_MAX_PER_EVENT`, `SEARCH_EXPAND_MAX_TOTAL`, `RELAY_HTTP_URL`,
  `RELAY_VERSION`;
- sync: `SYNC_NEG_PAGE_MIN`, `SYNC_NEG_PAGE_MAX`, `SYNC_STORE_SLOW_SEC`,
  `SYNC_STORE_REWARN_SEC`, `RELAY_ICON`;
- monitor: `RELAY_ICON`;
- all three: `STORE_METRICS_LOG_SECONDS`.

`DEFAULT_LIMIT=5000`, the way back to the old window in "A REQ with no limit
is served 500 events" below, now actually works under compose; before this it
left the relay at 500. Likewise `NEG_MAX_SESSIONS_PER_CONNECTION=0`, the switch
for a malformed NIP-77 frame (docs/traps.md), now refuses every NEG-OPEN.

Check a lowered limit or a switch you set long ago against what you want now:
`REQUIRE_READ_LENS=false` serves an unauthenticated read that declares no lens, and a
`MAX_LIMIT` below 500 lowers `DEFAULT_LIMIT` with it. A value out of range
stops the boot and names the variable, as it always would have off compose.

`.env.example` now documents every one of them, with the ones compose already
passed but it lacked (`REJECT_FUTURE_SECONDS`, `EXPIRATION_SWEEP_SECONDS`,
`SYNC_REFUSED_*`, `MONITOR_INGEST_URL`, `MONITOR_STATUS_INTERVAL_SECONDS`,
`MONITOR_WIRE_LOG`), and a build check fails when the code reads a setting
`.env.example` does not document or a process's own setting its service does
not pass.

## `peers` forces the lens waiver per relay (November 2026)

Nothing to do: with no `peers` block every relay is `auto`, the learned stance
as before. To read a relay with `include:spam` whatever it says, or never, name
it in `sync.conf` (docs/router.md, "peers"); a misspelt key or value, a relay
named twice, or an entry that sets nothing stops the boot.

### What you will see

- `router: peers sets includeSpam = always|never for <url>: …`, once per forced
  relay at boot.
- `waiverAlways` and `waiverNever` on the progress document, and `includeSpam`
  (`learned`, `always`, `never`) on each `prime relays` row.

## Live fan-out and stored-replay admission (November 2026)

Nothing to do before the boot.

### What you will see

- **A publish the other lane accepted at the same moment is answered
  `OK true "duplicate: already have this event"`**, and live feeds get that
  event once. Before, both publishers heard a plain `OK true` and every feed
  it matched got it twice. `/pressure` gains `racedAccepts`, how many since boot.
- **At most `REPLAY_CONCURRENCY` (128) plain REQ replays run against the store
  at once.** In a reconnect wave the rest wait their turn, so EOSE comes later
  instead of the store answering from part of the corpus; with
  `REPLAY_QUEUE` (8,192) waiting, a new REQ is `CLOSED "rate-limited: …"` with
  a 5 s retry-after. A calm relay should never reach the bound; `/pressure`'s
  `replays` says whether it does. `REPLAY_CONCURRENCY=0` restores the old
  behaviour.
- **With `NATIVE_WEBSOCKET=false`, live events are delivered by
  `vespa-relay-fanout-N` threads**, one per core, instead of the publish
  worker, so a large fan-out no longer holds up the next write. Nothing changes
  on the native transport, the default.
- **`RELAY_INGEST_VERIFY_THREADS` and `RELAY_MIRROR_INGEST_VERIFY_THREADS`**
  (default `1`, as before) let a wide batch's signature checks run on several
  threads. Worth trying only where Vespa has cores of its own.

## Simple reads are one engine query (November 2026)

The store pin moves to NosFabrica/vespa-eventstore#230, which plans the common
newest-first reads (a feed, a scroll back, a profile, a home feed) so that each
is one small Vespa query (`git show 48b7dd8:docs/decisions/dependency-pins.md` has the numbers). Nothing to do
before or after the boot: no schema change, no new setting, no reindex.

### What changes in behaviour

- On a store whose newest event is behind the clock (quiet, archived, restored),
  the store sends at most two small queries every 5 s to learn where its data
  ends and starts. A store taking live writes sends neither.
- A REQ's events and their order are unchanged: the store's probes check every
  page against a full-scan reference.

## A REQ with no limit is served 500 events (November 2026)

`DEFAULT_LIMIT` now defaults to 500, strfry's default, instead of 5,000. A
filter naming no `limit` gets the newest 500 matches; one that names a limit
still gets up to `MAX_LIMIT` (5,000, unchanged). COUNT counts every match and a
NIP-77 reconcile is bounded by `NEG_MAX_SYNC_EVENTS`, so neither moves. NIP-11 `limitation.default_limit` says 500.

The reason is catch-up cost. A client that reconnects and asks with open
filters was served 5,000 events each: in a two-hour soak, 150 subscribers
reconnecting at once were sent 750,000 events and took 35–39 s to reach EOSE,
against 0.4 s for one alone.

Nothing to do unless a client of yours pages with open filters and expects the
old window: set `DEFAULT_LIMIT=5000` to keep it.

## The store's audit fixes (November 2026)

The store pin moves to NosFabrica/vespa-eventstore#226: an audit's 22 fixes and
three measured performance changes (`git show 48b7dd8:docs/decisions/dependency-pins.md` has the list). Nothing to
do before or after the boot: no schema change, no new setting, no reindex.

### What changes in behaviour

- `SWEEP_ORPHAN_SCORES_ON_START` keeps the cards of a provider a 10040 names
  for ANY 30382 metric (`hops`, `reporters`, …), which search reads; it used to
  delete them, as only `rank` and `followers` counted. It now refuses only when
  no 10040 delegates kind 30382 at all. Expect its dry-run count to drop.
- A NIP-62 request to vanish erases the author's events from BEFORE its own
  second, as quartz's rule says; an event at that very second, stored earlier,
  now stays. New events at or before it are still refused.
- A NIP-50 search reads its first 16 words, 8 quoted phrases and 32 exclusions.
  Words carrying Vespa's query syntax (`-bar`, `created_at:>0`, `kind:1`) are
  matched as plain words; before, `-bar` matched every note.
- A NIP-86 purge, or any delete, whose filter is only search extensions
  (`include:spam`, `observer:`) deletes nothing; before, it deleted everything.
- The second copy of a refused event in one batch is answered with the first
  copy's refusal, not `duplicate:`.
- A lone publish is about 1 ms faster, and a sync stream of events already
  stored costs one engine read per batch instead of three.

## Mirrors read gated peers whole; peers answer NEG-OPEN through the lens (November 2026)

Two changes that must land in order. The router now reads every relay
anonymously first, learns `include:spam` from a gated relay's refusal, and signs
in only where a refusal asks for AUTH without naming it. The store fix behind
the relay (NosFabrica/vespa-eventstore 59d541d, with this relay's NEG-OPEN-as-
the-caller change) makes a signed-in NEG-OPEN answer through the signer's lens,
as its REQ always did.

### Do before the first boot

**Upgrade every router before any peer it mirrors takes the store fix.** An old
router signs in on the challenge and declares nothing; against a peer with the
fix, its reconcile then answers through the router key's empty lens, and the old
router reads that as a peer holding nothing: its upstream push sends the whole
corpus every pass, and a `deleteMissing` stream would delete what the peer
merely hid. A new router learns the waiver on its first anonymous read, and its
retraction audit and push hold back on any answer that shrank past belief.

### What you will see

- `router: <url> refused us naming \`include:spam\`; asking with it from here`,
  once per gated relay per process, and `waivedRelays` on the progress document.
- `router: <url> asks us to sign in (…)` where a relay wants AUTH for its own
  reasons; the router signs in there and nowhere else.
- `retractionsWithheld` and `pushesWithheld` count audits and push rounds held
  back on an answer too small to believe, each with its log line.

## Topical searches rank articles above things named after the topic (November 2026)

A search for a subject used to fill its first page with lists, sets, apps and
calendar events NAMED the word: for `lightning` and `privacy`, sets titled
"Lightning" and "Privacy" came before any article about them. A search is now
read as TOPICAL when no notable profile or app the reader trusts is named
exactly the query (vespa-eventstore #225). The perfect-match rung then stops
paying entities named the topic, and keeps paying a wiki or long-form article
titled exactly it. A search for one entity (`odell`, `amethyst`, `fiatjaf`) and
a profiles-only read rank exactly as before.

Measured against production's served pages under its own probe decisions:
+0.056 nDCG@10 on the store's 54 evaluation cases (topical +0.123), and +0.176
on 147 new queries whose page changed. The one loss over 0.1 is a person with
under 1,000 followers whose own article now outranks their profile
(vespa-eventstore `docs/embedding-experiment.md` §9).

The deciding probe is one extra engine query per ranked search, unless its
answer is cached (ten minutes, per lens and query text): one quoted phrase over
profiles and app handlers, 77 ms at p50 and 653 ms at p95 measured from outside
on production, where the search itself takes 929 ms at p50. If the probe fails,
the search ranks as before. Counts, live-feed gates and the Open Ranking route
skip it.

Nothing to do. The schema change is deploy-only (no restart, refeed or
reindex), and the relay deploys it at boot as usual. `VESPA_INTENT_PROBE=false`
ranks every search as before and skips the probe.

Two other store changes arrive in the same bump, neither visible to a client:

- **Text-free reads are sent as Vespa's JSON `select`** instead of YQL, and name
  their language. The query container's CPU per such read fell 14–20%.
  `VESPA_SELECT_QUERIES=false` sends YQL again.
- **A write Vespa refuses for want of disk or memory now fails at once.**
  Before, it retried for seconds (5 s for a burst of 100 publishes, measured),
  so a publisher waited for a block that was not their event's fault.

## The websocket compresses for clients that ask (November 2026)

The native websocket now answers a client's `permessage-deflate` offer, which
browsers and most Nostr clients make, so their sockets carry about half the
bytes they did. A client that does not offer it is served as before. The relay
holds up to 128 MiB of compression windows while sockets are being answered.

Nothing to do. `WEBSOCKET_COMPRESSION=false` turns it off; it does nothing with
`NATIVE_WEBSOCKET=false`, and the boot says so.

A message past the engine's length (3 x `MAX_MESSAGE_LENGTH` bytes, compressed
or not, judged inflated) is now answered `OK false` by id on the native
websocket and the connection carries on; only one past `MAX_FRAME_BYTES`
(16 MiB by default, new) closes it, after a NOTICE. On `NATIVE_WEBSOCKET=false`
a message past the engine's length still closes the connection (1009), as it
always did there.

## The websocket is served on Netty directly (November 2026)

`NATIVE_WEBSOCKET` is now on by default: a websocket upgrade on `/` is answered
by `NativeWebSocket.kt` on Netty instead of by Ktor's websocket plugin. Pages,
HTTP commands, NIP-86 and an upgrade on any other path are Ktor's as before.
Clients see the same relay: the same frames, limits, ping period and silence
timeout, and neither path negotiates compression. What changes is cost: live
delivery measured 3–4× faster and a third less CPU per frame at 12,000 feeds
([live-feeds.md](live-feeds.md)).

Nothing to do. `NATIVE_WEBSOCKET=false` restores the Ktor path, and the boot
stops on a value that is not a switch.

## The build needs JDK 25 (November 2026)

Building from source now needs a JDK 25 for Gradle's toolchain: every module compiles to Java 25. The image is
unchanged for an operator: its build stage brings its own JDK 25 and the runtime is still JDK 27. A local
`./gradlew` that finds no JDK 25 stops with a toolchain error; install one (Temurin 25, or `openjdk-25-jdk` on
Ubuntu 24.04) and Gradle picks it up from the usual locations.

## The search page asks the sync about your posts (November 2026)

The line under the search box that says whether the mirror has a reader's own
posts now asks the sync process, which knows, instead of counting the posts on
two relays. The relay stops reading the manifest file the sync left on the
shared volume, and `/stats.json` goes to schema 4 without its `sync` section.

### Do before the first boot

- **Set `SYNC_PUBLIC_URL` on the relay** to the address readers' browsers reach
  the sync at, e.g. `https://sync.example.com`, and route `/coverage/` there
  from your proxy (the sync serves it on `SYNC_STATUS_PORT`, 7778). Only that
  path needs to be public. Unset, the line under the search box says nothing
  about posts.
- **Drop `SYNC_MANIFEST_FILE`, `STATS_COUNTERS_INTERVAL_SECONDS`,
  `STATS_FILE`, `SYNC_STATUS_FILE` and `MONITOR_STATUS_FILE`** from your
  `.env`. They do nothing now, and each process names the ones it sees at
  boot. The old `sync-manifest.json`, `stats.json`, `sync-status.json` and
  `monitor-status.json` on the volume can be deleted.

### What changes in behaviour

- **The posts line counts relays, not posts.** "3 of 4 relays read in full"
  comes from the sync's own walk, so it no longer depends on a stranger's
  `COUNT`. A reader no stream follows is told the mirror isn't following their
  posts yet.
- **The sync's and the monitor's status pages start empty.** Their documents
  live in memory now, so for one status interval (30 s) after a boot the page
  says "not computed yet" instead of showing the previous run's.
- **So does the relay's `/stats.html`, for longer.** `/stats.json` is held in
  memory only, so after a restart it answers 503 and the page shows its waiting
  card until the first rollup lands, which takes minutes on a large corpus. With
  `STATS_INTERVAL_SECONDS=0` it now always answers 503 with `"off": true`,
  where it used to serve the last file, and the page says the statistics are
  turned off.
- **`/stats.json` has no `sync` member and one tier, `charts`.** A client that
  read `sync.mirrors.kinds` should ask the sync's `/coverage/<pubkey>` instead.
- **The sync answers `GET /coverage/<pubkey>?kind=…&relay=…`** to any origin:
  every stream that mirrors those kinds (kind 1 when none is named) of that
  author on the relays named, or is bound to them anywhere, and how far each
  has got, and the named relays nothing reads. It caches an answer for 30 s.

## Store refusals and the phrase band (November 2026)

vespa-eventstore `b21f996c1849`. The schema moves, with no reindex: new fieldsets
and rank functions over fields the corpus already has, which the relay deploys at
boot.

### What changes in behaviour

- **A content node that is down is an error, not an empty store.** A NIP-45
  `COUNT` fails instead of answering 0, and the sync keeps the roster it had
  instead of dropping to its declared relays until the next rebuild.
- **A COUNT over several filters no longer holds every match.** The same answer,
  without the heap a broad anonymous COUNT could exhaust.
- **NIP-50 ranks the query as typed above its words scattered.** Results move on
  multi-word searches.

## The monitor is its own process (November 2026)

The monitor left the sync process. It is `vespa-monitor` in the same image and
the `monitor` service in `docker-compose.yml`, under the same `sync` profile, so
`docker compose --profile sync up -d` starts it.

### Do before the first boot

- **Move the monitor's settings to the monitor.** `MONITOR_CONFIG`,
  `MONITOR_CONFIG_FILE`, `MONITOR_STATUS_PORT` and `MONITOR_STATUS_FILE` on the
  sync process stop its boot and say where they moved, and so does a
  `monitor { }` block in `sync.conf`: move its contents to `monitor.conf`. Under
  compose with `MONITOR_CONFIG_LOCAL` there is nothing to change.
- **Check the memory budget.** The monitor container takes `MONITOR_MEM_LIMIT`
  (default `6g`, not yet measured on its own). Its heap was part of the sync's
  12g before.
- **A probe's dial budget** is `connectionTimeout` in `monitor.conf` now
  (default 20 s); `sync.conf`'s no longer reaches the monitor.

### What you will see

- **A `vespa-monitor` container**, with the monitor page on 7779 as before and
  its own `boot:` and health lines. `restart sync` no longer restarts the
  monitor; `restart monitor` does, and neither touches the other.
- **The monitor's lines start `monitor:`, not `router:`.** The fold, stability
  and fitness lines, `store call SLOW` and the socket and Tor lines included;
  grep `docker compose logs monitor` for `monitor:`. `router:` is the sync's.
- **No monitor config, no monitor.** Without `MONITOR_CONFIG_LOCAL` the monitor
  prints that this deployment measures nothing and exits 0, and compose leaves
  it down. A sync whose streams discover their relays is no longer refused for
  having no monitor declared: it rosters from whatever verdicts `verdictsFrom`
  names, and the boot says whose.
- **A health line naming a starved stream.** A stream whose relays come from
  kind-30166 verdicts that the store does not hold (`router: health stream `X`
  takes its relays from kind-30166 verdicts and the store holds none…`) means
  no monitor is signing them: start the monitor service, or point
  `verdictsFrom` at the monitor that does.
- **The sync's `connectionTimeout`** is named at boot when it is not the
  default, since the monitor no longer reads it.
- **An event a probe happens to see is no longer mirrored.** It went into the
  mirror's ingest when both ran in one process; the monitor drops it now. A
  handful per relay, and the mirror's own walks fetch them.

## Score repair and quartz 2.13.0 (November 2026)

vespa-eventstore `2e4f323c4aad` and quartz 2.13.0. Nothing to deploy: the
schema does not move.

### Do after the first boot

- **Audit the scores once.** A restart could delete reputation documents: the
  boot drain re-derived the authors a dying process left marked against a
  provider pass that read no kind 10040 on the cold engine, and each came out
  empty. On search.brainstorm.world one author lacked 422 of 698 providers'
  cells, every one older than 2026-11-02 07:40 UTC, so ranked reads gated
  trusted authors out. The store now refuses that derivation; the cells lost
  before stay lost until repaired. Boot once with `VERIFY_TRUST_ON_START=check`
  and read its `trust-verify:` line, then once with `repair`, then unset it
  ([configuration.md](configuration.md)). Run the repair on this release, not
  before: the guard has to be in place, or the next restart can undo it.

### What you will see

- **A cold boot may report the trust drain refusing.** The first refusal is
  printed with its stack (`… failed and stay queued: the provider pass read no
  kind 10040, yet N of M subject(s) hold scored documents …`) and later ones
  are counted under the store's `trust.drain` background failures: the engine
  is not serving its 10040s yet, so the drain keeps the marked authors queued
  and retries every few seconds instead of re-deriving them. It clears on its
  own once the lists are served.
- **The audit is on `/trust.json`** as the `trust-verify` step while it runs.
- **The sync's relay client.** A fleet subscribed at start is dialed once
  rather than redialed on the first tick; a resolver that did not answer no
  longer parks a relay for five minutes as a dead domain; no AUTH goes out on
  a client being torn down (quartz 2.10.0 to 2.12.1).

## The store reads its own settings (October 2026)

vespa-eventstore `d75be63d9db0` and quartz 2.9.0. Nothing to deploy: the
schema does not move.

### Do before the first boot

- **Check every `VESPA_*` setting parses.** Both processes now read all of the
  store's variables strictly at boot ([configuration.md](configuration.md),
  "Ranges the boot enforces"), where the store used to read most of them
  leniently: `VESPA_VISIT_STREAM=no` was read as on (only `0` and `false`
  turned it off) and now means off, and a value no reading fits stops the
  boot, with every bad variable named in one line.
- **Check `ALLOW_PUBKEYS`, `DENY_PUBKEYS` and `RELAY_CONTACT_PUBKEY`.** Each
  entry must now be one whole `npub1…` (or `nprofile1…`), optionally behind
  `nostr:`. Trailing characters after the key, or an `nsec` pasted onto it,
  used to be read past and now stop the boot naming the setting.

### What you will see

- **`RELAY_STATE_FILE` keeps more.** The NIP-86 event allow list, roles and
  claims now survive a restart beside the bans; an `allowevent` used to be lost
  on restart. The file the old relay wrote reads as before.
- **The upstream push waits for each `OK`.** An `up`/`both` stream sends four
  events at a time and waits for the upstream's answer, where it used to send
  at a fixed 25 per second without one; one reconcile per upstream per pass,
  budgeted to one `SYNC_UP_INTERVAL_SECONDS`. `pushed N event(s) upstream`
  now counts events the upstream accepted, and the log line names what was
  left for the next pass.
- **`wss://host:443` and `ws://host:80` are `wss://host` and `ws://host`**
  everywhere, the stats rollup included, so a relay listed both ways counts
  once; a NIP-62 vanish naming the relay with its default port now covers it.
- Search expansion serves an upper-case hex `e`/`p` member of a list
  (lowercased) where it used to drop it, and a NIP-85 card whose subject is
  upper-case hex ranks nobody (it never did; it no longer leaves a stored cell).
- A NIP-50 `sort:` the store does not recognise (`sort:bogus`) is no longer held
  by the per-connection search lane; the store always served it as plain
  recall.
- The sign-in NOTICE follows the store's lens: a reader whose FIRST
  `30382:rank` provider has signed nothing here is now told so (`no kind 30382
  from <service> here yet`), even when a later provider's cards are mirrored.
- `/stats.json`'s `trust.scoredPubkeys` reads one to three lower: the store's
  own marker documents are no longer counted as scored pubkeys, so a store with
  no scores now shows zero and the stats page's empty-web-of-trust warning.
- The stats rollup's groupings show on `/pulse.json` as the `Aggregate`
  activity, and with `VESPA_QUERY_URLS` set they rotate across every query
  container instead of asking the first.

## The image runs JDK 27 (October 2026)

The runtime stage of the image moved from JDK 21 to JDK 27 (Temurin, Ubuntu 26.04); the build is unchanged.
Nothing needs doing. What changes: compact object headers are on by default, so live heap per open connection
is about 9% lower; a `JAVA_TOOL_OPTIONS` that names a flag JDK 27 removed would now stop the JVM, so check any
you set beyond compose's defaults; and the boot no longer warns about Netty loading its native libraries.

## HTTP commands have no per-address cap (October 2026)

`HTTP_RELAY_PER_CLIENT`, `HTTP_RELAY_CLIENT_HEADER` and
`HTTP_RELAY_TRUSTED_PROXIES` are gone; a deployment that sets them boots, says
at startup that they do nothing, and ignores them. `HTTP_RELAY_TOTAL` is the one bound on NIP-FE commands, and a
command past it is a `503`; nothing answers `429` any more. Raise the total if
one busy address used to be what kept it from filling.

## The relay is the only writer (October 2026)

The sync process no longer writes the store. Every write it makes (ingest's
batches, the monitor's NIP-66 records, the retraction audit's deletes) goes to
the relay over one socket signed in as the relay's key, and the relay writes it
through its mirror lane under the same policies and signature check as any
publish ([configuration.md](configuration.md), `SYNC_INGEST_URL`).

### Do before the first boot

- **Give both services the same `RELAY_NSEC`.** The sync refuses to boot
  without one, and against a relay that states another key or none in its
  NIP-11 `self`. A deployment that ran the sync anonymously must now create a
  key (any `nsec1…`; it becomes the relay's public identity, see
  `.env.example`).
- **Remove `SYNC_INGEST`.** `local` stops the boot with the reason; a leftover
  `relay` is accepted and does nothing.
- **Mind the relay's write rules.** Mirrored events now meet them as anyone's
  publish does: with `ALLOW_PUBKEYS` or `ALLOW_KINDS` set, the relay stores only
  what they allow, and its tag and size limits refuse what they refuse for any
  client.

### What you will see

- A fresh backfill runs about 20-26% slower than local writes did (200k
  production events, 3 cores), and the relay takes the CPU the sync used to.
  Steady-state mirroring is paced by the upstreams and does not notice.
- Live subscribers whose filters match receive backfilled history.
- The sync's ingest no longer yields to `SYNC_PRESSURE_URL`; the relay's mirror
  lane does. The sync's repairs still yield to it.
- The sync no longer deploys the schema. It waits, up to 10 minutes, until an
  application serves at `VESPA_URL`, which on a fresh Vespa is the relay's boot
  deploy, and logs `schema: AUTO_DEPLOY is the relay's alone` if `AUTO_DEPLOY`
  is set in its environment.
- If the relay is not answering when the sync boots, the sync starts after a
  minute and keeps reading the relay's key every 30s; when the relay answers
  with another key, or none, the sync stops with the same reason the boot
  would have given.

## The hardening release (module audit, October 2026)

### Do before the first boot

- **The image runs as uid 10001.** A bind mount over `/var/lib/vespa-relay`
  (compose's `${PARSE_AUDIT_LOCAL_DIR:-./.audit}`) must be writable by it:
  `sudo chown -R 10001:10001 ./.audit`. A state file the process cannot read
  now stops the boot and names the file and that command, rather than starting
  from nothing. On Kubernetes, `fsGroup: 10001`.
- **Vespa is pinned** (`vespaengine/vespa:8.763.13` in compose). A `docker
  compose pull` no longer moves the engine; bumping it is a deliberate change
  (see [operations.md](operations.md)).

### Settings that booted before and are now refused

Each refusal names the key and the bound, so a refused boot says what to fix.

- Relay: `MAX_MESSAGE_LENGTH` below 512; `DEFAULT_LIMIT` above `MAX_LIMIT`
  (an unset `DEFAULT_LIMIT` follows a lowered `MAX_LIMIT`); `MIN_POW_DIFFICULTY`
  above 256; a negative `CREATED_AT_*`; `STATS_INTERVAL_SECONDS` or
  `STATS_COUNTERS_INTERVAL_SECONDS` negative or above a week (0 is off); an
  unreadable ban file (`RELAY_STATE_FILE`).
- Router (`sync.conf`, `monitor.conf`): a scalar `negentropySyncThePastSeconds`
  or `refetchThePastSeconds` below 3600, 0 included (0 used to be read as an
  hour); a `refetch` tier with `every = 0`; `connectionTimeout = 0`; any
  `*Concurrency`, `maxRelaysPerList` or tier `maxAge` of 0; a source's
  `refreshSeconds` below 10 or `maxAgeSeconds` below 60; the monitor's
  `sweepSeconds` below 300 or a `fastLaneSeconds` from 1 to 29; an invalid
  `urls` or `exclude` entry (each used to be skipped with a warning; a skipped
  `exclude` dialled the relay it was meant to keep out).
- A tier's `every` is honoured as written, as it always was: a half-hourly
  negentropy band still boots.

### Behaviour an operator will see

- **Blank and unset are the same.** Compose passes `RELAY_ICON: ""` when the
  variable is unset; the NIP-11 icon is now the relay's own favicon there
  rather than an empty string, so the relay's kind 0 is republished once.
  Blank `RELAY_DESCRIPTION`, `RELAY_CONTACT` and the like are left out of
  NIP-11 instead of published as `""`.
- **Pages carry a Content-Security-Policy** (`script-src 'self'`), plus
  `X-Frame-Options: DENY`, `nosniff` and `no-referrer`. A page cannot be
  framed. A NIP-07 signer that injects an inline script rather than a
  `chrome-extension://` one would be refused; test the signers your readers use.
- **Each pulse site has its own cookie** (`pulse_session_<origin>`), so the
  relay's and the mirror's no longer sign each other out. Admins sign in once
  again after the upgrade; the old `pulse_session` cookie expires on its own.
- **The monitor stops signing `silent`** for a 429, a 5xx, an unrecognised
  failure or a relay that refused some shapes. Those are set aside unsigned,
  with a cooldown so a rate-limiting relay is not re-dialled on every fast-lane
  tick, and a standing `prime` the monitor can no longer re-measure is withdrawn.
- **`/pressure` gains `liveGate: { failed, shed }`**: cold-author live
  deliveries refused because the trust read failed or found no slot.
