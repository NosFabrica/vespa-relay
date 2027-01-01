# Relay maintenance decisions

The history behind `relay/.../maintenance/` (`StatsRollup`, `StatsActivity`, `StatsSection`, `StatsYql`,
`StatsVespa`, `RelayProfile`, `MirrorReport`, `FtsReindex`, `TrustReconcile`,
`OrphanScoreSweep`, `ExpirationSweeper`), moved out of the source so the code
reads on its own. One paragraph per decision; `git log -L` on the function
finds the commit.

## Stats

**The stats document is one pass, `charts`.** It was two: a per-minute counters
pass carried the cheap numbers beside the corpus-wide groupings, until a
`count()` turned out to walk what it matches (relay-server.md) and the last
cheap section, `sync`, moved to the sync service in schema 4. The document still
names its pass under `tiers`, which the page's footer reads, and the timestamp is
the section's: `pubkeys` moved out of `corpus` into its own `authors` section
rather than sit under one wrong for half the members.

**A daily or weekly window starts on a bucket boundary.** It started `30 × 24 h`
before now, at the pass's own time of day, so every chart opened with a bucket
holding part of a day, drawn as a dip, and "last 30 days" had 31. The window is
now the N UTC days, or Monday weeks, ending with the current one, which is the
only bucket still filling. The hour-of-day shape keeps its trailing window: over
whole days back from now, every hour is covered the same number of times.

**The store is counted a month at a time.** Proton builds an array of 16-byte
hits out of everything a grouping matches before it groups any of it
(`ResultSet::mergeWithBitOverflow`), so a bare `count()` over 190M events on a
node takes 3 GB and a distinct count takes the same. Measured 2027-01-01 on one
node with 2.6M events: 16.6 bytes a document for the count, the kinds, the spans,
the months and the distinct authors per month alike. A pass over a ~500M-event
store had added ~2.4 GiB a content node, which is that. Plainer pipelines
([#412](https://github.com/NosFabrica/vespa-relay/issues/412)) would have saved
none of it, so `StatsCensus` cuts the match set instead, and one answer a month
serves the totals, the table, the bars and each kind's sum. Months, because the
monthly series needs each one whole for its distinct authors anyway.

**One query a slice, not one for kinds and authors together.** `all(all(group(kind)
each(…)) all(group(pubkey) output(count())))` saved a fifth of the time of the two
apart (145 ms against 180, 600,000 events) and answered the number of KINDS as the
authors' count on 8.733.3, with no error.

**Two timeouts in a row end a pass's asking, and every query waits for the store.**
A pass is some two hundred queries, so an engine that accepted and never answered
would have held it for twenty minutes each. The future-dated slice is asked first:
last, it held what was signed while the months were being counted.

**The store's distinct authors stay one query, with a switch.** They do not add
up across slices, and the engine hands back a number rather than its sketch.
`STATS_ALL_TIME_AUTHORS=false` is for a store with no room for it. The signers of
scores and zap receipts are few enough to union by name, which also made them
exact: the estimate read 307 for 300.

**The per-kind table has no author count.** It had one, and at 91.5M events
proton allocated 2 GiB buffers per match thread and was OOMKilled at 46Gi and
again at 64Gi (2026-08-08). That was put down to a pubkey set per kind. Vespa
counts distinct values in a 1 KB sketch, and the same pipeline measured the same
16.6 bytes a document as a count (2027-01-01), so the sets were not the cause;
what was is not known. The column stays out because distinct authors do not add
up across the census's months.

**Zaps are no cheaper for being counts.** `group(pubkey)` over millions of
kind-9735 receipts returns a handful of LNURL services and touches every document
to find them. Sats are not published at all; the amount is in `bolt11` and
`description`, multi-character tag names `tag_index` cannot address.

**The monthly series is anchored to January 2023.** A rolling 24-month window
slid the corpus's early years off the left edge.

**The newest event is not rolled up; the page asks the relay.** It was
`corpus.newestEvent`, the maximum of the kinds histogram's spans carried forward
from the previous document, and so exactly as fresh as the charts pass — hours
old by design, under a tile whose whole job was to say how fresh the store is.
Schema 3 drops it. stats.html asks the relay over its own websocket instead (a
`limit: 1` REQ, and NIP-45 COUNTs for the last minute and hour, each
milliseconds), above an "As of" line that dates everything the rollup drew.

**Every window is bounded above at now.** `created_at` is author-signed; the
reference dashboard reported a `last_seen` of 4130944797 (the year 2100), which
opens a day bucket 74 years out and squashes every real bar. Vespa also answers
no bare aggregate: `all(output(max(created_at)))` fails with HTTP 500 and a
null-pointer message, so a kind's `lastSeen` comes from a grouping over kinds.

**Section status counts successes, not `data` emptiness.** The status was
`data.isEmpty() -> "failed"`, and every section writes its own metadata
(`asOf`, `windowDays`) before a query returns, so `failed` was unreachable and a
section whose every query errored reported `partial`.

**Per-query `queryMs` is published in the document, failures included.** It is
the only evidence of what each query costs on the corpus in front of you, which
is what `STATS_INTERVAL_SECONDS` should be set from.

**A failed month contributes nothing, not even a zero.** A zero bar for a month
that could not be read is a claim about the corpus; an absent one is a gap beside
a `partial` badge naming the month. The same holds for the totals: a sum short of
a month reads as the store. The pubkeys column is all or
nothing across slices because a point without `pubkeys` charts exactly like a
real zero. An empty authors map is likewise not zero-filled: `bucketed` drops
groups it cannot read, and zero-filling made `stats.html` print "No publishing
pubkeys in this window." beside a chart full of bars.

**Relay distribution sums per canonical url.** The `tag_index` grouping returns
one row per distinct string, and `wss://nos.lol` and `wss://nos.lol/` are two
strings for one relay; `toMap()` kept whichever came last and threw the other's
count away.

**The per-kind daily series is one nested query.** It was one aggregation per
kind, eight sequential queries for eight sparklines; `nested("kind", DAY)`
answers kind -> day -> count in a single 310ms response on Vespa 8.733.

**The kinds table names kinds from Quartz's registry, and lists every kind.**
The web UI's `kinds.js` holds about 117 renderer badges; `KindNames` holds 291
protocol kinds, and naming from the renderer table left 180 rows reading
"kind N". The table replaced `kind_stats.html`, which asked one NIP-45 COUNT
per kind it already knew to name, so an unregistered kind was invisible; a
top-N would reintroduce that blind spot.

**`SCHEMA_VERSION` is bumped only for released fields.** Before the endpoint
shipped, `retention`, `newUsers` and `kinds.shown` each left and each bumped
the number, which would have landed the first public version at 4. Version 2 is
the first post-release change: `pubkeys` to `authors.pubkeys`, `corpus.kinds`
dropped, `tookMs` to `tiers.<name>.tookMs`.

**A failed rollup marks the document stale.** A stats service failing all night
otherwise serves a page indistinguishable from a healthy one.

**A cancellation nobody asked for is a failure, not an end.** A
`CancellationException` can come out of a store call whose own request was
cancelled, and every maintenance loop rethrew it, so one ended the loop for the
life of the process; in the ban sweep the dead job also stayed in `sweeps`, which
reads as "erased", so the author's events never were. Each loop now asks whether
it is itself cancelled (`ensureActive`) and otherwise counts a failed tick, as
`repeatEvery` does.

## StatsYql

**Aggregations run under the `unranked` profile** (the store's `group` sends it,
as it sends the two ceilings below). The recency profiles' match
phase caps the match set on a large corpus, and a ranked grouping under-counted
by 10x or more (`EventYql.buildCount`). Attribute `order by` trips the same
phase, so no query here sorts.

**`grouping.defaultMaxGroups` and `defaultMaxHits` travel as -1 per query.**
Without them a pipeline with no `max()` returns ten groups and no error, which
for a kind histogram is a plausible-looking top ten. `grouping.globalMaxGroups`
cannot be sent per request (Vespa 400s it) and lives at -1 in the application
package's `search/query-profiles/default.xml`; a deployment that replaces that
profile breaks the store's own queries too.

**`distinctAuthorsBy` answers in exactly the shape of `countsBy`.** Vespa
collapses the inner list's aggregate onto the outer group, so both come back as
one leaf per value carrying one `count()`. Verified on Vespa 8.733: over the
same corpus `countsBy("kind")` reported 79 for kind 0 and `distinctAuthorsBy`
35, from byte-identical structures. No reader can tell them apart; only calling
the right function keeps events out of a column labelled users.

**`time.date` values go through `isoDay`.** Vespa 8.733 does not zero-pad:
documents nine months apart group as `"2025-1-5"` and `"2025-10-9"`. Unpadded
values mis-sort only where the digit count differs in the same position, so a
month can look fine and the next one interleaves; every bar keeps its height
and only the axis is wrong, which reads as noisy data.

**Weeks are `(created_at + 259200) / 604800`.** Grouping expressions take
arithmetic (renders as `div(add(created_at, 259200), 604800)` on 8.733), which
sidesteps the padding problem entirely. Epoch second 0 is a Thursday; the shift
is the distance back to Monday 1969-12-29. Shifting forward would give negative
bucket indices for 1970-1974.

**Group readers search for the shallowest `grouplist:`.** The `group:root:N`
wrapper's depth has changed between Vespa versions, and a reader that counts
levels breaks on an upgrade with an empty chart rather than an error.
`distinctCountOf` reads the collapsed count first and walks the nested list
only as a fallback, because an unconditional descent finds nothing on the shape
this deployment returns.

**The pipelines are ours; the query around them is the store's.** They were
kept off the store's `EventYql` because its builder was private and its
pipelines a fixed set, so every new chart would have cost a store release.
`EngineReads.group` answers that objection: it takes our pipeline as text and
compiles only the WHERE clause, from an `EventQuery` (kinds and an inclusive
`created_at` window, the only filters a chart uses; `since = now + 1` is "signed
in the future"), so the pipelines, the readers and a new chart stay here. The
hand-written WHERE strings, the HTTP POST, the unranked profile and the group
ceilings went to the store with it, which also meters the read (`Aggregate` on
`/pulse.json`) and rotates the query endpoints, where the rollup used to ask
only the first.

**Scored pubkeys are the reputation documents keyed by 64 characters.** The
store keeps its own markers among them (the keying migration's, the projection
ledger's) under keys that are not hex, so a bare `count()` read one to three
too high, and a store with no scores at all showed one: the page's "web of
trust is empty" warning keys on zero. `group(strlen(pubkey))` costs what the
count did and keeps the 64 group only.

## StatsVespa

**Degradation is judged by `coverage` at 100 with no `degraded` block, not by
`full`.** `full` is `docs == active`, an exact equality; `coverage` rounds
`docs/targetActive`. A node a hair short of its target is `full: false` at 100%
(refusing it refuses every query while the node settles); a node holding
documents not yet active anywhere is `full: true` at any percentage. The
store's `group` refuses by the same rule (`SearchCoverage.undegraded`) now. At 100% at most 0.5% of the target
went unsearched, which is the accuracy the page can claim.

**Vespa's response body goes to the log, never into the published message.**
`/stats.json` is public and a failed section carries the exception's message;
the body names content nodes, container hostnames and internal ports, all of
which rode out on the first failed aggregation. The store's own exceptions can
quote that body too, so every one is logged whole and rethrown as a
`StatsQueryFailed` naming its class, the pipeline and the scope, which are our
own and the whole diagnostic value.

**Only a `StatsQueryFailed` message is published; anything else is its class.**
Routing Vespa's body through `failed()` left three other ways out: a transport
exception (`http.send`) whose message names the engine's host and port, a
`parseToJsonElement` error that quotes the input it choked on (a proxy's error
page), and any exception from the rollup's own code. `publicReason` is the one
vocabulary for `/stats.json`'s `errors` and its stale marker, as the ORE route
has one for its 503: the message of an exception this code wrote, or the
exception's class with "detail in the relay log", where the whole text goes.

**A client-side timeout far past any answer.** The bundled query profile puts
Vespa's own deadline at its maximum with soft timeout off so a slow aggregation
finishes rather than returning a quiet half-answer; a tight timeout here would
reintroduce the truncation as a retry that keeps failing on a corpus that has
simply grown. With none at all, an engine that accepted a query and stopped
answering held that tier's loop forever, with no failure on the page and no
retry. `StatsVespa.REQUEST_TIMEOUT` (twenty minutes per query) fails that
attempt instead, and the next tick retries.

## MirrorReport

**The manifest's kind set is published so a coverage comparison can mean
something.** Counting our events for an author against their own relay's count
is a filtered mirror over an unfiltered total: measured 31,118 here of 89,485
there (35%) on a mirror missing nothing it was asked to hold. The gap was kinds
3, 4, 5, 6, 7 and 1059, two of them encrypted DMs and gift wraps the mirror
must never hold.

**A stream with no kind bound publishes `allKinds: true` and no `kinds` list.**
A union over only the streams that name kinds is a smaller set than the truth,
and a client scoping a COUNT to it under-counts the very denominator this fixes.
A present but unreadable `kinds` member contributes nothing rather than
widening the set to everything.

**Every member is read through `as? JsonPrimitive`, never `jsonPrimitive`.**
The accessor throws on an object or an array, and the manifest is another
process's file; one `"name": {}` would reach `StatsRollup`'s per-section catch
and drop the whole `sync` section, coverage included.

## RelayProfile

**The NIP-11 fields are blanked, not nulled, when the doc no longer carries
them.** Quartz reads null as "leave whatever is there" and blank as "delete
it"; a description the operator removed from the doc must not survive in the
profile the doc is the source of. Everything the writer does not own (a
`nip05`, a `lud16`) is carried forward by `updateFromPast`.

**NIP-39 `i` tags are put back exactly as found.** `MetadataEvent.updateFromPast`
drops every `i` tag and re-adds what `IdentityClaimTag.parse` returns, which is
lossy twice: a claim with no proof (`["i", "github:alice"]`) disappears, and an
identity with a second colon (`matrix:@alice:example.org`) is split on the first
and reassembled as `matrix:@alice`. Both are silent, both are signed, and both
survive every later boot because the damaged tag is what the next edit reads.
The initializer runs last, so restoring the held tags there is the whole fix.

**`created_at` is `max(now, held + 1)`.** A store enforcing replaceable
semantics refuses an edit that is not strictly newer, and a clock that has not
moved since the last write, or went backwards across a restart, is ordinary.
Silently losing the write is how a boot reports success having published
nothing.

**A failed read is retried, never taken as an empty store.** Both kinds are
replaceable and decided from what the store holds; a cold Vespa read as "nothing
stored" would replace a profile carrying a `nip05` with the two fields this
file knows about. Bounded at ten minutes, because a wrong url must not retry
for the life of the process.

**One publisher, reading the document when it publishes.** Each NIP-86 rename
once launched its own retry loop with its own snapshot of the document; the
mutex serialized them but did not order them, so two renames during a cold
engine could sign the older one last, as the newest kind 0. `RelayProfilePublisher`
runs every publish on one job behind a conflated channel and reads the current
document on each attempt, so a burst of renames costs one more publish and the
last word is the last rename. The ten-minute budget is a monotonic deadline
from the first try, as in `TrustReconcile`.

**The publisher outlives a failed request, and says when it cannot.** Only the
store call was guarded, so an exception reading the document, or any `Error`,
ended the one job, and every later rename was accepted and published nothing.
Each request's failure is now said and the next request runs; an `Error` still
ends the job, since the process may not be sound, but it is said as the
publisher stopping, and every request after it says it was not published.

## FtsReindex

**The walk repairs fed columns only, never derived ones.** `search_text_gram`
(store e3be81564d, `indexing: input search_text | ... | index`) is produced by
Vespa at index time, so deploying it left the column empty on every stored
event. The store's drift check compares the search columns and near arrays,
finds both identical, re-puts nothing, and the run reports success having fixed
nothing; whole-word search keeps working the whole time, so nobody notices.
Such a column needs a Vespa REINDEX on the config server (a POST alone leaves
the job `pending` forever; a redeploy dispatches it) or a full re-feed. See
docs/migrations.md.

**The cursor is persisted per page, through `writeDurably`.** An in-memory
cursor once threw away 12M events on a failed page. A bare `writeText`
truncated mid-kill leaves a corrupt token that fails every resume until someone
deletes it by hand. On a resumed run no denominator is printed: `total` counts
only the remainder, and total/corpus would report 3% at completion.

**A failed cursor save is said, once a minute.** The save was a `runCatching`
with no failure branch and no fsync: a full disk let an hours-long walk run
with no saved position, and the restart that started it over was the first
sign. The walk still goes on, since the next page may save, and the first
save that succeeds after a failure says so.

**`runCatching` around a page must rethrow cancellation.** A shutdown mid-page
arrived in the failure branch and printed a page failure and a retry for a page
that had not failed.

## TrustReconcile

**Zero providers is retried like a failure.** The call once "succeeded" one
second after start against a content node still loading 24M events, and the
projection stayed empty for hours. Zero is indistinguishable from cold, so it is
only accepted once the ten-minute wait budget is spent; a real failure past the
budget serves unranked results rather than holding the relay off its port.

**The budget is a deadline, not a sum of sleeps.** It once added 5s per retry
and never counted the attempts themselves, so an engine that took minutes to
fail each call kept the loop going for hours against a "ten-minute" budget.
The loop now measures a `TimeSource.Monotonic` deadline from the first attempt;
the time source is a parameter, so the test drives it.

**A failure after a walk longer than the budget starts a fresh budget.** As a
deadline from the first try, an hour-long walk that failed at minute fifty
(typically an engine restarted under it) got no retry at all, though the
engine was about to need the whole budget to come back. An attempt that ran
longer than the budget was walking, not waiting out a cold engine, so its
failure restarts the deadline from the moment it ended; an engine that times
out each call in minutes never outlasts the budget and still stops at it. The
first failure is therefore always retried.

**The first failure prints its stack, whichever attempt it is on.** A success on
attempt 1 followed by a throw on attempt 2 deserves the same diagnostic, or the
loop retries silently for ten minutes; a deterministic bug and a cold engine
look identical from one message.

**The reconcile's progress callback is wired, throttled once for the whole walk.** `reconcileTrust` always took an `onProgress` and the reconciler emits a real denominator with it, but every caller passed the argument out, so an hour-long walk printed one line at its start and one at its end. Two phases are reported as two things: screening moves `inspected` toward `total`, re-deriving holds it there and moves `rebuilt` and the card count, because a percentage in the second phase reads as a motionless 100%. The reporter is built once outside the retry loop; built inside it, every attempt restarted the 30s window and a reconcile that retried for half an hour printed nothing. Retries stay audible for the same reason: a loop that prints only its first failure cannot be told from one that stopped failing.

## OrphanScoreSweep

**The sweep log prints counts and three example ids.** Printing the full orphan
list once produced a 38,920-character log line. A deletion is not a tombstone,
so the by-kind 30382 stream re-downloads what the sweep frees unless its filter
is narrowed in the same change.

## The store gate (`StoreGate.kt`, `StoreGatePolicy.kt`)

Issue 375. In December 2026 a content node's OOM on the 1.4-billion-event deployment replayed for 21 minutes,
and restarting the relay and the sync against nodes at 0.90 of memory lost three more nodes in three minutes.

- **The store decides, the relay words it.** Coverage, node counts and memory are Vespa's, so the state machine is
  `EngineGate` in the store, which also refuses what gets past the door. The policy exists so a refusal costs no
  queue slot, and so a client hears it at once.
- **Refuse clients, pause ourselves.** A client can go elsewhere; a sync read that is refused is a visit wasted
  and dialled again. So the sync and the monitor open with `readsWait`, and ingest stops taking batches, which
  fills the queue and trips the back-off the walks already have.
- **A read floor and not "whole or nothing".** One node of six down leaves 83% of the corpus, which a REQ was
  already served with a `partial:` notice. Refusing it would turn every node loss into an outage.
- **Coverage 100 over 0 nodes is nothing.** With every content node killed, Vespa 8.763.13 answers 503 with
  `coverage: 100, full: true, nodes: 0, documents: 0`. The gate reads the node count first.
- **Two lines for memory**, so a node hovering at one does not open and close the gate on every reading. The store
  remembers it per node, so a node that died over the line is still held to the lower one when it returns.
- **Each process judges alone**, so the sync can open before the relay does. Its ingest therefore keeps what the relay
  refuses for its storage and sends it again, instead of counting the batch as failed.
- **Nothing resumes at once.** A hold leaves every periodic job overdue in three processes, and a node that has just
  come back has cold caches.

## vespa-compaction (`CompactionMain.kt`, `VespaSlots.kt`)

- **A command and not an environment switch or an admin route.** It is run a few times a year, by whoever has a shell on
  the deployment, and it has to work while the relay refuses writes or is down.
- **A JVM of its own, 256 MB.** The container's `JAVA_TOOL_OPTIONS` gives a JVM 70% of the relay's memory limit; beside
  the relay, that is the relay's OOM kill.
- **It opens the store without the projection's drainer**, which the relay already runs, and always gated, `release` too:
  opening for writing starts the store's own migrations, which must not write while Vespa compacts.
- **The deploys stay the operator's.** A deployment with its own package owns it, and what is active is all this command
  needs to read.
- **Slots come from the content nodes' state ports.** `/metrics/v2/values` does not carry them, and the state API's
  `documentmetastore` and `maintenancecontroller` are live, where the same node's metrics are up to a minute old. A node
  that cannot be read is never reported done, and one that is loading counts as such: it replays its log with every slot
  so far in use, as a finished compaction has them.
- **Progress is `highestUsedLid`, and never the job's `blocked` flag.** `usedLids` and `lidLimit` stay flat until a pass
  ends. `blocked` is set for any reason, unnamed, and the usual ones are healthy: a job's own hundred moves in flight, or
  another job of the node holding the one token. Read as "paused", it had an operator stop a compaction of seven nodes
  that was moving 13,000 to 17,000 documents a second. `status` keeps no state between runs, so it reads twice and
  measures the fall itself. The time left is
  the nearer of two ends, the highest used slot coming down to the count and the lowest free one coming up to it: with
  the free slots all low, the limit fell by 160,000 at once and the first alone would have said eight times too long.

## vespa-address-keys (`AddressKeysMain.kt`, `AddressKeyMove.kt`)

- **The relay moves the store, and the command only asks.** The move takes days on a large store. A process started by
  `docker exec` dies with the shell or the container and nothing starts it again, and a pod of its own would need its own
  memory. The relay is up anyway and is the store's writer.
- **The request is a file.** It is what a restart goes on by, and it needs neither a port nor a signature: whoever can run
  the command in the container could stop the relay too. The command and the relay each write a file of their own, so
  neither overwrites the other's.
- **The stage alone does not restart a move.** A store found at stage 1 or 2 with no request is reported, in the log and by
  `status`, and left: the disk may have been lost, or another relay may be moving it.
- **A failed run is run again by the relay**, from 30 s up to ten minutes apart. Over days a content node will restart, and
  the store's move throws then. It goes on from what is left, and its claim keeps a second process out.
- **`stop` exists because restarts no longer end the move.**
- **The full-text reindex goes first on a boot with both.** It ends, and it only ever starts at a boot, so waiting for its
  job is all that keeps the two apart.
- **`start` refuses a package that lets Vespa compact, held or not.** The move ends when a walk meets nothing, and a walk
  during a compaction can miss documents.
- **The stage is read after a read that fails with the marker.** The gauge says 0 until something has asked, and a search
  goes on with the stage it had when the marker cannot be read.
