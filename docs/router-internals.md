# The router, in one pass

How the mirror and the monitor work today, end to end. The config format is
[router.md](router.md), every variable is in [configuration.md](configuration.md),
and why each piece is the way it is stands in `docs/decisions/`, linked at the
end of each section. Constants are named so the code can be searched for them;
where a number is given here and in the code, the code is right.

## Two processes and one store

The **sync** (`SyncMain`, `SyncEngine`) copies events from upstream relays. The
**monitor** (`MonitorMain`, `MonitorEngine`) measures relays and signs what it
found. Neither calls the other. The monitor publishes one kind-30166 record per
url, and the sync reads those records back from the store, from the signers
`verdictsFrom` names, or from our own key when it names none. Another
deployment's monitor works as well as ours.

Neither process writes to Vespa. Both open the store read-only and send every
event through the relay (`RelayWriter`), so the relay stays the one writer. A
restart of either costs the relay nothing.

Both start with the plumbing every client process needs: a `PeerClient`, the
relay dial, the status site, the health line. A router with no pulling stream
still starts ingest, the pool and the progress document, because an `up` stream
and the status page need them. `SyncEngine.start()` is one boot sequence with
the mirror's steps conditional.

Decisions: [sync-engine.md](decisions/sync-engine.md),
[monitor-engine.md](decisions/monitor-engine.md).

## Streams

A `streams { }` block names a filter, a direction and where its relays come
from. `down` pulls events in on the visit pool. `up` pushes stored events out
through `UpstreamPush`, on its own interval, and never touches the pool; `both`
does each.

Relays are **declared** (`urls`) or **discovered** (`relaySource`). A discovery
source is a store query plus how to read a url out of what it returns: a
`select` scan over stored relay lists, or a verdict query such as
`{ "kinds": [30166], "#l": ["prime"] }`. `gatedBy` permits, `exclude` forbids.
The router attaches no meaning to the gate: it is a filter, and a discovery scan
with no gate is a boot warning, not an error.

A source can bind authors. A kind-10002 list says where one pubkey writes, so
its url is asked for that pubkey, not for everyone. Each bound author is an ask of
its own, because a `30382:rank` tag pairs one provider key with one relay.

Nothing in a stream declares a transport. Two clocks re-check ground already
covered, and the monitor's `nip77` verdict decides which applies to a relay:
`negentropySyncThePastSeconds` where the relay reconciles,
`refetchThePastSeconds` where it can only be read again.

Decisions: [router-config.md](decisions/router-config.md).

## The roster

`RosterBuilder` turns streams and verdicts into the set of (relay, stream) units
that should exist, and what each one asks. It runs on the tightest
`refreshSeconds` among the streams, never more often than once a minute, and
once a minute while it is empty. For each stream it:

1. takes the declared urls as they are. They skip discovery, the gate and the
   fold, because an operator naming a url has already decided;
2. runs each source, cached on that source's own `refreshSeconds`;
3. intersects the result with `gatedBy` and removes `exclude`;
4. folds duplicate urls: a url whose record says it is the `same-as` another is
   dropped and its author bindings move onto the survivor. Its bands do not
   move, because they are evidence about a different socket;
5. turns each remaining url and its bindings into asks.

The verdict reads of one rebuild share one snapshot, and stop at the first
failure. A rebuild that could not read the store keeps the previous roster. A
verdict source that has nothing to feed a stream is named in the log
(`VerdictSupply`).

The roster also records two facts per url that later steps read: whether a
verdict says the relay reconciles, and whether any followed signer measured it
at all. A url we sync that no signer grades is `unwatched` on the status page:
`monitor.conf` and `sync.conf` have drifted apart. Following nobody owes no
verdict, so it counts none.

Decisions: [sync-engine.md](decisions/sync-engine.md) ("The roster nests by
(url, stream)" onwards), [aliases.md](decisions/aliases.md).

## Bands: what has been asked

`SyncBands` (`SYNC_STATE_FILE`) records, per stream, filter and relay, the
`created_at` span already walked, kept per kind. A later visit asks only outside
it. The arithmetic is quartz's `SyncCoverage`, and band bugs are fixed there.

A band is a claim about asking, not about holding. It moves only when it is safe
to:

- A walk records its span once the store has answered for every event it read
  (`IngestAcks`). A walk the store answered short records the ground above its
  newest unconfirmed event and nothing below.
- An empty page records nothing. The exception is a drained walk of a closed
  window, one with an `until`: that relay has said all it will about the window,
  so the window is recorded for every kind asked (`withDrainedWindow`).
- A walk cut short records only what joins the band already there.
- A completed reconcile records `reconciledThrough`, and moves the audit clock.

`SweepState` is the negentropy pager's own cursor, so a long sweep resumes where
it stopped. It moves only over windows whose events the store has answered for. Both files are written compact, streamed to a temporary file, synced
to the device and renamed. A document that does not parse is set aside and the
sync starts fresh; a file that cannot be read stops the boot.

Decisions: [sync-engine.md](decisions/sync-engine.md),
[visit-pool.md](decisions/visit-pool.md).

## The visit pool

`VisitPool` walks every relay the same way, declared or discovered. The unit of
work is a (relay, stream) pair in a rotating queue. The worker count is the sum
of the streams' dial widths, `PoolLimits` bounds each stream, and `RelaySockets`
counts sockets across all of them. The pool owns the queue, the permits and the
order of a visit; `CatchUp` walks what an ask owes, `StallPager` pauses a walk our
own full ingest queue silenced, `AuditRunner` runs the audit slot, `VisitIntake`
counts and submits what either reads, and `RosterFeed` keeps the roster current.

A visit runs in this order.

1. **Ingest has room.** With the ingest queue full the visit is not dialled. It
   goes back for a retry within seconds and counts under `visitsHeldByIngest`.
2. **Permit, then socket.**
3. **Catch up, ask by ask**, from the one the last visit stopped at. The legs are
   what the band leaves open: the present above it and, where the past is not
   settled, the ground below. Each leg pages a plain REQ down to its floor, and
   `FilterWidths` splits an ask into the kinds per filter the relay accepts.
4. **Audit, if due.** See below.
5. **Heal.** Queued pushes for this relay go out (`Healer`).
6. **Leave a tail.** One live subscription per stream.

One unclean ask ends the visit. `VisitAborts` partitions the reason,
`RelayComplaints` keeps the sentence the relay said, and the pair returns to the
queue. There are three exceptions:

- **We stalled, not the relay.** A full ingest queue stops us reading, and the
  socket looks silent. The walk waits for the queue and resumes
  (`walksPausedByIngest`). Read `abortedBackpressured` and `abortedUnstored`
  before blaming a relay for anything.
- **The relay refuses the width.** The learned cap narrows the ask and the leg
  runs again, a bounded number of times.
- **The relay refuses the read without a lens.** `LensWaivers` learns
  `include:spam` from a refusal that names it, and signs in only for a refusal
  that does not. The waiver is added on the wire and never to the ask, or every
  band would re-key.

An ask refused twice as policy (`StandingRefusal`) is skipped as unreadable for
a day and counted under `cannotRun`, so its unit stops owing it.

An idle window bounds one ask, and a visit is a sequence of them.
`LEG_QUIET_GIVE_UP_MS` ends a visit whose relay has delivered nothing for a run
of asks. A relay that keeps answering off the ask never goes idle: `StuckWalk`
ends a walk that ignores its filter or never sends EOSE, and `StuckReconcile`
a NIP-77 session that never settles.

Over Tor a unit takes a slot (`TorSlots`) before it dials, and goes back to the
queue without one. A tail keeps its relay's slot; a quarter of the slots are never
given to a tail, or the first relays to tail would hold every socket. Past that share a relay that
delivers more takes the place of the quietest tail over Tor, and a push waiting for
a slot is given the next one to come free.

A unit that ends with a tail comes round again after half an hour, and one
without after five minutes. Both waits shrink, down to a floor of a minute, for
a relay that has been delivering: its yield is a decaying count of arrivals.

Decisions: [visit-pool.md](decisions/visit-pool.md),
[sync-support.md](decisions/sync-support.md).

## Tails

`TailBook` holds the live subscriptions. A tail asks from `OVERLAP_SECONDS`
before its visit began, so the seam with the catch-up loses nothing, and is re-opened when
the unit's asks or its kind cap change. An ask that ends in the past, or that the
relay refuses as policy, gets none. The roster is consulted per event, so a relay
cannot push in more than it was asked for.

- The stored `since` follows what the tail delivers. A reconnect then asks from
  the last delivery and not from the open.
- A tail whose socket ends is dialled by `TailRedial` ahead of the client's own
  back-off, a few times per outage, and its relay is visited when it returns: one
  page of the tail's REQ may not hold what the outage did.
- A tail silent for `SILENCE_CLOSE_MS` is closed and its unit revisited. The
  visit pages over the silence in case the subscription had died.
- When live permits run out, a unit with more yield takes the permit of the same
  stream's weakest tail. It must win, not tie, and the evicted unit does not evict
  in turn.

## The audit

Paging forward cannot see an event that arrived late with an old date, or one
that was deleted. The audit covers the past instead. A visit runs one when a
band's clock is due and the relay's verdict does not rule NIP-77 out: one band per
visit, the one attempted longest ago first.

`NegentropyPager` splits the range into windows sized by event count, not by
time, and learns the size each relay accepts. A window that fails is bisected,
then read over plain REQs. A relay that keeps dropping sessions is paged without
trying negentropy for a day, a sweep pages a bounded number of events, and the
cursor keeps the rest for the next one. A relay that refuses its first window on
three separate attempts is recorded as unable to reconcile for a week.
`NegentropyDrops` records who ended each socket.

A wide window is first read by the relay's own list (`ListedWindow.kt`): its ids,
then the ones of them we hold, then a reconcile against those, so a small relay's
audit costs what the relay holds and not what we do. A list too long, or one that
does not come, leaves the window to be cut by our own count. Every id a relay
names is owed (`OwedIds`): one it neither sends nor answers for is asked for once
more, fifty ids to a REQ, and then the window is paged. That is not negentropy
failing: it strikes nothing, and only a relay that sends nothing by id for three
windows running is paged for the rest of that sweep. A sweep gives its slot up after 15
minutes when another audit waits, and one our own full ingest queue silenced is
not struck; both resume at the next visit. The audit's log line says how many
windows it read, how many by list, and how much of its time went to our own reads.

A stream with `deleteMissing` runs `RetractionAudit` instead: ids we hold in its
owned kinds and the relay no longer serves are deleted. It downloads the missing
half first. An author its sources name at more than one relay is never judged,
gated out or not, and an answer too small to believe (`ShrinkGuard`) deletes
nothing and verifies nothing. `deleteMissing = "dryRun"` reports what would go and deletes
nothing.

Decisions: [sync-engine.md](decisions/sync-engine.md) (audit clocks, the pager,
retraction).

## Ingest

Everything a visit or a tail reads goes through one `IngestPipeline`: drop
duplicates and versions older than one already held, verify, write in batches.
In the sync, "write" means publish to the relay over `RelayWriter`. The relay
runs the same class over the store itself for what its own clients publish.

The queue is bounded, and that bound is the backpressure on every download. The
health line reports the rate in and the rate out, and calls it `wedged` when
batches are held and none comes back.

An event the relay refuses for good is remembered by id (`refused/`) so it is
not downloaded again. A stream may ask for healing: when an upstream still serves
a version we have a newer one of, or an event we hold the retraction for, that
goes back to the relay it came from.

Decisions: [ingest.md](decisions/ingest.md).

## The monitor's clock

`AliasMonitor` runs one scheduler coroutine. Every pass edits the same record per
url, and `RecordEdits.edit` is a read-modify-write, so an overlap throws.

- **The sweep** goes over the whole candidate set on `sweepSeconds`: the fold,
  then the stability gate, then fitness. It reads our own records in one walk and
  hands them to all three.
- **The fast lane** looks at urls that appeared since the last look and runs the
  gate and the grade on them, so a new relay does not wait for a sweep. It skips a
  url graded within the last sweep period.
- **The replay** retries verdict writes that failed.
- **The redial** dials again, minutes after a run, the urls our own side failed on: those
  a guard refused or withheld, and once each the relays that answered last time and went
  quiet. The wait doubles until the next sweep.

Fitness judges and writes its run in slices of about a thousand dials, so a restart or an
outage costs the slices it touched. A relay the stability gate just waited out for nothing
is not dialled again by fitness, which looks at it itself once in four sweeps.

`CandidateSet` is what `monitor.conf`'s `sources` name, plus every url we already
hold a record about, less those held out as `dead`. Only our key and monitors the
config names can hold a url out. A derivation that comes back under half its last
size is called out in the log. `sources = []` measures nothing, on purpose; a
config with no `sources` at all stops the boot.

## The three passes

**The fold** (`AliasFolding`) asks which urls are one server. Urls on one host
are asked for the same window, and compared by the ids they return. A set
compared against its own second answer must agree with itself first, or the server
is not stable enough to say anything. Where a host serves nothing, a shared
NIP-11 name is weaker evidence and the record says so. The loser's record carries
`same-as`. Until the fold decides, a server's undecided urls wait behind one
stand-in (`RelayAliases.heldForFold`), so it is graded and rostered once.

**The stability gate** (`RelayConsistency`) walks one closed window twice. A
relay that answers one question with two sets cannot be mirrored, since no
absence there means anything.

**Fitness** (`FitnessPass`) grades what is left, asking what the mirror asks:

1. is there a server, and what does its NIP-11 document claim;
2. does it answer a bounded read, and with only what was asked for;
3. does a second page move below the first;
4. does it open a NIP-77 session.

The grade is one NIP-32 label on the record:

| Grade | Meaning |
| --- | --- |
| `prime` | serves what it was asked, pages, and can be mirrored: the only grade that admits |
| `dead` | proved unreachable |
| `silent` | connects and never answers a read |
| `alias` | the fold calls it another url's server |
| `inconsistent` | the stability gate refused it |
| `unpageable` | ignores `until`, so a paged walk cannot end |
| `noncompliant` | sent events the filter did not ask for |
| `auth-refused` | requires NIP-42 and turned our key down |
| `restricted` | answers only shaped queries the monitor cannot generally send |

`pageable`, `compliant` and `nip77` stand beside the label as facts of their own.

A negative record is a signed public statement about someone else's server.
`Unreachability.proves()` stays quiet on a failure it does not recognise, so an
unknown one is retried and not published. The batch has guards of its own
(`FitnessBatch`): when too much of it fails in one way at once, the fault is
likely ours, and the claims that rest on it are withheld.

Every dial runs under `AliasProbe.deadlineMs` and holds its permit only while it
dials. No pass joins on its slowest url: writes, name lookups, the NIP-11 fetch
and standing reads each have a clock.

Decisions: [aliases.md](decisions/aliases.md), [fitness.md](decisions/fitness.md),
[monitor-engine.md](decisions/monitor-engine.md).

## The record

One kind-30166 event per url, replaceable, carrying the passes' answers in
separate tags. Every verdict tag carries its evidence, when it was measured, and
the epoch of the rule that produced it.

- **It expires on its own stamp** (`DEFAULT_TTL_SECONDS`), not on the event's
  `created_at`: another pass editing the record would otherwise refresh a verdict
  it did not take.
- **It expires with its rule.** `FOLD_EPOCH`, `CONSISTENCY_EPOCH` and
  `FITNESS_EPOCH` are bumped in the commit that changes the rule.
  `FitnessRetirement` retires labels from an older epoch in the background after
  boot.
- **Another monitor's record is evidence, never ours to edit.**

## Transport

`PeerClient` is one websocket client per process, with a wide dispatcher, a
bounded DNS cache and NIP-42 behind `AuthGate`, which answers only relays we
decided to sign in to. A url an operator wrote (for the
monitor, in `privateRelays`) is dialled wherever it resolves; a
discovered one reaches public addresses only, and no websocket dial follows a
redirect. `.onion` urls go through Tor (`SYNC_TOR_SOCKS`) on a small
socket budget and long timeouts of their own, and `DialGate` keeps the two
transports apart, so a slow circuit never holds a clearnet permit.

Decisions: [peers.md](decisions/peers.md).

## Reading its state

The progress document (`SyncProgress`, on `/stats.json`) uses three separate
words. *Returned* is a leg that came back. *Settled* is an ask with nothing left
below its span. *Evidence* is the span in which the relay produced events.

Each unit's job is `live`, `catching-up`, `re-fetching` or `negentropy`. The
`visits`, `ingest`, `heal` and `upstreamPush` rows are the mirror's; the source,
fold, consistency and fitness rows are the monitor's. A job that is not running
publishes no row, because a row of zeroes would claim it exists.

A list a stranger can grow is capped on the page and in the document. A list our
own config bounds is published whole.

What each instrument answers: [instrumentation.md](instrumentation.md). What the
pages show: [operator-pages.md](operator-pages.md). Decisions:
[progress-document.md](decisions/progress-document.md),
[sync-status.md](decisions/sync-status.md).
