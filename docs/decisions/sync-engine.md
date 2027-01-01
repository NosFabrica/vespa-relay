# Sync engine decisions

The history behind `sync/.../{SyncEngine,SyncBands,AskLedger,NegentropyPager,NegentropyDrops,
SweepState,RosterBuilder,RetractionAudit}.kt`, moved out of the source so the
code reads on its own. One paragraph per decision; `git log -L` on the
function finds the commit.

## SyncEngine

**A monitor-only node boots the whole plumbing.** Behind the "nothing to
mirror" return the monitor started nothing and said nothing. Three pieces
were missing and each failed silently: ingest was never started, so a probe's
first submit parked on a bounded channel nobody drained; `peers.connect()`
was never called, and `NostrClient.subscribe` guards its send behind the
`isActive` flag only `connect()` sets, so every probe REQ was recorded and
none sent and the only grade still reachable was `dead` off the raw TCP
pre-probe; and the progress document was never published, so the rows moved
in memory and reached no page.

**One boot sequence, with the mirror's steps conditional.** The fix above was
a second copy of `start` behind the early return, and the two copies were
bound to drift the next time a step was added to one. `start` now runs one
sequence; the pool and the push loops are inert with no streams, and only the
closing announcement differs.

**Every shutdown step is guarded.** `close` and the shutdown hook ran their
steps bare, so a throw from `peers.close()` or `ingest.closeIntake()` skipped
everything after it, the state files' last write included. Each step now runs
under `shutdownStep`, which logs the failure and lets the next one run.

**The progress document is published on its own loop.** It used to ride the
per-stream phase report, which is skipped for a push-only router, so a
perfectly healthy mirror with no down stream rendered as a stopped one. The
document describes the process as much as its streams.

**`wedged` is a third answer beside `ingest`.** A queue at its ceiling
because ingest is writing as fast as it can and a queue at its ceiling
because ingest has stopped look the same from the depth. Issue #167 was a
whole investigation because the line said "downloads are backpressured"
while three events landed in nine minutes. `IngestPipeline.wedged` (a worker
inside one batch pass for minutes) separates them, and `bottleneckOf` is read
once so the log line and the document cannot disagree about the same instant.

**The health line reports both queue rates.** `rate` is what came out of a
batch and `arriving` what went in. Staging showed a full queue at `0 ev/s`
with thousands still arriving, which is a store that stopped answering, and
the line could only say the rate, which reads the same as a fan-out gone
quiet.

**`stageSplit` is one `IngestStats.snapshot()` read, replacing the `dump()`
parser.** `stageMs` used to come from parsing `dump()`'s string beside a
second `snapshot()` read for `stageDetail`. Two reads of a live counter
describe two instants, so a row's `ms` could disagree with the `calls`
published next to it, and the parser lost precision through `%.2fs`: a stage
under 5 ms rounded to nothing. `snapshot()` is the structured read the parser
stood in for, so both members come off one map at one instant in exact
nanoseconds; `IngestStageReadTest` pins both. The sort is done here, not by
the store, because the order is this page's presentation choice.

**Fatal errors are counted.** Four OOMs once passed unnoticed while the
phases still read healthy. `watchForFatals` is a named function because both
boot paths need it and the monitor-only one was running without it.

**`streamGate` bounds the id-set build, never a run.** A stream's negentropy
snapshot was measured at 14.9M ids, and three concurrent streams headed for
~9 GiB, so builds are serialised. The pool is a rotation with no join, so
holding the permit for a run would hold it for the life of the process.

**Filter widths are one instance for the pool and the pager.** See
visit-pool.md (issue 185); `ClientWindowSync` takes the instance with no
default so the sharing cannot regress by a call site compiling.

**The heal row's `queued` is the live depth.** It published `enqueued`, a
lifetime counter, under the same name the ingest row uses for a depth, on
the row directly below it.

**There is no `reachability` processor.** It reported a passive NIP-66
watcher that no longer exists; the fitness pass publishes a count per
verdict and `heldOutDead` sits on the alias source's row.

**`close` orders cursors, workers, listeners, transport.** Bands and sweep
cursors flush first so a killed visit keeps its ground; the scope is
cancelled before the client closes so visits do not count their own deaths
as aborts; the complaint and page listeners come off before `peers.close()`
or they leak on the closing pool.

## SyncBands

**The audit clock is the router's, not quartz's `fullAt`.** `Band.widen`
keeps the old `fullAt` on every non-stale merge (upstream defines it as when
the last from-nothing pass finished). Read as "last verified" it froze: once a
band aged past `negentropySyncThePastSeconds` every visit's audit was due
again, and one relay took 13 full history sweeps in 40 minutes. `verifiedAt`
advances on every `reconciledThrough` record and is persisted beside the band.

**A band's audit clock is its own, keyed by the band and never by its window.**
A band's window slides with `now`, so a clock keyed by it orphaned the record
of having walked the band and read as never verified on the next visit. The
bands share one coverage over the stream's whole filter (a coverage per window
per day would grow without bound), so only an unbanded stream may fall back to
that coverage's `fullAt`: the first band audited would otherwise hand its clock
to every other band, each of which then sat out a whole period before its first
walk, the oldest for a year. With no per-band object to carry a `verifiedAt`,
the clocks get their own section in the file, or every restart re-walked the
oldest, most expensive band.

**A band reads as impossible only after three refused first windows.** quartz
raises the same `UNAVAILABLE` for a relay without NIP-77, a failed dial and a
silence mid-reconcile, and a relay without NIP-77 usually just ignores the
NEG-OPEN and goes quiet. One strike would condemn a band for a week over a
dropped socket; a first-window failure costs no window work, so three are cheap.

**`claimAudit` goes through `auditDueAt`.** The clock chain was spelled twice,
once per audit path, so the gate an audit ran on and the number the status
page certified it by were two expressions that could disagree; the panel
written to prove the schedule is obeyed would then be the thing that lied.

**Attempts are spaced independently of completion.** An audit that cannot
complete (negentropy refused, sweep interrupted) advances no clock, so
without the attempt stamp it retried on every visit at the cost of a full id
snapshot each time. A quarter of the period, floored at 15 minutes so a flaky
relay is not re-swept on the revisit floor and capped at six hours so a
weekly audit still retries within a shift.

**The re-fetch period is per stream, with no default anywhere.** Re-reading a
relay's whole history is the most expensive thing the router does on a
schedule (the content mirror is ~130 kinds against every certified relay),
and it was running on quartz's week in every deployment that had never heard
of the knob, beside reconciles covering the same ground for the difference
alone. The three env names that used to carry it are refused by name rather
than ignored, because ignoring one silently takes a deployment's schedule
away on upgrade.

**Per-stream periods are fixed at construction.** A `SyncCoverage` is built
on a stream's first band and carries its period for the process's life, so a
period registered later would be silently ignored and the symptom, a stream
re-walking on the wrong clock, is invisible for a week.

**`dropFolded` returns what changed, and replaces the set.** The fold is
re-applied from the store on the first cycle after boot, so counting the
verdict set reads as a mass deletion every boot and rewrites a multi-megabyte
file to produce the bytes it had. On the production corpus that was 5,514
urls' worth of bands charted on `/stats.json` as walked while no sync
existed for them. The set replaces rather than accumulates because a verdict
carries a TTL; accumulating kept suppressing the bands a url earned after its
verdict expired. Bands are dropped from the file, not moved onto the
canonical, because the fold's evidence is a containment measurement over one
window, enough to stop dialling a duplicate and not enough to hand its claim
to a url whose own legs would then close over ground it never walked. `keep`
exists because `urls` and `relaySource` may name one stream, so a configured
upstream the fan-out folded away was dialled and recorded under the stream
name while every band was filtered out of the file.

**Flat pre-stream keys are pruned on load.** They were held aside for the
first stream to claim them, but a claim needs a live stream to ask and the
keys still there are precisely the ones no stream asks about. On staging
four days after the format nested, 2,624 of 2,628 top-level keys were flat
(2.5MB of a 13.8MB file), none written since 90 minutes after the build
landed, and every one a subpath alias the fold had removed from the fan-out.
`SyncCoverageReport` charted them as three unnamed frozen groups.

**A corrupt band file starts fresh and reports no prune.** Exiting costs the
mirror. The prune count from a parse that stopped part-way is not a fact
about the file, and reporting it would let the boot rewrite the damaged file
before anyone looked at it.

**`flooredForPaging` is what ends a paged walk against purplepag.es.**
`fetchAllPages` cursors newest-first by `until = oldest created_at seen`.
purplepag.es holds twelve kind-10002 events stamped `created_at = 0` and
treats `until <= 0` as no `until`, answering its five hundred newest events;
none match client-side, quartz steps to `until = -1`, and it asks again, ~5.5
pages a second for the life of the process, never recording a band. quartz
now floors its own cursor (amethyst#3889, pin `a5507f9a`) and calls a relay
answering above the boundary `UNPAGEABLE`, which settles nothing and re-walks
1.49M events on the next boot; flooring the REQ makes the relay drain at real
data so the leg closes. Known hole: a config writing `since = 0` walks
unfloored; the right fix is the config loader normalising it to absent, not a
clamp here, because `drainSettlesThePast` compares the leg's floor against
the filter's.

**`drainSettlesThePast` compares floors, not equality.** `SyncCoverage.legs`
hands the older leg the filter's own `since` (null for every configured
stream) while the sweep fallback pages `outstanding()`, which materialises
that null as `PLAUSIBLE_FLOOR`. An equality test made the drain unreachable
on the whole NIP-77-less backfill path while looking correct at both call
sites. For a bounded filter `SyncCoverage.windows` re-opens the older leg
even after a drain; closing that needs `complete` to carry the floor it was
earned at, an upstream change.

**The band arithmetic is quartz's.** ~150 lines of it lived here as a fork
and missed two upstream fixes (`coveringWindow` letting a relay that needs
nothing widen the shared snapshot; `legs` not re-owing an older leg when the
floor dropped) while this file's comments described them as solved. The key
split at the first space was upstream's too (amethyst#3877).

## NegentropyPager

**A wide window is read by the relay's list before ours.** quartz reads every id
of ours in a window before its NEG-OPEN, so an audit cost what we hold whatever
the relay held: on staging (2026-12-30, #291) three audits of relays with a few
events each held their slots for 72 minutes, eight slots finished 9 audits in 74
minutes where about 10 an hour were due, and 976 of 1,658 relays had never been
audited. A reconcile against nothing names the relay's whole set, and only those
ids are looked up here. In `AuditFleetTest`'s first form (86 relays, 200k ids of
ours, a store read at staging's measured latencies) the roster took 15 s instead
of more than 90 and read 1.7M ids instead of 15.5M. On a one-node Vespa of 120k
notes a lookup of 500 ids took 65 ms and the whole window 1.4 s: an id looked up
costs about 12 read, hence `oursPerListed` = 16.

**What the relay lists short is found by quartz's own second pass.** A relay that
reconciles only its newest N lists only those, and "ours" would then be drawn from
a truncated list. quartz probes below what it reconciled and starts a second pass
there; `ListedIndex` answers that with `WalkedBack`, the part above is claimed and
the rest listed again. Letting the second pass run would compare the relay's older
part against a list that never named it.

**An id named and never answered for fails the window.** quartz ends a by-id REQ
that goes quiet, or that the relay closes, by returning what came, and its sync
succeeds unless six rounds in a row fail: a stalled batch cost up to 500 events
in a window then recorded verified. `OwedIds` keeps what was named until it is
delivered or an EOSE answers for it. By delivery, not off the wire: an event that
arrives after quartz closed the REQ reaches nobody.

**A lost download is not a failed negentropy.** One id a relay named and would not
send, in its newest window, used to end the audit as "will not open negentropy",
and in two neighbouring windows sent it to a day of paging. The window is paged and
the sweep goes on. A relay that sends nothing by id is still paged after three such
windows, for that sweep alone: each window otherwise waits minutes for nothing.
Windows our own queue stalled in are left out of that count, by counting stalls and
not by looking for one: quartz says what it lost only after the other batches are in.

**An audit's by-id REQs are sized by what the relay's events weigh.** quartz
holds each answer whole until the last of its events is taken, eight of 500 ids
an audit, and `SYNC_INGEST_QUEUE_MB` counts an event only once it is submitted.
Audits that read by the relay's list reach their downloads within seconds, all
of them at once, and the sync ran out of heap with its ingest queue near empty.
Measured with eight audits of relays of 200 to 1,000-tag lists and the writer
stalled: 36,500 events and 2.9 GB held, against 13,200 and 1.1 GB with the
answers of one audit held to 64 MB. `ByIdBatches` still asks for 500 where
events are light. Weights are kept per relay and kinds: a relay's notes, read
first, would have its contact lists asked for 500 at a time. The size is fixed
for one reconcile, which is all quartz takes. The 256 events quartz buffers for delivery are on top.

**Our own full queue strikes no relay.** A hook parked in ingest holds the
socket's reader, so a healthy relay reads as silent; that was a strike toward
"cannot reconcile" and a day of paging. The attempt is handed back as well.

**`WindowSync.page` says whether it was refused as its own fact.** It
returned an `Int`, and a refusal (a capped filter width, an auth wall, a
policy `CLOSED`) delivers zero exactly as an empty window does, so the sweep
marked the window complete and the cursor claimed ground nothing had read,
durably, through the band recorded on top of it. Returning quartz's
`PagedFetchResult` was the first attempt and wrong: `refusedOutright` is
`downloaded == 0 && ...`, and a walk over several width chunks let one chunk
that delivered mask a later one that was turned away.

**The cursor claims a window when the store has its events, not when they are
submitted.** Submitted events still in the queue at a shutdown are answered
`SHUTTING_DOWN`, and a cursor already past them made the next audit skip that
ground and record it verified. Each window has its own `IngestAcks`, and windows
are claimed in order as they are answered. The sweep does not wait between
windows: it looks at the answers it has, and waits only when it stops, once, up
to the first window the store leaves unanswered.

**An incomplete sweep keeps its cursor.** One refused window dropped it, so every
audit walked the whole leg again. Held, the next audit starts at the first window
that was not claimed. If that window is never served, the ground above it would
never be compared again, so the claim carries `begunAt` and is dropped once that
is past the staleness bound. An audit whose cursor did not move and that was
refused a window backs off like any incomplete audit (`noteIncompleteAudit`).

**`complete` is no refused and no unstored window, not an empty stack.** A sweep that
walked every window and was refused on one reached the end and said true,
so the band settled over ground no REQ had been served for and every later
audit was told there was nothing to find. The stack being empty means the
windows were visited, never that they were answered.

**The NEG-OPEN is not chunked by width; its fallback REQs are.** A reconcile
compares an id set, so splitting its filter by kinds is N reconciles and N id
snapshots where the REQ path costs N round trips. A width-refused NEG-OPEN
throws `UNAVAILABLE` and lands on the chunked page path either way. Chunking
the catch-up and not the sweep left every width-capped relay's audit refused
as before.

**`onWindow` is announced after the bisection, not before.** The first window
off the stack is the whole leg, a decade wide on a deep history; announcing
it reported a floor the sweep had not reached and then walked the cursor
upwards as each bisection narrowed it.

**The per-kind reconcile's unreconcilable hook pages.** It was `{ }`: a
(kind, second) denser than the peer's cap at the peer while thin here (a spam
burst never mirrored, the thing an audit exists to find) was neither
reconciled nor paged, and the surrounding window then completed and was
claimed with the slice unreachable on every later audit.

**`sayRefused` reads complaints from the window's own ask time.** It passed
`0`, which reads any sentence the relay has ever said and printed an
hours-old unrelated refusal as this window's cause. Awaited, because the
refusal reaches the caller before the sentence reaches the recorder.

**`PrimedIndex` hands quartz the count already taken.** quartz counts the
window it is given before deciding whether to sub-split, the same window
the pager just counted to size the checkpoint; at tens of thousands of
windows the second query was worth fifteen lines.

**The pager's window boundary is a timestamp decided by a count.** A NEG-OPEN
is all-or-nothing at both ends: our id snapshot must fit in memory, and a relay
refuses outright past its `max_sync_events`. So a window is sized from two
sources, our own `NegentropyLocalIndex.count` before the round trip and the
peer's cap from its refusal (`NegentropySyncResult.peerCap`) or, failing that,
a window quartz had to split. quartz owns everything inside one call; the pager
owns what survives a call: the cursor, the per-peer size, and the newest-first
order every push onto the stack keeps.

**Only a window left unread counts toward giving up.** The sweep stopped after
three failed negentropy windows in a row, counted whether or not the paging
fallback then read and claimed the window, so a relay that dropped every
NEG-OPEN but served REQs never finished a sweep: on staging (2026-11-18)
`scores.brainstorm.world` paged and claimed four windows and gave up with
2.5M events kept, and both it and `jskitty.com` had been incomplete for seven
to eight weeks (#324). Three unread windows in a row still stop a relay that
refuses everything, exactly as before.

**Two drops in a row page the rest of the sweep.** Opening a session the
relay will drop costs a round trip, or a full idle window, per window; the
first window failing already skips negentropy for the whole sweep
(`negentropyUsable = false`), and this is the same decision taken mid-sweep.
A reconcile that lands resets the count.

**Paging-only is remembered per relay, for a day.** Forgotten with the sweep,
every audit of a relay that drops negentropy paid two drops again before
switching, and a drop is not only a lost window: it ends the socket, and with it
every other subscription on that relay. So the switch is written to the peer in
`SweepState` (`pagingOnlySince`, published on the coverage rows), also when the
second drop was the sweep's last window, and every sweep of that relay, of any
stream, pages without opening negentropy for `pagingOnlySeconds` (a day). Per
relay rather than per cursor because the drops are the relay's socket, not an
ask's. After the day negentropy is tried again: a window that reconciles clears
the mark, two more drops renew it. Paging-only is not "negentropy cannot do
it": the sweep keeps its cursor, its bound and `negentropyUsable`, so the band
is not struck.

**A resumed sweep is never declared unusable on its first window.** A cursor
is earned by a window that was read, so a relay holding one has done
negentropy for us; a first window that drops there is paged like any
mid-sweep drop. Without this the paging bound below stopped a sweep, the
next audit's first window dropped, and the band was struck as "negentropy
cannot do it" instead of resuming.

**Paging is bounded per sweep, by events.** With the give-up no longer
stopping a relay that serves REQs, nothing bounded how much of a history one
audit re-reads over REQ, where a reconcile would have downloaded only the
diff. `pagedEventsPerSweep` stops the sweep at the first window past it; the
cursor keeps what was read and the next audit resumes below it, so a deep
history finishes over several audits rather than never.

**Why a window failed is measured, not inferred.** quartz reports any drop
of the target relay as `closed: relay disconnected`, with no close code, no
reason and no side; that was 21 of 33 failed windows in the staging sample.
`NegentropyDrops` reads quartz's typed failure (2.20.0): the socket's own end,
captured as quartz reported it so a reconnect cannot replace it, else the kind of
failure, with the relay's own words for a refusal; and counts it per cause and
per (relay, cause). Digits are folded to `#`,
so a reason carrying counts or addresses stays one cause. Our negentropy frames are uncapped (`frameSizeLimit = 0`), so
the largest frame we had sent rides beside every cause; a relay closing over
its payload limit is a candidate, not a finding, until those numbers say so.

**One socket end is counted once.** A dense second is retried per kind inside
the enclosing window's reconcile, on the same socket, so a per-kind drop also
ends the enclosing session and quartz hands both the same `RelayDisconnect`.
Counted per window, one close looked like two. The drops keep the last end
counted per relay and match by identity, not by value: quartz builds one object
per end, so a later close with the same code and reason is a new end. Both
windows still log their line; the second says it was not counted again.

## SweepState

**A window merges into the claim only when it touches it.** Blind min/max
widening broke on one path: a resumed sweep pushes the slice above the old
claim, the first window it completes up there bisects down from the new
ceiling, and merging it absorbed the un-compared gap between the old `upTo`
and the window's floor. Interrupted a second time, the next resume skipped
the gap and `finish` recorded a history audit as verified with a hole in it.
A disjoint window forfeits its progress on the next resume, which negentropy
makes cheap, and still moves the liveness stamp.

**The stream is part of the cursor's identity.** Two streams asking one
relay the same filter start at different moments and stop at different
depths; sharing the cursor let a stream inherit ground it had not compared.
The cost is at most one window walked twice.

**Pre-stream cursors are dropped, not claimed.** The flat key never said which
stream wrote it, so a shim handed each to the first stream to ask. A cursor goes
stale on its own clock whoever holds it, so the shim could only ever save the
rest of one sweep, and it is gone with the status page's unnamed groups. A file
that still holds one loses that cursor and nothing else.

**The stale-after knob keeps a default; the re-fetch period does not.** Both
read the same env var once. This one decides whether an interrupted sweep
resumes or restarts, work already scheduled and at most one sweep's worth;
the other schedules a whole history download and may not do so unasked.

## RosterBuilder

**Asks and their identity are one value.** `asks` and `wants` were two maps
with the same `url → stream → ...` shape kept in step by convention, and two
adjacent numbers on the status card were counted off different maps. The
identity is the filter's JSON because quartz's `Filter` compares by
reference: comparing asks requeued the whole roster every tick, comparing
nothing left a new ask waiting out the tailed revisit for its first catch-up,
and the old `ask !in wanting` linear scan matched nothing.

**One identity set per (url, stream), not per url.** One set per url made
every stream's business every other's: a scan pairing relay R with a new
provider for `indexers` moved the url's set, so `content`'s tail on R saw its
want list change and re-opened its subscription for a change it had no part
in.

**The roster nests by (url, stream).** With url → asks, every reader filtered
a list to find its own stream's; the tail listener did it per event, so a
relay three streams want walked all three streams' asks three times per
message delivered.

**Shared authors are read off everything a stream names, ahead of the gate.**
Read off the scan branch alone, an author-bound filter fanned to N relays by a
verdict source had an empty shared set. Read off the built roster, a provider's
second relay that the gate held out was not there to count, so the one relay
still asked could retract what the other served. Fold first, so two names of
one server are not two relays. This relay counts as one sibling under all its
names, and a url folded onto it or a pin taken out of `urls` counts with it:
dropped before the count, a provider publishing both here and at one other relay
read as that relay's alone, and its silence deleted what was published here. An
`exclude` naming this relay does not hide it, since it only repeats that we are
not dialled. A relay a source stops naming counts for two
days more (`NAMED_FOR_SECONDS`): a scan the store answered short looks the same
as an edited list. That memory is not persisted; right after a restart only
`ShrinkGuard` stands behind a short first scan. Computed for retracting streams
alone, since nothing else reads it and an outbox stream names every author.

**The gate is cached on the per-source clock.** Re-derived every roster tick
it ignored its own `refreshSeconds`: an extra indexed query a minute for a
30166 gate, a corpus walk a minute for one pointed at a curated 10002 list.

**One ask per bound author, no knob.** A `30382:rank` tag pairs one provider
with one relay, so a per-author split keeps each `(relay, provider)` band
valid forever: a new provider naming the relay is a new band beside the old
ones, never an invalidation. This is `authorsPerLeg = 1` made structural.

**A folded url's bindings move onto its survivor; its bands do not.** The
roster dropped a folded url whole, so an author-bound stream lost every author
who listed only the alias: their asks went nowhere. Each folded or waiting
entry is re-keyed onto the url standing in for it, which the gate then judges
like any other. Entry by entry, never merged by url: `RelayAliases.foldOnto`
unions every entry sharing a url, which turned two sources' asks into one
AND-ed filter and narrowed an unbound ask by another source's authors. Never
onto a url the stream excludes or this relay itself, since the survivor can
come from the monitor's set rather than the stream's. The asks are new filters
on the survivor and start their own bands; the alias's coverage stays hidden,
for the reason under `dropFolded`.

**A cancelled rebuild is not a store that could not answer.** Swallowed, it
printed the could-not-read line during every ordinary stop, a wolf cry
against the one line that matters when the store really cannot.

## RetractionAudit

**The audit does not page.** The legacy `DeleteMissingSync` paged the
cascaded kinds and any ask whose reconcile failed, because in the cycle model
that call was the ask's only visit. In the pool the catch-up has already
paged the ask, so a failed reconcile decides nothing.

**No cascade onto kind 0 and 10002.** A wholly retracted service's profile
and relay list went with its scores, on the reasoning that a key signing
nothing is kept alive by our copy alone. A provider relay serves no kind 0
or 10002 (measured over 12 (service, relay) pairs), so every copy came from
the profile streams, which re-mirrored them over a live tail right after the
cascade deleted them.

**The clock, the reconcile and the delete read one owned projection.**
Reading the full ask's filter for the clock found a key nothing stamps and
fell back to a band `fullAt` no reconcile moves, a schedule permanently in
arrears while the audits ran perfectly well. `AuditClock` distinguishes
never-compared (due) from no-owned-kind (not scheduled), because counted as
due the latter is a backlog that can never drain.

**The download half must finish before the band is verified.** The missing
ids were fetched with `fetchAll`, which returns a bare list, so an idle
timeout, a `CLOSED` or a refusal read exactly like a complete answer, and the
band recorded `reconciledThrough` over ids that never arrived. The by-id ask
now goes through `fetchAllWithHooks` (`RetractionReads.fetchIds`) and counts
only an EOSE as answered; one unanswered chunk leaves the band unverified, so
the next audit compares again. The delete half is unaffected: its licence is
the completed reconcile, not the download.

**An audit that ends short backs off.** Leaving the band unverified also left
its clock where it was, so a relay that never answered one by-id chunk in full
had the whole audit (store snapshot, reconcile, delete pass) re-run at every
attempt spacing instead of once per period, and at once after every restart,
since the attempt stamps live in memory. `AskLedger.noteIncompleteAudit`
counts the short audits in a row and doubles the spacing per one, capped at
the audit's own period; the count is persisted (`#incompleteAudits`) and ends
on the next verified record. It claims no coverage: the band stays unverified.

**The by-id hook keeps nothing.** `fetchAllWithHooks` retains every event
whose hook returns true in a result list; `fetchIds` hands each event on as it
arrives and reads only `doneReasons`, so it returns false.

**The size guard on the delete is one tenth, and it gates the band too.** A
provider that retracts a subject usually does so because the subject turned
out to be a scammer, exactly the score that must not survive, so there was no
guard at all until a lensed peer was seen answering like a mass retraction
(visit-pool.md, "An answer that shrank past belief"). The guard ran after the
band was recorded, so an answer nothing would act on still marked the whole
past reconciled: the catch-up skipped it and the page called it complete. Now
one verdict licenses both, and a withheld audit backs off like a short one.

**A walk cut short records only what meets the band.** A paged walk is
newest-first, so one the relay cut after delivering events read only from its
top down to its oldest event. Recorded as a span, quartz widened the band
across whatever lay between: after a band `[A,B]`, a cut walk of the newer leg
that reached `T > B` made the band `[A,now]`, and `(B,T)` was never fetched.
`recordCut` keeps a kind's span only when it meets the held one, and the
pager's fallback page no longer claims a window any chunk of which was cut.

**A banded audit claims coverage only through a window that reaches the
floor.** With banded negentropy and an unbanded re-fetch, the audit and the
catch-up file under the same key, and quartz's reconcile record is complete
and ORs on merge: a finished 7-day sweep closed the catch-up's older leg. A
bounded band's audit now moves its clock and records no coverage; the oldest
band records through its own newer edge, and only when no held span starts
above it.

**State no roster unit has owned for thirty days is forgotten.** Bands,
clocks, attempts, cannot-reconcile verdicts, sweep cursors and learned peer
sizes only ever grew. Each rebuild stamps what lost its owner and clears what
regained one; the stamps are in the state files, so a restart does not reset
the grace. An empty roster, or one under half the last, is a failed read and
expires nothing. quartz's coverage has no removal, so a pruned one is rebuilt
and swapped; a record racing the swap costs a re-walk, never a claim.

**The state files are written outside the lock the status page reads under.**
The status tick built the band document under the same monitor the flusher
held through the pretty-printed write, so a tick that met a flush waited out
the disk. A change counter lets both reuse one built document, and the write
takes a lock of its own.

**The state files are written compact.** They were pretty-printed for a human
reader, and on staging the indentation was 134 of a 202 MB `sync-cursors.json`
(#251), rewritten whole on every flush that had a change; the production-scale
probe's file is 65% whitespace the same way. `jq .` gives the reader the
indented form back. The read parses either, so a file an older build wrote
loads unchanged and is rewritten compact by the next flush
(`CompactStateFileTest`).

**The state files are streamed to the temp file, not built as one string.**
Encoding the document to a `String` and then to bytes held the encoder's
buffer, the string and the byte array at once on every flush with a change.
Writing the probe's 3.3 MB compact file allocated 25-39 MB that way and 5-9 MB
streamed through `writeDurably`'s `OutputStream` form, so a 68 MB band file
stops costing several hundred MB of short-lived heap every 30 s.

**The file is behind when the counter is ahead of the last write.** A dirty
flag set before the counter moved let a flush in between clear the flag and
write the cached document of the old count, so the change stayed off disk
until another came, and was lost if it was the last before `close`. The
counter now moves after the mutation, and a flush writes whenever it is ahead
of the generation the last successful write held; a failed write simply
leaves it behind.

**A state file is synced to the device, and an unreadable one is kept aside.**
The bands, the sweep cursors and the manifest were written to a temp file and
renamed without an fsync, so a crash shortly after a flush could leave an
empty or torn file. A load that failed part way kept the maps it had already
filled, said "starting fresh", and the next flush overwrote the only copy of
the damage. All three now go through `:common`'s `writeDurably` (the temp
file synced before the rename, the directory after it), and a parse failure
in `PersistedJsonState.read` quarantines the file as `<name>.corrupt-<ms>` and
empties every map, so the process starts from a clean state rather than from
half a file.

**Only a bad document is quarantined; an unreadable file stops the boot.** The
quarantine wrapped the read as well as the parse, so an `IOException` (EACCES
after the image moved to uid 10001, EIO) or an `OutOfMemoryError` moved a good
file aside and started the mirror empty, a full re-walk for a permission fix.
`read` now lets an `IOException` from reading fail the boot with the file's
path and the `chown` that fixes it, leaves the file in place, and quarantines
only on what restoring the parsed document throws short of an `Error`:
`getValue` and friends throw beyond `SerializationException`, and every one of
them is about the document's shape.

**The flusher is stopped, never interrupted.** `close()` interrupted it and
went straight to its own flush. An interrupt landing in `writeDurably`'s
directory `force` closes the channel, `:common` swallows that as a filesystem
that cannot sync a directory, the write still counted as saved, and `close`'s
flush then saw nothing owed: the rename was never made durable. The flusher
now waits on a latch `close` counts down, `close` joins it, and only then
writes what is outstanding.

**A roster rebuild reads the verdicts once.** `RosterBuilder` asked
`StoredFold.foldedAway` once per discovering stream, each a
`record.load(urls + mates)`, and then loaded the roster's own verdicts again over
every url it kept: per rebuild, one verdict read per stream plus one → 1. The
rebuild now gathers every url its streams name (the cached source scans, the
declared urls), and `StoredFold.reads()` reads them and their servers' other urls
in one go into a `RelayVerdictRecord.Held`; each stream's fold and the roster's
verdicts are built from what it holds, and a url outside it (a survivor no source
names) is read as it comes. A `Held` answer is built from the same records per
url that a `#d` read of those urls returns, so each stream folds exactly as
before; `RosterReadsTest` builds one roster both ways and compares them. One
difference under a failing store: the one read failing now fails every stream's
fold in the rebuild (each keeps its last answer, as before), where the per-stream
reads could fail one at a time.

**The sync's heap is sized by what its audits hold, not by what it uses.** Production's 12 GB container was full with a
heap that swung between 3.1 and 8.1 GB of 8.6: G1 fills the ceiling it is given before it collects, so the difference
was garbage. The 12 GB dated from one id snapshot per stream (43.7M ids, 5.3 GiB); audits now hold windows. An id costs
133 bytes in the list read from the store and 75 in the negentropy session, so an audit at the widest window
(`SYNC_NEG_PAGE_MAX`, a million) is 208 MB, and 270 with its downloads. Production's 8 or 9 at once, with the ingest queue
(512 MB), are about 3 GB. Hence 8 GB, a 5.6 GB heap, which takes 15. Nothing bounds the audits of the whole process:
`negentropyConcurrency` is a stream's own, and unset is uncapped. A bench of 20 audits of 244,000 ids, 8 at once, finished in the same time in a
512 MB heap as in 4.3 GB, for more collections (68 in 45 s, 1.3 s paused, against 39 and 0.7 s in 1 GB).

A smaller heap collects more often, so only less garbage lowers both. Nearly all of it was our own id pages: about 900
bytes an id, decoded through kotlinx. The store's `IdPageDecoder` reads them in about 180, which on that bench halved the bytes
allocated (4.3 to 2.1 GB), and took the pauses from 0.61 to 0.38 s and the CPU from 19.4 to 15.7 s. It arrives with the
store release that holds it.

Heap in use cannot show any of this, so the health block also publishes what the last collection left
(`heapAfterGcMb`), and the collections of the last minute and their pauses. `AT THE CEILING` is judged on the first: on
heap in use it was said of a healthy heap that was merely due a collection.
