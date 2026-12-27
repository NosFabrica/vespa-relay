# Monitor engine decisions

The history behind `monitor/.../MonitorEngine.kt`, `CandidateSet.kt`,
`RelayDocument.kt` and `MonitorStatus.kt`, and the small `:common` and
`:web` files that serve every plane, moved out of the source so the code
reads on its own. One paragraph per decision; `git log -L` on the function
finds the commit.

## Monitor

**`CandidateSet`, not `StreamWorld`.** The name dates from when the monitor
ran inside the sync and derived its urls from the streams' discovery. It has
no streams now: the class is the set of urls the passes measure, read off
monitor.conf's own sources and our records, and to the scheduler it is the
`AliasMonitor.CandidateSource`.

**The monitor is its own class with its own `Processors`.** It was 278 lines
inside `SyncEngine`, and one class started two planes that ask different
questions on different clocks in different units. Both planes' rows landed in
one document and the page split them back apart by name (`splitProcessors`
in the JS). What the monitor still takes from the mirror is
`sockets`, `pinnedUrls` and a sink for a probe-seen event; cut those and it is a
separate process.

**The corpus is declared, never inherited from the streams.** Every discovery
stream used to be a monitor source by existing, so adding a `relaySource` to a
stream silently widened the set of servers this deployment signs public
kind-30166 claims about. The rule the router already held for negative verdicts
— `Unreachability.proves()` stays quiet on a failure it cannot attribute, because
being wrong costs a false statement about somebody else's server — applies to
the corpus itself. The monitor names the relay lists it scans, in its own terms.
Writing the set down is also what showed that two of the shipped example's three
discovery streams source from a verdict query, so inheriting them had been
feeding the monitor its own output.

**The declaration is `sources`, not the block.** The first cut of the refusal
tested `config.monitor != null`, which a block holding only `fastLaneSeconds = 60`
satisfies — so a config that tuned a clock and never said what to measure walked
straight through the guard written for exactly that, ran every monitor row at
`off`, and signed nothing. `sources` is now nullable in the model so absent and
`[]` cannot be confused: absent never answered and is refused, `[]` answered
"nothing" and boots.

**The boot refuses the ambiguous config rather than picking a reading.** A
deployment with discovery streams and no monitor declaration used to measure all
of their sources and now measures nothing, and both are legitimate deployments.
The refusal names the streams and where the declaration goes, per the rule that
a configured component must never be silently inert; `sources = []` is how an
operator says "measure nothing" as a declaration rather than an omission. It
sits at boot (`MonitorConfigLoader.refuseUndeclaredSources`) rather than in
`parse`, because a config with no monitor is well formed — it is the process
that would run doing nothing.

**Two files, and neither names anything in the other.** The monitor's config is
`monitor.conf` (`MONITOR_CONFIG_FILE`), read into the same `RouterConfig`. A
`monitor { }` block in the sync config still works and declaring both is
refused, because two declarations cannot both be the truth and picking one
silently is the failure this whole rule exists for. The first cut of the split
kept an `inheritStreams` key naming streams from the other file, which was the
one thing still coupling them: a cross-file name reference is the same coupling
with more steps, and it made the parse-time check need both documents. Where a
stream scans a list the monitor should measure too, the `select` block goes in
both files, or an `include` they share — the source list, not a pointer to one.
`monitor.conf` is the block's contents with no wrapper, and a pasted-in wrapper
is refused: read past, it parses to a monitor with no sources.

**The plane knows no mirror type.** `MonitorEngine` took the whole
`RouterConfig` and read four things out of it, and `StreamWorld` took
`List<SyncStream>` for two unrelated jobs: deriving candidates, and attributing
an event a probe dial happened to see. With the derivation declared, the
attribution is the only stream reader left, and it belongs to the mirror — it
has to agree with the mirror's own ingest — so it is a sink `SyncEngine` closes
over. `SyncStream`, `RouterConfig` and `IngestPipeline` are gone from `:monitor`
entirely; what crosses the seam is the `monitor { }` block, labelled
derivations, a timeout and that sink.

**The monitor writes over a socket of its own.** It shared the mirror's `RelayWriter` only
because `SyncEngine` took one writer for everything it wrote. The relay chooses the mirror lane
per connection, by the key it signed in with, so a second socket signed in as `RELAY_NSEC` is
treated the same; the verdicts still queue in the relay's one mirror-lane ingest. With its own
connection the plane needs nothing of the mirror's to write, which is one wire fewer to cut when
it runs as its own process. An event a probe happens to see still goes through the mirror's
ingest, and so its writer, because the mirror decides who wanted it.

**The roster folds from our records, not from a running monitor.** `RosterBuilder` took
`monitor::foldedAway`, the one place the mirror called into the plane. The decision was already in
the store; what the live engine added was its world, the urls it knows, from which a server's
stand-in is elected and which must match the url fitness grades. `StoredFold` rebuilds that world
from our own records less our `dead` set, which is the monitor's world short of the urls it found
this round and has not recorded yet: such a url cannot stand in until its first record, one fast
lane later. A read the store refuses leaves each url's last answer standing, where the engine fell
back to its in-memory fold, because answering nothing would un-hide every folded url for a round.

**The mirror follows signers it names, not the monitor beside it.** The roster read 30166
records by `RELAY_NSEC`'s key and took the extra `dead` signers from `monitor.conf`, so a mirror
had to know where the monitor ran and how it was configured. `verdictsFrom` names the signers
instead, defaulting to our own key, and their `dead` verdicts are the ones that count; with it,
the only thing between the two planes is the events. With several signers the newest record
speaks for a url whole, because merging tag by tag lets one monitor's fold sit beside another's
`distinct` on the same url.

**The monitor is its own process.** With the writer, the fold and the verdict signers already
apart, what still tied the two planes was that `SyncEngine` built and started a `MonitorEngine`.
`MonitorMain` now runs it over a read-only store, its own `PeerClient` and `RelayWriter`, and the
relay's NIP-11 key check, and `:sync` no longer depends on `:monitor`. A process module cannot
depend on another (`ModuleBoundariesTest`), so the fold's read side moved to `:peers` (`fold/`)
in the same change, with the relay dial and key check (`IngestTarget`) and the boot guards both
processes use. The probe-event sink went with the split: it handed what a probe happened to see
to the mirror's ingest, and with no mirror beside it the monitor drops those events, a handful
per relay that the mirror's own walks fetch. A monitor setting or a `monitor { }` block aimed at
the sync stops its boot, as `SYNC_CONFIG*` stops the relay's, because a setting on the wrong
process configures nothing. With no `monitor.conf` at all the monitor says so and exits 0:
measuring nothing is a deployment, and a supervisor should leave it down rather than restart it.
Its sockets are its own, so a relay the mirror holds live is dialled a second time from the same
host; a relay that answers that with a 429 or "too many" is deferred in memory (`RATE_LIMITED`)
and never signed. What the shared process used to catch on its own now needs saying across the
gap: the sync's boot refused a discovering deployment with no monitor declared, and with the
monitor elsewhere it cannot tell, so a stream that takes its relays from 30166 records the store
does not hold is named on every health line (`VerdictSupply`), each check under its own short deadline
and booked as `health.verdictSupply`, so a store that does not answer names nothing and never holds the
health line up. The monitor's page carries its own
`store` section, and both processes count a thread killed by a VirtualMachineError (`watchForFatals`).

**A probe dial is not an upstream, so its events are always verified.** The sink
used to pass `wanted.all { it.trusted }` as `skipVerify`. `trusted` vouches for
one declared upstream's events; an event here came off whichever relay a pass
happened to dial, and any relay it probes can serve anything. Widening the sink
from the discovery streams to all of them turned that into a hole a static
`trusted` stream opened for the whole probed corpus — a forged event matching
its filter would have been stored without a signature check. The events are a
handful per relay, so verifying them all costs nothing worth having.

**The probe-event sink asks the streams that pull.** It first asked
`config.streams`, which includes `dir = "up"`: an up stream's filter describes
what this router PUBLISHES, so a deployment pushing its own notes would have
stored any matching event a probe happened to see on any of twenty thousand
relays. `VisitPool.ridesThePool` is the set that pulls, and the sink asks that.

**The probe-event sink asks every stream, where it used to ask the discovering
ones.** `StreamWorld` was handed `discoveryStreams` for both jobs, so an event a
probe dial happened to see was attributed against those streams alone — which
meant a pure-monitor deployment (static `urls`, candidates through
`monitor { sources }`) had no streams there at all and dropped every one. That
was a proxy for "the streams the monitor is about", and there is no such
relationship any more. The sink asks the mirror, and the mirror's answer is any
stream whose filter matches. The volume is bounded by what the passes fetch,
which is a handful of events per relay.

**The fitness pass re-arms its position for the writes.** It dials one set and
writes a bigger one — a url folded onto another, or already failed by the
stability gate, is graded without a socket — and the position was armed for the
dials alone. So once the last dial landed the row sat at `n of n` with
`quietForSec` climbing for as long as the writes took, which on a live stack
under a saturated ingest queue was minutes: the page's own "nothing finished
for 5m" warning firing on a pass writing thousands of verdicts. Watched on a
real run: 2016 of 2016 for six minutes while `monitor.publish` went from 2138
to 2445 store calls. The write loop now declares its own set in a `verdict`
unit and ticks each url through, skips included; the batch guard's `break`
deliberately does not tick, so a stopped batch reads as stopped rather than
full.

**The start gate is `hasMonitorSources`, not `discoveryStreams.isNotEmpty()`.**
A pure-monitor deployment (streams on static `urls`, every url entering
through `monitor { sources }`) has no discovery streams, so `aliasMonitor
.start()` was never called and four rows read `off` for the life of the
process while `StreamWorld` derived the urls correctly. The rule is a function
over the config so a test can hand it that deployment.

**Two nulls in `fastLaneSeconds` mean opposite things.** With no `monitor`
block, `config.monitor?.fastLaneSeconds` carried null out and turned the lane
off, so a new relay waited a full `sweepSeconds` for its first `prime` on the
configs least likely to notice. A null inside a block is the operator's
`fastLaneSeconds = 0`, the documented off switch, so a plain
`?: DEFAULT` would restart a lane somebody turned off by hand.

**The fitness row gets its `OFF` phase too.** Fitness only sets a phase from
inside `measure`, so on a deployment with no sources it sat at `starting`
forever, on the row an operator checks first.

**The stale-verdict retraction is off the boot path.** On staging
(2026-09-04) it ran synchronously from `SyncEngine.start()` and queued behind
twenty-odd deadline-less store reads (#167): the mirror never opened a
stream, ingest sat at 0 ev/s and the status sites were never bound. It is a
coroutine now; the passes, which sign on what they read, wait for it, and the
roster's first rebuild may select on a verdict it is about to retract for one
interval. It is a paged walk of the whole graded corpus, not "one indexed
query returning nothing".

**The two retractions have two guards.** One shared `runCatching` meant a
throw in the epoch walk silently skipped the legacy-grade walk and reported
it under the first one's name.

**`booked` takes only the `StoreCalls` element, never the whole context.**
The retractions ran under `runBlocking` once, where the scope's element did
not reach them; `scope.coroutineContext` would also bring the `Job` (a
cancelled parent refuses to run) and the dispatcher.

**Pass order is fold, consistency, fitness.** A stability pass measures
survivors rather than urls about to be folded away, and fitness turns both
standing verdicts into refusals without re-dialling. The fast lane runs
stability then fitness only; the fold needs a host's whole group, which a
since-bound set never holds.

**The probe's idle budget is per url.** A `.onion` fingerprint on the
clearnet budget timed out while its circuit was still being built and came
back as an empty window, which folded nothing and left every url on that host
in the fan-out forever.

**The fitness pass is handed `aliases` alone, never `standIns`.** It signs
`l=alias` for every entry, and a stand-in elected for an absent survivor was
never measured. `foldedAway`, which only decides which socket to open, gets
both.

**The source row publishes nothing until a walk has run.** Zeros would say
`0 url(s) named` for the two minutes before the first sweep, indistinguishable
from a store holding no relay lists.

**`STABILITY_PROCESSOR` is spelled `consistency`.** The class is
`ConsistencyPass`, the state `RelayConsistency`, the tag `self-consistent`; a
fourth word would be one nobody could grep from the document to the code.

**A pass that cannot read the standing verdicts publishes nothing.** The
three passes disagreed: fitness aborted, the fold fell back to a narrower
read and went on, and the stability gate walked every path with no record at
all, so it signed consistency verdicts onto urls the fold had already folded
and left its folded set from the last read. `readStanding` is the one rule:
the failure is logged and the pass skips its batch, because a verdict signed
without the record it is written against can contradict that record. The
read-only `applyVerdicts` still keeps what it holds, since it signs nothing.
The fold's read under that rule falls back from the walk over every verdict
to a `#d` read of its candidates before it gives up (`aliases.md`).

**The fast lane's window starts no earlier than the last completed sweep's read of
the lists.** A tick advances its bound only when it ran, so a failed one is looked
at again; through a long read outage the window grew without bound and the
first tick after it asked for hours of relay lists the sweep had since read.
`CandidateSource.listsReadFromSec` is when the last derivation that read every
list began, and the lane asks from no earlier than that, once every pass of that
sweep has completed: a url a failed sweep read was not graded, and is still the lane's.

**A sweep whose pass failed is taken again in five minutes, then ten, then twenty.**
A pass that could not read its standing verdicts ended the sweep as if it had measured,
so one store outage cost a whole interval. It cannot share the empty store's
one-minute retry: the passes before the failed one do dial, and re-dial every url they
still owe a verdict. The wait doubles per failure in a row, up to the interval.

**One scheduler coroutine runs every job, and the record refuses overlaps.**
The sweep, the fast lane and the pending-write retry were three loops behind a
`Mutex`, and five `RelayVerdictRecord` instances relied on it: the
read-modify-write in `edit` was safe only because three call sites three
layers away serialised its callers. `AliasMonitor` now `select`s over the three
clocks on one coroutine, so no two jobs can overlap; a clock that comes due
during another job runs once after it (the retry used to skip a busy tick, the
lane to queue on the lock). `MonitorEngine` builds one record and one
`DialGate` for every pass, and `edit` throws on a second edit of a url already
under way, so a regression fails loudly instead of losing tags. The probe-seen
event sink and the pinned set were the mirror's, from when the monitor ran in
its process; they are gone.

## Stream world

**The candidate set is derived from the store per pass, not pushed by the
streams.** A 16-url stream finished discovering in one second, the first pass
ran two minutes later against those 16, and two 17,499-url streams submitted
190 seconds after that: 34,997 urls waited six hours for a pass they missed
by three minutes.

**The hold-out is scoped to the operator's monitors; an unscoped source
contributes nothing.** Admission is a positive claim that still has to survive
a dial, so the roster reads unscoped sources freely. A hold-out forecloses:
one `dead` grade from anybody would starve a relay out for good, never dialled
and never re-measured. See `ForeignMonitorTest`.

**`recordedOnly` is scoped to `self`, narrower than the hold-out.** "How big
is our corpus" over the wider set is somebody else's corpus: a deployment
mirroring a busy foreign monitor would draw that monitor's world as the mouth
of its own coverage tree.

**The corpus is the union of what was named and what we hold records about.**
One staging round yielded 127 urls from a store holding 3.09M relay lists and
records for 19,844 relays, and the card reported the other 19,717 as urls no
relay list names now. A url we signed a record about is ours to re-measure on
our clock; a short read now costs freshness, not the population.

**A derivation that halves is called out, not adopted.** A content node still
loading answers with `coverage: 100, full: true` over zero documents, and a
degraded search returns a partial answer that looks like a small one; staging
went from ~17,000 urls to 127 without a line of log. `SHRINK_SHARE` is half
and `SHRINK_FLOOR` is 100 so the line is believable when it fires.

**Discovery is asked for the unfiltered set.** Letting
`RelayDiscovery.discover` apply `exclude` first pinned the funnel's `excluded`
row at 0 for as long as it existed and made `sourced` a post-exclusion number.

**Dead is our own `dead` verdict, not quartz's absence convention.** Inferring
death from a 30166 with no `rtt-open` counted every record quartz's passive
monitor wrote about a relay it merely failed to reach.

**The fast lane derives first and asks the hold-out about what it found.**
Reading the whole dead set before deriving cost one unbounded materializing
query per tick, thirty an hour at the stock 120s, to decide a question about
a dozen urls; most ticks find nothing.

**A probe event is submitted once, not once per wanting stream.**
`IngestPipeline.submit` queues before the store dedups, so a per-stream loop
spent one slot of a bounded queue per match.

**`DEAD_TTL_SECONDS` is 24h.** Quartz's `RelayReachabilityStore` used the
same; shorter than a sweep re-dials the corpse every pass, much longer
starves a host that came back.

## Relay document

**`rtt-open` is the document fetch's connect.** The document shares the
websocket's host, port and TLS, so `connectStart` to `connectEnd` measures
the same legs an explicit open probe would; a pooled connection reports null,
because a naive zero advertised a relay across the world as the fastest in
the store.

**The document publishes claims as claims.** No verdict is read off NIP-11,
but for `software`, `supported_nips` and the limitation flags there is no
instrument at all, and publishing nothing left our records the least
informative on the network. The measured half overwrites where they disagree.

**The document fetch is cancellable.** It ran a blocking `execute()` on the
shared IO pool, so the per-url deadline cancelling the fitness job did not
end the read: the thread and the socket stayed held for the full call
timeout. The call is enqueued and awaited, and a cancelled caller cancels it.

## Monitor status

**The monitor has its own page.** Sync coverage answers "is the mirror
keeping up" in events; this answers "what is out there" in relay urls. The
verdict panel dials `relayUrl` from the document because the page is served
on the monitor's port, and `location` there found no relay.

## Common

**`ServingPressure.record` floors at 1ms.** A run of cache hits would zero
the mean, and the first-sample check then adopted one straggler wholesale.
The threshold (2s) sits above a healthy read (~400ms against 52M documents)
and below the point a client gives up.

**The pressure mean holds while a read is in flight, and a stalled read counts
at its age.** The decay read a minute with no finished read as quiet, but a
read that hangs never finishes, so a store stall faded the mean to zero and
ingest wrote at full rate into the stalled engine. The relay brackets each
timed read with `begin` and one end (the EOSE, or the call's exit for a read
that never reached one; a `Read` ends once however many paths reach it).
Holding the mean alone would leave a stall that starts from healthy reads
invisible until one returns, so a read in flight past the threshold reports
its age.

**`STORE_WRITERS` is `SHARED_STRICT`.** The relay and the sync process write
the same authors, so a cached guard-owner view admits an event the other's
tombstone covers, and nothing repairs it afterwards. The cost was measured:
per-event insert ~143 to ~137 ev/s (-4.5%), p50 unchanged, no difference on
`batchInsert`.

**The schema deploys on every boot.** A drifted schema had Vespa answer every
write with `Field 'name_parts' is not defined` while the router counted,
dropped and carried on; 2.3M good events were lost in one run.

**`RELAY_NSEC` takes only `nsec1`.** Bare hex has no checksum, and a mistyped
hex key would sign as a stranger with nothing to indicate it. The uppercase
BIP-173 spelling (QR exports) is normalised first, or it died in `describe`
as "63 characters".

**`canonicalRelay` normalises before trimming the slash.** `wss://nos.lol`
and `wss://nos.lol/` were two rows, and a relay split three ways sat below
relays it outnumbered. A rejected url is kept, since a vanished row
understates `total`.

**`Counts.kt` is not a second `Format.kt`.** Two files of one name in one
package across modules compile to the same `FormatKt` facade class and
collide on the classpath.

**The pulse document publishes counters and gauges, never rates.** Every total is cumulative
since the process started, so the page differences two consecutive polls to recover a rate and
any number of readers may poll without consuming anything; `gauges` (a queue depth, calls in
flight) are instantaneous and named apart precisely so a reader cannot difference them into
nonsense. There is no rollup thread and no `stale` member because nothing here can go stale.
It is per process, not per cluster: the relay and the mirror hold separate stores over one
Vespa, so each has its own ledger and page. Vespa's own resource use (memory, disk, transaction
log) is deliberately absent: its metrics proxy already reports it, and a second, worse source of
truth would be the wrong thing to build.

**`startedAtMillis` is the store's start, stamped once.** Defaulting it to the moment the
reader was built named a window shorter than the one the counters covered, by two minutes on a
relay that deployed a schema first; stamped once rather than read per call so the window only
ever grows.

**Engine milliseconds are decimal.** The page divides them by the query count, and a store whose
engine answers in under a millisecond published every profile as a flat zero, the same
precision the health loop once lost rounding `%.2fs`, one boundary further on. Slow reads are
published newest first because the page draws the table in document order under a "newest
first" heading; it drew it backwards until an audit, the wrong end of a ring for somebody who
opened the page during an incident.

**The slow-read threshold is honoured only where the page will show it.** The slow-read ring is
the one place the store retains a query string, and a query string is what somebody typed; an
operator who set `PULSE_SLOW_READ_MS` but left the client sections off would be keeping that log
for nobody to read, so `pulseSlowReadMs` says so on stderr and keeps nothing. A value that does
not parse stops the boot: silently keeping no log is exactly what the operator was trying to
change.

**The pulse's operational numbers also go to the log, and nothing sensitive does.** The page is gated because it quotes search terms, which made the ordinary questions (which activity spends the engine's time, what holds the write gate, is a background walk moving) unanswerable from a terminal; diagnosing a store matching tens of millions of documents a second while retiring almost no work took hours at Vespa's own metrics endpoint because of it. `StoreMetricsLog` prints activity and port counters, stage timings, lock holders and gauges, never `topTerms`, `topObservers` or `slowReads`, since a log line is read by anything that reads container logs. Counters, not rates, so two lines subtract to an interval. On by default, on a daemon thread, because a diagnostic nobody enables is the reason it was missing.

## Web

**Pages carry content-derived ETags.** A jar entry's mtime is the build's, so
two deploys of an unchanged module still missed; a returning reader now gets
23 empty 304s instead of ~40KB, and each module is read and hashed once per
process rather than re-gzipped per request.

**Every page is compressed.** ~117KB of text over a Cloudflare tunnel cold
loaded in 1,513ms for 13 requests; gzip gives back roughly 4x on the link,
which is where the time goes.

**A service serves its own status site.** The mirror once wrote JSON files a
volume the relay read back and re-narrated, ~2,500 lines whose job was to
re-derive what the writer knew, and a file cannot say whether its writer is
alive. An HTTP request answers that by whether it answers.

**A pass that fails leaves the last document up, marked `stale`,** and the next
that succeeds clears the notice. Without it, four hours old and four minutes old
are the same picture.

**`iconOverride` returns null for the service's own icon.** With `RELAY_ICON`
unset the NIP-11 doc publishes `/favicon.ico`, and treating that as an
override pointed `/favicon.ico` at itself; a browser following the redirect
looped until it gave up.

**Icon links are replaced, not appended.** The pages hint the built-in SVG
first, and Chrome, Firefox and Edge prefer SVG to `.ico`, so an appended
override worked only in Safari.

**The fast lane skips a url graded within the last sweep period.** Its
derivation is every url named by a relay list ingested since the last look,
and a hub relay is named by nearly every 10002, so each tick re-dialled the
same hubs while holding the pass gate. A url carrying our fitness grade taken
within `sweepSeconds` is left to the sweep, which re-grades it on that period
anyway; one whose grade is older than that is the sweep's miss and the lane
may take it.

**The lane's window ends now, and a url that said nothing is the sweep's.** The window
had a start and no end, so a relay list dated a year ahead was new at every tick until
its date, and the urls on it that never answer earn no grade to be skipped on: 30 silent
urls on one such list were dialled again on every tick `MonitorSoakProbe` ran, by both
of the lane's passes. The relay takes future-dated events unless `REJECT_FUTURE_SECONDS` is set. A
list a few minutes ahead is read by the tick after its date, and the sweep reads every
list whatever its date. The same silent url on an honest list came back with every new
list naming it; the lane now leaves a url that gave a dial no answer to the sweep for
one sweep's period, as it does a graded one.

**The monitor's loops outlive one bad iteration.** The sweep loop had no
guard of its own, so a throw from outside every pass's guard ended sweeping
for the life of the process; it now logs and waits for the next one. The fast
lane advanced its window before the tick ran and `StreamWorld.derive` turned
a failed store read into an empty answer, so a tick that could not read the
relay lists silently skipped its minutes. `candidatesSince` now throws on a
failed read and the window moves only past a tick that ran. The window is
on `created_at`, which is all a filter's `since` can bound: a list that
arrives backdated is the sweep's.

**The pre-probe's cache evicts a tenth at a time.** `ReachabilityProbe` holds up
to 50,000 host answers. Once full, every insert scanned the whole map for lapsed
answers, and cleared it only when none had lapsed, so a cache whose answers lapsed
one by one paid a full scan per insert. Now a full cache drops the lapsed answers
and then the oldest until it is 90% full, so the scan runs once per 5,000 inserts.
Which hosts are re-asked changes only at the margin, and only towards asking
fresh: no answer is reused past `reuseMs` either way.

**A sweep reads our own records off one walk.** Per sweep: 4 walks of our 30166
corpus plus one `#d` read per verdict write → 1 walk. The four were
`StreamWorld`'s `ownRecords`, the fold's `loadAll`, and the stability and fitness
passes' `load(candidates + mates)`, each a `#d` read of every candidate 500 urls at
a time; the per-write read was `currentRecord`, before every edit. Now
`AliasMonitor.runPass` brackets the sweep (`RelayVerdictRecord.beginSweep` /
`endSweep`), the first read walks every record we signed, newest per `d`, and
every read and edit base inside the sweep comes off that walk. An edit that lands
folds its signed record back in; one that did not (refused, failed, or cut by a
deadline, so it may have landed anyway) marks its url unknown, and that url is
read from the store again. Only this process signs our records, and every
signature goes through the one `RelayVerdictRecord`, so the walk stays what the
store holds. The fast lane and the pending-write retry run between sweeps and
read the store as before: their reads are a few `#d` chunks, and a walk kept for
hours between sweeps would have to stay true across every write path of those
hours to save them. `SweepRecordsTest` runs one sweep's reads and three passes'
writes both ways over the same seeded store and compares every read and every
record written.

**The derivation's three reads run at once.** `StreamWorld.candidates` read the
dead set, the relay lists and our own records one after another; none needs
another's answer, so they now run concurrently, and the sweep's walk of our
records (the first read of the sweep) overlaps the two store scans. Their
outcomes are taken in the old order: a failed dead-set read fails the derivation
before `listsReadFromSec` moves, a failed walk of our records after it, which
`CandidateSetDerivationTest` pins. The source row's position is now set before
the dead-set read instead of after it.

**Verdict writes stay one edit per url.** Batching a pass's edits into chunks
sent with one `batchInsert` was considered after the sweep's walk removed each
write's record read. It would change what the write limits count: the wedge limit
is consecutive unanswered writes, and per chunk it becomes consecutive unanswered
chunks, which the tests pinning a stopped batch (`PublishDeadlineTest`,
`PendingWritesTest`, `VerdictCadenceTest`, all through `StoreWriter.insert`)
would have to be rewritten to, and nothing measured shows the writes are what a
sweep waits on. It waits for a measurement of the write stage.

**An edit reads `#d` for a url the sweep's walk did not see.** The walk pages
newest-first with `until` as its cursor, so a record of ours superseded between
two pages (a cut edit's EVENT re-sent from the writer's outbox on reconnect)
moves above the cursor while its old version, below it, is gone: the walk holds
neither, and `currentRecord` answered "no record", so the next edit signed a
fresh record without every tag the url carried. A miss in the walk is now read
from the store like an unknown url. Only urls with no record pay the read, which
is one more `monitor.publish` query per new url in `SweepRecordsTest`; a url the
walk saw at an older version is not caught, but the only thing that can land
over it is an edit this process reported as failed. `SweepWalkMissedRecordTest`
lands the newer version between the walk's pages.

**A name lookup's budget starts when a thread runs it.** `ReachabilityProbe.lookup`
put `withTimeoutOrNull(lookupMs)` around the submission to its pool, and the
pre-probe runs for every url of a pass at once, so a live host queued behind dead
names came back `UNEXPLAINED` without ever being resolved, and fitness counted it
as a blind deferral toward `refusesToPublish`. A lookup now takes one of `threads`
permits before its clock starts and gives it back when the resolver returns, not
when its caller gives up, so a thread still blocked in `getAllByName` keeps its
slot and the pool's queue never holds more than its threads. Waiting for a permit
is bounded by progress rather than by time: a waiter waits while lookups keep
returning, and only after `LOOKUP_STARVED_MS` in which none returned does it give
up as `UNEXPLAINED`, with one `name lookups STARVED` line per spell, so a resolver
that hangs forever stalls the pre-probe for a minute rather than for good.
`ReachabilityLookupQueueTest` holds both.

**Only the scheduler's own cancellation ends it.** `AliasMonitor.guarded`,
`runEach` and `derive` rethrew every `CancellationException`, and so did the
boot's retirement guard and its `retired.await()`. One thrown into a live
coroutine (an `await()` on a deferred someone else cancelled, a `withTimeout`
below a pass) skipped the passes after it and ended the scheduler's loop, or the
boot before the passes started, with nothing said, so nothing measured again.
They now catch it, call `ensureActive()`, which rethrows when the scope really
is closing, and otherwise log it as one failure, as `repeatEvery` does. The
per-url catches inside the passes still rethrow: their deadlines work by
cancellation. `SchedulerStrayCancellationTest` holds both cases, and
`AliasMonitorTest`'s cancellation case now cancels the sweep's own job.

**The sweep's walk belongs to the sweep.** The one-walk memo ran the walk in
whichever reader installed it, so that reader's cancellation or edit deadline
threw the walk away and each waiter started it again from page one, and a failed
walk was redone by each waiter in turn. The walk now runs in a scope
`beginSweep` creates and `endSweep` cancels, carrying the first reader's
`StoreCalls` book; readers await it under their own deadlines, a failure fails
every waiter once (a page past `readDeadlineMs` still as `ReadTimeout`) and clears
the memo so the next read walks again, and the memo stays one CAS on an
`AtomicReference`. A walk cancelled by its sweep ending reaches a live reader as
an ordinary exception, never as a `CancellationException`.
`SweepWalkSurvivesReaderCancelTest` holds both.

**The lane's window moves only past a tick whose passes completed.** It moved
past any tick whose read worked, but `runEach` guards each pass and a pass whose
standing read failed returned 0, so a tick whose passes all failed still moved the
window and its urls waited for the next sweep. `runEach` now reports whether every
pass completed, and `readStanding` throws `StandingUnread` after saying its line
instead of handing back null, so the scheduler counts that pass as failed without
logging it twice. A url `candidatesSince` made known on the failed tick is handed
again on the retry: `known` feeds the roster's stand-in election and filters
nothing the lane hands over. A pass that keeps failing re-reads a window that
never reaches behind the last sweep's read of the lists.

**An edit that lands while the walk runs is read afresh.** An edit that settled
while the sweep's walk was under way (after a failed walk, an edit falls back to
its own `#d` read and lands beside the next walk) was dropped: `settled` saw no
records yet and returned, and the walk, which may have read the url before the
edit landed, then served its older record to the url's next edit, which erased
the earlier edit's tags. A url settled before the walk's records are installed is
now kept on the sweep and marked unknown when they are, so its next read goes to
the store. The install sets the records before reading that set, and `settled`
adds to it before reading the records, so one of the two always sees the other.
`SweepEditDuringWalkTest` holds an edit's insert until a second walk has read
its url.

**A sweep's read of a url the walk did not see goes to the store too.** `load`
read such a url as "no record", the miss the edit path already read through, so
a record superseded between the walk's pages read back with no grade and no
consistency verdict, and the passes re-measured it and re-stamped its grade. It
is now read by `#d` like an unknown url, and the answer, a record or none, is
kept for the rest of the sweep, so only urls with no record pay it, once.
`SweepWalkMissedRecordTest` reads the url back mid-sweep.

**The boot walk is bounded per page.** The retirement's walk of our records
waited on each page forever, and the passes start only once it ends, so one page
the store never answered left the monitor measuring nothing. It now pages under
`READ_DEADLINE_MS`, as the sweep's walk does, and a page past it fails the
retirement, which the engine logs before starting the passes.
`RetirementWalkDeadlineTest` holds it.

**One rebuild's verdict reads stop at the first failure.** `RelayVerdictRecord.Held`
remembered nothing of a failed read, so with the store down each of a roster
rebuild's calls (the prefetch, every stream's fold, the roster's own verdicts)
waited out the read deadline again. A `Held` now keeps its first failure and
fails every later read that needs the store with `StoreUnread` at once; the next
rebuild's `Held` reads afresh.
