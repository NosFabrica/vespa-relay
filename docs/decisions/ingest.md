# Ingest decisions

The history behind `ingest/.../ingest/` (`IngestPipeline`, `BisectingInsert`,
`ProbeGate`, `ParseAudit`, and the `refused/` filters), moved out of the source
so the code reads on its own. One paragraph per decision; `git log -L` on the
function finds the commit.

**`submit` suspends; it never blocks.** It used to call `trySendBlocking`
because quartz's subscription callbacks were not suspending. Those callbacks
run on the shared coroutine pool, and so does the store the drain must reach,
so a parked producer held a thread the drain needed. Measured twice, ~13
minutes after each start: all 64 shared workers parked under `trySendBlocking`,
the process silent at 2% CPU with Vespa idle. Giving the workers their own
thread pool was the first attempt and did not hold on its own, since the
store's loop body reaches for `Dispatchers.IO` regardless.

**`queued` is incremented before the send, and only the channel takes it back.** A
post-send increment lost the race with a worker that took the event and
decremented first, and the health line read `ingest queue -1/4096`. The
rollback cannot sit in `submit`: a `send` cancelled between its resume and its
next step throws although a worker holds the event, so a `finally` there gave
the slot and the bytes back twice. The channel's `onUndeliveredElement` runs
exactly when no worker will take the event, so it undoes the counts and answers
the submitter (`IngestHandoffTest`).

**`submitted` counts arrivals, `accepted + rejected` counts the drain.**
Staging sat with the queue pinned at 16,400 of 16,400, `bottleneck: ingest`
and `0 ev/s`, and every reading was consistent both with a store that had
stopped answering and with producers that had stopped producing, because the
rate counted what came out of a batch. Nothing counted at the entrance.

**Queue depth is bounded at both ends, apart from the batch.** The capacity
was `batch * 4` with only a floor, so raising the batch to 20,000 sized the
queue at 80,000 events and the heap went over. `MAX_INBOUND_QUEUE` is 16k,
a few hundred MB at Nostr's event sizes.

**The batch cap is a cost, and it is left in place.** `batchSize` is capped to
the queue's fair share per worker (2048 at eight workers, whatever
`SYNC_INGEST_BATCH` says). The original argument was fairness: a wider batch
lets one worker take everything. That is true and it does not matter, because
the store takes one writer mutex for the whole of `commit`, so commits never
run in parallel. `IngestCostBench`'s shape sweep on identical 100k work:
`8 x 1024` (a real batch of 512) ran at 6,685 ev/s with 99.1s of aggregate
`lock.ingest.wait` to perform 0.2s of writing; `2 x 8192` ran at 60,492 ev/s.
The cap stays because every other writer (verdict edits, the healer, the
sweep) queues on that mutex, `RelayVerdictRecord.EDIT_DEADLINE_MS` already
exists for that wait, and nothing has measured how a wider batch lengthens it.
`SYNC_INGEST_CONCURRENCY=2 SYNC_INGEST_BATCH=8192` is the default since
December 2026 (the batch was 1000), and `start` says so when the cap bites.

**Duplicates are dropped before the signature check.** A schnorr verify costs
~48µs/event isolated and 70-95µs in situ, because the router shares cores with
the engine it feeds, and a mirror paid it once per copy: a popular event held
by 40 discovered relays was verified 40 times to be stored once. Measured
against a real Vespa (`IngestCostBench`, 20k-event batches) a batch of
duplicates went from 56µs/event to 21, with the `verify` stage disappearing
from the stage line. The cost is that junk colliding with our corpus no longer
shows as `bad signature`; that is junk this relay was never going to store.

**The id probe is gated on batch width and on its own hit rate.** The per-id
price falls with width as the round trip amortises (23µs/id over 4k ids,
11µs over 20k) while a verify is flat, so at a single chunk's width the probe
is a wash; `PROBE_MIN_VERIFIABLE = 128` is where the wash sits. A dropped
duplicate saves ~33-44µs and the probe costs 11-23µs per id, so the gate stops
paying below roughly a third (`minHitRate = 0.35`). For the version probe:
29µs/event against the ~123µs a dropped stale replaceable saves (158 to ~35),
so break-even is ~20%.

**`ProbeGate` measures the drop rate instead of being told the phase.** The
alternative was to thread a catch-up-versus-live flag through seven submit
sites and probe only while backfilling. Measuring needs no flag, is right
about legs nobody classified (a negentropy reconcile delivers only events we
lack, so both probes are dead weight there), and cannot be wrong about a
stream whose behaviour changed since it was labelled. The counters halve above
a million judged so a backfill's 94% cannot keep a probe on through the quiet
months after it.

**Superseded replaceables are dropped before verification too.** A newer
generation of a profile is a different id, so the id probe calls it new, it
pays full verification, and only then does the store reject it as `replaced`:
158µs/event measured, of which `versions` was 38% and `verify` 32%. Under the
outbox model different relays hold different generations of the same address
permanently, and negentropy cannot converge them away because it reconciles
ids while a replaceable's identity is its address. One production backfill ran
at 94% replaced-or-duplicate. Addressables stay the store's business: their
version query is an (authors x d-tags) cross product, silently truncated where
hits are capped, and a truncated answer here is a dropped event.

**Only a verified event shadows another inside a batch.** Winners were first
picked before verification, by id and by address: a forged kind 0 with a later
`created_at` and a junk signature beat the genuine one, which was dropped and
reported `replaced` to the refusal sink, and then the forgery failed its
check, so the address lost its real version and the real id was on its way to
suppression. A bad-signature copy arriving first likewise shadowed a good copy
of the same id from another relay. Now each id's copies and each address's
versions (newest first) are one contest, verified in that order until one
passes; the rest drop unverified. The common case still costs one
verification per contest, and the store-version probe still runs first, since
the version it compares against is already verified.

**A group of copies is placed by a copy whose id hashes its content.** Copies
were grouped by their claimed id and the group placed by its first copy's
kind, author and stamp, none of them checked. A forged copy carrying a genuine
note's id while claiming an old kind 0 by an author with a stored profile took
the note down with it: 130 such copies ahead of 130 genuine notes stored none
and reported all 130 `replaced`, on the way to suppressing them. The leader is
now the first copy passing `verifyId`, and the copies ahead of it count as bad
signatures. Copies that share a checked id share their content, so the leader
speaks for the group, and its signature check skips the hash it already paid:
the common case costs what it did. A trusted stream's copy leads unhashed and
is hashed only before it is reported.

**A cancellation that is not the worker's own is a failure like any other.** A
timeout inside the store's client, or a publisher's session ending inside its
callback, throws the same `CancellationException` a shutdown does. Rethrown, it
ended the worker without a log line, and nothing restarts one. Each catch now asks
whether the worker itself is cancelled, and otherwise books a failed write.

**A batch pass that throws loses its batch, not its worker.** The worker loop
was guarded only by its caller, so a `StackOverflowError` from the parse audit
on deeply nested content ended a worker for the life of the process, and every
batch after it waited on the survivors. The pass now catches `Exception` and
`StackOverflowError`, counts what it had not yet tallied as an `ingest fault`
rejection, and continues; any other `Error` still ends the worker loudly.
Refusal bookkeeping (the sink, the outcome loop) is caught on its own, because
a throw there used to read as a failed write and rewrite an accepted batch.
An outcome loop that dies partway (only an `Error` gets past the sink's guard)
books the outcomes it had not reached as an `ingest fault`, so
`accepted + rejected` still meets `submitted`.

**A worker an `Error` ends is fatal to the relay and reads as `wedged`.** The
relay publishes through one worker by default, and nothing restarted a dead
one: every publish after it waited for an OK that never came, while `wedged`
read the dead worker's slot as idle and the relay never asked. The pipeline
now counts such an exit (`workersStopped`), `wedged` is true while any worker
is gone, and `onWorkerStopped` tells the owner: the relay logs and exits 1 for
compose to restart it; the sync keeps reporting it on its health line. A store
write still isolates any throwable as poison, so the exits left are the pass's
own bookkeeping, and an `OutOfMemoryError` ends every process at its throw
(`-XX:+ExitOnOutOfMemoryError` in each start script) before any catch can
leave the JVM running without the thread it killed.

**`dropSuperseded` reports its drops to the refusal sink, after `verifyId`.**
The refused-id filter and the healer are fed by exactly one signal, a store
refusal, and the fast path exists to stop the store producing it for the
commonest case; reporting only from `insertIsolating` left both configured,
reporting zero, doing nothing. Nothing on this path is verified yet, so an
unchecked id would be attacker-chosen: forge a kind 0 for any pubkey with an
old `created_at`, stamp it with the id of an event this relay should never
fetch, and two of those suppress that id permanently. `verifyId` closes it for
~1.5µs against the 48-95µs a signature costs, and the signature is not needed
for this class because supersession is decided inside the hashed content.

**Shutdown writes what ingest holds, for up to 15 seconds.** The relay's hook
closed intake and cancelled the writers in the same breath, so a batch
mid-commit was cut, and the events still queued were never answered, nor was
their share of the byte budget returned. `shutDownIngest` now closes intake,
waits up to `INGEST_DRAIN_MS` for the workers to empty the queue and exit, then
cancels, and `close` answers whatever no worker took as shutting down. Compose
gives the relay a 30 s `stop_grace_period`, since Docker's 10 s default would
kill the wait. The sync's pipeline is still cancelled at once: it writes only
to the relay, and a band is recorded only on the relay's answers, so a cut
batch is fetched again, never lost; the monitor writes through no pipeline.

**A version beaten in the batch hears `replaced:` only once its winner is
stored.** The in-batch contest answered the older versions `replaced:` inside
`admit`, before the newest version's own write was judged. When that write was
refused (unstorable text, expired, deleted, or on the sync the relay's frame
limit, which the newest follow list is likeliest to exceed) no version was
stored, yet every older copy had been told it was replaced, and the sync's
refusal sink records `replaced:` as permanent, so those versions were dropped
for good. The older versions now wait on the winner's answer: stored (accepted,
a duplicate, or itself replaced by a stored version) and they hear `replaced:`
as before; anything else and they hear a retryable `Failed`, reported to no
sink. A winner the relay refuses twice is suppressed at submit, so the next
offer's contest is won by the newest version that can be stored.

**The bisecting insert has a fixed write budget.** A bulk write fails as a
unit, so one bad event cost the whole batch: 999 good events lost per bad one
at the default size, with no retry. Isolating k bad events out of n costs
about `2·k·log2(n)` writes, so a budget of 64 covers three in a 1000-event
batch, past the rate seen in practice. What it really bounds is the store-wide
case (a full disk, a dead engine), where every half fails all the way down and
isolation would turn one failed write into ~2n at the worst moment.

**`lostToStore` is its own counter and `rejectReasons` is capped.** A schema
drift once lost 2.3M events while every status line read healthy, because the
loss blended into the duplicates. The same run showed that store throws embed
per-event content (a Vespa 400 quotes the document), so an uncapped reason map
would have retained 2.3M distinct strings during the one incident where heap
was already the thing to protect; `poisonSeen` is capped for the same reason.
Since bands wait on the store's answers, those 2.3M would now be fetched again
rather than lost, and the same drift would show as a mirror that stops moving
forward (`bandsWithheld` climbing); the counter stays loud for that, and its words
say "failed to reach the store", not "lost".

**`wedged` is defined by the workers, not by the queue.** Issue 167 presented
as a full queue with every ingest thread apparently idle, because a suspended
worker has no frame in a thread dump; `busySince`, `inBatch` and
`oldestBatchMs` exist to settle that from outside the process. The predicate
first also required the queue to be at its ceiling, which sent a wedge behind
a slow upstream (every worker held, queue part full) to `mixed`, rendered as
"keeping up". Nothing here ends a wedge: cutting a pass discards a batch of
good events that nothing re-offers before the next full resync.

**`WEDGE_AFTER_MS` is ten minutes, and the first number was wrong.** Two
minutes was derived from `IngestCostBench` on a ~500k-document corpus whose
slowest throughput was ~2,400 ev/s, a 17x margin. On a ~200M-document store
with 67 concurrent visits, ingest oscillated between ~11,400 ev/s and 136; at
that floor two workers on 8192-event batches take 120 seconds, the threshold
exactly, and `oldestBatchSec` was seen at 43 in a healthy sample. Dedup cost
scales with the index, so the bench could not have found it. A false `wedged`
retires the word as fast as a router that cried "keeping up" through an outage.

**Store calls are booked round the whole probe, not per chunk.** What an
operator needs from `oldestBatchSec` at 794 is the call the worker is
suspended in, and the worker is suspended inside a fan-out the store owns.
The write is booked apart from the two probes because they fail for unrelated
reasons: a probe waits on the query path, the write on the writer mutex.

**The per-batch origin map is built only when the sink reads it.** The sink is
inert unless `SYNC_REFUSED_DIR` is set and the pipeline is shared by every
stream, so an unconditional map made every deployment allocate and hash one
entry per event for a lookup that never happened; `RefusalSink.tracksOrigins`
is the switch.

**`rejectionReasons` publishes counts, not prose.** A mirror rejects most of
what arrives because it is offered each event once per relay holding it: 7.9M
rejected against 524k accepted on the run this came from. The split between
"already have this", "a newer version exists" and a bad signature is what makes
that readable, and it existed only inside a log string.

**A bad signature is counted against the relay that sent it, and one is named.** The total alone climbed
by about 1,140 every few minutes on staging, and nothing said whether one relay served the same forged set on
every visit or many sent a little (issue 402). `BadSignatures` takes the origin at each of the three
places a copy is refused: its id does not hash, its signature loses a contest here, or the relay refuses it. A copy
is hashed again, to say which check failed, only where its id was never checked: a trusted stream's, or one behind its id's first. The log's sample is the first copy of each minute, so a set
served in the same order on every visit shows as a repeated id. The refusal is still not remembered: an id says nothing of
the signature it arrived with, and whether a (relay, id) memory pays is what these counts are for.

One the relay refused used to be booked twice, as `bad signature` and in the relay's own words, so the reasons summed past `rejected`.

**Two cuckoo filters per epoch, and the candidate gate is the safety property.**
A first refusal only makes an id a candidate; it is downloaded again and must
be refused a second time before it is suppressed, so a `needIds` id that
reappears because a fetch died mid-transfer can never suppress anything. A
false positive in the candidate filter does not cost a download: it promotes
the id on its first refusal instead of its second, which is still an id the
store refused. At ε ≈ 1.9e-9 that fast-track is expected ~0.2 times per 100M
refusals.

**A cuckoo filter, not a Bloom filter, with a 32-bit fingerprint.** A Bloom
filter sized for 50M holding 500M keeps answering with a double-digit
false-positive rate, discarding a sixth of everything and logging nothing;
the cuckoo filter refuses the insert once the relocation chain gives up near
95% load, and its accuracy is load-independent (`ε ≈ 2b/2^f`). With `b = 4`
and 32 bits, `ε ≈ 1.9e-9`: a 100M-event backfill loses ~0.2 events. A false
positive is silent, permanent loss, which is why the fingerprint is not the 8
or 16 bits of a textbook. `MAX_KICKS = 500` is the figure from the paper.

**`contains` is lock-free.** The sync process is the sole writer, `add` is
synchronized because relocation moves other fingerprints, and the worst a read
racing a relocation can see is a fingerprint mid-move, which reports absent and
costs one re-download. A failed relocation chain likewise leaves one entry
homeless: a possible false negative, never a false positive.

**`MAX_BUCKETS` is `1 shl 26`, clamped rather than thrown.** At 4 slots x 4
bytes that is 1 GiB plus the header; the next power of two is 2 GiB + 32, past
`Int.MAX_VALUE`, where `FileChannel.map` throws and the slot offsets overflow.
The cap used to be `1 shl 28`, which turned a large
`SYNC_REFUSED_EPOCH_CAPACITY` into a crash on the first refusal. An oversized
capacity now gets the biggest partition we can build plus the SEALED warning.

**The seal warning quotes the real ceiling, and the default capacity is a
measured size.** Bucket counts round up to a power of two, so a partition asked
for 8M ids seals near 15.9M; quoting the request told an operator to raise a
number that was never binding. That rounding is also why 8M per epoch is 64 MiB
per table and 128 MiB per epoch with the candidate filter beside it (8.4 B/id,
not the ~4.3 B/id the structure costs at a lucky bucket count), in page cache
rather than heap; an earlier figure understated it by two.

**Epochs are partitioned by `created_at` and reopened at construction.** The
set being remembered grows forever while any fixed structure does not, and an
epoch entirely below the lowest `since` any stream asks for can be dropped
exactly, where a timer-based rotation is a lossy guess. Epochs are opened
lazily by `record`, so after a restart every lookup missed until a fresh
refusal reopened the partition; the partitions on disk are adopted in `init`.

**Only a stamp a walk can ask for opens an epoch.** `retireBelow` once had no
production caller, so epochs only accumulated, and any validly signed event
with an attacker-chosen `created_at` opened a fresh pair of tables. An epoch
now opens only for a stamp between the floor (the lowest `since` any stream
asks for, never above quartz's `PLAUSIBLE_FLOOR`) and a day past now, with
`MAX_EPOCHS` as a backstop for a short `SYNC_REFUSED_EPOCH_SECONDS`; anything
else is `OUT_OF_RANGE` and costs at most one re-download. The window only
widens upward while the process runs, so retirement happens once, at boot,
over what is on disk.

**Only the floor deletes an epoch at boot.** Boot also retired every epoch
above a day past now, files and all, so a container started before NTP set its
clock deleted current epochs and their suppressions. An epoch ahead of the
clock is now left on disk unopened, and the first refusal that reaches it once
the clock catches up adopts its tables. Skipping rather than loading keeps an
epoch a forged stamp opened before the bound out of memory and out of
`MAX_EPOCHS`, at the cost of re-downloads until that first refusal.

**`suppressedInWindow` walks the epochs that exist.** An open-ended window
(`since = null`, the ordinary `deleteMissing` case) starts at epoch 0, so
counting from `lo` to `hi` probed every epoch index since 1970 per id: 0.57 ms
per call against 0.0007 ms, paid once per id in `diff.needIds`, thousands of
ids per relay per sweep.

**The health line prints the candidate count.** Suppression only begins on an
id's second refusal, so a healthy gate spends its first cycles with nothing
suppressed, indistinguishable from an inert mechanism. A live three-cycle run
ended at 23 candidates and 0 suppressing, where the line alone could not tell
the two apart.

**Suppression is off without `SYNC_REFUSED_DIR`.** The whole mechanism is
opt-in, and a router not given somewhere to keep its filters behaves as it did
before they existed rather than keeping a heap-only set nobody asked for.
Setting the capacity too low is loud (the epoch seals and says so), not silent.
Operator sweeps (`SWEEP_ORPHAN_SCORES_ON_START`, by-kind reclaim) never reach
the refusal path; they are designed to be re-downloaded.

**The parse audit swallows the quartz report it attributes.** One log line per
malformed profile across a multi-year backfill is what buried the real logs;
the report file is the output. The flusher is joined on close, not merely
interrupted, because a flusher caught mid-`writeReport` shares the temp path
and the loser's half-written file could be renamed over the report.

**Parked producers are counted in `submit`, per relay, only while the send
suspends.** The count first lived in the visit pool as a wrapper around its
three hooks, which missed the two producers outside it on the same shared
sockets (`RetractionAudit`, the monitor's `StreamWorld`) and counted the fast
path too, so a tail's hook merely passing through at the instant a genuinely
silent relay's walk gave up read as a stall of ours. `trySend` first, then the
count around `send`, keyed by `origin.url`; `parkedOn` and `isFull` are what
the pool reads.

**`dropSuperseded` steps aside for a batch carrying a deletion or a vanish,
and reads before the writer lock.** On the store's replay path an event's
fate depends on its position among the others in the batch, so deciding a
winner here for a batch that also carries a kind 5 or kind 62 could leave an
address empty; the whole batch goes to the store as it is. The check is on
the kind, not the type, because an Event that skipped quartz's factory is a
plain Event. The comparison itself is NIP-01's own, the rule the store's
version stage applies, but it runs before the writer lock: a NIP-09 deletion
of the newer version landing inside that window drops an event the store
would have taken, until the next full resync re-offers it. Accepted, because
the window is one batch wide and the loss is recoverable.

**A probe that throws teaches its gate nothing.** The dedup and version
probes used to catch `Throwable`, answer "nothing held", and record that
answer to their `ProbeGate`, so a store briefly refusing queries read as a 0%
hit rate and dropped the probe to one batch in 32 long after the store
recovered. A failure now skips the gate, is counted beside it on the
`ingest probes` stats line (`id N failed`), and is logged at most once a
minute. An `Error` is no longer the probe's to swallow. A probe that keeps
failing pauses (`ProbeTrouble`: 5s, doubling to 5 minutes, reset by an answer)
rather than costing every batch a round trip to a store that is already
struggling, which is exactly when probes fail.

**The version probe asks the store for the winner.** It read every stored
version of every author in the batch as a full document, with no limit, and
picked the newest here by NIP-01's rule, a second copy of the tiebreak the
store applies on write, booked to no activity. `EngineReads.newestVersions`
answers the same question from one attribute-only grouping per 500 authors,
with the engine's own tiebreak, and books it (and the id probe) to
`BatchInsert` on `/pulse.json`.

**`VESPA_DEDUP_CHUNK` is read with the rest of the ingest sizing.** It was
read in `IngestPipeline`'s companion initializer, so a bad value surfaced as an
`ExceptionInInitializerError` on the first batch rather than a boot refusal,
and a test could not set it. It now rides `IngestTuning` from
`RouterConfigLoader.fromEnv`, and its value is the store's own: both processes
read every store variable once, through `EngineTuning.fromEnv`, and hand that
tuning to `open()` and to ingest alike.

**The store's settings are read strictly, by the store, before the network.**
The store read its two dozen `VESPA_*` variables leniently, where each was used,
so `VESPA_FEED_BATCH=off` silently turned batching off; this repo re-parsed the
two it cared about with its own copies of the ranges (`MAX_FEED_BATCH`,
`DEFAULT_DEDUP_CHUNK`). `EngineTuning.fromEnv(System.getenv())` reads all of
them, refuses every bad one in one message, and goes to `open(tuning =)`; the
copies are gone. Six of them are process-wide and pinned by that `open()`, and
each process opens one store.

**`ParseAudit` keeps at most 256 distinct findings.** Its key is quartz's
message normalized, and quartz's templates quote the offending field's value,
so a stream of profiles each with a different malformed value minted one
finding per event and the map grew for the life of the process. Past the cap
a report is counted in one `overflow` finding without samples, and every
message is cut at 200 characters. `close()` hands `Log.sink` back to the sink
it wrapped, so a closed audit stops swallowing quartz's log.

**`RefusedIds.record` decides on what the add reports.** It checked the
candidate table and then added to one table or the other with nothing held
between, so two relays refusing one id at once both found no candidate, both
added it, and the id stayed a candidate with `candidatesAdded` counted twice.
The cuckoo `add` is already atomic per table and says `PRESENT` when it lost
such a race; that answer now promotes the refusal to a suppression.
`retireBelow` is private, since only the boot calls it, and
`CuckooFilter.close` says it only flushes: a `MappedByteBuffer` cannot be
unmapped, and the filters are mmap'd in place, so `writeDurably` has no part
in them.

**The relay's publishes take the mirror's pipeline.** The relay wrote through
quartz's `IngestQueue`, one writer committing one batch of up to 64 at a time
with every signature checked, while the mirror's `IngestPipeline` had grown the
store's costs into it: several workers, so one plans while another commits;
the id and version probes, so a resend or a stale replaceable never costs a
signature check or a write; and the bisecting insert. The two diverged because
quartz's `LiveEventStore` took the concrete `IngestQueue`, and the OKs and live
fanout ride on it. Quartz's `EventIngest` is the seam now, the pipeline
implements it, and `RELAY_INGEST=queue` keeps the old writer for A/B runs. On
the first 100k of relay.ditto.pub's kind 3s ([ingest-benchmark.md](../ingest-benchmark.md)),
one publisher went from 427 ev/s to 620, with 21% less engine CPU per event.

**Each publish hears exactly one outcome, in the store's words.** A drop the
pipeline decides before the store (stored id, stale version, bad signature) is
answered with the `RejectionReason` the store itself would have given, so a
publisher cannot tell which side decided. A second copy of an event in one
batch follows the copy that is written: `duplicate:` once that one is accepted,
its own failure otherwise, never an `OK true` for an event that was not stored.
A pass that throws answers whatever it had not answered as `Failed`, in a
`finally`, which is what makes "exactly once" hold through a fault.

**A resend is acknowledged without its signature being checked.** The id probe
drops what the store holds before verification, so a forged copy of a stored
event's id hears `OK true duplicate:`. That is a true statement about the id,
and the alternative is a schnorr check per resend on the relay's hottest path:
resends are the common case for a publisher whose OK was late.
The same holds inside one batch with no probe at all: a forged copy that
arrives after the genuine one follows it and hears `duplicate:`.

**What else a publisher can see differently from the queue**, all of it the
pipeline's batching rather than a different rule, and none of it changing what
is stored:

- An older replaceable version in the same batch as a newer one is answered
  `OK false replaced:` and not fanned out; the queue wrote both in turn and
  answered both `OK true`.
- Two workers commit in parallel batches, so one connection's EVENT and the
  kind 5 deleting it can commit in either order: the EVENT may hear
  `blocked: deleted` where the queue accepted it first. The store ends the same.
- An expired event the sweeper has not reached yet, resent in a probed batch,
  hears `OK true duplicate:` (the id is held) where the store would refuse it.
- A publish that races shutdown hears `OK false error: relay shutting down`, as
  quartz's queue answers it.

**The queue in front of the workers is one batch per worker deep for the relay**
(`IngestTuning.queue`), not the mirror's four batches with a 4,096 floor. Every
waiting publish is a parsed event in the heap, up to the relay's message
limit each, and a publisher's own window already buffers what it sends; the
mirror's depth rides out download bursts the relay does not have. At the
defaults that holds 2,000 waiting plus 2,000 in two batches, against 6,096.

**A narrow batch of publishes lingers, bounded and only while it is fed** (`BatchFill`,
`RELAY_INGEST_LINGER_MS`, 20 ms). A worker took what was waiting and wrote it, so a publisher whose
events arrive slower than the store writes got one narrow write per pass: a compressed resend
stream (OkHttp deflating every frame on one thread, ~3,500 ev/s) made ~3,300 writes per 100k at
~31 events each, against ~710 at ~140 uncompressed, and the relay spent ~250 µs an event against
~130, because every write pays the store's per-batch work and a batch under the probe's 128 also
checks every resend's signature. Now a batch that already had events queued behind its first, and
is under half the batch size, waits up to the bound for more; a lone EVENT never waits. Two
simpler stops were measured and dropped. A fixed silence (2 ms, then 5) ended most waits early,
because a stream reaches the channel in clumps 3-10 ms apart: 2 ms kept ~1,700 writes. And no
stop at all cost publishers that each await their OK 22-64%, since they stop sending while the
batch waits: 20 such clients resending ran at ~600 ev/s against ~1,650. So the fill learns
instead, as `ProbeGate` does: each wait is scored by how late into it events still arrived (a
stream ~0.85, waiting publishers ~0.15), an average below one half stops the waiting, and one
eligible batch in 256 waits anyway, so a stream that starts later is noticed. The average falls
slowly (weight 1/8, against a stream's clumps) and rises fast from a sample (1/2). 10 ms reached
~1,160 writes, 20 ms ~740, 50 ms ~470 for little more CPU saved. With more than one worker the fill
is taken in turns, or an idle worker would take the events a waiting one waits for.

**The mirror's two pipelines linger too, and without the learning** (`IngestTuning.patient`,
`SYNC_INGEST_LINGER_MS` 100 ms, `RELAY_MIRROR_INGEST_LINGER_MS` 10 ms). They kept 0 on the belief
that their queues are deep. They are, during a download; caught up, each live event arrived alone
and was written alone, so 100 events a second cost nearly the CPU of 1,000. No publisher waits on
these answers, so nothing stops sending while a batch waits, and the gate that protects publishers
has nothing to learn: a lone event waits as well. The sync's bound is the long one because the wait
happens once, there; the relay's only has to gather the frames of one forwarded batch, which arrive
apart and were being written in pieces. What it costs is the bound itself, added to how late a
mirrored event is seen here. A download pays next to nothing: its batches fill before the bound.
The runs are in [ingest-benchmark.md](../ingest-benchmark.md).

**A copy of what the store just said it holds is answered in the sync** (`SettledIds`). An event is
on several upstreams, so most of what the sync hears it has heard, and each copy took a place in the
queue, a trip over the relay's websocket and an id probe in Vespa to be told `duplicate:`. The
pipeline now remembers the ids the store accepted or called duplicate and answers the next copy
before the queue. The rules it keeps:

- Only the store's own verdict is remembered, so a band is still recorded on something stored.
- A replaceable is remembered by address, not id, so an older version still reaches the store and
  hears `replaced:`, which the healer and the refused-id filter read. `duplicate:` feeds neither.
- Of two versions of one address the newer is kept, whichever worker's answer lands last.
- A deletion forgets what it names, a replaceable named by its id included, and a stored vanish
  forgets everything. So does each delete the retraction audit makes around the pipeline, answered
  or not: another relay may offer that event again, and a lost answer may be a delete that was made.
- `duplicate:` is said of an id, unchecked, so a forged copy must not cost more than its own entry. A
  deletion called duplicate is obeyed only if its id hashes, a vanish called duplicate not at all, and
  an address longer than `MAX_ADDRESS_CHARS` is not kept, since entries are bounded by count.
- An entry lasts ten minutes at most, which bounds what a delete nobody told us of (an operator's,
  the expiry sweep) can hide. After it, the next copy asks the store again.
- As with the probe, a forged copy of a held id hears `duplicate:` unchecked; it is never stored.

It is the sync's alone. The relay's own lanes leave it off: they already share a process with the
store's id probe, and a publisher's resend is one copy, not one per upstream.

## Text a Vespa string field cannot hold is refused, by design

An event whose `content` or a tag value carries a code point Vespa's string
fields refuse (C0 controls other than tab, LF and CR, including the `\b` and
`\f` NIP-01 names as escapes; U+FDD0-U+FDDF; U+xFFFE/U+xFFFF; lone
surrogates) hears `OK false blocked: text carries a code point the engine
cannot store`. The store decides it (`VespaText` in vespa-eventstore); this
relay only relays the answer, and the sync's refusal filter suppresses such an
id like any other refusal.

**This is a policy, not a gap.** Storing these events byte for byte was built
and withdrawn (NosFabrica/vespa-eventstore#215): a second content field,
escaped tag JSON, and still a list of shapes it had to refuse. Against that
cost, the events are vanishingly rare: 0 of 36,000+ sampled from the live relay
(notes and profiles, 2023-2026) and 0 of 10,961 in the staging corpus. NIP-01
lets a relay answer any event `OK false` with its reason. What it gives up is
relay-tester's "Accepts NIP-01 JSON escape sequences" and "Accepts UTF-8
non-characters", whose payloads are exactly these code points. Revisit only
with evidence that real clients send them: the store's `UNSTORABLE_TEXT`
rejection count says.

## One writer: the sync forwards to the relay

**The relay is the only writer, and the sync reaches it as a client.** With both processes
writing one index, every admission check the store makes (dedup, supersession, the NIP-09 and
NIP-62 guards) is query-then-write inside one process's writer lock, and nothing orders the
relay's writes against the sync's: a replaceable published to the relay and the same address
mirrored by the sync can both pass their version check, and a kind 5 stored by one can miss
the event the other is admitting (vespa-eventstore `docs/multi-node-consistency.md`, "Multiple
WRITERS are the threat"). The sync also paid an ingest stack of
its own (feed client, batch handler, trust drainer, keying migration) that the relay already
runs. So the sync keeps everything that only reads (the dedup and version probes, the band
clocks, the audits) and sends its writes over a plain NIP-01 socket (`RelayWriter`). A Nostr
EVENT, rather than a private RPC, so the relay's rules, signature check and live fan-out apply
to mirrored events exactly as to anyone's publish, with no second path to keep in step.

**The mirror lane is chosen by who signed in, not by a port or a header.** `MirrorLane` (a `SignedInLane`)
tags an event when its connection authenticated (NIP-42) as the relay's own key, which only a
process holding `RELAY_NSEC` can do; the tagger runs last in the policy stack, so a refused
event leaves no tag. Tagged events go to a pipeline of their own, so a backfill filling its
queue never makes a client's publish wait. Both processes need the same `RELAY_NSEC`, and the
sync boot reads the relay's NIP-11 `self` and stops on a mismatch: with the wrong key every
write would still be stored, through the publishers' lane, and nothing would say so.

**The AUTH is signed for `RELAY_URL`, whatever the socket dials.** Compose dials
`ws://relay:7777`, and the relay's NIP-42 check reads the AUTH's `relay` tag against its own
addresses. Rewriting the tag on the signing side (`signedFor`) keeps an internal address a sync
setting only. The socket is held open with Quartz's `keepConnected` (amethyst #4591, which replaced a
subscription that matched no event): Quartz drops a relay from its pool once nothing wants it, and
each redial is a new challenge whose first events could beat the AUTH. Those are still written, on the publishers' lane under the same rules, and
counted as `unsignedBatches` — only on an open socket: a batch that finds the relay down sends
nothing on either lane, fails, and withholds its band, so counting it as unsigned (as the writer
once did) reported a lane problem that was an outage.

**A relay that is down is redialled every two seconds, past Quartz's back-off.** That back-off
doubles to five minutes, and a host name that does not resolve goes there at once, as a lapsed
domain would. On compose the relay's name stops resolving while its container is down, so a
relay down for 3.5 minutes was redialled 301 s after the last failed dial, more than a minute
after it was listening again. `RelayWriter.redial` resets the back-off and dials while the
socket is down; the relay is ours, and a dial to it costs a name lookup or a refused connect.

**OKs read back as the store's own outcomes.** The relay answers a store rejection in the
store's words and a duplicate `OK true duplicate:`, so `outcomeOf` maps them back and the
pipeline, the refusal filter and the band gate read a forwarded write as they read a local one.
What may succeed later (`error:`, a `rate-limited:` the stream already waited out,
`auth-required:`, no answer) is `Failed`, never `Rejected`: a `Rejected` id can end up
suppressed, and a `Failed` one only withholds the band, so the walk retries it.

**Protected events are dropped by the sync, not refused by the relay.** The relay refuses each one
(NIP-70), after it was queued and sent. `ProtectedDrops` drops them at submit and, with
`SYNC_REFUSED_DIR` set, remembers the id on the first sight: the refusal is a rule about the event, so a
second download proves nothing. Only an id that hashes to its content is remembered, since a peer can add
the tag to a copy of someone's public event. Replaceables and deletions go on to the relay, which alone
knows whether it holds what they change;
those it refuses are counted with the dropped, by relay and by kind (`protectedBy`), so one community relay
can be told from a little from everywhere. In a batch a protected version contests nothing, like one dated ahead: the relay
may refuse it, and the public version beaten by it would fail with it on every offer.

**Deletes go as a signed ephemeral request** (`MirrorDelete`, kind 29391), because the
retraction audit's delete-by-id has no Nostr command: it removes what an upstream stopped
serving, without the authors' kind 5. The relay answers it in its event-command hook, ahead of
the policies, and only for its own key, a fresh `created_at`, and explicit ids (at most 1,000),
so a request can never stand for the corpus. Ephemeral, so nothing stores it.

**Not `WriterTopology.SINGLE_WRITER`.** With one writer the store's guard-owner cache would be
exact, but the store measured what it buys (vespa-eventstore `benchmark/README.md` §2bb): no
difference on `batchInsert`, −4.5% on per-event inserts, and a one-time exhaustive guard-set
scan before the first insert that grows with the corpus, which at 211M events is a stall, not a
saving. The correctness the single writer brings (one lock ordering every write) comes from the
forwarding alone, so the relay stays on `SHARED_STRICT`.

**A delete counts only when the hook answers it.** A relay that runs no `MirrorDelete` hook (no
`RELAY_NSEC`, or a build before the hook) takes the request for an ordinary ephemeral event and
answers `OK true`, having deleted nothing; the audit used to log the delete as done. The hook now
answers `mirror-delete: N id(s) purged` and the writer accepts nothing else, and the sync refuses
to boot against a relay whose NIP-11 states no `self`.

**The relay's final policy refusals suppress the id, forwarded only.** The refusal filter counted
only the store's permanent answers, so an event over the relay's tag or size limit, or outside its
allow lists, was fetched and forwarded again on every re-fetch and reconcile (1 in 200,000 of the
production slice, all of a write-restricted relay's foreign events). In relay mode those count too
(`PermanentRefusals.isRelayPolicy`), never as a repair; a bad signature, a clock check and
unstorable text stay retryable. Suppression itself stays opt-in (`SYNC_REFUSED_DIR`).

**A future-dated event is refused for now, not for good.** With the relay limiting dates by default
(`REJECT_FUTURE_SECONDS`), what the sync does with that refusal matters. It reads as a verdict, so the band
closes; an `error:` would have held it open until the date came, for a date decades out for ever. The event
is not lost either: a band's edge is never recorded past the clock (`SyncBands.record`), so an event dated
ahead lies above it and every later visit asks for it again until the relay takes it. The refusal filter
would have broken that. `PermanentRefusals` knew the clock check by a sentence quartz's policy does not say,
so two refusals suppressed the id; it now matches the real one, and `EventRangeTest` feeds it what the relay
answers. The other break was the in-batch contest: a future-dated profile beat the current one, was refused,
and left the current one a retryable `Failed`, which holds the band open and repeats while both arrive
together. A version dated ahead of the clock now contests nothing, and both are sent; where the limit is
off, the store picks the newer as it does across batches. The cost is one more fetch and refusal per visit
for each event dated further ahead. A refused kind is final and its id remembered; a negative date is final too,
and lies below the oldest date any walk asks for.

**One back-off, not two.** Forwarding, the sync's ingest no longer yields to `SYNC_PRESSURE_URL`:
the relay's mirror lane yields to the same client reads, measured in-process, and both pausing put
the back-off twice on every batch.

**The relay checks the signatures, the sync only chooses between copies.** Forwarding, the sync
checked every signature and the relay's ingest checked it again (`RelaySession` submits each EVENT
with `skipVerify = false`, on either lane), so a fresh backfill paid each schnorr check twice. Now an
event that nothing else in its batch contests (one version, one copy) goes to the relay with only
its id checked against its content, and the relay's `invalid: bad signature or id` is what the
pipeline hears, tallies as a bad signature and leaves retryable. A contest, two copies of one id or
two versions of one replaceable address, still verifies here: only a verified candidate may beat
another, and the relay cannot choose for us, since it sees only the copy we send. A forged copy
ahead of the genuine one would otherwise be forwarded, refused, and take the genuine copy (answered
as its duplicate) or the older genuine version (answered `replaced:`, and suppressed) with it.
`StoreWriter.checksSignatures` carries the switch; the local writer says no, since the store holds
unsigned rumors by design. Local mode is unchanged.

**Forwarding is the only mode.** `SYNC_INGEST=local` stayed the default while relay mode proved
itself, which left the race above open on every deployment that did not opt in. It is gone: the
sync always opens its store read-only and writes through `RelayWriter`, `RELAY_NSEC` is required
there, and a deployment still setting `SYNC_INGEST=local` stops at boot with the reason rather
than quietly changing who writes. What only local mode needed went with it: the sync's own strict
`VESPA_FEED_BATCH` read, its feed compression and batching in compose (it sends no documents; its
get by id and visits still read through `VESPA_FEED_URLS`), and the switch that let its ingest
yield to `/pressure`. `StoreWriter.local` stays, because the relay's own pipelines write through
it. Measured before the switch, on 200k production events, forwarding cost 20-26% of a fresh
backfill's throughput; see "The writer sends a whole batch at once" below for where it goes.

**Only the writer deploys, and the key is watched past the boot.** With the sync read-only, its
boot deploy (`AUTO_DEPLOY`) lost its reason, which was that its writes were the ones a drifted
schema dropped, and kept a hazard: a package deploys whole, so a sync of another build would
replace the relay's schema and the relay's writes would be refused until its next boot. The sync
now waits for an application to serve (the store's `SchemaDeploy.AWAIT`, `/ApplicationStatus`
on the query endpoint, up to 10 minutes) and never deploys. Its key check gave up after a minute so a relay
that is down does not hold the mirror's reads; but the relay signs in any key and only its own
takes the mirror lane, so a relay that came up afterwards with another key took every write on the
publishers' lane with `signedIn` true and nothing flagged (reproduced against a real socket). The
boot now leaves a watch behind (`watchRelayKey`, every 30s until the relay answers once) that stops
the process with the boot's own refusal.

**The deploy modes are the store's; which failures to survive is ours.** The
relay's compare, deploy on a difference and wait for every service, and the
sync's wait for someone else's deploy, were built here on the engine's
deployer. They are the store's `deploySchema(IF_CHANGED)` and `AWAIT` now. The
relay still calls the deploy itself, before `open(schema = NEVER)`, for the two
pieces the store leaves to its caller: a `SchemaDeployException` whose
`serving` is true is logged and survived, since yesterday's schema still
serves, and an unchanged package's convergence wait runs beside the next boot
steps and is awaited before the first write.

**A batch's signatures may be checked on several threads, never decided on them.**
With one publish worker, verifying batch N+1 cannot overlap anything, and the
checks are about 12% of a fresh batch. `RELAY_INGEST_VERIFY_THREADS` checks the
one candidate per contest that the in-order loop always checks first (an id's
first copy whose id hashes, a replaceable address's newest version) ahead, in
parallel, and leaves every decision to that loop, so a later copy or an older
version is checked only if the loop gets to it, as before, and no answer moves.
It defaults to `1` because it is not measured, and because the turn-gate arm
(overlapping admit with commit) measured no better than one worker on a box
where Vespa shares the cores: the extra threads may only take Vespa's CPU.

**The writer sends a whole batch at once.** Measured on the 200k slice with a batch-size histogram,
the mirror lane's writes averaged about 290 events, not the 43 an earlier reading of the store's
`BatchInsert` activity counter suggested: that counter counts work inside the store (about 398k
documents for 200k events), not the batches handed to it. Batches under 16 events, where the store
leaves its bulk path, carried 0.3% of events. What held batches at 290 was the writer's window:
`publishStream`'s window is per `batchInsert` call, each sync worker writes one batch per call, so
Quartz's default 512 kept two workers to about 1,000 in flight. `RelayWriter.IN_FLIGHT` is 2,000,
which at the default 1,000-event batch sends the whole batch: lane batches average about 550, and
the backfill ran 11% faster (177 s to 157 s, alternated A/B on fresh volumes) on 5% less CPU. The
same runs' profile put the forwarding hop itself (websocket framing and parsing the EVENTs) at about
12% of the relay's CPU; the rest is building and sending Vespa documents, which local writes paid too.

**An ephemeral event is answered once it is verified, apart from its batch's write.** The store accepts an
ephemeral kind with no write (`EventAdmission.localOutcome`, quartz's STORE-W03), but it skips its lock only
for a batch with nothing else in it, so a NIP-46 request batched with one note waited for that note's
write, and under a feed block heard its `error:` and was never fanned out
(`IngestEphemeralDecouplingTest`, `EphemeralFeedBlockTest`). `acceptEphemeral` now answers each one
`Accepted` after `admit` and the parse audit, with every check they apply, and hands the store only the
rest. Only for a writer that says it answers ephemerals unwritten (`StoreWriter.acceptsEphemeralUnwritten`):
the sync's `RelayWriter` forwards them, and the relay it writes to fans them out. The store no longer sees
these events, so its own outcome tally (`/pulse.json`'s admission outcomes) stops counting them.

**A blocked author's ids are kept, not only the author.** NIP-77 reconciles ids, and an id says nothing
of who signed it, so a sync that knew only the banned pubkey would still list and download every event
to learn whose it was. The refused-id filters could not answer either: they need two downloads per id,
and they answer after the ids went over the wire. So the relay writes each (id, `created_at`, kind)
to `BlockedLedger` before the erase, and `BlockedIndex` adds them to the set the reconcile compares:
the fingerprints agree and nothing is listed. The order matters both ways: recorded before erased, and
the store read before the ledger, so an id moving from one to the other is seen in at least one.

**The relay's records are synced to the device; the sync's are not.** The relay erases next, so an id
still in the page cache at a power cut is gone from both, and the sync downloads it again. What the sync
records or copies it can learn again, and it records one id at a time on the ingest path.

**The ledger is files, not Vespa documents.** Keeping the ids in Vespa would keep most of what the ban
was meant to free, and the relay is the index's only writer. One append-only file per author, day and
writer needs no lock between the two processes, answers a window by reading only its days, and makes
an unban one rename. Only the download side reads it: `UpstreamPush` has no events to send for those
ids, and `RetractionAudit` must not take them for ours: it reads the ledger only to skip the by-id fetch.

**A lookup among a relay's ids builds only those.** An audit that reads by the relay's list asks which of
at most 100,000 ids we hold. `BlockedIndex` answered by building every remembered id in the window and then
filtering: 47.6 million objects, 6.4 GB, on one of three threads at once, for one author with 11.9 million notes
erased, and the sync died within a minute of every boot
([#410](https://github.com/NosFabrica/vespa-relay/issues/410)). `BlockedLedger.among` tests each entry's first
eight bytes where they lie and encodes only the ids asked for. `RetractionAudit` asks the same way. The store
answers first and only what it lacks is looked for, since a lookup reads the ledger from end to end, 256 KB at a
time: a spammer's busiest day is a file of hundreds of megabytes. `entriesFor` still builds its window, which the
pager first cuts to its target by a count that includes the ledger.

**Two nodes copy the ledger over HTTP, not over a shared filesystem.** One directory for both processes
forces them onto one node where storage is node-local. The files are append-only, so a file's length says
how much of it a copy has: the relay serves a manifest (each author, its ban's id, its bytes), and a copy
that is behind posts its lengths by day and is sent the rest. Three choices in it:

- *Auth is NIP-98 with the relay's own key.* The sync already holds it to write, so there is no new
  secret, and a port exposed by mistake serves nobody. The signed url is checked against the request's
  `Host`, since inside a cluster only the caller knows the name it dialled.
- *An unban is an author missing from a ledger that still has its id.* Each ban has an id of its own, so
  an unban and a new ban between two polls is seen too. A manifest with another ledger's id comes from a
  relay that lost its directory: it unblocks nobody, because nothing can rebuild the ids.
- *The ids the sync learns do not go back.* The relay refuses that author's writes anyway.

A copy can be one poll behind, so an id erased since is downloaded once, dropped and recorded. Waiting
for a fresh copy inside every reconcile window would cost a request per window to save that.

**Ids stamped more than a day ahead are not kept.** A file is one day, and the author chooses the stamps,
so keeping them would let one author fill the volume with files. No walk asks for those times.

**What a peer offers of a blocked author is verified before it is remembered.** An event claiming the
blocked pubkey and someone else's id would otherwise make that other event count as held for good.

## The publisher lane: a write lane for named keys

**A third lane, chosen by the sign-in like the mirror's** ([issue 401](https://github.com/NosFabrica/vespa-relay/issues/401)).
Brainstorm's server publishes an account's score cards here, ~187,000 events at a time. On the clients' lane it
filled the queue every client shares and backed off for nobody; on the mirror lane it would have needed
`RELAY_NSEC`, which also signs `MirrorDelete`. `RELAY_PUBLISHER_PUBKEYS` gives a key of its own a queue and nothing
else. `MirrorLane` and `PublisherLane` are the two `SignedInLane`s, so the tag, its claim and what a refusal leaves
behind are one piece of code. A connection signed in as a listed key and as the relay's is the mirror's, and the
publisher's tagger skips what the mirror's tagged: a tag nobody claims would stay in the map for good.

**It takes turns with the sync by the store's locks, with nothing added here.** The store's two write mutexes
(`WriteLocks`) are fair, so two lanes with writes waiting alternate and neither can starve the other. They also
overlap less than "one write at a time" suggests: a batch of cards (30382) takes the trust gate alone, so plain notes
do not wait for it on a lock at all, only for Vespa's CPU.

**It yields to slow reads, and not to clients' publishes.** The reads' back-off is the mirror lane's own, at the same
`SERVING_PRESSURE_THRESHOLD_MS`: a capped delay per batch (2 s), never a pause, because the publisher reconnects after
30 s without an `OK`. Yielding to clients' publishes too was built and measured (each batch waiting up to 1 s for their
lane to empty) and dropped. Twenty clients that each await their `OK` never leave that lane empty, so every batch paid
the cap: 40,000 cards took 127 s against 34 s on the clients' lane, with an `OK` 40 s late. And it bought little: with
no yield at all a client's note already waits a fifth of what it does when the cards share its lane
([the numbers](../ingest-benchmark.md#the-publisher-lane-beside-clients)).

**The batch is 2,000, twice the other lanes'.** A set of one observer's cards is one card per subject, so there is
nothing to merge across it: every card is one update of its own subject's reputation. What a commit shares is its fixed
part (the crash marker, the guards, the lock), and the store already applies a commit's reputation in one pass, so
taking more of the set per commit is how to do the set together. 4,096 measured no reliable gain over
it, and doubles the longest gap between `OK`s, which on a store a few times slower is what a publisher's timeout counts.

**No bound of its own on unanswered publishes.** The lane's queue (one batch per worker, and its megabytes) already
holds back a connection that outruns it, and the only connections it can hold back are other listed ones. Which lane a
publisher is on is in the relay's log: the boot line, `first event submitted`, and `relay: publisher lane ingest …` in
trouble.
