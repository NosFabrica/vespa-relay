# Instrumentation

Moved from AGENTS.md on 2026-09-04, unchanged. This is the long form of the AGENTS.md section "Instrumentation".

## Instrumentation — use it before theorising

Most of this exists because something was diagnosed wrongly from inference.
Reach for it first.

- **health line** (once a minute) — heap, ingest queue depth vs capacity, ev/s
  IN and OUT of the ingest queue, relays transferring, connected, fatal count,
  events lost to store errors. A full queue and an empty queue are opposite
  diagnoses that look identical everywhere else — and so are the two FULL
  ones, which is why the line names the workers in a batch and the age of the
  oldest when it says `wedged`. The rate is a pair for the same reason: `0
  ev/s` on a full queue was the drain alone, and it reads the same for a store
  that has stopped answering and for a fan-out that has gone quiet. The `in`
  half (`arrivingPerSec` on the page, `IngestPipeline.submitted` differenced)
  is what tells them apart.
- **`relay: publish ingest …`, `relay: mirror lane ingest …`, `relay: publisher lane ingest …`** (once a minute,
  the relay, only in trouble): a write lane that is `wedged`, lost a worker, has
  held one batch for a minute, or lost events to the store since the last line.
  A full queue alone is not trouble. Silence means every lane writes. The publisher
  lane exists only while `RELAY_PUBLISHER_PUBKEYS` lists a key: its boot line says how
  many, and `boot: … relay: publisher lane: first event submitted` that a publisher's
  sign-in reached it. Without that line its events are on the clients' lane.
- **`boot:` lines** (stderr, both processes) — `boot: +NNNms <step>`, the
  milliseconds since the OS started the process, at every step a boot waits
  on: settings read, Vespa serving the schema, store open, the relay accepting
  connections, the sync hearing its relay's key, its pages bound, its engine and
  the monitor started, and each ingest lane's first event submitted and stored.
  The two processes share the clock's origin rule, so `docker logs -t` of both
  interleave into one timeline. A restart that is slow names its slow step here;
  `docs/operations.md`, "Boot", has what each one measured.
- **`SYNC_WIRE_LOG`** — `sent` logs every REQ/CLOSE; `full` adds every message
  received. Empty still logs `NOTICE`, `CLOSED` and failed sends, which are the
  relay explaining itself. It lowers quartz's log floor itself, because
  `QUARTZ_LOG_LEVEL=WARN` would otherwise silently discard its own output.
- **`SYNC_STREAMS`** — run one stream alone, so a measurement isn't three
  streams competing for one socket budget, heap and ingest queue.
- **`ingest stages`** — per-stage timing (`dedup`, `write`, `proj.fetch`,
  `proj.write`, `versions`, plus the router's own `verify` and `dedup.pre`).
  This is what identified a projection read-back as 90% of ingest. Signature
  verification was NOT on this line for as long as it existed, so "is verify
  the limit?" was a question no instrument here could answer; anything else
  added to the ingest path belongs on it for the same reason.
- **`store` on `/stats.json`, and the `store call SLOW` lines beside the health
  line** — WHICH store calls this process has outstanding right now, WHO asked
  for each, and WHAT it asked for. Reach for it the moment `oldestBatchSec`,
  `wedged` or a full ingest queue is on screen: those say a worker has been
  inside a batch pass for 794 seconds and cannot say which of the pass's three
  store calls it is in — the id probe, the version probe and the write go to
  three different engine paths with three different remedies. `caller` is this
  router's own subsystem names (`ingest.dedup`, `ingest.versions`,
  `ingest.write`, `visit.negentropy`, `heal.resolve`, `audit.retraction`,
  `push.upstream`, `monitor.verdicts`, `monitor.publish`, `source.relayLists`,
  `health.verdictSupply`),
  each greppable straight back to the line that makes the call; `callers` rolls
  the same names up into issued/answered/failed/cancelled/outstanding, which is
  the only thing in this repository that can answer *whose requests are filling
  the engine's queue*; `ages` bands the outstanding set so a busy router and a
  wedged one are different shapes rather than one number. `outstandingAtIssue`
  is the client half of *slow store or long queue* — the store's own request
  dispatcher is 1,024 wide, far above anything this router runs, so a slow call
  issued with a handful outstanding did not wait on our side of the wire.
  `slowAfterSec` is the router's own slow bound, published so the page marks a
  row where the log names one. **The live half is one partition three ways** —
  `outstanding`, the callers' shares of it, and the age bands all come off ONE
  read of the outstanding set, so they close exactly and the card reports it
  when they do not; the lifetime counters beside them (`issued`, `returned`,
  `failed`, `cancelled`) are a rate and agree with the live count only once the
  router goes quiet.
  See `StoreCalls`. **Do not wait for `bottleneck` to agree with it**: measured
  against a deliberately frozen store (`docker pause vespa` under a live
  mirror), three store calls had been hung for 74 seconds while `bottleneck`
  still read `mixed` — which the card draws as "keeping up — nothing here is
  the constraint". That is honest as far as it goes, since the queue was not
  full and `wedged` needs ten minutes of every worker held; it is also the
  whole blind spot this section fills, and the `store call SLOW` lines were
  already naming the calls a minute in.
  **Two halves of it are NOT ours to publish and want a store
  change**: an `X-Caller` header on the wire, and a server-side service-start
  timestamp — `VespaHttp` builds its own OkHttp client with no header or
  interceptor seam, so neither is reachable from this repository.
- **the abort partition on the visits row, and the `visit … aborted` lines
  beside it** — WHY visits are ending early, which on a mirror that has stopped
  converging is the only question. `abortedVisits` is a total and unactionable
  on its own; the nine counters that split it (`abortedAuthRequired`,
  `abortedClosed`, `abortedQuiet`, `abortedUnreachable`, `abortedUnpageable`,
  `abortedGaveUp`, `abortedFailed`, `abortedBackpressured`, `abortedUnstored`) sum back to it
  exactly, and each has a different remedy — a key the relay accepts, its own
  CLOSED sentence read, a slower revisit, nothing at all. Read
  `abortedBackpressured` and `abortedUnstored` FIRST, with `visitsHeldByIngest` and
  `walksPausedByIngest` (walks that waited out the queue and resumed) beside it: they are
  about this mirror's ingest queue and store rather than about any relay, and before they
  existed their share sat inside `Quiet` and `Unpageable` — 90% of all aborts
  on staging, blamed on relays that were fine. Reach for it the moment `contentViaOutbox`
  stops reconciling: 92.5% aborting says the resync cannot converge, and only
  the split says what would fix it. The log half is one line per
  (stream, relay, reason) per half hour, carrying the ask and — where the relay
  explained itself — the sentence, which the counters cannot hold and
  `SYNC_WIRE_LOG` could only give you for every relay at once. See
  `VisitAborts` and `RelayComplaints`. `narrowedRelays` beside them is not a
  fault: it counts relays that have told us how wide a filter they take, and
  each one is a relay that could never finish an ask before.
- **`negentropyDrops` on the mirror's progress document, and the `could not
  reconcile (…)` lines** — WHY a negentropy window failed. quartz types the
  failure (`NegentropySyncException.failure`) and carries how the socket ended:
  a close frame from the relay with its code and reason, our own close with the
  reason we gave (`released`, or quartz's own pool reasons), or a transport
  failure with its exception, plus the largest and the last frame we had sent
  on that socket. Every failed window's line carries that, the NEG-MSG rounds
  the window completed and our own count for the window; the document counts the
  same causes per cause and per (relay, cause), one count per socket end however
  many windows it failed, with the range of largest-sent sizes per cause, so a day of it says whether the drops are the relay's close
  codes, ours, or the network, and whether size predicts them. It only
  measures. Read it before proposing a fix for the drops (#324).
- **the `prime relays` table on the mirror's page** — TWO AXES, and reading
  either one alone is how this table was wrong first. `syncStatus` is the PAST
  (`notStarted` / `paging` / `complete` / `refused`); `behind` is the PRESENT —
  how old the newest event we hold from that pair is, bucketed `current` /
  `today` / `thisWeek` / `older` / `nothing`. **`complete` says the past below
  is settled and says nothing at all about whether we are current**, so a pair
  that is complete with a dead tail and nothing since last week is a worse
  finding than one still paging and live — and the first version ranked them
  the other way round, green chip at the bottom of the sort. The `fault` mark
  and the row order now span both: a refusal, a pair never reached, or one that
  is cold with NO TAIL watching it. A cold pair that IS tailed is excluded on
  purpose — something is listening, so what is old is the relay's content and
  not our copy of it, and without that exclusion every low-traffic relay on the
  roster would sit in the fault band forever and retire the mark. The third
  reading is the TERMS a relay serves us on, both of which were measured and
  invisible per relay: the monitor's signed NIP-77 verdict (`negentropy` —
  against a `false` relay a `paging` row can never settle by itself, which is a
  configuration question rather than a puzzle) and the filter width its own
  refusal taught us (`kindCap`), beside the relay's own sentence.
- **`unwatched`, on that same table** — the pairs this mirror syncs that our own
  monitor holds no current verdict about. Not a relay reading at all: it is the
  monitor's config and the streams describing different sets of relays, which
  they can, because `monitor.conf` is a separate declaration from `sync.conf` and
  neither names anything in the other — every url the monitor derives becomes a
  signed public claim, so nothing is inherited. Zero
  is healthy. Anything else is quiet damage: `negentropy` and the fold read as
  unmeasured for those relays (a legal third state, so nothing else complains),
  and a stream whose `relaySource` is a verdict query loses them at the next
  rebuild. The card names it only when it is non-zero. READ THE COUNT, not the
  rows: it is taken over every pair, while an unwatched row ranks below
  `behindSec` and a current one can fall past the row cut — a cold relay is that
  pair's problem, an unwatched one is the config's, and the fix is in
  monitor.conf rather than in any row. A url a stream pins in its own `urls`
  never counts: it bypasses the verdicts by an operator's decision, and
  monitor.conf has no syntax that could name it.
- **…and the same table's per-relay reading** — WHERE EACH RELAY STANDS,
  which everything else the mirror publishes is an aggregate over. `roster`
  counts them, the coverage card charts their bands folded per stream, and the
  in-flight tables name the handful a worker is holding this instant — so *is
  this relay synced*, the question an operator actually arrives with and
  usually about ONE relay, could be answered only while that relay was being
  visited. Four answers per (relay, stream) pair: `complete` (every band
  settled, with the last reconcile's age), `paging` (still walking back — watch
  `coveredFrom`, which not moving between two polls IS the finding),
  `refused` (visited, no band written, with the reason and the relay's own
  sentence) and `notStarted`. **The last two are the pair that could not be
  told apart before**: both are the same absence in the band file, they are
  opposite findings, and the coverage card can draw neither because its
  denominator is *relays this stream has touched*. Worst first, the status
  counts published whole even when the row list is cut, and `settled/asks` on a
  `paging` row because a unit owes one ask per bound provider and the status
  alone covers 39-of-40 and 1-of-40 the same way. **The page is not where ONE
  relay is looked up** — that is `jq` over `/stats.json`, which carries the same
  rows; the table's job is what is wrong on this mirror. See
  `RelayStatusReport`.
- **`RelayReachLiveProbe`** — the same question asked of a LIST of relays
  ahead of the deployment: dial each, send the real ask, print the ending, the
  relay's own sentence, whether our AUTH was accepted, and the width it will
  take. This is what turned #185's four log-derived lists into per-relay
  verdicts in one run, and its `-DreachNoAuth=true` control arm is the only
  thing that can price the NIP-42 responder — thirteen relays flip from
  `AUTH_REQUIRED` to serving when it is attached. Reach for it before believing
  any claim of the form *the router cannot read these relays*: a production log
  shows a relay's FIRST word, and for an auth-gated relay that word is always
  `auth-required:` whether or not the AUTH that follows gets us in.
- **`MonitorProfileProbe`** — where a monitor sweep's dial budget goes. It
  re-signs a corpus of kind-30166 records (production's, pulled off the relay
  by `relay/tools/fetch-verdicts.mjs`) into an in-memory store, runs one sweep through `AliasMonitor.runPass`, and
  reports per pass the wall clock, the permits each stage held (sampled off the
  progress rows), every page by what came back and how long it took, the
  quartz reason on each silent page, and the urls grouped by their page
  sequence (`cn` is a connect failure then an idle window). `-DprofileHosts`
  samples whole servers, `-DprofileCold=true` strips every verdict, and
  `grades.tsv` is what two builds are compared on. It found the reconnect
  backoff costing most of every pass; reach for it before a theory about why a
  sweep is slow. No Tor, so `.onion` urls are left out.
- **`MonitorStressProbe`** — what a hostile corpus does to a sweep. It runs the whole
  `MonitorEngine` over a fleet on loopback whose behaviour is in the name it is dialled
  under, and reports the grade each behaviour earned beside the permits it held. The
  honest relays and the hostile ones are two processes: in one, a flooding relay starved
  the honest ones inside the fleet, which read as the monitor's fault. No TLS and no Tor.
- **`MonitorSoakProbe`** — what one sweep cannot show: a grade that should have changed
  and did not, and a url dialled again and again. The same fleet, changing between
  sweeps, behind a writer that refuses what the serving relay refuses.
- **`MonitorFaultProbe`** — what a fault on our own side costs a sweep. It restarts the
  monitor, hangs or fails the store, or takes the network away in the middle of a pass, and
  reports the grades that sweep renewed and how long until every one was right and fresh.
- **paging progress** — percentage and ETA measured on the *time axis*, because
  a paged fetch has no event denominator. Its predecessor computed
  `downloaded/downloaded` and printed `100%, ETA ~0:00` for hours.
- **a probe pass's position** (`measuring`) — `attempted of toProbe unit(s)`,
  with `quietForSec` beside it once nothing has ended for a while, which the
  page draws as "nothing finished for …". READ THE UNIT: the stability gate and
  the fitness pass count a `url`, the fold a `host`, the alias source a
  `source`, and the fitness pass's WRITE phase a `verdict` — it re-arms when it
  stops dialling and starts writing, because it writes more than it dialled (a
  folded or already-inconsistent url is graded without a socket). One position
  for both sat full at the dial count for the whole write with `quietForSec`
  climbing: measured on a live stack at 2016 of 2016 for six minutes while the
  writes went on, which is the shape of a wedge and was a healthy pass.
- **`sharedHosts` on the fitness row** — the last sweep's census of servers
  graded `prime` under more than one url, each url beside the fold's word on it
  (`alias`, `canonical`, `distinct`, `stale`, `none`). `unproven` counts the
  servers with two or more prime urls the fold has not measured as their own
  relays, and should be zero: fitness grades one undecided url per server
  (`waitingOnFold` counts the rest). #258 was found by grouping 39,557 raw
  records by hand; this is that grouping, published every sweep. During a boot
  that retracts stale grades the same row reads `retiring` with a `verdict`
  position, where it used to sit at `starting` for the whole walk.
  `pendingWrites` beside them counts earned verdicts and withdrawals the store
  has not taken; they are replayed every five minutes (`retrying writes` on the
  row), so a number that stays up means the store is refusing this monitor's
  writes, and the signed records lag the roster until it drains.
- **The ingest benchmark** ([ingest-benchmark.md](ingest-benchmark.md)) — how fast a real
  corpus gets in, through the relay's wire (`amy publish --file` against a booted relay) and
  through the mirror's pipeline (`CorpusIngestBench`), on one slice, one empty Vespa per arm,
  one table: ev/s, MB/s, the OKs by kind, OK latency, and CPU per event on each side.
  `relay/tools/ingest-bench/bench.sh NAME [VAR=value …]`. Reach for it before changing a
  batch size, a worker count or anything on the write path; `IngestCostBench` below prices one
  event by its verdict, this prices a workload.
- **An allocation profile** — where a process's garbage comes from, by owning frame. JFR on the
  running JVM, `jcmd <pid> JFR.start settings=profile filename=x.jfr` and `JFR.stop`, under a
  workload you can repeat: the ingest benchmark's slice for writes, `relay/tools/read-mix.mjs`
  (seeded, so two builds get the same queries) for reads, a slice pulled off the live relay with
  `relay/tools/fetch-slice.mjs`. `jfr view allocation-by-site` names the JDK frame only; group
  `jfr print --events jdk.ObjectAllocationSample` by the first frame in our own or a library's
  package. Total bytes come from `jdk.ThreadAllocationStatistics` differenced across the
  recording, pauses and causes from `jdk.GarbageCollection`, and `-Xlog:gc*` on the command line
  says the same in the log. The signature to look for first is `G1 Humongous Allocation`: one
  array past half a G1 region (1 MiB at 2 MiB regions), a whole response or a batch body held as
  a string, each starting a concurrent cycle. What it found on 2026-10-26, and the fixes, are in
  vespa-eventstore's `benchmark/README.md`, "Allocation and GC on a production corpus".
- **`McpLiveProbe`** — the Relay MCP on the wire against a running relay over a real
  store: both protocol eras (a 2026-07-28 discover and search with no initialize, and the
  `-32022` refusal of a version it does not speak), every search shape, the observer as hex,
  npub and URL, the events read by id and pointer, people by name, the export line for line
  against the websocket's REQ (plain and gzipped), every grouping and guard, the slots
  (each held by an export read slowly, then one call and one export more, on the URL those
  exports count against), an npub no 10040 names answered empty with the reason, the read-only
  refusal, and with `-DmcpLiveDeep=true` the 20,000-hit ranked reads. About 70 checks; it only
  reads. Pointed at an ingress that routes only `/mcp` to the MCP process (as
  search.brainstorm.world does), the base's websocket is the writable serving relay: the
  probe then skips the read-only refusal, saying so, and publishes nothing. Through such an
  ingress a slow reader's export can also sit whole in socket buffers (loopback autotunes
  them to 32 MB), freeing its slot early; use a kind of large events (`-DmcpLiveKind=30023`)
  so the held exports outgrow them. The local setup it was written against: a Vespa (`docker run -d --memory 6g -p
  127.0.0.1:8080:8080 -p 127.0.0.1:19071:19071 vespaengine/vespa:8.763.13`), a writing relay
  (`./gradlew :relay:installDist`, then `relay/build/install/vespa-relay/bin/vespa-relay`
  with `RELAY_PORT=7777 AUTO_DEPLOY=true MAX_CONTENT_LENGTH=10485760`), a corpus read off
  `wss://search.brainstorm.world` through `observer:<House>` with the House's 10040 and its
  rank service's 30382 cards for the sampled authors, published into it, and a second relay
  on the same Vespa as the chart runs it (`RELAY_PORT=7778 RELAY_READ_ONLY=true
  MCP_ENABLED=true MAX_LIMIT=20000 DEFAULT_LIMIT=500`). Every call names its lens, through
  `/mcp/<npub>` of `-DmcpLiveObserver` (the House by default) or an `observer:` token, since the
  server has no default; a bare `/mcp` read naming none is checked to be refused.
  `./gradlew :relay:probe --tests '*McpLiveProbe*' -DmcpLiveUrl=http://localhost:7778
  -DmcpLiveVespa=http://localhost:8080 -i`. What that run found is in
  [decisions/mcp.md](decisions/mcp.md).
- **`DeepRerankCostBench`** — what a ranked page costs at several `ranking.rerankCount`
  depths, timed against the engine directly (no relay), and how far each depth's order
  departs from the profile's. Pair it with the content node's CPU (`/proc/<proton pid>/stat`
  on the host) to price the depth. `-DdeepRerankBench=<vespa url> -DdeepRerankObserver=<hex>
  -DdeepRerankService=<its rank service> -DdeepRerankWord=a -DdeepRerankKinds=30023
  -DdeepRerankLimit=20000 -DdeepRerankDepths=1000,5000,20000`.
- **`IngestCostBench`** — what one arriving event costs ingest, split by the
  verdict it ends on, end to end through the real pipeline against a real
  Vespa. It lives in `:ingest` with the pipeline it measures. Skipped unless
  `BENCH_VESPA_URL` names a live engine:
  `BENCH_VESPA_URL=http://localhost:8080 BENCH_N=20000 ./gradlew :ingest:probe
  --tests '*IngestCostBench*' -PtestHeap=6g -i`.

  **`-PtestHeap` is not optional at six figures.** The probe task takes Gradle's
  512m default, and a `BENCH_N=100000` corpus — the events, plus a `NostrSignerSync`
  per author — is several GB. It is opt-in rather than the default because no
  unit test needs it and every CI box would pay for it.

  **Standing a Vespa up for it, on a machine that is not the deployment.** The
  compose service is enough (`VESPA_MEM_LIMIT=9g docker compose up -d vespa`;
  the committed 34g default is a limit sized for the real host and a small box
  will not honour it). Do NOT wait on its healthcheck first: that check requires
  a search returning a content node, a content node requires a deployed
  application package, and nothing deploys one until the relay boots or the
  store's `autoDeploy` runs — so a bare `up vespa` sits at `health: starting`
  forever while the container logs `No response / error from config server. This
  is normal before an application package is deployed.` The bench bootstraps
  itself (`VespaEventStore.open(autoDeploy = true)` → `deployIfAbsent`, which
  deploys AND waits for serving), so just run it and let it deploy — but WAIT FOR
  THE CONFIG SERVER FIRST. `deployIfAbsent` gives up after two minutes, and a
  container still booting eats that whole budget, so the bench throws before
  printing a single line (and a grep for `COST-BENCH` shows an empty file and a
  clean exit code, which reads like a bench that ran and found nothing):
  `until curl -sS http://localhost:19071/state/v1/health | grep -q '"code" : "up"'; do sleep 5; done`

  Measured on a 4-core box sharing its cores with the engine, 72k-doc corpus,
  20k-event batches — the ratios are what travel, not the absolute times:

  | arriving event | µs/event, probe off → on | where it goes |
  |---|---:|---|
  | fresh (written) | 508 | `write` 73%, `verify` 12% |
  | duplicate | 66 → 17, 35 → 11 | `verify` was 2/3 of it; gone |
  | stale replaceable | 130 → 40, 68 → 34 | `versions`+`verify` were 75%; gone |
  | newer replaceable (written) | 778 | `write` 66%; the probe is ~6% overhead |

  Each pair is interleaved, so a warming engine cannot be read as a difference
  between arms. **Verification is not a rounding error** — 12% of a fresh batch,
  two thirds of a duplicate one — and it costs ~70-95µs in situ against ~48µs
  isolated, because the router competes with Vespa for the same cores.

  The asymmetry is the thing to understand before touching either probe: on a
  stream that mostly REJECTS, both probes are worth 2-4x; on one that mostly
  ACCEPTS they are duplicated work the store will redo, and the version probe
  costs ~6%. Which regime a deployment is in is not knowable here and changes
  over a backfill's life, so `ProbeGate` measures it instead of anyone
  declaring it. The break-evens its thresholds come from: ~35% duplicates for
  the id probe (10-23µs/id against the ~44µs a drop saves), ~20% stale for the
  version probe (21-29µs against ~110).

  **EVERY ROW ABOVE IS A PURE BATCH, AND A MIRROR NEVER SEES ONE.** They price
  one verdict at a time, and the omission matters more than the numbers do: a
  100%-duplicate batch is dropped whole by the probe, so it never reaches the
  write and never takes the writer lock. A real batch carries a couple of
  percent that must be written, and that is where the lock is. At
  `BENCH_N=100000` on the same 4-core box, the `98% dup / 2% fresh` arm:

  | batch | us/event, probe off -> on |
  |---|---:|
  | 100% duplicate | 37 -> 11 (**3.3x**) |
  | 98% duplicate / 2% fresh | 48 -> 46 (**1.04x**) |

  **At a mirror's real mix the id probe is worth a few percent, not 3.3x**, and
  the mix costs 2.4x what its parts predict (0.98 x 11 + 0.02 x 349 = 19us
  against 46 measured). Neither is a slow stage. Both are batch COMPOSITION.

  ### Survivors per lock hold is what decides ingest throughput

  The store takes ONE writer mutex for the whole of `commit`, so commits never
  run in parallel however many ingest workers exist - more workers only lengthen
  the queue for it. What a lock hold is worth is how many surviving events it
  writes, and that is `batchSize x (1 - dropRate)`. At 98% dropped, a 512-event
  batch carries **ten**. The `98/2 shape sweep` arm - same work, three shapes:

  | `concurrency x batch` | real batchSize | commits for 100k | survivors each | us/event | ev/s |
  |---|---:|---:|---:|---:|---:|
  | `8 x 1024` | **512** | 195 | ~10 | 150 | 6,685 |
  | `2 x 8192` | 8192 | 12 | ~164 | **17** | **60,492** |
  | `1 x 16384` | 16384 | 6 | ~328 | 18 | 56,439 |

  Reproduced on an independent run against a fresh Vespa: 5,778 / 53,030 /
  50,886 ev/s. Unlike the burst sweep above, this ordering does NOT flip — the
  9x is the finding it looks like.

  **9x, on identical work, from shape alone.** The eight-worker row spent
  `lock.ingest.wait 99.1s` of aggregate thread time across a 15s wall - each
  worker queued ~12.4 of 15 seconds - to perform `write 0.2s` of writing.
  Concurrency past 1-2 buys nothing once batches are wide, exactly as a
  serializing mutex predicts; width is the whole lever.

  **And the configured batch is not the batch.** `capacity = (batch * 4)
  .coerceIn(4096, MAX_INBOUND_QUEUE)`, then `batchSize = min(batch, capacity /
  workers)` - so at eight workers `SYNC_INGEST_BATCH=1024` yields 512, and no
  setting can exceed 2048. `MAX_INBOUND_QUEUE` was sized for MEMORY ("16k events
  is a few hundred MB") and now binds write efficiency too: one constant, two
  unrelated concerns.

  ### …and on an all-fresh burst, shape does not matter at all

  The row above is a mirror's steady state. A sudden burst of genuinely NEW
  events is the opposite regime, and the same three shapes over 100k fresh
  events answer it flatly:

  | `concurrency x batch` | ev/s, order UP | ev/s, order DOWN |
  |---|---:|---:|
  | `8 x 1024` | 2,405 | **2,337** |
  | `2 x 8192` | **2,858** | 2,307 |
  | `1 x 16384` | 2,375 | 2,092 |

  **The two orders disagree about which shape wins, and that IS the result.**
  Every arm writes another 100k documents, so a later shape meets a bigger
  index; run one order only and that drift is indistinguishable from an effect
  of width — which is how a first pass produced an "if anything decreasing with
  width" reading that does not survive. Ascending, `2 x 8192` wins; descending,
  `8 x 1024` does. A rank order that flips when you reverse the arms is noise
  and corpus growth, not shape. **On an all-fresh burst, pipeline shape does not
  move throughput**: everything sits at 2.1-2.9k ev/s.

  The one signal that does survive both passes is small and points the other
  way: `1 x 16384` is last in each, including the descending pass where it ran
  FIRST against the smallest corpus. A single worker cannot overlap anything —
  its verify and `dedup.pre` sit in series with its own write — which is the
  mechanism that predicts exactly that. It is 1-10%, and the reason to prefer
  two workers over one.

  In every row `write`
  is 96-99% of `hold`: the lock is held essentially the whole wall clock, and
  essentially all of that holding is the write itself. There is no non-write
  time inside the lock to reclaim, so **removing or striping the writer mutex
  cannot make a burst faster** — a burst is engine-bound, and the feed client
  already pipelines 32 connections inside a single `putAll`.

  The eight-worker row is the cleanest proof: `lock.ingest.wait 243.9s` across a
  37.6s wall — each worker queued ~30 of 37.6 seconds — for the SAME throughput
  as one worker that waits for nothing. **Contention here is a symptom, not a
  cause**; the workers are queueing for a resource that is already saturated.
  Read `lock.*.wait` against `write`/`hold` before concluding a lock is a
  bottleneck, or the 98/2 and burst rows look identical and are opposites.

  Two things follow. Wider batches are safe for bursts as well as 9x better for
  the steady state — the 6% here is inside the noise of a shared box. And if a
  burst must be absorbed FASTER, the lever is the feed client or Vespa, not the
  router's pipeline: `VESPA_FEED_CONNECTIONS` / `VESPA_FEED_STREAMS` /
  `VESPA_FEED_INFLIGHT_FACTOR`, and `VespaFeed.statusLine()` — acks, inflight
  window, latency, exceptions, already computed and never printed by the router
  — is the instrument that says whether the client is throttling itself or the
  engine is pushing back. Nothing here can tell those apart today.

  What a burst still costs is not throughput but STARVATION: for its ~40s every
  other writer in the process (verdict edits, the healer, the sweep) queues on
  that same mutex, which is what `EDIT_DEADLINE_MS` was written for. This bench
  runs no other writers, so it does not measure that; `lock.gate.wait` during a
  burst is the number nobody has.

  ### What staging said when it ran, and what the bench could not have known

  Deployed at `concurrency=2, batch=8192` against the real store (~200M docs, 67
  concurrent visits, negentropy reads on the same engine), ingest **oscillates
  between ~11,400 ev/s and 136** with the queue pinned at its ceiling. Two
  numbers matter and neither survives a 500k-document bench:

  - **Absolute throughput does not transfer.** A 98/2 batch of 8192 takes ~0.16s
    here and tens of seconds there. Dedup cost scales with the INDEX, and the
    bench's corpus is ~400x smaller. Use the bench for ratios between shapes,
    never for what a batch costs.
  - **The accepted fraction is not a constant.** Lifetime it is 2.1%, but over
    one two-minute window it was **21.5%** — and throughput fell with it,
    because writes dominate the moment they stop being rare. "98/2" is an
    average, not a workload.

  That floor is what re-derived [WEDGE_AFTER_MS]: at 136 ev/s two workers on
  8192-event batches take 120 seconds, which was the whole threshold. It is ten
  minutes now, and the lesson generalises — **a threshold derived from a bench
  corpus is a guess about production until production runs it.**

  The operator-level fix needs no code: `SYNC_INGEST_CONCURRENCY=2
  SYNC_INGEST_BATCH=8192`. **The formula was deliberately NOT changed**, because
  widening batches is not free in the other direction: every other writer - the
  monitor's verdict edits, the healer, the sweep - queues on that same mutex,
  and `RelayVerdictRecord.EDIT_DEADLINE_MS` exists because they already wait
  "~10s per 20k-event batch, several deep under load". Wider batches make ingest
  faster and that tail longer. Measure both before moving the default.

