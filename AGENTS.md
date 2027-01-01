# Working on vespa-relay

A Nostr relay with trust-ranked NIP-50 search: quartz's protocol engine
(`RelayServerBase`) over a [vespa-eventstore](https://github.com/NosFabrica/vespa-eventstore)
store, plus a router that mirrors events from upstream relays into the same
store. Seven Gradle modules, JVM only (toolchain 25, run on JDK 27 in the image), three processes:

- `:relay` — the serving side. `RelayMain` is its entrypoint.
- `:sync` — the mirror, its own process so it restarts without the relay or
  Vespa noticing. It writes nothing itself: the store opens read-only, and every
  write goes to the relay. Operators know the subsystem as the router
  (`sync.conf`, the `router:` log prefix).
- `:monitor` — the measuring plane, the third process (`MonitorMain`,
  `monitor.conf`): the alias fold, the consistency gate and the fitness grades,
  signed onto kind-30166 records and written through the relay like the mirror's
  events. The two never depend on each other: the mirror reads the records back
  from the store, from the signers `verdictsFrom` names, and that is all either
  knows of the other.
- `:common` — only what the serving relay also reads (`RelayIdentity`,
  `StoreCalls`, `QuartzLogLevel`, `fmtDuration`, `ServingPressure`). Never
  quartz's relay client, never Ktor.
- `:ingest` — the write path all three processes share: `IngestPipeline`,
  `StoreWriter`, `StoreProbes`, `MirrorDelete`, `RefusalSink`. Sits above `:common`
  and opens no socket. It is how `:relay` writes its publishes the way it writes
  the mirror's downloads (`RELAY_INGEST`).
- `:peers` — how this deployment talks to other relays, shared by the two
  client-side processes: `PeerClient`, `RelaySockets`, `RelayWriter`,
  `AuthGate` (which relays its NIP-42 responder answers), `RelayVerdictRecord` and the `Verdict` vocabulary, the fold's read side
  (`fold/`), `RelayDiscovery`, `RouterConfig`, `Processors`. Sits above `:ingest`. `:relay` never
  depends on it outside its tests.
- `:web` — every `.html`, `.js` and `.css` in the repo and the Ktor scaffolding
  that serves them. Depends on Ktor and kotlinx.serialization, nothing of ours.

The rule between them: engines produce documents, `:web` renders them, and the
seam is `/stats.json` — and `/pulse.json`, whose builder is in `:common` for
the same reason (`NoBrowserFilesInEngineModulesTest`). `:web` also owns the
admin gate on `/pulse.json` (`AdminGate`, `Nip98AdminGate`, `AdminSessions`),
which is why it depends on quartz: verifying an `Authorization` header belongs
beside the routes it protects, and the dependency can only run one way — Ktor
must never reach `:common`.

No page here carries inline code: every script is a file under `web/`
(`app.js`, `stats/page.js`, `trust/page.js`, `observers/page.js`,
`pulse/page.js`), and no markup carries an `on…=` handler (a failed picture is
`data-broken`, `shared/broken.js`). Every page is served under
`script-src 'self'` (`PAGE_CONTENT_SECURITY_POLICY` in `installPageDefaults`;
pulse's own stricter one also refuses inline style). Putting inline code back
would not fail loudly; the page would just stop working, in a browser only, so
`PageSecurityTest`, `PulseSiteTest` and `broken.test.mjs` fail the build
instead, and `csp.probe.mjs` shows it in Chromium. One `stats.html`
serves the relay, the mirror and the monitor, each panel guarded on the section
it reads, and every reference it makes is document-relative (`./web/…`,
`stats.json`; `paths.test.mjs`) so it mounts behind `/sync/` or `/monitor/`.

## Commands

```bash
./gradlew build                    # compile + test + spotless check, all modules
./gradlew :relay:test              # the serving side
./gradlew :sync:test               # the mirror plane
./gradlew :monitor:test            # the fold, the consistency gate, the grades
./gradlew :ingest:test             # the write path
./gradlew :peers:test              # the plumbing, the verdict record, the glossary
./gradlew :sync:test --tests "*SyncBands*"
./gradlew spotlessApply            # fix formatting; the pre-commit hook runs spotlessCheck
./gradlew :relay:run               # the relay, locally (needs a Vespa at VESPA_URL)
./gradlew -PvespaEventStoreDir=../vespa-eventstore build   # against a local store checkout instead of the pin
./gradlew -PquartzDir=../quartz build                      # against a local quartz; needs its Android SDK (sdk.dir in its local.properties)
./gradlew :sync:run                # the router, locally (adds SYNC_CONFIG_FILE)
./gradlew :web:jsTest              # the web UI's own tests (plain node, no deps)
node web/src/test/js/run.mjs       # the same suite, run directly
./gradlew :web:jsLint :web:jsTypes # ESLint (undefined, unused) and tsc --checkJs over the pages; npm installs them at web/package-lock.json's pins

node web/src/test/browser/csp.probe.mjs   # Chromium; the other browser probes are in docs/probes.md
tools/contract-it.sh               # the built image on a real Vespa, held to RelayContractIT
tools/address-keys-it.sh           # the same stack, moved to address keys by vespa-address-keys, the relay killed on the way
tools/compaction-it.sh             # the same stack, compacted by vespa-compaction under load; NODES=2 loses a node on the way

# A sandbox may ship docker with no daemon.
DOCKER_MIN_API_VERSION=1.24 dockerd > /tmp/dockerd.log 2>&1 &

docker compose up -d --build relay            # the usual dev loop (serving only)
cp sync.conf.example sync.conf && cp monitor.conf.example monitor.conf
SYNC_CONFIG_LOCAL=./sync.conf MONITOR_CONFIG_LOCAL=./monitor.conf \
  docker compose --profile sync up -d --build                 # with the mirror and the monitor
docker compose --profile onion up -d          # with the relay's own .onion
docker compose --profile sync restart sync    # new sync.conf, relay and monitor untouched
docker compose --profile sync restart monitor # new monitor.conf, relay and mirror untouched
docker compose logs relay --since 5m
docker compose logs sync --since 5m
docker compose logs monitor --since 5m
```

The live probes and benches (`src/probe`, compiled by `check`, run only by
`./gradlew :<module>:probe --tests '…'` with a `-D` switch each) are
[docs/probes.md](docs/probes.md).

Bumping `vespaEventStore` is not done until the store's own integration gate
has run against the pinned commit; the relay's tests use `InMemoryEventIndex`
and cannot see a Vespa-only regression. A bump also rewrites the checksums in
`gradle/verification-metadata.xml`; the steps are in
[docs/decisions/dependency-pins.md](docs/decisions/dependency-pins.md).

```bash
git clone https://github.com/NosFabrica/vespa-eventstore && cd vespa-eventstore
git checkout <the pinned commit>
TESTCONTAINERS_RYUK_DISABLED=true ./gradlew :benchmark:test -Pintegration --no-daemon
```

Git hooks are installed by the build: pre-commit runs `spotlessCheck`, pre-push
runs `check` (the tests, `archTest`, `jsTest`, `jsLint` and `jsTypes`). Run `spotlessApply` before committing.
Compiler warnings are errors, main and test sources alike; `-PwarningsAsErrors=false`
turns that off locally while iterating (the pre-push hook turns it back on).

## Layout

All modules share the `com.nosfabrica.vespa.relay` package root, and every
package below it belongs to exactly one module, so a package name says which
module holds the file. The root package itself holds the three entrypoints and
nothing else. `ModuleBoundariesTest` (in `:common`, beside the other guards that
read the checkout rather than run it) fails the build on both, on a dependency
that points the wrong way along the include order, on one nothing imports,
on Ktor or the store crossing the `/stats.json` seam, and on a main source
importing the store's `engine` off its list (`ENGINE_ALLOWED`, which only shrinks). Which
decisions file explains which package is [docs/layout.md](docs/layout.md).

```
common/…/relay/
  identity/                   RelayIdentity (RELAY_NSEC: NIP-11 self, NIP-42, NIP-66 monitor) and PubKeys,
                              every pubkey setting (npub only, no bare hex) + adminPubkeysFromEnv;
                              every process reads RELAY_NSEC and RELAY_ADMIN_PUBKEYS, so one parser each
  blocked/                    BlockedLedger (BLOCKED_IDS_DIR: banned authors and their erased ids, shared by relay and sync, or copied: LedgerManifest)
  pressure/ServingPressure.kt EWMA of client read latency, served on GET /pressure
  pulse/                      PulseDocument (the store's own counters as GET /pulse.json), StoreTraffic, PulseSettings
                              (PULSE_* parsing, the fail-closed admin check); here because every process
                              opens a store, and because :web must not depend on one
  store/, util/               StoreTopology, StoreCalls (the outstanding store calls); QuartzLogLevel (QUARTZ_LOG_LEVEL), fmtDuration, BootClock,
                              Guards (shutdownStep, repeatEvery), StatusRollup
  (test) arch/                the guards that read the checkout: ModuleBoundariesTest, the browser-file
                              rule, the probe-switch list. They run in `:common:archTest`, not `test`, and
                              that task declares the whole tree as an input (`./gradlew archTest`)
ingest/…/relay/
  ingest/                     IngestPipeline (the relay's write path, as quartz's EventIngest: its publishes, the
                              mirror lane and the publisher lane; the sync runs one ahead of its RelayWriter, the only way it writes) over
                              BatchAdmission (dedup, supersession, signatures; DropProbes), BatchWrite, Answers, IngestTally, StoreWriter,
                              StoreProbes, BatchFill, BisectingInsert, BadSignatures (which relay sent them), ProbeGate, ProbeTrouble, ParseAudit, IngestHealth, refused/ (the RefusalSink a process plugs in)
peers/…/relay/
  peers/                      PeerClient (websocket client, 4,096-socket dispatcher, cached bounded DNS, Tor, NIP-42 behind AuthGate), RelaySockets,
                              RelayVerdictRecord (reads and publishes verdicts) + VerdictCodec + Verdict + RelayFacts (the 30166 contract),
                              RecordEdits (its read-modify-write), SweepRecords (our records, walked once a sweep), RelayDiscovery,
                              RelayUrlCache, TorTransport (SYNC_TOR_SOCKS, SYNC_TOR_CONNECT_TIMEOUT_SECONDS),
                              RelayWriter, IngestTarget (the relay dial and its NIP-11 key check, for both client processes),
                              BlockedIdsPoller (SYNC_BLOCKED_IDS_URL: the sync's copy of the ban ledger)
  config/                     RouterConfig, RelaySourceConfig, RouterConfigLoader (`sync.conf`, HOCON: StreamParser, RelaySourceParser, FilterParser),
                              MonitorConfigLoader (monitor.conf, the monitor process's)
  fold/                       FoldReading, RelayAliases, ServerIndex, StoredFold: the duplicate-url fold as 30166
                              records state it, read by the mirror's roster and the monitor's passes alike
  progress/                   Processors, StatusVocabulary (resources/glossary/{shared,mirror,monitor}.json: the glossary per plane)
monitor/…/relay/
  MonitorMain.kt              entrypoint (MONITOR_*, monitor.conf); its own PeerClient and RelayWriter
monitor/…/relay/monitor/
  MonitorEngine, AliasMonitor, CandidateSet, MonitorStatus   the plane, its clock and fast lane, the candidate set, its /stats.json
  AliasProbe, ShapeLadder                                    the probe every pass asks through, and the shapes it asks
  AliasFolding, HostFold, HostDials, FoldWriter, FoldCooldowns, UndecidedHosts   which urls are one server: the pass, one host's decision, its dials, its writes, the hosts left undecided
  DialGate                                                   dials in flight, one gate per transport
  SiteBudget                                                 what one domain's unheard dials may cost a pass; siteOf
  ConsistencyPass, RelayConsistency, FitnessPass, RelayCompliance   the stability gate, and the grade the roster selects on
  FitnessSlices                                              the part of a fitness run judged and written on its own
  SilentWalks                                                the relays the gate just waited out, handed to fitness so it need not
  FitnessDial, NegOpen, FitnessGrades   one url's dial, its NIP-77 question, and what the answers earn
  FitnessBatch, FitnessWrites, DeferralBackoff, FitnessReport, FitnessRetirement   the pass's guards, writes, backoff, log lines, boot retirement
  ReachabilityProbe, Silence, RelayDocument   what a quiet socket said (quartz's Unreachability: what may be published), NIP-11
sync/…/relay/
  SyncMain.kt                 entrypoint; the root package holds this and nothing else
  sync/                       SyncSettings (the boot's environment), SyncEngine (wiring) and HealthLine (the health line), VisitPool
                              (the mirror: queue, permits, a visit's order), CatchUp (the walk; StallPager pauses it on our own
                              full queue), AuditRunner, VisitIntake, IngestAcks (a walk's verdicts), RosterFeed, TailBook (live tails), PoolStatus (what the page reads), VisitQueue,
                              VisitAborts, RelayComplaints, RelayPages, FilterWidths, RosterBuilder, RetractionAudit,
                              NegentropyPager (SYNC_NEG_PAGE_TARGET; WindowSync one window on the wire, ListedWindow the relay's list first, OwedIds, WindowSize, DenseDrain), SweepState, SyncBands (SYNC_STATE_FILE; AskLedger
                              its audit clocks and standing verdicts, SyncBandsFormat its bytes),
                              LensWaivers (read anonymously; `include:spam` learned from a refusal naming it, AUTH only on one that does not or an EOSE `auth` hint; `peers` forces it per url),
                              ShrinkGuard (no delete or push on a reconciled set that shrank past belief),
                              PersistedJsonState (the state files' durable write),
                              UpstreamPush, BlockedIndex (a blocked author's ids count as held), PressurePoller (SYNC_PRESSURE_URL), RouterTuning, PoolLimits, heal/, refused/ (RefusedIds, its CuckooFilter)
  status/                     StreamPhases, SyncProgress, SyncStatus (the mirror's /stats.json on SYNC_STATUS_PORT),
                              SyncCoverageReport, RelayStatusReport, GaugeSeries, AuthorCoverage (/coverage/<pubkey>,
                              what the search page asks about a reader's own posts)
relay/…/relay/
  RelayMain.kt                entrypoint: named boot steps, and the shutdown hook that undoes them
  boot/                       BootSettings (readSettings parses everything before the network; refuses to boot if SYNC_CONFIG*
                              is set), WriteLanes (the publish, mirror and publisher pipelines), BackgroundWork, Serving
  server/config/              EnvSettings (`env.intOr(...)`, grep for it; the engine's limits, ALLOW_PUBKEYS and the rest
                              of the serving policy), RelaySettings (RELAY_URL + RELAY_HTTP_URL read once, NIP-11, stats
                              intervals, state files), RelayAddresses (RELAY_ONION_HOSTNAME_FILE)
  server/                     NostrRelayServer, LensRequiredPolicy (REQUIRE_READ_LENS), MultiAddressAuthPolicy, EventRangePolicy (NIP-01's kinds and dates), ProtectedEventAnswer (NIP-70), PublishSlots (PUBLISH_IN_FLIGHT_PER_CONNECTION), SignedInLane (MirrorLane, and PublisherLane: RELAY_PUBLISHER_PUBKEYS), TrustNotice, TrustDocument (/trust.json),
                              SearchGate (SEARCH_CONCURRENCY_PER_CONNECTION), ReplayGate + Turns (REPLAY_CONCURRENCY, REPLAY_LARGE_CONCURRENCY, REPLAY_QUEUE, SEARCH_CONCURRENCY), HttpServer, RelayInfo (RELAY_NAME), RelayIcon
                              (RELAY_ICON), ConnectionLimits (what one connection and all of them may hold), NegSessions (what all open NEG sessions may hold), NativeWebSocket (Netty, with InboundFrameDecoder and EventLoopSessions), HttpRelayRoutes (quartz's HttpRelayHandler) + HttpRelayGate (HTTP_RELAY*: NIP-FE, a client frame POSTed to /), Nip86Route, OpenRankingRoutes (ORE_ENABLED: ORE-05 POST /search/pubkeys, the backend Brainstorm's server proxies),
                              BanListFile, BlockedIdsSite (BLOCKED_IDS_PORT: the ban ledger over HTTP, the relay's own key only), ConnectionCountListener (LOG_CONNECTIONS), StoreGatePolicy (RELAY_WRITE_GATE, RELAY_READ_FLOOR_PERCENT: what is refused while Vespa reloads), ReadOnlyPolicy (RELAY_READ_ONLY: every EVENT refused;
                              config/ReadOnlySettings turns off what writes)
  mcp/                        the Relay MCP (MCP_ENABLED; docs/decisions/mcp.md): RelayMcp (the wiring, and a tool's run), McpProtocol (the JSON-RPC
                              envelope, tools/list), McpTool, CallSlots (who may run now, and what one turned away reads), TrustGap (why an observer ranks nothing), McpEras (2026-07-28 per request or the 2025 versions, headers against body), McpRoutes (POST /mcp, /mcp/{npub}, GET /mcp/server-card), ExportRoute (GET /mcp/search) + ExportLink (its URL, written and read), McpMetadata (serverInfo and the card, off the root server.json, the MCP Registry entry), EventsSearch, EventsCount,
                              EventsTools (what the tools share), AnswerFit (rows cut to the answer's budget), FilterTally, EventsGet (events_get: ids and pointers to whole events and their replies), PeopleFind (people_find, the store's
                              profile search), AgentQuery (observer resolution, kind:), Prefixes (a prefix that cannot be read is refused), TimeBounds, Nip19, Spellings (the forms a tag value is asked in), SearchBox (query.js ported; its parity
                              fixture is web/src/test/js/fixtures/query-parity.json), SessionReads (every read a relay session),
                              EventRows, EventFields (a row's `fields`, by kind; ListItem and ListHeader), Excerpts (a row's text cut around the words), AuthorProfiles + AuthorNames (display names kept ten minutes), EventGroupings (group_by's guards over StatsVespa), ToolArgs, ToolOutputs (each tool's outputSchema), Slots (the client,
                              server, deep and export permits, held while a read runs on), ExportPages (a newest-first export a page at a time)
  maintenance/                SchemaDeploy (the every-boot schema deploy), ExpirationSweeper, BanSweeper (a NIP-86 ban's background erase), TrustReconcile (TRUST_RECONCILE_ON_START), FtsReindex (REINDEX_FTS_ON_START, REINDEX_FTS_KINDS),
                              AddressKeyMove (ADDRESS_KEYS_FILE: the move vespa-address-keys asks for) + AddressKeysMain, CompactionMain and BesideRelay (the commands run beside the relay),
                              OrphanScoreSweep (SWEEP_ORPHAN_SCORES_ON_START), TrustVerify (VERIFY_TRUST_ON_START),
                              RelayProfile, StatsYql / StatsVespa /
                              StatsRollup (STATS_INTERVAL_SECONDS, STATS_ALL_TIME_AUTHORS) + StatsCensus (the store counted by kind, a month at a time) + StatsActivity (its time series), StatsSection (a section's status), StatsReads
web/…/relay/web/
  StatusSite, CachedPages, WebAssets, PageIcon, StatsSnapshot   the page routes, cache, /web assets, icon, document
  PubkeyDocument, PageSyncUrl  a per-pubkey JSON route any origin may read; the search page's <meta name="sync-url">
  resources/index.html        the search UI; its styles are web/app.css, its behaviour resources/web/ (app.js, signin.js,
                              owngroups.js, observerpicker.js, urlstate.js, searchfield.js, answers.js (one ask, drawn),
                              pager.js over paging.js, scores.js, export.js, feed.js, entity.js, related.js, readiness.js, cards/, shared/ — shared/asks.js and shared/lens.js first)
  resources/stats.html        the one status page (web/stats/page.js); web/relay/, web/sync/ and web/monitor/ hold each plane's cards
  resources/observer_stats.html   an operator diagnostic with its own relay client (web/observers/)
web/src/test/js/              the plain-node suite (run.mjs); web/src/test/browser/ holds the Chromium probes
relay/tools/                  fetch-corpus.mjs and fetch-observer-corpus.mjs pull a corpus off the live relay, fetch-slice.mjs
                              one kind mix of it, fetch-verdicts.mjs its monitor's 30166 records; relay-fleet.mjs is a loopback fleet of honest and hostile relays for MonitorStressProbe; read-mix.mjs is a seeded client read load; nipfe-e2e.mjs
                              drives NIP-FE against a running relay, every answer checked against its socket;
                              live-feeds.mjs ramps open {kinds:[1],limit:1} feeds under a publisher, and live-bench/ boots the relay
                              under it to read CPU, memory, churn, stalled clients and a JFR profile (docs/live-feeds.md);
                              readonly-ramp.mjs ramps held feeds against a relay that serves people, publishing nothing;
                              nostr-sign.mjs is the BIP-340 signer the publishing tools share
tor/                          both torrcs, publish-onion.sh, onion.extra.conf.example
tools/                        record-cds-classlists.sh re-records relay/, sync/ and monitor/cds.classlist, the classes the image archives
```

`docs/configuration.md` documents every environment variable (`.env.example`
is the copyable start), `docs/router.md` the two config files' format,
`docs/migrations.md` the schema changes a store bump can need on a cluster that
already holds data, `docs/upgrading.md` what an operator does and sees moving to a release, `docs/search-latency.md` what a search costs, and `docs/live-feeds.md` what holding open feeds costs.

## How the router works

`SyncEngine` mirrors upstream events into the store. Its env vars are `SYNC_*`
(a pre-rename `ROUTER_*` spelling is refused at boot); the monitor is a process
of its own and reads `MONITOR_*`, so a `sync.conf` change is `restart sync` and a
`monitor.conf` change `restart monitor`, never a relay outage. The long form
is [docs/router-internals.md](docs/router-internals.md); the config format is
[docs/router.md](docs/router.md).

- **Streams.** A `streams { }` block names a filter, a direction (`down`
  mirrors in; `up` pushes out through `UpstreamPush`) and where its relays come
  from: declared in `urls`, or discovered through `relaySource` entries
  (`select` scans over stored 10002/10040 lists, or a verdict query
  `filter = { "kinds": [30166], "#l": ["prime"] }`), permitted by `gatedBy`,
  forbidden by `exclude`. A `filter { }` block is a NIP-01 filter (`ids` and
  `authors` are raw hex). No stream declares a transport; the re-check clocks
  are `negentropySyncThePastSeconds` and `refetchThePastSeconds`, and a
  retracting stream sets `deleteMissing` scoped by `ownedKinds`.
- **Bands.** `SyncBands` (`SYNC_STATE_FILE`) records the `created_at` span
  already walked per (stream, filter, relay), per kind, so a re-run asks only
  outside it. The arithmetic is quartz's `SyncCoverage`; fix band behaviour
  upstream. A completed reconcile records `reconciledThrough`; an empty page
  records nothing, except that a drained walk of a closed window (an `until`)
  records the whole window for every kind it asked (`withDrainedWindow`).
- **The visit pool.** `VisitPool` walks declared and discovered relays the same
  way: a rotating queue of (relay, stream) units worked by a fixed set of
  workers. A visit pages forward from the band's edge, audits the past by
  negentropy when due, drains queued heals, then leaves a live tail, closed and
  revisited after `SILENCE_CLOSE_MS` (15 minutes) without an event. One
  unclean ask ends the visit, except a walk our full ingest queue silenced,
  which waits for it and resumes; `VisitAborts` partitions why, `RelayComplaints`
  keeps the relay's sentence, `FilterWidths` narrows an ask refused for width,
  and an ask refused twice as policy (`StandingRefusal`) is skipped as
  unreadable for a day, counted under `cannotRun`.
  `.onion` urls go through Tor (`SYNC_TOR_SOCKS`, `SYNC_TOR_MAX_SOCKETS`,
  `SYNC_TOR_ALL`), gated separately (`DialGate`).
- **The monitor.** Its own process and config file (`MonitorMain`,
  `MONITOR_CONFIG_FILE`, `monitor.conf`; a `MONITOR_*` variable or a
  `monitor { }` block aimed at the sync stops the sync's boot). It names the
  relay lists it scans and nothing else, because every derived url becomes a
  signed public claim; `MonitorConfigLoader.fromEnv` reads it, refuses one
  with no `sources`, and `sources = []` is how you measure nothing on purpose. With
  no config at all the process says so and exits 0. `unwatched` on the mirror's
  `/stats.json` counts the pairs the two files have drifted apart on.
  `AliasMonitor` runs three passes in order over
  the candidate set (`CandidateSet`): the fold (`same-as`), the stability gate
  (`self-consistent`), then `FitnessPass`, which grades what survives with a
  NIP-32 label `["l","prime","relay.fitness",…]` (or `dead`) beside `pageable`,
  `compliant` and `nip77`. A url the fold has not decided waits behind one
  stand-in per server (`RelayAliases.heldForFold`), so a server is graded and
  rostered once until the fold says its paths are distinct. All ride one signed kind-30166 record per url, so
  `RecordEdits.edit` is a read-modify-write: every pass runs on `AliasMonitor`'s one scheduler coroutine, and `edit` throws on an overlap.
  A verdict ages on its own stamp (`DEFAULT_TTL_SECONDS`) and on a rules epoch
  (`FOLD_EPOCH`, `CONSISTENCY_EPOCH`, `FITNESS_EPOCH`: bump one in the same
  commit as the rule it versions). No pass may join on its slowest url; every
  dial runs under `AliasProbe.deadlineMs`, holding a dial permit only while it dials; the pre-probe, the
  name lookup, the NIP-11 document and each standing read run under clocks of their own.
- **The roster.** `RosterBuilder` reads the verdicts back (a plain store read;
  the mirror never calls into `:monitor`) and decides which (relay, stream)
  units exist and what each asks. `RelayStatusReport` says where each prime
  relay stands, per stream.

## Instrumentation

Reach for these before forming a theory. The long form, with what each one
measured, is [docs/instrumentation.md](docs/instrumentation.md); what each
operator page shows and why is
[docs/operator-pages.md](docs/operator-pages.md).

- `boot: +NNNms <step>` lines on stderr, every process: where a restart's
  seconds went, from settings read to the first event stored.
- The health line, once a minute: heap, ingest queue depth against capacity,
  ev/s in and out, relays transferring, fatals, events lost to store errors,
  `wedged` with the oldest batch's age. The relay prints its lanes' only while
  one is in trouble.
- `/stats.json` and `/stats.html` on the relay, the mirror (`SYNC_STATUS_PORT`,
  7778) and the monitor; `/observer_stats.html` and `/pressure` on the relay.
  One relay is looked up with `jq` over the document, not on the page.
- `/pulse.json` and `/pulse.html` (`PULSE_PORT` / `SYNC_PULSE_PORT`, off by
  default) — WHERE THE STORE'S RESOURCES GO, live off the store's own counters:
  engine time by the activity that spent it, calls per document, matched
  against served per rank profile, admission outcomes over their denominator,
  and lock wait split by WHAT EACH WAITER WAS BEHIND. ADMINISTRATORS ONLY —
  NIP-98 against `RELAY_ADMIN_PUBKEYS`, a signature traded for a short session
  cookie, and a port set with no admin keys stops the boot. It is the one
  non-public page here: with `PULSE_CLIENT_DETAIL` it names the observer lenses
  and search terms driving the load and quotes slow queries. Read it with a
  NIP-07 extension in a browser, or sign a kind-27235 token for a script.
- The progress document (`SyncProgress`): each stream's phase and clock,
  `roster`/`tails`, the in-flight legs, every running pass.
- `negentropyDrops` on the progress document and the `could not reconcile (…)` lines: who ended a
  negentropy socket (the relay's close code, our own close and its reason, the transport), and the
  largest frame we had sent on it (`NegentropyDrops`, off quartz's typed `NegentropySyncException`;
  one count per socket end).
- `store` on `/stats.json` and the `store call SLOW` lines: which store calls
  are outstanding, whose, how old (`StoreCalls`). Do not wait for `bottleneck`.
- The abort partition on the visits row (`abortedAuthRequired`, `abortedClosed`,
  `abortedQuiet`, `abortedUnreachable`, `abortedUnpageable`, `abortedGaveUp`,
  `abortedFailed`, `abortedBackpressured`, `abortedUnstored`) and the `visit …
  aborted` lines beside it. Read `abortedBackpressured`, `abortedUnstored`,
  `visitsHeldByIngest` and `walksPausedByIngest` first: they are about this
  mirror's ingest and store, not about any relay.
- The `prime relays` table: `syncStatus` is the past, `behind` the present,
  `kindCap` and `negentropy` the terms the relay serves us on, and `unwatched`
  the pairs this mirror syncs that our own monitor grades nothing about — a
  config question (monitor.conf against sync.conf), never a relay one.
- `ingest stages`: per-stage timing (`dedup`, `write`, `proj.fetch`,
  `proj.write`, `versions`, `verify`, `dedup.pre`).
- Log prefixes: `router:` (the sync; the monitor prints `monitor:`), `store call SLOW`, `visit … aborted`,
  `could not derive <label>` when a discovery source fails. `SYNC_WIRE_LOG`
  (`sent` / `full`; empty still logs `NOTICE` and `CLOSED`), `SYNC_STREAMS` to
  run one stream alone, `QUARTZ_LOG_LEVEL`.
- `protectedNotMirrored` and `protectedBy` on the `ingest` processor: the NIP-70 events the mirror did not bring, by relay and by kind.
- `rejections.badSignatureBy` on the `ingest` processor and the `router: bad signature x… from …` lines: which
  relay sent events whose id or signature did not check, which check failed, and one event id to fetch.
- The probes ([docs/probes.md](docs/probes.md)): `RelayReachLiveProbe` before believing "the router cannot
  read these relays", `AliasFoldLiveProbe` before believing a fold verdict,
  `IngestCostBench` for what an event costs ingest (`SYNC_INGEST_CONCURRENCY`
  and `SYNC_INGEST_BATCH` are the levers; `VESPA_FEED_CONNECTIONS`,
  `VESPA_FEED_STREAMS`, `VESPA_FEED_INFLIGHT_FACTOR` are the store's).

## Conventions

**Comments are short, and the code carries the meaning.** A KDoc is one to
three lines: what the thing is, and the one constraint a reader would otherwise
get wrong. An inline comment marks a non-obvious invariant or ordering, in one
or two lines, and nothing else. No history ("this used to be…"), no measured
numbers, no capitalised emphasis, no ellipsis continuations between blocks. If
a block needs a paragraph to explain, extract a named function or constant
instead. The history and the measurements go to `docs/decisions/`, one short
paragraph per decision, and to commit messages; `git log -L` finds the rest.
`VisitPool.kt` is the reference for the register.

**Tests assert the property, not the implementation.** A test that names the
property survives a wholesale replacement of the mechanism; one that encodes
the implementation's own opinion of itself passes while shipping the bug.
Wait for a condition, or run on an injected clock (`runTest`), never for a sleep
to have been long enough. What several modules' tests build on is a test fixture
(`ingest/src/testFixtures`); what one module's do is a file beside them.

**A period knob says what it repeats and over which ground, and names the
transport only where the transport is the distinction.** `refreshSeconds`,
`sweepSeconds`, `fastLaneSeconds` name a job; `negentropySyncThePastSeconds`
and `refetchThePastSeconds` are one job over two mechanisms, chosen per relay
by the monitor's `nip77` verdict. Renames go through `syncEnv(new, *legacy)`
for env vars and a boot warning for config keys, never silently.

**A configured component must never be silently inert.** If a flag needs
something else to be true, make it true and say so.

**What is not ours goes upstream.** Before writing protocol code, search
quartz; before writing YQL or naming a Vespa schema field or rank profile,
search vespa-eventstore. A local copy of an upstream behaviour carries a
one-line KDoc pointer to the upstream change that retires it ("Remove when
quartz …"). What stays here is deployment: thresholds, what to publish, env
vars, wiring.

**Don't publish claims you can't support.** Negative NIP-66 records are signed
and public; `Unreachability.proves()` stays quiet on an unknown failure, because
silence costs a retry and being wrong costs a false statement about someone
else's server.

## Traps

One line each; the evidence is in [docs/traps.md](docs/traps.md).

- A relay's sentence arrives on a connection listener after the refusal ends the walk: read `PagedFetchResult.message` first; `RelayComplaints.awaitSince` gives a NOTICE-only refusal 250ms.
- A fallback that returns a count cannot tell empty from refused: `WindowSync.page` returns `PagedFetchResult`, guarded on `refusedOutright`.
- A fix to the filter has to reach every path that sends it; `FilterWidths` is built once in `SyncEngine`, and `ClientWindowSync` takes it with no default.
- A completeness number needs the denominator the work uses: `RelayStatusReport` joins on the unit's owed asks (`RosterBuilder.UnitAsks.identity`), not on the bands present.
- `SCAN_PAGE` (10,000) must stay under the deployed `maxHits` / `VESPA_UNBOUNDED_HITS`, or every discovery pass fails with "could not derive".
- The sync's websocket readers are virtual threads, which `jcmd <pid> Thread.print` does not list; `jcmd <pid> Thread.dump_to_file -format=json <file>` does.
- A malformed NIP-77 frame wedged the relay until kmp-negentropy 1.3.0; were it back, `jcmd <pid> Thread.print` shows it in `MessageConsumer.decodeVarInt`.
- Bounds per connection do not bound the process: whatever a client can make the relay hold (answers unread, commands waiting, a pong, a declared length) counts against a process budget too (`ProcessBudget`).
- A backticked test name with a non-ASCII character crashes the compiler once its body builds a lambda; keep such names ASCII.
- A JitPack version is a commit hash, and hashes have no order; ancestry is `git merge-base --is-ancestor A B`.
- Gradle resolves hash conflicts lexicographically and silently: `force(libs.quartz)` in the `vespa-relay.kotlin-module` convention (`build-logic/`), which every module applies, and check `./gradlew :relay:dependencies --configuration runtimeClasspath` for `->` on every bump.
- JitPack's build-status API lies; only the artifact file proves a build.
- JitPack caches builds per group-spelling (`com.github.NosFabrica` vs `com.github.nosfabrica`).
- An integration run that skips still prints `BUILD SUCCESSFUL`: start `DOCKER_MIN_API_VERSION=1.24 dockerd`, and read `skipped="…"` in `build/test-results/test/*.xml`.
- Env vars on the `./gradlew` line never reach a forked test JVM under a reused daemon, and a test task is `UP-TO-DATE` the second time (a `probe` task never is): `--no-daemon`, `--rerun`, and `-PtestHeap` at six figures.
- A deploy activates the package and restarts nothing: read `configChangeActions.restart` in the response and `docker compose restart vespa`; a `restart`-flagged field in `proton.def` is the quiet case.
- A deploy adds a derived column and does not populate it, and neither does `REINDEX_FTS_ON_START`; `POST /reindex` alone sits `pending`. See [docs/migrations.md](docs/migrations.md).
- Two KDoc blocks in a row fail ktlint (`standard:kdoc`); each doc needs its own declaration.
- A `@Test` that returns a value does not run; declare `(): Unit =`, and sweep with `javap -p <class> | grep 'public final' | grep -v void`.
- Vespa's `time.date()` does not zero-pad; `StatsYql.isoDay` is the one way in.
- A nested grouping and a flat one answer in the same shape; only the right builder keeps events out of a users column.
- Grouping expressions take arithmetic: weeks are `(created_at + 259200) / 604800`.
- A grouping costs proton 16 bytes for every document it MATCHES, whatever it groups by: narrow the window, not the pipeline. A `min`/`max` at the root beside a `group(...)` crashes a Vespa before 8.746.
- A coarser time bucket is not the finer one re-added; distinct authors are asked per granularity.
- A bare aggregate with no grouping level fails for anything but `count()`.
- Freshness is bounded to the present: every `lastSeen` carries `created_at <= now`, future-dated events count in `corpus.futureDated`.
- A nested grouping is one query where the obvious shape is N; without the inner `each()` the series collapses to one count.
- Playwright's Chromium has no HTTP cache, so a 304 is checked with `curl -H "If-None-Match: …"`.
- The bundled query profile (`grouping.globalMaxGroups: -1`, `defaultMaxGroups`/`defaultMaxHits`) is what makes the rollup legal.
- `grep` may be aliased to `ugrep`; use `/usr/bin/grep` when a search finds nothing implausibly.
- `\n` inside a Kotlin raw string is literal, which breaks HOCON fixtures.
- A timeout is an idle window, not a deadline; size it by the slowest single answer.
- An idle window bounds one ask and a visit is a sequence of them; `LEG_QUIET_GIVE_UP_MS` fires on silence between asks.
- A store query has no deadline at any layer unless the read carries the store's `ReadDeadline` (the MCP's do, by `ReadTimeLimit` on the session), and PINGs only catch a dead connection: bound the call (`PROBE_TIMEOUT_MS`, `IngestAcks.awaitWithin`), read `store call SLOW`.
- A quartz `RelaySession` copies the relay's `eventCommandHandler` when it connects, and `RelayWriter` dials in its constructor: a test that changes the hook afterwards swaps a handler the relay reads per call (`RelayWriterTest.deleteHook`).
- Every quartz read accessory waits out `auth-required:` on the AUTH's own verdict; do not pass `pendingOnAuthRequired` by hand.
- strfry refuses any filter carrying `search` (`unrecognised filter item`), so `include:spam` goes only to a relay that takes it (`LensWaivers`), added at the wire and never to the ask, or every band re-keys.
- A TTL on a tag is not a TTL on the event carrying it unless you own every writer.
- Out of file descriptors, Netty's first warning loaded the JDK's zone rules, failed, and killed the acceptor for good: `loadTimeZoneRules()` at boot; `live-bench/fd-exhaustion.sh` checks it.
- A frame over the websocket cap closes the socket and loses every EVENT in flight on it; `MAX_FRAME_BYTES` stays far above `MAX_MESSAGE_LENGTH` so quartz refuses by id.
- Verify under load, not while idle: zero rejections in a window with no writes proves nothing.
- Quartz/amethyst is multiplatform: no commas in backticked test names, no `java.util` in shared code.

## Operations

`docker-compose.yml` runs Vespa, the relay, (`--profile sync`) the sync process
and a client-only Tor, and (`--profile onion`) a second Tor that is the relay's
own hidden service; one store throughout. The relay deploys the bundled Vespa
schema at boot when it differs from what Vespa runs (`AUTO_DEPLOY`), and waits for every Vespa service to run it; the sync waits for it and never deploys. Two levers delete data,
`SWEEP_ORPHAN_SCORES_ON_START` and a stream's `deleteMissing`; both are off by
default and both have a dry run. `https://search.brainstorm.world/` runs this code against a
real corpus with the router on and answers anonymously: reach for it before
inventing a fixture; read it, never publish to it. An anonymous read there
carries `observer:<64-hex>` or `include:spam` (a `CLOSED … auth-required:` is
that gate); the Trusted Lists live on `wss://tapestry.brainstorm.world/relay`;
rank through `460c25e682fda7832b52d1f22d3d22b3176d972f60dcdc3212ed8c92ef85065c`.
To fill a local store, point a `down` stream at it with
`filter = { "kinds": [1985], "search": "include:spam" }`. The rest — the corpus,
the two Tors and `Onion-Location`, `TRUST_RECONCILE_ON_START`, `STORE_WRITERS`,
`SYNC_PRESSURE_URL` — is [docs/operations.md](docs/operations.md).

The decisions behind the code live in `docs/decisions/`, one file per subsystem.
