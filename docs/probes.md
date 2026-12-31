# Probes and benches

Instruments that are off by default. Each is selected by a `-D` switch or an
environment variable, and most print what they found and assert nothing. Run one
before believing a theory about a relay, a fold or a cost; which question each
answers is in [instrumentation.md](instrumentation.md).

They live in each module's `src/probe`, a source set of its own: `./gradlew
check` compiles them, and only `./gradlew :<module>:probe --tests '…'` runs
them, afresh every time. A probe without its switch is reported SKIPPED. A new
switch has to be forwarded to the probe JVM in the module's `tasks.probe`
(`ProbeSwitchesAreForwardedTest` fails the build otherwise).

## In a browser

Chromium only. CI runs `csp`, `pager`, `listbox` and `syncstatus` on every build. The row
probe needs a running relay with a corpus (see its header).

```bash
node web/src/test/browser/row.probe.mjs http://localhost:7777 <observer-npub> "<a list title>"
node web/src/test/browser/syncstatus.probe.mjs   # the per-relay table off a fixture; SHOT=/tmp/sync.png keeps the picture
node web/src/test/browser/pager.probe.mjs   # the pager against a fake WebSocket
node web/src/test/browser/listbox.probe.mjs   # the type-ahead and the observer picker from the keyboard
node web/src/test/browser/csp.probe.mjs   # every public page under the served CSP; fails on a violation
```

## Against live relays

```bash
./gradlew :sync:probe --tests '*RealRelayDrainProbe*' -DrealRelayProbe=true -i   # how the five indexer relays end an empty page
./gradlew :sync:probe --tests '*EnforceRetractionProbe*' -DenforceProbe=true -DenforceProviderRelay=wss://... -i   # stages a phantom score for the retraction audit
./gradlew :sync:probe --tests '*VisitPoolLiveProbe*' -DvisitPoolProbe=true -i   # the pool over a hand-graded roster against real relays
./gradlew :monitor:probe --tests '*VerdictPanelSeedProbe*' -DseedVerdicts=true -DseedVerdictsNsec=nsec1... -DseedVerdictsCount=600 -i   # seeds a monitor corpus for the verdicts panel; -DseedVerdictsUrl=ws://localhost:7777 -DseedVerdictsLegacy=15
./gradlew :sync:probe --tests '*Seed10040Probe*' -Dseed10040=true -Dseed10040Url=ws://localhost:7777 -i   # one signed 10040 into a local relay
./gradlew :monitor:probe --tests '*AliasFoldOnionProbe*' -DonionFoldProbe=true -DonionFoldSocks=127.0.0.1:9050 -i   # can the fold measure a hidden service
./gradlew :monitor:probe --tests '*AliasFoldLiveProbe*' -DliveFoldProbe=true -i   # a real fold pass; -DliveFoldGroups='wss://relay.example,wss://relay.example/alpha' (`;` between groups)
./gradlew :monitor:probe --tests '*ConsistencyLivePassProbe*' -DliveConsistency=true -i   # a whole stability pass; -DliveConsistencyUrls='wss://a,wss://b'
./gradlew :monitor:probe --tests '*RelaySelfConsistencyProbe*' -DselfConsistency=true -i   # each url walked twice at four anchors; -DselfConsistencyUrls='wss://a,wss://b'
./gradlew :monitor:probe --tests '*RelayComplianceProbe*' -DcomplianceProbe=true -i   # does a relay serve what it was asked; -DcomplianceUrls='wss://a,wss://b'
./gradlew :monitor:probe --tests '*RelayShapesProbe*' -DshapesProbe=true -i   # which ask shapes a relay serves, refuses or ignores, and the grade; -DshapesUrls='wss://a,wss://b'
./gradlew :monitor:probe --tests '*MonitorReplayProbe*' -DreplayProbe=true -DreplayUrls=urls.txt -DreplayOut=out.tsv -PtestHeap=6g -i   # fold then fitness over a url list, a TSV of grade + same-as per url; the default 512m heap dies on a full sweep
./gradlew :monitor:probe --tests '*MonitorProfileProbe*' -DprofileProbe=true -DprofileRecords=v30166.jsonl -DprofileOut=out -DprofileHosts=1500 -PtestHeap=6g -i   # where a sweep's dial permits go, per pass and stage, over 30166 records pulled off a relay; -DprofileCold=true, -DprofileDirect=true where the JVM's proxy cannot carry a websocket
./gradlew :monitor:probe --tests '*MonitorStressProbe*' -DstressProbe=true -DstressMix=prime:60,silent:200,drip:300:1:one -PtestHeap=2g -i   # one cold sweep of the whole engine over make-believe relays on loopback (relay/tools/relay-fleet.mjs, needs node), honest and hostile: wall, permits by behaviour, CPU, heap, and the grade each earned; behaviour:hosts:paths:one, -DstressConcurrency=100 -DstressConnectSeconds=2 -DstressSweeps=2 (measures the second sweep)
./gradlew :monitor:probe --tests '*MonitorSoakProbe*' -DsoakProbe=true -i   # three sweeps and the fast lane between them over the same loopback fleet while it changes: relays restarting, relays that stop serving behind words and documents no record can hold, a relay list dated a year ahead; the grade each kind held after each sweep and how often it was dialled (~45 s, needs node)
./gradlew :monitor:probe --tests '*MonitorFaultProbe*' -DfaultProbe=true -DfaultScenarios=restart -i   # breaks our own side in the middle of a sweep and says what it cost: restart, store-hangs, store-refuses, network-drops, network-lies, network-out, gate-drops, fold-drops, comma-separated; about a minute for the clean sweep and one scenario, six for all
./gradlew :sync:probe --tests '*RelayPagesLiveProbe*' -DpagesProbe=true -DpagesUrl=wss://nos.lol -i   # does the abort sampler fire; wants a busy relay
./gradlew :sync:probe --tests '*RelayReachLiveProbe*' -DrelayReachProbe=true -i   # can we sync each relay; -DreachNsec=nsec1… -DreachUrls='wss://a,wss://b'; -DreachNoAuth=true is the control arm
./gradlew :sync:probe --tests '*LiveFleetProbe*' -DfleetProbe=true -DfleetUrls=prime.txt -PtestHeap=3g -i   # one live REQ held on every url at once, then sockets broken from below; -DfleetSockets=4096 -DfleetChaos='reset:1.0:3,blackhole:0.25:5' -DfleetPingSeconds=120 -DfleetDirect=true
./gradlew :relay:probe --tests '*RelayContractIT*' -DitRelay=ws://localhost:7777 -i   # the README + NIP-11 contract on the wire, ~8k checks; WRITES — a disposable relay only (DEFAULT_LIMIT=25 MAX_LIMIT=40 + the admin npub in its KDoc)
./gradlew :relay:probe --tests '*McpLiveProbe*' -DmcpLiveUrl=http://localhost:7778 -i   # the Relay MCP on the wire against a running relay over a real store, about 70 checks; reads only (never publishes to a writable relay at the base); -DmcpLiveVespa=http://localhost:8080 -DmcpLiveDeep=true -DmcpLiveObserver=<hex> -DmcpLiveWord=bitcoin -DmcpLiveKind=1 -DmcpLiveClientSlots=2
./gradlew :relay:probe --tests '*DeepRerankCostBench*' -DdeepRerankBench=http://localhost:8080 -DdeepRerankObserver=<hex> -DdeepRerankService=<hex> -i   # a ranked page's cost and order at several rerank depths, engine only
./gradlew :relay:probe --tests '*DeflateSavingsBench*' -DdeflateBench=/tmp/corpus -i   # what permessage-deflate saves one client's session, bytes on the wire off and on; any dir of *.jsonl events (fetch-corpus.mjs)
./gradlew :sync:probe --tests '*UnpageableLegLiveProbe*' -DunpageableProbe=true -i   # the mirror's catch-up leg through quartz's own pager; -DunpageableLegs='wss://a=<coveredTo>,wss://b=<coveredTo>'
./gradlew :sync:probe --tests '*NegentropyBenchProbe*' -DnegBench=true -DnegBenchUrl=ws://127.0.0.1:7101 -PtestHeap=3g -i   # our NIP-77 sweep against one relay over a local Vespa: wall, store time, heap; -DnegBenchMode=pager|whole -DnegBenchTarget=100000; .snapshot times one whole-filter snapshot
./gradlew :monitor:probe --tests '*AuthGatedFetchProbe*' -DauthGatedProbe=true -i   # pins that the client has a NIP-42 responder; -DauthGatedUrl='wss://relay.example'
D=$(mktemp -d)   # the band file at production scale, charted before and after
./gradlew :sync:probe --tests '*SyncBandsProdScaleProbe*'          -DprodScaleProbe=true -DprodScaleDir=$D -i
```

## Against a Vespa

A sandbox may ship docker with no daemon: start one and wait for the config
server.

```bash
DOCKER_MIN_API_VERSION=1.24 dockerd > /tmp/dockerd.log 2>&1 &
VESPA_MEM_LIMIT=6g docker compose up -d vespa
until curl -sS http://localhost:19071/state/v1/health | grep -q '"code" : "up"'; do sleep 5; done
ABORT_CENSUS_VESPA=http://localhost:8080 ./gradlew :sync:probe --tests '*AbortCensusLiveProbe*' -i   # #187's relays on every stream; -DabortCensusUrls='wss://a,wss://b' -DabortCensusMinutes=15 -DabortCensusNsec=nsec1…
WIDTH_RESCUE_VESPA=http://localhost:8080 ./gradlew :sync:probe --tests '*WidthRescueLiveProbe*' -i   # the whole #185 fix running; ~20 minutes
BENCH_VESPA_URL=http://localhost:8080 ./gradlew :peers:probe --tests '*RelayListReadCostBench*' -i   # what a relay-list read costs; BENCH_LIST_VISIT=0 BENCH_LIST_KIND=10002 BENCH_LIST_TAGS=r BENCH_LIST_INDEX=1
BENCH_VESPA_URL=http://localhost:8080 BENCH_N=20000 ./gradlew :ingest:probe --tests '*IngestCostBench*' -PtestHeap=6g -i   # what one arriving event costs ingest
docker run -d --name vespa -p 8080:8080 -p 19071:19071 vespaengine/vespa:8.763.13   # a bare engine is enough for the next one
./gradlew :peers:probe --tests '*RelayListLiveProbe*' -DliveListProbe=true -i   # real 10040s off a live relay through a real Vespa; -DliveListRelay=wss://… -DliveListVespa=http://… -DliveListKind=10002
```

## The contract over the built image

`tools/contract-it.sh` builds the relay image, boots it on a fresh Vespa under a
compose project of its own, and runs `RelayContractIT` against it. CI runs it
nightly, on `main` and on a change to a pin (`.github/workflows/contract.yml`).
`tools/compaction-it.sh` boots the same stack and compacts it with `vespa-compaction` while clients write and read
(`CompactionIT`); `SCALE=4` for four times the corpus. `NODES=2` does it over two content nodes, one of them killed and
crashed on the way, and `COPIES=2 SEARCHABLE=1` keeps each document on both and indexes it on one. `tools/address-keys-it.sh`
boots it on event ids and moves it to address keys with `vespa-address-keys`, the relay killed on the way (`AddressKeysIT`). For all three scripts,
`NO_BUILD=1` reuses the image already built; `RELAY_NOFILE=20000` lowers the
relay's file limit where a sandbox cannot grant it.
