# Probes and benches

Instruments that are off by default. Each is selected by a `-D` switch or an
environment variable, and most print what they found and assert nothing. Run one
before believing a theory about a relay, a fold or a cost; which question each
answers is in [instrumentation.md](instrumentation.md).

`--rerun` is load-bearing: a second identical run is up to date, skipped, and
prints nothing. A new switch has to be forwarded to the test JVM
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
./gradlew :sync:test --tests '*RealRelayDrainProbe*' -DrealRelayProbe=true --rerun -i   # how the five indexer relays end an empty page
./gradlew :sync:test --tests '*EnforceRetractionProbe*' -DenforceProbe=true -DenforceProviderRelay=wss://... --rerun -i   # stages a phantom score for the retraction audit
./gradlew :sync:test --tests '*VisitPoolLiveProbe*' -DvisitPoolProbe=true --rerun -i   # the pool over a hand-graded roster against real relays
./gradlew :monitor:test --tests '*VerdictPanelSeedProbe*' -DseedVerdicts=true -DseedVerdictsNsec=nsec1... -DseedVerdictsCount=600 --rerun -i   # seeds a monitor corpus for the verdicts panel; -DseedVerdictsUrl=ws://localhost:7777 -DseedVerdictsLegacy=15
./gradlew :sync:test --tests '*Seed10040Probe*' -Dseed10040=true -Dseed10040Url=ws://localhost:7777 --rerun -i   # one signed 10040 into a local relay
./gradlew :monitor:test --tests '*AliasFoldOnionProbe*' -DonionFoldProbe=true -DonionFoldSocks=127.0.0.1:9050 --rerun -i   # can the fold measure a hidden service
./gradlew :monitor:test --tests '*AliasFoldLiveProbe*' -DliveFoldProbe=true --rerun -i   # a real fold pass; -DliveFoldGroups='wss://relay.example,wss://relay.example/alpha' (`;` between groups)
./gradlew :monitor:test --tests '*ConsistencyLivePassProbe*' -DliveConsistency=true --rerun -i   # a whole stability pass; -DliveConsistencyUrls='wss://a,wss://b'
./gradlew :monitor:test --tests '*RelaySelfConsistencyProbe*' -DselfConsistency=true --rerun -i   # each url walked twice at four anchors; -DselfConsistencyUrls='wss://a,wss://b'
./gradlew :monitor:test --tests '*RelayComplianceProbe*' -DcomplianceProbe=true --rerun -i   # does a relay serve what it was asked; -DcomplianceUrls='wss://a,wss://b'
./gradlew :monitor:test --tests '*RelayShapesProbe*' -DshapesProbe=true --rerun -i   # which ask shapes a relay serves, refuses or ignores, and the grade; -DshapesUrls='wss://a,wss://b'
./gradlew :monitor:test --tests '*MonitorReplayProbe*' -DreplayProbe=true -DreplayUrls=urls.txt -DreplayOut=out.tsv -PtestHeap=6g --rerun -i   # fold then fitness over a url list, a TSV of grade + same-as per url; the default 512m heap dies on a full sweep
./gradlew :monitor:test --tests '*MonitorProfileProbe*' -DprofileProbe=true -DprofileRecords=v30166.jsonl -DprofileOut=out -DprofileHosts=1500 -PtestHeap=6g --rerun -i   # where a sweep's dial permits go, per pass and stage, over 30166 records pulled off a relay; -DprofileCold=true, -DprofileDirect=true where the JVM's proxy cannot carry a websocket
./gradlew :sync:test --tests '*RelayPagesLiveProbe*' -DpagesProbe=true -DpagesUrl=wss://nos.lol --rerun -i   # does the abort sampler fire; wants a busy relay
./gradlew :sync:test --tests '*RelayReachLiveProbe*' -DrelayReachProbe=true --rerun -i   # can we sync each relay; -DreachNsec=nsec1… -DreachUrls='wss://a,wss://b'; -DreachNoAuth=true is the control arm
./gradlew :sync:test --tests '*LiveFleetProbe*' -DfleetProbe=true -DfleetUrls=prime.txt -PtestHeap=3g --rerun -i   # one live REQ held on every url at once, then sockets broken from below; -DfleetSockets=4096 -DfleetChaos='reset:1.0:3,blackhole:0.25:5' -DfleetPingSeconds=120 -DfleetDirect=true
./gradlew :relay:test --tests '*RelayContractIT*' -DitRelay=ws://localhost:7777 --rerun -i   # the README + NIP-11 contract on the wire, ~8k checks; WRITES — a disposable relay only (DEFAULT_LIMIT=25 MAX_LIMIT=40 + the admin npub in its KDoc)
./gradlew :relay:test --tests '*McpLiveProbe*' -DmcpLiveUrl=http://localhost:7778 --rerun -i   # the Relay MCP on the wire against a running relay over a real store, about 70 checks; reads only (never publishes to a writable relay at the base); -DmcpLiveVespa=http://localhost:8080 -DmcpLiveDeep=true -DmcpLiveObserver=<hex> -DmcpLiveWord=bitcoin -DmcpLiveKind=1 -DmcpLiveClientSlots=2
./gradlew :relay:test --tests '*DeepRerankCostBench*' -DdeepRerankBench=http://localhost:8080 -DdeepRerankObserver=<hex> -DdeepRerankService=<hex> --rerun -i   # a ranked page's cost and order at several rerank depths, engine only
./gradlew :relay:test --tests '*DeflateSavingsBench*' -DdeflateBench=/tmp/corpus --rerun -i   # what permessage-deflate saves one client's session, bytes on the wire off and on; any dir of *.jsonl events (fetch-corpus.mjs)
./gradlew :sync:test --tests '*UnpageableLegLiveProbe*' -DunpageableProbe=true --rerun -i   # the mirror's catch-up leg through quartz's own pager; -DunpageableLegs='wss://a=<coveredTo>,wss://b=<coveredTo>'
./gradlew :sync:test --tests '*NegentropyBenchProbe*' -DnegBench=true -DnegBenchUrl=ws://127.0.0.1:7101 -PtestHeap=3g --rerun -i   # our NIP-77 sweep against one relay over a local Vespa: wall, store time, heap; -DnegBenchMode=pager|whole -DnegBenchTarget=100000; .snapshot times one whole-filter snapshot
./gradlew :monitor:test --tests '*AuthGatedFetchProbe*' -DauthGatedProbe=true --rerun -i   # pins that the client has a NIP-42 responder; -DauthGatedUrl='wss://relay.example'
D=$(mktemp -d)   # the band file at production scale, charted before and after
./gradlew :sync:test --tests '*SyncBandsProdScaleProbe*'          -DprodScaleProbe=true -DprodScaleDir=$D --rerun -i
./gradlew :sync:test --tests '*SyncCoverageReportProdScaleProbe*' -DprodScaleProbe=true -DprodScaleDir=$D --rerun -i
```

## Against a Vespa

A sandbox may ship docker with no daemon: start one and wait for the config
server.

```bash
DOCKER_MIN_API_VERSION=1.24 dockerd > /tmp/dockerd.log 2>&1 &
VESPA_MEM_LIMIT=6g docker compose up -d vespa
until curl -sS http://localhost:19071/state/v1/health | grep -q '"code" : "up"'; do sleep 5; done
ABORT_CENSUS_VESPA=http://localhost:8080 ./gradlew :sync:test --tests '*AbortCensusLiveProbe*' --rerun -i   # #187's relays on every stream; -DabortCensusUrls='wss://a,wss://b' -DabortCensusMinutes=15 -DabortCensusNsec=nsec1…
WIDTH_RESCUE_VESPA=http://localhost:8080 ./gradlew :sync:test --tests '*WidthRescueLiveProbe*' --rerun -i   # the whole #185 fix running; ~20 minutes
BENCH_VESPA_URL=http://localhost:8080 ./gradlew :peers:test --tests '*RelayListReadCostBench*' --rerun -i   # what a relay-list read costs; BENCH_LIST_VISIT=0 BENCH_LIST_KIND=10002 BENCH_LIST_TAGS=r BENCH_LIST_INDEX=1
BENCH_VESPA_URL=http://localhost:8080 BENCH_N=20000 ./gradlew :peers:test --tests '*IngestCostBench*' -PtestHeap=6g --rerun-tasks -i   # what one arriving event costs ingest
docker run -d --name vespa -p 8080:8080 -p 19071:19071 vespaengine/vespa:8.763.13   # a bare engine is enough for the next one
./gradlew :peers:test --tests '*RelayListLiveProbe*' -DliveListProbe=true --rerun -i   # real 10040s off a live relay through a real Vespa; -DliveListRelay=wss://… -DliveListVespa=http://… -DliveListKind=10002
```

## The contract over the built image

`tools/contract-it.sh` builds the relay image, boots it on a fresh Vespa under a
compose project of its own, and runs `RelayContractIT` against it. CI runs it
nightly, on `main` and on a change to a pin (`.github/workflows/contract.yml`).
`NO_BUILD=1` reuses the image already built; `RELAY_NOFILE=20000` lowers the
relay's file limit where a sandbox cannot grant it.
