# Operations

Moved from AGENTS.md on 2026-09-04, unchanged. This is the long form of the AGENTS.md section "Operations".

## A live deployment to pull from

**`https://search.brainstorm.world/`** runs this code against a real
corpus with the router on. It is reachable from here, it answers anonymously,
and it is the cheapest way to get production-shaped input into a local test —
reach for it before inventing a fixture, because the things a fixture gets
wrong (how big a lens is, what a real 10040 names, what a full corpus card
looks like) are exactly what it can hand you.

- **what it holds, counted 2026-08-26**: kind 0 **54.9M**, kind 1 **149.5M**,
  NIP-32 labels (1985) **1.34M**, NIP-85 contact cards (30382) **32.6M**,
  provider lists (10040) **337**, and on the Trusted List kinds **30392: 9,
  30393: 1, 30394: 44, 30395: 0**. Count off **`/stats.json`**, whose `kinds`
  section groups over the whole store — a per-kind COUNT is fine too but a
  corpus this live drifts between asks, and an earlier read of these numbers
  reported the 30392-30395 range as empty when it was not.
  **NONE of those 54 are Tapestry lists**: those kind numbers are squatted by
  an omikuji fortune generator on 30394, WireGuard room records and
  `trusted-attestor:` entries on 30392, an Alexandria manifest on 30393 — and
  nos.lol, relay.damus.io, relay.primal.net, nostr.wine and purplepag.es hold
  the same sort of thing. **The real family is on
  `wss://tapestry.brainstorm.world/relay`** (below), so anything testing it
  needs that relay and anything READING these kinds will meet squatters first.
  The 337 provider lists are the only honest sample of which NIP-85 DIMENSIONS
  are used in the wild — `30382:rank` (328) but also `followers`, `hops`,
  `personalizedGrapeRank_influence`, `personalizedPageRank`, which is why
  anything reading a 10040 for enrolment must take every dimension rather than
  filtering to `rank` the way TrustNotice does for its own narrower question.

- **the relay** — `wss://search.brainstorm.world/`. NIPs 1, 9, 11, 40,
  42, 45, 50, 62, 77, 86; `auth_required` is false, and still false now that
  reads DECLARE A LENS (`LensRequiredPolicy`): both ways past that gate are
  unsigned. Ignoring the AUTH challenge it sends still costs only the ranking
  lens — but an undeclared read is no longer answered at all, so an anonymous
  probe carries `observer:<64-hex>` or `include:spam` on every filter, plain
  NIP-01 ones included. **A `CLOSED … auth-required:` from it is that
  gate, not a broken relay**; a bare `["REQ","s",{"kinds":[1],"limit":5}]` is
  the shape that gets it. (It runs deployed code, so check what it
  actually does before concluding a local change is wrong: `auth-required`
  means the gate has shipped there, an answer means it has not yet.)
- **`wss://tapestry.brainstorm.world/relay` — where the Trusted Lists actually
  are.** 500+ titled kinds 30392/30393 and a couple of 30394, every one of them
  carrying `title`, `metric`, `observer`, `min-rank` and `cutoff` exactly as
  quartz models the family, plus 14 kind-10040s. All 500 are signed by ONE
  publisher, `919ba08af7786892…`. Two things about it cost real time:
  it **answers a filter carrying `search` with silence** rather than a refusal
  — NIP-50 says ignore an unsupported extension, and ignoring the TOKEN is not
  the same as ignoring the FIELD — so a corpus fetched with the search relay's
  mandatory `include:spam` on every filter comes back complete-looking and
  without a single list in it. `fetch-corpus.mjs` therefore asks each relay
  once, with a lensless probe, which kind of reader it wants.
  **The bare-kind delegation is now live on staging.** Observer
  `f8ff11c7a7d3…` publishes a 10040 (2026-08-28) reading `["30382:rank", …],
  ["30382:followers", …], ["30392", "8e901369d450…", …]` — the ADR's generic
  entry, and the ONLY thing naming that publisher. Its 11 titled lists carry
  `title`, `metric`, `observer`, `source-tag`, `cutoff`, `min-rank`, `rigor`
  and `p` members. `ObserverTrustListIT` walks exactly this chain; probed by
  deleting the bare-kind read, the reader's list comes back with all 88 member
  profiles missing and nothing anywhere throwing.

  And **kind 10040 is REPLACEABLE**: merging two relays hands you several
  versions of one author's provider list, only the newest of which the store
  keeps. Exactly one 10040 version anywhere names the Tapestry publisher as a
  service, and its author replaced it in August with one naming somebody else —
  so as of now those lists expand for NOBODY, and a "real trust chain" built out
  of the superseded version is a test that asserts the relay is broken. Group by
  author and take the newest, the way the store does.
- **the diagnostics `:relay` serves** — `/stats.json`, `/stats.html`,
  `/observer_stats.html`, `/pressure`, `/` (NIP-11 with
  `Accept: application/nostr+json`). These are the same pages this repo builds,
  filled with numbers a local store will never reach: on 2026-08-14
  `/stats.json` reported 125 kinds, 132.4M kind 1, 28.7M kind 30382, 28.5M
  kind 0, and `/pressure` `{"meanMs":863,"samples":20}`. The document there is
  minutes old by design (one pass every 900s), so a `generatedAt` in the past is
  the schedule working, not a stale relay.

**To simulate an observer, rank through
`460c25e682fda7832b52d1f22d3d22b3176d972f60dcdc3212ed8c92ef85065c`.** It is a
public key — the scores are public, so any client may rank through any lens —
and it is a *usable* one, which most pubkeys are not: it has published a kind
10040 naming `7d7ffd720b90…` at `wss://scores.brainstorm.world` for both
`30382:rank` and `30382:followers`, and that provider's cards actually reached
this store (242,051 kind-30382 events measured the same day, of 301 observers
with a 10040 at all). An observer without those two facts resolves to nothing
and silently ranks like an anonymous read, which is the failure mode this key
exists to avoid.

Node 22's global `WebSocket` is enough to ask it anything — no dependency, same
plain-node rule as `web/src/test/js`:

```js
// node probe.mjs — search, ranked through that observer
const KEY = "460c25e682fda7832b52d1f22d3d22b3176d972f60dcdc3212ed8c92ef85065c";
const ws = new WebSocket("wss://search.brainstorm.world/");
ws.onopen = () => ws.send(JSON.stringify(
  ["REQ", "s", { kinds: [1], search: `bitcoin observer:${KEY} sort:rank`, limit: 5 }]));
ws.onmessage = (e) => console.log(JSON.parse(e.data));
```

Swap the `observer:` token in that same query for `include:spam` and the
answers change — that difference *is* the lens, and it is the one check worth
running when a change claims to touch ranking. (Dropping the token entirely is
no longer the control: that read declares nothing and comes back `CLOSED …
auth-required:`, which is the gate answering rather than the ranking.)

**MEASURED THERE, 2026-08-22**, three REQs down one anonymous socket, and both
halves of the read-lens change rest on it:

```
{kinds:[1],limit:5}                          -> 2f99b9a8 c1657e03 bd730c7f
{kinds:[1],limit:5,search:"include:spam"}    -> 2f99b9a8 c1657e03 bd730c7f   (identical)
{kinds:[1],limit:5,search:"observer:460c25…"} -> 3617a0d0 0f618b5a f078a032   (different)
```

So the waiver is FREE — stamping every anonymous read with `include:spam`
changes what the wire says and nothing about the answer, which is what lets
`shared/lens.js` stamp a whole socket rather than reason per ask — and an
`observer:` really does resolve on a connection that signed nothing, which is
what makes "ranking as" a signed-out reader's ranked answer rather than a
control that needs a key.

To fill a local store rather than read one, point a router stream at it: it
speaks NIP-77, so a narrow filter reconciles rather than downloads.

```hocon
streams { brainstorm {
    dir = "down"
    # A LENS IN BOTH SENSES. `kinds` keeps it off the corpus; the `search`
    # token is what the relay's own read gate wants — without it every REQ comes
    # back `CLOSED … auth-required:` and the stream mirrors nothing while
    # looking perfectly healthy (measured: 125k events in the window, 0
    # recovered, `0 ev/s`, and the only sign of it a NOTICE in the wire log).
    filter = { "kinds": [1985], "search": "include:spam" }
    # Neither has a default, and a visit stream needs both.
    negentropySyncThePastSeconds = 604800
    refetchThePastSeconds = 2592000
    urls = [ "wss://search.brainstorm.world" ]
} }
```

**There is no `sync = "negentropy"` any more** — this block carried one for a
while and it is REFUSED at parse time now, with the reason (`gone with the
legacy backfill`). Every stream is visited the same way: page from the band's
edge, live-tail, and re-check the past on the two clocks above.

**WHAT A SEARCH COSTS THERE, 2026-09-03**, and why: the cost is the match set
a relevance profile scores, not the page — `bitcoin` kind 1 took 4.4s at limit
1 and 4.0s at limit 200; `nostr` and `the` 16s; a rare word 0.3s; the same
`bitcoin` under `sort:recent` (the match-phase profile) 0.6s. Three concurrent
searches cost 5.0s each against 3.8s alone. docs/search-latency.md has the
tables, the page's REQ sequence that turned one 3.7s search into a 9.1s first
paint, and the three fixes (the page, `SearchGate`, and the store's
newest-N cut).

Two cautions. It is **shared and live**: read it, don't publish test events to
it — anything written is written to a relay other people are reading, and
NIP-09 does not un-ring that bell. And it is a **moving system**, so every
number above is a reading taken on a date, not a constant to assert against;
pin behaviour in tests, take scale from a fresh call.

## Operations

`docker-compose.yml` runs Vespa, the relay, (behind `--profile sync`) the sync
process and a client-only Tor, and (behind `--profile onion`) a second Tor that
is the relay's own hidden service — one store throughout. Vespa holds
~50M events in this deployment. The JVM memory budget is per process: the sync
container carries the large limit because the negentropy id snapshots live
there; check the machine's total against those three limits when the profile is
on (Tor's rounds to nothing).

**The JVMs run as uid 10001, not root,** with no capability and no way to gain
one. The image owns `/var/lib/vespa-relay` for that user, so a named volume
works as is. Compose bind-mounts `${PARSE_AUDIT_LOCAL_DIR:-./.audit}` over it,
which Docker creates as root, so a one-shot `state-init` container makes it
writable before the three processes start: what root owns goes to uid 10001,
a directory of any other owner keeps it and is opened to group 10001. It stops
the `up` with the command to run when it cannot (a root-squashed NFS mount). Under
plain `docker run`, `sudo chown -R 10001:10001` the directory once; a Kubernetes
deployment sets `fsGroup: 10001` on the pod. A directory that uid cannot write
loses every state file (bands, sweeps, the FTS cursor, the ban lists), each
failure on stderr.

**Boot.** A restart over a running Vespa (measured on a 4-CPU host, from the
relay's container start): the relay answers a REQ at ~3 s and the sync stores
its first event at ~3.5 s. What keeps it there, each step on a `boot:` line
(`docs/instrumentation.md`):

- *The schema is deployed only when it changed.* The relay compares Vespa's
  active application package with the one it carries (~80 ms) and deploys only
  on a difference, then waits until every Vespa service runs the new generation:
  a deploy returns before the content nodes do, and a write carrying a field the
  old generation lacks is refused there. An unchanged package still waits, beside
  the store's open, for services an interrupted deploy left converging.
- *The sync does not wait for its relay before it has to.* It opens its store
  and binds its pages while the relay starts, and waits for the relay's key
  (asked four times a second) only before its writer dials the relay as that key.
- *Each process maps a class-data archive* (AppCDS) built into the image from
  the classes a real boot loads (`relay/cds.classlist`, `sync/cds.classlist`,
  `monitor/cds.classlist`), and set by the image's `VESPA_RELAY_OPTS`,
  `VESPA_SYNC_OPTS` and `VESPA_MONITOR_OPTS`: ~1.5 s sooner to the relay's first
  answer, the first boot of a new image included. Re-record the lists with
  `tools/record-cds-classlists.sh` after a dependency bump or a change to what a
  boot does; a stale list only loads more classes the slow way. The JVM drops the archive silently
  when its flags no longer match the dump's — a heap over 32 GB or ZGC, which turn
  off compressed oops — and `boot: … main` then says `class-data sharing OFF`.
- *Host names are cached for 5 s, failures for 1 s* (`cacheDnsBriefly`). The
  JDK's default kept a failed lookup for 10 s, so a recreated relay or Vespa was
  unreachable by name for that long after it was back.

A cold boot is Vespa's own: ~50 s here before it serves, which the relay's
`service_healthy` wait follows within one healthcheck interval (5 s; a 1 s
`start_interval` would make it 1 s, but Compose v2.24 refuses the stack on a
Docker Engine older than 25).

**The Vespa image is pinned** in `docker-compose.yml`. Bumping it is a
deliberate change: run the store's integration gate against the new engine
first (see AGENTS.md, Commands), and read `docs/migrations.md`.

**Tor is a container, not a layer.** One image carries both JVM processes on
purpose, so installing a daemon in it would put Tor in the serving relay too,
give the container a second thing to supervise, and make `restart sync` — a
`sync.conf` edit, meant to be cheap — drop every circuit and re-bootstrap.
Its SOCKS port is published nowhere: an open SOCKS proxy on a public interface
is an open proxy.

**Two Tors, because they are two jobs.** `tor` (profile `sync`) is the client
proxy the router dials `.onion` *upstreams* through. `tor-onion` (profile
`onion`) is the relay's own front door: one hidden service forwarding to the
relay's port, so any Tor client can reach it without the clearnet name, a
certificate or a public IP. Same image, different torrc, and wanted
independently — a serving-only box wants a front door and no mirror. Three
things about it are not obvious and each cost a config that would not start:

- **tor refuses a hostname in `HiddenServicePort`** ("Unparseable address in
  hidden service port configuration"), so the entrypoint resolves the compose
  service name itself and appends the line to a generated torrc. Docker hands a
  re-created container a new IP and nothing in Tor re-resolves it, so the same
  script watches the name and restarts the container when it moves — the key is
  on a volume, so the address survives and only the descriptor blinks.
- **the key IS the address.** `tor_onion` holds it, mounted into that container
  and nowhere else; the relay gets a second volume carrying the hostname alone,
  read-only. `docker compose down -v` is what changes the address.
- **the torrc is generated, so tuning is a mounted file** —
  `tor/onion.extra.conf.example`, appended last. Single-hop mode (half the
  latency, and a one-way door on that key), PoW defenses, introduction points:
  each is a decision, so each is off and documented rather than chosen here.
- **the relay has to know its own `.onion`**, because NIP-42 auth events are
  signed against the address the client dialled. Without it reads and publishes
  still work and every AUTH fails, which costs Tor clients their ranking lens
  and looks like nothing at all — the reason the address is handed over in a
  file rather than an env var someone pastes in later.
- **the clearnet endpoint advertises it** with `Onion-Location` on EVERY
  response, the websocket 101 included — a Nostr client may make no other
  request, so a header on `GET /` alone would never reach the clients this is
  for. Tor Browser shows the ".onion available" button; Amethyst caches the
  mapping and rewrites the host when Tor is on. It rewrites the TRANSPORT, not
  the relay's identity, so such a client signs its AUTH with the clearnet url
  on a connection that arrived through the onion: accepting any address we
  answer at, rather than binding the policy to the address dialled, is what
  makes that work.

**Clients-first crosses the process boundary by HTTP.** The relay measures
client read latency into `ServingPressure` and serves the mean on
`GET /pressure`; the sync process polls it (`SYNC_PRESSURE_URL`) and yields
its repairs past the threshold, while the relay yields its mirror lane on the
same mean. Three failed polls reset the
throttle — a relay that is down has no clients to protect — and both the feed
being off and the feed being lost are said out loud in the sync log. A relay
that is up but unread is the same case: past a minute with no read in flight
and none finished, the mean halves every 30 seconds, so a slow burst followed
by silence cannot hold either back for good. A read that hangs is the opposite
case: while one is in flight the mean holds, and past the threshold it counts
at its age, so a stalled store throttles both before any read returns.

**The ORE search backend is public and opt-in.** With `ORE_ENABLED` the relay
answers `POST /search/pubkeys` for Brainstorm's server, which proxies its own
ORE-05 here (see [configuration](configuration.md#search-backend-for-brainstorms-open-ranking)),
and for anyone else who calls it, on the clearnet and the `.onion` alike.
The House Observer the proxy names must have a 10040 that resolves to a rank
service, or every global search is a `503`; until that service's scores are
mirrored, its searches answer an empty `200`. Its searches
are reads like any REQ's, so they count toward `/pressure` and the mirror yields
to them.

**The trust reconcile runs in the background.** It used to be
`runBlocking { reconcileTrustWithRetry(store) }` between opening the store and
starting the listener — no websocket, no router and no NIP-11 until it finished,
measured at 12+ minutes on this corpus with Vespa at 356% CPU. It now runs
behind the server: the relay serves immediately and ranked search returns less
until the reconcile lands. `TRUST_RECONCILE_ON_START=false` skips it entirely.

If a start still looks slow, check that before blaming Vespa's transaction-log
replay — that wrong attribution is already in this file's history.

The relay **makes Vespa run the bundled Vespa schema at every boot** (`AUTO_DEPLOY`,
default true), so the cluster always matches the code writing to it: it deploys
when the active package differs from its own, file for file, and then waits until
every Vespa service runs the new generation; the sync never deploys, and waits
until an application serves. An unchanged package is not redeployed: that cost
2-3 s of every restart and a new config generation for every service to reload. This is not decoration: when the schema drifted, Vespa
answered every write with `Status 400 ... Field 'name_parts' is not defined` and
the router counted, dropped and carried on — 2,336,288 good events lost in one
run, unrecoverable, while every status line read healthy.

Structural rejections are surfaced separately from ordinary ones on the health
line (`N event(s) FAILED to reach the store`), because a bad signature is the
event's fault and dropping it is correct, whereas a batch failing structurally is
ours. Since a walk records its band only once the store has answered every event
it read, a failed write is no longer lost: the next visit fetches it again,
from the newest such event down (`bandsWithheld` counts those walks). Measured with Vespa refusing writes for
three minutes, and with the relay down for three and a half: the line counted
5,009 and 3,997 events, and every one was stored afterwards. A count that keeps
climbing means the store keeps failing, and the mirror cannot move forward until
it is fixed.

### Handing memory back

After a mass delete Vespa's content nodes stay sized for what they used to hold. Vespa can hand that back by
compacting, but **searches miss documents while it does**, and a write decided from such a search can store an old
version over a new one for good. So the package keeps it off, and `vespa-compaction`, in the relay's image, holds every
process's writes while you let it run. `status` changes nothing and ends in what to do `next:`.

**Try a restart first.** On one node with 14% of its events deleted it gave back two thirds of the used memory that a
compaction did. One content node at a time, waiting until everything is searchable again:

```bash
docker compose exec vespa vespa-proton-cmd --local prepareRestart
docker compose restart vespa
```

To compact:

1. Every process on this Vespa needs its gate on (`RELAY_WRITE_GATE`, the default) and a build with this command. Stop
   one that has neither: nothing holds it.
2. See what there is to gain, then hold. It takes a minute, and refuses when a node cannot be read or is at 80% of its
   memory or more, since compacting takes more until the flush in step 6. If it fails, go no further: run it again, or `release`.

   ```bash
   docker compose exec relay /app/relay/bin/vespa-compaction status
   docker compose exec relay /app/relay/bin/vespa-compaction hold
   ```

3. Let Vespa compact, by deploying the package it runs with a lower factor. `0.05` compacts every node with more than
   5% of its slots free.

   ```bash
   docker compose exec vespa sh -ec 'rm -rf /tmp/app; vespa-deploy fetch /tmp/app
     sed -i "s#<allowedlidbloatfactor>1.0<#<allowedlidbloatfactor>0.05<#" /tmp/app/services.xml
     vespa-deploy prepare /tmp/app; vespa-deploy activate'
   ```

4. Ask `status` until its `next:` says `done`. The slots used and their limit stay as they are until a node has moved
   everything, and then the limit falls at once. What falls meanwhile is `highest used`: `status` looks twice, five
   seconds apart, and says how fast, how many of the free slots are vacated and about how long is left. Vespa moves some
   10,000 to 17,000 documents a second on a node. A node that vacates nothing is named; give up only if the same one is
   named for ten minutes.
5. Deploy it with 1.0 again: step 3 with the two factors swapped. Then let writes go on. `release` refuses while Vespa
   could still compact.

   ```bash
   docker compose exec relay /app/relay/bin/vespa-compaction release
   ```

6. Flush each content node, which is when the memory goes back.

   ```bash
   docker compose exec vespa vespa-proton-cmd --local triggerFlush
   ```

- **The relay refuses writes from step 2 to step 5, and tells each reader `partial:`** (once in ten minutes per
  connection): pages can be short while documents move. The sync and the monitor wait. Every
  document above the new limit is moved one by one, so a large node takes long.
- **The hold outlives everything but `release`**: a stopped command, and a restart of any process.
- **A relay that boots half-way stops the compaction**, not the hold: its `AUTO_DEPLOY` puts the bundled package back.
  Repeat step 3, or go on to `release`. Over a package of your own (`AUTO_DEPLOY=false`) it goes on.
- **A content node lost half-way** loses nothing: it compacts again once it is back, and `next:` names it until then.
  `release` refuses while one is away or loading. If it is gone for good, deploy the package without it first. After it
  returns, writes can stay held for some minutes past `release`. With fewer searchable copies than copies, the other
  nodes index its documents while it is away and are left with those slots free: ask `status` again once it is back.
- **To give up**, go to step 5 at any time. What has moved stays moved.
- `status` and `release` read the content nodes' state ports, which the config server names, so the relay has to reach
  them. A node it cannot reach is `NOT READ`, up or not. For one that is up, that node's `vespa.log` has
  `lidspace.compaction.complete`, and `release` goes by the config server's word.

`tools/compaction-it.sh` runs all of this on a disposable stack, under load, on one content node or two. Why
searches miss documents, and what each step was measured to give back, is in the store's `docs/lid-space.md`.

### Moving to address keys

A store that held events before vespa-eventstore#268 keeps each replaceable and addressable event under its event id. Moved
to address keys, a new version overwrites the old one in place. `vespa-address-keys`, in the relay's image, has the relay
beside it do that while everything serves and writes. **There is no way back**, and an older version must never open the
store again. The store's `docs/upgrading.md` ("A new store is address-keyed, and an existing one can be moved") says what
it costs; event ids to four longs is another move, made first if at all.

1. Upgrade every process on this Vespa: relay, sync, monitor and any reader. One on an older version does not see the move.
2. Have the memory free: about 38 bytes for each event moved, across the content nodes, for 14 days. That is 4 GB for 100
   million.
3. Start it, and ask for the status now and then.

   ```bash
   docker compose exec relay /app/relay/bin/vespa-address-keys start
   docker compose exec relay /app/relay/bin/vespa-address-keys status
   ```

`status` changes nothing. It says the stage (`documents.keying.stage`, 0 to 3), the events moved, the rate over the last five
minutes and on average, whether writes are held, each content node's memory, and what to do `next:`. Its memory is a share
of what proton may use, the figure `RELAY_WRITE_GATE_MEMORY` holds writes by. The relay logs the same once a minute,
`address keys:`.

- **It takes three minutes of notice, then at least two walks over the store.** The second finds little to move, so the
  rate falls to near nothing before the end.
- **A restart goes on with it.** The request stands in `ADDRESS_KEYS_FILE` until the move is done or stopped. Each start
  waits up to a minute for the dead run's claim to lapse, then gives the notice again. A run that fails is run again within
  ten minutes, and `status` quotes why.
- **Keep that file on a volume.** Lost, nothing goes on with the move: the relay logs `UNFINISHED` when it boots, `status`
  says so, and `start` goes on from what is left.
- **`start` never starts a second one.** It says so when one is asked for, and the store lets one process move it at a time.
- **`start` refuses** while writes are held (a compaction, a content node away or coming back, memory), while Vespa's
  package lets it compact, with `RELAY_WRITE_GATE=false`, and on a read-only relay. A hold that begins later makes the move
  wait.
- **`REINDEX_FTS_ON_START` goes first.** The two must not run together, so on a boot with both the move waits for the
  reindex. Turn it off once it is done, or every restart runs it again.
- **`stop` ends it early** and leaves the store working. Run `start` again some time: an event deleted as it was being
  moved can be served until then.

`tools/address-keys-it.sh` runs all of this on a disposable stack, the relay killed half-way.

### Writing a Vespa package by hand

With `AUTO_DEPLOY=false` you write each package yourself, and check it before you deploy it. Every jar of the store, the
`engine` one included, is in the image under `/app/relay/lib`:

```bash
docker compose exec relay java -Xmx256m -cp "/app/relay/lib/*" com.nosfabrica.vespa.eventstore.engine.app.PackageWriter --id-form string --out /tmp/app
```

```bash
docker compose exec relay java -Xmx256m -cp "/app/relay/lib/*" com.nosfabrica.vespa.eventstore.engine.app.DeployGuard --config-url http://vespa:19071 --query-url http://vespa:8080 /tmp/app
```

Lay your own `services.xml` and `hosts.xml` over `/tmp/app` between the two. `DeployGuard` exits 0 when the package may
deploy. `-Xmx` keeps the JVM from sizing itself like the relay's. Which `--id-form` belongs to which step is in the store's
`docs/upgrading.md`.

**Two levers delete data.** Both default to a dry run that reports and removes
nothing; run that first, and read the number before believing it.

- `SWEEP_ORPHAN_SCORES_ON_START` — kind-30382 cards from providers no stored
  10040 delegates kind 30382 to, under any metric. On this deployment that was
  33.8M of 51.9M, and the dry run predicted the figure exactly; that count was
  taken when only `rank` and `followers` delegations counted, so run the dry run
  again before believing it now.
- `deleteMissing` on a stream — records the upstream no longer serves. The
  licence is a COMPLETED reconcile, never a volume: quartz throws rather than
  falling back, so a normal return means every window was compared and an empty
  answer is the relay's answer rather than its silence. There is deliberately no
  size guard, because a mass retraction is exactly the case that matters. It is
  scoped by `ownedKinds` (required), and a stream should ASK for no more than it
  owns — `assertions` is `filter.kinds == ownedKinds == [30382]` now. Measured,
  no NIP-85 provider relay serves its own key's kind 0 or 10002, so a filter
  carrying them earned no band span and re-walked the whole past every visit
  (the band trap below), and the reconcile's own band — stamped against the
  owned kinds — could never narrow a wider one. There WAS a cascade taking a
  wholly-retracted service's kind 0 and 10002 down with its scores; it deleted
  records that arrive from the profile streams, which re-mirror them over a live
  tail, so it never survived its own next walk. Gone.

The counterpart to both: a deletion is not a tombstone. A stream that still asks
by kind re-downloads whatever was freed on its next walk, so reclaiming space and
narrowing the ask are one job.

**Real retractions are the third path, and the only one that leaves a
tombstone.** `contentViaOutbox` mirrors kinds 5 and 62 with the content, and the
store enforces them at insert — so the erase survives the next walk, which is
exactly what the two levers above cannot promise. The catch is that the store's
fast path caches "authors known to have a stored kind 5/62" **per instance**,
which is exact for one writer and wrong for this deployment's two: the relay's
copy never hears about what the router mirrored, and the router's never hears
about what a client published here. Both entrypoints therefore open the store
with `writers = STORE_WRITERS` (`SHARED_STRICT`), so NIP-09/NIP-62 are checked
against the store rather than a half-informed cache. **The topology is an
argument, not an env var** — it is a fact about this deployment that the library
cannot detect, and `:common` holds the one copy of the reasoning. `SHARED` only
bounds the window (its rebuild is a corpus-wide visit, hours here), and
`SINGLE_WRITER` is simply false for us.

The open cost is the guard read on the pure-record bulk path: it asks for every
tombstone by the batch's authors with no narrowing and no limit, so it scales
with one author's whole deletion history rather than with the batch. The mixed
path already narrows the same probe to the batch's own ids — until the record
path does too, a prolific deleter is the thing to watch on the `guards` stage.
