# Relay server decisions

The history behind `relay/.../RelayMain.kt`, the `boot/` steps, the `server/` package (HttpServer,
NostrRelayServer, the NIP-42 and lens policies, TrustNotice, SearchGate,
BanListFile, RelayIcon, Nip86Route, NativeWebSocket, HttpRelayRoutes, HttpRelayGate, OpenRankingRoutes) and `config/`
(RelayAddresses, EnvSettings, PubKeys), moved out of the source so the code
reads on its own. One paragraph per decision; `git log -L` on the function
finds the commit.

**A sync setting on the relay refuses to boot.** The mirror moved to its own
process, and a `SYNC_CONFIG` aimed at the relay would once have started it and
now starts nothing. A configured component must never be silently inert, and
"the mirror stopped mirroring" is the worst spelling of it. The rest of the
`SYNC_*`/`ROUTER_*`/`PARSE_AUDIT_*` family only warns, because none of those
starts a subsystem, but `PARSE_AUDIT_FILE` left here would look exactly like an
audit that found nothing. `SYNC_MANIFEST_FILE` is exempt because the stats
rollup really does read it off the shared volume; the other three sync files
(`SYNC_STATE_FILE`, `SYNC_SWEEP_STATE_FILE`, `SYNC_PROGRESS_FILE`) are served by
the sync process's own status site now.

**Maintenance runs behind the server, awaited nowhere.** Blocking the port on
any of it turns every restart into an outage; the trust reconcile alone was
measured at over twelve minutes. The shutdown hook cancels the scope and does
not wait: an unfinished reconcile costs a less complete ranking until the next
start, which is what it costs anyway.

**A stats interval that does not parse stops the boot.** `=0s` and `=off` are the
obvious spellings of "turn this off", and `?: default` accepted both by running
the rollup on the schedule the operator was trying to change.

**The totals and the trust chain moved to the charts pass.** The per-minute
tier assumed a `count()` was cheap because it materialises nothing, and that
kind 30382 ran to thousands of events. Both were wrong: a `count()` over `true`
visits every document, and the live store held 28.7M scores, so every minute
walked the whole corpus once and every score twice (the provider grouping and
the score count), with a count over the whole reputation store beside them. The members
kept their places in the document, since the page reads them there. What it
cost was `newestEvent` at the charts cadence rather than the minute — hours old
by design, so in schema 3 it left the document and the page asks the relay for
its newest event over the websocket instead.

**`RELAY_ICON` answers both NIP-11 and the favicon, in both directions.** A
relay was pictured twice and answered differently each time. Once unset
publishes the relay's own `/favicon.ico` url, the doc's `icon` is no longer a
signal that an override exists, so redirecting `/favicon.ico` to whatever the
doc says would send it to itself; the server therefore compares against
`selfIconUrl` rather than assuming it absent. That url is refused for anything
a stranger cannot reach, because the compose default `ws://localhost:7777`
would otherwise sign `http://localhost:7777/favicon.ico` into a public
replaceable kind 0 on every development boot.

**The relay's port runs Netty's pooled allocator and works on two requests
at a time per connection.** Both are for clients that ask and never read. Netty 4.2
defaults to its adaptive allocator, which keeps a burst's memory in chunks bound
to one size: 2,500 clients each pipelining 20 page requests took direct memory to
its limit, and after they had all left it stayed at 699 of 700 MiB, so gzipped
pages arrived empty with a `200` until a restart. Pooled, the same run recovers.
Ktor works on 32 pipelined requests per connection at once, and 4,000 clients
pipelining 60 filled a 700 MB heap, which `ExitOnOutOfMemoryError` turns into a
dead relay; at two, the relay kept answering. One is too few: Ktor then never
reads a body that arrives after its headers, and every such POST is a 408. Browsers do not pipeline.

**An HTTP connection whose client stalls is closed, on every port.** 4,000 that
sent nothing, half a request, or read none of their answers stayed until the
clients let go. `StalledConnection` (`:web`, `HttpEngine.kt`) sits behind Ktor's
HTTP/1.1 codec, so it counts whole heads and pieces of body: a head sent a byte
at a time is no request. Ktor's own read timeout is not used, for it cannot tell
a client that is silent from one waiting for an export the relay is still making.
It gives 60 s for a request and the rest of one, 60 s for the client to read any
more of what was written, and 3 minutes between requests, past the 60 to 120 s
common proxies keep a connection for reuse. An answer in the making is never
bounded, and a `101` takes the handler out, so no websocket meets it. Ktor's response write timeout is off: it wants each write gone in 10 s,
not progress, and cut a reader taking 40 KB/s after 107 s. The four servers share
`listenOn`, or the pulse, status and blocked-ids ports would keep Ktor's defaults.

**The NIP-11 doc is the kind 0's source.** A NIP-86 rename republishes the
relay's profile through the same `RelayProfile` instance that published at
boot, and the fields the doc no longer carries are cleared from the kind 0 for
the same reason an unset `RELAY_DESCRIPTION` is. Before the hook, the kind 0
kept saying what the environment said at boot while `GET /` said something
else.

**`Onion-Location` is a response hook, not a route.** Amethyst records the
header from any response, including the websocket handshake, and dials the
`.onion` instead when Tor is on; the clients that most need it may only ever
open the websocket. A request that already arrived on the `.onion` gets none,
or a host would be cached as its own alternative. The value is `http://`, not
`ws://`, because readers parse it with an http url parser (okhttp's
`toHttpUrl()` returns null for a ws scheme and drops the advertisement without
a word).

**The hidden-service address is watched by mtime, once per second.**
`File.lastModified()` costs about a microsecond on a missing path, while the
`Files.readString` in a `runCatching` it replaced cost about 37µs because a
missing path builds a `NoSuchFileException` with a stack trace, and missing is
the default (compose sets the path on every relay). The interval keeps the
cost independent of traffic now that the header rides every response.
Watching rather than reading once is also what makes a rotated `.onion` land
without a restart. `nextLook` is seeded from the clock rather than
`Long.MIN_VALUE`: `now - Long.MIN_VALUE` overflows negative, so the first look
was always skipped and an address Tor had already published stayed invisible
until the second ask. Two tests caught it.

**NIP-42 is restated, not delegated.** Quartz's `OptionalAuthPolicy` binds one
url, and the address comparison is one line inside its `accept` with no seam
to widen; a second instance bound to the second address would test a
challenge no client was sent. On this relay a failed AUTH is a lost ranking
lens rather than a locked door, so every Tor client would have looked fine and
ranked nothing. The default port folds because a hidden service is published
on port 80 and the normalizer keeps `ws://host:80/` and `ws://host/` apart.
`RelayOnionAuthTest` pins each of quartz's conditions so drift fails the build.

**The login notice is paid once per identity per connection.** An AUTH frame
stays valid for its ten-minute window against the challenge that minted it,
so a client may resend it any number of times and each would start another
walk of the store on a scope the socket's close does not cancel. The
`authorize` hook must not block (the client waits on the `OK`) and must not
throw (quartz records a throw as a failed login).

**Reads declare their lens.** The store applies a web-of-trust lens as a
filter and has no house observer (one would gate anonymous visitors to the
sliver of the corpus it has scored, measured at about 0.1%), so a read with no
lens is the whole corpus with trust off, and that must be asked for rather
than got by saying nothing. Measured on staging on 2026-08-22: a filter with
`include:spam` returned the same five ids as the bare filter, and one with
`observer:` returned five different ones, so the waiver costs a compliant
client nothing but the token. `limitation.auth_required` stays false because
both tokens work on a socket that signs nothing. NIP-77 is gated through the
same hook because quartz builds a `ReqCmd` out of a NEG-OPEN's filters;
`NegentropyGatedTest` pins it, because the day that stops is the day a
reconcile becomes the one unguarded read of the corpus's id space. The cost is
that an anonymous peer must send `include:spam` to mirror from here; our own
router reads the refusal as `WalkEnding.refusedOutright`.

**`observer:` must be 64 hex to count as declared.** The store drops anything
else, so `observer:npub1…` would pass the gate and rank nothing, the silent
no-lens read the gate exists to stop.

**The trust notice says one thing.** The two links are a chain: with no kind
10040 there is no service to ask about, so "we hold none of your provider's
scores" is the same finding restated as a guess. A failed store read says
nothing, because "we do not have your provider list" while Vespa was
unreachable is a claim about the reader's own publishing the relay cannot
support.

**The notice reads the chain the store follows.** It re-derived the chain here
and counted cards from any of the first eight `30382:rank` services, while the
store's reads resolve a list to its FIRST rank service: a reader whose first
provider had signed nothing here got an empty ranked page and no notice. It now
asks `lensOf` and names the gap the store reports, and so the service the reads
use.

**One ranked read per connection.** A NIP-50 search for a common word scores
millions of postings across every match thread, so two on one socket share
rather than overlap. Measured on staging on 2026-09-03 (`bitcoin`, kind 1): one
search answered in 3.8s, three at once in 5.0s each, six at once in 6.8s each.
The search page had sent nine (one per keystroke plus the submit plus the
pager's preload) and its first page landed at 9.1s on a relay that answers the
query alone in 3.7s. The cap is per connection, because a global one would put
one reader's slow word in front of everyone's fast one. The permit is held from
the store call to EOSE, not to the end of the call, because a REQ parks at its
live tail. A searching COUNT is gated too; it ran the same match set at about
15x the search it summarizes.

**The relay reads a filter's lens and ranking off the store's `ReadShape`.**
`LensRequiredPolicy` and `SearchGate` parsed the search string themselves, and
the gate disagreed with the store: any `sort:` counted as ranked, while the
store ignores a value it does not recognise and serves plain recall, so
`sort:bogus` queued behind a connection's real searches for nothing.
`ReadShape.of(filter)` is derived by the mapping the query compiler uses, so the
two cannot drift; `sort:bogus` is no longer held.

**Pressure is sampled to EOSE, never to the end of the call.** A REQ parks
until the client closes it, so timing the whole call recorded subscription
lifetimes as read latency and pinned the ingest backoff at max. `/pressure`
caps its `samples` field at the gate it answers: uncapped it was a lifetime
query counter, and polling it twice handed anyone the relay's
queries-per-second.

**A REQ's live tail is a registration, and the gate wraps both halves.**
Quartz 2.8.0's `RelaySession` takes `LiveSubscriptionBackend.openSubscription`
over a parked `queryRaw` when, and only when, the backend implements it, so an
`ObserverBackend` still implementing plain `SessionBackend` would have kept one
parked coroutine per open REQ. It implements it now and wraps both things it
hands back: the subscription (the replay runs under the connection's lens
context, the search lane and the pressure sample)
and the listener (live events wait until the replay has read the `LiveGate`,
then go through it). An event accepted between registration and replay is held,
never sent ungated, and the cold-author checks run in a scope the
subscription's `cancel` ends, since nothing coroutine-shaped outlives EOSE any
more. `LiveGateDeliveryTest` drives the registration directly, on the raw and
the screened replay, and fails if `openSubscription` forwards past the gate.

**An open REQ's filters share their strings with every other's.** Quartz's parser
makes a new string for every id, author, tag name and tag value, and an open REQ
keeps them, in its filter and in the live index, until it closes: about 104 bytes
for a key that thousands of follow lists name. `ObserverBackend.openSubscription`
passes on filters whose strings went through `String.intern` (`sharingStrings`).
Measured on 2026-12-27 (JDK 25, in-memory store), 300 connections with two REQs of
one follow list each, up to 1,000 authors drawn from 20,000 with the popular ones
favoured: 301 KB of heap a connection before, 113 after. With no author in common
between connections, 375 and 271, for the two REQs still share. The JVM's table is
weak, so nothing here has to give a string back. It costs 35
bytes outside the heap for each distinct one, and CPU: taking in a REQ of 500 authors
goes from 0.3 ms to 0.5 when they are among 1,000 people, and to 1.3 among 200,000.
A cache of 65,536 strings in front of the table gained a third there on one thread and nothing on four. A COUNT's and a NEG-OPEN's filters
are left as parsed. The fix belongs in quartz's parser, and goes from here when
`SharedStringsTest` says the parser shares them itself.

**A search queued for its turn holds at most 1,000 live events, then is
CLOSED.** Live events wait in `HeldLive` until the subscription's live gate is
built, and a ranked REQ builds it only once it has the connection's
`SearchGate` permit. Quartz forwards its own hold (1,000) ahead of EOSE, so
while the REQ queued behind a slow search, every live match beyond that grew
the list with no bound, and nothing bounds how long the search ahead runs.
Sending them ungated would stream authors the lens drops, and dropping them
silently would break the REQ, so past `MAX_HELD_LIVE` the queued REQ ends with a
`CLOSED` that says so. Only a read that queues races the bound; the rest run
as before.

**Replays take a relay-wide permit, ranked ones their own.** Nothing bounded
how many REQ replays reached the store at once, and a reconnect wave is all of
them: at a few thousand REQs a second EOSE took 15-60 s, and against production
at 4,000 sockets Vespa answered `searched only 50%` and the relay closed those
REQs, which came back as retries (live-feeds.md). `ReplayGate` admits
`REPLAY_CONCURRENCY` plain replays at a time, each held from the store
call to EOSE; a queued REQ costs a coroutine and its held live events. It
queues rather than refuses, because a refusal is a retry and a retry is the
storm; only past `REPLAY_QUEUE` waiting is a new REQ refused, as policy, so the
client hears `rate-limited:` with a retry-after rather than an `error:` from a
failed replay. Ranked reads never share these permits, for the reason above: one
reader's slow word would stand in front of everyone's feed (theirs are below).
The permit is taken inside the connection's search lane, never before it, or a
REQ waiting on its own lane would hold a permit the lane's holder needs. A
replay that finds a permit free takes it before anything else and pays nothing
more; only one that waits races `MAX_HELD_LIVE`. NEG-OPEN is not held: a
reconcile has its own snapshot cache and single flight. A COUNT is, as a small
read, for the clients that leave (below). Coalescing identical replays was left out: a
joiner must register before the leader's query starts or an event committed
between them is missed by both, and every joiner must share the observer and
`AcceptPartial`; that wants the measurement first. The queue's default (8,192) is not measured.

**Large pages have their own, smaller share of the replay permits.** First come,
first served let whoever asked for the most rows hold every permit: on a private
Vespa with four cores (2026-12-26, 12,000 notes), 32 clients asking for four
pages of 5,000 rows each held all 128, and a one-id REQ beside them took from
9 s to over 20 s. A replay that could return over 500 rows (`ReplayGate.SMALL_ROWS`,
what a REQ naming no `limit` gets) now takes one of `REPLAY_LARGE_CONCURRENCY`
first and an ordinary permit second; the other way round it would hold an
ordinary one while it waits. The size is judged from the filters, never from
what the store finds, since the permit is needed before the read. The two sizes
have a queue bound each, or a queue full of large pages would refuse the small
REQs the split is for. Medians of a one-id REQ and of a 50-row feed beside the
pages, two runs each, and the pages answered in the 40 s given:

| large at once | one id | 50 rows | pages of 128 |
|---|---|---|---|
| no cap | over 20 s, 9.1 s | over 20 s, 12.9 s | 0, 128 |
| 32 | 167, 102 ms | 3.7, 2.3 s | 81, 128 |
| 16 | 91, 60 ms | 871, 456 ms | 128, 128 |
| 8 | 42, 35 ms | 188, 240 ms | 128, 128 |
| 4 | 23, 96 ms | 100, 325 ms | 128, 101 |

With 100 clients, no cap left the one-id REQ over 20 s in both runs and answered
259 and 186 pages of 400 in 70 s; 8 answered it in 24-29 ms and all 400 pages in
50-56 s, 16 in 26-29 ms and 40-46 s. So the cap costs the large pages nothing
here: the engine renders on four threads, and more pages at once only share them.
8 is the default for the 50-row feed. A larger machine may want more; that is
unmeasured. The cap also bounds the heap: with 3 KB events, 100 clients without
it ended the relay (`-Xmx700m`) or, given a larger heap, Vespa's container
(1,536 MB), each with an `OutOfMemoryError`; at 8 both stayed up.

**There are two larger sizes, so an ordinary client's filters are not a large page.**
One bound of 500 rows made any REQ of two filters naming no limit large, and it
queued behind 5,000-row pages: beside 32 connections keeping four such pages
open it took 2.1 and 5.7 s at the median. One bound of 2,000 let it through and
let floods of 2,000-row pages, or of four filters of 500, through with it: a
50-row feed then took 1.1-1.8 s and 6-10 s. So over 500 and over 2,000 have a cap
each, `REPLAY_LARGE_CONCURRENCY`: the two-filter REQ takes 0.1-0.3 s beside the
5,000-row pages and 1.0-2.5 s beside floods of its own size, and the feed 0.6 s
at most beside any of them. The bounds follow `DEFAULT_LIMIT` from 500
to 1,000: above that a limitless REQ is a larger page, whoever calls it ordinary.

**A client that leaves keeps its permit until Vespa is done.** 50 sockets opening,
sending five REQs and leaving, over and over, held another client's one-id REQ
for 3 to 14 s in most runs (0.3-0.6 s with the machine to itself), and for seconds
after they stopped, while the relay's queue was
empty and a second relay on the same Vespa answered in 0.1-0.3 s. The time went
in the store's one HTTP/2 connection: every cancelled read reset its stream, and
Vespa's Jetty takes a connection's frames in order on one thread, handing each
reset on before it reads the next request. The resets saved nothing, since Vespa
finishes a search whose caller has gone. So a replay runs under the store's
`AbandonedReads`: the client's coroutine ends at once, the request is left to be
answered and dropped, and the permit is freed when it has been (10 s at most).
Holding the permit alone, with the reset still sent, had been tried and was worse.
COUNT takes a permit for the same reason: abandoned COUNTs held others for up to 22 s.
With it, every one of these runs is under 0.7 s.

**Permits go to connections in turn, and there are fewer.** With 10 sockets keeping
20 REQs of 500 rows open each, a one-id REQ and a 50-row feed on another socket
took (medians, two runs, four cores):

| permits | first come | one id | 50 rows |
|---|---|---|---|
| 128 | first served | 1.5, 1.2 s | 3.8, 3.2 s |
| 128 | in turns | 0.45, 0.73 s | 4.0, 2.7 s |
| 64 | in turns | 0.67, 0.30 s | 1.5, 1.0 s |
| 32 | first served | 1.8, 3.3 s | 2.2, 3.8 s |
| **32** | **in turns** | **0.16, 0.20 s** | **0.44, 0.49 s** |
| 16 | in turns | 0.20, 0.25 s | 0.34, 0.36 s |

Neither does it alone: with 128 the wait is inside Vespa, where nobody takes
turns, and with 32 first come, first served it is in the relay's queue. 32
answered about as much: a wave of 2,000 sockets each asking for a feed finished
in 3.6 and 6.9 s against 4.3 and 6.2 s at 128, and one socket keeping 20 open got
as many answers. The right number
follows Vespa's cores, which the relay does not know, so the default takes its
own machine's, 8 each, within 32 and the old 128. Turns go by connection, not by
address: behind a proxy every client has one address, and with 50 such sockets
the other client's REQ still took 0.5-1.0 s, against 7-10 s. What is left is an abuser with many
hundreds of sockets, who gets that many turns.

**Ranked reads have a relay-wide bound of their own.** One per connection let 32
connections asking for 5,000 ranked rows hold a 50-row feed for 7-15 s and another
client's 20-row search for 4-10 s. `SEARCH_CONCURRENCY`, half the plain permits
unless set, with a quarter for replays over a default page and a quarter for
those over 100 rows, brings both to 0.2 s and answers the flood no more slowly.
With 500-row searches counted small the 20-row search waited 9-14 s behind 100
connections asking for 500 rows. A search still waits behind others of its size:
100 connections keeping four 50-row searches open cost another 3.3 s, 2.9 s before.

**A REQ's stored rows are served partial while a Vespa node is down.** With one
content node offline every engine answer is `non-ideal-state` below 100%, and
the store refused them all, so every REQ and NIP-50 search closed with "PARTIAL
answer". The store serves a read the caller runs under `AcceptPartial` from the
part of the corpus that answered, so `ObserverBackend.partial` wraps exactly the
store call that replays stored rows, and `RelayMain` the OpenRanking search.
Nothing else: a COUNT over part of the corpus is a wrong number, a negentropy
snapshot would tell a peer the missing node's events are absent here, and the
relay's own reads (`VerdictSupply`, `Healer`, `RelayProfile`) decide from what
they read. The live gate is read and the cold-author checks are started outside
the wrap, so no admission decision is ever made off a partial corpus.
`AcceptPartialServingTest` asserts the replay reads under it and COUNT and the
gate do not.

**A partial replay is told once per connection, before its EOSE.** A page
served from part of the corpus looks exactly like a complete one, so the replay
installs the store's `PartialServed` beside `AcceptPartial` and, when it
reports partial, `PartialNotice` sends a plain `NOTICE` ahead of the `EOSE`.
`EOSE` carries no text and `CLOSED` would end the subscription, so `NOTICE` is
the only channel left; it names no subscription, so its text describes the
relay, not a result. It goes out at most once per connection per ten minutes,
because during an outage every read is partial and a feed client reads in
bursts. NIP-01's machine prefixes are defined for `OK` and `CLOSED` only, so
`partial:` is a convention for grepping, not a protocol claim. `PartialNotice`
is a policy only to be handed the connection's `send` (quartz gives it to
policies at connect); the backend finds it through `ctx.policy`, nested stacks
included, since quartz stacks its `LimitsPolicy` over ours. OpenRanking's HTTP
answers carry no such line.

**`/trust/explain` answers while a node is down.** It is the instrument for
"why are ranked pages empty", and with a content node missing it answered
`PartialAnswer` for the whole outage, which is exactly when it is asked.
`TrustDocument.explain` now runs the store's `explainTrust` under
`AcceptPartial` with a `PartialServed` beside it, and the JSON carries
`partial` (the line also ends `[partial: …]`). Safe because it decides and
writes nothing; a zero count of lists or cards on a partial answer may be the
missing node, which the line says. `ExplainGate` caches only `ok` answers, so a
partial one is cached for its 30 s like any other: the held provider pass it
reads lasts as long.

**The reference expansion moved into the store.** It lived here as an
`IEventStore` decorator until store `a9ce0d254c`. The reader's enrolment had
to be cached with a TTL, because a relay cannot see the sync process feeding
10040s into the same index from another JVM. The move did not close that by
itself: the store's pass was invalidated only by its own process's writes, so
the TTL was simply lost until store `226db24694` bounded the pass's age
(`TRUST_PROVIDER_REFRESH_SECONDS`, #243). Placing a subject by the
confidence its pointer expressed needs the pointer's relevance, which
`IEventStore` does not expose. What this relay owns is the budget. A cap
`coerceAtLeast(0)` once turned `-1` into a cap of zero, the feature on and
adding nothing; a negative now stops the boot and zero is honoured as zero.

**An unparseable setting stops the boot.** `REQUIRE_READ_LENS=treu` once
failed closed, and before that a typo silently opened the corpus, which cannot
be noticed from outside. Every number and switch now goes through
`StrictEnv`, so a value outside its range or not a switch names itself at boot
instead of running as a default nobody chose. `SWEEP_ORPHAN_SCORES_ON_START`
is the exception: it deletes data, so anything but exactly `true` is the dry
run rather than a refused boot or, worse, a `1` read as delete.

**Pubkey settings take npubs only.** Bare hex has no checksum, so one mistyped
character is a valid-looking key that is nobody. A bad value throws rather
than being dropped, because an admin who cannot administer or a ban that is
not enforced looks exactly like the feature not working; `DENY_KINDS=4;5`
silently denying nothing is the same failure for kinds. An nsec is refused
outright because quartz would decode it to its public key and leave a private
key in a public setting.

**An unreadable ban file refuses the boot.** It once came up with empty lists
and a stderr line: one hand-edited kind (`"seven"`) discarded every ban, the
relay served unmoderated, and the next NIP-86 mutation overwrote the file and
the bans with it. A configured moderation list that enforces nothing is the
silently-inert case, so the boot stops with the file and the bad entry named
(`allowedKinds[1] is not a kind number`) and the file left as it was; moving
it aside is the explicit way to start empty. Every entry is checked, not only
the JSON parse, because each field accessor throws in its own right. Writes
go through `writeDurably`, so a crash leaves the old file or the new one.
`openBanStore` treats blank as unset, since an orchestrator that maps an unset
variable delivers `""`; compose fills in a file in the mounted volume.

**The NIP-86 body is bounded before buffering.** NIP-98 binds the token to the
sha256 of the whole body, so the handler can only check size after reading;
an unbounded receive was a pre-auth OOM vector for anyone who found the port.

**The NIP-86 token's signer is checked before the body is read.** The size cap
alone left a slowloris: anyone could reach the rpc by sending its
`Content-Type`, and quartz checks NIP-98 only after the whole body arrives, so
each connection could trickle up to a megabyte with no deadline. The route now
decodes the token from the header and refuses a missing, malformed, stale,
wrongly addressed or forged one, or one signed by a non-admin, without reading a
byte; the payload hash and replay check still run in quartz after the body.
An admitted call reads its body under `Nip86Admin.bodyTimeoutMs` (a `408` with
`Connection: close`, as NIP-FE does) and at most `Nip86Admin.concurrency` run
at once, refused with a `503` rather than queued, since a queue is what a
stolen admin token would fill.

**The pre-body check is quartz's since 2.9.0.** `Nip86HttpHandler.preauthorize`
runs the same checks (`Nip98AuthVerifier.preverify`, then the allow list) and
records nothing, so the hand-written decode went. Its refusal reasons are
quartz's wording now; which tokens are refused is unchanged, and `handle`
keeps admins' replay ids apart from everyone else's.

**The admin slot covers the upload, not the handling.** It was held through
quartz's dispatch, which awaits the purge behind a ban (`store.delete`), so a
purge that took minutes turned every other admin call, reads included, into a
`503`. The trickling body is the only exposure the slot exists for; once the
body is in, the call runs without one.

**A slow websocket consumer is disconnected, not throttled.** Dropping EVENT or
EOSE frames would corrupt NIP-01 semantics. The polite close frame queues
behind the very congestion that tripped it, so the session is cancelled after
a short grace, which closes the socket and stops its REQs querying for replies
nobody reads. The 30s ping and 60s timeout exist because a phone that walked
off NAT leaves a half-open session whose subscriptions and buffers survive
until the OS gives up, which can be never.

**Over its character budget, only a client that stopped reading is cut off.**
8192 frames of large events let one non-reading client pin hundreds of
megabytes, so the queue has a 16M-character budget. A hard cap on it closed
healthy clients: quartz pushes a whole REQ answer at store speed, and one page
of 5000 large follow or relay lists passes the budget while the client drains
it normally, then retries forever. Past the budget, a connection is closed only
when the writer has waited 30s on one frame, checked on every offer and once a
second; a non-reader holds at most what arrives in that window, still under the
8192-frame bound, and the frame bound is unchanged.

**The frame bound is one whole stored page plus 8192.** A fixed 8192 closed a
client asking one REQ the limits allow (8 filters of 5,000 rows: closed 1013
after 3,845 events, no EOSE), because the store builds the page whole and
emits every row into the queue at once. The bound is now `MAX_FILTERS` x
`MAX_LIMIT` plus 8192 for live traffic (`outboundFrameCap`, on both
transports). The page's rows are on the heap already when they are queued, so
the bound adds no memory a REQ could not already cost; the character budget and
the 30s stall still close a client that stopped reading.

**What the process holds for all its connections is bounded too, each way.** A
connection's own bounds times the connections it takes to exhaust a heap is not
many: on a 700 MB heap (2026-12-26, `-Xmx700m`) 60 clients sending commands
and never reading the answers killed the relay in 40 s, each under its 16M
characters, 150 publishers of 130 KB events in under 11 s, each inbox under its
own, and 1,500 uploads of 700 KB, none finished, in seconds. Each direction now
has a budget of an eighth of the heap. Over the outbound one
(`PROCESS_OUTBOUND`) a connection with 64K characters unread has its next
command wait, which stops what it can add at once, and one that reads nothing
for 30 s is a slow consumer whatever it holds, as is one that in 30 s has not
read as much as half of what it held: a client reading a trickle never stalls, and a few
of them would keep the process short for as long as they liked. It was 5 s at first, which
cut honest readers: the kernel asks for more only once about a third of a send buffer of up
to 4 MB has gone, so a client at a steady 200 KB/s takes nothing for 7.5 s at a time, one at
100 KB/s for 15 s and one at 50 KB/s for 36 s (Linux loopback, 2026-12-26). Over the inbound one
(`NativeInbound.budget`, commands waiting and messages arriving) a connection holding
over 64 KiB of commands is not read, and a message growing past that is refused 1013.
Under its budgets the relay behaves as it
did. The same three runs then ended with the relay up and answering.

**A client that pings and never reads is owed one pong.** The native transport
wrote a pong for every ping, and a pong is not a queued frame, so nothing
counted them: ten sockets writing pings killed the same relay in 10 s. While the
socket takes no writes only the latest ping's payload is kept, and answered when
it does (RFC 6455 5.5.3 asks for no more).

**A message the engine cannot take is answered by id, and on the native
transport it is read without being held.** The websocket cap was the engine's
length at three bytes per character (786,432 with the 256 KiB of the time), and it
closed the connection: on 2026-11-24 one real 1,014,148-byte kind 3 in a bulk
publish dropped the socket and the ~1,500 EVENTs in flight on it, which NIP-01
owed an OK each. Raising the cap to 4 MiB fixed that and cost memory, because
Netty's decoder holds a whole frame before anything reads it: one 3 MB frame
peaked at 7.2 MB of buffers (the cumulation, doubled past 4 MiB, plus its copy)
before the decoded string, and a fragmented message held just under the cap
with a ping every 30 s stayed pinned for good. So `InboundFrameDecoder`
replaces Netty's decoder and aggregator: it makes the same checks with the same
close codes, copies a frame's payload as it arrives into a buffer that grows with what has
arrived, and once a message passes the engine's length in bytes (past which quartz
would refuse it whatever its characters) it stops holding it and scans it a
byte at a time for the top-level event id, as quartz's `eventIdOfFrame` reads
it, keeping only the first 64 KiB. Quartz then gets that head padded past its
length, so the answer (`OK false` by id, `CLOSED` on a sub id, else a NOTICE),
its reason and its lane are quartz's own; the padding costs no more than one
message the engine would take. A held message must finish within two minutes
whatever pings come with it (1008), on a clock that stops while the relay has
paused the connection's reads for its own backlog: a deadline that ran through
the relay's pause closed publishers for the relay's slowness (150 pipelined
EVENTs against a 300 ms store closed 1008 with 33 answered). A streamed
message has no deadline: it holds 64 KiB, so a client trickling one costs a
connection, as an idle one with pings does. Bytes arriving count as hearing
from the client, so one large frame on a slow link is not reaped by the 60 s
silence timeout, which used to wait for a whole frame. What one connection holds of its input is
then its inbox (paused at 16M characters, below) and the one message being
read, of at most the engine's length in bytes: those bytes, then the decoded
string, which is as large again, or twice as large where one character falls
outside Latin-1 and the JVM stores it in UTF-16. That is up to three times the
engine's length in bytes, about 140 MB at the
default `MAX_MESSAGE_LENGTH=15728640` (45 MiB of bytes), where Netty's path
held the frame two or three times over (the cumulation, past 4 MiB grown to
double, and its copy) before the same string: an operator who raises
`MAX_MESSAGE_LENGTH` buys that per connection.

**What every connection holds of its input is one budget, and a header buys
nothing.** The decoder reserved a frame's declared length when its header came,
so a few bytes held up to the engine's length: at 45 MiB a message, 22 sockets
sending only a header exhausted a 1 GB heap. A held message now at most doubles
as its bytes arrive. That leaves sockets that do send their bytes, each within
its own limits, so `ProcessBudget` counts every native connection's open
message (fragments and inflated bytes alike) and its waiting commands, against
an eighth of the heap or two messages of the engine's length, whichever is
more. It is the inbound twin of the outbound budget, and like it is derived
rather than set: an operator who needs more gives the process more heap. Over
it, a connection may still hold 64 KiB, so ordinary traffic goes on; past that,
one with commands waiting is paused, which loses nothing, and one whose message
must grow gets a `rate-limited:` NOTICE and a 1013 once what it sent before is
answered. Pausing a half-read message instead would hold its bytes while
waiting for others to give up theirs, and could leave every holder waiting. The
cost is that senders filling the budget with unfinished messages turn away
other clients' large ones until the two-minute deadline ends theirs.
`InboundBudgetTest` drives it.

**`MAX_FRAME_BYTES` is a bound on reading, not on memory.** It
ends a message that passes it (16 MiB by default, past every real
event), with a NOTICE and 1009, judged from the header of the frame that
passes it; before that a message costs a scan, not a buffer. Its floor is the
engine's length in bytes, so a message the engine may take is never cut short.

**A connection closed for what it sent answers what it already read, then
half-closes.** Past `MAX_FRAME_BYTES`, or past a held message's deadline, the
native session used to clear its outbox and close at once: the OKs owed to
commands read just before were lost (twenty EVENTs written with the oversized
frame got none), and a close with input still unread sends a reset, which
discards whatever the relay had queued for the client, the NOTICE and the
close frame included. Now input stops (reads go on, and the decoder drops what
they bring in bulk), the NOTICE queues behind the answers, and the close frame
goes out once the commands already read are answered or five seconds have
passed. Answered means counted: every EVENT and AUTH read is owed an OK, paid
off as the OK passes the session's sink, because the pipeline answers from a
batch long after the command has run (an inbox merely drained let OKs 2.5 s
late find the connection closed). Then the output
side shuts, so the client gets a FIN behind the close; the socket closes on its
EOF, or five seconds later. A client that breaks the protocol gets its close
code at once, still half-closed.

**The native inbox pauses reads on characters as well as commands.** A
connection's reads paused at 64 queued commands, which bounded it only while a
command was small: 64 messages at the engine's length in bytes is 50 MB. It also
pauses at 16M queued characters (64 messages at the default engine length) and
resumes under a quarter of that, so ordinary traffic still meets the count
first and a run of large frames holds at most the budget and one frame.

**The websocket has one transport.** Ktor's plugin served it first and stayed
behind `NATIVE_WEBSOCKET=false` as a fallback once the native path was the
default. Every bound had to be written and tested twice, and Ktor's could not
match: it holds a message whole, closes on one past the engine's length instead
of answering by id, hears a pong only behind the commands ahead of it, and
accepts a handshake with no `Sec-WebSocket-Key`. The native path answers that
one 400. The relay can no longer be mounted as a route of another Ktor server;
`serveRelay` binds a port of its own.

**The native websocket answers permessage-deflate.** Browsers, OkHttp and most
Nostr clients offer it (RFC 7692), and a Nostr frame is hex ids, keys,
signatures and repeated field names that zlib halves. On 8,000 events read off
`search.brainstorm.world` (`DeflateSavingsBench`), one client's session of four
reads and a live feed went from 2,241 KiB on the wire to 1,070 KiB, 52% less:
the reads 50–64%, the live feed 39%. Chromium and Firefox, run once each
through the same session, measured 52.4% and read every frame byte for byte as
the uncompressed relay sent it.

**Answers share a window per socket, held only while it is busy.** A sliding
window lets a frame point back at the ones before it, the same author and the
same keys, worth 55% on the corpus against 43% for a fresh window per frame.
zlib keeps about 256 KiB per window; held by every open socket that is 3 GB at
12,000 feeds, so a socket takes one at its first compressed answer and gives it
back after five quiet seconds, and the process holds at most 512. Past that, or
when the client asked for `server_no_context_takeover`, answers are compressed
a frame at a time on the event loop's shared deflater. A burst of new sockets
fills the cap, and glibc keeps the windows' freed memory for reuse rather than
returning it: with 12,000 feeds opened at once the relay's RSS stayed about
230 MB above the plain run's, with only the loops' own deflaters still live.

**A live event is deflated once per event loop, and its prefix rides as a
stored block.** The fan-out still encodes an event once: the body is compressed
on an empty window, and each subscription's `["EVENT","<id>",` goes ahead of it
as an uncompressed deflate block, which any inflater reads as the start of the
same message. A server may always decline to refer back, so this holds whatever
the client agreed. What it costs is the socket's window: the client's window now
holds bytes that deflater never saw, so a live frame resets it.

**Level 1, as strfry runs it.** Answers are compressed on the event loop, between
other sockets' frames. On the corpus level 6 bought 2.5 points for half the
speed (30 MB/s against 64). Through the relay's own encoder an answer frame
costs 31 µs compressed against 5.5 µs plain, so a 500-event answer holds the
loop about 13 ms longer; on loopback, where bytes are free, four reads reached
their EOSE in 266 ms against 222. Behind a proxy held to 10 Mbit/s (bandwidth
only, no added latency) the same reads took 0.88 s against 1.71, and at 2 Mbit/s
3.4 s against 7.4.

**Compression leaves the live fan-out's cost where it was.** The body is
deflated once per event per loop (about 32 µs), and a socket's copy of half the
bytes costs less than the plain one (1.2 µs against 1.7). Under `live-bench` the
relay's CPU matched plain at 2,000, 6,000 and 12,000 feeds, and two raw sockets
on one feed, one compressed, saw the same events within noise (the compressed
one a median 4 ms first, at most 15 ms later at p99). What did change is the
load generator's share: its Node clients inflate every frame for thousands of
feeds at once ([live-feeds.md](../live-feeds.md#compression)).

**`client_no_context_takeover` is imposed, so a socket needs an inflater only
while a compressed message is open.** RFC 7692 lets a server require it, and
what clients send is REQs and EVENTs, small and rarely alike. An offer that asks
for a server window under 15 bits is declined, because the JDK's deflater cannot
shrink its window; a client that has a fallback lists it next, and is answered
on that.

**A compressed message is inflated as it arrives, and judged by its inflated
size.** Upstream's first cut inflated a message whole once Netty had aggregated
it, through one inflater per loop; with `InboundFrameDecoder` reading frames
itself, a compressed message is inflated frame by frame, so a frame spanning
reads leaves the inflater mid-stream and one inflater cannot be shared across
sockets. Each loop keeps a few raw inflaters and lends one to a socket from a
compressed message's first frame to its last, given back reset (four kept idle
per loop, the rest ended); buffering the compressed bytes to inflate at the end
would have held up to `MAX_FRAME_BYTES` of them instead. The inflated bytes go
where a plain message's go: held up to the engine's length in bytes, then
scanned for the event id and dropped, so a kilobyte that inflates to megabytes
is answered `OK false` by id like any oversized EVENT; past `MAX_FRAME_BYTES`
on the wire or inflated, the connection closes 1009 after a NOTICE, and
inflating stops there, so a bomb costs at most `MAX_FRAME_BYTES` of inflating
(16 MiB against a 64 MiB bomb in the test). RSV1 is accepted only on a
message's first data frame and only when deflate was agreed; on a continuation
or a control frame, and RSV2 or RSV3, it is 1002. A connection's input then
holds its inbox, one message of at most the engine's length (bytes, then its
string), and while a compressed message is open one inflater (about 44 KB of
zlib state); its output holds a 256 KiB window while it is being answered, 512
at most across the process, given back when the connection ends whichever way
it ends. A streamed compressed message keeps its inflater without a deadline,
as a streamed plain one keeps its 64 KiB head.

**A sign-in check is skipped, not queued, past `TrustNotice.MAX_IN_FLIGHT`.**
Every AUTH by a fresh key started a store walk on the maintenance scope; a
burst of keys was a burst of walks. The notice is a courtesy, so a saturated
relay sends none rather than holding a queue that grows with the burst.

**The ban list is synced before it is renamed into place, and a failed write is
said rather than thrown.** Without the sync a power loss could leave the rename
pointing at an empty file, which loads as no bans at all. A disk that refuses
the write keeps the previous file and logs; the ban already applies in memory,
and throwing turned an enforced ban into an RPC 500.

**A ban list the relay cannot read is refused as unreadable, not as bad JSON.**
The read and the parse shared one catch, so a bind mount the image's uid 10001
could not read stopped the boot with "it is not JSON (AccessDeniedException)",
which sends an operator to inspect a file that is fine. An I/O failure now
names its cause and the `chown`; a failed save carries the same hint.

**`/kind_stats.html` redirects rather than 404s.** The old url is bookmarked
and printed in this repo's own history, and the answer moved rather than went
away: the Kinds table on `/stats.html` covers every kind where the old page
counted only the ones it knew to name.

**The pulse guard is resolved before the schema deploy, and its window opens
with the store.** `PulseGuard` throws when `PULSE_PORT` is set with no
administrator named, and that refusal belongs beside the other settings checks:
a boot that deploys a schema and opens a store before saying "you forgot
`RELAY_ADMIN_PUBKEYS`" costs two minutes to deliver one line. `storeOpenedAt`
is taken right after `VespaEventStore.open`, not at process start or where the
site is mounted, because the page states every total as cumulative over that
window and a relay that spent two minutes deploying before opening the store
would otherwise claim a window that never held those counters.

**Every setting `.env.example` documents has to reach a container.** Compose
injects only what a service maps, and a documented variable that no service maps
does not fail: it is ignored, and the operator gets a relay that quietly does not
do the thing they configured. It happened twice before `ComposePassesEnvTest`
existed: the NIP-86 ban list was read by the relay and never passed through, so
a `.env` ban was silently unenforced, and the pulse page's port was documented
before it was mapped, so the page never appeared. The test is loose about how a
name reaches compose (an `environment:` mapping, a `ports:` entry, a
`mem_limit`, a volume path) and strict about it appearing at all; its `exempt`
map is short on purpose, because every entry is a claim that setting the
variable under compose should do nothing, and an exemption for a deleted setting
is checked for the same reason.

**An HTTP command is a websocket session that ends at its answer.** The body
is the client frame itself, and the handler hands it to `RelayServerBase.serve`,
the same entry the socket uses, rather than calling the store: every limit,
policy, the raw-frame path and the pressure sample come with it, and a later
quartz change reaches both transports at once. The frame is parsed once, to
refuse what HTTP does not carry (AUTH, CLOSE, NEG-*) and to know what ends the
answer, then run with its text, so the policies that judge the wire text still
see it. The answer is the frames
themselves, one per line, because a client then parses HTTP and the socket
the same way, and the last line says whether the answer finished (`EOSE`) or
was cut (`CLOSED`) — a bare array of events cannot tell a dropped connection
from an empty tail. The status waits for the first frame so a refusal is still
an HTTP error; after that it cannot change.

**NIP-98 signs the session in, after the policy chain votes.** A NIP-42 AUTH
needs a challenge round trip a single request does not have, so quartz's
handler proves the key from the `Authorization` header and records it with
`RelaySession.authenticateByTransport`, which asks every policy's
`acceptTransportIdentity` first. Everything in this relay's stack has no
objection by default except `MultiAddressAuthPolicy`, whose quartz parent
refuses until it opts in: it overrides `authorizeTransport` to accept, and sends
no post-login notice, since over HTTP a NOTICE would end the answer. The key is
then in `authenticatedUsers` exactly as after AUTH, which is what
`LensRequiredPolicy` and `ObserverBackend` read. The token must bind the body's
hash, so it authorizes one command.

**NIP-98 tokens are not single-use over HTTP.** The admin rpc remembers every
token it accepts and refuses a second use; the HTTP commands do not. That
memory is one process's, so behind a load balancer it holds per instance only,
against NIP-FE's premise that any instance answers any request; and the body's
hash already limits a captured token to repeating the command it signs, inside
its 60-second window. What that leaves is re-running a gated read for a minute,
which is what NIP-98 servers generally accept.

**The HTTP route gzips its own stream.** Ktor's Compression plugin holds output
until its deflater buffer fills, which measured as the first line arriving with
the last one; the route suppresses the plugin for its 200 and sync-flushes a
`GZIPOutputStream` at each flush point, so a compressed line is a delivered one.
Flush points are "nothing else waiting", so a store page leaves as one write.

**HTTP commands are capped in all, and refused rather than queued.**
`SearchGate` holds one ranked read per connection, which HTTP defeats by opening
a connection per request. A queued request would hold a socket and spend its
deadline waiting, so the gate answers `503` at once. The gate runs before NIP-98
is verified, since the verifier spends the token and a refused request would
otherwise burn it.

**There is no per-address cap.** One was served (`HTTP_RELAY_PER_CLIENT`, two
at a time, keyed behind a proxy by `HTTP_RELAY_CLIENT_HEADER` from
`HTTP_RELAY_TRUSTED_PROXIES`), and removed: an address is not a person. Every
`.onion` request arrives from the one Tor container, so the third onion reader
in the world was a `429`; Tor exits, carrier NAT and office networks share
theirs the same way. The websocket never had one. `HTTP_RELAY_TOTAL` is the
bound.

**The deadline is checked between frames and never interrupts a write.**
Cancelling a write mid-way could leave half a line, or with gzip send buffered
bytes twice (measured: the stream broke with `invalid block type`). A reader
that has stopped reading is bounded instead by a hard stop five seconds past
the deadline, which drops the connection rather than finishing it.

**No negentropy over HTTP.** It was served for a while as `/neg`, one NIP-77
round per request carrying its filter: the responder keeps no state between
rounds but its sealed snapshot, so nothing needed holding. Removed, as upstream
NIP-FE (nostr-protocol/nips#2484) removed it: a stateless round rebuilds or
re-finds that snapshot every round, on a relay that takes writes between them,
where the websocket builds it once per sync; and a mirror peering over HTTP gains
nothing the socket does not already give it. Reconciliation stays on the socket.

**The gzip stream is handed on at 64 KB, not only at flushes.** The route
flushes when no frame is waiting, which in a burst is never; compressed output
sat in the sink's own buffer and a reader that stopped reading left the whole
answer in the heap (measured: 12 MB accepted with nothing read). Draining
past the threshold puts the gzip path under the socket's backpressure like the
plain one.

**The HTTP commands run on quartz's handler.** They began here, standing in for
what quartz did not expose: frames recognised by their text, a NIP-98 key riding
beside the session in a side table, a body re-serialized into a frame string.
The engine half landed upstream (amethyst #4212, its review fixes #4214): a typed
`SessionSink`, `authenticateByTransport`, and the transport-neutral
`HttpRelayHandler`, which this relay now calls. `HttpRelayRoutes` keeps only the
host's part: the bounded body read, the gate, the headers and the gzip sink.

**One URL, whole frames.** NIP-FE began here as three paths (`/req`, `/count`,
`/event`) taking the command's arguments, with the subscription id stripped from
every answer frame. The published text (NostrHub, kind 30817,
`d=nip-fe-nostr-over-http`) dropped all of it: a request is a POST to the relay's
URL carrying the frame a client would send on the socket, id and all, and the
answer is the socket's frames unchanged. A client reuses its NIP-01 parser as it
is, the relay feeds the body to its socket handler, and nothing is rewritten on
the way out. NIP-86 already answered POSTs to `/`, so the two share the route,
told apart by NIP-86's `application/nostr+json+rpc`; with the commands off, every
POST is the rpc's, as before.

**The relay is a public search backend for Brainstorm's Open Ranking.**
ORE-05 has to show each hit's own engine score, which NIP-50 cannot carry: page
assembly drops it, and an expanded subject has only its pointer's placement, so
`POST /search/pubkeys` answers it here. Open Ranking lives in one place,
`api.brainstorm.world`, which serves the whole ORE API and passes this route's
answers through verbatim, so the relay serves no capability document. An earlier
version kept the route private, reachable only from Brainstorm's cluster; that was
dropped, because it ranks nothing a NIP-50 `observer:` search does not already rank,
and a `.onion` forward would have reached past any ingress rule anyway. So it is
public on every address, under the app-wide CORS like every other route, and only
`ORE_CONCURRENCY` bounds it (no per-client cap): a search past it waits up to 2 s
for a slot, as a websocket's searches queue, then is a `503`.
The relay keeps no house observer, not even for this route: a global ORE algorithm
needs one view, and the proxy names it in each request (`observer`), since which
key is the house is Brainstorm's decision, already in its server. The observer's
10040 decides the status and nothing is substituted (ORE-01): one naming a rank
service is that observer's ranking, an empty `200` while the service's scores are
still being mirrored, and a global search whose House Observer has none is a `503`,
never an empty `200`. Nothing asks whether the scores are ready: an earlier version
sampled the service's newest cards before each search to answer a `202`, a second
engine query that eight cards could not settle anyway.

**A search lane lives only while a ranked read holds or waits on it.** The
lanes were created on demand and removed on disconnect, so a ranked read that
reached the gate after its connection's `onDisconnect` created a lane nothing
would remove, and `lanesOpen` drifted upward. Each lane now counts its readers
under the map's own lock and is dropped by the last one to leave, at its EOSE
or when it is cancelled waiting, so the gate needs no disconnect hook at all.

**A live event from a cold author is judged under a relay-wide bound.** Each
such event on each gated subscription launched its own store read, unbounded,
and a failed read was swallowed by `runCatching` along with cancellation. The
reads now run under `ColdAuthorChecks.MAX_IN_FLIGHT` across every
subscription; a check that gets no slot in time is dropped, as the gate
already drops one whose read failed, and both are counted and said once a
minute. A subscription closing is not a failure.

**Cold-author checks coalesce per author before taking a slot.** The bound was
first taken per subscription that saw the event, while the store's
`TrustCells` already merged their reads, so a hundred gated feeds meeting one
burst of cold authors (most of a global feed, on a 60s cell TTL) used the bound
up on waiters and silently dropped live events. One read per author is now in
flight; every other check on that author waits on it without a slot and then
asks its own gate's cache, and only one whose rule reads a cell that read did
not warm (another rank service) reads for itself. Keyed by author alone because
the gate's rules are the store's; the cost of a miss is one extra wait, never a
wrong answer. Waiting checks are bounded separately and far higher, a check
queues up to `QUEUE_MS` for a slot instead of dropping at once, and the
waiters on a failed read fail closed with it. The dropped counts are on
`GET /pressure` as `liveGate`.

**An id two lanes accept at once is accepted once.** The store dedups a regular
event outside its writer lock, so two batches in flight together (the
publishes' lane and the mirror lane, or two workers of one) may both answer
`Accepted` for one id, and quartz's `LiveEventStore` fans out every `Accepted`:
a note published here and to an upstream the sync tails reached every feed
twice, the ~0.5% `dup` column in live-feeds.md. `AcceptedOnce` sits in front of
both lanes and answers the later of two acceptances in flight together
`duplicate:`, which is the truth (the first one wrote it) and what a resend
after the write hears, so its OK is still `true` and it is not fanned out
again. Only submissions in flight together are compared, so an ephemeral event
sent again later still goes out again. Checking under the store's lock instead
would cost a round trip per event under it. `racedAccepts` on `/pressure`
counts them. The fix belongs in `LiveEventStore`, which already counts an id's
submissions in flight, and goes when quartz has it.

**The trust pages are public, and `explain` is bounded and cached.** The pulse
is gated because it quotes what people searched for; every field on
`/trust.html` and `/trust.json` is a count, a phase or a query shape, and
keeping those behind the same gate once let an incomplete projection stay
invisible for days while every other signal read clean. `explain` names one
pubkey, which reveals nothing NIP-01 does not, and is about the projection,
not the person. It is one store read per anonymous request, so `ExplainGate`
caches each well-formed key's answer for 30s (a junk key is never cached, so
it cannot evict a real one) and runs four at once, answering a `503` past that.
An `ok:false` answer is not cached: it describes the engine at that moment,
and cached it kept telling callers the store was failing for 30s after it
recovered; the four-at-once bound is what holds the store's load meanwhile.

**The engine's limits have ranges.** They were parsed as any whole number, so
`MAX_LIMIT=0` or `MAX_MESSAGE_LENGTH=-1` booted cleanly and then refused or
truncated every frame. Each is now positive, `MAX_MESSAGE_LENGTH` at least 512
(the smallest EVENT frame is about 350 characters), `MIN_POW_DIFFICULTY` at most
256, and a `DEFAULT_LIMIT` set above `MAX_LIMIT` stops the boot. An unset
`DEFAULT_LIMIT` follows a lowered `MAX_LIMIT` instead, because a deployment that
only lowered the ceiling meant the default to come with it.

**`RelayMain` reads its environment in one place, before the network.**
`main()` had grown to some 320 lines with about thirty raw `env[...]` reads
between the side effects, a stats interval parsed by hand that accepted
negatives, and `RELAY_HTTP_URL` read twice with different fallbacks: the raw
`RELAY_URL` for NIP-98's `u`, the normalized one for the icon. The reads now
live in tested `…FromEnv` functions (`RelaySettings.kt`, `EnvSettings.kt`),
`readSettings` runs them all, and the ban file and the pulse guard among them,
before the schema deploy (`boot/BootSettings.kt`), and `main()` is a list of named boot steps.
`relayEndpointFromEnv` reads `RELAY_HTTP_URL` once; unset, the origin is
`RELAY_URL` as the operator wrote it rather than the normalizer's spelling
(which adds a trailing slash), because a NIP-98 `u` is compared as text and
admin tools sign the url they were given. A blank value is unset everywhere,
since compose delivers `""` for an unset `${X:-}`.

**`RELAY_INGEST_BATCH` exists because quartz's batch is sized for SQLite.**
Measured on staging on 2026-10-13 under a 5.3M-event kind-3 publish: the store's
write lock was held 93-98% of each 5-minute window, every batch sat at quartz's
64-event cap at 170-320 ms each, and publishing topped out near 200-380 events/s.
Unset keeps quartz's default; the cap is the largest batch `ingest.md` measured
through the store, and the queue holds four batches before a submit suspends.

**What a reader's own data can make a sign-in cost is bounded.** A 10040 is
the reader's to write and may carry up to `MAX_EVENT_TAGS` tags; every rank
service it named went into one store filter and one NOTICE. The store's
`lensOf` reads at most one document per link and names one service, whatever
the list holds. Likewise
`MultiAddressAuthPolicy` remembered every identity a connection signed in as,
and a client can mint keys without end, so it tells at most `MAX_TOLD` per
connection and then stops telling rather than growing the set.

**An ORE answer names whose view ranked it.** Beside ORE-05's `results` and
`ttl`, the body carries the `algorithm` served, the `observer` whose trust
weighted the text match (the pov for `relevance-pov`, the proxy's House
Observer for `relevance`) and the `rank_service` that observer's 10040 names.
ORE-05 defines none of them and forbids none: a separate lookup of the House
Observer (`/.well-known/nostr.json`) can never be bound to one answer, and a
consumer keeping the answer as evidence needs to say whose view it was. They
are unsigned, like the rest of an HTTPS answer, and Brainstorm's server
forwards the body as is, so they reach its clients.

**An ORE answer from part of the index says `"partial": true`.** The search takes
what the reachable nodes hold (`AcceptPartial`), and the answer was returned with
nothing said. The store reports it on the `PartialServed` the route installs. An
observer whose rank service was not found in such a read is a `503`, not the
`422` that says they published no 10040: it may be on the part not read. Its `ttl`
is 10 s, not 300, so a proxy does not hold an outage past its end.

**The relay's heap starts at half its ceiling.** With only `MaxRAMPercentage`, G1 starts small
and grows the heap only when collection passes its time target, which a serving relay never
does: under a 16-socket read mix its heap held near 150 MB of a 4 GB ceiling and collected about
nine times a second. `-XX:InitialRAMPercentage=35` gives the young generation room from the
start: on 20,000 seeded reads (`relay/tools/read-mix.mjs`), 238 collections and 2.7 s of pause
became 23 and 0.4 s, with the same bytes allocated. The memory was already the heap's to take;
the sync keeps the shared default, whose heap its audits fill by themselves (sync-engine.md, "The sync's heap").

**Quartz 2.9.0 took three local copies.** `MultiAddressAuthPolicy` is quartz's
`OptionalAuthPolicy` built over every address (any `relay` tag naming one
accepts, as the restated check did; both sides normalized, which now folds a
default port) and reaches the client through `sendToClient`. `BanListFile`
writes and seeds through `BanStore.toJson`/`seedFromJson`, one consistent
snapshot that also carries the event allow list, roles and claims, which a
restart used to drop; the relay still refuses a quoted kind and a null
reason before quartz reads the file, since quartz's decoder takes both.

**A pubkey setting is one whole token.** `PubKeys` decodes through quartz's
`decodePublicKeyOnlyAsHexOrNull`, which never derives a key from an nsec, but
that decoder (like the lenient one before it) fishes a key out of surrounding
text and takes bare hex. A setting must match an npub or nprofile, `nostr:` or
not, with nothing around it, so `npub1…nsec1…` is refused as a private key and
`npub1… trailing words` as junk, where both used to boot as the npub.

**`NEG_FRAME_SIZE_LIMIT` is 0 or at least 4,096.** The setting was read as any non-negative
number, but negentropy-kmp refuses a session whose frame limit is between 1 and 4,095, and the
relay builds that session only after the NEG-OPEN's snapshot: such a value booted cleanly, then
spent a full id walk on every NEG-OPEN and answered none of them, outside the handler that would
have sent NEG-ERR. It now stops the boot and names the setting, as every other out-of-range
setting does.

**A NEG-OPEN's snapshot is taken as the caller.** Quartz 2.25.2 added a
`sealedNegentropyStorage(ctx, …)` overload whose default drops the context, and
`ObserverBackend` overrode only the old one, so every reconcile was answered as
an anonymous caller and shared one cached snapshot across callers. It now
delegates the caller's overload; the store reads the identity off
`StoreQueryContext` as it does for a REQ.

**A NEG-OPEN every caller reads alike shares one snapshot.** Taking each
reconcile as its caller made quartz key its one cached snapshot by caller, so
signed-in mirrors sending the same waived heartbeat each paid a full walk and
seal and evicted each other, for a set that was every caller's anyway.
`ObserverBackend` sends a filter that reads the same set for every caller
through the context-free overload, the one slot quartz caches for all: one that
names an `observer:` (it wins over the connection), or `include:spam` with
nothing a caller's lens could act on. Anything else is taken as the caller. The
store answers which those are (`ReadShape.answersEveryConnectionAlike`, held
against its own compiled queries). The relay's interim bridge also counted every
extension besides `include` as one a lens might act on, so a waived reconcile
carrying an unknown `sort:`, `language:` without words, `nsfw:`, `domain:` or
`sort:links` was walked once per caller; the store compiles each to the same walk,
and since the store pin carries the answer the bridge is gone. `sort:links`
reranks a REQ by the caller's links, but the NEG-OPEN walk never applies it.
`NegentropyAsCallerTest` drives the boundary cases through `ObserverBackend`.

**What the open NEG sessions hold together has a bound.** A session keeps its
sealed set until it ends, and a client may leave 200 open on each connection,
each up to `NEG_MAX_SYNC_EVENTS` ids. `NegSessions` counts them against an eighth
of the heap, or one set of the largest size if that is more, at the 44 bytes an id
the store's packed set takes; a set that several sessions share counts once. Past
it a NEG-OPEN gets `error: … try again later`, words our own sync reads as passing
and no client as a window too wide. Like the outbound and inbound budgets it is
derived, not set. Quartz tells nobody when a session ends, so each connection's
last policy follows its own: a NEG-CLOSE in `acceptMessage` (parsed as quartz
parses it, since a label may be spelled with escapes), a replacement in
`accept(NegOpenCmd)`, a snapshot that failed or was too large in `ObserverBackend`, quartz's `PROTOCOL-ERROR` and its NOTICE past the
per-connection cap as they are sent, and the disconnect. `NegSessionsTest` holds the
count against the sessions inside quartz under random traffic, and pins those two
texts. Measured on 2026-12-27 (JDK 25, in-memory store), 200 sessions of one
connection over 20,000 events, each filter its own: 449 MB of heap with the
negentropy library's sets, 172 with the store's packed ones, and 72 on a 512 MB heap
where the bound refused 124 of them. A set is counted once it is built, and one
connection had all 200 of its opens building at once, so only so many are built at a
time relay-wide: as many of the largest as the budget holds, 2 to 4, and
connections take turns (`Turns`). The 4 is for the store: on 2026-12-27, against a real
Vespa on the same 4 cores, one connection opened 200 sets of 20,000 ids. Unbounded, Vespa
stopped answering, the store's gate held every read and write, and 198 opens failed. All
were answered in 12.6 s at 2, 8.5 at 4 and 11.5 at 11, while another connection's open
waited up to 0.5, 0.3 and 1 s. The turn is taken round the store's walk, below
quartz's snapshot cache: taken above it, 20 peers opening one filter under steady
writes walked it 10 times instead of once, and a cached set waited behind slow walks.
The bound does not cover quartz's snapshot cache (2 million ids at most), and a client that fills it and answers each session now and then keeps others refused until it leaves. A callback in quartz at a
session's end would replace all of the following.

**A NEG session unanswered for 30 minutes is ended.** Sessions ended only by their
client or with the socket, so an app that never sends NEG-CLOSE and keeps its
connection for live events held each set, and its share of the bound above, for as
long as it stayed. NIP-77 lets a relay time such a query out: the client gets NEG-ERR
`closed: …`, and its connection and its other sessions go on. The clock is the
relay's last answer, which every message a session takes gets, so no inbound NEG-MSG is
parsed for it. It does not run while the snapshot is being built, nor is it read while
the connection's reads are paused, both our own delays. The close goes through the
connection's command queue, behind what the client already sent and never between an
open and its registering. 5 minutes was the first choice and was wrong: quartz's
client, and so our sync, hands a round's ids to a download queue of 6 batches and
answers only once the queue took them all. A 500 KB frame names some 15,000 ids, so a
slow client's first sync is silent for as long as those take to arrive, and 30 minutes
lets them come at 9 a second. Other traffic on the connection is not read as a sign of
life: a client that forgot its session goes on using the socket, and one that is
reconciling may download over another. It is not a setting, and it is no defence
against a client that keeps its sessions alive on purpose; the bound above is.

**An ordinary write keeps the NEG-OPEN snapshots it cannot change.** Quartz
keeps several snapshots and drops on a write only those the write can change
under the store rules, but for a store other than its own SQLite one it treats
every write as able to change every snapshot, and every search as the text
engine's, unless told otherwise, since such a store may gate. Ours gates on
reputation cells and lenses, which a 30382 card, a 10040 provider list, and a
kind 5 or 62 that removes one change for authors the write never names. The relay
first carried its own copy of that write predicate; it now passes the store's
`FilterLocality.writeIsFilterLocal` and `searchIsFilterLocal` as they are, since
only the store knows what its answers read (`liveEventStore` in
`NostrRelayServer.kt`). The search half is what lets a mirror peer reuse a
snapshot: a termless `include:spam` or `observer:` reconcile, the shape peers
send, read nothing a write outside its filter can move. Text cannot be made
local: the store drops hits under a score floor built from bm25, whose IDF moves
with every document in the corpus, so a write the filter does not match can still
move its set. Store changes made outside a publish (expiry, purges, the trust
drain and reconcile) reach no snapshot and are bounded by quartz's 30-second
TTL; while every write dropped every snapshot, the next publish usually hid
that. `NegentropySnapshotReuseTest` drives the signed-in, waived, named-observer
and text shapes through NEG-OPEN; the store's `FilterLocalityTest` holds the sets.

**Each connection holds at most 128 publishes unanswered, and waits at the bound.** Every connection's
publishes share the pipeline's queue (1,000 events, one batch per worker), and a connection's frames are
read one at a time, so a publisher whose `EVENT` found the queue full stopped reading its own socket.
That was the backpressure meant for it, but one flooding socket held the queue full for everyone:
`PublishFloodIsolationTest` measured another connection's `EVENT`, and the `REQ` read after it, waiting
behind the flood. `PublishSlots` (`PUBLISH_IN_FLIGHT_PER_CONNECTION`) bounds what one connection has in
flight; at the bound its reader waits for an answer, so TCP still pushes back on the flooder, and only on
it. Refusing it (`rate-limited:`) instead would have made every bulk client a retry loop for no gain.
Quartz hands the backend's `submit` no connection, so a per-connection policy, last in the stack, marks
each publish it lets through and the clients' lane claims the mark. The mark is keyed by the `Event`
instance, not its id: `RelaySession.handleEvent` submits the very event its policy stack screened. Keyed
by id, two connections publishing one event at once crossed: the first claimed the second's slots (and
waited behind its flood) and the second went through unbounded. A policy that rebuilt the command's
event would leave every mark unclaimed and the bound open, which `PublishSlotsTest` would show. The mirror
lane's tag is keyed the same way: by id, a client publishing what the sync was forwarding could take the
sync's tag, sending the client's copy down the mirror lane and the sync's down the clients'. A mark
nothing claims (the mirror lane took its event) stays behind, and quartz's policies hear no disconnect, so
every 1,024 marks those older than 60 s are swept, counted as strays. The mirror lane's publishes are
left unmarked, since the sync's `RelayWriter` window bounds them already. 128 is twice the 64 relay-bench
keeps in flight per socket; the ceiling is what another connection waits behind, the batch being written
and its own, each up to 128 events per busy connection: at 256 the test's slow store (2 ms an event) put
the other connection's `OK` at 0.66-1.15 s, four of six runs past the test's 1 s; at 128, 0.52-0.66 s. A single-socket bulk import (`amy
publish`'s 2,048) now writes batches at most 128 wide, unmeasured; about eight such sockets (queue / bound)
still fill the queue.

**Impossible kinds and dates are refused, and the future is limited by default.** Correctly signed events of
kind 70000 and -1, and ones dated before 1970 or at `Long.MAX_VALUE`, were stored; the last stayed above
every real note in a newest-first feed. `EventRangePolicy` refuses NIP-01's impossible values always, and
`REJECT_FUTURE_SECONDS` went from off to 900. It is quartz's own policy, which subtracts the clock from the
date, so the largest date does not overflow; the smallest would, and `EventRangePolicy` runs before it. All
are `invalid:` and all sit in the one policy stack that the websocket, NIP-FE's POST and the mirror lane
share. The negative dates already stored are still served and exported: a live relay held two in 4,807
events of one tag. The limit is not in NIP-11: quartz enforces `created_at_upper_limit` as the absolute time
it advertises, so a margin of 900 there would refuse every event. What the mirror does with each refusal is
in [ingest.md](ingest.md).

**A protected event is taken from its author only.** Quartz's session
enforces NIP-70's `["-"]` since 2.40, ahead of the policy stack, so a banned or
disallowed author's protected event is refused for that first. It answers
`auth-required:` whoever asks. An unsigned connection hears that (the
challenge went out on connect); for one signed in as another key
`ProtectedEventAnswer` answers first, as quartz's command handler, with
`restricted:`, NIP-42's word for that and the one `RelayWriter` reads as final.
The mirror signs in as the relay's own key, so a protected event it pulls from
another relay is refused and its band still closes; `auth-required:` there would
read as transient and hold the band open for good. `ProtectedEventTest` drives all three.

**The mirror may update or delete what we already hold with a protected event.** NIP-70 alone
would leave this relay serving the older version for good once an author starts
protecting a profile or a relay list, so a replaceable or addressable from the
mirror is taken when any version of its address is stored (`ProtectedUpdates`).
A protected deletion (kind 5) is taken when it names a held event or address of
its author's, a vanish (62) when it names this relay and something of theirs is
held; else we would serve what its author deleted. The tests are the store's own
NIP-09 and NIP-62 matches, so nothing is kept that erases nothing.
It departs from NIP-70's letter there and nowhere else: it changes
what we already hold of an author, and starts nothing new. It still meets the policy stack,
the signature check and the store's newest-wins, and no other key gets it. The
hook runs before quartz's refusal, so it calls `policy.accept` and the backend
itself and waits for the outcome; the mirror's socket reads nothing else
meanwhile, which costs one batch write per such event. A version the store beats
or already holds is answered from the read alone, so only a real change waits. With nothing held the
refusal closes the band but is left out of the refused ids
(`PermanentRefusals.NOTHING_HELD`): remembered, it would keep the update out
after what it changes arrived. A peer without NIP-77 is not asked again before
its next `refetchThePastSeconds`, so that order heals late.

**A pubkey ban erases in the background, polled from the ban list.** quartz's `Nip86Server` awaits the
purge, and one `store.delete` over an author's whole history holds both store writer locks until it
ends and matches the rest again on every page, so a ban of millions of events stopped ingest.
`BanSweeper` walks the author through the store's `eraseAuthor`, which releases the locks between
batches. It compares the ban list with the ledger every five seconds because quartz tells nobody of an
unban, and because the same comparison finishes an erase a restart cut. It passes over an author until
two passes find nothing: a write admitted before the ban can land after the first. An author in the ledger
and not in the list is forgotten only when this process saw the ban, so a boot that lost its ban list does
not delete ids that nothing can rebuild. A repeated `banpubkey` sweeps again from the start, since an unban
and a new ban between two polls leave the list as it was.
