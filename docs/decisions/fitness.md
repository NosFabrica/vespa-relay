# Fitness pass decisions

The history behind `monitor/.../FitnessPass.kt` (with `FitnessDial.kt`,
`NegOpen.kt`, `FitnessGrades.kt`, `FitnessBatch.kt`, `FitnessWrites.kt`,
`DeferralBackoff.kt`, `FitnessReport.kt` and `FitnessRetirement.kt`), `ConsistencyPass.kt`,
`RelayConsistency.kt`, `RelayCompliance.kt`, `ReachabilityProbe.kt`,
`Silence.kt`, `HostStrikes.kt` and `Unreachability.kt`, moved out of the
source so the code reads on its own. One paragraph per decision; `git log -L`
on the function finds the commit.

**Nothing is published when the instrument returned nothing.** A pass whose
own socket layer was failing graded 3,945 relays `silent` in one sweep; a
re-dial found more than half of them answering a REQ in under two seconds,
most with an immediate CLOSED, and every one of those verdicts had taken its
url off every roster. So a url with no EOSE, no CLOSED and no transport word
on any rung is counted and named, never graded, and the same rule covers the
pre-probe throwing (formerly `dead`), the dial throwing (formerly `silent`)
and the per-url deadline firing. A relay that genuinely never answers costs
one re-dial a pass.

**The batch guard refuses a whole pass, clean-looking verdicts included.**
Every other rule is per url, and the failure it exists for is not: when our
dialling breaks it breaks for all of them at once. `GUARD_SHARE` is a quarter,
deliberately well below the roughly-half share the incident produced, because
a dead url answers (refused, NXDOMAIN, TLS failure) and lands in a verdict;
one dial in four coming back with nothing has never been normal here.
`GUARD_FLOOR` keeps it off batches where one dead host is a large share.

**The silent branch published `restricted` for eleven months, swapped.**
`restricted` means the relay answered and none of the answers was a window,
so it needs a terminal reason; the no-reason case is `silent` word for word.
`quietplace.xyz`, which accepts a socket, serves a NIP-11 document and then
answers no REQ ever, was being published to the network as a relay with a
narrow query policy. `Verdict.RESTRICTED` now has no path to it, on purpose:
a relay answering only shapes we cannot send grades `prime`, because a CLOSED
makes it "speak" and an empty window is read as a drain. Telling those two
empties apart needs a signal `AliasProbe.Page` does not carry.

**The second page is the whole of #187.** 137 relays the mirror aborted for
ignoring the cursor were all graded `prime` and `pageable: true`, because the
pass had only ever asked one page. And `pageable: true` was granted on an
empty first page (26% of the 137), which proves the relay answers and cannot
prove it can be walked; now nothing came back to page from means no claim.
Page two is asked through the rung that answered, since a page two of a
different shape proves nothing, and under its own clock so a cut costs a fact
and not a url.

**The ladder's verdict is handed over before the second page.** When the
`prime` was only returned at the end, the per-url deadline firing during the
second page left the url with no verdict; those urls counted `abandoned`,
`abandoned` feeds the batch guard's blind share, and a slow batch could refuse
to publish any of its own verdicts. The same handover covers the cut-late
branch, which used to throw a settled verdict away with everything else.

**Cut-late was the first theory for #172, and it was wrong.** The NEG-OPEN is
the last step and had no wall clock, so the theory was that slow relays lost
their verdict to the budget every sweep. `FitnessBudgetLiveProbe` refuted it
against real relays: the whole job ran 1.1-11.9s against a 240s budget, the
NEG-OPEN's share never exceeding its own 10s idle window (59ms to 10.1s across
nine relays). #172 was the write loop. The cut-late hole was real and is
shut, and `NegOpen.DEADLINE_MS` exists because the idle window is re-armed by
every round and so bounds nothing on a relay that keeps answering slowly.

**Every verdict write has a wall clock (#165).** The store's HTTP client
carries no read deadline by design, so a response that never comes suspends
its caller forever, and a suspended coroutine holds no thread for a dump to
name. A 13,560-url pass on `vespa-eventstore-staging` finished every dial in
40 minutes and then sat in `measuring fitness` for ten hours with
`attempted == toProbe`; because the sweep holds the monitor's pass gate, the
fast lane stopped too (`passesRun: 0` for the life of the process), masked by
quartz's passive record refresh keeping verdict ages healthy. The deadline is
a minute because a write queued behind a 20k-event bulk commit at ~500µs an
event legitimately waits tens of seconds. `STAGE_PUBLISH` names the write in
the held set so the ten hours become one url on one stage.

**The write result is three-valued.** The first cut collapsed "the store
answered and the write failed" into "published", so a store failing every
write promptly reported a clean pass, the fast-fail shape of the very outage
the loop exists to make loud. A decline also resets the consecutive-wedge run:
a store alternating timeout and decline reached "three in a row" having never
timed out twice in a row.

**The wedge budget is a duration, not a count.** It was twenty timed-out
writes, justified as "twenty minutes lost", the right quantity through the
wrong variable: the cost of tripping is every verdict after the trip, so on a
500-url lane tick twenty is generous and on a 20,000-url sweep it lets 0.1% of
writes straggling forfeit the other 40%. That is how a limit written for a
wedged store fired on a merely busy one every sweep (#172). The consecutive
limit alone would let an alternating store spend four and a half days of
deadlines on one batch while technically making progress.

**The write loop is ordered by url and resumes where the last batch stopped
(#172).** `outcomes` is a `ConcurrentHashMap`, whose iteration order is
arbitrary but stable across passes for a stable url set, so every cut batch
dropped the same tail. `WriteOrderForensicProbe` rebuilt the map from the
20,075 graded records on `search-staging.brainstorm.world` and walked it: the
verdict ages were a staircase (positions 0-12,043 stamped 1.2-1.5h ago,
12,043-15,555 at 29.1-29.9h, 15,555-20,072 at 72.3h), 735 crossings between
written and unwritten where a per-url cause predicts ~9,700, and the same
fresh share in every grade (`prime` 55.8%, `dead` 57.7%, `alias` 61.8%). The
7,881 urls past the newest cut had gone un-regraded for three days. The cursor
is in memory only; a restart starts at the top, which is the same guarantee
from a different offset.

**The write cursor is keyed by label.** One `FitnessPass` serves the sweep
over the whole corpus and the fast lane over a handful of urls every
`fastLaneSeconds` (120 by default), the same object in both lists. A single
cursor was written ~180 times between sweeps by three-url batches, and a lane
tick that wrote its whole batch cleared the sweep's resume point every sweep,
leaving the rotation dead code that looked alive.

**Inherited verdicts are re-signed only when they would change something.**
`measured-at` is the mechanism by which a verdict ages, so stamping it on an
`alias` or `inconsistent` this pass never dialled makes an untested verdict
immortal. Skipping the unchanged ones also cut a third of the loop: 6,192 of
20,075 records (31%) on staging are one of the two free refusals. The
evidence must match as well as the grade, since a url re-folded onto a
different canonical is `alias` both times and not the same statement.

**`rtt-read` is the first page of the rung that answered.** Billing the rung
the relay declined would publish our ladder's shape as its latency, and
timing the whole walk billed a relay capping at ten events for the two round
trips our twenty-event target then costs.

**`auth` is measured only in the positive direction.** Quartz reports
`authRefused` and nothing else, so a relay that challenged us and accepted
our signer is indistinguishable from one that never challenged; publishing
`!auth` off a clean read would tell every reader without our key that a gated
relay is open. Symmetry needs a "was challenged" signal from the client.

**The descriptive half of the record comes from NIP-11 even though no verdict
does.** Applying "nothing from the document" to the whole record produced a
30166 with a verdict and nothing else, which quartz's own convention reads,
inside the TTL, as "checked, could not open". NIP-11 still decides nothing:
this corpus has a relay serving REQs over its declared `max_message_length`
and a fleet publishing no document at all.

**The epoch check moved from every read to a boot-time retraction.** As a
read-time check (`s[4] == FITNESS_EPOCH`) it put our private versioning in
the way of everyone's records: a standard NIP-66 monitor carries no such
element, so no foreign verdict could ever pass whatever the config said about
whose to trust. The claim is ours, so we retract it at boot, the only moment
the constant can have changed, and the read asks only whether the url holds a
verdict.

**`LEGACY_GRADES` is spelled out, not derived from `Verdict`.** A migration
query built from `Verdict.entries` asks for the vocabulary of the build doing
the asking, which is the build whose records do not need migrating. Written
that way it missed every `["s","syncable"]` record, the admitting grade and
the largest group (1,716 of 4,000 on this deployment), while the refusals
survived because their spellings had not changed, which made the miss look
like a working migration.

**The boot retractions are paged and concurrent.** Both read every graded
record because neither the epoch nor the legacy tag can be asked for in a
filter, and both used to do it in one unbounded query (12,374 records on
staging) inside the `runBlocking` the roster's first rebuild waits on. Serial
read-modify-writes over the 17,189 records of the first boot after the grade
move cost minutes of a router that had not started mirroring; sixteen in
flight is safe because every url is a distinct addressable record.

**The consistency anchor is a week, and it took two runs to know.** Walking
each url twice at four depths, the stable relays (`nos.lol`,
`nostr.oxtr.dev`, `relay.lightning.pub`) scored 1.000 at every depth in every
run. The first run alone suggested `multiplexer.huszonegy.world` merely needed
time to replicate (0.446 at one minute climbing to 0.964 at a week); the
second run scored the same relay at the same depth 0.654, so its score is not
reproducible and it is unstable at every depth, as is `fiatjaf.com`
(0.618-0.826). Nothing measured lands between 0.92 and 1.000, which is why the
0.9 bar costs a good relay nothing. A single run would have shipped the wrong
constant; run `RelaySelfConsistencyProbe` more than once before moving either.

**An inconsistent relay is excluded, not downgraded.** A relay whose window
is a fresh random slice has no stable band, so every cycle re-downloads what
the last one took. Measured on this mirror: millions of duplicated events and
cycles stretched from two hours to five by relays re-serving what we already
held. The verdict expires, so a relay that settles comes back on its own.

**`RelayConsistency.replace` moves each url straight from its old verdict to
its new one.** A bulk forget followed by a bulk adopt left a multi-second
window on a fan-out of thousands in which every refusal was gone and none
re-adopted; this object is shared by every stream, and another stream's
`unusable` call inside that window put every inconsistent relay back into its
cycle.

**`RelayConsistency` holds no verdicts; a stability pass returns one outcome
per url.** The two sets were rebuilt from the store at the top of every pass
and read only by that pass, so the store read plus the writes that landed say
the same thing; the one difference is a fast-lane log line, whose "refused in
total" now counts its own candidates instead of the last sweep's. The dials
shared three atomics, two concurrent maps and a locked sample set; each url's
coroutine now returns a sealed `Outcome` into its own slot, and the counts, the
unplaced-reason sample and the decided tally are read after the join. A url
with no slot is one the deadline cut; a slot written first wins over a late
cut. `judge` counts the shared ids once and carries the score.

**A fitness batch is one slot per dialled url, read after the joins.** The
batch held six concurrent maps, six atomics and a key set, and kept "a url is
in at most one of outcomes, deferred, unmeasured" with `containsKey` checks
scattered through the dial. Each url's coroutine now writes one `Slot` (a
sealed `Result` and its flags; the deadline's `cut` runs on that coroutine,
and the NIP-11 child writes only `reading`), and once the dials and the
documents have joined, the guards are functions from the earned map to what
they withhold. The fields that outlive a batch are plain maps: every reader,
the lane's `backingOff` included, runs on the one scheduler coroutine, except
`pending`, whose size the status thread reads. Two log details moved: the
abandoned urls named are the first 32 by name rather than the first 32 cut,
and verdicts tied on count print in batch order rather than hash order.

**The consistency pass has no per-pass budget, and it filters out folded
urls.** The budget it once carried stopped a pass measuring its whole set. A
folded url is never dialled, so measuring it is spent on a question nobody
asks; on a polluted store two thirds of a candidate set folds away, and
letting them through delayed the survivors' verdicts by several six-hour
passes.

**The undecided urls are a partition, with a cause under `silent`.** A pass
over a discovered corpus decides a few hundred urls of several thousand, and
the rest were one number that read as a gate getting nowhere when most of it
was a dead corpus re-asked every six hours. `report` walks the candidates once
where it used to make four passes and then a filter of the whole map per row,
seven times over five thousand urls. `dialled` counts sockets opened, not
`wanted.size`, since a url `canDial` held back is work that never happened.

**An auth refusal followed by silence ends the filter ladder.** On
`filter.nostr.wine` the first ask is refused in 1.6s and every later ask on
that connection is answered with nothing, each waiting out the full idle
window; the pass used to fall through to the kinds pair regardless because the
refusal was flattened into "proved nothing". A refusal alone no longer ends it:
`chorus.bonsai.com` refuses one shape for our key ("At least one matching event
requires AUTH") and serves profiles and relay lists to anyone, so the ladder
asks the next shape and stops only when that one goes silent. A url refused for
our key that served nothing on any shape is `auth-refused`.

**The consistency verdict write is not wrapped in `runCatching`.** It runs
inside the per-url deadline, and a swallowed cancellation let `measureOne`
return normally while the job was cancelled: the url was filed `abandoned`
after `decided` had counted it, and the published partition stopped summing.
Verdicts are written per url so a restart mid-pass keeps what was proved.

**The paired walk was once staged, with a comment claiming concurrency.** The
two REQs are now genuinely in flight at the same instant over one connection,
so "the answer changed" cannot be blamed on elapsed time.

**The compliance bars are provisional.** Ten percent and three events have
not been taken against the network; `RelayComplianceProbe` is the instrument
and it asserts nothing. Both must be crossed because a share alone refuses a
relay that got one of three wrong and a count alone refuses a firehose that
got three of five hundred wrong; the relay this exists for gets essentially
all of them wrong. The evidence string names strays below the bar so the
corpus of records is how the bars get re-taken.

**The TCP pre-probe short-circuits only on proof.** `TcpProber` answers with
a Boolean, so a refusal and a timeout arrive as the same value; acting on it
this pass called 5,001 urls unreachable in an hour, of which 732 across 423
hosts answered a REQ perfectly well. A failure is re-run once for its cause
and believed only for what `Unreachability` accepts. The probe once signed
its own records through quartz's `RelayMonitor.observer`, which made two
writers for one fact and rewrote `created_at` constantly because that monitor
listened to every socket the fan-out opened; the fitness pass is the single
publisher.

**`Silence` matches timeout before refused.** Quartz relays the socket
layer's text as `WebSocket Failure: <message> (<ExceptionName>)`, and for a
refused port the message is `Failed to connect to localhost/127.0.0.1:1`,
which carries no "refused" at all; the `(ConnectException)` suffix is the
whole evidence, so an explicit timeout in the same string must win.

**`HostStrikes` reports which of its two skips applied.** The two were one
number, and they carry opposite retry policies: a known-dead url is out until
our signed `dead` verdict ages past its 24h TTL, a struck-out one only for the
rest of this cycle. The durable reason is checked first because it is the one
with the longer reach.

**The TCP pre-probe is skipped for anything Tor routes.** `TcpProber` resolves
and connects directly from this box, so for a Tor-routed url it answers about a
path the transfer never uses: a `.onion` fails name resolution while up, and
under `SYNC_TOR_ALL` it would connect to every discovered relay in the clear.
`shouldPreProbe` is the one predicate for that, and the websocket dial is the
only verdict on those urls.

**`HostStrikes` counts failures per authority, not per url.** The outbox model
mints one url per user on a filtering relay, so a per-url counter never reaches
a threshold. The authority is `host[:port]`: a subdomain is not folded into its
parent, and two ports are two relays. A host that delivered anything this cycle
is never treated as dead, whatever its siblings did.

**A dial's connect word earns `silent`, not `dead`.** `Silence` reads text,
and `dead` is a signed public claim that hides the url from discovery, so it
rests on what proves it: the typed pre-probe (`Unreachability.proves`), or
the server taking the connect and refusing TLS or the websocket upgrade. A
name, refusal or route word from a dial the pre-probe had just let through
is as likely our resolver or route as the relay, and read as `dead` it put
"temporary failure in name resolution" on someone else's server.
`FITNESS_EPOCH` went to 3 with it, so the verdicts signed under the old rule
are taken back at boot.

**The pre-probe says whose side a refusal is on.** It answered one Boolean,
and with Tor's SOCKS port down that `false` covered every `.onion` (every url
under `SYNC_TOR_ALL`), which the fitness pass signed as `dead`. `Reach`
separates the relay's host proved unreachable from our transport not
answering; the second is unmeasured and feeds the batch guard's blind share,
as it always did in the stability gate.

**Pre-probe proof is believed only beside a network that reaches others.**
Our resolver failing (`EAI_AGAIN`, an `UnknownHostException`) or our egress
rejecting (a `ConnectException`) proves every host gone at once, and the blind
guard never saw it because those urls landed in a verdict. `Unreachability`
now reads a temporary resolver failure and an unreachable network as our side,
and the batch withholds its pre-probe `dead` when no dial reached a server (at
any size, so the fast lane too) or when the pre-probe failed more than
`DEAD_GUARD_SHARE` of a batch past `GUARD_FLOOR`. Three quarters sits well
above the near-half share of name and refusal failures a real sweep has shown.
Only the `dead` verdicts are withheld: a
false trip costs those urls a cheap re-probe, not every grade in the batch.

**Fitness grades `alias` off every stored fold, not off the batch's collapse.**
It read `Collapsed.aliases`, which holds a fold only when its canonical is in
the same set. The fast lane passes only the urls named since its last look, so
a known alias arriving without its canonical became a stand-in, was dialled
and signed `prime`, and the next sweep re-signed it `alias`. `foldsAmong`
answers from the stored verdicts alone.

**The first hand-over is graded on page one.** `settled` handed over `prime`
before compliance was decided, so a per-url deadline firing during page two
published `prime` for a relay whose first page alone was `noncompliant`. Page
one is now judged before the hand-over; the final grade on both pages still
replaces it when the dial finishes.

**A fitness batch reads its standing verdicts once.** The folds, the stability
refusals and the grades it must not re-sign were three loads of the same
records, each a chunked `#d` query over the batch. They are one
`RelayVerdictRecord.load` now, taken after the earlier passes have written, so
nothing they decided is missed. A load that fails measures nothing that batch
rather than dialling aliases blind. The per-write `currentRecord` read stays:
the edit is a read-modify-write and must see what the record holds at write
time. The sweep's other reads (the dead set, our records, the fold's world, the
stability gate's load) are per pass and were left alone.

**Verdict writes run several at a time.** Each was a whole record edit (read,
sign, insert) done one after another while the pass gate was held, so a sweep
of thousands of verdicts spent most of its write phase waiting on round trips.
`writeEach` runs `WRITE_CONCURRENCY` of them at once, safe because each url is
its own record. The per-write deadline is unchanged; "in a row" is counted by
start order, so a slow write landing after quick answers to later ones is not a
run, and each wedged write charges the budget its share of the slots rather
than its whole wall time. The cursor still stops on the write that tripped the
limit.

**The stability gate writes after its dials, not inside them.**
`publishConsistency` ran inside `dialEach`'s per-url deadline while holding the
dial permit, so a store slower than the relay's deadline had the write
cancelled: the verdict was lost and the url filed `ABANDONED` after `decided`
had counted it. The pass now keeps each decided url's numbers and writes them
after the dials through `writeEach`, under the write deadline the fitness pass
uses.

**The pre-probe looks a host up once, and only a resolver's "no such name" is
proof.** Run in a network namespace with no route out, every lookup failed with
EAI_AGAIN, yet the retry read it as proof: the JVM caches a failed lookup and
answers the second one with the bare hostname, so the reason was gone. The probe
now resolves and connects itself in one go, a temporary failure or an unreachable
network is our transport being down, and an `UnknownHostException` proves
nothing unless its words say the name does not exist.

**A batch where nothing reached a server withholds its `silent` too.** The same
dark run published `silent` for every IP-literal url, because only the
pre-probe's `dead` was withheld; a transport word in a batch nobody answered is
our network's word.

**A refused upgrade is graded by its status.** Against real relays every
"upgrade refused" `dead` was a 502/503, a Cloudflare 530, an auth or payment
wall, or a missing path, and relay.damus.io answered 503 and then 101 seconds
apart. A 5xx earns no verdict and is measured again, 401/402/403 is
`restricted`, and only the rest is `dead`.

**The pre-probe judges a host over all of its addresses.** It kept only the
last address's failure, so the order the resolver listed them in decided the
verdict: IPv4 refusing and our IPv6 route missing read as our outage, an IPv4
timeout and an IPv6 refusal as proof. Now one open socket is `REACHABLE`, proof
needs every address to fail with proof, our side needs every address to fail on
ours, and any mix is left to the dial. The addresses share one 8s deadline (5s
each at most) rather than 5s apiece, and the probe stops once its answer can
only be `REACHABLE`. It blocks on its own view of the IO pool sized to the dial
concurrency, so the guard in front of 128 dials does not hold the shared 64
threads.

**A lookup with no reason left in it decides nothing.** The JVM answers a
cached failed lookup with the bare hostname, so the pre-probe could not place it
and let the url through, and the dial, hitting the same cache, published
`silent` "the name does not resolve". A bare `UnknownHostException` is now
`Reach.UNEXPLAINED` and the url is not dialled; and since the pre-probe has just
resolved every name it lets through, a name word from the dial is our resolver
and earns no verdict either.

**A status line outranks the words in its reason phrase.** `Silence` matched
TLS words before upgrade words, so a CDN's "Expected HTTP 101 response but was
'526 Invalid SSL Certificate'" read as our handshake failing and was signed
`dead`. A response that carries a status is an HTTP answer and is graded by the
status: 429 is rate limiting, anything else an upgrade refusal, so a 526 is a
5xx and earns no verdict.

**A url set aside is not a dial that went blind.** A 5xx, an `.onion` behind
our Tor proxy not answering, and a lookup with no reason in it all landed in
`unmeasured`, which is the batch guard's blind share, so a CDN incident or Tor
going down refused every clearnet verdict in the batch and the log blamed this
router's dialling. They are now `deferred`: reported on their own line, never
published, and outside the blind share, which is taken over the dials that went
out (a 5xx went out and was answered, so it stays in the denominator). A 5xx
also counts as a server reached for the dark-network guard. `unmeasured` keeps
the dials that got no answer at all, our clearnet transport failing included.
The dark-network guard judges the Tor dials apart from the clearnet ones: a proxy
that hangs with its port open times out every onion, and the clearnet relays that
answered beside them are no proof that Tor worked. Tor's own "Host unreachable" is
that proof for the service it names, and a monitor whose few onions are all gone has
no other; it counts only beside a clearnet server reached, since a Tor with no
network answers the same.

**An unexplained lookup counts as blind once per host.** Setting it aside
outside the blind share took the batch guard's alarm away exactly where it is
needed: live, in a network namespace with no route out, 484 of 498 urls failed
their lookup with no reason in them, the guard saw 4 dials go out, and the pass
logged them as set aside and "NOT counted as this router failing to dial". On
healthy live passes no url failed that way. One host's cached failure still
repeats across every path it serves, so the share counts distinct hosts, and the
pass names the lookups on their own line.

**A dial's TLS failure is believed only when our own handshake fails too.**
Through an intercepting TLS proxy on our egress, fourteen relays were signed
`dead` "the TLS handshake failed" while a direct handshake to each succeeded,
and since a TLS failure counted as a server answering, neither the dark guard
nor the blind guard could catch it. Now the pass opens its own handshake on the
pre-probe's direct route under the default trust, checking the name on the
certificate as the dial's client does: a certificate failure or a server's
refusal there makes `dead`; a success is our transport and earns nothing; a
dropped connection, a timeout, or a Tor-routed url (not checkable from here)
earns nothing either. Those two are deferred, not blind. A TLS failure never
counts as reaching a server, and when the confirmed ones pass a quarter of the
batch's direct wss dials they are withheld as our truststore or clock, which
fail every handshake at once where real certificate faults are a small
minority. At any batch size, so a fast-lane batch rarely signs a TLS `dead`
and leaves it to the sweep.

**Below the guard floor, proof needs more servers reached than urls proved
gone.** A batch under `GUARD_FLOOR` was held to `reached == 0` alone, so one
success (an onion, an IP literal, a name still in our cache) vouched for every
other url the pre-probe failed, which is exactly what our resolver answering
NXDOMAIN for everything looks like. A small batch now withholds its pre-probe
`dead` (and its `silent`) when more urls were proved gone than reached a
server. The fast lane pays for it with a delay: those urls are graded by the
sweep, whose batch is past the floor.

**A stopped batch resumes at the earliest write that did not land.** The
cursor was the write that tripped the limit, which with sixteen in flight is
whichever wedged write happened to finish third, so writes started before it
that never landed were skipped to the back of the rotation. `writeEach` now
records which writes were stored and hands back the earliest one that was not
(wedged, declined or never started). No write is launched once a limit has
tripped; those already in flight may finish.

**A url the fold has not decided waits behind its server's stand-in.**
`prime` says "canonical", and fitness read that as "not a known alias", so
every path of a server the fold had not decided was graded on its own: on
staging 1,135 prime urls sat on 153 servers, `rrr.pupupu.monster` with 71
(it serves 19 events, under the fold's 20-event floor, so no fold can ever
decide it), and the `FOLD_EPOCH` bump to 3 made every standing fold
undecided at once. Per server (hostname plus an explicit non-default port),
one undecided url stands in: a decided twin of the same endpoint, else the
server's canonical, else its preferred url. The rest are not dialled and
their standing `prime` is withdrawn rather than replaced, because whether a
path is its own relay is the fold's claim, and an `alias` written for it would
be a claim nothing measured. A fast-lane batch reads the other urls of each
candidate's server from the last sweep's candidate set, so the stand-in is the
same url whichever lane grades it.

**The sweep publishes which servers are prime more than once.** `sharedHosts`
on the fitness row groups the sweep's prime urls by server and names the
fold's word on each. A path-routing relay (an inbox beside an outbox) belongs
there; `unproven`, servers with two or more prime urls the fold has not
measured apart, does not. Over a sweep only: a fast-lane batch is a handful of
urls, and a census over it would read as the roster shrinking.

**The boot retraction reports on the fitness row.** It is a paged walk of the
whole graded corpus plus a write per stale grade, and every pass waits on it;
after the `FITNESS_EPOCH` bump on staging it ran for over forty minutes with
every monitor row at `starting`, which reads as the six-hour clock. The row
now says `retiring` with a `verdict` position.

**Writes the store did not take are replayed, not dropped until the next
sweep.** The first sweep after a staging restart measured 36,889 urls in 75
minutes and then wrote almost none of it: 13,116 verdicts unwritten, and the
withdrawals skipped because the batch had stopped, so #259 took back no
`prime` for six hours. The cause is in the store, not the relays: every write
in this process, the mirror's 1,000-event ingest commits and the monitor's
one-record edits alike, takes the store's single `writes` mutex
(`WriteLocks.writes` in vespa-eventstore), and a single insert holds it across
its whole admission, three to five Vespa round trips. With ingest at 16,483 of
16,384 queued and negentropy id snapshots averaging a second a page, a verdict
edit waited behind every queued commit past its 60-second deadline; since boot
that process had spent 81 hours of cumulative lock wait against 14 of hold.
Each grade and withdrawal the store refuses now stays in memory with the time
it was measured, and the monitor replays them every five minutes without
dialling; a later measurement of the url replaces one. `pendingWrites` on the
fitness row says how many wait. The queueing itself is the store's to fix.

**The ladder asks five shapes and steps past a refusal.** It asked a bare
filter, then kinds 1, then kinds 39000, and moved on only from silence: a
CLOSED reached the probe as an empty page, so a relay refusing the bare filter
was graded `prime` on "an empty anchored page" without ever being asked
anything it serves. On staging that grade was 437 of 1,555 `prime`s. A battery
over 76 of them sorted them: haven-style relays that close a bare filter
("can't handle empty filters") and serve every kinds filter; indexers that
serve only kinds 0 and 10002 (purplepag.es: "filters must specify at least one
kind"); NIP-29 hosts that answer only kinds 39000 without an `h` tag; spaces
that close everything to a non-member even after our AUTH; and relays that
answer every shape with an empty EOSE. `AliasProbe.SHAPES` is now bare, kinds
1, 0, 10002, 39000, shared with the fold's yardstick search; `AliasProbe.Page`
and `Window` carry the CLOSED words apart from an EOSE. The first shape that
serves events is graded and named in the evidence; a relay that heard every
shape and closed each is `restricted`, or `auth-refused` when every refusal is
NIP-42's `auth-required:`; one that answered every shape empty stays `prime`
and its evidence says so. Group metadata is a complete list served whatever
the cursor, so a relay graded through kinds 39000 carries no `pageable` claim.
No epoch bump: each grade is re-taken on the next sweep. `RelayShapesProbe`
prints the per-shape answers and the grade for any list of urls.

**Unused monitor code is deleted, not kept for later.** `HostStrikes` lost its
last caller when the visit pool replaced the dynamic cycle, and its test kept
it compiling; `ConsistencyPass.applyVerdicts`, `RelayConsistency.adopt` and
`forget`, `ReachabilityProbe.canDial`, `FitnessPass.pendingWrites` and
`AliasMonitor.generation` were the same: reachable from tests alone. A test
that asserted a real property through one of them now asserts it through the
record or the path production takes (`replace` for a lapsed verdict).

**`silent` needs a transport word that is evidence.** The silence branch
signed `silent` for everything `Silence` did not route elsewhere, which took
in an HTTP 429 (a server answering), terminal text the table has not been
taught (`UNKNOWN`), and a relay that CLOSED one shape and went quiet on the
others. None of those supports "never answered": a rate limit and an
unrecognised word are deferred and measured again next pass, and a partial
refusal is deferred as a server that answered. Only `REFUSED`, `NO_ROUTE` and
`TIMEOUT` still earn `silent`.

**A queued write is dropped only by a decision that replaces it.** Each batch
cleared the queue for its candidates before it had measured anything, so a
batch the guard then refused threw away the grades and withdrawals an earlier
batch had earned, and a batch whose standing read failed left an old `prime`
queued to be replayed after the stability gate had refused the relay. The
queue is now cleared per url once the batch has decided that url, and the
replay reads the record first: a write a later grade has overtaken, or a
`prime` the stability gate or the fold has since contradicted, is dropped.

**The replay's read has the write deadline, and the queue follows the sweep.**
`flushPending` read the record over the queued urls with no clock while
holding the pass gate, so one read that never answered stopped every sweep and
fast-lane tick behind it. The read now runs under the write deadline; a read
that times out or fails is logged as such and leaves every write queued for the
next retry. The queue was also never pruned: a url that left the candidate set
(excluded, held out as dead) kept a write retried every five minutes, which
could land as a claim about a url the monitor no longer measures. Each full
sweep now drops the queued writes for urls it does not name.

**An unrecognised failure counts as blind, once per host.** Deferring words
`Silence` does not know took them out of the batch guard's denominator and
out of its blind share at once, so a broad failure on our side (connection
resets, EOFs, OkHttp's `Canceled`) set every url aside and never tripped
REFUSING TO PUBLISH. They are counted as an unexplained lookup is: blind, once
per host, so one host's paths failing alike are one blind dial and a socket
layer failing everywhere refuses the batch.

**A url a relay deferred backs off before it is dialled again.** The three
deferrals added for 429s, unrecognised words and partial refusals wrote
nothing, and the fast lane drops only urls holding a grade younger than a
sweep, so a relay that 429'd us and sits in any fresh relay list was dialled
again on every 120-second tick, by the stability gate and by fitness. Every
deferral where the relay's side ended the dial (a 5xx, a rate limit,
unrecognised words, a partial refusal) now starts an in-memory, unsigned
backoff of one sweep period, or as long as a `Retry-After` in the failure text
asks, capped at a day. The fast lane's candidate set leaves those urls out
before any pass sees them, and the sweep skips them too; since the next sweep
starts at least one period after the deferral, it is the one that dials again.
A url that answers clears its backoff.

**A standing `prime` does not outlive a relay that keeps deferring.** Deferring
writes nothing, so a `prime` measured before the relay began refusing stood for
the whole 30-day TTL and kept it on every roster that selects on the grade. A
sweep now withdraws it (`retireFitness`, the same path a waiting url's grade
takes, so nothing negative is said) once the url has deferred two full sweeps
in a row, a backoff still running counting as deferring, or as soon as it
defers with a grade older than two sweep periods. The fast lane never
withdraws: one tick is not a pattern.

**The NIP-11 fetch has its own dispatcher and a clock over its queue.**
`RelayDocument` enqueued on the client `PeerClient` shares with the mirror's
live tails, whose dispatcher is sized for sockets across both planes, so a
document could wait behind tails, or hold a slot a tail needed, and OkHttp's
call timeout starts only once a call leaves the queue. Each fetch now runs on
a dispatcher of its own sized to the passes' dials over both transports
(one document per dial), four at a time per host. Cancelling the caller still
cancels the call.

**The pre-probe says when no address took a connect inside its whole window.**
Every url `MonitorProfileProbe` saw hang a dial for its full idle window and
then fail `Connect timed out` (203 across the three passes of a 1,500-server
sample) had already timed out at the pre-probe, and was judged `REACHABLE`
because a timeout proves nothing. `Reach.UNANSWERED` is that case, and only
when every address was handed the whole `PROBE_TIMEOUT_MS`: a timeout beside a
refusal, our own missing route, or a window the deadline shortened is still
`REACHABLE`, and a second address is not dialled on a window too short to
count. The fold declines it, since it publishes nothing about a url that never
answers. Fitness still dials it, because `silent` is the dial's word on the
dial's own window, and so the stability gate walks it too: a few unanswered
hosts in each profiled sweep answered the longer dial, one of them `prime`, and
the first cut of this skipped the gate for them (`gateDials`, pinned by
`ProbeDeadlineTest`).

**A pre-probe answer no claim is signed on is reused for up to an hour.** All three
passes pre-probe the same hosts within a sweep, and the fold once per path, so
an unanswered host cost five seconds of a dial permit three times over.
`REACHABLE` and `UNANSWERED` are remembered per host and port for `REUSE_MS`,
or the sweep period when that is shorter, so each sweep's fold asks afresh; both
still end in a dial or in no claim. Proof is asked
afresh every time, since `dead` is signed on it, and so is our own side. Fitness
spent 619 permit-seconds pre-probing in the sample, and 81 after.

**The NIP-11 document is fetched beside the dial, not before it.** The two
fail independently, and a host that hangs one usually hangs both, so the
document's ten-second clock was paid in full in front of every dead url's
ladder: 13.5% of fitness's dial time in the sample, 1.3% beside the dial. It
is joined by the batch, not by the url: a url waiting on its document after the
dial ended held a dial permit for up to the document's whole clock, so the
permit now goes back with the dial and the document is bounded by its own clock.
The pre-probe likewise runs before the permit is taken; `ReachabilityProbe`
bounds its own concurrency, and its lookup has its own clock because the
resolver cannot be cancelled.

**A url waiting on the fold on a server that answered HTTP is asked once.** The fold
fingerprints what a path serves, so a path its server will not upgrade (a 404,
a 410, a web page answering 200) gives it nothing to compare and is never
decided; it waited behind its server's stand-in forever, ungraded and
re-dialled by every fold pass. Production's records held 3,413 such urls on
179 servers with another url graded, and its fold dialled 3,642 urls in a pass
that decided 2. Fitness now asks each one once, when some url on its server
stands graded as having answered HTTP (`prime`, `restricted`, `auth-refused`,
`noncompliant`, `unpageable`, or `dead` for a refused upgrade; a server down at
its stand-in answered 503 at all 87 of its paths), and grades it `dead` only when the refusal earns `dead`
under the existing rules; any answer, a 5xx, a wall or a rate limit leaves it
waiting with nothing written, and a cut one stays outside the batch guard. In
the profiled sample it graded 135 such paths (`relay.ngit.dev` 45 of 46,
`pyramid.fiatjaf.com` 57) for 350 permit-seconds, with fitness's wall clock
unchanged; checking only beside a stand-in graded in the same batch took a
second dial phase and 27 seconds more, for the same paths a sweep later. The
first cut keyed on the stand-in being `prime`, which missed every server whose
graded urls were walls or refused upgrades (550 stuck urls on 30 servers in
production): a stand-in is by construction ungraded or `prime`, since a refusal
moves the role on, so the server's other grades are what say it is up.

**A held url inherits its stand-in's proof about the socket.** The pre-probe and
our own TLS handshake test a host and port, which every path on them shares, but
only the stand-in was dialled, so a dead server's paths were graded one per
sweep as each took the role: `haven.almostmachines.dev`'s 113 at four sweeps a
day is four weeks. A held url on the stand-in's socket (`DialTarget`, the scheme's
port where none is written, so `ws://` and `wss://` on one host stay apart) now
takes that `dead` with its evidence, after the TLS and dark-network guards, so
it inherits only proof that survived them. Production held 597 urls on 39
servers this way.

**`Unreachability` is quartz's.** Quartz 2.9.0's copy reads the same words
(glibc's, macOS's, Windows'; the image is glibc, so musl's "Name does not
resolve" is missing from both) and walks the cause chain for our own side,
so an OkHttp dial wrapper around `Network is unreachable` stays quiet.
`RelayFacts` writes through quartz's NIP-66 tag codecs and `RelayDocument`
maps NIP-11 limits through `RequirementTag.fromNip11`, each key still read
on its own; `RecordEdits.edit` is `RelayDiscoveryEvent.edit`.

**The boot retirement is one walk.** `retireStaleEpochs` walked our graded
records through `#l` and `retireLegacyGrades` our records through `#s`, and a
url both found was retired twice. `FitnessRetirement.retireStale` walks our records
once, asks each one the two questions the tag filters asked (an `l` value among
our grades with our label on an older epoch; an `s` value among the old grade
words), retires the union once, and counts the retirements that landed rather
than the ones attempted. A store that cannot be walked now skips both
retirements together, where the second walk used to run anyway.

**The boot retirement's edits read off its own scan.** They read their records
off the sweep bracket's walk, which the first edit took inside its own
`EDIT_DEADLINE_MS`: a corpus slower to walk than that cut the walker, each waiter
restarted it with less time, and nothing was retired while the boot waited, the
corpus walked twice besides. `retireStale`'s scan reads the same filter, so it now
keeps what it read and opens the bracket over it (`beginSweep(walked)`, newest
per `d`): one walk at boot, under the scan's own page clock, and no edit pays for
a walk. A url the scan missed costs its edit a `#d` read, as in a sweep. The edit
deadline is a constructor parameter, so `RetirementWalkDeadlineTest` runs in a second.

**The second page and the NEG-OPEN stay in sequence.** Both go to the url on
the same client socket. Run together, a relay that caps the subscriptions one
connection may hold, or rate-limits them, can refuse one of the two because of
the other: a second page refused that way leaves `pageable` unmeasured, and a
NEG-OPEN refused in words `Refusal` does not know as load is published as
`nip77 = false`, a signed negative claim about a relay that does speak NIP-77.
The order also decides which facts a per-url deadline cut leaves on the record.

**`rtt-open` is the document call's first connect, and a redirect stays on the
url's host.** One document's listener sees every connect its requests make, so a 301 from `http://` to `https://` overwrote `openMs`
with the TLS connect to `:443`, an address the `ws://` dial never opens.
`ConnectTimer` now keeps the first completed connect, the one to the url's own
address. Redirects are still followed for the document on the url's own host,
since an `http`→`https` or trailing-slash 301 is that server answering for the
address the websocket shares; a document served by another host is dropped, since
its software and NIPs would describe another server under this url's signature.
The other host is not asked at all: `RelayDocument` follows each redirect itself,
since OkHttp's own following connects to whatever address a stranger's `Location`
names. The websocket dial follows no redirect, on any host.
`ConnectTimerRedirectTest` and `RelayDocumentTest` hold both.

**A document's clock starts when its call leaves the queue.** The ten-second
wall clock covered the wait for one of the dispatcher's slots, four per host, so
documents queued behind slow ones on a many-path host expired without being
asked, and the record lost the software, the NIPs and `rtt-open` (never a
verdict). The clock is now OkHttp's `callTimeout`, which starts when the call is
dispatched and again for each same-host redirect, and the wall clock over queue and call together is a looser
`OUTER_FACTOR` of it, there only so a slot that never frees cannot hang the
batch, which joins every document. `RelayDocumentTest` queues a document behind
one that holds its slot for a whole clock.

**A dialled url left with no result is abandoned.** Every path through the
pre-probe and the ladder files a result, and the per-url deadline files
`Abandoned`; only a stray `CancellationException` ending a url's coroutine
leaves `DialSlot.result` null, and such a url fell in no `FitnessBatch` bucket,
so the batch guard's blind count missed it and a batch broken on our side could
publish the verdicts the rest earned. `FitnessBatch.abandoned` now counts a
non-held slot with no result, as `ConsistencyPass` files a missing outcome
`ABANDONED`; a held url still writes nothing either way and stays outside the
count. `FitnessBatchUnfiledTest` holds both.

**A grade needs every shape answered.** With nothing served, one empty EOSE beside
silent shapes was `prime` on "answered every shape it was asked empty", and a relay
throttling us on every shape was `restricted`. A shape that went silent
(`PARTLY_SILENT`) or was turned down for a passing reason (`PUT_OFF`, read by
`Refusal`) now defers the url with its backoff. A refusal of our key still outranks
both, since it is the relay's answer about us. The cost is a relay that words a
standing refusal as a bare `error:`: it stays ungraded rather than `restricted`.

**`nip77 = false` needs a refusal or an unanswered ask.** Every
`NegentropySyncException` was signed as a decline, quoting quartz's `UNAVAILABLE`, so
a socket lost mid-reconcile said a relay does not speak NIP-77 and the sync skipped its
audits. Quartz's typed `failure` decides now: `REFUSED` for a standing reason, in the
relay's own words, or `SILENT` before any round completed. Silence counts because the
same relay had just answered a REQ, and a relay may ignore a verb it does not know;
the evidence says "left unanswered", not "declined". A disconnect, a connect timeout, a
throttle, an overflow (which a relay that speaks NIP-77 answers) or no type at all signs
nothing, and the sync still tries an unmeasured relay.

**A refused second page is not a drain.** `pageBelow` read a CLOSED as an empty page
and signed `pageable = true` on a walk that never happened. It is now no answer.
`FITNESS_EPOCH` went to 4 for these three rules.

**The relays that answered before vouch for our dialling.** The batch guard took its
quarter over every dial, and a relay list is a stranger's text: 200 urls that open a
socket and say nothing, listed beside 60 healthy relays, had `MonitorStressProbe`'s
sweep refuse to publish, and it would have refused every sweep they stayed listed.
Names that do not exist did the same to the `dead`s and `silent`s through
`DEAD_GUARD_SHARE`. `answeredAsBefore` asks the urls whose standing grade says a server
answered (or, ungraded, whose stability verdict does, which is what covers a cold
sweep), and where at least `GUARD_FLOOR` sites of them were dialled and no more than
`GUARD_SHARE` went quiet, the network is ours and working, and the clearnet guards
stand down. When our own dialling breaks those relays go quiet with the rest, so the
incident the guard was written for still refuses. They are counted by site
(`siteOf`, a name's last two labels), or one wildcard name would be enough of them.
Tor keeps its own guard, and a deployment that knows fewer sites keeps the old rule.

**One site's unheard dials have a share of a pass.** A relay that sends an event inside
every idle window and never an EOSE holds its permit for the whole per-url deadline,
in every pass, and a wildcard name makes thousands of them: at 100 permits and a
240-second deadline, 5,000 are over three hours of each pass. `SiteBudget` charges a site the
permit time of its dials that heard nothing usable, and past ten deadlines the rest of
the site waits for the next pass, undialled, ungraded and outside the guard. In the
stress probe 300 such names cost each pass about one deadline, the dials already in
flight, against three without it, and more names no longer add to that. The dials are shuffled, so a shared domain (`duckdns.org`)
does not leave out the same relays each time. Production's widest honest site had 35
quiet servers, inside the share. A list naming thousands of separate domains still costs
what it costs: nothing here bounds that.

**What a relay says about itself is cut to what a record can hold.** The store refuses
an event with a control character, a lone surrogate or too many tags, and a grade
quotes the relay's refusal and its NIP-11 document. A relay that stopped serving us and
put a NUL in its `CLOSED`, or 30,000 entries in `supported_nips`, had each later grade
refused and kept its `prime`, which `MonitorSoakProbe` showed over every sweep it ran.
`RecordEdits` drops those characters from every tag it adds, and the document gives
at most `MAX_NIPS` distinct nips and `MAX_FACT_CHARS` of `software` and `version`. The
widest of 40,606 production records held 113 tags.

**A run is judged and written in slices, and what an outage of ours spoiled is redialled.**
The pass dialled everything, then judged it as one batch, then wrote. `MonitorFaultProbe`
breaks our own side in the middle of a sweep over 2,400 honest relays, and two faults cost
the whole of it: a restart at 80% kept no grade, and five seconds with no network had the
batch guard drop every grade, those earned before it too, with nothing dialled again until
the next sweep six hours on. A run is now cut into slices of `SLICE_DIALS` dials or more,
each judged and written while the next is dialled. The next slice starts when the one
before has fewer dials left than the gate has permits, so its slow ones cost no idle time.
Slices are whole servers at random, not the order dials finish in: names that do not
resolve finish first, and a batch of those reads as a dark network. The Tor urls ride the
first slice, beside clearnet ones the guards need, because its few permits take as long
as the rest of the run. The same restart now keeps the slices behind it, about three
quarters of the grades.

What a guard refused or withheld is `owed`, with the silences of the same slice, and the
scheduler redials only that after `retryMs`, doubling until the next sweep since an outage may last.
Two slices in a row that our network failed stop the run and the rest is owed undialled. A relay that
answered last time and went quiet in a slice the guards believed is owed one redial: an
outage can be too short for a guard's share. For the same reason `silent` now waits for a
second miss as `dead` does. A refused slice starts no backoff except where a server's own
answer asked for one, or the redial would leave out the relays whose sockets our outage cut.

A store that hangs or refuses in the middle of a sweep cost no grade before this either:
the replay lands them.

**Only a dark clearnet stops a run, and a slow store slows only its own writes.** An audit of
the slices found four faults, each in what one slice did to the next. A guard withholding
TLS verdicts counted as our network failing, so with 40% of 600 relays failing their
certificates two slices ended the run and half the healthy ones went ungraded. Those
verdicts are now owed and the run goes on, as it does when only Tor looks dark. The guards
and the writes shared one lock, so a store that hung stopped the dials at the second slice:
they have one each. Each slice waited the write deadline out for itself, close to half an
hour over a production sweep of 28 slices, with the lane and the replay waiting behind it.
Once a slice's writes were stopped, the later ones queue theirs for the replay until
`retryMs` has passed. And a slice found dark started the backoff of every socket that broke
in it, which kept those relays out of the redial meant for them.

**A silent relay is waited out once a sweep, not by the gate and by fitness both.** A url
that never answers has no stability verdict, so the gate walked it every sweep, and fitness
dialled it again minutes later. In `MonitorStressProbe` such relays held four fifths of the
permit time of each pass. The gate now leaves the walks it waited out in `SilentWalks` and
fitness grades off them, through the same guards and with the document still read. The cost
is that `silent` rests on one look in a sweep instead of two. Fitness's own ask is a
smaller one a slow relay may answer where the gate's failed, so the walk stands in only for
a relay fitness's own dial found silent in the last `OWN_LOOK_SWEEPS` periods, a day of the
default sweep. A relay new to us, or one that answered fitness last time, always gets its
own dial. Only a timeout, a missing route (Tor's slowest answer) or no word at all is
reused. Every other failure comes back at once and is asked for afresh, and so is a walk
the per-url deadline cut, since fitness asks for less in the same time. The looks are in
memory: a restart costs one sweep of them. With `-DstressSweeps=2` the second
sweep's fitness pass went from 16.4 s to 10.4 s, 712 permit-seconds of silence to none, and
every grade was the same.

**`dead` on a relay that answered last time waits for a second look.** One refused
connect signed it, and a `dead` holds the url out of every pass for a day, so a relay
that restarted under the sweep's one connect was off the roster until the next day. A
url whose standing grade says a server answered keeps that grade at the first miss, and
is called `dead` by a dial half a sweep or more later that finds it gone again. The cost
is that a relay really gone keeps its grade one sweep longer, which any relay that dies
between sweeps already does. The guards run first, over the misses too. A grade
older than `DEFERRED_SWEEPS` periods buys no second look, so a monitor that keeps
restarting, and forgetting its first misses, still gets there.

**The slow `rtt-read` on stale verdicts (#172) was a confound.** The round trip and the verdict's stamp are written by one
edit, so a record not re-taken carries an old reading. Binned by the verdict's age, the actual symptom, the median was flat:
664 ms fresh, 675 at 11 h, 680 at 29 h. Neither raising a stream's `maxAgeSeconds` nor widening the per-url deadline was a
fix: no bound short of "never expire" holds a verdict nothing re-takes, and a cadence that depends on the deadline is the bug.

**What `unpageable` aborts on staging turned out to be.** #187 read 137 `prime` relays aborting visits as relays that ignore
the cursor. Six ask shapes against the named relays, the mirror's own legs through quartz's own pager included, all drained,
and a twenty-minute run of the real pool over all 137 aborted none that way. The mirror's own full ingest queue was silencing
the sockets (visit-pool.md, "A walk stalled by our own ingest queue"). The second page stayed, because one page is no
evidence of paging whoever was at fault.
