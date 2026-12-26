# Alias fold decisions

The history behind `peers/.../fold/RelayAliases.kt` and `monitor/.../AliasProbe.kt`,
`AliasFolding.kt` (with `HostFold.kt`, `HostDials.kt` and `FoldWriter.kt`) and
`AliasMonitor.kt`, moved out of the source so the code reads on its own. One
paragraph per decision; `git log -L` on the function finds the commit.

**The fold exists because relay lists mint urls without limit.** Measured on
this store, 7,333 discovered urls stood for 1,147 distinct `host:port`
endpoints, and weighting each by how many lists name it, the popular relays
were dialled 10.7x over. `HostStrikes` cannot help: it evicts an authority
that goes silent, and every one of these answers.

**Probing runs on its own clock, not inline in a sync cycle.** Folding inline
put a multi-minute probe pass between "discovery finished" and the first byte
on every cycle: 1:19 for a 225-url list in the Docker run, and a production
list is two orders of magnitude wider. `AliasFolding.applyVerdicts` reads
verdicts on the critical path; `measure` dials on `AliasMonitor`'s schedule.

**The candidate set is derived inside the pass, not submitted by streams.**
When streams pushed their worlds in, the first pass after a boot saw whichever
had finished discovering first: 34,997 urls waited six hours for a pass they
missed by three minutes. One `ALL_STREAMS` row rather than one per stream,
because grouping within a stream never folded a host whose urls were split
across two.

**Passes never overlap, sweep or fast lane.** `RelayVerdictRecord.edit` is a
read-modify-write with no compare-and-set on one addressable record per url,
so two passes writing one url at once silently drop a tag. The fast lane runs
the stability gate before fitness (it used to be fitness alone): a relay was
being graded `prime` and admitted to every roster before anything had asked
whether it answers the same question twice.

**A sweep with one url is not empty.** The "fewer than two" guard was written
when the monitor ran only the fold; once per-url passes joined, a router
discovering exactly one relay never graded it and every visit-mode roster was
permanently empty, issue 139's symptom by another route. The fold refuses a
world of one itself.

**The fingerprint is paged, from one shared anchor half an hour behind the
clock** (a minute, until the measurement under "The anchor is half an hour
back" below). Across 60 live hosts, `max_limit` was 500, 100, 1024, 2100, 10000,
nothing, or 0, and purplepag.es answers `{"limit": 1000}` with `CLOSED
blocked: limit too high`. Unanchored, `nos.lol` against `nos.lol/cipher-zulu`
scored 0.41 and escaped the fold on exactly the busy relay where duplication
costs most.

**The probe target is 500, not 1,000.** Re-measured over 35 hosts and 112
fold decisions, 500 agreed with 1,000 on 108, and all four disagreements were
`espelho.girino.org`, which cannot reproduce its own window. Median cost was
1.4s and 562 KB against 3.4s and 1,464 KB; 200 measured the same 520 KB
because the page is asked whole either way.

**The ask ladder is bare, then kinds, then kind 39000.** 46 of 229 hosts in a
full-corpus sweep refused a bare filter with `CLOSED blocked: can't handle
empty filters`, taking 892 urls out of the fold, and every one retried
answered a kinds filter. khatru's groups mode refuses any unscoped query
(`must have 'h', 'e' or 'a' tag`); kind 39000 is the one window it serves,
verified on `groups.satsdisco.com` (55 ids), `groups.0xchat.com` (1,302),
`groups.fiatjaf.com` (16) and `relay29.notoshi.win` (27).

**A group-list window has its own floor, and a shared-id minimum.** Over 21
live NIP-29 hosts the kind-39000 window was min 1, median 9, max 1,302;
`DEFAULT_MIN_SAMPLE` admitted 7 of them, a floor of 3 admits 16. A pure ratio
cannot hold at that width: `{a, b, x}` scores 0.667 against a seven-id leader
and would fold `x`, a group nothing else serves, for the record's whole TTL.
Every live pair measured shares its list entirely, so three ids in common
costs the honest case nothing.

**A credential refusal ends the ladder.** On `filter.nostr.wine` the first
ask is refused in 1.6s and every ask after it on that connection is answered
with nothing, so six rungs cost 61s per url. A refused credential is not a
complaint about the filter.

**A thin window can fold but cannot clear.** `relay.damus.io/lantern-oscar-dynamo`
answered with zero events and was about to be recorded, for thirty days, as a
relay in its own right. Every path that writes a negative claim keeps
`minSample`; only `sameRelay` gets the filter's bar.

**Unmatched members are compared to each other, not just to the leader.**
haven splits `/inbox` from the public pool and `/inbox` sorts first, so on
`haven.calva.dev` six minted paths each shared 96 of 500 with the leader and
were published as six distinct relays while sharing everything with each
other. Against cluster heads rather than every pair, so `nostr.ac` with 20
genuinely distinct endpoints stays linear.

**Reproducibility gates only the negative claim.** `fiatjaf.com` self-scores
0.638 while its two paths score 0.787 and 0.730 against it, and those folds
are right; `multiplexer.huszonegy.world` is the same shape (self 0.594,
siblings 0.622 to 0.870). The bar of 0.9 sits in an empty gap: stable relays
score 0.998 and 1.000, the broken ones 0.435 and 0.694, and `fiatjaf.com`
scored 0.000 on a single page asked twice seconds apart.

**A failed reproducibility check restores the store's verdicts, not
`forget`.** `forget` also dropped the verdicts adopted moments earlier, so the
fan-out saw a host's settled duplicates as separate relays until the next
apply, and the card drew `0 of N checked` on a pass that decided plenty.

**`ws://x` folds onto `wss://x` when both answer.** A scheme is not an
endpoint; no relay in this corpus serves a different pool on plain `ws`. The
pairing costs one extra dial per pass per unmeasured plain url, bounded by
the 103 `ws://` urls in 1,852. The windows keep a one-directional veto so a
`ws://` serving 500 beside a `wss://` serving nine is never folded away.

**A group nothing can be read from folds on the shared name.** This is the
one fold that rests on no measurement. Over 45 multi-url hosts from live relay
lists it fires on three, and one is `filter.nostr.wine`, whose
`/npub1…?broadcast=true` paths are four users' feeds behind a payment wall.
It is on by default because a url nothing reads from is mirroring nothing;
what is lost is the day the relay starts answering, until the verdict lapses.

**The yardstick search walks past the preferred url.** The pathless url is the
right survivor but can be the one that will not answer (a paid front door, a
dead bare `.onion`). `asia.azzamo.net` had 12 urls at containment 1.000 and
folded 11 in five seconds once anything on the host could hold the ruler.
Three attempts, because they are sequential and a dead host costs three idle
windows in a row.

**"Exhausted" is a url that was asked and was silent, not one the search
looked at.** Counting a url the transport guard declined as exhausted removed
foldable urls from the member walk for a whole pass whenever Tor was
momentarily down. The sweep's stand-in yardstick must also clear
`usableWindow`: taking the first window let five ids beat forty and sent a
foldable host to a 24h cooldown.

**Undecidable hosts get a one-day cooldown, held in memory.** Groups are
probed widest first and a host wearing dozens of paths is exactly the shape
that cannot be decided, so `relay.lightning.pub` (four folds in two seconds)
and `multiplexer.huszonegy.world` (four in fourteen) queued behind
`espelho.girino.org` every pass. Not a signed record, because "we could not
measure this" is a fact about our pass. The first cut missed the fourth exit,
a leader that compared nothing.

**Verdicts are written as each group finishes.** A cold-store pass runs for a
quarter of an hour, and a restart during it lost every fingerprint.

**Every dial has a wall-clock deadline of twelve idle windows.** A pass built
from bounded calls still hung 74 minutes on one url of 12,374, holding the
fitness pass and three streams: quartz's `idleTimeoutMs` is an idle window,
disarmed by a relay that never stops sending and by the `onEvent` hook. The
deadline was the first theory for issue 172 and was wrong; the write loop was
the cause, and `FitnessBudgetLiveProbe` measured the nine relays named there
at 1.1 to 11.9s against a 240s budget.

**A page can carry events and a refusal at once.** `chorus.bonsai.com`
refuses a 500-limit ask as anti-scraping and answers the retry with 100
events plus `auth-required`; returning on the flag before ingesting threw
away a served window.

**`spoke` counts a CLOSED, not just an EOSE.** `anyRelayServed` is EOSE alone;
reading `blocked: limit too high` as silence skipped the fallback-page retry
and took every relay capping under 500 out of the fold.

**The second page is the only evidence of paging (issue 187).** A first page
that fills the target never moves the cursor, so `pageable: true` was a
statement about one anchored page. In one 11-minute staging window, 137
relays the mirror aborted as `UNPAGEABLE` were all graded `prime` and tagged
pageable, 49% of aborted visits. Eight dialled directly all advanced the
cursor, so this is not a reproduction of that fault; the argument stands on
its own. Page two keeps page one's `kinds`, null included, or a drain proves
nothing, and it gets no slack because the cursor is the relay's own stamp.

**The probe page is sized from the target.** `over` left every caller at 500,
so the fitness pass asked each relay for 500 to reach a verdict it had after
20: one sweep over 923 urls grew a 20,347-event store to 369,210.

**NIP-42 waiting is quartz's derived default.** `pendingOnAuthRequired = true`
was passed here with an A/B against `auth.nostr1.com` arguing ~19s per
auth-gated leader; amethyst #3905/#3906 made the default `hasAuthResponder()`
and bounded the wait by the auth rather than the idle window.

**The whole recorded world is grouped, survivors only.** A url arriving alone
on a host whose siblings dropped out of the candidate set was a group of one
while a record folding it sat unread. Urls that folded away are left out: on
a polluted corpus they are tens of thousands of members that exist only to be
walked past, and a group whose survivor is absent would elect a known
duplicate to lead it.

**An absent survivor re-elects, through `standIns`, never `aliases`.**
`relay.typedcypher.com`'s four paths folded onto a bare host that then stopped
upgrading the websocket; its `dead` verdict held the survivor out, all four
unfolded and were graded `prime`, and because `dead` lapses in 24h and a fold
stands for 30 days the host alternated between four prime urls and one dead
one twice a day for a month. The stand-in is routing only: `FitnessPass`
signs an `l=alias` record for every entry in the map it is handed, and
`publishFitness` owns that tag.

**`collapse` is one pass with one `canonicalOf` per url.** It was a `map`, a
`filter` and an `associateWith`, each re-deriving the stand-in, over 12,374
urls in front of every roster tick.

**`replace` is one walk per url, not a bulk forget then a bulk adopt.** The
map is shared by every stream and the monitor; between the two walks every
fold in the store was missing, and another stream landing there dialled the
duplicates for a whole cycle with nothing reporting it.

**`replace` resolves chains against the store's answer, not the live map.**
The end of each chain is computed from the verdicts as read, so the result does
not depend on the order the store returned them in, a cycle resolves to nothing,
and a url whose chain leads back to itself is skipped rather than pinned as its
own duplicate, which would leave it `measured` forever. `endOf` and `resolve`
stay separate for that reason: one reads the store's answer while the live map
is mid-update, the other reads the live map while learning.

**Containment at half, not a symmetric ratio near one.** One dial may be cut
short by the peer's `default_limit`, and a truncated window is still the same
window, so the test is how much of the smaller window appears in the larger.
The two windows are seconds apart against a moving feed, so near-identity would
fold nothing on exactly the busy relays where duplication costs most.

**The probe page matches the target, and the fallback page is tried
unconditionally.** 500 is the cap most hosts advertising `max_limit` publish,
and asking over a relay's cap risks a refusal rather than a truncation, so a
relay serving a full page answers in one round trip. A refusal and an empty
relay are indistinguishable at that layer, so an empty first ask is always
retried at the humbler page.

**`unresolved` tests `measured`, nothing narrower.** A leader everything
folded onto is a canonical, which a hand-written predicate did not count, so
every fully folded group was re-dialled once per pass forever.

**The next-pass countdown is unset while a pass runs.** A countdown computed
from the constant rendered as `measuring · next pass in 0s`, which reads as a
pass that is late rather than one in progress.

**The fast lane does not bump `generation`.** The counter has no reader in the
router today, and making the lane move it would be an unobservable behaviour
change; worth revisiting the day something reads it.

**`collapse` leaves two cases alone on purpose.** A present but un-dialable
survivor, and an elected stand-in that the caller's own gate then drops, are not
handled there: the stand-in election only fires for a survivor absent from the
candidate set, and a survivor that is present but does not answer is the
fitness pass's `dead` verdict to take, which then holds it out of the next set.

**`applyVerdicts` reads into a view of its own.** It adopted the store's
answer for whatever set it was handed into the fold's live map, and the
mirror's roster hands it one stream's urls outside the monitor's pass gate:
`replace` over that narrower set dropped the canonical mark of every url
whose alias sat outside it, mid-fold. The read path now builds a throwaway
`RelayAliases` from the same load, and only the fold's own pass replaces.

**A refusal of our key is not an answer the shared-name fold may rest on.**
`leaderPrint` counted an auth refusal as "spoke", so a host where every path
rejected our NIP-42 key folded on its hostname alone and signed public
`same-as` records across what may be distinct relays: a refusal reads the same
from any server. Auth-refused urls are now unmeasured for that rule, and
`FOLD_EPOCH` went to 3 with it so the folds signed under the old rule stop
being read.

**A plain canonical yields the lead to its secure twin.** `leaderOf` keeps an
existing canonical as the yardstick so a new alias cannot re-point a verdict,
and when that canonical was a `ws://` url every later path folded onto the
unencrypted endpoint (`relay.damus.io/yankee-india` → `ws://relay.damus.io/`
on staging). A plain canonical whose `wss://` twin is in the group and not
folded now hands it the lead; the plain url is then measured against it and
folds as a scheme twin, and its old aliases follow the chain.

**The roster's fold view also holds back what the fold has not decided.**
`applyVerdicts` returns `waiting` beside `aliases` and `standIns`: each
undecided url onto the url fitness grades for its server, computed from the
monitor's known set (`ServerIndex`, indexed by server so a roster rebuild
does not walk forty thousand urls per stream) so both sides name the same
stand-in. Trailing
slashes, after a path or a query, and the scheme never name a different
endpoint for this rule (`/ar` and `/ar/`, `?reject=3,6,7///` and its longer
runs): a url waits on its decided twin first. Quartz's normalizer keeps those
urls apart, so the records stay two; only the grade and the roster are one.

**Who stands in is one rule, and never a url proven to be another relay.**
Fitness and the roster elect through `eligibleIn`: a url the monitor knows,
not inconsistent, standing ungraded or `prime`. A stand-in graded as refusing
(restricted, silent, auth-refused) hands its server to the next path on the
next sweep, or one refusing root would keep a path-routing server off the
roster for good. A url measured `distinct` is never a stand-in: it is proven
its own relay, not proven to be the undecided path beside it, and holding the
outbox behind the inbox would send the outbox's authors to the wrong relay.
That holds for a canonical the fold also cleared: on lang.relays.land `/es`
is its own relay that `/es/` folds onto, and electing it held the quiet `/ar`
behind a different language. A
stand-in that itself waits on a twin hands its server straight to the twin, so
no map has a chain for a one-hop re-key to stop halfway along. And where the
monitor knows a canonical the stream does not name, the roster folds onto it
rather than electing an alias in its place, which put one relay on the roster
twice.

**The consistency pass waits on the fold too.** It walked every url the fold
had not folded away, so a server whose paths were all undecided was
paired-walked once per path. Over Tor that is the expensive case: staging's
status page showed `yzzss…onion/bravo-lima-yonder`, `/ember-glyph`,
`/india-yankee` each "holding for 2m · paired walk" on a socket of the 32 Tor
allows, 27 paths of one hidden service that answers on none of them. It now
takes `AliasFolding.heldAmong` from the same `ServerIndex` fitness reads and
walks only the stand-in; the rest report under their own reason, `waits on the
fold behind another url of its server`, so the candidate set still divides
once. In staging's records, 374 `.onion` servers carry more than one path
(2,581 urls): on 292 of them (2,008 urls) no path answers at all, so no
yardstick exists and the fold cannot decide them; on 64 the root is `prime`
and every other path answered the upgrade with HTTP 404, correctly `dead`; 18
folded. Tor's SOCKS replies were also untaught: `SOCKS: Host unreachable` (the
hidden service could not be reached) and `SOCKS: TTL expired` read "a reason we
do not recognise" on 1,399 of the 2,533 silent onion urls. `Silence` now places
them as `no route to the host` and `it never answered in time`; the grade is
`silent` either way, so no epoch bump.

**The yardstick search walks past a thin window.** It stopped at the first
url that answered at all, on the reading that a thin window is a fact about
the host. On a path-routing host it is a fact about the path:
`lang.relays.land/ar` served 7 events and `/zh` and `/es` 500 each, disjoint,
so the whole group was "no yardstick" for good and waited behind a root that
serves a web page. The search now goes on with two budgets, because the
cap existed for silence: `YARDSTICK_ATTEMPTS` (3) urls silent or declined,
each costing a deadline, and `THIN_ATTEMPTS` (12) thin answers, each one
short page. Three was not enough on its own: `/ar`, `/ca` and `/cs` sort first
on that host and are all quiet. The first thin window is kept for the
scheme-twin exit. A host thin everywhere costs twelve small probes a pass
instead of one. No epoch bump: a
yardstick found this way is held to the same bars, so nothing an earlier
verdict concluded changes.

**Why some hosts stay undecided, as far as a full local run showed.** A sweep
over 196 production relay lists (1,997 urls, 292 on the hosts #258 names)
left 155 hosts undecided: 121 with no yardstick (mostly a single url that
cannot answer, now also the thin-first case above), 21 our own transport, 12
nothing to compare, and `relay.nostr.net`, whose leader shared 237 of 500 ids
with its own second walk under the pass's load. Alone, the same walk repeats
at 0.98 over 45 seconds at a 60-second anchor and at 1.00 at deeper ones,
which read as "the anchor is not the cause". **That was wrong**: 45 seconds is
too short a gap to see it, as the next paragraph measures. Undecided costs one
roster entry per server, not one per path, because of the waiting rule above.

**The anchor is half an hour back, because a minute-old window does not
last.** Re-run over all 36,293 clearnet urls with the guard's line naming the
second walk's size, every one of the 25 hosts that failed it got a FULL second
walk (500 ids, 122 for fiatjaf.com) sharing 0 to 237 of the first: not a
relay throttling or our transport cutting the walk, but a different window
from the same anchor. Under a full sweep the second walk comes minutes after
the first, since every member is fingerprinted in between. Walking the same
anchor again after a gap, alone and unloaded:

| host | 60s anchor, +1 / +3 / +7 min | 10 min anchor, +3 / +7 / +15 min | 1 h anchor, +3 / +7 / +15 min |
|---|---|---|---|
| `yabu.me` | 500 / 500 / **1** | 500 / 498 / 481 | 500 / 498 / 494 |
| `relay.agentry.com` | 500 / 500 / **0** | 484 / 451 / 413 | 493 / 473 / 454 |
| `relay.primal.net` | 479 / 475 / **118** | 500 / 499 / 495 | 495 / 495 / 494 |
| `nos.lol` | 489 / 486 / **257** | 500 / 498 / 497 | 495 / 495 / 495 |
| `temp.iris.to` | 498 / 498 / **260** | 500 / 498 / 497 | 500 / 500 / 499 |
| `relay.nostr.net` | 334 / 332 / **146** of 344 | 350 / 347 / 346 of 350 | 321 / 321 / 321 of 326 |

At a minute the window holds for a few minutes and then collapses, so recent
events leave a relay after it has served them (the cliff at five to seven
minutes looks like NIP-40 expirations; what it is matters less than when). At
ten minutes and deeper the collapse is gone. A slower drift remains on hosts
whose 500 ids span over an hour (`relay.agentry.com`, `relay.binaryrobot.com`
and `schnorr.me` decay almost identically, one backend; `relay.angor.io`
likewise), which loses 2-3 points a minute at any depth and is somewhat
smaller the deeper the anchor. `relay.damus.io` answered at half an hour and
errored at an hour, twice, which caps the depth. No relay in either run sent a
NIP-01 `rate-limited:` refusal, so quartz's back-off handling (pinned at
`25a3f37c83` for it) has nothing to act on here. No epoch bump: a verdict
taken at the old anchor was proved at that anchor.

Validated by the same full replay at thirty minutes: hosts failing the guard
went from 25 (30 on the previous quartz) to 1, `tamby.mjex.me`, whose second
walk never answered; aliases from 14,436 to 15,300; undecided hosts from 708 to
680; every other grade within run-to-run noise, and still no server with two
unproven primes. `relay.damus.io`'s root went ungraded in that run because it
answered the upgrade with HTTP 503 during fitness, its per-IP budget
(`read bandwidth budget exhausted (1048570 bytes/min per IP)`, worded as
`ERROR:`, not NIP-01's `rate-limited:`), which fitness rightly defers.

**The yardstick ladder is the fitness pass's shapes.** `leaderPrint` asked a
bare filter, kinds 1, then group metadata, so an indexer refusing the first
and empty on the second never gave a window and its paths could not fold.
It walks `AliasProbe.SHAPES` now, and the group fingerprints through whichever
shape answered.


**Fold writes go through the same bounded writer as the other passes.** They
were each wrapped in an empty catch under only the record edit's own two-minute
deadline, one group's verdicts after another while the pass gate was held, so
a store that stopped answering stalled the stability gate, fitness and the
fast lane behind the fold, and a failed write was counted as learned with
nothing logged. `VerdictWriter` is `writeEach`'s limits held across a whole
pass: each write under `PUBLISH_DEADLINE_MS`, and once the wedge limit or
budget trips every later group's writes are refused rather than waited on.
Groups still write as they finish; only a write the store took counts as a
new alias, and the unwritten are logged and measured again next pass.

**What the passes hold in memory is bounded by what a sweep names.**
`RelayAliases`' three maps, `RelayConsistency`'s two sets and the fold's
cooldowns only ever grew: `replace` touches the urls it is handed and nothing
else, so a url that left the candidate set stayed in memory for the life of
the process. A full sweep now drops everything outside its world (the fold's
candidates plus every survivor the record names) and every lapsed cooldown.
A fast-lane batch is a handful of urls, never the set, so it prunes nothing.
The store stays the authority; a url that comes back is re-read from it.

**The fold is an immutable view per pass, and a group returns what it
learned.** `adoptWorld` replaced the whole world from the store at the top of
every pass, so the maps carried across passes were vestigial: only the
test-only fallback in `applyVerdicts` read them, and `retainOnly` and `forget`
existed to bound them. `RelayAliases` is now a value built once per pass by
`FoldReading.view(held, urls)`; `learn` and `foldOnto` return a `Learned` delta
and leave the view alone, and `plus` is the one place a fold lands, where four
copies of the same three-map update kept the invariants before. Each group
returns its landed delta, undecided reason, cooldown and dial count, and the
pass merges them after the join, so a write the store refused is never learned
and a host that cannot reproduce itself discards its delta instead of
re-resolving every chain in the store. A group is one host, so its own
`Semaphore(DIALS_PER_HOST)` replaces the per-host map. `applyVerdicts` and the
`aliases` parameter are gone: every reader goes through `FoldReading.readBack`,
which says when the store could not answer. One log detail moved: a fast-lane
fold's "N known" counts its own world's folds, not those the last sweep held.

**A stopped writer stops the dialling too.** Once the pass's `VerdictWriter`
stopped, every later fold write was refused, but each group still searched
for a yardstick, fingerprinted its members and walked the reproducibility
check, dialling a whole sweep's hosts to prove things nothing would record. A
group now checks the writer before each step and, once it has stopped, ends
as `WRITES_STOPPED`: unresolved, with no cooldown, since the store failed and
not the host. The shared-name fold logs only the folds that landed.

**A failed walk over every verdict falls back to a narrower read.** Folding
under `readStanding` skipped the pass whenever `loadAll`'s paged walk threw,
where the code before it read the candidates' own records and went on. The
fallback is back: the candidates plus the other urls on their servers, read
by `#d` like `load`, so the pass still acts on what the store says and never
signs blind. Only when that read fails too is the pass skipped.

**A probe ask resets quartz's reconnect backoff before it subscribes.** After a
failed connect, quartz holds a relay back for its reconnect backoff and only
the 60-second keep-alive tick dials it again, so the ladder's next shape (and
the stability gate's kinds pair) subscribed to a relay nothing was dialling
and sat out a whole idle window. `MonitorProfileProbe` over 1,500 servers of
production's corpus found that pattern, a refused upgrade or a 503 followed by
20 seconds of nothing, behind two thirds of the fold's and the stability
gate's dial time and nearly half of fitness's. `AliasProbe.over` now calls
`resetBackoff(url)` before every ask, which leaves an open socket alone, so the
second shape is a real second dial costing what the first did. Dial time fell
from 4,808 to 1,894 permit-seconds in the fold, 6,984 to 1,773 in the gate and
7,207 to 3,689 on fitness's ladder, with the same grades.

**A clearnet dial that ran out of time on the first rung ends the ladder.**
The next rung is a fresh dial on the same clock. `Window.dialTimedOut` is our
dial failing on a `Silence.TIMEOUT` word before any answer, at the connect, the
TLS handshake or the upgrade, and `AliasProbe.endsLadder` is the one rule:
`leaderPrint` returns unspoken, fitness grades `silent` off that rung (the
grade the second earned), and the stability gate skips its other pairs. No url
in the profiled sample served after a timeout on an earlier rung; the `c…e`
urls there are CLOSED-then-served. That sample has no `.onion` urls, and a Tor
circuit is rebuilt on every attempt, so a Tor-routed url keeps its second rung
(`retriesTimeouts`) until a profile with Tor says otherwise.

**The fold dials at most four urls of one host at once.** A group's members
were all launched together, up to the pass's whole permit budget against one
server, which some servers answer with 429s and 502s for the overflow, and a
member refused is a member the fold cannot fold. `DIALS_PER_HOST` sits in front
of the pass's gate, so a queued host holds no permit another host could use.
The fold's wall clock in the profiled sample did not move (its slowest host is
three sequential yardstick asks, not a wide group). It did not cure
`chorus.bonsai.com`, which still throttled ten of its paths at four at a time:
that host limits by rate, not by concurrency.

**A store too small to sample folds when a made-up path serves it too.** The
fold's yardstick needs `minSample` events, and production's largest stuck
groups were hosts serving one tiny store at every path: `relay.bitmacro.io` 18
events, `relay.nyanko.win` and `jaunters.basspistol.org` 2, the same ids at each
path, walked twelve thin attempts deep and left undecided every pass. A thin
window the walk drained (`Window.drained`: an EOSE with nothing below what was
served, never a CLOSED, a full target or a stall) is the whole store rather than
a sample of it. The fold then asks a path on the same host and port that no list
names (`controlPathOf`, sixteen random hex characters), and only if that serves
the same complete, non-empty store, id for id, does it fold every member serving
it too onto the preferred of them (`publishWholeStore`). Identical stores alone
are not enough: a host provisioning one relay per path can hold the owner's
profile in each, and it answers a path nobody provisioned with nothing. A member
with a store of its own, jaunters' `/inbox`, stays undecided. It adds a rule and
changes none, so `FOLD_EPOCH` stands. In the profiled sample it folded 81 urls on
4 hosts, each re-checked live against two paths of our own making, and declined
2 whose made-up path answered 403 and 404.

**A host's paths are compared through one index over the cluster heads.** `learn`
held each url that missed the leader up against every head found so far, and the
pass then held every cleared url against every other to state its best shared
count: two pairwise sweeps, quadratic in the paths on a host. Now each window is a
`Fingerprint` (the ids as sorted 256-bit words, any id that is not 64 lowercase
hex kept as written, so a count is exact), the heads go into a `FingerprintIndex`
keyed by id, and one lookup per id of a new url counts what it shares with every
head at once. The first head it matches, and every count the evidence names, come
out of that one pass, so `learn` returns them (`Learned.shared`) and the fold pass
no longer recounts. The rules are untouched and `FOLD_EPOCH` stands:
`FoldComparisonTest` keeps the pairwise algorithm as a reference and checks that
folds, clearances, twins and evidence match it on 400 generated groups. On 1,000
distinct paths of 500 ids, the reference took about 27 s on the build machine and
the index about 150 ms.

**A window is held as its ids' full 256 bits, not as strings and not as prefixes.**
A fold window is up to 500 ids, each a 64-character `String` in a `HashSet`, and
every member's window was held until its group decided. Each member's walk now
hands back a `Fingerprint` as it lands, so the strings go with the walk and a
group holds 32 bytes per id. A 64-bit prefix would have been a quarter of that,
but a collision adds a shared id the windows do not have, and a fold sits on a
ratio threshold that one id can cross; the full words make every count exact, so
no decision can move and there is no collision argument to make. The yardstick's
second walk and `reproducible` use the same type.

**The comparison index keys on the whole id, under a seed.** `FingerprintIndex`
chained on an id's first 64-bit word, and `AliasProbe` takes the ids a relay
serves as given, so a relay serving ids that share 16 hex digits put every head's
ids in one chain and each lookup walked all of them: quadratic in the host's id
count, inside `learn`, which never suspends, so no deadline could cut it and every
pass waited behind it. A slot now holds exactly one id, found by a seeded mix of
all four words and confirmed against the chain's first entry, so a chain is the
windows carrying that id and the counts stay exact. The seed is drawn per index,
so ids chosen to collide in one pass's table do not collide in the next.
`FingerprintIndexCollisionTest` times 200 paths of colliding ids against random ones.

**A fold pass applies its groups' deltas once.** `AliasFolding.measure` added
each group's `Learned` to the view in turn, and every `RelayAliases.plus` copies
`folded`, `distinct` and `canonicals`, so a pass cost groups times the whole
recorded world in copies. `plus(Collection<Learned>)` now merges the deltas and
builds the view once, with the rules one delta at a time keeps: a later fold of
a url replaces an earlier one, every fold's target is a canonical, and a fold
outranks a clearance whichever delta carried which. `RelayAliasesMergeTest`
checks the two orders agree on random deltas.

**Inside a sweep the fold's fallback reads by `#d`.** `readWorld` falls back to
the candidates and their mates when `loadAll` fails, but inside a sweep both go
through the sweep's walk, so the fallback walked the whole corpus again and one
page past the read deadline failed the fold where the narrower read would have
answered. The fallback now calls `RelayVerdictRecord.loadFromStore`, the `#d`
read `load` makes outside a sweep. The same failure took the fold's writes down
too, since every edit's `currentRecord` read off the walk, so an edit now reads
its record by `#d` when the walk fails, and a sweep tries its walk twice at most
before every read goes to the store as outside a sweep. `StandingReadTest` runs
the fold inside a sweep whose walk the store refuses.

**A refusal that will pass is not an answer the shared-name fold may rest on.** The
rule already set auth refusals aside, but `rate-limited:` or `error:` on every path
still counted as "every url answered and none served", and signed `same-as` across
what may be distinct relays. `Attempt.putOff` leaves such a url unmeasured, and
`FOLD_EPOCH` went to 4 so folds signed under the old rule stop being read.

**One ladder for the three passes (`ShapeLadder`).** The yardstick search, the
fitness dial and the stability gate each walked the shapes in a loop of their own.
The gate's had two shapes and stopped at an auth refusal, so a relay that fitness
graded `prime` through kinds 0, 10002 or 39000 was never asked whether it repeats
itself there. The stopping rule is now written once, in `climb`; a pass says what
counts as served, which for the gate is a pair it can judge. `CONSISTENCY_EPOCH`
stands: a pair is judged as before, so every signed verdict still means what it said,
and a url that had none is measured by the next sweep.

**How little the fold gets wrong.** Fingerprinted end to end over 513 hosts that wore more than one url, 6,730 urls: 4,551
folds, containment median 1.000, tenth percentile 0.987, first 0.855, minimum 0.500. Paths that look like real endpoints
(`/relay`, `/outbox`, `/inbox`, `/v1`) folded at 0.997 or above, while `haven.girino.org/inbox` scored 0.003 and all 20 paths
of `nostr.ac` were kept. Between 20 and 40 urls sat between 0.5 and 0.8, multiplexers and sharded backends, so the bar at half
is load-bearing. `GROUP BY hostname` over the same file promised 6.6x fewer dials; the fold delivered 4.0x, because some
hosts never answer and some paths are different relays.

**Near-misses for a further rung, so they are not hunted again.** What about 260 urls said when they refused one bare ask:
`can't handle empty filters` is the big one, and kind 1 already answers it. `top.testrelay.top` refuses a bare filter by an
EOSE with no events, so an "empty relay" bucket hides relays the next rung reads. `nwclay.paywithflash.com` names the
wallet kinds it wants and, asked with them, demands authors or `#p`: it has no unscoped window at all. Pocket's
anti-scraper refuses a limit above 100, which the fallback page already recovers.

**Whom the shared-name fold fires on.** It was built for `nwc.primal.net`, 100 urls of which none serves anything: of a
wallet relay's four kinds only 13194 is storable, so there was no stream behind them to lose. Among 45 multi-url hosts it
fired on three, and one, `filter.nostr.wine`, is a per-user endpoint where the claim is wrong. A wrong fold there costs
nothing while the relay serves us nothing, and the record says it rests on the name and on no measurement. Size the rule
only with an authenticated sweep: `support.flotilla.social` reads as empty to an anonymous one and folds by measurement
to ours.

**The shared-id minimum has never fired on a real host.** Every path measured on a group host served either the identical
list or nothing. It guards against a multi-tenant host and stays because folding one away is the fold's worst failure.

**A census run warm measures our own rate limit.** Probing the same hosts all session turned a relay that had served 500
events silent, and another from 21 s and nothing to 1.1 s and a window. Re-run cold before believing a silent column.
