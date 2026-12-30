# Relay MCP decisions

The history behind `relay/.../mcp/` (RelayMcp, McpProtocol, CallSlots,
TrustGap, McpEras, McpRoutes, ExportRoute, ExportLink, EventsSearch,
EventsCount, EventsTools, AnswerFit, ToolOutputs, EventsGet, PeopleFind,
AgentQuery, Prefixes, TimeBounds, SearchBox, SessionReads, EventRows,
EventFields, AuthorNames, Excerpts, EventGroupings, ToolArgs) and `RELAY_READ_ONLY`
(`server/ReadOnlyPolicy.kt`, `config/ReadOnlySettings.kt`), moved out of the
source so the code reads on its own. One paragraph per decision; `git log -L`
on the function finds the commit.

**Renamed the Relay MCP (2026-12-04).** The server was the Events MCP until
then; the operator renamed it the Relay MCP, as brainstorm-k8s and the
Brainstorm MCP already called it. `EventsMcp` became `RelayMcp`, `EventsMcpTest`
`RelayMcpTest`, `serverInfo.name` `brainstorm-events` `brainstorm-relay`, and its
title `Brainstorm Relay (read-only search)`. The tools keep their names
(`events_search`, `events_count`, built in `EventsSearch` and `EventsCount`), and so do the `MCP_*`
settings. The paragraphs below were written before the rename and keep the names
they used.

**The export's route is `GET /mcp/search` (2026-12-04).** It was `/mcp/export`,
named for what an agent does with it; every other name says what a thing is
(`events_search`, `/mcp/<npub>`, `/mcp/server-card`), and this route is
`events_search` itself as a URL: the same parameters, every event. The
operator renamed it before anything was merged or deployed, so nothing keeps the
old path. "Export" stays the feature's name inside: the answer's `export` object
(its `url` now `/mcp/search?…`), `MCP_EXPORT_CONCURRENCY`, `ExportPages`. A
path that is no npub can't collide with `/mcp/<npub>`.

**The MCP lives in the relay, not beside it.** Brainstorm splits its agent
surface by workload: trust, people and accounts are the Brainstorm MCP on the
server cluster (sign-in required), and events are this one, on the cluster that
holds them. An MCP that dialled the relay over a websocket would be one more
process, one more network hop and one more place for the read rules to drift;
in the relay, a tool call is a session of the relay itself. The two point at
each other in their `instructions` (`MCP_BRAINSTORM_URL`), so an agent asked a
trust question here is sent to the right door.

**Every read goes through the relay's own session.** A call opens a session
(`relay.serve`) and sends the frame a socket client would, so `LimitsPolicy`'s
clamp, the read lens, the replay gate, the per-connection search gate and the
partial notice apply exactly as they do on the websocket. Calling the store
directly would have been less code and a second, silently diverging copy of
every one of those rules. Quartz's `HttpRelayHandler` was the other way in, but
it cuts an answer past 8,192 queued frames and an export may be 20,000 events;
`SessionReads` keeps its own buffer, sized to what the read can produce (every
filter's page plus the expansion's most), which is the same bound the
websocket's outbound queue already accepts per connection.

**Run it on a read-only instance.** An agent's export streams for minutes and a
grouping walks a window of the corpus; neither should share a process with the
relay that ingests the mirror. `RELAY_READ_ONLY` is that second instance: the
store opens read-only as the sync's and the monitor's do, a policy refuses every
`EVENT` before any other policy reads it, and every default that writes or
deploys (`AUTO_DEPLOY`, `TRUST_RECONCILE_ON_START`, the stats rollup, the
expiration sweeper, which deletes) is off. Asked for explicitly, each of those
stops the boot instead of being ignored, because a configured component must
never be silently inert. A live subscription there hears nothing new, since no
event is ever published to it; the MCP closes every read at EOSE, so it does
not care.

**Whose trust ranks a read.** The query's own `observer:` wins, then
`include:spam` with no observer, honoured as the unranked census it asks for,
then the npub in the URL; with none of them the read is refused, naming the
three ways to name one. The URL carries the npub because the Brainstorm MCP's
instructions send a signed-in person to `/mcp/<their npub>`, and an agent cannot
be trusted to remember to add `observer:` to every query. The store reads
`observer:` as hex only (`ReadShape`), so an npub is converted before the frame
is built, and the observer is put first in the NIP-50 string so an unclosed
quote in the words cannot swallow it.

**No default observer: the relay stays House-unaware.** The branch first had
`MCP_DEFAULT_OBSERVER`, which ranked a read naming nobody through Brainstorm's
House; the operator removed it on 2026-12-03, before it shipped. The relay holds
no House key and calls no one's view the default, as the ORE route already takes
the House from the proxy per request. The Brainstorm MCP hands out
`…/mcp/<House npub>` beside the person's own URL, so an agent that wants
Brainstorm's view asks for it by URL, and Brainstorm should publish that URL for
agents that come without the Brainstorm MCP. A search or count naming nobody is
a tool error, and an export link naming nobody a `400`, that says there is no
default and names the three ways in; `MCP_BRAINSTORM_URL` stays only as the
companion it points to. A bare `/mcp` call is still keyed by its address alone,
and an export link carries an `observer` only from an npub URL, so no allowance
changed.

**An empty answer through an unrankable observer says why.** The Brainstorm MCP sends every signed-in person to
`/mcp/<their npub>`, and anyone can sign in with any key, so many such URLs name someone this relay cannot rank
through: no kind 10040 here, a 10040 naming no `30382:rank` service, or a service whose cards are not mirrored yet.
Every ranked read through them is empty, and the first end-to-end run (2026-12-03) found the answer said only
`"returned":0,"complete":true`, which an agent reads as "there is nothing". The websocket says so at sign-in
(`TrustNotice`, from the store's `lensOf`); the MCP has no sign-in, so it asks the same question of the store, only
behind an empty search or a zero count (a few small reads, 5 s at most, a failure saying nothing), and adds a note
naming the missing link and the ways out: another `observer:`, or `include:spam`. Falling back to another observer
silently was rejected: the URL promises a ranking through that npub.

**The search box's language, ported, with a parity fixture.** Agents should
type what people type in the box, so the query compiles with `query.js`'s own
rules. There is no Kotlin parser of it, so `SearchBox` is a port; the risk of a
port is drift, so `queryparity.test.mjs` writes a fixture of 54 queries and the
filters `query.js` builds for them (with `TZ=UTC`, since the page reads days in
the reader's zone and the MCP in UTC), the node suite checks `query.js` still
answers it, and `SearchBoxParityTest` checks the port does. JavaScript's `\s`,
`$` and `trim` are not the JVM's, which is why the port spells its own
whitespace class and uses `\z`. `kind:N` is the MCP's own addition, lifted
before the box's grammar sees it, and only outside quotes (as an npub
`observer:` is converted only there), since the store reads a quoted span as a
phrase and the query would otherwise lose words and gain a kind it never
asked; the ranking tokens need nothing, since the box already leaves them in the
NIP-50 text.

**Limits are the relay's.** A call's `limit` follows `DEFAULT_LIMIT` and
`MAX_LIMIT`, with no MCP-specific ceiling, so the chart sizes an export by the
instance's `MAX_LIMIT` alone. The engine clamps silently, so the MCP compares
first and says so in the answer; an agent that asked for 30,000 and got 20,000
must not conclude there were only 20,000.

**Answers fit a context window; the rest is an export link.** Inline answers are
held to about 60 KB of text, sized by prefix sums over the rows' lengths (each row adds its length and a comma). Past
that the answer is the rows that fit, a summary (kinds, top authors, span) and
a link that streams the whole search as NDJSON. The link is stateless, the
query and the resolved observer in its URL, so any instance behind the load
balancer can serve it and nothing has to be stored or expired; the price is that
it runs the search again, and the answer says a newer event may appear. A
`resource_link` content item carries it for clients from `2025-06-18`; the plain
URL is in the text for every client. The rows are built as events arrive, only
while their text fits the budget, measured without author names: a name only
lengthens a row, so those are every row that can be shown, and the final fit
cuts them. Charging each row the longest name it might get (260 characters)
showed 70 of 100 one-author notes, unnamed, in a 42 KB answer that fits whole
in 59.5 KB.

**An export cut short says so on its last line.** The first version closed the
connection without the chunked terminator, since NDJSON has no trailer; but a
transfer error reads, to most clients and to an agent's tool, as a network
fault to retry, and gzip made it worse (a cut deflate stream is just "corrupt").
The contract now ends such an export with `{"truncated":true,"reason":…,
"returned":n}` and a clean end: no `id`, so no NDJSON reader takes it for an
event, and a complete export never has one, so its absence means whole. A
refusal before the first line is still an HTTP status. A reader that stops
reading holds its slot for 60 to 75 s, until the server closes a connection that
reads nothing (`HttpPatience.reading`); `McpOnRelayPortTest` pins that the slot is
freed. Ktor's response write timeout (10 s) did it sooner, and also cut an export
read at 40 KB/s.

**What is honest about deep ranked results.** A termless read streams from the
store in granules of about 2,000 rows; a ranked one (`search` words, or a
recognised `sort:`) is one Vespa request of `hits = limit`, materialised whole,
and the `search` profile's second phase reranks only its top 1,000 per content
node (`rerank-count: 1000`). Measured on a real Vespa (below), reranking a
20,000-hit page to its full depth moved 7,027 of its positions, the first at 987,
and cost nothing measurable: 15.6 s against 16.0 s median and the same ~15 s of
proton CPU per query for long-form, 1.1 s and ~1 s for notes, because returning a
hit already pays its match-features and summary. So the order can be made
precise, but only by the store: the relay sends a REQ, and only `EventQuery`
carries `ranking.rerankCount`. The change, proposed to vespa-eventstore against
`fe5a581` (EventYql sends `rerankCount = limit` for a two-phase profile past its window;
tests pin the profiles and the window to `event.sd`), is small. Until
the pin carries it, an answer whose ranked `limit` passes 1,000 states
`precise_rank_depth: 1000` and a note saying past it the order is coarser, rather
than presenting result 15,000 as ranked like result 15. A search also returns
the records its hits point at (a list's members, a label's subjects;
`SEARCH_EXPAND_*`), so `returned` can exceed `limit`, and the answer says that
too. So can a union: a `#hashtag` asks `#t` at `limit` and `#l`, `#I` and `#i` at
a quarter of it (at least 4), each with its own limit, and the first version
blamed that growth on the expansion and judged "there may be more" on the union
against `limit` alone. The answer now counts the events each filter matches by
its fields, says the query asks its filters together when they are several,
blames the expansion only for events no filter matches, and names each filter
that sent as many as its own limit.

**`sort:recent` is chronological, not ranked.** The store counts every
recognised `sort:` as a ranked read, `recent` included, but `recent` is its
gated-recall profile, whose score is `created_at`, re-sorted into NIP-01 order:
no rerank window, no first-phase approximation. Keyed on the store's flag,
`bitcoin sort:recent include:spam` at limit 2,000 took a deep slot, said
`precise_rank_depth` and "ranked by relevance", and a termless
`include:spam sort:recent` export was one 64 MB read instead of pages. The MCP
now reads the effective sort as the page does (`effectiveSort`: the last `sort:`
outside quotes, ported and held to the parity fixture): relevance is text or a
`sort:` other than `recent`, and an export pages whenever its order is
chronological and it has no words (whose reference expansion every page would
add again).

**A deep ranked read takes one of a few slots of its own.** On the real Vespa a
20,000-hit ranked page of long-form articles took 16-18 s and ~15 s of content
node CPU, against 1-7 s for the same depth newest-first, which streams; and four
or eight of them at once OOM-killed proton in a 6 GB single-node Vespa (twice
each: the cgroup killed `vespa-proton-bin`, and the cluster went down for the
minutes its transaction log took to replay), where eight newest-first 20,000
reads of the same articles added about 260 MB to it. The bound that matters is
therefore the engine's, per kind of read: `MCP_DEEP_CONCURRENCY` (default 2, at
most `MCP_CONCURRENCY`) slots for ranked reads past the rerank window, calls and
exports together, refused past a 2 s wait with "busy … or ask for limit 1000 or
less". Shallow ranked reads and newest-first reads of any depth pass it. The
call deadline went from 30 s to 55 s in the same change: a ranked page arrives
whole, so a deadline under its engine time returns nothing at all while the
engine finishes the work anyway, and two deep reads at once took 23-31 s each;
55 s stays inside the 60 s request timeout MCP clients commonly use.

**A call's time is one budget.** The 55 s first bounded only the main read;
the reads after it had clocks of their own (author names 10 s, the trust-chain
check 5 s, a grouping 20 s run after its count), and the slot waits (2 s for a
server slot, 2 s more for a deep one) were before any of it, so a search could
take 69 s and a grouped count 77 s against the 60 s a client waits, and a read
that ran to its deadline still waited for names, so its partial answer reached
nobody. Now the 55 s start when the call arrives and every wait and read comes
out of them: each later read takes its own cap or what is left, whichever is
less, names are skipped once the read itself ran out, and a count and its
grouping run at once. In `EventsMcpTest`, at a 3 s budget: a read cut at its
deadline was answered after 13.0 s and now 3.0 s, an empty answer with a stalled
trust check 7.0 s and now 3.0 s, a 2 s count with a 2 s grouping 4.0 s and now
2.0 s, and a call that waited 1.3 s for a slot 4.3 s and now 3.0 s.

**A count is the NIP-45 count; a grouping is guarded hard.** The total goes
through `COUNT` on a session, so it is lensed like the search and counts each
filter whole (quartz never gives a COUNT the default page). Groupings go through
`StatsVespa`, the one module allowed to name the engine's `EventQuery`
(`ModuleBoundariesTest.ENGINE_ALLOWED`), whose scope grew authors and tags for
it; they are unlensed, which the answer says. `group(pubkey)` and
`group(tag_index)` over broad scopes are the shapes that OOMKilled the engine
twice (relay-maintenance.md). The first version assumed a kind filter bounds the
group set; for `tag_index` it does not: the index holds every `p:`, `e:`, `a:`
and `r:` reference beside the `t:` hashtags, so a hashtag grouping grouped them
all (on the local sample, 69,186 groups and 13.8 MB for one day of notes, of
which 13,238 were hashtags). Now every grouping needs a window of at most 90
days, at most 3 kinds, and kinds or an author, `#e`, `#a` or `#p` scope; author
and hashtag groupings need kinds and at most 31 days; an author grouping needs a
`#t`, `#p`, `#e` or `#a` scope, and a hashtag grouping an author, `#p`, `#e` or
`#a` scope or else one kind over at most 7 days. Those two ask the engine for
their 2,000 largest groups only (`max(2000) order(-count())`, and the hashtag
one `filter(regex("t:.*", tag_index))`, both checked on Vespa 8.763: 200 KB
for the day above; and on 8.733.3, production's pin, on 2026-12-03: the same
grouping over a day of notes gave 2,000 `t:` groups with the filter and 562
among 2,000 of every prefix without it), so the answer is bounded where it is built, before anything
parses it; the answer says when the cap was reached. A group limit outside
`each()` is refused on an author-sharded store, so there these two groupings
fail, saying so, rather than run unbounded. Words are refused rather than
silently dropped, since a grouping cannot apply them. Kind and day groupings
carry no limit (3 kinds, 90 days), so they work on any topology. Each grouping
answers within 20 s; the engine's own deadline is the store patch below.

**Hashtag groups are counted as spelled, and each node returns 10,000.**
`tag_index` keeps tag values cased, and grouping an array puts an event in one
group per element, so summing a hashtag's case variants (as the first version
did) counted an event tagged both `Bitcoin` and `bitcoin` twice. On the local
Vespa (8.763.13, two content nodes, the 240,000-event sample): 36 notes carry
both; the three spellings of bitcoin summed to 56,752 against 56,687 events
carrying any of them. Each spelling is now its own group, which is exactly what
a tag filter on that spelling matches; the answer says so, and that an event
repeating one hashtag counts once per repeat (18 of the 53,984 `t:bitcoin`
events do, so that group says 54,002). A count of distinct events per merged
spelling would take a grouping per group, and was not worth it. The cut is per
node too: `max(2000) order(-count())` keeps each node's largest groups, about
twice `max` by Vespa's default, so a group one node cut loses that node's count.
Against an exact answer (`precision(1000000)`) over the 90,000 notes, the default
miscounted 129 of the 2,000 hashtag groups from rank 237 (5 author groups from
rank 1,488), and `precision(2000)` 587 from rank 146, near the 100 shown; at
`precision(10000)` 2 were off, at ranks 1,998 and 1,999, and no author group,
for no time measurable on that sample (0.18-0.37 s either way). Both groupings
now ask `precision(10000)`; more nodes cut each node's share thinner, which the
margin is for.

**A slot is held for as long as the engine works.** The first version gave a
slot back when its caller stopped waiting: at the call's deadline the session was
closed, and at a grouping's 20 s `StatsVespa` stopped waiting; but the store
sends Vespa the query profile's timeout (999,999,999 ms) and Vespa does not stop
for a client that left, so the slots bounded answers, not engine work, and an
agent retrying a slow read stacked them. Measured on the local Vespa: a ranked
20,000-hit long-form read abandoned at 3 s went on burning 8.1 s of proton CPU,
a tag grouping abandoned at 300 ms the whole 2.3 s. Now a read the caller stopped
waiting for (the deadline, or the client gone) runs on in the background, its
frames dropped, and every slot its call held (the client's, the server's, the
deep or export pool's) waits until it ends, up to 300 s, when it is closed.
The agent is still answered at the deadline. The lasting fix is the engine's own
deadline (vespa-eventstore `EngineDeadline`, below), with which the background
wait is the engine's own few hundred milliseconds of overrun.

**Memory is bounded by bytes, not by counts.** Counts were the only bounds: a
call kept 500 events and their JSON for its rows and rendered the answer about
nine times to fit it, an export queued up to the sum of its filters' limits
(105,000 frames for a 20,000-limit hashtag query of 9 filters) because the
session's buffer takes frames without waiting (the "rendezvous" was only the
last hop), and the writer accepts 10 MB events. Now a call builds its rows as
events arrive and only while their text could still be shown (60 KB), sizes the
answer by prefix sums over row lengths, and stops a read past 64 MB of event
JSON, saying so; a newest-first export reads page by page, each filter on its
own `until` cursor merged as the REQ merges them, a page starting at 16 events
and growing while its events are small, so a slow reader holds a page (measured
in `McpOnRelayPortTest`: under 1,000 of 2,000 20 KB events read for a reader
that took three); a ranked export, whose order no cursor can resume, is one read
held to 64 MB. How a read ended is kept beside its frame buffer, not only in it:
a read that passed its 64 MB with the buffer full lost its end frame and was told
as "cut short", and an EOSE that found it full as "cut" though every event had
been queued. What remains unbounded is the store's own materialisation of a
ranked page, which it builds whole before the relay sees a frame.

**A busy second is read once.** A page is cursored by `until`, inclusive, so the
events of the second it stopped in come back on the next page, and were skipped by
id; a second holding more events than a page was paged by growing the page by
everything already taken there, each page re-reading the second from its top.
The branch meant to read such a second whole could never run (the page asked was
always larger than what it had taken). Measured in `EventsMcpTest`, 1,500 events
of one second exported at limit 1,500 cost 7 engine reads returning 3,420
documents, and the cost grows with the square of the second (about 211,000 for
20,000). Now a full page whose events all share one second reads that second
whole (`since = until`, at most `MAX_LIMIT`), once, and steps below it: 2 reads,
1,516 documents. No page asks past `MAX_LIMIT`, which the relay would cut
silently and the export would take for its end.

**Slots per client, and a pool for exports.** Every slot could be taken by one
anonymous client. `MCP_CLIENT_CONCURRENCY` (default 2) bounds what one address
holds, keyed by the socket's peer or, behind `MCP_TRUSTED_PROXY_HOPS` proxies,
the `X-Forwarded-For` entry that many from the right (what the outermost trusted
proxy saw; entries left of it are the client's own word). This goes against the
relay's own choice for NIP-FE (`HTTP_RELAY_PER_CLIENT` was removed because Tor,
the `.onion`, carrier NAT and proxies put many people behind one address); for an
MCP whose every call can cost seconds of engine time the operator decided the
other way. A client is (address, the npub of the `/mcp/<npub>` URL it calls),
because hosted AI apps (Claude.ai, ChatGPT) call MCP servers from a few shared
egress addresses, and keyed by address alone every one of their users would share
2 slots; an export link from an npub URL names that npub as its `observer`, so the
export draws on the same allowance. Bare-URL callers from one address share, and
are told to use their own URL. The npub is unproven, so a client can rotate npubs
for more slots; `MCP_CONCURRENCY` per replica and the deep and export pools still
bound what the engine sees, which is the bound that matters. Behind the F5 NGINX
ingress (`externalTrafficPolicy: Local`, so nginx sees the caller's own address)
the controller appends that address to `X-Forwarded-For`, so the right-most entry
is it and `MCP_TRUSTED_PROXY_HOPS=1` is right, as the connector's
`CONNECTOR_TRUST_PROXY=1` already assumes; a CDN or any L7 proxy put in front of
the ingress adds a hop and needs `2`. Exports have their own
pool (`MCP_EXPORT_CONCURRENCY`, default 2) inside `MCP_CONCURRENCY`, and an
export whose reader takes less than 256 KB over 30 s of waiting on its socket is
ended with the truncation line, which frees the slot a trickling reader would
otherwise hold for the whole 300 s; a reader that stops entirely is dropped by
Ktor's 10 s write timeout.

**Concurrency is one semaphore for calls and exports**, with the client's, the
deep reads' and the exports' own around and inside it. As for ORE, a burst
waits up to 2 s for a slot and is then refused: a call as a tool error the
agent can read ("busy, retry in 5 s"), an export as a `503` with `Retry-After`.
JSON-RPC errors are kept for protocol faults, so an agent never has to parse a
transport error to learn it should slow down. `initialize`, `ping`,
`server/discover`, `tools/list` and `subscriptions/listen` take no slot, since
they read nothing.

**Arguments are what they say.** `kinds` is at most 20 integers from 0 to
65,535 (the schema says so and the call checks it, `kind:` tokens counted with
them), since `[1.0]` became a link of `kinds=1.0` that the export refused,
`4294967297` read as kind 1 and 11,000 kinds rode every one of a query's 9
filters. The export link is built from the kinds as parsed. A link over 3,500
characters is not offered (Netty's request line is 4,096 bytes, so 600 encoded
CJK characters made a link that answered 400); the answer says the query is too
long to link and how to narrow it, on every answer cut without a link (it was
keyed on rows left unbuilt, so an answer whose rows were all built and still did
not fit lost both). The cut answer is sized saying the widest `shown` it can,
since sizing it with `"shown":0` let a three-digit count overrun the budget. `since:`/`until:` years before 100 are not
days, as query.js reads them (its `Date` maps them to 19xx and the round trip
refuses them); the parity fixture holds the case.

**Nothing an agent searched is logged.** As on the ORE route, a failure is
logged by class name only (a tool that throws what it did not expect is answered
as a tool error, not an HTTP 500, and logged so), and a grouping's scope logs counts of authors and
tag values, never the values, since they come from the query; the MCP's
`StatsVespa` logs a store failure by its class alone, since the store's message
can echo the query. The pulse page's slow-read ring quotes slow queries, so
`PULSE_SLOW_READ_MS` stops the boot where `MCP_ENABLED` is on. The export URL
carries the query, so an ingress access log on `/mcp*` records what agents
searched: the chart turns that log off for those paths.

**The engine's own deadline, in two steps.** The relay builds against the
pinned vespa-eventstore, which has no way to give a read a Vespa `timeout`.
`eventstore-timeout.patch` (against `fe5a581`, with or after
`eventstore-rerank.patch`) adds `EngineDeadline`, a coroutine context element
the engine sends as each request's `timeout` (`ReadDeadline` in the store's
package, `EngineReads.group(timeout =)` for groupings). Measured on the local
Vespa: the ranked read above stopped at a 3 s deadline with 2.9 s of proton CPU
and 0.3 s after, against 16.1 s unbounded and 11.1 s when only the caller gave
up; the tag grouping stopped within about a second of a 300 ms deadline (proton
checks it coarsely while grouping), against running to the end. The relay half
is `vespa-relay-timeout.patch`: the MCP's sessions read under their deadline
(55 s a call, what is left of 300 s an export) and its groupings under 20 s. The
sequence: merge the store patch upstream, pin that commit here
(`docs/upgrading.md`'s bump, the store's integration gate first), apply the relay
patch, and lower `RelayMcp.LINGER_MAX` to the deadline plus a margin, since a
read can then only outlive its caller by the engine's overrun.

**Proved on a real Vespa, not only on fakes.** Before the chart ran it, the MCP
was run against Vespa 8.763.13 (one node, 6 GB) holding 240,000 events read off
`wss://search.brainstorm.world` through the House observer's lens (90,000 notes,
30,000 reactions, 10,000 comments, 5,000 labels and listings, 3,000 39999s,
55,000 long-form articles, 14,000 profiles) with the House's own 10040 and its
rank service's 15,400 kind-30382 cards for every author sampled, published
through a writing relay so they landed as production's did; a second,
`RELAY_READ_ONLY` relay served the MCP as the chart runs it, and `McpLiveProbe`
holds what that run checked. Besides the deep reads above it found nothing wrong
in what an agent is told: every search shape, observer as hex, npub and URL,
`include:spam`, the export identical line for line to the websocket's REQ (plain
and gzipped), every grouping and every guard. Its heap, under the worst mix
the slots then admitted (two deep ranked 20,000-article searches with six
20,000-article exports read slowly, then one deep and seven newest-first
searches): 1.47 GB at most after a young collection at `-Xmx2g`, 1.39 GB at
`-Xmx1536m`, and an `OutOfMemoryError` at `-Xmx1g`. After the byte budgets,
paged exports and the export pool, the worst mix is two deep ranked article
searches (each now stopping at 64 MB, about 10,500 articles), two slow
newest-first 20,000-article exports and four newest-first searches, then eight
searches over 1-2 MB synthetic notes: every call answered at `-Xmx2g`, `1536m`,
`1g` and `768m`; at most about 1.0 GB after a young collection or marking, no
full collection at `1536m` and above, one at `1g` (to 634 MB) and two at `768m`
(to 272 and 428 MB); resident set 2.2 GB at `2g`, 1.8 GB at `1536m`, 1.27 GB at
`1g`. Notes of 5 and 9.5 MB were refused by the 6 GB Vespa itself (its container
restarted, and the writing relay saw a broken pipe), so the store's practical
ceiling is below the writer's 10 MB `MAX_CONTENT_LENGTH`. The writing relay's
small searches went from 154 ms to 250 ms median while that mix ran: the
processes are apart, the engine is not.

**Two eras on one URL.** MCP `2026-07-28` removed the session and the
`initialize` handshake: each request names its version and the client's
capabilities in `_meta`
([versioning](https://modelcontextprotocol.io/specification/2026-07-28/basic/versioning.md)).
The server is dual-era, as that page allows, on the same URLs: a request whose
`MCP-Protocol-Version` header names `2026-07-28` is served statelessly as that
version, and any other (a 2025 header, or none, read as `2025-03-26`) exactly as
before, `initialize` and `ping` included. The header decides, not the body,
because a 2025 client repeats its negotiated version there from `2025-06-18` and
sends no `_meta`; the body must agree with it. `initialize` always negotiates a
2025 version, `2025-11-25` for one it does not know, since a modern client never
sends it and naming `2026-07-28` there would invite a session that version does
not have. What the modern era asks of a request is checked before anything runs,
with the codes and statuses of the
[transport](https://modelcontextprotocol.io/specification/2026-07-28/basic/transports/streamable-http.md#server-validation):
a missing or different `MCP-Protocol-Version`, `Mcp-Method` or `Mcp-Name` (decoded
from its `=?base64?…?=` form first) is a `400` with `HeaderMismatch` (`-32020`), a
missing `_meta` version or client capabilities a `400` with `-32602`, and a
method the era lacks (`ping`, `initialize`) a `404` with `-32601`. In either era a
call to a tool this server does not have is the protocol error the tools page
names, `-32602`, not a tool result: a client that knew the list never sends one.
An `id` is a string or a number; any other is refused with a null one, since the
reply repeats it and an array nested a few thousand deep parsed but overflowed
the stack when printed. A 2025 request
is not asked for headers its version never defined, but one it sends must match
too, since a proxy may route on it. A version the server does not speak is a
`400` with `UnsupportedProtocolVersion` (`-32022`) listing every version it does,
in either era, where a 2025 one used to get `-32600` with no request id: a
dual-era client reads `-32022` as a modern server and retries with a version
from the list ([backward compatibility](https://modelcontextprotocol.io/specification/2026-07-28/basic/transports/streamable-http.md#backward-compatibility)).
Every modern result carries `resultType: "complete"` and the server's name in
`_meta`'s `io.modelcontextprotocol/serverInfo`; a 2025 result carries neither,
as before.

**The instructions ride `server/discover`.** With no `initialize`, the
`2026-07-28` [DiscoverResult](https://modelcontextprotocol.io/specification/2026-07-28/server/discover.md)
is the one place the schema gives a server's instructions, and the lens rule
(an `observer:`, `include:spam` or the URL's npub, and no default) is what an
agent most needs from them. Discovery is optional for a client, but the
TypeScript SDK's 2026 client (`@modelcontextprotocol/client` 2.4.0) calls it at
connect whenever it negotiates a modern version, and keeps its instructions as
`initialize`'s were. A client that skips it still reads the rule in each tool's
description, and a read naming no lens is refused naming the three ways in, so
nothing depends on the instructions alone. `server/discover` lists all four
versions, and it and `tools/list` carry the required cache hints, an hour and
`public`: the tools and the instructions change only with a deploy and say the
same to every caller, whatever npub the URL names.

**Nothing to subscribe to.** `subscriptions/listen` replaced the GET stream, and
the base protocol's patterns are not optional, so a request for it is answered
rather than refused: the stream acknowledges an empty set of notifications (the
[acknowledgment](https://modelcontextprotocol.io/specification/2026-07-28/basic/patterns/subscriptions.md#acknowledgment)
omits every type a server does not support) and ends at once with the graceful
result, so the client knows it closed on purpose and no connection is held open
for notifications that never come. It is the only answer sent as SSE. The
capabilities say `listChanged: false`, so an SDK client never opens one on its
own.

**Answers are data too.** Both tools declare an `outputSchema` and return the
answer object they always built as `structuredContent`, with the same object
serialized as the text item, which the
[tools page](https://modelcontextprotocol.io/specification/2026-07-28/server/tools.md#structured-content)
asks for so a client reading only text loses nothing. Both arrived in
`2025-06-18`; the `2025-03-26` schema has neither, so a client sending no version
header gets neither. The schemas use only `type`, `properties`, `required`,
`items` and `additionalProperties`, read alike as draft-07 and 2020-12, since a
`2025-06-18` client names no dialect. A host may hand the model both copies (an
OpenAI app sees `structuredContent` and the text), so the 60 KB answer budget is
now the two together: each copy of a search answer sent to a client that takes
`structuredContent` is held to 30 KB, and a `2025-03-26` client still gets 60 KB
of text. Shortening the text to a summary instead would have cost the rows to
every client that reads only text, which is most of them. Two answers that were a
bare sentence (kinds that share no kind with the query's `kind:`) are now the same
JSON object with that sentence as a note, because an SDK client refuses a
successful result without `structuredContent` from a tool that declares a schema;
a tool error stays text alone, which the same clients accept.

**Checked with the official clients.** On 2026-12-04, against a relay run
locally over Vespa 8.763.13 with 121 notes: `@modelcontextprotocol/client`
2.4.0, the TypeScript SDK's 2026 line, in its `auto` and `{ pin: "2026-07-28" }`
negotiation modes, connected with `server/discover` alone and no `initialize`,
took the instructions and the server's name from it, sent `Mcp-Method`,
`Mcp-Name` and the version header on every call, validated both tools' answers
against their `outputSchema` (a whole answer, a cut one with its link at 28 KB, a
grouped count, the answer that asks nothing) and saw `subscriptions/listen` close
`graceful`. The same client in its default `legacy` mode, and
`@modelcontextprotocol/sdk` 1.32.2, negotiated `2025-11-25` through `initialize`
and validated the same answers; `ping` still answered.

**`server.json` says what the server is, once.** The MCP Registry entry
(`world.brainstorm/relay`, validated against the registry's 2025-12-11 schema,
vendored for `McpMetadataTest`) sits at the repository root, and the build copies
it into the relay's jar (`mcp/server.json`; the image builds from `COPY . .` and
`.dockerignore` leaves it in, which the test checks). `serverInfo` and the server
card read their title, description, version, website and icons from it, so the
three cannot drift. `serverInfo.version` is the entry's `version` (`1.0.0`) where
it was the build's (`0.1.0`), so `server/discover` and the card name the same
version, which the card's
[consistency rule](https://github.com/modelcontextprotocol/experimental-ext-server-card/blob/main/docs/discovery.md)
asks for; NIP-11 still reports the build. `serverInfo.name` stays the short
`brainstorm-relay`. The description, website and icons ride only versions whose
`Implementation` has them: `2025-11-25` (`initialize`) and `2026-07-28` (every
result's `_meta`, `server/discover`); `2025-06-18` and `2025-03-26` get what they
got.

**The server card at `/mcp/server-card`.** The server-card extension (SEP-2127)
reserves `<endpoint>/server-card` beside a streamable-HTTP endpoint, so
`https://search.brainstorm.world/mcp/server-card` is the card, and the ingress
that routes `/mcp/` to the MCP Deployment already reaches it. It holds the
registry entry's identity and this deployment's remotes, the entry's two URLs
moved under `MCP_PUBLIC_URL` (staging's card names staging), each with every
version spoken; no tools, which a card never lists. It is built once and served
from memory as `application/mcp-server-card+json`, with `Cache-Control: public,
max-age=3600` and an `ETag` that `If-None-Match` answers `304`. A constant segment
outranks `{npub}` in Ktor's routing, and no npub holds a `-`, so the card cannot be
read as an npub URL; any method but GET and OPTIONS is a `405` there, and nothing
else under `/mcp` changed. The extension's CORS is a MUST: a request with no
`Origin` gets all four headers from the route, and one with an `Origin` gets
`Allow-Origin: *` and the exposed headers from the site's CORS (`ETag` and
`If-None-Match` added there, with `Mcp-Method` and `Mcp-Name`, which a browser
client of `2026-07-28` sends), since the header twice is refused by browsers. A
plain OPTIONS is a `204`; a browser's preflight is answered by the site's CORS
first, with its own `200`. The card takes no MCP slot, being a static document; the
relay keeps no per-address limit on its GETs (the pages, `/stats.json`), so like
them it is bounded by the ingress alone.

**The Brainstorm MCP moved to `https://brainstorm.world/mcp` (2026-12-04).** It
was planned at `https://mcp.brainstorm.world`, which never served; the default
`MCP_BRAINSTORM_URL`, and so the instructions and the no-lens refusal, now name
the new URL.

**Reading an event is its own tool, and takes no lens (2026-12-24).** A search row is
an excerpt, and there was no way on from it: a bare `nevent` or hex id sent as a
query found 0 results, and the full event came only by searching again with
`format: "full"`. The websocket answers an id lookup in about 65 ms, for 1 or 10
ids, so `events_get` is that REQ. It reads with `include:spam` because the store
drops an author the lens does not rank and the agent asked for this very event; the
description says that nobody's trust vouches for the text. Replies are a choice among
strangers, so they do need a lens, and naming none is refused before any read. Twenty
ids is what fits the relay's 20 filters with an address each. Texts share the
answer's budget evenly and are cut with a `next_offset`, never dropped; `format: full`
gives a signed event whole or not at all, since a cut one would not verify.

**A name is resolved by the store's profile search, not by a REQ (2026-12-24).**
`from:jack` was ignored by the store, so an agent got everyone's newest events as if
they were Jack's. `people_find` calls `scoredProfileSearch`, which the Open Ranking
route serves, since a `kinds: [0]` REQ also returns profiles its hits point at and
expands the words. Scores are left out of the answer: they are in the tens of
billions, compare only within one page, and the order already says it.

**A prefix that cannot be read is refused (2026-12-24).** NIP-50 has a relay ignore the
extensions it does not know, which is right for a client and wrong for an agent: it
reads the answer as if `kind:1,30023` or `sort:newest` had been applied. The forms
agents write for something this language has are tool errors saying how to write it, or
to quote it. An unknown one (`flavor:sweet`) is still searched without, and named in
the notes, because words with a colon in them are ordinary text. `SearchBox` stays as
the page has it, held to the fixture; all this is in `Prefixes` and `TimeBounds`.

**A slow search says what is faster, and is never swapped for it (2026-12-24).** On
search.brainstorm.world `nostr` over kind 1 took 12 to 13.3 s by relevance, 2.3 s over
90 days and 343 ms with `sort:recent`; `bitcoin` 3.1 to 3.5 s against 217 ms. But the
fast page shared none of its events with the ranked one (2 for the 90 days), so it is
another question's answer. Every answer has `took_ms`, and a search by words whose
read passes 3 s names the faster ways and what each changes. The default limit was
left as it was, by the owner's choice.

**Excerpts are cut around the words (2026-12-24).** They were the first 280 characters,
and in 80 live rows 69 were cut and 42 showed none of the query's words in title or
excerpt, so an agent could not see why a row matched. They are as long as before, from
the stretch that has the most of the words.

**The engine's deadline is in (2026-12-24).** The pinned store has `ReadDeadline` (the
`EngineDeadline` above), so its second step is done, though not by the patch named
there: a relay session runs its reads in the server's own scope, where a caller's
coroutine context never arrives, so the limit rides the connection's policies
(`ReadTimeLimit`, as `PartialNotice` does) and `ObserverBackend` puts it on the read.
It is what is left of the call plus 2 s, so that the caller's own wait ends first and
names the reason. `LINGER_MAX` is the export's deadline plus 5 s, and a call waits only
for its own limit plus 5 s. It bounds one engine request, not a whole read: a page read
in several gets it afresh for each, and the linger bounds the sum.

**The deep-ranking note is gone (2026-12-24).** The pinned store reranks a page to its
`limit`, so `precise_rank_depth` and its note, meant to last until then, were no
longer true. `MCP_DEEP_CONCURRENCY` stays: what a deep page costs has not changed.

**An audit of the above (2026-12-24).** `#bitcoin -#nostr` asked for both hashtags: the
page's parser lifted a hashtag wherever one stood. Both now leave an excluded one in the
words, whose exclusion the store runs (web-shared-sync.md); an excluded prefix is refused. `note10` was refused as a pointer,
whose pattern now wants the length of a key. An npub alone is refused like an event's
pointer, since `nostr:npub1…` was dropped by the store and the search answered with
everything. Bounds that cross are refused instead of answering an unexplained nothing.
Ranking tokens are read in any case. A profile carrying a `d` tag was reported missing.

**Author names are kept for ten minutes (2026-12-24).** Every answer read its authors'
kind 0s after its events: 50 to 150 ms on search.brainstorm.world for 31 to 118
authors, on searches of 400 to 600 ms, and an agent asks about the same people again.
A changed or deleted name can show for that long; a read cut short keeps nothing about
who it did not find.

**A read of part of the index is its own end, `ReadEnd.Partial`.** The websocket tells
a reader by NOTICE and then EOSE, and the MCP passed that on as a note beside
`complete: true`; an export, which has no notes, dropped it and ended as a whole one.
As an end of its own, every "was this whole" test is right without asking: `complete`
is false, `missing` says "may still be here" rather than "does not hold", a name not
found is not kept, and an export ends with the truncation line, its reason `partial`.
The export still reads every page, since what it gets is right. An empty partial read
is an error, not an answer of nothing. `people_find` asks the store directly, so it
installs `PartialServed` itself, and never says nobody matches over part of the index.

**A row is bounded field by field.** A compact row quoted an event's hashtags and its
address whole, so one event with a 100 KB `t` or `d` tag at the head of an answer used
its whole budget and the answer showed no rows at all. Hashtags are cut; an address
past 500 characters is left out, since a cut one names another event. In `full`, an
event over half the budget goes as its compact row, said so, and the rows after it
still show.

**A people search and a grouping count as reads.** Neither goes through a session, so
`ServingPressure` never saw them and the mirror kept filling the engine's queue while
an agent waited on it, though an ORE search over the same store function was counted.

**A slot won as its caller is cancelled goes back.** `acquire` could return and the
cancel land before the caller heard, which leaked the permit for good. `acquireWithin`
(server/TimedPermit.kt) is the one timed acquire.

**A row says what its kind keeps in tags (2026-12-30, #358).** A compact row counted an
event's tags, so "which places does my network rate highest" needed `format: full`, whose
signed events ran the budget out after far fewer rows. `fields` holds them by kind
(`EventFields`), read by quartz's own event classes. Two rules are ours: a rating that
names an aspect is passed over for the overall one, and a score of 0 is no stars. On
search.brainstorm.world most 39998 headers name no tags at all, so an item under one
shows every tag, as an item with no header here does. The headers come in the read that
names the authors, so a list search costs no extra one. One row's fields take at most
8,000 characters: a hundred npubs fit, a hundred long addresses may not, and
`members_total` or `fields_cut` says so. In `events_get` the events asked for share half
the answer for them, since a list's members would otherwise cost another event its row.
A row that carries the signed event has no `fields`: it has the tags.
