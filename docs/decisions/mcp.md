# Events MCP decisions

The history behind `relay/.../mcp/` (EventsMcp, McpRoutes, EventsTools,
AgentQuery, SearchBox, SessionReads, EventRows, EventGroupings, ToolArgs) and
`RELAY_READ_ONLY` (`server/ReadOnlyPolicy.kt`, `config/ReadOnlySettings.kt`),
moved out of the source so the code reads on its own. One paragraph per
decision; `git log -L` on the function finds the commit.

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

**Whose trust ranks a read.** The query's own `observer:` wins, then the npub in
the URL, then `MCP_DEFAULT_OBSERVER`, then a refusal that names the three ways
to fix it. The URL carries the npub because the Brainstorm MCP's instructions
send a signed-in person to `/mcp/<their npub>`, and an agent cannot be trusted
to remember to add `observer:` to every query. The store reads `observer:` as
hex only (`ReadShape`), so an npub is converted before the frame is built, and
the observer is put first in the NIP-50 string so an unclosed quote in the words
cannot swallow it. `include:spam` with no observer is honoured as the unranked
census it asks for. The default observer takes hex, against this repo's
npub-only rule for pubkey settings, because the deployment contract names it
in hex; an npub is accepted too.

**The search box's language, ported, with a parity fixture.** Agents should
type what people type in the box, so the query compiles with `query.js`'s own
rules. There is no Kotlin parser of it, so `SearchBox` is a port; the risk of a
port is drift, so `queryparity.test.mjs` writes a fixture of 54 queries and the
filters `query.js` builds for them (with `TZ=UTC`, since the page reads days in
the reader's zone and the MCP in UTC), the node suite checks `query.js` still
answers it, and `SearchBoxParityTest` checks the port does. JavaScript's `\s`,
`$` and `trim` are not the JVM's, which is why the port spells its own
whitespace class and uses `\z`. `kind:N` is the MCP's own addition, lifted
before the box's grammar sees it; the ranking tokens need nothing, since the box
already leaves them in the NIP-50 text.

**Limits are the relay's.** A call's `limit` follows `DEFAULT_LIMIT` and
`MAX_LIMIT`, with no MCP-specific ceiling, so the chart sizes an export by the
instance's `MAX_LIMIT` alone. The engine clamps silently, so the MCP compares
first and says so in the answer; an agent that asked for 30,000 and got 20,000
must not conclude there were only 20,000.

**Answers fit a context window; the rest is an export link.** Inline answers are
held to about 60 KB of text, found by bisection over how many rows fit. Past
that the answer is the rows that fit, a summary (kinds, top authors, span) and
a link that streams the whole search as NDJSON. The link is stateless, the
query and the resolved observer in its URL, so any instance behind the load
balancer can serve it and nothing has to be stored or expired; the price is that
it runs the search again, and the answer says a newer event may appear. A
`resource_link` content item carries it for clients from `2025-06-18`; the plain
URL is in the text for every client.

**An export cut short says so on its last line.** The first version closed the
connection without the chunked terminator, since NDJSON has no trailer; but a
transfer error reads, to most clients and to an agent's tool, as a network
fault to retry, and gzip made it worse (a cut deflate stream is just "corrupt").
The contract now ends such an export with `{"truncated":true,"reason":…,
"returned":n}` and a clean end: no `id`, so no NDJSON reader takes it for an
event, and a complete export never has one, so its absence means whole. A
refusal before the first line is still an HTTP status. A reader that stops
reading needs no guard of ours: measured with eight sockets that sent the request
and never read, Ktor's own response write timeout (10 s) dropped each after about
4 MB, and the slots freed; `McpOnRelayPortTest` pins that.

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
too.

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

**A count is the NIP-45 count; a grouping is guarded hard.** The total goes
through `COUNT` on a session, so it is lensed like the search and counts each
filter whole (quartz never gives a COUNT the default page). Groupings go through
`StatsVespa`, the one module allowed to name the engine's `EventQuery`
(`ModuleBoundariesTest.ENGINE_ALLOWED`), whose scope grew authors and tags for
it; they are unlensed, which the answer says. `group(pubkey)` and
`group(tag_index)` over broad scopes are the shapes that OOMKilled the engine
twice (relay-maintenance.md), and a kind filter bounds the group set but not the
walk, so every grouping needs a window of at most 90 days and kinds or an
author, `#e`, `#a` or `#p` scope, and author and hashtag groupings need kinds and
at most 31 days. Words are refused rather than silently dropped, since a
grouping cannot apply them. On an author-sharded cluster a group limit or an
order outside `each()` of `group(pubkey)` is refused by the store, and merged
roots would over-count anyway, so the pipelines carry neither and the top 100
are cut in relay code. Each grouping has 20 s (`StatsVespa`'s request timeout,
which the dashboard leaves at 20 minutes).

**Concurrency is one semaphore for calls and exports**, with the deep reads' own
inside it (above). As for ORE, a burst
waits up to 2 s for a slot and is then refused: a call as a tool error the
agent can read ("busy, retry in 5 s"), an export as a `503` with `Retry-After`.
JSON-RPC errors are kept for protocol faults, so an agent never has to parse a
transport error to learn it should slow down. `initialize`, `ping` and
`tools/list` take no slot, since they read nothing.

**Nothing an agent searched is logged.** As on the ORE route, a failure is
logged by class name only, and a grouping's scope logs counts of authors and
tag values, never the values, since they come from the query.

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
and gzipped), every grouping and every guard. Its heap, under the worst mix the
slots admit (two deep ranked 20,000-article searches with six 20,000-article
exports read slowly, then one deep and seven newest-first searches): 1.47 GB at
most after a young collection at `-Xmx2g`, 1.39 GB at `-Xmx1536m`, both with
every call answered, and an `OutOfMemoryError` at `-Xmx1g`; resident set 2.4 GB
at `-Xmx2g`, 3.8 GB at `-Xmx4g` (the collector grows into what it is given), so
non-heap is about 0.4 GB. The writing relay's small searches went from 154 ms to
250 ms median while that mix ran: the processes are apart, the engine is not.
