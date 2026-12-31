# Schema migrations on a cluster that already holds data

Most store bumps need nothing here. `AUTO_DEPLOY` posts the bundled package on
every boot, a no-change deploy is a cheap no-op, and a fresh cluster is always
correct by construction. A cluster running its own application package (several
nodes, separate feed and query containers) has `AUTO_DEPLOY=false`, so there the
deploy below is always the operator's, with the new store's schemas copied into
that package ([configuration.md](configuration.md), `AUTO_DEPLOY`).

A cluster that already holds events is the case this file is about. Some schema
changes cannot be applied by the deploy alone, and **the deploy will not fail —
it will report success and leave the corpus half-migrated**. Vespa says what it
wants in the deploy's *response body*, under `configChangeActions`, which
nothing in this repo reads:

```json
"configChangeActions": {
  "restart": [], "refeed": [],
  "reindex": [{"documentType": "event", "clusterName": "content",
    "messages": ["Document type 'event': Non-document field 'search_text_gram'
                  added; this may be populated by reindexing"]}]
}
```

So after a store bump that touches `event.sd`, read that object. `restart`,
`refeed` and `reindex` are three different migrations with three different
repairs, and picking the wrong one is silent.

## Which repair applies — fed vs derived

The distinction that decides everything, and the one that is easy to get
backwards:

| | who writes it | populated by | example |
|---|---|---|---|
| **fed** field | we do, on `put` | a **re-feed** (`REINDEX_FTS_ON_START`) | the near tier (`*_near`) |
| **derived** field | Vespa, at index time | a **Vespa reindex** | `search_text_gram` |

A Vespa reindex cannot produce a fed field — nothing re-derives data we never
sent. A re-feed *can* produce a derived one, but `REINDEX_FTS_ON_START` will
not: its drift check re-puts only documents whose fields changed, a derived
column is not among the fields it compares, so every document looks current and
the walk logs `reindex complete` having re-put nothing. Both tools report
success while doing nothing. Match the tool to the field class.

The table is about *fields*, and it does not cover the third class the
`configChangeActions` object names. A **restart**-class change is not a field at
all — it is a config value proton reads once at startup, from `services.xml` as
often as from the schema — and neither tool above touches it: the repair is a
deliberate process restart. It is the easiest of the three to skip, because the
symptom is not a wrong answer or a missing column but a setting that simply did
not take. See the `numthreadspersearch` entry below.

## Migration: `search_text_gram` (store `e3be81564d`)

The body's partial-word reach, and a **reindex-class** change. Derived by Vespa
from `search_text` at index time, so the deploy adds the column and leaves it
empty for every event already stored. Whole-word search keeps working, nothing
errors, and the entire back catalogue is quietly exact-token-only until
repaired.

Measured end to end on a single-node Vespa 8 (2026-08-15) — old schema, two
documents fed, new schema deployed:

```
partial-word query:  0 hits    <- the whole corpus, silently
whole-word query:    1 hit     <- serving normally the entire time
```

### The procedure

Below, `$BASE` is the config server. Under this repo's compose it is bound to
loopback on the host (`127.0.0.1:19071`); the long path is not optional — a
`POST /reindex` without it is a 404.

```bash
BASE=http://localhost:19071/application/v2/tenant/default/application/default/environment/prod/region/default/instance/default

# 1. Deploy the new schema FIRST. Reindexing can only fill a column the
#    serving schema has. (AUTO_DEPLOY does this on boot; this is the explicit
#    form.) Read configChangeActions in the response.

# 2. Request reindexing of the event type on the content cluster.
curl -X POST "$BASE/reindex?clusterId=content&documentType=event"
# -> {"message":"Reindexing document types [event] in 'content' of application default.default.default"}

# 3. REDEPLOY THE APPLICATION. This is the step that actually starts it —
#    see the warning below.

# 4. Poll until it finishes. This is the only completion signal.
curl "$BASE/reindexing"
# -> ..."ready":{"event":{"state":"pending"}}      still queued
# -> ..."ready":{"event":{"state":"successful"}}   done
```

### The step that is easy to miss

**`POST /reindex` alone does nothing. It queues the job; a deployment
dispatches it.** Measured: after the POST the state sat at `pending` for over
ten minutes with the column still empty, and the partial-word query still
returning 0. Redeploying the same, unchanged package moved it
`pending → successful` in ~60s, and the same query went to 1 hit:

```
state before redeploy: pending           hits: 0
[redeploy the identical package]
[15s] state=pending      hits=0
[60s] state=successful   hits=1
```

An operator who POSTs and then only polls will wait forever and conclude
reindexing is broken. Poll `state`, and if it stays `pending`, deploy again.

The 200 from the POST is not completion either — it means *queued*. Reindexing
walks the corpus, so on a real corpus budget for it accordingly; the ~60s above
is two documents and says nothing about 211M.

### The alternative

A full re-feed also works: a plain `put` re-derives the column even with
byte-identical content. Far more expensive at corpus scale, but it is the
fallback if reindexing will not dispatch. Note this is a genuine re-feed of
every document — **not** `REINDEX_FTS_ON_START`, which skips them all.

## Migration: Trusted List titles (store `eaee359357`)

The first **re-feed-class** migration this file has carried, and the mirror
image of the one above. Kinds 30392-30395 became searchable with no schema
change at all: `SearchExtractors` mirrors Quartz's searchable set, and upstream
implemented `SearchableEvent` on `TrustedListEvent`. So `configChangeActions`
is empty, the deploy has nothing to do, and the corpus is nonetheless
half-migrated — every Trusted List written BEFORE the bump carries no search
text, and nothing about the cluster looks wrong.

`search_text` is data we WRITE on put, so this is the case `REINDEX_FTS_ON_START`
exists for and a Vespa reindex cannot touch. The store's drift check re-puts a
document whose extracted columns differ from the stored ones, which is exactly
what a pre-bump list is.

Measured here (in-memory index, one kind-30392 list titled "Podcaster Trust
List", stored with the search columns a pre-bump write would have left):

```
before reindexFullTextSearch():  0 hits for "podcaster"
after  reindexFullTextSearch():  1 hit
resulting columns: SearchFields(..., text=Podcaster Trust List, ...)
```

Note the column: `text`, the body tier, not `primary`. Upstream gave the family
no `SearchFieldExtractor` branch, so the title rides the generic fallback into
the TERTIARY tier — reached by trigram substring, not by the prefix/typo
attributes other titled kinds get. That is Quartz's call to change, not ours;
see the `vespaEventStore` notes in `git show 48b7dd8:docs/decisions/dependency-pins.md`.

### The procedure

One boot with `REINDEX_FTS_ON_START=true`, then turn it back off — it walks the
whole corpus, and the walk is resumable but not free. New writes need nothing;
they are indexed as they arrive.

## Migration: tiers, badges and a rank profile (store `2bc79f5f40`)

The first bump this file carries that needs BOTH a deploy and a repair, and the
repair is not a Vespa reindex. Read it as two independent migrations that happen
to share a commit: they fail independently, and neither failure looks like one.

**The schema half is a plain deploy.** `event.sd` moves — §12.2's split rung,
§12.3's perfect rung, §13.1's delegated member placement — but every changed
line is a rank function, a rank expression or a rank input. Not one `field`,
`indexing`, `attribute` or `match-features` declaration changes, so there should
be no column to add and nothing in `configChangeActions` to act on, and
`AUTO_DEPLOY` on boot is the whole procedure. Read the response object anyway
and confirm it, per the top of this file — the deploy reports success either
way.

What to watch for here is the *reverse* of the usual trap: a NEW store jar
against an OLD serving schema is not an error and does not log one. The store's
own note on §13.1 is that it stays inert until both halves arrive — an older
serving schema, an unranked finding query and the in-memory reference all place
a member exactly as before — so the page quietly serves the order this bump
exists to change, and the only way to tell is to look at the schema Vespa is
actually serving.

**The extraction half is a re-feed**, the same class as the Trusted List titles
above and for the same reason: `search_primary` / `search_secondary` /
`search_text` are fields we WRITE on `put`, so only a re-put re-derives them.
Two changes land in it at once, and both are in derived data:

- the quartz bump that rides with this pin (`cecc3287b2`) gives nineteen kinds
  their own `SearchFieldExtractor` branch, so seventeen of them stop putting a
  title in the body role — the words do not change, the column does;
- a declared NIP-30 shortcode run (`:verified:`) is rewritten to one synthetic
  term in the secondary tier instead of being tokenized as the name word
  `verified`.

Every event stored before the bump keeps its old columns until it is re-put.
Nothing errors, nothing is missing from a page, and the ranking is simply the
old one for the back catalogue while new writes get the new one — a corpus
ranked two ways, which is harder to notice than an outage.

### The procedure

One boot with `REINDEX_FTS_ON_START=true`, then turn it back off. The store's
drift check re-puts exactly the documents whose extracted columns differ from
the stored ones, which after this bump is every event of an affected kind and
every event wearing a declared badge. New writes need nothing.

A Vespa reindex is the WRONG tool here and will report success having done
nothing to these columns — see "Which repair applies" above.

## Migration: match threads (store `e1ecd7f23e`)

The first **restart-class** entry in this file, and the one where the deploy is
not the repair at all. Read the schema half first, because it is the half that
behaves:

**`event.sd` moves and deploys itself.** One rank input (`query(member_floor)`),
one first-phase expression and one `rank-score-drop-limit`, all inside
`spliced_member` — the gate that finally makes `filter:rank:gte:N` *delete* a
spliced row the reader does not trust, rather than merely sink it. Every changed
line is rank work: no `field`, `indexing`, `attribute` or `match-features`
declaration moves, so `AUTO_DEPLOY` on boot is the whole procedure and
`configChangeActions` should carry nothing to act on for the schema. Read the response object anyway and confirm it, per the top of this
file.

**There is no re-feed this time**, unlike the two entries above. Nothing in this
bump changes what a `put` derives — the quartz pin does not move with it, and no
feed-side extraction or tokenization changes — so `REINDEX_FTS_ON_START` stays
off and the back catalogue is already correct.

**The migration is in the bundled `services.xml`**, which moves
`numthreadspersearch` from 1 to 4 so that a common-word NIP-50 search can use
more than one core. That is a `restart`-flagged field in Vespa's own
`proton.def`:

```
numthreadspersearch int default=1 restart
```

so the deploy names it and then does not do it. Measured by deploying the
store's own package at `2bc79f5f40` and then at `e1ecd7f23e` onto one Vespa
(2026-09-02) — the second response:

```json
"activated": true,
"configChangeActions": {
  "restart": [{
    "clusterName": "content", "clusterType": "search", "serviceType": "searchnode",
    "messages": ["# Number of threads used per search\nproton.numthreadspersearch has changed from 1 to 4"],
    "services": [{"serviceName": "searchnode", "configId": "content/search/cluster.content/0"}]
  }],
  "refeed": [], "reindex": []
}
```

`refeed` and `reindex` came back empty on the same response, which is the
schema half above confirmed rather than assumed. And 95 seconds after that
activation the `vespa-proton-bin` process still carried its original start time
— it was never restarted. It is the same shape as the `<jvm options>` trap on
the container side that AGENTS.md records, one store bump later and on the
content side.

**Three things that look like confirmation and are not**, all measured on that
un-restarted node: the deploy answered `activated: true`; `vespa-get-config -n
vespa.config.search.core.proton` answered `numthreadspersearch 4`, because it
reads what the config server serves and not what proton is running; and
proton's own `/state/v1/config` reported the new generation, because it
subscribes to the config either way and simply ignores a restart-flagged field
until it starts again. The process is the only witness.

What makes this one easy to miss is that skipping it is a silent **no-op**, not
a failure and not a wrong answer. The store asks per query with
`ranking.matching.numThreadsPerSearch`, and that parameter may only *lower* the
configured ceiling — never raise it. So on an un-restarted node the store's ask
for four threads is clamped back to one, every answer is still correct, every
log line is still clean, and the search simply keeps the latency the bump exists
to halve (the store measured `bitcoin` 44.6ms → 25.1ms and `nostr` 84.3ms →
44.1ms on a 4-core node over 360k events). There is no query you can run that
*errors*; the only symptom is the latency that did not change.

### The procedure

1. Deploy the new package — `AUTO_DEPLOY` does it on boot. Read
   `configChangeActions` in the response body and expect a `restart` entry
   naming the content node.
2. Apply it, deliberately: `docker compose restart vespa`.
3. Confirm the process actually came back — the searchnode's start time must
   postdate the restart. Not the deploy's status, not `vespa-get-config`, not
   `/state/v1/config`: see the three false witnesses above.

```bash
docker compose exec vespa sh -c 'ps -eo pid,lstart,comm | grep proton'
```

Lowering it again is always safe: a smaller ceiling makes the ranked search
slower, never wrong, and every other query shape already asks for one thread.

## Migration: eleven kinds become searchable (store `c11472eb18`)

The first **recall-class** entry in this file. The two re-feeds above moved
events between *columns* — the same words, ranked differently — and could be
left for whenever. This one decides whether an event is returned at all.

Kinds **31, 32, 33** (citations), **818** (wiki merge request), **30040 /
30041** (publication index and section), **30045** (bookshelf directory),
**30142** (learning resource), **32176** (Blossom piece index), **31987**
(relay review) and **34259** (entity rating) became `SearchableEvent` in the
quartz pin that rides with this store bump (`a8e8778265`). Before it, nothing
parsed them as searchable, so `SearchExtractors` derived **no** search fields
for them: an event of one of these kinds that is already stored carries not the
wrong tier but none at all, and NIP-50 does not return it. New writes are
correct on arrival.

**The schema does not move.** `event.sd` is untouched by this bump — no field,
no rank expression, no `match-features` — so `AUTO_DEPLOY` has a no-op to do,
`configChangeActions` should come back empty on all three lists, and there is
nothing to restart. Read the response object anyway, per the top of this file.

### The procedure

Two halves, and the mirror half is the one that decides whether the walk is
worth anything:

1. **Mirror them.** `sync.conf.example`'s `contentViaOutbox` now asks for all
   eleven; no stream fetched them before, so a corpus that only ever received
   what the router pulled holds none of them. Copy the new kinds into the live
   `sync.conf` and `docker compose --profile sync restart sync`. Everything that
   arrives after that is indexed on arrival and needs nothing else.
2. **Repair what is already there.** One boot with `REINDEX_FTS_ON_START=true`,
   then turn it back off. This is the case that flag exists for: `search_*` are
   fields we WRITE on `put`, the store's walk visits **every** document
   (`visitDocsPage(EventQuery())`, not a searchable-kind filter), and its drift
   check re-puts any document whose extracted columns differ from the stored
   ones — which for a pre-bump event of these kinds is all of them. On a relay
   that has only ever been fed by the router this repairs whatever arrived by
   direct write, which is usually little; run it anyway, because nothing about
   the corpus distinguishes the two cases from outside.

A Vespa reindex is the wrong tool here, for the same reason as the entries
above — see "Which repair applies".

### What it does not fix

The walk buys recall, not ranking. Upstream's `SearchFieldExtractor` has no
branch for any of the eleven, so each one's whole `indexableContent()` lands in
the **body** role: a title on a publication or a learning resource is reached
like prose, without the prefix and typo matching a primary field carries. And a
field the kind never joins into `indexableContent()` — a citation's `author` and
`doi`, a relay review's `relay` url, a learning resource's schema.org facets —
is still not indexed at all, so it cannot be searched for after this walk
either. Both halves are upstream's to close, one branch per kind; the
`vespaEventStore` notes in `git show 48b7dd8:docs/decisions/dependency-pins.md` carry the detail.

## Migration: three kinds re-derived (quartz `ec16988e3a`, store `748dc5b8c6`)

Quartz #4215 changed what `SearchFieldExtractor` takes from three kinds, and the
store derives its `search_*` columns from it on `put`:

- **Decentralized lists** (9998 / 9999 / 39998 / 39999): names and titles move
  to the title role, descriptions and comments to the secondary one, and the
  `t` values stop being indexed twice. A **ranking** change.
- **Text tracks** (39307): the cue words are indexed, not the raw WebVTT, so
  timing lines, cue settings, ids and `NOTE` / `STYLE` blocks no longer match.
  **Recall and ranking.**
- **Releases** (30063): the release notes become the body. A **recall** change:
  a release could not be found by what changed in it before.

**The schema does not move**: `event.sd` and `services.xml` are untouched, so
`configChangeActions` should come back empty. Read it anyway, per the top of
this file.

### The procedure

One boot with `REINDEX_FTS_ON_START=true`, then turn it back off. These are
**fed** fields, so this is the tool: the drift check re-puts exactly the
documents of these kinds whose extracted columns changed, and every other
document is visited and left alone. New writes are correct on arrival. A
Vespa reindex is the wrong tool, as in every entry above.

## Migration: 66 kinds re-derived (quartz `68268da413`, store `14d8c7eeed`)

Two quartz moves ride in with this store bump, and the relay pinned neither
in between, so both are owed at once. Each changes what `SearchFieldExtractor`
takes from a known set of kinds:

- **quartz `d792ebc4bf`** (store #158): kind **38000** is split by tags, and the
  d-only spam that is most of the kind stops being searchable; decentralized
  lists (**9998 / 9999 / 39998 / 39999**) gain a text tier; **30267** indexes
  its title.
- **quartz `68268da413`** (store #159): **42 kinds become searchable** —
  deletion reasons (5) and vanish reasons (62) among them — and **19 extract
  differently**, e.g. 14's subject becomes primary, 30030 emoji packs stop
  indexing their NIP-44 ciphertext. The full list is in the store's
  `vespaEventStore` notes in `git show 48b7dd8:docs/decisions/dependency-pins.md`. Mostly **recall**.

**The schema does not move**: `event.sd` and `services.xml` are untouched, so
`configChangeActions` should come back empty. Read it anyway, per the top of
this file.

### The procedure

One boot with `REINDEX_FTS_ON_START=true`, then turn it back off. These are
**fed** fields, so this is the tool, as in the entry above. New writes are
correct on arrival.

Set `REINDEX_FTS_KINDS` to the 66 kinds below on that same boot. It runs the
store's kind-scoped walk, `reindexFullTextSearch(kinds)`, which visits only
these kinds server-side. Without it, `REINDEX_FTS_ON_START` walks the whole
corpus (445M events on staging) to reach the same documents. The list pastes
as written; remove both settings once the log reads `fts: reindex complete`.
Each page is visited under the store's write lock (vespa-eventstore#160), and a
sparse kind selection scans longer to fill a page, so watch the Locks and
Stages panels on `/pulse/` while it runs: a long hold delays this relay's own
writes (client EVENTs, deletes, NIP-86), not the sync process's.

```
5, 14, 15, 20, 21, 22, 31, 32, 33, 43, 44, 62, 64, 1022, 1065, 5901, 8002,
8003, 9007, 9021, 9022, 9035, 9036, 9802, 9998, 9999, 10003, 11316, 11333,
30008, 30030, 30054, 30066, 30068, 30142, 30175, 30178, 30267, 30296, 30297,
30621, 31890, 33331, 33534, 34235, 34236, 38000, 39003, 39998, 39999, 40003,
40006, 40007, 40008, 40099, 40901, 42000, 43001, 43002, 43003, 43004, 43005,
43006, 45010, 46030, 46031
```

## Migration: nine kinds become searchable (quartz `25a3f37c83`)

No store bump: the store calls quartz's `SearchFieldExtractor` at runtime, so
moving the relay's quartz pin moves the derivation. The change is purely
additive — kinds **1624** (NIP-34 cover notes), **5128** (site snapshots),
**30024** (long-form drafts), **30031** (sticker packs), **30301 / 30302**
(Kanban boards and cards; 30301 is also WalletScrutiny's build verification),
**33402** (workout templates), **36767** (profile themes) and **38385** (Mostro
info) gain search fields, and no kind that was already searchable extracts
differently. Pure **recall**: until the reindex these kinds are simply not found
by a NIP-50 search.

**The schema does not move.** Read `configChangeActions` anyway, per the top of
this file.

### The procedure

One boot with `REINDEX_FTS_ON_START=true` and `REINDEX_FTS_KINDS` set to the
list below, the kind-scoped walk of the entry above; remove both settings once
the log reads `fts: reindex complete`.
New writes are correct on arrival.

```
1624, 5128, 30024, 30031, 30301, 30302, 33402, 36767, 38385
```

## Migration: Open Markets kinds become searchable (quartz `ce7f4db1b6`)

The relay's quartz pin moves the derivation, as in the entry above. The store
pin also moves, to `28a6020ca1c4`, but only so the graph carries one quartz: it
changes no store code. **30405** (product collections), **30406** (shipping options) and
**31555** (product reviews) gain search fields. Shopstr's encrypted carts and
escrow records on 30405 / 30406 do not: quartz parses them as unrecognized
events, which stay addressable and are never indexed.

**A correction to the entry above.** It says no kind that was already
searchable extracts differently at `25a3f37c83`. That is wrong: the same range
reads NIP-15 bodies leniently (amethyst `95e79db42`). A product or auction with
no `id`, a string `price` or `quantity`, or an auction published in tag form
failed the old decode and indexed nothing; such events now index their name and
description. That is **30017 / 30018 / 30019 / 30020** and the **1022** bid
confirmation. The store's own pin note at `ce7f4db1b6` lists them, and its
`SearchExtractorsTest` shows a product of that shape indexing nothing at
`68268da413`.

**The schema does not move.** Read `configChangeActions` anyway, per the top of
this file.

### The procedure

One boot with `REINDEX_FTS_ON_START=true` and `REINDEX_FTS_KINDS` set to the
list below. Remove both settings once the log reads `fts: reindex complete`.
New writes are correct on arrival.

```
1022, 30017, 30018, 30019, 30020, 30405, 30406, 31555
```

If the nine-kind walk above has not run yet, run both lists on one boot:

```
1022, 1624, 5128, 30017, 30018, 30019, 30020, 30024, 30031, 30301, 30302,
30405, 30406, 31555, 33402, 36767, 38385
```

## Migration: OpenAgents kinds become searchable (quartz `e5bdf1bd37`, pinned at `99d05ee122`)

The relay's quartz pin moves the derivation (`e5bdf1bd37`; the pin itself is
`99d05ee122`, whose further commits are relay-client fixes that move no
derivation); the store pin moves with it, to `0aed31fda8` (store main, PR #167),
which also carries the store's one-pass feed writer and
`VESPA_FEED_COMPRESSION` (neither changes what is stored). **30184** (extension
listings), **3184** (extension releases) and **30180** (capability discovery)
gain search fields, read from their JSON bodies: a listing's title and slug, then
its description; a release's package slug, then its version; a capability's
`package/component` path and operation ids, its summary, and its interface id.
Their `t` tags are protocol markers (`oa:ext:listing:v1`, `oa:cap:v1`, …), so
none of them fills the hashtag role. No kind that was already searchable
extracts differently in this range. The web cards for all three came with #264.

**The schema does not move.** Read `configChangeActions` anyway, per the top of
this file.

### The procedure

One boot with `REINDEX_FTS_ON_START=true` and `REINDEX_FTS_KINDS` set to the
list below. Remove both settings once the log reads `fts: reindex complete`.
New writes are correct on arrival.

```
3184, 30180, 30184
```

If the walks above have not run yet, run every list on one boot:

```
1022, 1624, 3184, 5128, 30017, 30018, 30019, 30020, 30024, 30031, 30180,
30184, 30301, 30302, 30405, 30406, 31555, 33402, 36767, 38385
```

## Migration: PressStr kinds become searchable (quartz `c63c35ca76`, v2.4.0)

The relay's quartz pin moves the derivation, as in the entries above; the store
pin does not need to move for it. **33953** (ebooks), **34609** (magazines) and
**39731** (magazine issues) are new event classes that quartz now parses as
`SearchableEvent`; before it they were unrecognized events, stored and never
indexed. No kind that was already searchable extracts differently in the range.
Pure **recall**: until the reindex, stored events of these kinds are not found
by a NIP-50 search.

**The schema does not move.** Read `configChangeActions` anyway, per the top of
this file.

### The procedure

One boot with `REINDEX_FTS_ON_START=true` and `REINDEX_FTS_KINDS` set to the
list below. Remove both settings once the log reads `fts: reindex complete`.
New writes are correct on arrival.

```
33953, 34609, 39731
```

## If a deploy is refused

A validation error naming an override id means Vespa is protecting the corpus
from a destructive change. Add a scoped `validation-overrides.xml` to the
package rather than forcing it, and read what the override protects first.

## Related

- `AUTO_DEPLOY` and `REINDEX_FTS_ON_START` in [configuration.md](configuration.md)
- `FtsReindex.kt` — the re-feed walk, and what it does not cover
- AGENTS.md, "Traps that have cost real time" — the container-side sibling of
  the restart class (`<jvm options>` changes, measured with the old JVM still
  serving 90s after a successful activation)

## Migration: drss.io kinds, the 30054 split and napplet sources (quartz 2.7.3, store `fec452107fe8`)

The relay's quartz pin moves the derivation; the store pin moves too, so the
graph carries one quartz and picks up its engine fixes. Three things change for
search:

- **30100, 30101, 30102, 30104, 31341, 31985** (drss.io's feed lists, list and
  provenance folders, event lists, shows and provenance records) gain search
  fields. 30100–30104 and 31985 are shared with other apps; an event without
  drss's shape parses as an unrecognized event and stays unsearchable.
- **30054 is split.** Only a Podcasting-2.0 episode's shape is still
  searchable; drss.io's listening-progress records on the same kind are not.
  A progress record indexed before the bump keeps its old search fields until
  the walk below re-reads it.
- **15129 / 35129 / 5129** (napplet root, named, snapshot) also carry their
  source url as the website field, as the 15128 / 35128 / 5128 websites do.

**The schema does not move.** `event.sd` changes a comment only, so
`AUTO_DEPLOY` redeploys the package once (the file differs) with no field
moving. Read `configChangeActions` anyway, per the top of this file.

### The procedure

One boot with `REINDEX_FTS_ON_START=true` and `REINDEX_FTS_KINDS` set to the
list below; remove both settings once the log reads `fts: reindex complete`.
New writes are correct on arrival.

```
30100, 30101, 30102, 30104, 31341, 31985, 30054, 15129, 35129, 5129
```

## Migration: mute sets become searchable (quartz 2.34.0, store `bfa7992ce787`)

The relay's quartz pin moves the derivation; the store pin moves with it, so the
graph carries one quartz. Two things change for search:

- **30029** (NIP-51 mute sets) is a new event class that quartz now parses as
  `SearchableEvent`, on its title and description. Its `t` tags are hashtags to
  mute, so they take no hashtag role, and its `word` tags are never indexed.
  Before the bump these events were unrecognized, stored and never indexed.
  Quartz reports that no relay held a 30029 when it picked the number, so a
  deployment most likely has nothing to walk; `COUNT` `{"kinds":[30029]}` says.
- **Emoji badges.** An `emoji` tag whose shortcode breaks NIP-30's ASCII
  alphabet, or whose url is not an `http(s)://` or `data:image/` image, no
  longer declares a badge, so its `:run:` indexes as the words it is. Quartz
  puts such tags at about 1.5% of the emoji tags on relays. Any kind can carry
  one, so there is no kind list to scope a walk to; events indexed before the
  bump keep their badge term until something re-reads them, which costs a
  search nothing but a weak-rung match.

**The schema does not move.** Read `configChangeActions` anyway, per the top of
this file.

### The procedure

Only if the `COUNT` above is not zero: one boot with `REINDEX_FTS_ON_START=true`
and `REINDEX_FTS_KINDS` set to the list below; remove both settings once the log
reads `fts: reindex complete`. New writes are correct on arrival.

```
30029
```

## Migration: slash commands and gas stations become searchable (quartz 2.42.1)

The relay's quartz pin moves the derivation. Three new event classes are parsed as
`SearchableEvent`: **31992** (NIP-CD slash command: title, trigger, description),
**1577** (OpenFumes station name) and **1575** (OpenFumes pledge, its note). Any
stored before the bump were never indexed; `COUNT` `{"kinds":[1575,1577,31992]}`
says how many.

**The schema does not move.**

### The procedure

Only if the `COUNT` above is not zero: one boot with `REINDEX_FTS_ON_START=true`
and `REINDEX_FTS_KINDS` set to the list below; remove both settings once the log
reads `fts: reindex complete`. New writes are correct on arrival.

```
1575, 1577, 31992
```

## Migration: Catallax arbiters become searchable (quartz 2.45.0)

The relay's quartz pin moves the derivation of two kinds. **33400** (a Catallax arbiter: name, about,
policy) is parsed as a `SearchableEvent`. **33401** is one only as a Catallax task or an exercise
template that says so (`format_units` or `equipment`); any other, a game listing for one, is no longer
indexed. What was stored before keeps the index it had; `COUNT` `{"kinds":[33400,33401]}` says how
many.

**The schema does not move.**

### The procedure

As for [2.42.1](#migration-slash-commands-and-gas-stations-become-searchable-quartz-2421), with this
list, and only if the `COUNT` is not zero:

```
33400, 33401
```
