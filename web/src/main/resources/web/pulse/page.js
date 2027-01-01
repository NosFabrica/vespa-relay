// The pulse page: everything it draws, and the sign-in it draws first. A module file
// rather than an inline script, because the page is administrators-only and its CSP is
// `script-src 'self'` with no `unsafe-inline`. The session cookie is HttpOnly, so
// nothing here holds a credential.

import { gateNotes } from "../shared/storegate.js";
import { ago, cardHead, el, fitTiles, fmt, fmtDur, isoOf, short } from "../shared/page.js";
import {
  POLL_MS, WINDOW_SECS, activityRowsOf, dominantOf, engineRowsOf, gaugesOf,
  locksOf, outcomeOf, outcomeSplitOf, remember, showsClients, sizeOf, slowestOf, stageRowsOf,
  submittedRowOf, trafficOf, uncertain, whereOf, windowOf,
} from "../shared/pulse.js";
import { NotAnAdmin, SignInRequired, canSign, fetchGuarded, signIn, signOut } from "../shared/pulseauth.js";

/** The document schema this page reads, PulseDocument.SCHEMA. */
const SCHEMA = 1;

const docUrl = "./pulse.json";
const bodyEl = document.getElementById("body");
const scopeEl = document.getElementById("scope");
const footEl = document.getElementById("foot");
const whoEl = document.getElementById("who");

/** The previous document, so counters can be differenced into rates. */
let prev = null;
/** The documents the strip averages over, oldest first. */
let past = [];
/** The last document drawn, so a failed poll leaves the numbers up. */
let shown = null;

// ── formatting ──────────────────────────────────────────────────────────────

/** A rate, or an em dash while there is no baseline. */
const perSec = (n) => (n == null ? "—" : n >= 100 ? fmt(Math.round(n)) : n >= 1 ? n.toFixed(1) : n.toFixed(2));
/** Milliseconds at the precision they are worth; sub-millisecond reads are common. */
const ms = (n) => (n == null ? "—" : n >= 1000 ? `${(n / 1000).toFixed(1)}s` : n >= 10 ? `${Math.round(n)}ms` : `${n.toFixed(n >= 1 ? 1 : 2)}ms`);
const pct = (f) => (f == null ? "—" : `${(f * 100).toFixed(f < 0.01 && f > 0 ? 2 : 0)}%`);
/** Milliseconds as a duration in seconds. */
const heldFor = (msec) => fmtDur(Math.max(0, Math.round(msec / 1000)));

/** A right-aligned numeric cell. */
const num = (text, title) => {
  const td = el("td", "r", text);
  if (title) td.title = title;
  return td;
};
/** A proportion as a bar, for a table cell. */
const barCell = (share, cls) => {
  const td = el("td");
  const frac = el("div", "frac");
  const i = el("i", cls);
  i.style.width = `${Math.max(0, Math.min(1, share || 0)) * 100}%`;
  frac.appendChild(i);
  td.appendChild(frac);
  return td;
};
const table = (heads, rows, tall) => {
  const wrap = el("div", tall ? "wrap tall" : "wrap");
  const t = el("table", "legs");
  const thead = el("thead");
  const tr = el("tr");
  for (const [label, cls] of heads) tr.appendChild(el("th", cls, label));
  thead.appendChild(tr);
  t.appendChild(thead);
  const tbody = el("tbody");
  for (const r of rows) tbody.appendChild(r);
  t.appendChild(tbody);
  wrap.appendChild(t);
  return wrap;
};
const tile = (key, value, unit, title) => {
  const d = el("div", "tile");
  const v = el("div", "v", value);
  if (unit) v.appendChild(el("small", null, unit));
  d.appendChild(v);
  d.appendChild(el("div", "k", key));
  if (title) d.title = title;
  return d;
};
const card = (title, sub) => {
  const c = el("div", "card");
  cardHead(c, title, sub);
  return c;
};

// ── panels ──────────────────────────────────────────────────────────────────

/** A tile with a smaller line under its number, for the figures that explain it. */
const tileWith = (key, value, unit, title, notes) => {
  const d = tile(key, value, unit, title);
  for (const n of notes.filter(Boolean)) d.appendChild(el("div", "n", n));
  return d;
};
const mbPerSec = (n) => (n == null ? null : `${sizeOf(n)}/s`);
const sinceStart = (flow) => (flow.bytes == null ? `${short(flow.events)} since start` : `${sizeOf(flow.bytes)} since start`);

/**
 * The strip, averaged over the window `past` reaches back. Until there are two polls it draws em
 * dashes rather than zeros: "not measured yet" and "idle" must not look alike.
 */
function healthStrip(doc, past) {
  const box = el("div");
  const row = el("div", "tiles");
  const base = past[0];
  const secs = windowOf(doc, base);
  const rows = activityRowsOf(doc, base);
  const t = trafficOf(doc, base);
  const now = trafficOf(doc, prev);
  const calls = (drawn) => {
    const reads = drawn.filter((r) => r.activity === "Query" || r.activity === "Count");
    return reads.some((r) => r.callsPerSec != null) ? reads.reduce((s, r) => s + (r.callsPerSec || 0), 0) : null;
  };
  const ingest = rows.find((r) => r.activity === "BatchInsert" || r.activity === "Insert");
  const slow = slowestOf(doc);
  const nowAt = (n) => (n == null ? null : `now ${perSec(n)}/s`);

  row.appendChild(tileWith("store read calls", perSec(calls(rows)), "/s",
    "Calls the store made to the engine for REQs and COUNTs. One REQ can take several; negentropy is not among them",
    [nowAt(calls(activityRowsOf(doc, prev)))]));
  if (t) {
    row.appendChild(tileWith(t.partial ? "events offered" : "events submitted", perSec(t.submitted.perSec), "/s",
      t.partial ? "Events that reached the store. This process does not count what was dropped before it"
        : "Events handed to ingest, duplicates and bad signatures included. What relay policy refused is not counted",
      [mbPerSec(t.submitted.bytesPerSec), sinceStart(t.submitted)]));
    row.appendChild(tileWith("events stored", perSec(t.stored.perSec), "/s", "Events the store accepted",
      [[mbPerSec(t.stored.bytesPerSec), nowAt(now?.stored.perSec)].filter(Boolean).join(" · "), sinceStart(t.stored)]));
    row.appendChild(tileWith("share stored", pct(t.share), null, `Of what was ${t.partial ? "offered" : "submitted"} in the same window`,
      [t.share == null && secs != null ? "nothing came in" : null, t.shareSinceBoot == null ? null : `${pct(t.shareSinceBoot)} since start`]));
    if (t.served) {
      row.appendChild(tileWith("returned to REQs", t.served.bytesPerSec == null ? "—" : sizeOf(t.served.bytesPerSec), "/s",
        "Stored events answered to REQs, as JSON before compression. Live events are not counted",
        [`${perSec(t.served.perSec)} events/s`, sinceStart(t.served)]));
    }
  }
  row.appendChild(
    tileWith(
      slow ? `${slow.call.toLowerCase()} p99` : "slowest p99",
      slow ? ms(slow.p99Ms) : "—",
      null,
      slow ? `${slow.label}: p50 ${ms(slow.p50Ms)}, p99 ${ms(slow.p99Ms)} over ${fmt(slow.measured)} calls` : "No call shape on this page keeps a histogram yet",
      [slow ? "since start" : null],
    ),
  );
  // No gauge tiles here: beside rates an instantaneous reading reads as one.
  if (ingest) row.appendChild(tileWith("docs written", perSec(ingest.docsPerSec), "/s", "Documents the store's ingest engine calls carried, per second", []));
  box.appendChild(el("p", "card-sub", secs == null ? "Rates need a second reading." : `Averages over the last ${fmtDur(secs)}, up to ${fmtDur(WINDOW_SECS)}. "Now" is the last ${fmtDur(POLL_MS / 1000)}. Bytes are event JSON, not disk.`));
  box.appendChild(fitTiles(row));
  return box;
}

/** Where the store's own time goes: one row per activity, its ports indented under it. */
function activityPanel(rows) {
  const c = card("What the store is doing", "Wall time inside the engine calls this process made, by the work that made them. Cumulative since boot; the rate column is differenced from the last poll.");
  if (!rows.length) {
    c.appendChild(el("p", "why", "No port call has been booked yet. A store that has served nothing publishes no activities rather than a table of zeros."));
    return c;
  }
  const top = dominantOf(rows);
  const body = [];
  for (const r of rows) {
    const tr = el("tr", "act");
    tr.appendChild(el("td", null, r.label));
    tr.appendChild(num(fmt(r.calls)));
    tr.appendChild(num(perSec(r.callsPerSec)));
    tr.appendChild(num(ms(r.ms)));
    tr.appendChild(barCell(r.share, "level"));
    tr.appendChild(num(pct(r.share)));
    tr.appendChild(num(fmt(r.docs)));
    tr.appendChild(num(""));
    tr.appendChild(num(""));
    body.push(tr);
    for (const p of r.ports) {
      const pr = el("tr", "port");
      pr.appendChild(el("td", null, p.call));
      pr.appendChild(num(fmt(p.calls)));
      pr.appendChild(num(perSec(p.callsPerSec)));
      pr.appendChild(num(ms(p.ms)));
      pr.appendChild(el("td"));
      // Warm where the port is chatty.
      const cpd = num(p.docs > 0 ? p.callsPerDoc.toFixed(p.callsPerDoc < 1 ? 3 : 1) : "—", "Port calls per document this call shape touched");
      if (p.chatty) cpd.style.color = "var(--warn)";
      pr.appendChild(el("td", "r", ""));
      pr.appendChild(num(fmt(p.docs)));
      pr.appendChild(cpd);
      // Absent, not zero: "p99 0ms" would read as instant when it means unmeasured.
      pr.appendChild(num(p.p99Ms == null ? "—" : ms(p.p99Ms), p.p99Ms == null ? "No histogram is kept for this call shape" : `p50 ${ms(p.p50Ms)} over ${fmt(p.measured)} calls`));
      body.push(pr);
    }
  }
  c.appendChild(
    table(
      [["activity / port"], ["calls", "r"], ["per sec", "r"], ["time", "r"], ["share", null], ["", "r"], ["docs", "r"], ["calls/doc", "r"], ["p99", "r"]],
      body,
    ),
  );
  if (top) {
    c.appendChild(el("p", "note", `${pct(top.share)} of this process's store time is ${top.label}.`));
  }
  const chatty = rows.flatMap((r) => r.ports.filter((p) => p.chatty).map((p) => `${r.label} · ${p.call} at ${p.callsPerDoc.toFixed(1)} calls per document`));
  if (chatty.length) {
    c.appendChild(el("p", "alarm", `Chatty against the engine: ${chatty.join("; ")}.`));
  }
  return c;
}

/** What the engine did with the queries, per rank profile, in its own time rather than our wall time. */
function enginePanel(rows) {
  const c = card("What the engine did", "Vespa's own timings and counts, per rank profile, as it reported them on each response.");
  if (!rows.length) {
    c.appendChild(el("p", "why", "No engine response has carried timings yet."));
    return c;
  }
  const body = rows.map((e) => {
    const tr = el("tr");
    tr.appendChild(el("td", null, e.profile));
    tr.appendChild(num(fmt(e.queries)));
    tr.appendChild(num(perSec(e.queriesPerSec)));
    tr.appendChild(num(ms(e.meanEngineMs), `${ms(e.engineMs)} of engine time, ${ms(e.summaryMs)} fetching summaries`));
    tr.appendChild(num(short(e.docsMatched)));
    tr.appendChild(num(short(e.hitsServed)));
    tr.appendChild(num(pct(e.servedShare), "How much of what the engine matched ever reached a client"));
    const deg = num(fmt(e.degraded));
    if (e.degraded > 0) deg.style.color = "var(--warn)";
    tr.appendChild(deg);
    tr.appendChild(num(fmt(e.rungs)));
    return tr;
  });
  c.appendChild(
    table(
      [["rank profile"], ["queries", "r"], ["per sec", "r"], ["mean engine", "r"], ["matched", "r"], ["served", "r"], ["served/matched", "r"], ["degraded", "r"], ["rungs", "r"]],
      body,
    ),
  );
  c.appendChild(el("p", "note", "A profile matching far more than it serves is doing work no client sees — which is exactly what the observer gate is for, and where a narrower filter pays."));
  return c;
}

/**
 * The join `engine` and `activities` never had: the same engine cost, keyed by
 * WHO asked for it. `engine` says the unranked profile matched 90M documents;
 * `activities` says the drain made 3,477 calls; neither says the drain IS that
 * traffic. Finding that out used to take an ablation — stop the mirror and
 * watch the number fall.
 */
function callersPanel(doc) {
  const c = card(
    "What made the engine work",
    "The same engine cost as above, attributed to the work that asked for it. Heaviest first, so the top row is the answer to \u201cwhat is loading the cluster\u201d.",
  );
  const rows = Array.isArray(doc.engineByCaller) ? doc.engineByCaller : [];
  if (!rows.length) {
    c.appendChild(el("p", "why", "No engine call has been attributed yet. A store whose callers never declared an activity publishes nothing here rather than guessing."));
    return c;
  }
  const body = rows.map((e) => {
    const tr = el("tr");
    tr.appendChild(el("td", null, e.activity));
    tr.appendChild(el("td", null, e.profile));
    tr.appendChild(el("td", null, e.shape));
    tr.appendChild(num(fmt(e.queries)));
    tr.appendChild(num(ms(e.engineMs), `${ms(e.summaryMs)} of it fetching summaries`));
    tr.appendChild(num(short(e.docsMatched)));
    tr.appendChild(num(short(e.hitsServed)));
    const deg = num(fmt(e.degraded));
    if (e.degraded > 0) deg.style.color = "var(--warn)";
    tr.appendChild(deg);
    return tr;
  });
  c.appendChild(
    table(
      [["asked by"], ["rank profile"], ["query shape"], ["queries", "r"], ["engine time", "r"], ["matched", "r"], ["served", "r"], ["degraded", "r"]],
      body,
    ),
  );
  c.appendChild(el("p", "note", "Query SHAPE, never the terms \u2014 clause kinds only, the same rule the degraded-read tally follows."));
  return c;
}

/**
 * What the ENGINE has left, which every other panel here is silent about. Two
 * content nodes were lost to OOM on 2026-09-07/08 \u2014 one on an app-package
 * activation, one on a routine restart \u2014 while every panel looked healthy,
 * because none of them showed this.
 */
function headroomPanel(doc) {
  const h = doc.engineHeadroom;
  const c = card(
    "What the engine has left",
    "Proton\u2019s memory and disk against the limits that block feed, per content node. The worst node is the one that decides whether the cluster can still take writes.",
  );
  for (const n of gateNotes(doc.storeGate)) c.appendChild(el("p", "alarm", n.text));
  if (!h || !Array.isArray(h.nodes) || !h.nodes.length) {
    c.appendChild(el("p", "why", "The engine has not answered a resource probe yet."));
    return c;
  }
  const body = h.nodes.map((n) => {
    const tr = el("tr");
    tr.appendChild(el("td", null, n.host));
    const mem = barCell(n.memory, "level");
    if (n.memory >= 0.85) mem.style.color = "var(--warn)";
    tr.appendChild(mem);
    tr.appendChild(barCell(n.disk, "level"));
    tr.appendChild(el("td", null, n.feedBlocked ? "BLOCKED" : "accepting"));
    return tr;
  });
  c.appendChild(table([["content node"], ["memory", "r"], ["disk", "r"], ["feed"]], body));
  if (h.feedBlocked) {
    c.appendChild(el("p", "alarm", "Feed is BLOCKED: proton is refusing writes until it has room. Ingest is stalled, not slow."));
  } else if (h.peakMemory >= 0.85) {
    c.appendChild(el("p", "alarm", `Peak memory ${pct(h.peakMemory)} \u2014 at this level an app-package activation or a restart has taken a content node down here before. Do neither until it falls.`));
  }
  c.appendChild(el("p", "note", `Read ${fmt(h.ageSeconds)}s ago; cached, so a page refresh is not a metrics fan-out.`));
  return c;
}

/** What became of the events offered, per activity. */
function outcomesPanel(doc) {
  const o = doc.outcomes;
  const all = submittedRowOf(doc);
  if (!all && !o?.byActivity?.length) return null;
  const c = card("What became of the events", all
    ? `${fmt(doc.traffic.stored.events)} of ${fmt(all.offered)} events submitted since start were stored. The rows after the first begin at the store, past what ingest dropped.`
    : `${fmt(o.admitted)} of ${fmt(o.offered)} events offered to the store since start were stored.`);
  const tone = (reason) => ({ admitted: "delivered", duplicate: "nothingNew" }[outcomeOf(reason)] || "pending");
  for (const raw of [all, ...(o?.byActivity || [])].filter(Boolean)) {
    const row = outcomeSplitOf(raw);
    const head = el("p", "foot", `${row.label} — ${fmt(row.offered)}${raw === all ? "" : " offered to the store"}`);
    c.appendChild(head);
    const bar = el("div", "disp");
    for (const r of row.reasons) {
      const i = el("i", tone(r.reason));
      i.style.width = `${r.share * 100}%`;
      i.title = `${r.reason}: ${fmt(r.events)} (${pct(r.share)})`;
      bar.appendChild(i);
    }
    c.appendChild(bar);
    const keys = el("p", "keys foot");
    for (const r of row.reasons) {
      keys.appendChild(el("b", tone(r.reason)));
      keys.append(`${r.reason} ${pct(r.share)}  `);
    }
    c.appendChild(keys);
  }
  return c;
}

/** What holds a store mutex now, and what the waiting was stalled behind. */
function locksPanel(doc) {
  const { held, wait } = locksOf(doc);
  if (!held.length && !wait.length) return null;
  const c = card("Locks", "What holds a store mutex at this instant, and where the waiting went.");
  if (held.length) {
    for (const h of held) {
      const p = el("p", h.heldMs > 5000 ? "alarm" : "foot");
      p.append(`${h.stage} held for ${heldFor(h.heldMs)}`);
      if (h.doing) p.append(` — ${h.doing}`);
      if (h.mutex) p.append(` (${h.mutex})`);
      c.appendChild(p);
    }
  } else {
    c.appendChild(el("p", "foot", "Nothing holds a store mutex right now."));
  }
  for (const w of wait) {
    c.appendChild(el("p", "foot", `${w.stage} — ${ms(w.ms)} waited in total`));
    if (!w.behind.length) continue;
    const body = w.behind.map((b) => {
      const tr = el("tr");
      tr.appendChild(el("td", null, b.holder));
      tr.appendChild(barCell(b.share, "level"));
      tr.appendChild(num(pct(b.share)));
      tr.appendChild(num(ms(b.ms)));
      return tr;
    });
    c.appendChild(table([["behind"], ["", null], ["", "r"], ["waited", "r"]], body));
  }
  if (wait.length) {
    c.appendChild(
      el(
        "p",
        "note",
        "Attributed to whoever held the lock when the waiter arrived. Over a long wait the lock may change hands several times, and all of that wait is charged to the first holder — which is right for the case this exists to catch, one pathological holder stalling everyone, and over-attributes to the head of a uniformly busy queue.",
      ),
    );
  }
  return c;
}

/** The write path's stage split, the same rows the mirror's status page draws. */
function stagesPanel(rows) {
  if (!rows.length) return null;
  const c = card("Write path", "Every ingest stage this process has booked, busiest first. `busy` is seconds of work per second of wall clock: 1.0 saturates one thread, and above 1.0 is concurrency.");
  const body = rows.map((s) => {
    const tr = el("tr");
    tr.appendChild(el("td", null, s.stage));
    tr.appendChild(num(ms(s.ms)));
    tr.appendChild(num(s.busy == null ? "—" : s.busy.toFixed(2)));
    // A stage booked from a duration measured elsewhere carries no denominator,
    // and a mean over one that does not exist would be a fiction.
    tr.appendChild(num(s.calls == null ? "—" : fmt(s.calls)));
    tr.appendChild(num(s.meanMs == null ? "—" : ms(s.meanMs)));
    tr.appendChild(num(s.maxMs == null ? "—" : ms(s.maxMs)));
    return tr;
  });
  c.appendChild(table([["stage"], ["total", "r"], ["busy", "r"], ["calls", "r"], ["mean", "r"], ["worst", "r"]], body));
  return c;
}

/** The gauges, drawn apart from every counter so nobody differences one into a rate. */
function gaugesPanel(doc) {
  const gauges = gaugesOf(doc);
  if (!gauges.length) return null;
  const c = card("Right now", "Instantaneous readings — a depth, a level, a count in flight. Not counters: differencing any of these between two polls gives nonsense, which is why they are not in the strip above.");
  const row = el("div", "tiles");
  for (const g of gauges) row.appendChild(tile(g.label, fmt(g.value), null, g.gauge));
  c.appendChild(fitTiles(row));
  return c;
}

/** Who and what is driving the load: a bounded sketch, each row with its own error bound. */
function hotspotsPanel(doc) {
  const h = doc.hotspots;
  if (!h || (!h.observers?.length && !h.terms?.length)) return null;
  const c = card("What is driving the load", "A bounded sketch of the heaviest observers and search terms — the heavy hitters are kept and the tail is forgotten, so a row's weight is an estimate with the bound beside it.");
  const section = (title, hits) => {
    if (!hits.length) return;
    c.appendChild(el("p", "foot", title));
    const body = hits.map((x) => {
      const tr = el("tr");
      tr.appendChild(el("td", "q", x.key));
      tr.appendChild(num(fmt(x.weight)));
      const err = num(`±${fmt(x.error)}`);
      if (uncertain(x)) {
        err.style.color = "var(--warn)";
        err.title = "The sketch's overestimate for this row is more than half its weight — it may not belong in this list at all.";
      }
      tr.appendChild(err);
      return tr;
    });
    c.appendChild(table([[title === "Observers" ? "observer" : "term"], ["weight", "r"], ["error", "r"]], body));
  };
  section("Observers", h.observers || []);
  section("Terms", h.terms || []);
  return c;
}

/** The slow-read ring. */
function slowPanel(doc) {
  const reads = doc.slowReads || [];
  if (!reads.length) return null;
  const c = card(
    "Slow reads",
    `${fmt(reads.length)} engine calls beat this store's slow threshold, newest first. A slow read here is a slow ENGINE CALL, not a slow query: one REQ fans out into companion queries and admission probes, and which of them was slow is the question a four-second search leaves you with. A ring — the oldest is overwritten, so this is bounded whatever the traffic.`,
  );
  // The document already orders the ring newest-first; do not reverse it.
  const body = reads.map((s) => {
    const tr = el("tr");
    const when = el("td", "r", ago(s.at));
    when.title = isoOf(s.at);
    tr.appendChild(when);
    tr.appendChild(el("td", null, s.activity));
    tr.appendChild(el("td", null, s.profile));
    tr.appendChild(num(ms(s.wallMs), `engine ${ms(s.engineMs)}, summaries ${ms(s.summaryMs)}`));
    tr.appendChild(num(short(s.docsMatched)));
    tr.appendChild(num(fmt(s.hits)));
    // One line, with the whole query on hover; a YQL carrying two hundred ids takes a screen.
    const q = el("td", "q one", whereOf(s.detail));
    q.title = s.detail;
    tr.appendChild(q);
    return tr;
  });
  c.appendChild(
    table([["when", "r"], ["activity"], ["profile"], ["wall", "r"], ["matched", "r"], ["served", "r"], ["query"]], body, true),
  );
  return c;
}

// ── the page ────────────────────────────────────────────────────────────────

function render(doc) {
  if (doc.title) {
    document.title = doc.title;
    document.querySelector("h1").textContent = doc.title;
  }
  scopeEl.textContent = doc.scope || "";
  const rows = activityRowsOf(doc, prev);
  layout();
  // A stamp per panel, so a panel whose input has not moved keeps its DOM and the reader's
  // selection. The rate panels stamp on the document's timestamp, which is always new.
  const tick = doc.generatedAt;
  past = remember(past, doc);
  fill("strip", tick, () => healthStrip(doc, past));
  fill("activity", tick, () => activityPanel(rows));
  fill("engine", tick, () => enginePanel(engineRowsOf(doc, prev)));
  fill("callers", tick, () => callersPanel(doc));
  fill("headroom", tick, () => headroomPanel(doc));
  fill("outcomes", stampOf([doc.traffic, doc.outcomes]), () => outcomesPanel(doc));
  fill("locks", tick, () => locksPanel(doc));
  fill("stages", tick, () => stagesPanel(stageRowsOf(doc, prev)));
  fill("gauges", stampOf(doc.gauges), () => gaugesPanel(doc));
  fill("hotspots", stampOf(doc.hotspots), () => hotspotsPanel(doc));
  fill("slow", stampOf(doc.slowReads), () => slowPanel(doc));
  fill("closed", String(showsClients(doc)), () => (showsClients(doc) ? null : clientSectionsCard()));
  renderFoot(doc);
  renderWho();
  shown = doc;
  prev = doc;
}

function renderFoot(doc) {
  footEl.replaceChildren();
  footEl.append(`Up ${fmtDur(doc.uptimeSeconds)}; every total on this page is cumulative over that. `);
  const a = el("a", null, docUrl);
  a.href = docUrl;
  footEl.append("Source: ");
  footEl.appendChild(a);
  footEl.append(` (schema ${doc.schema}, read at ${doc.generatedAt}).`);
  if (doc.feed) footEl.appendChild(el("p", "foot", doc.feed));
  if (doc.schema > SCHEMA) {
    footEl.appendChild(el("p", "err", `This page was written for schema ${SCHEMA} — some panels may be missing or misread.`));
  }
}

/** Who this page load signed in as; null on a reload that inherited a live session. */
let admin = null;

/** Whether the last read was admitted. The poll rides this, so a signed-out page stops asking. */
let authed = false;

/** A section's identity for redraws: its serialized form, so no hand-written key can go stale. */
const stampOf = (section) => (section == null ? "-" : JSON.stringify(section));

/** The auth state the identity line was last built for. */
let whoDrawn = null;

/**
 * Who is signed in, and the sign-out button, in its own element outside the footer: the
 * footer is rebuilt every poll, and a control rebuilt twice a second cannot be clicked.
 */
function renderWho() {
  const state = authed ? admin || "?" : "";
  if (state === whoDrawn) return;
  whoDrawn = state;
  whoEl.replaceChildren();
  if (!authed) return;
  // The pubkey only when this page load signed in.
  whoEl.append(admin ? `Signed in as ${admin.slice(0, 12)}… ` : "Signed in. ");
  const out = el("button", "linkish", "sign out");
  out.addEventListener("click", async () => {
    await signOut();
    admin = null;
    authed = false;
    // `load()`, not a card built here: the refusal it gets back carries the relay's own
    // `session` block, which the next sign-in must sign over.
    await load();
  });
  whoEl.appendChild(out);
}

/** The panels, laid out once and kept. */
const PANEL_KEYS = ["strip", "activity", "engine", "callers", "headroom", "outcomes", "locks", "stages", "gauges", "hotspots", "slow", "closed"];

/** What each panel was last built from, by key. */
const drawn = new Map();

/** Put the containers in place if the body does not already hold them. */
function layout() {
  if (bodyEl.querySelector("[data-panel]")) return;
  bodyEl.replaceChildren(
    ...PANEL_KEYS.map((key) => {
      const box = el("div");
      box.dataset.panel = key;
      return box;
    }),
  );
  drawn.clear();
}

/** Empty the body and forget what was drawn. */
function resetBody() {
  bodyEl.replaceChildren();
  drawn.clear();
}

/** Build panel [key] unless [stamp] says it is already on screen. Scroll boxes keep their position. */
function fill(key, stamp, build) {
  const box = bodyEl.querySelector(`[data-panel="${key}"]`);
  if (!box || (drawn.get(key) === stamp && box.hasChildNodes())) return;
  drawn.set(key, stamp);
  const scrolled = [...box.querySelectorAll(".wrap.tall")].map((b) => b.scrollTop);
  const built = build();
  box.replaceChildren(...(built ? [built] : []));
  [...box.querySelectorAll(".wrap.tall")].forEach((b, i) => {
    if (scrolled[i]) b.scrollTop = scrolled[i];
  });
}

/** Said when the document carries no client-derived sections; an absent panel and a disabled one look alike. */
function clientSectionsCard() {
  const c = card("Not on this page", null);
  c.appendChild(
    el(
      "p",
      "why",
      "This process publishes no client-derived sections. The heaviest observers, the heaviest search terms and the slow-read log describe the people using this relay rather than the relay itself, so they are served only where an operator has asked for them.",
    ),
  );
  return c;
}

/** The sign-in prompt, the only thing an unauthenticated visitor is shown. */
function signInCard(why, session) {
  resetBody();
  shown = null;
  prev = null;
  past = [];
  footEl.replaceChildren();
  authed = false;
  const c = el("div", "card");
  c.appendChild(el("h2", null, "Administrators only"));
  c.appendChild(
    el("p", "why",
      "This page reads what the store is spending its resources on — including, where the operator has turned it on, " +
      "which observer lenses and search terms are driving the load and the text of slow queries. It is served only to " +
      "an administrator of this relay."),
  );
  if (!canSign()) {
    // The dead end, with the one thing that fixes it.
    c.appendChild(el("p", "err",
      "No Nostr extension found in this browser (window.nostr / NIP-07). Signing in needs one, because the proof is a " +
      "signature by an administrator's key — this page never sees the key itself."));
  } else {
    const b = el("button", "signin", "Sign in with your Nostr extension");
    b.addEventListener("click", async () => {
      b.disabled = true;
      b.textContent = "Waiting for your extension…";
      try {
        admin = await signIn(session);
        await load();
      } catch (e) {
        signInCard(e instanceof NotAnAdmin
          ? `That key is not an administrator of this relay (${e.pubkey ? e.pubkey.slice(0, 12) + "…" : "unknown"}). ` +
            "An operator adds it to RELAY_ADMIN_PUBKEYS."
          : String(e && e.message ? e.message : e), e instanceof SignInRequired ? e.session : session);
      }
    });
    c.appendChild(b);
  }
  if (why) c.appendChild(el("p", "foot", why));
  bodyEl.appendChild(c);
  scopeEl.textContent = "Not signed in.";
  document.title = "Eventstore pulse";
  renderWho();
}

/**
 * True while a poll is in flight; a tick during one is skipped. Two answers landing out
 * of order would leave `prev` newer than the document drawn and every rate an em dash.
 */
let polling = false;

async function load() {
  if (polling) return;
  polling = true;
  try {
    // `no-store` on the route, so every poll is a real read.
    const res = await fetchGuarded(docUrl);
    authed = true;
    if (res.status === 503) {
      scopeEl.textContent = "This process serves no metered store.";
      shown = null;
      prev = null;
      past = [];
      resetBody();
      const c = el("div", "card pending");
      c.appendChild(el("h2", null, "Nothing to measure"));
      c.appendChild(el("p", "why", "The process answering this port has no metered event store, so there are no counters to read."));
      bodyEl.appendChild(c);
      return;
    }
    render(await res.json());
  } catch (e) {
    // A session that ended is not an error: the page returns to the prompt.
    if (e instanceof SignInRequired || e instanceof NotAnAdmin) {
      // "Your session ended" only when there was one.
      const expired = authed;
      admin = null;
      authed = false;
      signInCard(
        expired && e instanceof SignInRequired ? "Your session ended. One more signature starts another." : null,
        e instanceof SignInRequired ? e.session : null,
      );
      return;
    }
    const why = String(e && e.message ? e.message : e);
    // A failed poll is not a failed page; the footer says when the numbers are from.
    if (shown) {
      const note = el("p", "err", `Could not refresh: ${why}. The numbers above are from the last successful read.`);
      note.dataset.refresh = "";
      const prior = footEl.querySelector("[data-refresh]");
      if (prior) prior.replaceWith(note);
      else footEl.appendChild(note);
      return;
    }
    scopeEl.textContent = "Could not load the pulse document.";
    resetBody();
    const c = el("div", "card");
    c.appendChild(el("p", "err", why));
    bodyEl.appendChild(c);
  } finally {
    polling = false;
  }
}

// Every explanation on this page rides a `title` attribute; no hover tooltip is wired.
load();
// Gated on being signed in, so the prompt is neither polling a route that refuses it nor
// rebuilt out from under the button while somebody is clicking it.
setInterval(() => { if (authed) load(); }, POLL_MS);
