// The whole search, written out so somebody else can argue with the order. Text rather than
// JSON, because the reader is a person or a model.

import { PAGE_SIZE, pageCount } from "./paging.js";
import { RELAY_URL } from "./shared/conn.js";
import { noteId, npub } from "./shared/nip19.js";
import { displayName, profiles } from "./shared/profiles.js";
import { effectiveSort, parseQuery } from "./shared/query.js";

/**
 * [typed] and the [filters] it became; the page's [tab], its own [sortMenu] and [spam] switch, and
 * whether nobody's trust applies ([lensless]); who is signed in ([me]) and whose [lens] ranks; the
 * results view's state [s], and [scoreOf] a pubkey under that lens.
 */
export function exportText({ typed, filters: full, tab, sortMenu, spam, lensless, me, lens, s, scoreOf }) {
  const nameOf = (k) => displayName(profiles.get(k)) || "";
  const L = [];
  L.push("SEARCH-OVER-TRUST EXPORT");
  L.push(`taken           ${new Date().toISOString()}`);
  L.push(`relay           ${RELAY_URL}`);
  L.push("");
  const q = parseQuery(typed);
  // The order the store applies, which is not always the menu's: a typed `sort:` rides through untouched.
  const sort = effectiveSort(full[0].search ?? "");
  const people = (keys) => keys.map((k) => `${npub(k)}${nameOf(k) ? `  (${nameOf(k)})` : ""}`).join(", ");
  L.push("QUERY AS CONFIGURED");
  L.push(`  typed         ${JSON.stringify(typed)}`);
  L.push(`  terms         ${JSON.stringify(q.terms)}`);
  if (q.authors.length) L.push(`  from          ${people(q.authors)}`);
  if (q.mentions.length) L.push(`  to            ${people(q.mentions)}`);
  // The other half of `to:`: an event by id, an addressable one by its coordinate.
  const cited = [...q.cites.map((id) => noteId(id)), ...q.addrs];
  if (cited.length) L.push(`  cites         ${cited.join(", ")}`);
  // A hashtag search is a union of three claims: a `t` tag, a NIP-22 comment, a NIP-32 label.
  if (q.hashtags.length) L.push(`  hashtags      ${q.hashtags.map((t) => `#${t}`).join(", ")}`);
  // The labels themselves, at their own kind: this line is not about what they name.
  if (q.labels.length) L.push(`  labels        ${q.labels.map((l) => `label:${l}`).join(", ")}  (the kind 1985 records carrying the mark)`);
  // As typed; the ids the filter carries are in the full filter lines below.
  if (q.scopes.length) L.push(`  scopes        ${q.scopes.map((s) => `${s.field}:${s.value}`).join(", ")}`);
  // An `h` tag holds only the id, so the host is not recoverable from the events.
  if (q.groups.length) L.push(`  groups        ${q.groups.map((g) => `group:${g}`).join(", ")}  (matched by id alone — any host's group with this id)`);
  const when = (at) => `${at}  (${new Date(at * 1000).toISOString()})`;
  if (q.since != null) L.push(`  since         ${when(q.since)}`);
  if (q.until != null) L.push(`  until         ${when(q.until)}`);
  L.push(`  tab           ${tab.label}${tab.kinds ? ` (kinds ${tab.kinds.join(", ")})` : " (all kinds)"}`);
  L.push(`  sort          ${sort || "(relevance — NIP-50 default)"}${sort && sort !== sortMenu ? "  (from the search box, not the Filters menu)" : ""}`);
  L.push(
    `  include spam  ${
      spam
        ? "yes — unranked authors included"
        : lensless
          ? "yes — nothing signed in and nobody picked, so this read waives a lens (the relay answers no other kind)"
          : "no — trust floor applied"
    }`,
  );
  L.push(`  signed in as  ${me ? `${nameOf(me) || "(no name)"}  ${npub(me)}` : "(anonymous — no web of trust applied)"}`);
  L.push(`  ranking as    ${lens ? `${nameOf(lens) || "(no name)"}  ${npub(lens)}` : "(nobody)"}`);
  L.push(`  search string ${full[0].search == null ? "(none — no words and no sort/spam/lens to carry, so this is a plain NIP-01 read)" : JSON.stringify(full[0].search)}`);
  // Every filter of the REQ, one per line; the label stays singular for one.
  L.push(`  full filter${full.length > 1 ? "s " : "  "} ${JSON.stringify(full[0])}`);
  for (const f of full.slice(1)) L.push(`                ${JSON.stringify(f)}`);
  L.push("");
  // Scores listed once, and kept out of the events, which stay verbatim.
  const authors = [...new Set(s.hits.map((e) => e.pubkey))];
  if (lens) {
    L.push("AUTHOR SCORES UNDER THIS LENS");
    for (const a of authors) {
      const sc = scoreOf(a);
      L.push(`  ${npub(a)}  ${sc == null ? "(no score)" : sc}  ${nameOf(a) || ""}`.trimEnd());
    }
    L.push("");
  }
  // Every page fetched, not the page on screen: an order is judged whole.
  L.push(`RESULTS  ${s.hits.length} event(s) over ${Math.max(1, pageCount(s.hits))} page(s) of ${PAGE_SIZE}, in the order the relay returned them.`);
  L.push(`On screen: page ${s.page + 1}.  ${s.exhausted ? "This is the whole answer — the relay had nothing past it." : "There may be more behind it; the pager had not reached the end."}`);
  L.push(`The first ${Math.min(PAGE_SIZE, s.hits.length)} came back in ${s.lastMs ?? "?"} ms; the pages after them were fetched separately.`);
  L.push("Verbatim, unmodified — these are the events the page is drawing from.");
  L.push("");
  L.push(JSON.stringify(s.hits, null, 2));
  L.push("");
  L.push("QUESTION FOR THE READER");
  // Under `sort:recent` the lens decides membership but not order, so the question changes.
  if (sort === "recent") {
    L.push("  This order is not a ranking: `sort:recent` asked for the search's");
    L.push("  own match set in time order, newest first, so a weak match sitting");
    L.push("  above a strong one is the answer working. What is worth challenging");
    L.push("  is MEMBERSHIP. The lens and the trust floor named above still decide");
    L.push("  who is IN this list — they have only stopped ordering it — and");
    L.push("  nothing on this page can show you who was dropped. Ask whether a");
    L.push("  timestamp is out of sequence, and whether somebody who belongs in a");
    L.push("  chronological list of these words is missing from it.");
  } else {
    L.push("  Is this order defensible? The relay ranks under the lens named above,");
    L.push("  by the author scores listed above — not by recency or text relevance");
    L.push("  alone. A result placed above another whose author scores higher, or a");
    L.push("  low-scoring author near the top, is worth challenging.");
  }
  L.push("  The events are verbatim: nothing has been trimmed or annotated.");
  return L.join("\n");
}
