// The search box's language has a second reader: the Relay MCP's Kotlin port
// (relay/…/mcp/SearchBox.kt) compiles an agent's query into the same filters the page sends.
// This suite writes and checks the fixture both are held to: query.js must still produce every
// recorded answer (the filters, and the sort effectiveSort reads), and SearchBoxParityTest asserts the port does. Days are read in UTC on both
// sides. After a deliberate change to query.js, regenerate with
//   node web/src/test/js/queryparity.test.mjs --write
// and the Kotlin test then says whether the port still agrees.
import assert from "assert";
import { readFileSync, writeFileSync } from "fs";

process.env.TZ = "UTC";

const { buildFilters, effectiveSort } = await import(new URL("../../main/resources/web/shared/query.js", import.meta.url));
const { noteId, nevent, naddr } = await import(new URL("../../main/resources/web/shared/nip19.js", import.meta.url));

const FIXTURE = new URL("fixtures/query-parity.json", import.meta.url);

const HEX_A = "a".repeat(64);
const HEX_B = "b".repeat(64);
const A = "npub1424242424242424242424242424242424242424242424242424qamrcaj";
const B = "npub1hwamhwamhwamhwamhwamhwamhwamhwamhwamhwamhwamhwamhwasxw04hu";
const BROKEN = A.slice(0, -1) + "q";
const NOTE = noteId(HEX_A);
const NEVENT = nevent(HEX_B, { author: HEX_A, kind: 1, relays: ["wss://relay.example"] });
const NADDR = naddr(`30023:${HEX_B}:my-article`);
const NADDR_EMPTY_D = naddr(`10002:${HEX_A}:`);
const OBSERVER = "c".repeat(64);

/** [text, kinds, limit]: each a question an agent or a person might type. */
const CASES = [
  ["bitcoin", null, 20],
  ["", null, 20],
  ["   ", [1], 20],
  ['"exact phrase" -excluded words', null, 50],
  [`from:${A} lora`, null, 20],
  [`FROM:${A} To:${B}`, [1], 20],
  [`to:${A}`, [1, 7], 100],
  [A, null, 20],
  [`from:${BROKEN} lora`, null, 20],
  [`hi from:${A}!`, null, 20],
  [`to:${NOTE} replies`, [1], 20],
  [`to:${NEVENT}`, null, 20],
  [`to:${NADDR} comments`, [1111], 20],
  [`to:${NADDR_EMPTY_D}`, null, 20],
  [`to:${NOTE.slice(0, -1)}q`, null, 20],
  ["since:2026-01-01 until:2026-01-31 nostr", [1], 500],
  ["since:2026-02-31 bad day", null, 20],
  ["since:2026-01-01 since:2026-03-01 until:2026-12-31 until:2026-06-30", null, 20],
  ["since:2024-02-29", null, 20],
  ["since:0099-01-01 until:0001-12-31 years before 100", null, 20],
  ["#bitcoin", null, 20],
  ["#Bitcoin #nostr", [1], 40],
  ["#bitcoin.", null, 20],
  ["#--- not a tag", null, 20],
  ["#café #日本語 #a-b- #🏳️‍🌈x", null, 20],
  ["foo#notatag (#tag) x", [1], 20],
  ["#bitcoin -#nostr", null, 20],
  ["-#a -#b #c x-#d - #e", null, 20],
  ["#bitcoin", [30023], 20],
  ["#bitcoin", [1111, 1], 7],
  ["label:review/app", null, 20],
  ["label:en label:en", [1], 20],
  ["group:General", null, 20],
  ["group:general group:General", null, 3],
  ["site:example.com/Path/", null, 20],
  ["site:https://Example.COM/a#frag", null, 20],
  ["site:#top", null, 20],
  ["isbn:978-3-16-148410-0", null, 20],
  ["geo:9Q8YY", null, 20],
  ["isan:0000-0000-3A8D-0000-Z-0000-0000-6", null, 20],
  ["doi:10.1000/XYZ123.", null, 20],
  ["podcast:guid:ABC-123", null, 20],
  ["podcast:item:guid:XyZ", null, 20],
  ["podcast:publisher:Some-Pub", null, 20],
  ["podcast:publisher:guid:abc", null, 20],
  ["#podcasting site:fountain.fm", [1111], 20],
  [`nostr observer:${OBSERVER}`, [1], 20],
  [`nostr observer:${A}`, null, 20],
  ["include:spam sort:recent", null, 20],
  ["sort:rank filter:rank:gte:10 coffee", [1], 20],
  ["kind:30023 long reads", null, 20],
  ["a , ; b . c", null, 20],
  ["tabs\tand\u00a0nbsp em", null, 20],
  [`from:${A}\u00a0to:${B}`, null, 20],
  ["e-mail me @ bob", null, 20],
  ["https://example.com/to:npub", null, 20],
  [`#bitcoin from:${A} since:2025-06-01 label:x group:g site:a.b`, [1], 30],
  ["coffee sort:recent sort:rank", null, 20],
  ['"sort:recent" coffee', null, 20],
  ['coffee sort:recent "unclosed sort:rank', null, 20],
  ['a"b"sort:text c sort:', null, 20],
];

const answers = CASES.map(([text, kinds, limit]) => ({
  text,
  kinds,
  limit,
  filters: buildFilters(text, { kinds, limit }),
  sort: effectiveSort(text),
}));

if (process.argv.includes("--write")) {
  writeFileSync(FIXTURE, JSON.stringify(answers, null, 1) + "\n");
  console.log(`queryparity: wrote ${answers.length} cases`);
} else {
  const recorded = JSON.parse(readFileSync(FIXTURE, "utf8"));
  assert.strictEqual(recorded.length, answers.length, "the fixture holds every case; regenerate it with --write after adding one");
  answers.forEach((a, i) => assert.deepStrictEqual(a, recorded[i], `query.js no longer answers case ${i} (${JSON.stringify(a.text)}) as recorded`));
  console.log(`queryparity: ${answers.length} cases match the fixture`);
}
