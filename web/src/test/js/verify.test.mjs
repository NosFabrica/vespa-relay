// The page's own check on an event from a stranger's relay: BIP-340's published vectors, SHA-256
// against node's, and events signed by the repo's signer and then tampered with.
import assert from "node:assert/strict";
import { createHash, randomBytes } from "node:crypto";

const { verifies, wellFormed, sha256, signatureHolds } = await import(new URL("../../main/resources/web/shared/verify.js", import.meta.url));
const { event, keypair } = await import(new URL("../../../../relay/tools/nostr-sign.mjs", import.meta.url));

// Every length across the padding boundaries, and one of several blocks.
for (const n of [...Array(130).keys(), 5000]) {
  const b = randomBytes(n);
  assert.equal(Buffer.from(sha256(b)).toString("hex"), createHash("sha256").update(b).digest("hex"), `sha256 of ${n} bytes`);
}

// bips/bip-0340/test-vectors.csv: indices 0 and 1 verify, 5 names a pubkey that is on no point.
const v = (sig, msg, pub) => signatureHolds(sig.toLowerCase(), msg.toLowerCase(), pub.toLowerCase());
const V0 = ["E907831F80848D1069A5371B402410364BDF1C5F8307B0084C55F1CE2DCA821525F66A4A85EA8B71E482A74F382D2CE5EBEEE8FDB2172F477DF4900D310536C0",
  "0".repeat(64), "F9308A019258C31049344F85F89D5229B531C845836F99B08601F113BCE036F9"];
const V1 = ["6896BD60EEAE296DB48A229FF71DFE071BDE413E6D43F917DC8DCF8C78DE33418906D11AC976ABCCB20B091292BFF4EA897EFCB639EA871CFA95F6DE339E4B0A",
  "243F6A8885A308D313198A2E03707344A4093822299F31D0082EFA98EC4E6C89", "DFF1D77F2A671C5F36183726DB2341BE58FEAE1DA2DECED843240F7B502BA659"];
assert.equal(v(...V0), true);
assert.equal(v(...V1), true);
assert.equal(v(V1[0], V1[1], "EEFDEA4CDB677750A420FEE807EACF21EB9898AE79B9768766E4FAA04A2D4A34"), false, "a pubkey that is on no point");
assert.equal(v(V1[0], V0[1], V1[2]), false, "another message");
const N = 0xfffffffffffffffffffffffffffffffebaaedce6af48a03bbfd25e8cd0364141n;
const negated = (N - BigInt("0x" + V1[0].slice(64))).toString(16).padStart(64, "0");
assert.equal(v(V1[0].slice(0, 64) + negated, V1[1], V1[2]), false, "s negated");
assert.equal(v(V1[0].slice(0, 64) + "f".repeat(64), V1[1], V1[2]), false, "s past the order");
assert.equal(v("f".repeat(64) + V1[0].slice(64), V1[1], V1[2]), false, "r past the field");

const alice = keypair(), mallory = keypair();
for (let i = 0; i < 20; i++) {
  const ev = event(keypair(), 1, [["t", "zürich"], ["d", ""]], `line\n"quoted" \\ ✓ ${i}`);
  assert.equal(verifies(ev), true, "a signed event verifies");
  const flip = (s) => (s[7] === "0" ? "1" : "0");
  assert.equal(verifies({ ...ev, sig: ev.sig.slice(0, 7) + flip(ev.sig) + ev.sig.slice(8) }), false);
}
const real = event(alice, 1, [], "mine");
assert.equal(verifies({ ...real, content: "tampered" }), false, "content altered under a real id");
assert.equal(verifies({ ...real, pubkey: mallory.pub }), false, "an author swapped under a real id");
const theirs = event(mallory, 1, [], "send funds");
const id = createHash("sha256").update(JSON.stringify([0, alice.pub, theirs.created_at, 1, [], "send funds"])).digest("hex");
assert.equal(verifies({ ...theirs, pubkey: alice.pub, id }), false, "an id recomputed for the victim still lacks their signature");

for (const [what, bad] of [
  ["a numeric content", { content: 5 }], ["a null content", { content: null }], ["tags that are not lists", { tags: ["e"] }],
  ["a tag holding a number", { tags: [["e", 5]] }], ["no tags", { tags: undefined }], ["a string kind", { kind: "1" }],
  ["a fractional time", { created_at: 1.5 }], ["a short sig", { sig: "00" }], ["no id", { id: undefined }], ["an upper-case pubkey", { pubkey: "A".repeat(64) }],
]) assert.equal(wellFormed({ ...real, ...bad }), false, what);
for (const junk of [null, 5, "x", []]) assert.equal(verifies(junk), false);

const t0 = performance.now();
for (let i = 0; i < 10; i++) verifies(real);
console.log(`verify: a stranger's event is checked in the page, about ${((performance.now() - t0) / 10).toFixed(1)} ms each`);
