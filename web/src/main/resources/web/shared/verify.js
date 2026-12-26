// Whether an event really is its author's: the shape NIP-01 gives it, its id over its own content,
// and the BIP-340 signature over that id. For events from relays other than this one, whose word is
// the only thing behind them. No WebCrypto, which a page served over plain http does not have.
// Verification only: nothing here touches a secret, so none of it needs to be constant-time.

import { HEX64 } from "./format.js";

const HEX128 = /^[0-9a-f]{128}$/;

/** The shape every renderer may assume. A stranger's relay can send any JSON at all. */
export const wellFormed = (ev) =>
  !!ev && typeof ev === "object" &&
  HEX64.test(ev.id) && HEX64.test(ev.pubkey) && HEX128.test(ev.sig) &&
  Number.isInteger(ev.kind) && ev.kind >= 0 && ev.kind <= 65535 &&
  Number.isSafeInteger(ev.created_at) && ev.created_at >= 0 &&
  typeof ev.content === "string" &&
  Array.isArray(ev.tags) && ev.tags.every((t) => Array.isArray(t) && t.every((v) => typeof v === "string"));

/** Whether [ev] is well formed, unaltered under its id, and signed by the pubkey it names. */
export const verifies = (ev) => wellFormed(ev) && idHolds(ev) && signatureHolds(ev.sig, ev.id, ev.pubkey);

const utf8 = (s) => new TextEncoder().encode(s);
const toHex = (bytes) => Array.from(bytes, (b) => b.toString(16).padStart(2, "0")).join("");
const fromHex = (hex) => Uint8Array.from(hex.match(/../g), (h) => parseInt(h, 16));

const idHolds = (ev) =>
  toHex(sha256(utf8(JSON.stringify([0, ev.pubkey, ev.created_at, ev.kind, ev.tags, ev.content])))) === ev.id;

// ---- SHA-256 (FIPS 180-4) ---------------------------------------------------

/** The first 32 bits of the fractional part of [x]. */
const frac32 = (x) => ((x - Math.floor(x)) * 2 ** 32) | 0;
const PRIMES = [];
for (let n = 2; PRIMES.length < 64; n++) if (PRIMES.every((p) => n % p)) PRIMES.push(n);
const H0 = PRIMES.slice(0, 8).map((p) => frac32(Math.sqrt(p)));
const K = PRIMES.map((p) => frac32(Math.cbrt(p)));
const rotr = (x, n) => (x >>> n) | (x << (32 - n));

export function sha256(bytes) {
  const padded = new Uint8Array(((bytes.length + 8) >> 6) * 64 + 64);
  padded.set(bytes);
  padded[bytes.length] = 0x80;
  const view = new DataView(padded.buffer);
  view.setUint32(padded.length - 8, Math.floor(bytes.length / 2 ** 29));
  view.setUint32(padded.length - 4, bytes.length << 3);
  const h = H0.slice();
  const w = new Int32Array(64);
  for (let at = 0; at < padded.length; at += 64) {
    for (let i = 0; i < 16; i++) w[i] = view.getInt32(at + i * 4);
    for (let i = 16; i < 64; i++) {
      const s0 = rotr(w[i - 15], 7) ^ rotr(w[i - 15], 18) ^ (w[i - 15] >>> 3);
      const s1 = rotr(w[i - 2], 17) ^ rotr(w[i - 2], 19) ^ (w[i - 2] >>> 10);
      w[i] = (w[i - 16] + s0 + w[i - 7] + s1) | 0;
    }
    let [a, b, c, d, e, f, g, z] = h;
    for (let i = 0; i < 64; i++) {
      const t1 = (z + (rotr(e, 6) ^ rotr(e, 11) ^ rotr(e, 25)) + ((e & f) ^ (~e & g)) + K[i] + w[i]) | 0;
      const t2 = ((rotr(a, 2) ^ rotr(a, 13) ^ rotr(a, 22)) + ((a & b) ^ (a & c) ^ (b & c))) | 0;
      [a, b, c, d, e, f, g, z] = [(t1 + t2) | 0, a, b, c, (d + t1) | 0, e, f, g];
    }
    [a, b, c, d, e, f, g, z].forEach((v, i) => { h[i] = (h[i] + v) | 0; });
  }
  const out = new DataView(new ArrayBuffer(32));
  h.forEach((v, i) => out.setInt32(i * 4, v));
  return new Uint8Array(out.buffer);
}

// ---- BIP-340 over secp256k1 -------------------------------------------------

const P = 2n ** 256n - 2n ** 32n - 977n;
const N = 0xfffffffffffffffffffffffffffffffebaaedce6af48a03bbfd25e8cd0364141n;
const G = {
  x: 0x79be667ef9dcbbac55a06295ce870b07029bfcdb2dce28d959f2815b16f81798n,
  y: 0x483ada7726a3c4655da4fbfc0e1108a8fd17b448a68554199c47d08ffb10d4b8n,
  z: 1n,
};
/** @type {(a: bigint) => bigint} */
const mod = (a) => ((a % P) + P) % P;
function pow(base, exp) {
  let out = 1n;
  for (let b = mod(base), e = exp; e > 0n; e >>= 1n, b = (b * b) % P) if (e & 1n) out = (out * b) % P;
  return out;
}

/**
 * A Jacobian point, (x/z², y/z³), so a whole multiplication costs no inversion; null is infinity.
 * @typedef {{ x: bigint, y: bigint, z: bigint } | null} Point
 */

/** @param {Point} p @returns {Point} */
function double(p) {
  if (!p) return null;
  const yy = mod(p.y * p.y);
  const s = mod(4n * p.x * yy);
  const m = mod(3n * p.x * p.x);
  const x = mod(m * m - 2n * s);
  return { x, y: mod(m * (s - x) - 8n * yy * yy), z: mod(2n * p.y * p.z) };
}
/** @param {Point} p @param {Point} q @returns {Point} */
function add(p, q) {
  if (!p) return q;
  if (!q) return p;
  const pz = mod(p.z * p.z), qz = mod(q.z * q.z);
  const u = mod(p.x * qz), s = mod(p.y * qz * q.z);
  const h = mod(q.x * pz - u), r = mod(q.y * pz * p.z - s);
  if (h === 0n) return r === 0n ? double(p) : null;
  const hh = mod(h * h), hhh = mod(h * hh), v = mod(u * hh);
  const x = mod(r * r - hhh - 2n * v);
  return { x, y: mod(r * (v - x) - s * hhh), z: mod(h * p.z * q.z) };
}

/**
 * aG + bQ, both scalars walked together.
 * @param {bigint} a @param {bigint} b @param {Point} q
 */
function combine(a, b, q) {
  const both = add(G, q);
  let out = null;
  for (let i = 255n; i >= 0n; i--) {
    out = double(out);
    const onA = (a >> i) & 1n, onB = (b >> i) & 1n;
    if (onA || onB) out = add(out, onA && onB ? both : onA ? G : q);
  }
  return out;
}

/**
 * The curve point with this x and an even y, or null where x is on no point.
 * @param {bigint} x @returns {Point}
 */
function liftX(x) {
  if (x >= P) return null;
  const c = mod(x * x * x + 7n);
  const y = pow(c, (P + 1n) / 4n);
  if (mod(y * y) !== c) return null;
  return { x, y: y & 1n ? P - y : y, z: 1n };
}

const TAG = sha256(utf8("BIP0340/challenge"));

/** Whether [sig] is [pubkey]'s BIP-340 signature over the 32 bytes [msg]; all lowercase hex. */
export function signatureHolds(sig, msg, pubkey) {
  const point = liftX(BigInt("0x" + pubkey));
  const r = BigInt("0x" + sig.slice(0, 64)), s = BigInt("0x" + sig.slice(64));
  if (!point || r >= P || s >= N) return false;
  const e = BigInt("0x" + toHex(sha256(Uint8Array.from([...TAG, ...TAG, ...fromHex(sig.slice(0, 64) + pubkey + msg)])))) % N;
  const got = combine(s, (N - e) % N, point);
  if (!got) return false;
  const zi = pow(got.z, P - 2n), zz = mod(zi * zi);
  return mod(got.x * zz) === r && (mod(got.y * zz * zi) & 1n) === 0n;
}
