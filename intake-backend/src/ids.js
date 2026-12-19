// Identifier and hashing helpers. Web Crypto only: there is no non-cryptographic
// fallback anywhere in v2. If crypto.getRandomValues or crypto.randomUUID is
// unavailable, these throw and the caller fails closed.

function requireCrypto() {
  if (!globalThis.crypto?.getRandomValues || !globalThis.crypto?.randomUUID) {
    throw new Error("web_crypto_unavailable");
  }
  return globalThis.crypto;
}

const B32 = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"; // Crockford base32

export function newReceiptId(now = new Date()) {
  const c = requireCrypto();
  const bytes = new Uint8Array(16); // 128 bits of entropy
  c.getRandomValues(bytes);
  let bits = 0, value = 0, out = "";
  for (const b of bytes) {
    value = (value << 8) | b; bits += 8;
    while (bits >= 5) { out += B32[(value >>> (bits - 5)) & 31]; bits -= 5; }
  }
  if (bits > 0) out += B32[(value << (5 - bits)) & 31];
  const day = now.toISOString().slice(0, 10).replaceAll("-", "");
  return `FFA-${day}-${out}`; // 26 base32 chars, about 130 bits
}

export function newIntentKey() { return requireCrypto().randomUUID(); }

export function isUuid(s) {
  return /^[0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i.test(String(s ?? ""));
}

async function hmacHex(secret, message) {
  const c = requireCrypto();
  const key = await c.subtle.importKey("raw", new TextEncoder().encode(secret), { name: "HMAC", hash: "SHA-256" }, false, ["sign"]);
  const sig = await c.subtle.sign("HMAC", key, new TextEncoder().encode(message));
  return [...new Uint8Array(sig)].map(b => b.toString(16).padStart(2, "0")).join("");
}

// Source addresses are never stored. What is stored is a keyed HMAC, so the
// value cannot be dictionary attacked against the IPv4 space without the
// server side secret (a Worker secret in production, a test value locally).
export function ipHmac(secret, ip) { return hmacHex(secret, "ip:" + String(ip ?? "unknown")); }

export async function sha256Hex(message) {
  const digest = await requireCrypto().subtle.digest("SHA-256", new TextEncoder().encode(message));
  return [...new Uint8Array(digest)].map(b => b.toString(16).padStart(2, "0")).join("");
}

export function dataHash(formType, data) {
  return sha256Hex(formType + "|" + JSON.stringify(data, Object.keys(data).sort()));
}
