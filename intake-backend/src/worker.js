// Cloudflare Worker entry point (provisional target, never deployed here).
// Revision 2 changes, each driven by independent review:
//   - IP_HASH_SECRET is validated: missing or short secrets are a hard
//     server error (500, nothing stored), never an empty-string HMAC key.
//   - The scheduler fails closed: with no complete provider configuration it
//     uses UnconfiguredNotifier, so rows stay pending and alertable. There
//     is no mock fallback in this wiring.
//   - Bearer material never travels in a URL. Status by key is POST with the
//     key in the body (the JS form) or a POST form (the no-JS check page).
//     The old GET /intake/by-key/:key route is removed.
//   - Every response that carries or follows bearer material, and every
//     intake response, is Cache-Control: no-store.
//   - No-JS token issuance is bounded: per-address issuance limiting on the
//     same HMAC buckets, plus bounded pruning of expired tokens on issue.
//     Recovery (status check, retry of an existing token) never passes
//     through the issuance limiter.
//   - Native result pages preserve uncertainty: only definite pre-write
//     rejections say "not saved"; ambiguous outcomes say unknown, with a
//     status check form. No page promises that a person will follow up.
//
// Expected bindings and secrets (placeholders in wrangler.toml.example):
//   DB, IP_HASH_SECRET (secret, 32+ chars), OPERATOR_TOKEN (secret,
//   prototype only), ALLOWED_ORIGINS, OPERATOR_BASE_URL,
//   RESEND_API_KEY, NOTIFY_FROM, NOTIFY_TO (provider configuration).

import { D1Store } from "./d1-store.js";
import { handleSubmission, statusByKey, receiptStatus } from "./intake.js";
import { processOutbox } from "./outbox-worker.js";
import { ResendNotifier, UnconfiguredNotifier, buildNotificationEmail } from "./notifier.js";
import { reconcileOneWindow } from "./reconcile.js";
import { renderNoJsForm, renderResultPage } from "./forms-server.js";
import { newIntentKey, sha256Hex, ipHmac } from "./ids.js";

const MAX_BODY_BYTES = 32_768;
const MAX_FIELDS = 64;
const REPEATABLE = new Set(); // the live forms have no repeated field names
const ROUTES = { "/intake/search-request": "search_request", "/intake/pilot-application": "pilot_application" };
const FORM_ROUTES = { "/intake/form/search-request": "search_request", "/intake/form/pilot-application": "pilot_application" };
const TOKEN_TTL_MS = 2 * 60 * 60 * 1000;
const TOKEN_ISSUE_LIMIT = { max: 20, windowMs: 60 * 60 * 1000 };
const NO_STORE = { "cache-control": "no-store" };

// Narrow CORS: the staged JS posts cross-origin from the site origin to the
// intake origin with a custom header (x-intake-mode), which triggers a
// preflight. Only exact allowlisted origins get CORS headers, on preflight,
// on success, and on errors; any other origin gets none, and its preflight
// is refused. Native form posts and the no-JS flow do not need CORS and are
// unaffected.
function corsHeaders(request, env) {
  const origin = request.headers.get("origin");
  if (!origin) return {};
  const allowed = String(env.ALLOWED_ORIGINS ?? "").split(",").map(s => s.trim()).filter(Boolean);
  if (!allowed.includes(origin)) return {};
  return { "access-control-allow-origin": origin, "vary": "Origin" };
}
function withCors(response, request, env) {
  const headers = corsHeaders(request, env);
  if (Object.keys(headers).length === 0) return response;
  const next = new Response(response.body, { status: response.status, statusText: response.statusText, headers: response.headers });
  for (const [k, v] of Object.entries(headers)) next.headers.set(k, v);
  return next;
}

function json(status, body, extra = {}) {
  return new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json", ...NO_STORE, ...extra } });
}
function html(status, body) {
  return new Response(body, { status, headers: { "content-type": "text/html; charset=utf-8", ...NO_STORE } });
}
function secretsOk(env) {
  return typeof env.IP_HASH_SECRET === "string" && env.IP_HASH_SECRET.length >= 32;
}
function originAllowed(request, env) {
  const origin = request.headers.get("origin");
  if (!origin) return true;
  const allowed = String(env.ALLOWED_ORIGINS ?? "").split(",").map(s => s.trim()).filter(Boolean);
  return allowed.includes(origin);
}

export async function parseFormBody(request) {
  // Every failure here is a controlled no-store outcome for THIS attempt:
  // no write is initiated on any of these paths, and callers must say
  // exactly that (an earlier attempt on the same reference, if any, stays
  // as unresolved as it was). A missing body, an unsupported content type
  // (this endpoint speaks URL-encoded only; it does not guess at other
  // encodings), and a stream that fails mid-read are all handled, never
  // thrown through the fetch handler.
  if (!request.body) return { error: "null_body", status: 400 };
  const contentType = (request.headers.get("content-type") ?? "").split(";")[0].trim().toLowerCase();
  if (contentType !== "application/x-www-form-urlencoded") return { error: "unsupported_content_type", status: 415 };
  const declared = Number(request.headers.get("content-length") ?? 0);
  if (declared > MAX_BODY_BYTES) return { error: "body_too_large", status: 413 };
  let reader;
  try { reader = request.body.getReader(); } catch { return { error: "body_read_failed", status: 400 }; }
  const chunks = []; let total = 0;
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      total += value.byteLength;
      if (total > MAX_BODY_BYTES) return { error: "body_too_large", status: 413 };
      chunks.push(value);
    }
  } catch { return { error: "body_read_failed", status: 400 }; }
  const merged = new Uint8Array(total);
  let offset = 0;
  for (const c of chunks) { merged.set(c, offset); offset += c.byteLength; }
  const params = new URLSearchParams(new TextDecoder().decode(merged));
  const entries = [...params.entries()];
  if (entries.length > MAX_FIELDS) return { error: "too_many_fields", status: 413 };
  const fields = {};
  for (const [k, v] of entries) {
    if (fields[k] === undefined) { fields[k] = v; continue; }
    if (!REPEATABLE.has(k)) return { error: "duplicate_field", field: k, status: 413 };
    if (Array.isArray(fields[k])) fields[k].push(v); else fields[k] = [fields[k], v];
  }
  return { fields };
}

function clientIp(request) {
  return request.headers.get("cf-connecting-ip") ?? request.headers.get("x-forwarded-for")?.split(",")[0]?.trim() ?? "unknown";
}

function providerConfigured(env) {
  return Boolean(env.RESEND_API_KEY && env.NOTIFY_FROM && env.NOTIFY_TO && env.OPERATOR_BASE_URL);
}

export function makeWorker({ storeFactory, notifierFactory } = {}) {
  const getStore = env => storeFactory ? storeFactory(env) : new D1Store(env.DB);
  const getNotifier = env => notifierFactory ? notifierFactory(env)
    : (providerConfigured(env)
      ? new ResendNotifier({ fetchFn: fetch, apiKey: env.RESEND_API_KEY, from: env.NOTIFY_FROM, to: env.NOTIFY_TO, operatorBaseUrl: env.OPERATOR_BASE_URL })
      : new UnconfiguredNotifier());

  async function handleFetch(request, env) {
    const url = new URL(request.url);
    const store = getStore(env);

    if (request.method === "OPTIONS" && url.pathname.startsWith("/intake/")) {
      const origin = request.headers.get("origin");
      const allowed = String(env.ALLOWED_ORIGINS ?? "").split(",").map(s => s.trim()).filter(Boolean);
      if (!origin || !allowed.includes(origin)) return new Response(null, { status: 403, headers: { ...NO_STORE } });
      return new Response(null, {
        status: 204,
        headers: {
          ...NO_STORE,
          "access-control-allow-origin": origin,
          "access-control-allow-methods": "POST",
          "access-control-allow-headers": "content-type, x-intake-mode, x-idempotency-key",
          "access-control-max-age": "600",
          "vary": "Origin",
        },
      });
    }

    if (request.method === "GET" && url.pathname === "/health") {
      return new Response(JSON.stringify({ ok: true }), { status: 200, headers: { "content-type": "application/json" } });
    }

    if (request.method === "GET" && FORM_ROUTES[url.pathname]) {
      if (!secretsOk(env)) return html(500, renderResultPage({ title: "This form is unavailable", receiptId: null, lines: ["The form service is not configured. Please email hello@foundfromabove.com."] }));
      const formType = FORM_ROUTES[url.pathname];
      const now = new Date();
      // Bounded issuance: prune a capped batch of expired tokens, then apply
      // the per-address issuance limit before writing a new token row.
      try { await store.pruneExpiredTokens(now.toISOString()); } catch { /* pruning is best effort */ }
      const windowStart = new Date(Math.floor(now.getTime() / TOKEN_ISSUE_LIMIT.windowMs) * TOKEN_ISSUE_LIMIT.windowMs).toISOString();
      const bucket = "issue:" + (await ipHmac(env.IP_HASH_SECRET, clientIp(request))) + ":" + windowStart;
      let allowed = true;
      try { allowed = await store.rateLimitAllow(bucket, windowStart, TOKEN_ISSUE_LIMIT.max); } catch { allowed = true; }
      if (!allowed) return html(429, renderResultPage({ title: "Too many form requests", receiptId: null, lines: ["Please wait a while before opening a new form. If you already submitted, use the status check or retry your existing form page: recovery is not limited."] }));
      const token = newIntentKey();
      await store.issueToken(await sha256Hex(token), formType, now.toISOString(), new Date(now.getTime() + TOKEN_TTL_MS).toISOString());
      const action = formType === "search_request" ? "/intake/search-request" : "/intake/pilot-application";
      return html(200, renderNoJsForm({ formType, token, action }));
    }

    // Status by key: POST only, key in the body, never in a URL.
    if (request.method === "POST" && url.pathname === "/intake/by-key") {
      const parsed = await parseFormBody(request);
      if (parsed.error) return withCors(json(parsed.status ?? 400, { error: parsed.error }), request, env);
      const key = parsed.fields.key ?? request.headers.get("x-idempotency-key") ?? "";
      const { key: _k, form_type: _ft, ...compareFields } = parsed.fields;
      const hasCompare = Object.keys(compareFields).length > 0;
      const r = await statusByKey({ store, key, compareFields: hasCompare ? compareFields : null });
      return withCors(json(r.status, r.body), request, env);
    }
    // No-JS status check: a POST form whose result page never puts the key
    // in a URL. The check field accepts the form reference (token) itself.
    if (request.method === "POST" && url.pathname === "/intake/check") {
      const parsed = await parseFormBody(request);
      if (parsed.error) return html(parsed.status ?? 400, renderResultPage({ title: "Check failed", receiptId: null, lines: ["That check could not be read, so nothing was checked and nothing was changed."] }));
      const r = await statusByKey({ store, key: parsed.fields.key ?? "" });
      if (r.status === 200) {
        return html(200, renderResultPage({ title: "A record exists for this reference", receiptId: r.body.receipt_id, lines: [`A submission is stored under this reference (receipt above, received ${r.body.received_at}).`, "This check does not confirm WHICH details are stored: when changed submissions or duplicated pages share a reference, the version stored first is kept, and this check cannot tell you whether that was yours.", "If your own outcome is still unresolved, do not treat this as confirmation of your details. Email hello@foundfromabove.com with this reference and ask for it to be reconciled against the stored record."] }));
      }
      return html(404, renderResultPage({ title: "No submission visible for that reference", receiptId: null, lines: [r.body.note ?? "Nothing is visible for that reference right now."] }));
    }

    if (request.method === "GET" && url.pathname.startsWith("/intake/receipt/")) {
      const r = await receiptStatus({ store, receiptId: decodeURIComponent(url.pathname.split("/").pop()) });
      return json(r.status, r.body);
    }
    if (request.method === "GET" && url.pathname.startsWith("/operator/receipts/")) {
      const auth = request.headers.get("authorization") ?? "";
      if (!env.OPERATOR_TOKEN || auth !== `Bearer ${env.OPERATOR_TOKEN}`) return json(401, { error: "unauthorized" });
      const row = await store.getByReceipt(decodeURIComponent(url.pathname.split("/").pop()));
      if (!row) return json(404, { error: "not_found" });
      return json(200, { receipt_id: row.receipt_id, form_type: row.form_type, received_at: row.received_at, key_source: row.key_source, data: row.data });
    }

    if (request.method === "POST" && ROUTES[url.pathname]) {
      if (!originAllowed(request, env)) return json(403, { error: "origin_not_allowed" });
      if (!secretsOk(env)) return withCors(json(500, { error: "server_misconfigured" }), request, env);
      const formType = ROUTES[url.pathname];
      const parsed = await parseFormBody(request);
      if (parsed.error) {
        const status = parsed.status ?? 400;
        if (request.headers.get("x-intake-mode") === "fetch") return withCors(json(status, { error: parsed.error, field: parsed.field }), request, env);
        return html(status, renderResultPage({ title: "This attempt could not be read", receiptId: null, lines: [
          "The submission could not be read (" + parsed.error + "), so nothing was saved for THIS attempt and no write was attempted.",
          "That describes this attempt only. If an earlier attempt with the same form reference timed out or seemed to fail, it remains unresolved: use the status check for that reference, or email hello@foundfromabove.com with it for reconciliation, before submitting again.",
        ] }));
      }
      const fields = parsed.fields;
      const isFetch = request.headers.get("x-intake-mode") === "fetch";
      const mode = isFetch ? "fetch" : (fields.intake_token ? "server_token" : null);
      if (!mode) {
        return html(400, renderResultPage({ title: "Use the no-JavaScript form", receiptId: null, lines: [
          "This submission was not saved, because it did not carry a submission reference and no write was attempted.",
          `Open the <a href="${formType === "search_request" ? "/intake/form/search-request" : "/intake/form/pilot-application"}">no-JavaScript form</a> and submit there. It works without JavaScript and gives you a receipt you can safely retry with.`,
        ] }));
      }
      const notifyConfig = providerConfigured(env) ? { from: env.NOTIFY_FROM, to: env.NOTIFY_TO, operatorBaseUrl: env.OPERATOR_BASE_URL } : null;
      const r = await handleSubmission({ store, formType, fields, ip: clientIp(request), ipSecret: env.IP_HASH_SECRET, mode, notifyConfig });
      if (mode === "fetch") return withCors(json(r.status, r.body), request, env);
      if (r.status === 201 || (r.status === 200 && r.body.duplicate)) {
        return html(200, renderResultPage({ title: "Thank you. Your submission is in.", receiptId: r.body.receipt_id, lines: [
          "This receipt confirms we received your submission. It is not a callback.",
          r.body.duplicate ? "This matches your earlier submission with the same details, so nothing new was created." : "Keep this number for any follow-up.",
        ] }));
      }
      if (r.status === 409) {
        return html(409, renderResultPage({ title: "A different submission is stored under this reference", receiptId: r.body.receipt_id, lines: [
          "The details in this attempt were not saved. A submission with different details already holds this reference: whichever payload was stored first is the one kept.",
          "That stored submission is not necessarily yours, and it is not necessarily the earliest attempt: a different payload or a duplicated copy of the form can win the first commit, and an earlier attempt can commit late or not at all. This page cannot tell you whose details are stored.",
          "Do not start a new submission yet. First, email hello@foundfromabove.com with this reference and ask for the stored record to be reconciled against your details. Resubmitting with exactly the same details as the STORED record would show its receipt, but you cannot know from here whether your details are the stored ones.",
        ] }));
      }
      if (r.status === 410) {
        // Token expired across a possibly ambiguous retry. The page offers a
        // status check form (POST, key in the body) for THIS token, and does
        // not tell the person to just start over.
        return html(410, renderResultPage({ title: "This form reference has expired", receiptId: null, lines: [
          "If you already submitted with this reference, that submission may still be saved or may still arrive: expiry does not prove it was lost.",
          `<form action="/intake/check" method="POST"><input type="hidden" name="key" value="${String(fields.intake_token).replace(/"/g, "&quot;")}"><button type="submit">Check this reference</button></form>`,
          "A negative check, even after waiting, does not prove the earlier attempt was lost: a timed-out write can still commit. The safe path is reconciliation, not a fresh start: note this reference, email hello@foundfromabove.com with it, and ask for the reference to be checked against the stored records before submitting anything new.",
          "If you do submit a fresh form as well, mention both references when you are contacted, so the two can be reconciled instead of treated as separate requests.",
        ] }));
      }
      if (r.status === 422) {
        return html(422, renderResultPage({ title: "Some details were not accepted", receiptId: null, lines: [
          "This attempt was refused before any write, because " + (r.body.errors ?? []).join(", ") + ", so this attempt saved nothing.",
          "That describes this attempt only. If an earlier attempt with this same form reference timed out or seemed to fail, it may still be saved or may still arrive. Whichever version is STORED first under the reference is kept: that is not necessarily the earliest attempt, since an earlier attempt can commit late or not at all, and a corrected resubmission can commit first. Resubmitting with the same details as the stored version returns its receipt; different details are refused as a conflict.",
          "When in doubt, use the status check for this reference before resubmitting.",
        ] }));
      }
      if (r.status === 429) {
        return html(429, renderResultPage({ title: "Too many submissions", receiptId: null, lines: [
          "Nothing new was saved. If you were retrying an earlier submission, wait and resubmit with exactly the same details: recovery of an existing receipt is not blocked by this limit.",
        ] }));
      }
      // Every remaining outcome (503s, unexpected errors) is ambiguous for a
      // native retry: never state that nothing was saved.
      return html(r.status >= 500 ? r.status : 503, renderResultPage({ title: "We could not confirm your submission", receiptId: null, lines: [
        "The result is unknown, not lost: it may have been saved.",
        "Do not submit different details. Resubmit from this same form page with the same details and you will either see the original receipt or a confirmed save, or use the status check on the form page.",
        "You can also email hello@foundfromabove.com and mention that your submission result was unknown.",
      ] }));
    }

    return json(404, { error: "not_found" });
  }

  async function handleScheduled(event, env) {
    const store = getStore(env);
    if (event.cron === "*/2 * * * *") {
      const freeze = providerConfigured(env)
        ? { freezeConfig: { from: env.NOTIFY_FROM, to: env.NOTIFY_TO, operatorBaseUrl: env.OPERATOR_BASE_URL },
            buildEmail: (payload, cfg) => buildNotificationEmail(payload, cfg),
            hashEmail: async (email) => sha256Hex(JSON.stringify(email)) }
        : {};
      const out = await processOutbox({ store, notifier: getNotifier(env), workerId: `cron-${event.scheduledTime}`, ...freeze });
      await store.setState("hb_outbox", new Date(event.scheduledTime).toISOString());
      return out;
    }
    if (event.cron === "17 * * * *") {
      const now = new Date(event.scheduledTime);
      try { await store.pruneRateLimits(new Date(now.getTime() - 2 * 60 * 60 * 1000).toISOString()); } catch { /* best effort, bounded */ }
      try { await store.pruneExpiredTokens(now.toISOString()); } catch { /* best effort, bounded */ }
      return reconcileOneWindow({ store, now });
    }
    return { ignored: true };
  }

  return { fetch: handleFetch, scheduled: handleScheduled };
}

export default makeWorker();
