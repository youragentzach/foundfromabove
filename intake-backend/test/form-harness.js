// Dependency-free fake-DOM harness for the staged forms' ACTUAL inline
// scripts. It extracts the largest inline <script> from a staged form
// file, builds a minimal DOM from that file's real form markup (field
// names, types, and the submit button are parsed, not retyped), and runs
// the script in a Node vm context with fake sessionStorage, fetch,
// BroadcastChannel, and timers.
//
// WHAT THIS IS AND IS NOT: it executes the real inline code and asserts
// real effects (storage contents, panel HTML, fetch calls, button
// state). It is NOT a browser: there is no layout, no real HTML parsing
// of panel content beyond id extraction, no event bubbling, and no
// guarantee that browser APIs behave identically. Real-browser
// verification remains a production blocker (LIMITATIONS.md item 14).

import { readFileSync } from "node:fs";
import vm from "node:vm";
import { randomUUID } from "node:crypto";

export function extractInlineScript(html) {
  const scripts = [...html.matchAll(/<script>([\s\S]*?)<\/script>/g)].map(m => m[1]);
  const main = scripts.find(s => s.includes("data-intake-form"));
  if (!main) throw new Error("intake script not found");
  return main;
}

function parseForm(html) {
  const formMatch = html.match(/<form[^>]*data-intake-form="([^"]+)"[^>]*>/);
  const kind = formMatch[1];
  const action = html.match(/<form[^>]*action="([^"]+)"/)[1];
  const formHtml = html.slice(html.indexOf("<form"), html.indexOf("</form>"));
  const fields = [];
  for (const m of formHtml.matchAll(/<(input|select|textarea)\b[^>]*>/g)) {
    const tag = m[0];
    const name = tag.match(/name="([^"]+)"/)?.[1];
    if (!name) continue;
    const type = tag.match(/type="([^"]+)"/)?.[1] ?? (m[1] === "input" ? "text" : m[1]);
    fields.push({
      name, type, tag: m[1],
      value: tag.match(/value="([^"]*)"/)?.[1] ?? "",
      checked: /\bchecked\b/.test(tag),
      options: m[1] === "select" ? [...formHtml.slice(m.index, formHtml.indexOf("</select>", m.index)).matchAll(/<option[^>]*value="([^"]*)"/g)].map(o => o[1]) : null,
    });
  }
  return { kind, action, fields };
}

class FakeEl {
  constructor(tag, doc) {
    this.tagName = tag.toUpperCase();
    this._doc = doc;
    this._listeners = {};
    this.disabled = false;
    this.value = "";
    this.textContent = "";
    this.classList = { add() {}, remove() {} };
    this._innerHTML = "";
  }
  set innerHTML(html) {
    // Replacing innerHTML destroys the previous children: ids that are
    // not in the new markup must stop resolving, exactly as in a DOM.
    for (const id of this._materialized ?? []) {
      if (!html.includes(`id="${id}"`)) this._doc.unregister(id);
    }
    this._innerHTML = html;
    // Panel buttons exist only as markup; materialize stubs for any
    // ffa-* ids so getElementById and click wiring behave like a DOM.
    this._materialized = [];
    for (const m of html.matchAll(/id="(ffa-[a-z-]+)"/g)) {
      const el = new FakeEl("button", this._doc);
      this._doc.register(m[1], el);
      this._materialized.push(m[1]);
    }
  }
  get innerHTML() { return this._innerHTML; }
  addEventListener(type, fn) { (this._listeners[type] ??= []).push(fn); }
  scrollIntoView() {}
  click() { for (const fn of this._listeners.click ?? []) fn({ preventDefault() {} }); }
}

class FakeFormData {
  constructor(form) { this._form = form; }
  *[Symbol.iterator]() {
    for (const f of this._form._fields) {
      if (f.type === "checkbox" && !f.checked) continue;
      yield [f.name, f.value];
    }
  }
}

export class FakeBroadcastChannel {
  static bus = new Map(); // name -> Set of channels
  static queue = []; // pending deliveries; browsers deliver asynchronously
  constructor(name) {
    this.name = name;
    this.onmessage = null;
    if (!FakeBroadcastChannel.bus.has(name)) FakeBroadcastChannel.bus.set(name, new Set());
    FakeBroadcastChannel.bus.get(name).add(this);
  }
  postMessage(data) {
    for (const ch of FakeBroadcastChannel.bus.get(this.name)) {
      if (ch !== this) FakeBroadcastChannel.queue.push({ ch, data });
    }
  }
  static drain() {
    while (FakeBroadcastChannel.queue.length) {
      const { ch, data } = FakeBroadcastChannel.queue.shift();
      if (ch.onmessage) ch.onmessage({ data });
    }
  }
}

export function loadForm(filePath, { storage = new Map(), fetchHandler, broadcast = false } = {}) {
  const html = readFileSync(filePath, "utf8");
  const script = extractInlineScript(html);
  const { kind, action, fields } = parseForm(html);

  const registry = new Map();
  const doc = {
    register(id, el) { registry.set(id, el); },
    unregister(id) { registry.delete(id); },
    getElementById(id) { return registry.get(id) ?? null; },
    querySelector(sel) { return sel.startsWith("form") ? form : null; },
  };
  const form = new FakeEl("form", doc);
  form._fields = fields.map(f => ({ ...f }));
  form.action = action;
  form.getAttribute = (n) => (n === "data-intake-form" ? kind : null);
  const btn = new FakeEl("button", doc);
  const keyInput = form._fields.find(f => f.name === "submission_id");
  const keyEl = new FakeEl("input", doc);
  Object.defineProperty(keyEl, "value", {
    get() { return keyInput.value; },
    set(v) { keyInput.value = v; },
  });
  form.querySelector = (sel) => {
    if (sel.includes("submit")) return btn;
    if (sel.includes("submission_id")) return keyEl;
    return null;
  };
  form.requestSubmit = () => { for (const fn of form._listeners.submit ?? []) fn({ preventDefault() {} }); };
  const thanks = new FakeEl("div", doc);
  doc.register("thanks", thanks);

  const sessionStorage = {
    getItem: (k) => (storage.has(k) ? storage.get(k) : null),
    setItem: (k, v) => storage.set(k, String(v)),
    removeItem: (k) => storage.delete(k),
  };
  const calls = [];
  const fetchFn = async (url, init = {}) => {
    const body = init.body instanceof URLSearchParams ? init.body.toString() : String(init.body ?? "");
    calls.push({ url: String(url), method: init.method ?? "GET", headers: init.headers ?? {}, body });
    const r = await fetchHandler({ url: String(url), body, headers: init.headers ?? {} });
    return { status: r.status, json: async () => r.body };
  };
  const gtagCalls = [];
  const sandbox = {
    console, URLSearchParams, AbortController, setTimeout, clearTimeout,
    document: doc, sessionStorage,
    crypto: { randomUUID },
    fetch: fetchFn,
    FormData: FakeFormData,
    gtag: (...a) => gtagCalls.push(a),
  };
  sandbox.window = sandbox;
  if (broadcast) sandbox.BroadcastChannel = FakeBroadcastChannel;
  vm.createContext(sandbox);
  vm.runInContext(script, sandbox);

  const flush = async () => { for (let i = 0; i < 6; i++) { await new Promise(r => setImmediate(r)); FakeBroadcastChannel.drain(); } };
  return {
    kind, form, btn, thanks, storage, calls, gtagCalls, flush,
    K: { id: `ffa_v2_submission_id_${kind}`, pend: `ffa_v2_pending_${kind}`, tab: `ffa_v2_tab_${kind}` },
    pending() { const raw = storage.get(`ffa_v2_pending_${kind}`); return raw ? JSON.parse(raw) : null; },
    key() { return storage.get(`ffa_v2_submission_id_${kind}`); },
    setField(name, value) { const f = form._fields.find(x => x.name === name); if (!f) throw new Error(`no field ${name}`); f.value = value; },
    checkField(name, checked = true) { const f = form._fields.find(x => x.name === name); if (!f) throw new Error(`no field ${name}`); f.checked = checked; },
    async submit() { form.requestSubmit(); await flush(); },
    async click(id) { const el = doc.getElementById(id); if (!el) throw new Error(`no element #${id} in panel`); el.click(); await flush(); },
    panelHtml() { return thanks.innerHTML; },
  };
}
