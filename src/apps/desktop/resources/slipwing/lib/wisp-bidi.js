'use strict';

/**
 * Wisp: the WebDriver BiDi engine. Speaks W3C WebDriver BiDi over Node 22's own
 * WebSocket to a loopback browser endpoint (for example a launched Camoufox),
 * with no npm dependency and no Python. It reuses the browser's tabs, navigates,
 * evaluates page scripts, takes screenshots, keeps media from loading, taps
 * JSON responses off the network, and exports cookies for lightweight HTTP.
 */

const { setTimeout, clearTimeout } = require('node:timers');
const { setTimeout: delay } = require('node:timers/promises');

const IDLE_ENV_KEY = 'FLINT_WISP_IDLE_TIMEOUT_MS';
const DEFAULT_IDLE_MS = 180000;
const CONNECT_TIMEOUT_MS = 15000;
const COMMAND_TIMEOUT_MS = 30000;
const TAP_DEFAULT_LIMIT = 200;
const TAP_MAX_LIMIT = 1000;
const BODY_LIMIT = 1024 * 1024;
/** Requests the data_only policy refuses to let the page load (media, fonts, known stats and ad hosts). */
const BLOCKED_URL = new RegExp('(' + [
  '\\.(png|jpe?g|gif|webp|avif|bmp|svg|ico|tiff?|mp4|m4v|webm|mkv|mov|avi|mp3|ogg|wav|flac|aac|woff2?|ttf|otf|eot)(\\?|#|$)',
  'google-analytics\\.com', 'googletagmanager\\.com', 'googlesyndication\\.com', 'doubleclick\\.net',
  'connect\\.facebook\\.(com|net)', 'hotjar\\.com', 'clarity\\.ms', 'sentry\\.io', 'umeng\\.com',
  'cnzz\\.com', 'hm\\.baidu\\.com', 'growingio\\.com', 'scorecardresearch\\.com', 'quantserve\\.com',
].join('|') + ')', 'i');

/**
 * Validates and normalizes a Wisp BiDi address. Only loopback WebSocket
 * endpoints are allowed: `ws://127.0.0.1:PORT/session`, `ws://localhost:PORT/session`
 * or `ws://[::1]:PORT/session`. The words `bidi`, `wisp` and `camoufox` stand for
 * the address in FLINT_WISP_BIDI_URL.
 */
function parseWispUrl(raw, env = process.env) {
  const value = String(raw ?? '').trim();
  if (!value) throw new Error('A Wisp BiDi address is required: ws://127.0.0.1:PORT/session.');
  if (/^(bidi|wisp|camoufox)$/i.test(value)) {
    const fromEnv = String(env.FLINT_WISP_BIDI_URL ?? '').trim();
    if (!fromEnv) throw new Error('FLINT_WISP_BIDI_URL is not set, so "' + value + '" names no Wisp engine.');
    return parseWispUrl(fromEnv, env);
  }
  if (!/^wss?:\/\//i.test(value)) throw new Error('"' + value + '" is not a Wisp BiDi address. Expected ws://127.0.0.1:PORT/session.');
  let url;
  try { url = new URL(value); } catch { throw new Error('"' + value + '" is not a valid address.'); }
  if (url.username || url.password) throw new Error('A Wisp BiDi address must not contain credentials.');
  const host = url.hostname.toLowerCase();
  const loopback = host === 'localhost' || host === '[::1]' || host === '::1'
    || /^127\.\d{1,3}\.\d{1,3}\.\d{1,3}$/.test(host);
  if (!loopback) throw new Error('A Wisp BiDi address must target a loopback host (127.0.0.0/8, localhost or [::1]), not "' + host + '".');
  if (!url.port) throw new Error('A Wisp BiDi address needs an explicit port: ws://127.0.0.1:PORT/session.');
  if (url.pathname !== '/session') throw new Error('A Wisp BiDi address ends in /session: ws://127.0.0.1:' + url.port + '/session.');
  if (url.search || url.hash) throw new Error('A Wisp BiDi address takes no query or fragment.');
  return url.href;
}

/** The idle time after which a browser connection closes itself; 0 keeps it open. */
function idleTimeoutMs(env = process.env) {
  const text = String(env[IDLE_ENV_KEY] ?? '').trim();
  if (!text) return DEFAULT_IDLE_MS;
  const raw = Number(text);
  return Number.isFinite(raw) && raw >= 0 ? raw : DEFAULT_IDLE_MS;
}

/** The Wisp address the environment opts into, or undefined. */
function wispUrlFromEnv(env = process.env) {
  const url = String(env.FLINT_WISP_BIDI_URL ?? '').trim();
  return url ? parseWispUrl(url, env) : undefined;
}

/** Reads the persisted web route file, or undefined when absent or malformed. */
function readSavedWebRoute(home = process.env.AGENT_DESKTOP_HOME) {
  const { readFileSync } = require('node:fs');
  const file = (home ?? require('node:os').homedir() + '/.agent-desktop') + '-web-route.json';
  let route;
  try { route = JSON.parse(readFileSync(file, 'utf8')); } catch { return undefined; }
  return route && typeof route === 'object' ? route : undefined;
}

/** The Wisp address saved by `connect`, when the saved route is a Wisp route. */
function savedWispRoute(home = process.env.AGENT_DESKTOP_HOME) {
  const route = readSavedWebRoute(home);
  if (route?.engine !== 'wisp' || !route.bidi) return undefined;
  try { return parseWispUrl(route.bidi); } catch { return undefined; }
}

/** The Wisp address the saved route or environment selects, or undefined on the Chrome/Edge channel.
 * - A dynamically saved Wisp route wins over a boot-time FLINT_WISP_BIDI_URL env var so
 *   switching profiles or relaunching Camoufox on a new port takes effect immediately.
 * - An explicitly saved Chrome/Edge route (`flags` without `engine: "wisp"`) suppresses the
 *   ambient FLINT_WISP_BIDI_URL fallback so subsequent web.open/web.read stay on Chrome/Edge.
 * - Without a saved route (or after disconnect), FLINT_WISP_BIDI_URL still applies. */
function resolveWispUrl(env = process.env, { ignoreNonWispRoute = false } = {}) {
  const route = readSavedWebRoute(env?.AGENT_DESKTOP_HOME);
  if (route?.engine === 'wisp') {
    if (route.bidi) {
      try { return parseWispUrl(route.bidi); } catch { /* 损坏的 Wisp 路由回退尝试环境变量 */ }
    }
    return wispUrlFromEnv(env);
  }
  if (!ignoreNonWispRoute && route && Array.isArray(route.flags)) {
    return undefined;
  }
  return wispUrlFromEnv(env);
}

/** Turns a BiDi RemoteValue into a plain JavaScript value. Values a page cannot return as data come back as undefined. */
function fromRemoteValue(value) {
  if (!value || typeof value !== 'object') return value;
  switch (value.type) {
    case 'undefined': return undefined;
    case 'null': return null;
    case 'string': case 'boolean': return value.value;
    case 'number': return value.special === 'nan' ? NaN : value.special === 'infinity' ? Infinity
      : value.special === '-infinity' ? -Infinity : value.value;
    case 'bigint': case 'date': case 'regexp': return value.value;
    case 'array': return (value.value ?? []).map(fromRemoteValue);
    case 'object': return Object.fromEntries((value.value ?? []).map(([key, item]) => [key, fromRemoteValue(item)]));
    case 'success': case 'exception': return fromRemoteValue(value.result ?? value.exception);
    default: return undefined;
  }
}

function toRemoteValue(value) {
  if (value === undefined) return { type: 'undefined' };
  if (value === null) return { type: 'null' };
  switch (typeof value) {
    case 'string': return { type: 'string', value };
    case 'number': return { type: 'number', value };
    case 'boolean': return { type: 'boolean', value };
    case 'object':
      if (Array.isArray(value)) return { type: 'array', value: value.map(toRemoteValue) };
      return {
        type: 'object',
        value: Object.entries(value)
          .filter(([, v]) => v !== undefined)
          .map(([k, v]) => [k, toRemoteValue(v)]),
      };
    default: throw new Error('Wisp arguments must be JSON data, not ' + typeof value + '.');
  }
}

const TRANSIENT_NAV_ERR = /unknown (?:bidi )?error|ns_binding_aborted|navigation (?:failed|aborted)|no such frame|browsing context.*discarded|target.*detached/i;
const SESSION_BUSY_ERR = /maximum number of active sessions|session already started/i;

/** Formats both W3C WebDriver BiDi error frames (`{ error: "code", message: "detail" }`) and legacy `{ error: { message } }` objects. */
function formatBiDiError(message) {
  const err = message?.error;
  const topMsg = typeof message?.message === 'string' && message.message.trim() ? message.message.trim() : '';
  if (typeof err === 'string' && err.trim()) {
    const code = err.trim();
    return topMsg && topMsg !== code ? `${code}: ${topMsg}` : code;
  }
  if (err && typeof err === 'object') {
    const nested = typeof err.message === 'string' && err.message.trim()
      ? err.message.trim()
      : (typeof err.error === 'string' && err.error.trim() ? err.error.trim() : '');
    if (nested) return nested;
  }
  return topMsg || 'unknown BiDi error';
}

/** A BiDi exception thrown from the page, or a transport failure. */
function bidiError(details) {
  const text = [details?.exception?.description, details?.text, details?.message].find(Boolean) ?? 'The page refused the script.';
  return new Error(String(text).split('\n')[0]);
}

/** One browser connection. Commands share it; an idle one closes itself and the next command reconnects. */
class WispBiDi {
  constructor({ url, idleTimeoutMs: idle = DEFAULT_IDLE_MS, connectTimeoutMs = CONNECT_TIMEOUT_MS, commandTimeoutMs = COMMAND_TIMEOUT_MS } = {}) {
    this.url = parseWispUrl(url);
    this.idleTimeoutMs = idle;
    this.connectTimeoutMs = connectTimeoutMs;
    this.commandTimeoutMs = commandTimeoutMs;
    this.sessionId = undefined;
    this.context = undefined;
    this.resourcePolicy = 'all';
    this.tap = { on: false, patterns: [], limit: TAP_DEFAULT_LIMIT, entries: [], dropped: 0, seq: 0 };
    this.closed = false;
    this.#listeners = new Map();
    this.#pending = new Map();
    this.#intercepts = [];
    this.#nextId = 0;
  }

  #socket; #idleTimer; #nextId; #pending; #listeners; #intercepts; #subscribed; #connecting;

  /** Connects (or reconnects), opens the BiDi session and picks the tab to work in. */
  async ensure() {
    if (this.closed) throw new Error('The Wisp engine connection was closed and cannot be reused.');
    if (this.#socket && this.sessionId) { this.#touch(); return this.info(); }
    if (this.#connecting) return this.#connecting;
    const connecting = (async () => {
      await this.#open();
      try {
        const { sessionId } = await this.send('session.new', { capabilities: { alwaysMatch: { acceptInsecureCerts: true } } });
        this.sessionId = sessionId;
        this.#subscribed = await this.send('session.subscribe', { events: ['network.beforeRequestSent', 'network.responseCompleted'] }).then(() => true, () => false);
        const { contexts } = await this.send('browsingContext.getTree', { maxDepth: 1 });
        const tabs = contexts ?? [];
        this.context = tabs[0]?.context ?? (await this.send('browsingContext.create', { type: 'tab', url: 'about:blank' })).context;
        if (this.resourcePolicy === 'data_only') await this.#applyPolicy('data_only').catch(() => {});
        this.#touch();
        return this.info(tabs.length);
      } catch (err) {
        await this.close().catch(() => {});
        throw err;
      }
    })();
    this.#connecting = connecting;
    try {
      return await connecting;
    } finally {
      if (this.#connecting === connecting) this.#connecting = undefined;
    }
  }

  /** Connection facts for a connect receipt: which tab is bound and how many exist. */
  info(tabs) {
    return { url: this.url, sessionId: this.sessionId, context: this.context, engine: 'wisp', ...(tabs === undefined ? {} : { tabs }) };
  }

  async tabList() {
    await this.ensure();
    const { contexts } = await this.send('browsingContext.getTree', { maxDepth: 1 });
    return (contexts ?? []).map(({ context, url, children }) => ({ context, url, tabs: children?.length ?? 0 }));
  }

  /** Works in the newest or a named tab; the address or title needs only to contain the text. */
  async useTab(match) {
    await this.ensure();
    const tabs = await this.tabList();
    const hit = match === undefined ? tabs[0] : tabs.find(tab => tab.url.toLowerCase().includes(String(match).toLowerCase()));
    if (!hit) throw new Error('No Wisp tab matches "' + match + '".');
    this.context = hit.context;
    return hit;
  }

  async newTab(url = 'about:blank') {
    await this.ensure();
    const { context } = await this.send('browsingContext.create', { type: 'tab', url: String(url) });
    this.context = context;
    return context;
  }

  async navigate(url, { wait = 'complete', timeout = 60000, retries = 2 } = {}) {
    await this.ensure();
    const targetUrl = String(url);
    const maxAttempts = Math.max(1, 1 + Number(retries || 0));
    const backoffs = [250, 600, 1200];
    let lastError;
    for (let attempt = 0; attempt < maxAttempts; attempt++) {
      try {
        const result = await this.send('browsingContext.navigate', { context: this.context, url: targetUrl, wait }, { timeout });
        return { url: result?.url ?? targetUrl, context: this.context, ...(attempt > 0 ? { retries: attempt } : {}) };
      } catch (err) {
        lastError = err;
        const transient = TRANSIENT_NAV_ERR.test(String(err?.message ?? ''));
        if (!transient || attempt + 1 >= maxAttempts) throw err;
        await delay(backoffs[Math.min(attempt, backoffs.length - 1)]);
        // Refresh bound context in case Camoufox recreated the initial cold-start frame.
        try {
          const { contexts } = await this.send('browsingContext.getTree', { maxDepth: 1 });
          if (contexts?.length && !contexts.some(c => c.context === this.context)) {
            this.context = contexts[0].context;
          }
        } catch { /* Proceed to retry with existing context. */ }
      }
    }
    throw lastError;
  }

  /** Evaluates an expression in the page and returns plain data. A page exception becomes a failed step. */
  async evaluate(expression, { timeout = COMMAND_TIMEOUT_MS } = {}) {
    await this.ensure();
    const result = await this.send('script.evaluate', {
      expression: String(expression),
      target: { context: this.context },
      awaitPromise: true,
      resultOwnership: 'none',
      serializationOptions: { maxObjectDepth: 4, maxArrayLength: 2000, maxDomDepth: 0, maxLength: 2 * BODY_LIMIT },
    }, { timeout });
    if (result?.type === 'exception') throw bidiError(result.exceptionDetails);
    return fromRemoteValue(result?.result);
  }

  /** Calls a function with JSON arguments; the function body sees them as parameters. */
  async callFunction(functionDeclaration, args = [], options = {}) {
    await this.ensure();
    const result = await this.send('script.callFunction', {
      functionDeclaration: String(functionDeclaration),
      arguments: args.map(toRemoteValue),
      target: { context: this.context },
      awaitPromise: true,
      resultOwnership: 'none',
      serializationOptions: { maxObjectDepth: 4, maxArrayLength: 2000, maxDomDepth: 0, maxLength: 2 * BODY_LIMIT },
    }, options);
    if (result?.type === 'exception') throw bidiError(result.exceptionDetails);
    return fromRemoteValue(result?.result);
  }

  async currentUrl() {
    await this.ensure();
    const params = this.context ? { maxDepth: 0, root: this.context } : { maxDepth: 0 };
    const { contexts } = await this.send('browsingContext.getTree', params);
    const active = this.context ? contexts?.find(c => c.context === this.context) : undefined;
    return (active ?? contexts?.[0])?.url;
  }

  async screenshot({ context = this.context, timeout = 30000 } = {}) {
    await this.ensure();
    const { data } = await this.send('browsingContext.captureScreenshot', { context }, { timeout });
    return Buffer.from(data ?? '', 'base64');
  }

  /**
   * The loading policy for background work. `data_only` refuses media, fonts and known stats
   * or ad requests so pages settle faster with far less memory; `all` restores normal loading.
   */
  async setResourcePolicy(policy) {
    if (!['all', 'data_only'].includes(policy)) throw new Error('resourcePolicy is "data_only" or "all", not "' + policy + '".');
    await this.ensure();
    await this.#applyPolicy(policy);
    return { resourcePolicy: this.resourcePolicy };
  }

  async #applyPolicy(policy) {
    if (policy === 'all') {
      const remaining = [];
      for (const intercept of this.#intercepts) {
        try { await this.send('network.removeIntercept', { intercept }); } catch { remaining.push(intercept); }
      }
      this.#intercepts = remaining;
    } else if (!this.#intercepts.length) {
      const { intercept } = await this.send('network.addIntercept', { phases: ['beforeRequestSent'] });
      this.#intercepts.push(intercept);
    }
    this.resourcePolicy = policy;
  }

  /** Starts capturing JSON responses whose address matches one of the patterns (a pattern is a substring, `*` is a wildcard). */
  async tapStart({ patterns = [], limit = TAP_DEFAULT_LIMIT } = {}) {
    await this.ensure();
    this.tap.on = true;
    this.tap.patterns = (Array.isArray(patterns) ? patterns : [patterns]).map(String).filter(Boolean);
    this.tap.limit = Math.min(Math.max(1, Number(limit) || TAP_DEFAULT_LIMIT), TAP_MAX_LIMIT);
    this.tap.entries = [];
    this.tap.dropped = 0;
    this.tap.seq = 0;
    return { capturing: true, patterns: this.tap.patterns, limit: this.tap.limit };
  }

  /** Reads captured responses oldest first; withBody fetches each body on demand (at most 1 MiB per body). */
  async tapRead({ limit = 50, after = 0, withBody = false } = {}) {
    await this.ensure();
    const from = Math.max(0, Number(after) || 0);
    const max = Math.min(Math.max(1, Number(limit) || 50), 500);
    const picked = this.tap.entries.filter(entry => entry.seq > from).slice(0, max);
    const entries = [];
    for (const entry of picked) {
      const one = { ...entry };
      if (withBody) {
        try {
          const { content } = await this.send('network.getResponseContent', { request: entry.requestId });
          const body = content?.type === 'base64' ? Buffer.from(content.value ?? '', 'base64').toString('utf8') : String(content?.value ?? '');
          one.body = body.length > BODY_LIMIT ? body.slice(0, BODY_LIMIT) + '…(cut)' : body;
        } catch (err) { one.body_error = err.message; }
      }
      entries.push(one);
    }
    return { entries, next: entries.length ? entries[entries.length - 1].seq : from, dropped: this.tap.dropped, capturing: this.tap.on };
  }

  async tapClear() {
    this.tap.entries = [];
    this.tap.dropped = 0;
    return { captured: 0 };
  }

  async tapStop() {
    this.tap.on = false;
    return { capturing: false, captured: this.tap.entries.length, dropped: this.tap.dropped };
  }

  /** The cookies, user agent and address a lightweight HTTP request needs to read as this browser. */
  async identity() {
    await this.ensure();
    let cookies = [];
    try {
      const { cookies: all } = await this.send('storage.getCookies', {});
      cookies = all ?? [];
    } catch {
      const raw = await this.evaluate('document.cookie').catch(() => '');
      cookies = String(raw).split('; ').filter(Boolean).map(pair => {
        const at = pair.indexOf('=');
        return { name: pair.slice(0, at), value: pair.slice(at + 1) };
      });
    }
    const userAgent = await this.evaluate('navigator.userAgent').catch(() => undefined);
    const referer = await this.evaluate('location.href').catch(() => undefined);
    return { cookies, userAgent, referer, url: referer };
  }

  async cookies() { return (await this.identity()).cookies; }

  /** Ends the BiDi session and closes the socket. Further use needs a new connection. */
  async close() {
    this.closed = true;
    this.#stopIdle();
    for (const pending of this.#pending.values()) pending.reject(new Error('The Wisp engine connection was closed.'));
    this.#pending.clear();
    this.#listeners.clear();
    const socket = this.#socket;
    const sessionId = this.sessionId;
    this.sessionId = undefined;
    if (sessionId && socket && socket.readyState === 1) {
      await this.send('session.end', {}, { timeout: 5000 }).catch(() => {});
      try { socket.close(1000, 'wisp done'); } catch { /* Already closing. */ }
    } else {
      try { socket?.close(); } catch { /* Already closing. */ }
    }
    if (this.#socket === socket) this.#socket = undefined;
    singletons.delete(this.url);
  }

  /** One BiDi command. Events arrive on listeners, replies on the pending map. */
  send(method, params = {}, { timeout = this.commandTimeoutMs } = {}) {
    if (!this.#socket || this.#socket.readyState !== 1) return Promise.reject(new Error('The Wisp engine is not connected.'));
    const id = ++this.#nextId;
    this.#socket.send(JSON.stringify({ id, method, params }));
    if (!this.closed) this.#touch();
    const home = process.env.AGENT_DESKTOP_HOME;
    if (home && Date.now() - (this.lastActivityWrite ?? 0) >= 500) {
      this.lastActivityWrite = Date.now();
      const path = require('node:path').join(home, 'wisp-live-' + new URL(this.url).port);
      const fs = require('node:fs');
      try {
        const meta = fs.lstatSync(path, { throwIfNoEntry: false });
        if (!meta) fs.writeFileSync(path, '', { flag: 'wx' });
        else if (meta.isFile() && !meta.isSymbolicLink()) fs.utimesSync(path, new Date(), new Date());
      } catch { /* Standalone/read-only clients need no host heartbeat. */ }
    }
    return new Promise((resolve, reject) => {
      const entry = { resolve, method, timer: undefined };
      if (timeout > 0) entry.timer = setTimeout(() => {
        this.#pending.delete(id);
        reject(new Error(method + ' did not answer within ' + timeout + ' ms.'));
      }, timeout);
      entry.reject = error => { clearTimeout(entry.timer); reject(error); };
      this.#pending.set(id, entry);
    });
  }

  on(event, run) {
    if (!this.#listeners.has(event)) this.#listeners.set(event, new Set());
    this.#listeners.get(event).add(run);
    return () => this.#listeners.get(event)?.delete(run);
  }

  async #open() {
    const socket = new WebSocket(this.url);
    this.#socket = socket;
    await new Promise((resolve, reject) => {
      let settled = false;
      const finish = (fn, value) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        fn(value);
      };
      const timer = setTimeout(() => {
        try { socket.close(); } catch { /* Never opened. */ }
        finish(reject, new Error('The Wisp engine at ' + this.url + ' did not answer within ' + this.connectTimeoutMs + ' ms.'));
      }, this.connectTimeoutMs);
      socket.onopen = () => finish(resolve);
      socket.onerror = () => finish(reject, new Error('The Wisp engine refused the connection at ' + this.url + '.'));
      socket.onmessage = ({ data }) => this.#receive(String(data));
      socket.onclose = () => {
        finish(reject, new Error('The Wisp engine closed the connection before opening at ' + this.url + '.'));
        if (this.#socket === socket) {
          this.#stopIdle();
          this.#socket = undefined;
          this.sessionId = undefined;
          this.context = undefined;
          this.#intercepts = [];
        }
        for (const pending of this.#pending.values()) pending.reject(new Error('The Wisp engine connection closed waiting for ' + pending.method + '.'));
        this.#pending.clear();
      };
    });
  }

  #receive(text) {
    let message;
    try { message = JSON.parse(text); } catch { return; }
    if (message.id !== undefined) {
      const pending = this.#pending.get(message.id);
      if (!pending) return;
      this.#pending.delete(message.id);
      clearTimeout(pending.timer);
      if (message.error) {
        const detail = formatBiDiError(message);
        const hint = pending.method === 'session.new' && SESSION_BUSY_ERR.test(detail)
          ? ' (Camoufox allows only one active BiDi session at a time; ensure no other client holds it, or restart the profile via fingerprint_browser_stop + fingerprint_browser_launch to clear an orphaned session.)'
          : '';
        pending.reject(new Error(pending.method + ' failed: ' + detail + hint));
      } else pending.resolve(message.result);
      return;
    }
    if (message.method) this.#event(message.method, message.params ?? {});
  }

  #event(name, params) {
    if (name === 'network.beforeRequestSent') return this.#beforeRequest(params);
    if (name === 'network.responseCompleted') return this.#responseCompleted(params);
    for (const run of this.#listeners.get(name) ?? []) {
      try { run(params); } catch { /* A listener must not break the engine. */ }
    }
  }

  async #beforeRequest(params) {
    const request = params.request?.request;
    const url = params.request?.url ?? '';
    if (!request) return;
    const blocked = this.resourcePolicy === 'data_only' && BLOCKED_URL.test(url);
    if (!blocked && !params.isBlocked) return;
    await this.send(blocked ? 'network.failRequest' : 'network.continueRequest', { request }, { timeout: 10000 }).catch(() => {});
  }

  #responseCompleted(params) {
    if (!this.tap.on) return;
    const url = params.request?.url ?? '';
    if (this.tap.patterns.length && !this.tap.patterns.some(pattern => matches(url, pattern))) return;
    const response = params.response ?? {};
    if (this.tap.entries.length >= this.tap.limit) { this.tap.entries.shift(); this.tap.dropped++; }
    this.tap.entries.push({
      seq: ++this.tap.seq,
      at: Date.now(),
      requestId: params.request?.request,
      url,
      method: params.request?.method,
      status: response.status,
      mimeType: response.mimeType,
      fromCache: response.fromCache,
    });
  }

  #touch() {
    this.#stopIdle();
    if (this.closed || !this.#socket) return;
    if (this.idleTimeoutMs > 0) {
      this.#idleTimer = setTimeout(() => { this.close().catch(() => {}); }, this.idleTimeoutMs);
      // 不让空闲回收定时器单独拖住短命 CLI 进程退出
      this.#idleTimer.unref?.();
    }
  }

  #stopIdle() {
    if (this.#idleTimer) { clearTimeout(this.#idleTimer); this.#idleTimer = undefined; }
  }
}

function matches(url, pattern) {
  if (!pattern.includes('*')) return url.toLowerCase().includes(pattern.toLowerCase());
  const body = pattern.split('*').map(part => part.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')).join('.*');
  return new RegExp('^' + body + '$', 'i').test(url);
}

/** One connection per address: commands across a run reuse the same socket and session. */
const singletons = new Map();

function forUrl(url, options = {}) {
  const key = parseWispUrl(url);
  let wisp = singletons.get(key);
  if (!wisp || wisp.closed) {
    wisp = new WispBiDi({ ...options, url: key });
    singletons.set(key, wisp);
  }
  return wisp;
}

async function closeAll() {
  for (const wisp of [...singletons.values()]) await wisp.close().catch(() => {});
}

/** Waits for a condition with a small pause, shared by callers that poll the engine. */
async function until(condition, { timeout = 10000, interval = 150 } = {}) {
  const deadline = Date.now() + timeout;
  for (;;) {
    const value = await condition();
    if (value) return value;
    if (Date.now() >= deadline) return undefined;
    await delay(interval);
  }
}

module.exports = {
  BLOCKED_URL,
  DEFAULT_IDLE_MS,
  IDLE_ENV_KEY,
  WispBiDi,
  closeAll,
  forUrl,
  formatBiDiError,
  fromRemoteValue,
  idleTimeoutMs,
  parseWispUrl,
  resolveWispUrl,
  savedWispRoute,
  toRemoteValue,
  until,
  wispUrlFromEnv,
};
