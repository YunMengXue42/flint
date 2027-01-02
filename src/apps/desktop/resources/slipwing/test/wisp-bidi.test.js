'use strict';

/**
 * Wisp engine tests, on a mock loopback BiDi server written with Node 22's own
 * http, crypto and vm modules: no browser, no npm package, no network beyond
 * the machine. Covers the handshake, navigation, evaluation, the data_only
 * intercept, the network tap ring buffer, cookie export, the cookie-carrying
 * HTTP layer, loopback refusal, and idle reclamation.
 */

const test = require('node:test');
const assert = require('node:assert/strict');
const { createServer } = require('node:http');
const { createHash } = require('node:crypto');
const vm = require('node:vm');
const { mkdtempSync, readFileSync, rmSync, statSync, writeFileSync } = require('node:fs');
const { spawn } = require('node:child_process');
const { tmpdir } = require('node:os');
const { join, sep } = require('node:path');

const wisp = require('../lib/wisp-bidi');
const wispHttp = require('../lib/wisp-http');
const webPage = require('../lib/web-page');
const { createWeb } = require('../lib/script-web');

const GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
const ENV_KEYS = ['FLINT_WISP_BIDI_URL', 'FLINT_WISP_ENGINE', 'FLINT_WISP_IDLE_TIMEOUT_MS', 'AGENT_DESKTOP_HOME'];
const until = (run, wait = 3000) => wisp.until(run, { timeout: wait, interval: 25 });

/** Runs a body with a clean set of Wisp environment variables. */
async function withEnv(overrides, run) {
  const saved = Object.fromEntries(ENV_KEYS.map(key => [key, process.env[key]]));
  try {
    for (const key of ENV_KEYS) {
      if (overrides[key] === undefined) delete process.env[key];
      else process.env[key] = overrides[key];
    }
    await run();
  } finally {
    for (const key of ENV_KEYS) {
      if (saved[key] === undefined) delete process.env[key];
      else process.env[key] = saved[key];
    }
  }
}

function tempHome() {
  const home = mkdtempSync(join(tmpdir(), 'wisp-test-'));
  return { home, drop: () => rmSync(home, { recursive: true, force: true }) };
}

/** The BiDi RemoteValue for a plain value, on the mock side. */
function toRemote(value) {
  if (value === undefined) return { type: 'undefined' };
  if (value === null) return { type: 'null' };
  if (Array.isArray(value)) return { type: 'array', value: value.map(toRemote) };
  if (typeof value === 'object') return { type: 'object', value: Object.entries(value).map(([key, item]) => [key, toRemote(item)]) };
  return { type: typeof value, value };
}

/**
 * A mock W3C WebDriver BiDi endpoint: a loopback HTTP server whose upgrade
 * speaks just enough RFC 6455 to carry JSON. Handlers answer commands; `emit`
 * pushes events to the client; `calls` records what arrived; `state` holds
 * what the endpoint saw.
 */
function startWispServer(handlers = {}, page = { url: 'https://example.test/home', title: 'Example', userAgent: 'MockFox/1.0' }) {
  const clients = new Set();
  const calls = [];
  const state = { sessions: 0, sockets: 0, getTree: 0, intercepts: [], failed: [], continued: [], removed: 0, cookies: [{ name: 'sid', value: 'abc', domain: 'example.test' }] };
  const elements = [
    { tagName: 'H1', text: 'Welcome', attrs: {}, clicks: 0 },
    { tagName: 'A', text: 'More', attrs: { href: 'https://example.test/more' }, clicks: 0 },
    { tagName: 'INPUT', text: '', attrs: { placeholder: '邮箱' }, value: 'a@b.c', clicks: 0 },
    { tagName: 'BUTTON', text: '提交', attrs: {}, clicks: 0 },
  ];
  state.elements = elements;
  state.events = [];
  state.somLayer = null;
  const wrapEl = el => ({
    tagName: el.tagName,
    get innerText() { return el.text; },
    get textContent() { return el.text; },
    set textContent(v) { el.text = String(v); },
    get value() { return el.value ?? ''; },
    set value(v) { el.value = String(v); },
    disabled: false,
    checked: Boolean(el.checked),
    isConnected: true,
    isContentEditable: false,
    getAttribute: name => (el.attrs[name] ?? null),
    hasAttribute: name => Object.prototype.hasOwnProperty.call(el.attrs, name),
    setAttribute: (name, val) => { el.attrs[name] = String(val); },
    removeAttribute: name => { delete el.attrs[name]; },
    getBoundingClientRect: () => ({ x: 10, y: 20, left: 10, top: 20, right: 110, bottom: 50, width: 100, height: 30 }),
    scrollIntoView: () => {},
    focus: () => { state.activeEl = el; },
    click: () => { el.clicks = (el.clicks || 0) + 1; state.events.push('click:' + (el.text || el.tagName)); },
    dispatchEvent: evt => { state.events.push(evt.type); return true; },
  });
  const sandbox = () => {
    class MockEvent { constructor(type, opts = {}) { this.type = type; Object.assign(this, opts); } }
    class HTMLInputElement {}
    class HTMLTextAreaElement {}
    class HTMLSelectElement {}
    return {
      Event: MockEvent,
      MouseEvent: MockEvent,
      KeyboardEvent: MockEvent,
      HTMLInputElement,
      HTMLTextAreaElement,
      HTMLSelectElement,
      window: { innerWidth: 1280, innerHeight: 800, scrollY: 0, scrollBy: () => {}, scrollTo: () => {} },
      document: {
        title: page.title, cookie: 'sid=abc',
        body: { innerText: 'plain page text\nsecond line', dispatchEvent: evt => { state.events.push('body:' + evt.type); return true; } },
        documentElement: { scrollHeight: 2000, clientWidth: 1280, clientHeight: 800, appendChild: node => { state.somLayer = node; } },
        get activeElement() { return state.activeEl ? wrapEl(state.activeEl) : null; },
        getElementById: id => (id === '__wisp_som_layer' && state.somLayer ? state.somLayer : null),
        createElement: tag => ({ tagName: tag.toUpperCase(), style: {}, children: [], appendChild(c) { this.children.push(c); }, remove() { state.somLayer = null; } }),
        querySelector: sel => {
          const mRef = /^\[data-wisp-ref="([^"]+)"\]$/.exec(sel);
          if (mRef) {
            const hit = elements.find(e => e.attrs['data-wisp-ref'] === mRef[1]);
            return hit ? wrapEl(hit) : null;
          }
          const mMark = /^\[data-wisp-mark="([^"]+)"\]$/.exec(sel);
          if (mMark) {
            const hit = elements.find(e => e.attrs['data-wisp-mark'] === mMark[1]);
            return hit ? wrapEl(hit) : null;
          }
          return null;
        },
        querySelectorAll: sel => {
          if (sel === '[data-wisp-ref]') return elements.filter(e => 'data-wisp-ref' in e.attrs).map(wrapEl);
          if (sel === '[data-wisp-mark]') return elements.filter(e => 'data-wisp-mark' in e.attrs).map(wrapEl);
          return elements.map(wrapEl);
        },
      },
      location: { href: page.url },
      navigator: { userAgent: page.userAgent },
      getComputedStyle: () => ({ display: 'block', visibility: 'visible', opacity: '1' }),
    };
  };
  const defaults = {
    'session.new': async () => ({ sessionId: 'sess-' + (++state.sessions), capabilities: {} }),
    'session.end': async () => { state.sessions = 0; return {}; },
    'session.subscribe': async () => ({}),
    'browsingContext.getTree': async params => {
      state.getTree++;
      if (params.maxDepth === 0) return { contexts: [{ context: 'ctx-1', url: page.url, children: [] }] };
      return { contexts: [{ context: 'ctx-1', url: page.url, children: [] }] };
    },
    'browsingContext.create': async () => ({ context: 'ctx-' + (state.getTree + 9) }),
    'browsingContext.navigate': async params => { page.url = params.url; return { url: params.url }; },
    'script.evaluate': async params => {
      let value = vm.runInNewContext(params.expression, sandbox(), { timeout: 1000 });
      if (value && typeof value.then === 'function') value = await value;
      return { type: 'success', result: toRemote(value) };
    },
    'script.callFunction': async params => {
      const fn = vm.runInNewContext('(' + params.functionDeclaration + ')', sandbox(), { timeout: 1000 });
      const args = (params.arguments ?? []).map(wisp.fromRemoteValue);
      let value = fn(...args);
      if (value && typeof value.then === 'function') value = await value;
      return { type: 'success', result: toRemote(value) };
    },
    'network.addIntercept': async () => { state.intercepts.push('int-1'); return { intercept: 'int-1' }; },
    'network.removeIntercept': async () => { state.removed++; state.intercepts = []; return {}; },
    'network.failRequest': async params => { state.failed.push(params.request); return {}; },
    'network.continueRequest': async params => { state.continued.push(params.request); return {}; },
    'network.getResponseContent': async () => ({ content: { type: 'string', value: '{"ok":true}' } }),
    'storage.getCookies': async () => ({ cookies: state.cookies }),
    'browsingContext.captureScreenshot': async () => ({ data: Buffer.from('mock-png-data').toString('base64') }),
  };
  const server = createServer((request, response) => response.writeHead(426).end());
  server.on('upgrade', (request, socket) => {
    const accept = createHash('sha1').update(request.headers['sec-websocket-key'] + GUID).digest('base64');
    socket.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + accept + '\r\n\r\n');
    socket.setNoDelay(true);
    state.sockets++;
    const client = { socket, buffer: Buffer.alloc(0) };
    clients.add(client);
    socket.on('data', chunk => { client.buffer = Buffer.concat([client.buffer, chunk]); drain(client); });
    socket.on('close', () => clients.delete(client));
    socket.on('error', () => clients.delete(client));
  });
  const frame = (opcode, payload) => {
    const data = Buffer.isBuffer(payload) ? payload : Buffer.from(payload);
    let head;
    if (data.length < 126) head = Buffer.from([0x80 | opcode, data.length]);
    else if (data.length < 65536) { head = Buffer.alloc(4); head[0] = 0x80 | opcode; head[1] = 126; head.writeUInt16BE(data.length, 2); }
    else { head = Buffer.alloc(10); head[0] = 0x80 | opcode; head[1] = 127; head.writeBigUInt64BE(BigInt(data.length), 2); }
    return Buffer.concat([head, data]);
  };
  const drain = client => {
    for (;;) {
      const buf = client.buffer;
      if (buf.length < 2) return;
      const opcode = buf[0] & 0x0f;
      const masked = (buf[1] & 0x80) !== 0;
      let length = buf[1] & 0x7f;
      let at = 2;
      if (length === 126) { if (buf.length < 4) return; length = buf.readUInt16BE(2); at = 4; }
      else if (length === 127) { if (buf.length < 10) return; length = Number(buf.readBigUInt64BE(2)); at = 10; }
      const maskAt = at;
      if (masked) at += 4;
      if (buf.length < at + length) return;
      let payload = buf.subarray(at, at + length);
      if (masked) {
        const mask = buf.subarray(maskAt, maskAt + 4);
        const plain = Buffer.allocUnsafe(length);
        for (let i = 0; i < length; i++) plain[i] = payload[i] ^ mask[i % 4];
        payload = plain;
      }
      client.buffer = buf.subarray(at + length);
      if (opcode === 0x8) { client.socket.end(); return; }
      if (opcode === 0x9) { client.socket.write(frame(0xA, payload)); continue; }
      if (opcode === 0x1) void answer(client, JSON.parse(payload.toString('utf8')));
    }
  };
  const send = (client, object) => client.socket.write(frame(0x1, JSON.stringify(object)));
  const emit = (method, params) => { for (const client of clients) send(client, { method, params }); };
  const answer = async (client, message) => {
    const { id, method, params } = message;
    calls.push({ method, params });
    const handler = handlers[method] ?? defaults[method];
    try {
      send(client, { id, result: handler ? await handler(params ?? {}, { emit }) : {} });
    } catch (error) {
      if (error && error.bidiError) {
        send(client, { type: 'error', id, error: error.bidiError, message: error.message });
      } else {
        send(client, { id, error: { message: error.message } });
      }
    }
  };
  return new Promise(resolve => {
    server.listen(0, '127.0.0.1', () => {
      resolve({
        url: 'ws://127.0.0.1:' + server.address().port + '/session',
        calls, state, emit,
        dropSockets: () => { for (const client of clients) client.socket.destroy(); },
        close: () => new Promise(done => { for (const client of clients) client.socket.destroy(); server.close(done); server.closeAllConnections?.(); }),
      });
    });
  });
}

/** A plain HTTP server for the wisp-http tests; handlers get (req, res, body). */
function startHttpServer(routes) {
  const seen = [];
  const server = createServer((request, response) => {
    const chunks = [];
    request.on('data', chunk => chunks.push(chunk));
    request.on('end', () => {
      const body = Buffer.concat(chunks);
      seen.push({ url: request.url, cookie: request.headers.cookie, userAgent: request.headers['user-agent'], referer: request.headers.referer });
      (routes[request.url] ?? routes['/'])(request, response, body);
    });
  });
  return new Promise(resolve => server.listen(0, '127.0.0.1', () => resolve({
    base: 'http://127.0.0.1:' + server.address().port,
    seen,
    close: () => new Promise(done => server.close(done)),
  })));
}

test('parseWispUrl takes loopback addresses only', () => {
  assert.equal(wisp.parseWispUrl('ws://127.0.0.1:8765/session'), 'ws://127.0.0.1:8765/session');
  assert.equal(wisp.parseWispUrl('ws://LOCALHOST:8765/session'), 'ws://localhost:8765/session');
  assert.equal(wisp.parseWispUrl('ws://[::1]:8765/session'), 'ws://[::1]:8765/session');
  assert.equal(wisp.parseWispUrl('ws://127.1:8765/session'), 'ws://127.0.0.1:8765/session'); // The URL parser widens the loopback shorthand.
  for (const bad of [
    'ws://10.0.0.1:8765/session', 'ws://example.com:8765/session', 'wss://example.test/session',
    'http://127.0.0.1:8765/session', 'ws://127.0.0.1:8765/json/version', 'ws://127.0.0.1/session',
    'ws://user:pass@127.0.0.1:8765/session', 'ws://127.0.0.1:8765/session?x=1', '',
  ]) {
    assert.throws(() => wisp.parseWispUrl(bad), undefined, 'should refuse ' + bad);
  }
});

test('parseWispUrl resolves the bidi alias through FLINT_WISP_BIDI_URL', () => {
  assert.throws(() => wisp.parseWispUrl('bidi'), /FLINT_WISP_BIDI_URL/);
  assert.equal(wisp.parseWispUrl('bidi', { FLINT_WISP_BIDI_URL: 'ws://127.0.0.1:8765/session' }), 'ws://127.0.0.1:8765/session');
});

test('idleTimeoutMs reads FLINT_WISP_IDLE_TIMEOUT_MS with a 3 minute default', () => {
  assert.equal(wisp.idleTimeoutMs({}), wisp.DEFAULT_IDLE_MS);
  assert.equal(wisp.idleTimeoutMs({ FLINT_WISP_IDLE_TIMEOUT_MS: '45000' }), 45000);
  assert.equal(wisp.idleTimeoutMs({ FLINT_WISP_IDLE_TIMEOUT_MS: '0' }), 0);
  assert.equal(wisp.idleTimeoutMs({ FLINT_WISP_IDLE_TIMEOUT_MS: 'nope' }), wisp.DEFAULT_IDLE_MS);
});

test('BLOCKED_URL covers media, fonts and known trackers', () => {
  for (const hit of ['https://x.test/a.png', 'https://x.test/v.mp4?start=0', 'https://x.test/f.woff2', 'https://www.google-analytics.com/g/collect', 'https://pagead2.googlesyndication.com/x']) {
    assert.match(hit, wisp.BLOCKED_URL, 'should block ' + hit);
  }
  for (const pass of ['https://x.test/api/list', 'https://x.test/article/how-to', 'https://cdn.test/styles.css']) {
    assert.doesNotMatch(pass, wisp.BLOCKED_URL, 'should pass ' + pass);
  }
});

test('BiDi handshake, tab reuse, navigation and evaluation', async () => {
  await withEnv({}, async () => {
    const server = await startWispServer();
    try {
      const client = new wisp.WispBiDi({ url: server.url, idleTimeoutMs: 0 });
      const info = await client.ensure();
      assert.equal(info.engine, 'wisp');
      assert.equal(info.tabs, 1);
      assert.equal(info.sessionId, 'sess-1');
      const again = await client.ensure();   // A second ensure reuses the connection and tab.
      assert.equal(server.state.getTree, 1);
      assert.equal(again.context, info.context);
      const nav = await client.navigate('https://example.test/list');
      assert.equal(nav.url, 'https://example.test/list');
      assert.equal(await client.evaluate('1 + 1'), 2);
      assert.equal(await client.evaluate('location.href'), 'https://example.test/list');
      assert.deepEqual(await client.evaluate('({a: 1, list: [1, 2, 3]})'), { a: 1, list: [1, 2, 3] });
      assert.equal(await client.evaluate('undefined'), undefined);
      await assert.rejects(() => client.evaluate('thisFunctionIsNotDefined()'), /thisFunctionIsNotDefined/);
      const shot = await client.screenshot();
      assert.ok(shot.includes(Buffer.from('mock-png-data')));
      await client.close();
      assert.equal(server.state.sessions, 0);
    } finally { await server.close(); }
  });
});

test('data_only policy fails media requests and continues the rest', async () => {
  await withEnv({}, async () => {
    const server = await startWispServer();
    try {
      const client = new wisp.WispBiDi({ url: server.url, idleTimeoutMs: 0 });
      await client.ensure();
      await client.setResourcePolicy('data_only');
      assert.deepEqual(server.state.intercepts, ['int-1']);
      server.emit('network.beforeRequestSent', { isBlocked: true, request: { request: 'r-img', url: 'https://cdn.test/pic.png', method: 'GET' } });
      server.emit('network.beforeRequestSent', { isBlocked: true, request: { request: 'r-doc', url: 'https://x.test/page', method: 'GET' } });
      await until(() => server.state.failed.length + server.state.continued.length === 2);
      assert.deepEqual(server.state.failed, ['r-img']);
      assert.deepEqual(server.state.continued, ['r-doc']);
      await client.setResourcePolicy('all');
      assert.equal(server.state.removed, 1);
      await client.close();
    } finally { await server.close(); }
  });
});

test('network tap filters by pattern and keeps a bounded ring buffer', async () => {
  await withEnv({}, async () => {
    const server = await startWispServer();
    try {
      const client = new wisp.WispBiDi({ url: server.url, idleTimeoutMs: 0 });
      await client.ensure();
      await client.tapStart({ patterns: ['api.example.test'], limit: 3 });
      const answers = [
        { request: { request: 'q1', url: 'https://api.example.test/list?page=1', method: 'GET' }, response: { status: 200, mimeType: 'application/json' } },
        { request: { request: 'q2', url: 'https://api.example.test/list?page=2', method: 'GET' }, response: { status: 200, mimeType: 'application/json' } },
        { request: { request: 'q3', url: 'https://other.test/noise', method: 'GET' }, response: { status: 200, mimeType: 'text/html' } },
        { request: { request: 'q4', url: 'https://api.example.test/list?page=3', method: 'GET' }, response: { status: 200, mimeType: 'application/json' } },
        { request: { request: 'q5', url: 'https://api.example.test/list?page=4', method: 'GET' }, response: { status: 200, mimeType: 'application/json' } },
      ];
      for (const params of answers) server.emit('network.responseCompleted', params);
      await until(() => client.tap.entries.length === 3);
      const page = await client.tapRead({ withBody: true });
      assert.deepEqual(page.entries.map(entry => entry.requestId), ['q2', 'q4', 'q5']);
      assert.equal(page.dropped, 1);          // q1 was evicted by the ring buffer.
      assert.equal(page.entries[1].body, '{"ok":true}');
      const tail = await client.tapRead({ after: page.next });
      assert.deepEqual(tail.entries, []);
      await client.tapClear();
      assert.deepEqual((await client.tapRead()).entries, []);
      await client.tapStop();
      server.emit('network.responseCompleted', answers[0]);
      await new Promise(resolve => setTimeout(resolve, 80));
      assert.deepEqual((await client.tapRead()).entries, []);
      await client.close();
    } finally { await server.close(); }
  });
});

test('cookies and identity ride the engine session', async () => {
  await withEnv({}, async () => {
    const server = await startWispServer();
    try {
      const client = new wisp.WispBiDi({ url: server.url, idleTimeoutMs: 0 });
      await client.ensure();
      assert.deepEqual(await client.cookies(), [{ name: 'sid', value: 'abc', domain: 'example.test' }]);
      const who = await client.identity();
      assert.equal(who.userAgent, 'MockFox/1.0');
      assert.equal(who.referer, 'https://example.test/home');
      assert.equal(wispHttp.cookieHeader(who.cookies), 'sid=abc');
      assert.equal(wispHttp.cookieHeader([{ name: 'a', value: '1' }, { name: 'b', value: '2' }]), 'a=1; b=2');
      await client.close();
    } finally { await server.close(); }
  });
});

test('wisp-http fetches JSON with the engine cookies and streams downloads under a cap', async () => {
  const payload = Buffer.alloc(200 * 1024, 7);
  const server = await startHttpServer({
    '/json': (request, response) => { response.writeHead(200, { 'content-type': 'application/json' }); response.end(JSON.stringify({ ok: true })); },
    '/file': (request, response) => { response.writeHead(200, { 'content-type': 'application/octet-stream' }); response.end(payload); },
    '/nope': (request, response) => { response.writeHead(404).end(); },
    '/slow': (request, response) => { setTimeout(() => { response.writeHead(200); response.end('{}'); }, 400); },
  });
  const home = tempHome();
  try {
    const got = await wispHttp.fetchJson({ url: server.base + '/json', cookies: [{ name: 'sid', value: 'abc' }], userAgent: 'MockFox/1.0', referer: 'https://example.test/home' });
    assert.equal(got.ok, true);
    assert.equal(got.json.ok, true);
    assert.equal(server.seen[0].cookie, 'sid=abc');
    assert.equal(server.seen[0].userAgent, 'MockFox/1.0');
    assert.equal(server.seen[0].referer, 'https://example.test/home');

    const dir = join(home.home, 'dl');
    const saved = await wispHttp.download({ url: server.base + '/file', dir, filename: 'report.bin', cookies: [{ name: 'sid', value: 'abc' }] });
    assert.equal(saved.bytes, payload.length);
    assert.equal(readFileSync(saved.file).length, payload.length);
    assert.ok(saved.file.startsWith(dir));

    await assert.rejects(
      () => wispHttp.download({ url: server.base + '/file', dir, filename: 'big.bin', maxBytes: 1024 }),
      error => error.code === 'TOO_LARGE',
    );
    assert.throws(() => statSync(join(dir, 'big.bin')));       // No partial file left behind.
    await assert.rejects(() => wispHttp.download({ url: server.base + '/nope', dir }), /404/);
    const escaped = await wispHttp.download({ url: server.base + '/file', dir, filename: '../escape' });
    assert.ok(escaped.file.startsWith(dir + sep) && !escaped.file.includes('..'));   // Traversal is defanged, never escaped.
    assert.throws(() => wispHttp.safeName('con'));
    await assert.rejects(() => wispHttp.fetchJson({ url: 'ftp://x.test/file' }));
    await assert.rejects(() => wispHttp.fetchJson({ url: server.base + '/slow', timeoutMs: 50 }));
    await assert.rejects(
      () => wispHttp.fetchJson({ url: server.base + '/file', maxBytes: 1024 }),
      error => error.code === 'TOO_LARGE',
    );
  } finally {
    home.drop();
    await server.close();
  }
});

test('mapLimit keeps the concurrency limit', async () => {
  let running = 0;
  let peak = 0;
  const results = await wispHttp.mapLimit([1, 2, 3, 4, 5, 6, 7], 2, async value => {
    running++;
    peak = Math.max(peak, running);
    await new Promise(resolve => setTimeout(resolve, 15));
    running--;
    return value * 10;
  });
  assert.deepEqual(results, [10, 20, 30, 40, 50, 60, 70]);
  assert.equal(peak, 2);
});

test('connect saves a Wisp route, withRoute marks it, chromeFlags stays safe', async () => {
  const home = tempHome();
  try {
    await withEnv({ AGENT_DESKTOP_HOME: home.home }, async () => {
      const server = await startWispServer();
      try {
        const receipt = await webPage.connect(undefined, { cdp: server.url });
        assert.equal(receipt.connected, true);
        assert.equal(receipt.session, 'agent-desktop-web');
        assert.equal(receipt.engine, 'wisp');
        assert.equal(receipt.tabs, 1);
        assert.deepEqual(webPage.chromeFlags(), ['--session', 'agent-desktop-web', '--auto-connect']);
        const marked = webPage.withRoute('fake-binary', { url: 'https://example.test/home', title: 'Example' });
        assert.equal(marked.route, 'wisp');
        assert.equal(JSON.parse(Buffer.from(marked.page, 'base64url').toString()).route, 'wisp');
        assert.match(marked.route_note, /Wisp engine/);

        await assert.rejects(() => webPage.connect(undefined, { cdp: 'ws://10.0.0.1:9222/session' }), /loopback/);
        await assert.rejects(() => webPage.connect(undefined, { cdp: 'bidi' }), /FLINT_WISP_BIDI_URL/);
        assert.equal(webPage.bidiTarget('http://127.0.0.1:9333'), undefined);   // Chrome CDP stays on its channel.
        assert.equal(webPage.bidiTarget('ws://127.0.0.1:9222/devtools/browser/abc'), undefined); // Legacy Chrome DevTools WS stays on CDP.
        assert.equal(wisp.idleTimeoutMs({ FLINT_WISP_IDLE_TIMEOUT_MS: '' }), 180000);
      } finally { await server.close(); }
    });
  } finally { home.drop(); }
});

test('an idle Wisp connection closes itself and the next command reconnects', async () => {
  await withEnv({}, async () => {
    const server = await startWispServer();
    try {
      const client = wisp.forUrl(server.url, { idleTimeoutMs: 60 });
      await client.ensure();
      assert.equal(server.state.sockets, 1);
      await new Promise(resolve => setTimeout(resolve, 220));
      assert.equal(server.state.sessions, 0);                 // The session ended on idle.
      const revived = wisp.forUrl(server.url, { idleTimeoutMs: 0 });
      assert.notEqual(revived, client);                       // The singleton was dropped.
      await revived.ensure();
      assert.equal(server.state.sockets, 2);
      await revived.close();
    } finally { await wisp.closeAll(); await server.close(); }
  });
});

test('scripts use the Wisp engine for reading and the new actions, and say which channel needs clicks', async () => {
  const server = await startWispServer();
  const http = await startHttpServer({
    '/json': (request, response) => { response.writeHead(200, { 'content-type': 'application/json' }); response.end(JSON.stringify({ ok: true })); },
  });
  const home = tempHome();
  const step = async (name, subject, run) => run();
  try {
    await withEnv({ FLINT_WISP_BIDI_URL: server.url, AGENT_DESKTOP_HOME: home.home }, async () => {
      const web = createWeb({ call: () => { throw new Error('the binary must not be called on the Wisp route'); }, step }).web;
      assert.equal(await web.eval('1 + 1'), 2);
      assert.equal(await web.url(), 'https://example.test/home');
      assert.equal(await web.title(), 'Example');
      assert.deepEqual(await web.setResourcePolicy('data_only'), { resourcePolicy: 'data_only' });
      await web.networkTapStart({ patterns: ['api.example.test'] });
      server.emit('network.responseCompleted', { request: { request: 'q1', url: 'https://api.example.test/list', method: 'GET' }, response: { status: 200, mimeType: 'application/json' } });
      await until(async () => (await web.networkTapRead({ withBody: true })).entries.length === 1, 3000);
      const tapped = await web.networkTapRead({ withBody: true });
      assert.equal(tapped.entries.length, 1);
      assert.equal(tapped.entries[0].body, '{"ok":true}');
      await web.networkTapStop();
      const fetched = await web.fetchWithCookies(http.base + '/json');
      assert.equal(fetched.json.ok, true);
      assert.equal(http.seen[0].cookie, 'sid=abc');        // The engine's cookies rode along.
      assert.equal(http.seen[0].userAgent, 'MockFox/1.0');

      await web.click('提交');
      assert.equal(server.state.elements[3].clicks, 1);
      assert.equal(web.set_resource_policy, web.setResourcePolicy);    // snake_case aliases
      assert.equal(web.network_tap_start, web.networkTapStart);
      assert.equal(web.fetch_with_cookies, web.fetchWithCookies);
      assert.equal(web.set_of_mark, web.mark);
      assert.equal(web.clear_marks, web.unmark);
      assert.equal(web.batch_actions, web.batch);
    });
    await withEnv({ AGENT_DESKTOP_HOME: join(home.home, 'empty') }, async () => {
      const web = createWeb({ call: () => { throw new Error('the binary must not be called here'); }, step }).web;
      await assert.rejects(() => web.setResourcePolicy('data_only'), /needs the Wisp engine/);
      await assert.rejects(() => web.fetchWithCookies('https://x.test/'), /needs the Wisp engine/);
    });
  } finally {
    home.drop();
    await wisp.closeAll();
    await server.close();
    await http.close();
  }
});

test('the browser binary is never spawned for a Wisp route even on open and read', async () => {
  const server = await startWispServer();
  const home = tempHome();
  try {
    await withEnv({ FLINT_WISP_BIDI_URL: server.url, AGENT_DESKTOP_HOME: home.home }, async () => {
      const web = createWeb({ call: () => { throw new Error('the binary must not be called'); }, step: async (name, subject, run) => run() }).web;
      const opened = await web.open('https://example.test/list');
      assert.equal(opened.url, 'https://example.test/list');
      assert.equal(opened.title, 'Example');
      assert.match(await web.text(), /plain page text/);
      const snapshot = await web.read();
      assert.match(snapshot, /heading "Welcome" \[ref=e\d+\]/);
      assert.match(snapshot, /link "More" \[ref=e\d+, href=https:\/\/example.test\/more\]/);
      assert.match(snapshot, /textbox "邮箱" \[ref=e\d+\]: a@b\.c/);
      assert.match(snapshot, /text: plain page text/);
    });
  } finally {
    home.drop();
    await wisp.closeAll();
    await server.close();
  }
});

test('connect and script release end the BiDi session so a single-session browser never deadlocks', async () => {
  let active = 0;
  const server = await startWispServer({
    'session.new': async () => {
      if (active >= 1) throw new Error('Maximum number of active sessions');
      active++;
      return { sessionId: 'strict-sess', capabilities: {} };
    },
    'session.end': async () => {
      active = 0;
      return {};
    },
  });
  const home = tempHome();
  try {
    await withEnv({ AGENT_DESKTOP_HOME: home.home, FLINT_WISP_IDLE_TIMEOUT_MS: '180000' }, async () => {
      // 连续 connect 都必须主动结束 BiDi 会话，不能把唯一槽位占死
      const r1 = await webPage.connect(undefined, { cdp: server.url });
      assert.equal(r1.connected, true);
      assert.equal(active, 0);

      const r2 = await webPage.connect(undefined, { cdp: server.url });
      assert.equal(r2.connected, true);
      assert.equal(active, 0);

      // createWeb().release() 也必须关闭脚本打开的 Wisp 会话
      const page = createWeb({
        call: () => { throw new Error('the binary must not be called'); },
        step: async (name, subject, run) => run(),
      });
      assert.equal(await page.web.eval('1 + 1'), 2);
      assert.equal(active, 1);
      await page.release();
      assert.equal(active, 0);
    });
  } finally {
    home.drop();
    await wisp.closeAll();
    await server.close();
  }
});

test('workflow CLI connect exits promptly without waiting for idle timeout and frees the BiDi slot', async () => {
  let active = 0;
  const server = await startWispServer({
    'session.new': async () => {
      if (active >= 1) throw new Error('Maximum number of active sessions');
      active++;
      return { sessionId: 'cli-sess', capabilities: {} };
    },
    'session.end': async () => {
      active = 0;
      return {};
    },
  });
  const home = tempHome();
  const workflowBin = join(__dirname, '..', 'bin', 'workflow.js');
  const runCli = (args, stdinText) => new Promise((resolve, reject) => {
    const child = spawn(process.execPath, [workflowBin, ...args], {
      env: { ...process.env, AGENT_DESKTOP_HOME: home.home, FLINT_WISP_IDLE_TIMEOUT_MS: '180000' },
      windowsHide: true,
      stdio: ['pipe', 'pipe', 'pipe'],
    });
    let out = '';
    let err = '';
    child.stdout.on('data', chunk => { out += chunk; });
    child.stderr.on('data', chunk => { err += chunk; });
    const timer = setTimeout(() => {
      child.kill();
      reject(new Error('workflow CLI hung for >8s: ' + args.join(' ') + '\nstdout=' + out + '\nstderr=' + err));
    }, 8000);
    child.on('error', e => { clearTimeout(timer); reject(e); });
    child.on('exit', code => { clearTimeout(timer); resolve({ code, out, err }); });
    if (stdinText !== undefined) child.stdin.end(stdinText);
    else child.stdin.end();
  });
  try {
    const first = await runCli(['connect', '--cdp', server.url]);
    assert.equal(first.code, 0, first.err);
    const parsedFirst = JSON.parse(first.out.trim());
    assert.equal(parsedFirst.ok, true);
    assert.equal(parsedFirst.data.connected, true);
    assert.equal(parsedFirst.data.engine, 'wisp');
    assert.equal(active, 0);

    // 紧接着用已保存的 Wisp 路由跑一次脚本，验证槽位已释放且脚本退出后也立即归还
    const second = await runCli(['run'], 'return await web.eval("2 + 3");');
    assert.equal(second.code, 0, second.err);
    const parsedSecond = JSON.parse(second.out.trim());
    assert.equal(parsedSecond.ok, true);
    assert.equal(parsedSecond.data.result, 5);
    assert.equal(active, 0);
  } finally {
    home.drop();
    await wisp.closeAll();
    await server.close();
  }
});

test('Wisp Phase 2: cold-start navigate auto-retry, native BiDi fill/click/press, Set-of-Mark, and batch selfHeal', async () => {
  let navAttempts = 0;
  const server = await startWispServer({
    'browsingContext.navigate': async params => {
      navAttempts++;
      if (navAttempts === 1) throw new Error('unknown BiDi error');
      return { url: params.url };
    },
  });
  const home = tempHome();
  const step = async (name, subject, run) => run();
  try {
    await withEnv({ FLINT_WISP_BIDI_URL: server.url, AGENT_DESKTOP_HOME: home.home }, async () => {
      const page = createWeb({
        call: () => { throw new Error('binary must not be invoked on Wisp route'); },
        step,
      });
      const { web } = page;

      // 1. Cold-start navigate retries once after transient unknown BiDi error.
      const nav = await web.open('https://example.test/douyin');
      assert.equal(nav.url, 'https://example.test/douyin');
      assert.equal(navAttempts, 2);

      // 2. Native BiDi fill + value read + click + press + scroll.
      await web.fill('邮箱', 'xiaoyu@flint.dev');
      assert.equal(await web.value('邮箱'), 'xiaoyu@flint.dev');
      await web.click('提交');
      assert.equal(server.state.elements[3].clicks, 1);
      await web.press('Enter');
      assert.equal(server.state.elements[3].clicks, 2);
      await web.scroll('down', 400);

      // 3. Set-of-Mark overlay creates @mN refs and supports targeting @m4 directly.
      const marked = await web.mark({ limit: 20 });
      assert.equal(marked.count, 4);
      assert.equal(marked.marks[3].ref, '@m4');
      assert.ok(server.state.somLayer);
      await web.click('@m4');
      assert.equal(server.state.elements[3].clicks, 3);
      const cleared = await web.unmark();
      assert.equal(cleared.cleared, true);
      assert.equal(server.state.somLayer, null);

      // 4. web.batch succeeds on valid sequence, and returns structured selfHeal on missing target.
      const okBatch = await web.batch([
        { op: 'fill', target: '邮箱', value: 'batch@flint.dev' },
        { op: 'click', target: '提交' },
        { op: 'title' },
      ]);
      assert.equal(okBatch.ok, true);
      assert.equal(okBatch.completed, 3);
      assert.equal(server.state.elements[2].value, 'batch@flint.dev');
      assert.equal(server.state.elements[3].clicks, 4);

      const badBatch = await web.batch([
        { op: 'title' },
        { op: 'click', target: '不存在的按钮' },
      ]);
      assert.equal(badBatch.ok, false);
      assert.equal(badBatch.failedIndex, 1);
      assert.equal(badBatch.selfHeal.op, 'click');
      assert.equal(badBatch.selfHeal.target, '不存在的按钮');
      assert.match(badBatch.selfHeal.hint, /web\.mark\(\)/);

      await page.release();
    });
  } finally {
    home.drop();
    await wisp.closeAll();
    await server.close();
  }
});

test('desktop.launch forwards --activate when requested and MCP guide advertises Wisp Phase 2 + quick API', async () => {
  const { createDesktop } = require('../lib/script-desktop');
  const { INSTRUCTIONS, TOOL_MAP, guideText } = require('../lib/mcp-guide');
  const seenCalls = [];
  const { desktop: d } = createDesktop({
    call: async args => {
      seenCalls.push(args);
      return { app: 'Typora.exe', pid: 42, window: { id: 'w-42', title: 'Typora' } };
    },
    step: async (_name, _subject, run) => run(),
    warn: () => {},
  });
  await d.launch('Typora');
  await d.launch('Typora', { activate: true, args: ['notes.md'] });
  assert.deepEqual(seenCalls[0], ['launch', 'Typora']);
  assert.deepEqual(seenCalls[1], ['launch', 'Typora', '--activate', '--arg=notes.md']);
  assert.match(INSTRUCTIONS, /desktop\.launch/);
  assert.match(TOOL_MAP, /web\.mark\(\)\/web\.unmark\(\)/);
  assert.doesNotMatch(TOOL_MAP, /stay on the Chrome connection/);
  assert.match(guideText('desktop'), /desktop\.launch\("Typora", \{ activate: true \}\)/);
});

test('resolveWispUrl prefers freshly saved route over stale boot-time FLINT_WISP_BIDI_URL', () => {
  const home = tempHome();
  try {
    const savedUrl = 'ws://127.0.0.1:19422/session';
    const staleEnvUrl = 'ws://127.0.0.1:7749/session';
    writeFileSync(home.home + '-web-route.json', JSON.stringify({ engine: 'wisp', bidi: savedUrl }), 'utf8');
    assert.equal(
      wisp.resolveWispUrl({ AGENT_DESKTOP_HOME: home.home, FLINT_WISP_BIDI_URL: staleEnvUrl }),
      savedUrl
    );
    // Without a saved route, FLINT_WISP_BIDI_URL still applies.
    rmSync(home.home + '-web-route.json');
    assert.equal(
      wisp.resolveWispUrl({ AGENT_DESKTOP_HOME: home.home, FLINT_WISP_BIDI_URL: staleEnvUrl }),
      staleEnvUrl
    );
  } finally {
    home.drop();
  }
});

test('saved Chrome/Edge route takes precedence over ambient FLINT_WISP_BIDI_URL for subsequent web.open/web.read', async () => {
  const home = tempHome();
  const server = await startWispServer();
  try {
    await withEnv({ AGENT_DESKTOP_HOME: home.home, FLINT_WISP_BIDI_URL: server.url }, async () => {
      // 模拟 Chrome 连接成功后写入的路由文件（含 flags 且非 wisp 引擎）
      const chromeRoute = webPage.routeFor({ browser: 'chrome' });
      writeFileSync(home.home + '-web-route.json', JSON.stringify(chromeRoute), 'utf8');
      assert.equal(wisp.resolveWispUrl(), undefined);

      const calls = [];
      const page = createWeb({
        flags: ['--session', chromeRoute.session, '--auto-connect'],
        call: async args => {
          calls.push(args);
          if (args.includes('open')) return { url: 'https://example.test', title: 'Chrome Tab' };
          if (args.includes('snapshot')) return { origin: 'https://example.test', snapshot: '- heading "Chrome Tab"' };
          return {};
        },
        step: async (_name, _subject, run) => run(),
      });
      try {
        await page.web.open('https://example.test');
        const text = await page.web.read();
        assert.match(text, /Chrome Tab/);
        assert.ok(calls.some(args => args.includes('open')), 'web.open must dispatch to Chrome channel');
        assert.ok(calls.some(args => args.includes('snapshot')), 'web.read must dispatch to Chrome channel');
        assert.equal(server.state.sockets, 0, 'ambient FLINT_WISP_BIDI_URL must not hijack Chrome commands');
      } finally {
        await page.release();
      }

      // Edge 路由同样必须压过环境 FLINT_WISP_BIDI_URL
      const edgeRoute = webPage.routeFor({ cdp: 'ws://127.0.0.1:9333/devtools/browser/e', browser: 'edge' });
      writeFileSync(home.home + '-web-route.json', JSON.stringify(edgeRoute), 'utf8');
      assert.equal(wisp.resolveWispUrl(), undefined);

      // 断开 Chrome/Edge 路由后，残留有效 Wisp 环境变量仍可自动接管
      webPage.disconnect();
      assert.equal(wisp.resolveWispUrl(), server.url);

      // 损坏或非 loopback 的 Wisp 路由应回退尝试校验通过的 FLINT_WISP_BIDI_URL，而不是返回 undefined
      writeFileSync(
        home.home + '-web-route.json',
        JSON.stringify({ session: 'agent-desktop-web', engine: 'wisp', bidi: 'not-a-valid-url' }),
        'utf8',
      );
      assert.equal(wisp.resolveWispUrl(), server.url);
      writeFileSync(
        home.home + '-web-route.json',
        JSON.stringify({ session: 'agent-desktop-web', engine: 'wisp', bidi: 'ws://10.0.0.1:9333/session' }),
        'utf8',
      );
      assert.equal(wisp.resolveWispUrl(), server.url);
    });
  } finally {
    await server.close();
    home.drop();
  }
});

test('wisp-client withPage and connect unwrap plain values, fetch with cookies, and always release the BiDi slot', async () => {
  const wispClient = require('../lib/wisp-client');
  let active = 0;
  const server = await startWispServer({
    'session.new': async () => {
      if (active >= 1) throw new Error('Maximum number of active sessions');
      active++;
      return { sessionId: 'helper-sess', capabilities: {} };
    },
    'session.end': async () => {
      active = 0;
      return {};
    },
  });
  const http = await startHttpServer({
    '/api/data': (req, res) => {
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ ok: true, cookie: req.headers.cookie }));
    },
  });
  const home = tempHome();
  try {
    writeFileSync(home.home + '-web-route.json', JSON.stringify({ engine: 'wisp', bidi: server.url }), 'utf8');
    const port = Number(new URL(server.url).port);
    assert.equal(wispClient.resolveEndpoint(port), server.url);
    assert.equal(wispClient.resolveEndpoint(String(port)), server.url);
    assert.equal(wispClient.resolveEndpoint(undefined, { AGENT_DESKTOP_HOME: home.home }), server.url);

    // withPage runs against explicit URL and releases the session cleanly.
    const out = await wispClient.withPage(server.url, async page => {
      assert.equal(active, 1);
      await page.navigate('https://example.test/items');
      const obj = await page.eval('({ href: location.href, count: 3 })');
      const summed = await page.call((a, b) => a + b, [4, 5]);
      const api = await page.fetchJson(http.base + '/api/data');
      return { obj, summed, api };
    });
    assert.equal(active, 0);
    assert.deepEqual(out.obj, { href: 'https://example.test/items', count: 3 });
    assert.equal(out.summed, 9);
    assert.equal(out.api.json.ok, true);
    assert.equal(out.api.json.cookie, 'sid=abc');

    // Even when the user callback throws, withPage MUST release the single BiDi session slot.
    await assert.rejects(
      () => wispClient.withPage(port, async () => { throw new Error('boom'); }),
      /boom/
    );
    assert.equal(active, 0);

    // Subsequent connect succeeds immediately because the slot was freed.
    const page = await wispClient.connect(port);
    assert.equal(active, 1);
    assert.equal(await page.title(), 'Example');
    await page.close();
    assert.equal(active, 0);
  } finally {
    home.drop();
    await wisp.closeAll();
    await server.close();
    await http.close();
  }
});

test('W3C WebDriver BiDi string error frames surface real code/message and mid-handshake failures release session.end', async () => {
  const wispClient = require('../lib/wisp-client');
  assert.equal(
    wisp.formatBiDiError({ type: 'error', id: 2, error: 'session not created', message: 'Maximum number of active sessions' }),
    'session not created: Maximum number of active sessions'
  );
  assert.equal(
    wisp.formatBiDiError({ id: 3, error: { message: 'legacy object error' } }),
    'legacy object error'
  );

  let active = 0;
  let failGetTreeOnce = true;
  const server = await startWispServer({
    'session.new': async () => {
      if (active >= 1) {
        throw Object.assign(new Error('Maximum number of active sessions'), { bidiError: 'session not created' });
      }
      active++;
      return { sessionId: 'bidi-err-sess', capabilities: {} };
    },
    'browsingContext.getTree': async () => {
      if (failGetTreeOnce) {
        failGetTreeOnce = false;
        throw Object.assign(new Error('Context gone'), { bidiError: 'no such frame' });
      }
      return { contexts: [{ context: 'ctx-1', url: 'https://example.test/home', children: [] }] };
    },
    'session.end': async () => {
      active = 0;
      return {};
    },
  });
  try {
    // 1. Mid-handshake error surfaces real W3C BiDi code + message AND releases the newly created session via session.end.
    await assert.rejects(
      () => wispClient.connect(server.url),
      /browsingContext\.getTree failed: no such frame: Context gone/
    );
    assert.equal(active, 0, 'mid-handshake failure must call session.end to avoid orphaning Camoufox');

    // 2. Next connect succeeds because the slot was released cleanly.
    const held = await wispClient.connect(server.url);
    assert.equal(active, 1);
    try {
      // 3. A second concurrent client sees the real W3C BiDi error + Camoufox single-session hint (never "unknown BiDi error").
      await assert.rejects(
        () => wispClient.connect(server.url),
        /session\.new failed: session not created: Maximum number of active sessions.*fingerprint_browser_stop/
      );
    } finally {
      await held.close();
    }
    assert.equal(active, 0);
  } finally {
    await wisp.closeAll();
    await server.close();
  }
});

test('concurrent ensure() coalesces into one socket/session and reconnect re-applies data_only intercepts', async () => {
  let active = 0;
  let intercepts = 0;
  const server = await startWispServer({
    'session.new': async () => {
      await new Promise(resolve => setTimeout(resolve, 30));
      if (active >= 1) {
        throw Object.assign(new Error('Maximum number of active sessions'), { bidiError: 'session not created' });
      }
      active++;
      return { sessionId: 'coalesced-sess-' + active, capabilities: {} };
    },
    'session.end': async () => { active = 0; return {}; },
    'network.addIntercept': async () => ({ intercept: 'int-' + (++intercepts) }),
  });
  try {
    const client = new wisp.WispBiDi({ url: server.url, idleTimeoutMs: 0 });
    const [a, b] = await Promise.all([client.ensure(), client.ensure()]);
    assert.equal(server.state.sockets, 1, 'concurrent ensure() must share one WebSocket');
    assert.equal(a.sessionId, b.sessionId);

    await client.setResourcePolicy('data_only');
    assert.equal(intercepts, 1);

    // Simulate transport drop and reconnect.
    active = 0;
    await server.close();
    const server2 = await startWispServer({
      'session.new': async () => ({ sessionId: 'reconnected-sess', capabilities: {} }),
      'network.addIntercept': async () => ({ intercept: 'int-' + (++intercepts) }),
    });
    try {
      client.url = server2.url;
      await until(() => client.sessionId === undefined, 2000);
      await client.ensure();
      assert.equal(intercepts, 2, 'reconnect must re-register data_only intercept on the new BiDi session');
      await client.close();
    } finally {
      await server2.close();
    }
  } finally {
    await server.close().catch(() => {});
  }
});

test('wisp-client page.url() tracks active tab without shadowing TypeError and tapRead() cursor never skips entries', async () => {
  const wispClient = require('../lib/wisp-client');
  const tabs = [
    { context: 'ctx-1', url: 'https://example.test/tab1', children: [] },
    { context: 'ctx-2', url: 'https://example.test/tab2', children: [] },
  ];
  const server = await startWispServer({
    'browsingContext.getTree': async params => {
      if (params.root) {
        const hit = tabs.find(t => t.context === params.root);
        return { contexts: hit ? [hit] : [] };
      }
      return { contexts: tabs };
    },
  });
  try {
    const page = await wispClient.connect(server.url);
    try {
      await page.useTab('tab2');
      assert.equal(await page.url(), 'https://example.test/tab2');

      await page.tapStart({ patterns: ['api.example.test'], limit: 10 });
      server.emit('network.responseCompleted', { request: { request: 'r1', url: 'https://api.example.test/1', method: 'GET' }, response: { status: 200 } });
      server.emit('network.responseCompleted', { request: { request: 'r2', url: 'https://api.example.test/2', method: 'GET' }, response: { status: 200 } });
      await until(() => page.raw.tap.entries.length === 2);

      const p1 = await page.tapRead({ after: 0, limit: 1 });
      assert.deepEqual(p1.entries.map(e => e.requestId), ['r1']);
      const p2 = await page.tapRead({ after: p1.next, limit: 10 });
      assert.deepEqual(p2.entries.map(e => e.requestId), ['r2']);

      server.emit('network.responseCompleted', { request: { request: 'r3', url: 'https://api.example.test/3', method: 'GET' }, response: { status: 200 } });
      await until(() => page.raw.tap.entries.length === 3);
      const p3 = await page.tapRead({ after: p2.next, limit: 10 });
      assert.deepEqual(p3.entries.map(e => e.requestId), ['r3']);
    } finally {
      await page.close();
    }
  } finally {
    await server.close();
  }
});

test('wisp-http unwraps W3C BiDi BytesValue cookies and script-web retries late elements on Wisp', async () => {
  assert.equal(
    wispHttp.cookieHeader([
      { name: 'plain', value: 'v1' },
      { name: 'bidi_str', value: { type: 'string', value: 'v2' } },
      { name: 'bidi_b64', value: { type: 'base64', value: Buffer.from('v3').toString('base64') } },
    ]),
    'plain=v1; bidi_str=v2; bidi_b64=v3',
  );

  const server = await startWispServer();
  const home = tempHome();
  try {
    await withEnv({ FLINT_WISP_BIDI_URL: server.url, AGENT_DESKTOP_HOME: home.home }, async () => {
      const { web } = createWeb({
        call: () => { throw new Error('binary must not be called on Wisp'); },
        step: async (_name, _subject, run) => run(),
      });
      // Element appears asynchronously after 120ms — must retry instead of failing with `has no "find" command`.
      setTimeout(() => {
        server.state.elements.push({ tagName: 'BUTTON', text: '延迟按钮', attrs: {}, clicks: 0 });
      }, 120);
      await web.click('延迟按钮', { timeout: 2000 });
      const btn = server.state.elements.find(e => e.text === '延迟按钮');
      assert.equal(btn?.clicks, 1);
    });
  } finally {
    home.drop();
    await wisp.closeAll();
    await server.close();
  }
});

test('send() refreshes idle timer and socket.onclose clears it without poisoning reconnect', async () => {
  const server = await startWispServer();
  try {
    // 1. Continuous send() activity keeps an otherwise-short idleTimer alive.
    const activeClient = new wisp.WispBiDi({ url: server.url, idleTimeoutMs: 120 });
    await activeClient.ensure();
    for (let i = 0; i < 4; i++) {
      await new Promise(resolve => setTimeout(resolve, 50));
      await activeClient.send('browsingContext.getTree', { maxDepth: 0 });
    }
    assert.equal(activeClient.closed, false, 'active send() calls must keep the Wisp client open');
    await activeClient.close();

    // 2. Unexpected transport drop clears #idleTimer so waiting past idleTimeoutMs
    //    does NOT permanently mark the instance closed=true.
    const dropClient = new wisp.WispBiDi({ url: server.url, idleTimeoutMs: 60 });
    await dropClient.ensure();
    server.dropSockets();
    await new Promise(resolve => setTimeout(resolve, 140));
    assert.equal(dropClient.closed, false, 'socket drop must not poison client with closed=true');
    const reconnected = await dropClient.ensure();
    assert.ok(reconnected.sessionId, 'client must reconnect cleanly after waiting past idleTimeoutMs');
    await dropClient.close();

    // 3. idleTimeoutMs: 0 disables idle auto-close entirely.
    const resident = new wisp.WispBiDi({ url: server.url, idleTimeoutMs: 0 });
    await resident.ensure();
    await new Promise(resolve => setTimeout(resolve, 80));
    assert.equal(resident.closed, false);
    await resident.close();
  } finally {
    await wisp.closeAll();
    await server.close();
  }
});
