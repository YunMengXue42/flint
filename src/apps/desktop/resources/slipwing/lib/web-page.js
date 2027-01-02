'use strict';

const { execFileSync } = require('node:child_process');
const { mkdirSync, readFileSync, rmSync, writeFileSync } = require('node:fs');
const { homedir } = require('node:os');
const { dirname, join } = require('node:path');
const { setTimeout: delay } = require('node:timers/promises');

const { hasAttach, IDLE_MS, resolveIdleMs, USER_SESSION: SESSION } = require('./browser-command');
const ROUTED = new Set(['click', 'type', 'edit', 'follow']);
const DESKTOP_ONLY = ['human', 'seed', 'visible', 'interval-ms', 'multiline', 'at', 'after', 'nth', 'stdin'];
const { parseWispUrl, resolveWispUrl, forUrl: wispForUrl, idleTimeoutMs } = require('./wisp-bidi');
const CONNECT_WAIT_MS = 120000;
const COMMAND_WAIT_MS = 20000;
const ROUTE_PROBE_MS = 4000;
const NO_ANSWER = 'The browser connection did not answer.';
const NAVIGATION_WAIT_MS = 7000;
const EXPECT_WAIT_MS = '3500';
const MISS = /not found|no element|no match|did not match|could not find|unable to find|found 0/i;
const EDGE_DEBUG_GUIDE = 'Open edge://inspect/#remote-debugging in Microsoft Edge and enable remote debugging first. 请在 Edge 地址栏打开 edge://inspect/#remote-debugging 并开启远程调试后再连接。';

function invalid(message) {
  return Object.assign(new Error(message), { code: 'INVALID_ARGS' });
}

function routeFile() {
  // Beside the state root, never inside it: the CLI must be the one to create that private folder.
  return (process.env.AGENT_DESKTOP_HOME ?? join(homedir(), '.agent-desktop')) + '-web-route.json';
}

function savedRoute() {
  try { return JSON.parse(readFileSync(routeFile(), 'utf8')); } catch { return undefined; }
}

function isUserTakeoverCall(args) {
  if (!Array.isArray(args)) return false;
  const at = args.indexOf('--session');
  if (at >= 0 && args[at + 1] === SESSION) return true;
  return args.some(arg => typeof arg === 'string' &&
    (arg === '--auto-connect' || arg === '--cdp' || arg.startsWith('--cdp=') || arg.startsWith('--session=' + SESSION)));
}

/**
 * Computes child env for `agent-browser` invocations:
 * - User Chrome/Edge takeover sessions default to `0` (keep daemon alive) so
 *   approved remote-debugging prompts do not expire after 3 minutes of idle.
 * - Clean/background sessions fall back to `IDLE_MS` (`180000`) unless the
 *   caller explicitly provides `AGENT_BROWSER_IDLE_TIMEOUT_MS`.
 */
function browserCallEnv(args, env = process.env) {
  const fallback = isUserTakeoverCall(args) ? '0' : IDLE_MS;
  return { ...env, AGENT_BROWSER_IDLE_TIMEOUT_MS: resolveIdleMs(env, fallback) };
}

function call(binary, args, timeout) {
  let out;
  try {
    const env = browserCallEnv(args, process.env);
    out = execFileSync(binary, args, { encoding: 'utf8', windowsHide: true, timeout, env, maxBuffer: 8 * 1024 * 1024, stdio: ['ignore', 'pipe', 'pipe'] });
  } catch (err) {
    if (!err.stdout) throw new Error(NO_ANSWER);
    out = err.stdout;
  }
  const reply = JSON.parse(out);
  if (!(reply.success ?? reply.ok)) throw new Error(String(reply.error?.message ?? reply.error ?? 'The browser refused the command.'));
  return reply.data;
}

function browser(binary, route, wait = COMMAND_WAIT_MS, run = call) {
  if (route.session !== SESSION || !hasAttach(route.flags) || route.flags.some(flag => /^--session(?:=|$)/.test(flag))) {
    throw invalid('No live attach route. Reconnect the browser first.');
  }
  return (...command) => run(binary, ['--session', route.session, ...route.flags, '--json', ...command], wait);
}

/** The Wisp BiDi address a connect call asks for: `bidi`, a ws:// loopback address, or undefined for the Chrome channel. */
function bidiTarget(cdp) {
  const raw = String(cdp ?? '').trim();
  if (!raw) return undefined;
  if (/^wss?:\/\/[^/]+\/devtools\//i.test(raw)) return undefined;
  if (/^wss?:\/\//i.test(raw) || /^(bidi|wisp|camoufox)$/i.test(raw)) return parseWispUrl(raw);
  return undefined;
}

/** Connects to the Wisp engine, saves its route and answers the same receipt a Chrome connect does. */
async function wispConnect(bidi) {
  const wisp = wispForUrl(bidi, { idleTimeoutMs: idleTimeoutMs() });
  try {
    const info = await wisp.ensure();
    const route = { session: SESSION, engine: 'wisp', bidi };
    mkdirSync(dirname(routeFile()), { recursive: true });
    writeFileSync(routeFile(), JSON.stringify(route));
    return { connected: true, session: route.session, tabs: info.tabs ?? 0, engine: 'wisp' };
  } finally {
    // 探测并持久化路由后立即释放 BiDi 会话，避免短命 CLI 子进程挂起或占死单一 active session 槽位
    await wisp.close().catch(() => {});
  }
}

/** Reads the browser WebSocket endpoint Edge recorded while remote debugging was on. */
function edgeCdpUrl(localAppData = process.env.LOCALAPPDATA) {
  if (!localAppData) throw new Error('Microsoft Edge remote debugging is unavailable on this platform. ' + EDGE_DEBUG_GUIDE);
  const file = join(localAppData, 'Microsoft', 'Edge', 'User Data', 'DevToolsActivePort');
  let content;
  try { content = readFileSync(file, 'utf8'); } catch (err) {
    throw new Error(`Microsoft Edge is not running with remote debugging (${err.code ?? err.message}). ` + EDGE_DEBUG_GUIDE);
  }
  const [portLine = '', pathLine = ''] = content.split(/\r?\n/);
  const portText = portLine.trim();
  const port = /^\d+$/.test(portText) ? Number(portText) : NaN;
  const path = pathLine.trim();
  if (!Number.isInteger(port) || port <= 0 || port > 65535 || !path.startsWith('/') || /[\s\u0000-\u001f\u007f]/.test(path)) {
    throw new Error('The Edge DevToolsActivePort file is malformed. ' + EDGE_DEBUG_GUIDE);
  }
  return `ws://127.0.0.1:${port}${path}`;
}

/** The browser a connect call may target: the user's own Chrome, or their Edge over CDP. */
function connectTarget(browser) {
  if (browser === undefined || browser === null || String(browser).trim() === '') return undefined;
  const kind = String(browser).trim().toLowerCase();
  if (kind === 'chrome' || kind === 'edge') return kind;
  throw invalid(`connect --browser takes chrome or edge, not '${browser}'.`);
}

/** The route a connect call persists. A Chrome connect keeps the legacy shape (no browser field). */
function routeFor({ cdp, browser } = {}) {
  const kind = connectTarget(browser);
  return {
    session: SESSION,
    ...(kind === 'edge' ? { browser: 'edge' } : {}),
    flags: cdp ? ['--cdp', cdp, '--pin-tab'] : ['--auto-connect'],
  };
}

/** Opens the one connection later commands reuse: the Wisp engine, the user's Chrome, or their Edge (which may ask to allow it). */
async function connect(binary, { cdp, browser } = {}) {
  const kind = connectTarget(browser);
  if (kind === 'edge' && !cdp) cdp = edgeCdpUrl();
  // An explicit browser (--browser chrome|edge) or an explicit --cdp names
  // the engine itself, so a saved Wisp route / FLINT_WISP_BIDI_URL must never
  // hijack it. The implicit Wisp fallback applies only to a bare `connect`.
  const bidi = bidiTarget(cdp) ?? (cdp || kind ? undefined : resolveWispUrl());
  if (bidi && kind === 'edge') throw invalid('connect --browser edge takes a DevTools address, not a Wisp BiDi engine address.');
  if (bidi && kind === 'chrome') throw invalid('connect --browser chrome takes a DevTools address, not a Wisp BiDi engine address.');
  if (bidi) return wispConnect(bidi);
  if (!binary) throw new Error('Set AGENT_BROWSER_BIN to the installed agent-browser executable.');
  const route = routeFor({ cdp, browser: kind });
  const { tabs } = call(binary, ['--session', route.session, ...route.flags, '--json', 'tab', 'list'], CONNECT_WAIT_MS);
  mkdirSync(dirname(routeFile()), { recursive: true });
  writeFileSync(routeFile(), JSON.stringify(route));
  return { connected: true, session: route.session, tabs: tabs.length, ...(kind === 'edge' ? { browser: 'edge' } : {}) };
}

function disconnect() {
  rmSync(routeFile(), { force: true });
  return { connected: false };
}

function decoded(page) {
  try { return JSON.parse(Buffer.from(page, 'base64url').toString()); } catch { return undefined; }
}

function encoded(saved) {
  return Buffer.from(JSON.stringify(saved)).toString('base64url');
}

function claim(ab, { url, title }) {
  if (title) {
    try { return ab('tab', 'claim', '--url', url, '--title', title); } catch (err) {
      if (err.message === NO_ANSWER) throw err;
    }
  }
  return ab('tab', 'claim', '--url', url);
}

/**
 * Marks a page handle as reachable over the connection when its tab can be bound. Reading a page
 * must not hang on a browser that is closed or is waiting for its user to allow the connection, so
 * the connection gets a few seconds to answer and is asked once. `connect` is the command that waits.
 */
function withRoute(binary, data, run = call) {
  const route = savedRoute();
  if (!route || !binary) return { ...data, route: 'desktop' };
  if (route.engine === 'wisp') {
    return {
      ...data, route: 'wisp',
      page: encoded({ ...decoded(data.page), route: 'wisp', title: data.title }),
      route_note: 'The web route is the Wisp engine. Page steps read and act with the engine helpers (web.open/read/text/eval and the network or cookie actions); clicks and fills by name need the Chrome connection.',
    };
  }
  try {
    claim(browser(binary, route, ROUTE_PROBE_MS, run), data);
    return { ...data, page: encoded({ ...decoded(data.page), route: 'web', title: data.title }), route: 'web' };
  } catch (err) {
    const browserLabel = route.browser === 'edge' ? 'Microsoft Edge' : 'Chrome';
    return { ...data, route: 'desktop', ...(err.message === NO_ANSWER
      ? { route_note: `The saved ${browserLabel} connection did not answer within ` + ROUTE_PROBE_MS / 1000 + ' s, so page commands use the real mouse and keyboard. Run connect to restore the background route.' }
      : {}) };
  }
}

function plainText(value) {
  return typeof value === 'string' && value.length > 0 && !value.startsWith('-') && !/[\t\r\n]/.test(value);
}

function usable(command, values) {
  if (!ROUTED.has(command) || !values.page || DESKTOP_ONLY.some(key => values[key] !== undefined)) return false;
  if (command === 'type' || command === 'edit') return Boolean(values.field) && plainText(values.value);
  if (command === 'click') return Boolean(values.on) && !values.on.startsWith('-');
  return Boolean(values.link) !== Boolean(values.button) && !(values.link ?? values.button).startsWith('-');
}

function firstHit(attempts) {
  let last;
  for (const attempt of attempts) {
    try { return attempt(); } catch (err) {
      last = err;
      if (!MISS.test(err.message)) throw err;
    }
  }
  throw last;
}

function onField(ab, name, action, ...value) {
  return firstHit(['label', 'placeholder', 'near'].map(by => () => ab('find', by, name, action, ...value, '--exact')));
}

function press(ab, name, role) {
  const by = role ? [['role', role]] : [['text'], ['role', 'button'], ['role', 'link']];
  return firstHit(by.map(([kind, value]) => () => kind === 'text'
    ? ab('find', 'text', name, 'click', '--exact')
    : ab('find', 'role', value, 'click', '--name', name, '--exact')));
}

function delivery(receipt) {
  return receipt?.verified === true ? 'delivered_verified' : 'delivered_unverified';
}

function typeText(ab, { field, value, replace }) {
  onField(ab, field, 'click');
  if (replace) {
    ab('press', 'Control+a');
    ab('press', 'Delete');
  }
  ab('keyboard', 'type', value);
  const now = ab('eval', 'document.activeElement && document.activeElement.value').result;
  return typeof now === 'string' && (replace ? now === value : now.includes(value));
}

async function followControl(ab, saved, { page, link, button, 'expect-url': expected }) {
  const reply = press(ab, link ?? button, link ? 'link' : 'button');
  if (reply?.receipt?.effects?.new_tab) {
    throw Object.assign(new Error('Control already clicked. It opened a new tab. Run current to take it over.'),
      { code: 'ACTION_FAILED', disposition: { delivery: 'delivered_unverified', retry: 'unsafe' } });
  }
  const until = Date.now() + NAVIGATION_WAIT_MS;
  do {
    const { url } = ab('get', 'url');
    if (url !== saved.url && (!expected || url === expected)) {
      const { title } = ab('get', 'title');
      return { page: encoded({ ...saved, url, title }), url, title, navigation: 'same-tab', route: 'web' };
    }
    await delay(100);
  } while (Date.now() < until);
  throw Object.assign(new Error('Control already clicked. The expected destination was not observed. Inspect current before repeating.'),
    { code: 'ACTION_FAILED', disposition: { delivery: 'delivered_unverified', retry: 'unsafe' }, page });
}

/**
 * Runs a page command over the connection. Returns undefined when this command
 * or this page has to use the desktop route instead.
 */
async function webPerform(binary, command, values) {
  if (!binary || !usable(command, values)) return undefined;
  const route = savedRoute();
  const saved = decoded(values.page);
  if (!route || saved?.route !== 'web') return undefined;
  const ab = browser(binary, route);
  try {
    claim(ab, saved);
  } catch {
    try { ab('tab', 'list'); } catch { return undefined; }
    throw new Error('The page navigated. Read it with current --page before acting.');
  }
  const { page, field, on, role } = values;
  switch (command) {
    case 'type':
      return { page, field, verified: typeText(ab, values), route: 'web' };
    case 'edit': {
      const reply = onField(ab, field, 'fill', values.value);
      return { page, url: saved.url, field, delivery: delivery(reply?.receipt), route: 'web' };
    }
    case 'click': {
      const reply = press(ab, on, role);
      const report = { page, on, delivery: delivery(reply?.receipt), route: 'web' };
      if (!values['expect-text']) return report;
      try {
        ab('wait', '--text', values['expect-text'], '--timeout', EXPECT_WAIT_MS);
        return { ...report, expected_text: values['expect-text'], verified: true };
      } catch {
        return { ...report, expected_text: values['expect-text'], verified: false };
      }
    }
    default:
      return followControl(ab, saved, values);
  }
}

/**
 * Flags for page commands that work in the user's running Chrome or Edge. They reuse
 * the connection `connect` opened, so Chrome asks for approval once, not once
 * per command family, and an Edge connect replays its saved CDP address.
 */
function chromeFlags(expectedBrowser) {
  const expected = expectedBrowser ? connectTarget(expectedBrowser) : undefined;
  const route = savedRoute();
  if (expected) {
    if (!route) {
      throw new Error(`No saved ${expected} route. Reconnect to ${expected} first (workflow connect --browser ${expected}).`);
    }
    if (route.engine === 'wisp') {
      throw new Error(`Saved route is a Wisp engine route, not ${expected}. Reconnect to ${expected} first (workflow connect --browser ${expected}).`);
    }
    const routeBrowser = route.browser === 'edge' ? 'edge' : 'chrome';
    if (routeBrowser !== expected) {
      throw new Error(`Saved route targets ${routeBrowser}, not ${expected}. Reconnect to ${expected} first (workflow connect --browser ${expected}).`);
    }
    return ['--session', route.session, ...route.flags];
  }
  if (!route || route.engine === 'wisp') return ['--session', SESSION, '--auto-connect'];
  return ['--session', route.session, ...route.flags];
}

module.exports = { bidiTarget, browserCallEnv, connectTarget, connect, disconnect, webPerform, withRoute, usable, chromeFlags, routeFor, edgeCdpUrl };
