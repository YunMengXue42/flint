'use strict';

const { resolve } = require('node:path');

const IDLE_MS = '180000';
const USER_SESSION = 'agent-desktop-web';

function resolveIdleMs(env = process.env, fallback = IDLE_MS) {
  const raw = env?.AGENT_BROWSER_IDLE_TIMEOUT_MS;
  if (raw === undefined || raw === null) return fallback;
  const text = String(raw).trim();
  if (!text) return fallback;
  const num = Number(text);
  return Number.isFinite(num) && num >= 0 ? String(Math.floor(num)) : fallback;
}

function hasAttach(flags) {
  return Array.isArray(flags) && flags.some(arg => typeof arg === 'string' &&
    (arg === '--auto-connect' || arg === '--cdp' || arg.startsWith('--cdp=')));
}

// Only a launch with an explicit attach flag may bypass the private pool.
// A name alone must never cause a clean command to inherit the user's tabs.
function browserCommand(binary, args, env = process.env) {
  const at = args.indexOf('--session');
  const session = at < 0 ? env.AGENT_BROWSER_SESSION || 'default' : args[at + 1];
  const attachFlags = args.slice(0, args.includes('--json') ? args.indexOf('--json') : args.length);
  const attached = session === USER_SESSION && hasAttach(attachFlags);
  const probe = args.join(' ') === '--json session list';
  const httpOnly = args[0] === '--json' && args[1] === 'read' && /^https?:\/\//i.test(args[2]);
  if (!env.SLIPWING_GUARD && (env.SLIPWING_OWNER_PID || env.SLIPWING_GUARD_EPOCH)) {
    throw Object.assign(new Error('Managed browser guard is unavailable.'), { code: 'BROWSER_BUSY' });
  }
  // Check the entire argv before any fast path. An injected attach flag
  // after --json must not turn a managed or HTTP command into a user attach.
  if (env.SLIPWING_GUARD && args.some((arg, i) =>
    (i !== at && /^--session(?:=|$)/.test(arg)) ||
    (!attached && /^--(?:cdp|auto-connect)(?:=|$)/.test(arg)))) {
    throw Object.assign(new Error('Invalid or conflicting managed browser session.'), { code: 'INVALID_ARGS' });
  }
  if (attached || probe || httpOnly || !env.SLIPWING_GUARD) {
    // Persistent user-browser takeovers default to no idle auto-shutdown ('0')
    // while still honoring an explicit caller AGENT_BROWSER_IDLE_TIMEOUT_MS.
    const defaultIdle = attached ? '0' : IDLE_MS;
    return { binary, args, env: { ...env, AGENT_BROWSER_IDLE_TIMEOUT_MS: resolveIdleMs(env, defaultIdle) } };
  }
  if (!/^[\w][\w.-]{0,127}$/.test(session ?? '') || session === USER_SESSION ||
      args.some(arg => /^--(?:namespace|idle-timeout)(?:=|$)/.test(arg)) ||
      !/^[1-9]\d*$/.test(env.SLIPWING_OWNER_PID ?? '')) {
    throw Object.assign(new Error('Invalid or conflicting managed browser session.'), { code: 'INVALID_ARGS' });
  }
  const statusOnly = args.length === 3 && at === 0 && args[2] === '--flint-status';
  const childEnv = { ...env, AGENT_BROWSER_IDLE_TIMEOUT_MS: IDLE_MS };
  for (const key of ['AGENT_BROWSER_CDP', 'AGENT_BROWSER_AUTO_CONNECT', 'AGENT_BROWSER_SOCKET_DIR', 'AGENT_BROWSER_NAMESPACE', 'AGENT_BROWSER_SESSION_NAME', 'AGENT_BROWSER_PROFILE']) delete childEnv[key];
  return {
    binary: env.SLIPWING_GUARD,
    args: ['--flint-browser-call', env.SLIPWING_OWNER_PID, String(process.pid), session, resolve(binary), ...(statusOnly ? ['--flint-status'] : args)],
    env: childEnv,
  };
}

module.exports = { browserCommand, hasAttach, IDLE_MS, resolveIdleMs, USER_SESSION };
