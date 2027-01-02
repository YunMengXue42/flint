'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const { PassThrough } = require('node:stream');
const { once } = require('node:events');
const { spawn } = require('node:child_process');
const { mkdtempSync, rmSync, writeFileSync, existsSync, readFileSync } = require('node:fs');
const { tmpdir } = require('node:os');
const { join } = require('node:path');
const { setTimeout: delay } = require('node:timers/promises');
const { getEventListeners } = require('node:events');
const { browserCommand } = require('../lib/browser-command');
const { pageLease } = require('../lib/page-lease');
const { readPage } = require('../lib/page-read');
const { invoke } = require('../lib/script-call');
const { serve, toArgv, TOOLS } = require('../lib/mcp-server');

const env = { SLIPWING_GUARD: 'host', SLIPWING_OWNER_PID: '123', AGENT_BROWSER_IDLE_TIMEOUT_MS: '0',
  AGENT_BROWSER_AUTO_CONNECT: '1', AGENT_BROWSER_CDP: '9222', AGENT_BROWSER_NAMESPACE: 'personal' };

test('clean and named sessions have a bounded lifetime and never inherit the user endpoint', () => {
  for (const session of ['reader','space','agent-desktop-background','project-1']) {
    const args = ['--session', session, '--json', 'open', 'about:blank'];
    const cmd = browserCommand('agent-browser.exe', args, env);
    assert.equal(cmd.binary, 'host');
    assert.deepEqual(cmd.args.slice(0, 4), ['--flint-browser-call','123',String(process.pid),session]);
    assert.deepEqual(cmd.args.slice(5), args);
    assert.equal(cmd.env.AGENT_BROWSER_IDLE_TIMEOUT_MS, '180000');
    for (const key of ['AGENT_BROWSER_AUTO_CONNECT','AGENT_BROWSER_CDP','AGENT_BROWSER_NAMESPACE']) assert.equal(cmd.env[key], undefined);
  }
  assert.equal(env.AGENT_BROWSER_AUTO_CONNECT, '1');
  for (const bad of [['--session', 'agent-desktop-web'],['--session','../x'],['--namespace=private'],['--idle-timeout','0'],['--session','one','--session','two']]) {
    assert.throws(() => browserCommand('ab', bad, env), {code:'INVALID_ARGS'});
  }
});

test('plain HTTP read does not consume a browser slot and managed callers cannot lose their guard', () => {
  const cmd = browserCommand('ab', ['--json', 'read', 'https://example.org', '--timeout', '15000'], env);
  assert.equal(cmd.binary, 'ab');
  assert.throws(() => browserCommand('ab', ['open','about:blank'], { SLIPWING_OWNER_PID: '123' }), { code:'BROWSER_BUSY' });
});

test('resident host shuts down after the owning Flint process exits', { timeout: 10000 }, async () => {
  const home = mkdtempSync(join(tmpdir(), 'slip-host-'));
  const owner = spawn(process.execPath, ['-e','setInterval(()=>{},1000)'], { stdio:'ignore', windowsHide:true });
  const host = spawn(process.execPath, ['-e', `require(${JSON.stringify(require.resolve('../lib/host-server'))}).serve({ workflowPath:'unused', nativeBinary:'missing-fixture-executable' }).then(()=>console.log('ready'));`],
    { env:{ ...process.env, AGENT_DESKTOP_HOME:home, SLIPWING_GUARD:'fixture', SLIPWING_OWNER_PID:String(owner.pid) }, stdio:['ignore','pipe','pipe'], windowsHide:true });
  const exited = once(host, 'exit');
  try {
    await Promise.race([once(host.stdout, 'data'), exited.then(() => { throw new Error('host failed to start: ' + host.stderr.read()); })]);
    assert.ok(existsSync(join(home,'host','token')));
    owner.kill();
    const [code] = await Promise.race([exited, delay(6000, null, {ref:false}).then(() => { throw new Error('resident host remained alive'); })]);
    assert.equal(code, 0);
    assert.ok(!existsSync(join(home,'host','token')));
  } finally {
    if (host.exitCode == null) host.kill();
    if (!owner.killed) owner.kill();
    rmSync(home, { recursive:true, force:true });
  }
});

test('space status is a passive guard lookup, not a new agent-browser CLI launch', () => {
  const cmd = browserCommand('agent-browser.exe', ['--session', 'space', '--flint-status'], env);
  assert.equal(cmd.binary, 'host');
  assert.equal(cmd.args[3], 'space');
  assert.deepEqual(cmd.args.slice(5), ['--flint-status']);
});

test('managed sessions reject attach flags even after --json or on an HTTP fast path', () => {
  for (const flags of [['--cdp','9222'], ['--cdp=9222'], ['--auto-connect'], ['--auto-connect=true']]) {
    for (const args of [['--session','foo',...flags,'--json','open'], ['--json','tab','list',...flags],
      ['--json','read','https://example.org',...flags]]) {
      assert.throws(() => browserCommand('ab', args, env), {code:'INVALID_ARGS'});
    }
  }
  assert.throws(() => browserCommand('ab', ['--session','agent-desktop-web','--auto-connect','--session=foo'], env), {code:'INVALID_ARGS'});
});

test('saved inline CDP route can claim a tab only for USER_SESSION', () => {
  const { withRoute } = require('../lib/web-page');
  const home = mkdtempSync(join(tmpdir(), 'slip-attach-'));
  const prev = process.env.AGENT_DESKTOP_HOME;
  try {
    process.env.AGENT_DESKTOP_HOME = join(home, 'state');
    for (const session of ['agent-desktop-web', 'foo']) {
      const flags = ['--cdp=http://127.0.0.1:9333'];
      writeFileSync(join(home,'state-web-route.json'), JSON.stringify({ session, flags }));
      const calls = [];
      const data = withRoute('fixture', {url:'https://example.org'}, (_, args) => calls.push(args));
      assert.equal(data.route, session === 'foo' ? 'desktop' : 'web');
      assert.equal(calls.length, session === 'foo' ? 0 : 1);
      if (calls.length) assert.ok(calls[0].includes(flags[0]));
    }
  } finally {
    if (prev === undefined) delete process.env.AGENT_DESKTOP_HOME;
    else process.env.AGENT_DESKTOP_HOME = prev;
    rmSync(home, { recursive:true, force:true });
  }
});

test('space close surfaces BROWSER_BUSY and does not touch a sign-in window', async () => {
  const { space } = require('../lib/space');
  let touched = false;
  await assert.rejects(space('fixture', {close:true}, async () => {
    throw Object.assign(new Error('still retiring'), {code:'BROWSER_BUSY'});
  }, {close() { touched = true; }}), {code:'BROWSER_BUSY'});
  assert.equal(touched, false);
});

test('Chrome/Edge attach is not put in a browser kill job and keeps takeover alive', () => {
  for (const flags of [['--auto-connect'],['--cdp','ws://127.0.0.1:9300/devtools/browser/test'],['--cdp=http://127.0.0.1:9333']]) {
    const args = ['--session','agent-desktop-web', ...flags, '--json','tab','list'];
    const cmd = browserCommand('ab', args, env);
    assert.equal(cmd.binary, 'ab');
    assert.deepEqual(cmd.args, args);
    assert.equal(cmd.env.AGENT_BROWSER_IDLE_TIMEOUT_MS, '0');
  }
});

test('reader closes even the shared primary before unlocking, once only', async () => {
  const actions = [];
  const lease = pageLease(['--session','reader'], { own: true, hold: async () => ({close: () => actions.push('unlock')}), close: async name => actions.push(name) });
  await Promise.all([lease.flags(), lease.flags()]);
  await lease.release(); await lease.release();
  assert.deepEqual(actions, ['reader','unlock']);
});

test('overflow takes a real lease; failure cannot close another owner', async () => {
  let calls = 0;
  const lease = pageLease(['--session','reader'], { own:true, hold:async () => { calls++; }, close:async () => assert.fail('foreign close') });
  await assert.rejects(lease.flags(), { code: 'BROWSER_BUSY' });
  await lease.release();
  assert.equal(calls, 2);
});

test('read race aborts the losing renderer and waits for close, including render failure', async () => {
  for (const fail of [false, true]) {
    const actions = [];
    let plain;
    const answer = await readPage('fixture', 'https://example.org', async (_, args, options) => {
      if (args[0] === '--json') return new Promise(resolve => { plain = resolve; });
      if (args.includes('open')) {
        plain({ content:'ok'.repeat(400) });
        if (fail) throw new Error('no page');
        await new Promise((_, reject) => options.signal.addEventListener('abort', () => { actions.push('abort'); reject(options.signal.reason); }, {once:true}));
      }
      if (args.includes('close')) { await delay(5); actions.push('close'); return {}; }
      throw new Error('unexpected reader command');
    });
    assert.equal(answer.via, 'request');
    assert.deepEqual(actions, fail ? ['close'] : ['abort','close']);
  }
});

test('CLI timeout and success unregister abort listeners and release the child set', async () => {
  const control = new AbortController(), children = new Set();
  const opt = { signal:control.signal, children };
  await assert.rejects(invoke(process.execPath, ['-e','setInterval(()=>{},1000)'], { ...opt, timeout:80 }), { code:'TIMEOUT' });
  assert.equal(children.size, 0);
  assert.equal(getEventListeners(control.signal, 'abort').length, 0);
  await invoke(process.execPath, ['-e', 'console.log(JSON.stringify({ok:true,data:1}))'], opt);
  assert.equal(getEventListeners(control.signal, 'abort').length, 0);
  assert.equal(children.size, 0);
});

test('bad MCP arguments do not leave partial script files', () => {
  const prev = process.env.AGENT_DESKTOP_HOME;
  const dir = mkdtempSync(join(tmpdir(),'slipwing-args-'));
  try {
    process.env.AGENT_DESKTOP_HOME = dir;
    const tool = TOOLS.find(t => t.name === 'workflow_run');
    const args = {}; args.self = args;
    assert.throws(() => toArgv(tool, {script:'return 1',args}), /circular/i);
    assert.deepEqual(require('node:fs').readdirSync(join(dir,'mcp')), []);
  } finally {
    if (prev === undefined) delete process.env.AGENT_DESKTOP_HOME;
    else process.env.AGENT_DESKTOP_HOME = prev;
    rmSync(dir,{recursive:true,force:true});
  }
});

test('MCP EOF and request cancellation terminate the live workflow worker', { timeout: 12000 }, async () => {
  for (const cancel of [true, false]) {
    const dir = mkdtempSync(join(tmpdir(), 'slipwing-stop-'));
    const workflowPath = join(dir, 'cli.js'), marker = join(dir, 'pid');
    writeFileSync(workflowPath, `require('node:fs').writeFileSync(${JSON.stringify(marker)},String(process.pid));setTimeout(()=>{},5000);`);
    const input = new PassThrough(), output = new PassThrough();
    const done = serve({ workflowPath, input, output });
    try {
      input.write(JSON.stringify({ id: 1, method: 'tools/call', params: { name: 'workflow_read_url', arguments: {url:'https://example.org'} } }) + '\n');
      for (let i = 0; i < 100 && !existsSync(marker); i++) await delay(20);
      const pid = Number(readFileSync(marker,'utf8'));
      if (cancel) {
        input.write(JSON.stringify({ method:'notifications/cancelled',params:{requestId:1} }) + '\n');
        for (let i=0; i<100 && !output.readableLength; i++) await delay(10);
        assert.ok(output.readableLength);
      }
      input.end();
      await done;
      assert.throws(() => process.kill(pid, 0), {code:'ESRCH'});
    } finally { input.destroy(); rmSync(dir, {recursive:true,force:true}); }
  }
});

test('user-attached Chrome/Edge takeover defaults to no idle shutdown and honors explicit timeout', () => {
  const { resolveIdleMs } = require('../lib/browser-command');
  const { browserCallEnv } = require('../lib/web-page');
  const attachArgs = ['--session', 'agent-desktop-web', '--auto-connect', '--json', 'tab', 'list'];

  const defaultAttach = browserCommand('ab', attachArgs, { SLIPWING_GUARD: 'host', SLIPWING_OWNER_PID: '123' });
  assert.equal(defaultAttach.env.AGENT_BROWSER_IDLE_TIMEOUT_MS, '0');

  const explicitAttach = browserCommand('ab', attachArgs, {
    SLIPWING_GUARD: 'host',
    SLIPWING_OWNER_PID: '123',
    AGENT_BROWSER_IDLE_TIMEOUT_MS: '600000',
  });
  assert.equal(explicitAttach.env.AGENT_BROWSER_IDLE_TIMEOUT_MS, '600000');

  assert.equal(resolveIdleMs({}), '180000');
  assert.equal(resolveIdleMs({ AGENT_BROWSER_IDLE_TIMEOUT_MS: '0' }), '0');
  assert.equal(resolveIdleMs({ AGENT_BROWSER_IDLE_TIMEOUT_MS: '45000' }), '45000');
  assert.equal(resolveIdleMs({ AGENT_BROWSER_IDLE_TIMEOUT_MS: 'invalid' }), '180000');
  assert.equal(browserCallEnv(attachArgs, { AGENT_BROWSER_IDLE_TIMEOUT_MS: '300000' }).AGENT_BROWSER_IDLE_TIMEOUT_MS, '300000');
  assert.equal(browserCallEnv(['--session', 'clean-bg', '--json', 'open'], { AGENT_BROWSER_IDLE_TIMEOUT_MS: '300000' }).AGENT_BROWSER_IDLE_TIMEOUT_MS, '300000');
  assert.equal(browserCallEnv(['--session', 'clean-bg', '--json', 'open'], {}).AGENT_BROWSER_IDLE_TIMEOUT_MS, '180000');
});
