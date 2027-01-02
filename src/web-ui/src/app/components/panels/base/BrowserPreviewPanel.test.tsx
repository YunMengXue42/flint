// @vitest-environment jsdom

import React, { act } from 'react';
import { createRoot, type Root } from 'react-dom/client';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { CdpScreencastClient, computeCdpModifiers } from './cdpScreencastClient';

class FakeWebSocket {
  static OPEN = 1;
  static CONNECTING = 0;
  static CLOSED = 3;
  static instances: FakeWebSocket[] = [];

  readyState = FakeWebSocket.CONNECTING;
  sent: Array<Record<string, unknown>> = [];
  private listeners = new Map<string, Array<(event: { data?: string }) => void>>();

  constructor(public readonly url: string) {
    FakeWebSocket.instances.push(this);
  }

  addEventListener(type: string, cb: (event: { data?: string }) => void) {
    const arr = this.listeners.get(type) ?? [];
    arr.push(cb);
    this.listeners.set(type, arr);
  }

  removeEventListener(type: string, cb: (event: { data?: string }) => void) {
    const arr = this.listeners.get(type) ?? [];
    this.listeners.set(
      type,
      arr.filter(fn => fn !== cb),
    );
  }

  emit(type: string, event: { data?: string } = {}) {
    for (const cb of [...(this.listeners.get(type) ?? [])]) {
      cb(event);
    }
  }

  open() {
    this.readyState = FakeWebSocket.OPEN;
    this.emit('open');
  }

  send(raw: string) {
    const parsed = JSON.parse(raw) as Record<string, unknown>;
    this.sent.push(parsed);
    if (typeof parsed.id === 'number') {
      queueMicrotask(() => {
        this.emit('message', {
          data: JSON.stringify({ id: parsed.id, result: {} }),
        });
      });
    }
  }

  close() {
    this.readyState = FakeWebSocket.CLOSED;
    this.emit('close');
  }
}

describe('CdpScreencastClient', () => {
  const originalWebSocket = globalThis.WebSocket;

  beforeEach(() => {
    FakeWebSocket.instances = [];
    // @ts-expect-error test double
    globalThis.WebSocket = FakeWebSocket;
  });

  afterEach(() => {
    globalThis.WebSocket = originalWebSocket;
  });

  it('starts screencast, acks frames, tracks URL changes, and forwards input', async () => {
    const frames: string[] = [];
    const urls: string[] = [];
    const client = new CdpScreencastClient('ws://127.0.0.1:9333/devtools/page/abc', {
      onFrame: frame => frames.push(frame.data),
      onUrlChanged: url => urls.push(url),
    });

    const connectPromise = client.connect({
      width: 1200,
      height: 800,
      deviceScaleFactor: 1,
      initialUrl: 'https://github.com/Wei-Shaw/su',
      currentTargetUrl: 'about:blank',
    });

    const ws = FakeWebSocket.instances[0];
    expect(ws).toBeDefined();
    ws.open();
    await connectPromise;

    const methods = ws.sent.map(m => m.method);
    expect(methods).toContain('Page.enable');
    expect(methods).toContain('Emulation.setDeviceMetricsOverride');
    expect(methods).toContain('Page.startScreencast');
    expect(methods).toContain('Page.navigate');

    // Simulate incoming screencast frame
    ws.emit('message', {
      data: JSON.stringify({
        method: 'Page.screencastFrame',
        params: {
          data: 'ZmFrZS1qcGVn',
          sessionId: 42,
          metadata: { deviceWidth: 1200, deviceHeight: 800 },
        },
      }),
    });

    expect(frames).toEqual(['ZmFrZS1qcGVn']);
    expect(ws.sent.some(m => m.method === 'Page.screencastFrameAck')).toBe(true);

    // Simulate navigation event
    ws.emit('message', {
      data: JSON.stringify({
        method: 'Page.frameNavigated',
        params: { frame: { id: 'main', url: 'https://github.com/Wei-Shaw/su' } },
      }),
    });
    expect(urls).toEqual(['https://github.com/Wei-Shaw/su']);

    // Input forwarding
    client.dispatchMouseEvent({ type: 'mousePressed', x: 100, y: 200, button: 'left', clickCount: 1 });
    client.insertText('你好世界');
    expect(ws.sent.some(m => m.method === 'Input.dispatchMouseEvent')).toBe(true);
    expect(ws.sent.some(m => m.method === 'Input.insertText')).toBe(true);

    client.dispose();
    expect(ws.sent.some(m => m.method === 'Page.stopScreencast')).toBe(true);
  });

  it('computes CDP modifier bitmask accurately', () => {
    expect(computeCdpModifiers({ altKey: true, ctrlKey: true, shiftKey: true })).toBe(1 | 2 | 8);
    expect(computeCdpModifiers({ metaKey: true })).toBe(4);
  });

  it('rejects connect when the WebSocket closes before opening and rejects pending calls on dispose', async () => {
    const client = new CdpScreencastClient('ws://127.0.0.1:9333/devtools/page/preclose', {
      onFrame: () => {},
    });
    const pendingConnect = client.connect({ width: 800, height: 600 });
    const ws1 = FakeWebSocket.instances[0];
    ws1.close();
    await expect(pendingConnect).rejects.toThrow();

    const client2 = new CdpScreencastClient('ws://127.0.0.1:9333/devtools/page/pending', {
      onFrame: () => {},
    });
    const connect2 = client2.connect({ width: 800, height: 600 });
    const ws2 = FakeWebSocket.instances[1];
    ws2.open();
    await connect2;
    // Override send so the next RPC stays pending until dispose().
    ws2.send = () => {};
    const inflight = client2.send('Page.reload');
    client2.dispose();
    await expect(inflight).rejects.toThrow('CDP client disposed');
  });
});

const browserApiMocks = vi.hoisted(() => ({
  getStatus: vi.fn().mockResolvedValue({ installed: false, enabled: false }),
  openPreviewTarget: vi.fn(),
  closePreviewTarget: vi.fn().mockResolvedValue(true),
  launchProfile: vi.fn(),
}));

vi.mock('@/infrastructure/api/service-api/FingerprintBrowserAPI', () => ({
  fingerprintBrowserAPI: browserApiMocks,
}));

vi.mock('@/infrastructure/runtime', () => ({
  isDesktopRuntime: () => true,
}));

vi.mock('@/infrastructure/api/service-api/SystemAPI', () => ({
  systemAPI: { openExternal: vi.fn() },
}));

vi.mock('@/shared/notification-system', () => ({
  notificationService: { error: vi.fn(), success: vi.fn(), info: vi.fn() },
}));

import BrowserPreviewPanel from './BrowserPreviewPanel';

globalThis.IS_REACT_ACT_ENVIRONMENT = true;

describe('BrowserPreviewPanel iframe fallback', () => {
  let container: HTMLDivElement;
  let root: Root;

  beforeEach(() => {
    container = document.createElement('div');
    document.body.appendChild(container);
    root = createRoot(container);
  });

  afterEach(() => {
    act(() => root.unmount());
    container.remove();
  });

  it('renders iframe directly for localhost URLs without external hint', async () => {
    browserApiMocks.getStatus.mockResolvedValueOnce({ installed: false, enabled: false });
    await act(async () => {
      root.render(<BrowserPreviewPanel url="http://127.0.0.1:18086/readyz" />);
    });

    const iframe = container.querySelector('iframe');
    expect(iframe).not.toBeNull();
    expect(iframe?.getAttribute('src')).toBe('http://127.0.0.1:18086/readyz');
    expect(container.querySelector('.openbitfun-browser-preview__hint')).toBeNull();
  });

  it('stays in iframe mode when Camoufox is the active engine instead of probing CDP', async () => {
    browserApiMocks.openPreviewTarget.mockClear();
    browserApiMocks.getStatus.mockResolvedValueOnce({
      installed: true,
      enabled: true,
      engine: 'camoufox',
    });
    await act(async () => {
      root.render(<BrowserPreviewPanel url="https://example.test/" />);
    });
    await act(async () => {
      await Promise.resolve();
    });

    expect(container.querySelector('iframe')).not.toBeNull();
    expect(browserApiMocks.openPreviewTarget).not.toHaveBeenCalled();
  });

  it('closes the allocated preview target on unmount when Chromium live preview is active', async () => {
    const originalWs = globalThis.WebSocket;
    FakeWebSocket.instances = [];
    // @ts-expect-error test double
    globalThis.WebSocket = FakeWebSocket;
    try {
      browserApiMocks.closePreviewTarget.mockClear();
      browserApiMocks.getStatus.mockResolvedValueOnce({
        installed: true,
        enabled: true,
        engine: 'chromium',
      });
      browserApiMocks.openPreviewTarget.mockResolvedValueOnce({
        profileId: 'agent-default',
        cdpPort: 9333,
        cdpUrl: 'http://127.0.0.1:9333',
        targetId: 'target-leak-check',
        pageWsUrl: 'ws://127.0.0.1:9333/devtools/page/target-leak-check',
        url: 'https://example.test/',
        title: 'Example',
      });

      await act(async () => {
        root.render(<BrowserPreviewPanel url="https://example.test/" />);
      });
      for (let i = 0; i < 4; i += 1) {
        await act(async () => {
          await Promise.resolve();
        });
      }
      expect(browserApiMocks.openPreviewTarget).toHaveBeenCalledTimes(1);

      await act(async () => {
        root.unmount();
      });
      expect(browserApiMocks.closePreviewTarget).toHaveBeenCalledWith(
        'agent-default',
        'target-leak-check',
      );
      root = createRoot(container);
    } finally {
      globalThis.WebSocket = originalWs;
    }
  });

  it('auto-reconnects after an unexpected live CDP disconnect and stops after retry budget', async () => {
    vi.useFakeTimers();
    const originalWs = globalThis.WebSocket;
    FakeWebSocket.instances = [];
    // @ts-expect-error test double
    globalThis.WebSocket = FakeWebSocket;
    const targetPayload = {
      profileId: 'agent-default',
      cdpPort: 9333,
      cdpUrl: 'http://127.0.0.1:9333',
      targetId: 'target-reconnect-check',
      pageWsUrl: 'ws://127.0.0.1:9333/devtools/page/target-reconnect-check',
      url: 'https://example.test/',
      title: 'Example',
    };
    try {
      browserApiMocks.openPreviewTarget.mockClear();
      browserApiMocks.openPreviewTarget.mockResolvedValue(targetPayload);
      browserApiMocks.getStatus.mockResolvedValueOnce({
        installed: true,
        enabled: true,
        engine: 'chromium',
      });

      const flush = async () => {
        for (let i = 0; i < 6; i += 1) {
          await act(async () => {
            await Promise.resolve();
          });
        }
      };

      await act(async () => {
        root.render(<BrowserPreviewPanel url="https://example.test/" />);
      });
      await flush();

      const ws1 = FakeWebSocket.instances[0];
      expect(ws1).toBeDefined();
      await act(async () => {
        ws1.open();
      });
      await flush();

      // Unexpected close after connecting triggers first retry at 1000ms.
      await act(async () => {
        ws1.close();
      });
      expect(browserApiMocks.openPreviewTarget).toHaveBeenCalledTimes(1);

      await act(async () => {
        await vi.advanceTimersByTimeAsync(1000);
      });
      await flush();
      expect(browserApiMocks.openPreviewTarget).toHaveBeenCalledTimes(2);

      // Reconnected socket opens; resetting budget and staying clean on unmount.
      const ws2 = FakeWebSocket.instances[1];
      expect(ws2).toBeDefined();
      await act(async () => {
        ws2.open();
      });
      await flush();

      // Exhaust 3 consecutive reconnect attempts (1s, 2s, 4s).
      for (const waitMs of [1000, 2000, 4000]) {
        const current = FakeWebSocket.instances[FakeWebSocket.instances.length - 1];
        await act(async () => {
          current.close();
        });
        await act(async () => {
          await vi.advanceTimersByTimeAsync(waitMs);
        });
        await flush();
      }
      expect(browserApiMocks.openPreviewTarget).toHaveBeenCalledTimes(5);

      const finalWs = FakeWebSocket.instances[FakeWebSocket.instances.length - 1];
      await act(async () => {
        finalWs.close();
      });
      await act(async () => {
        await vi.advanceTimersByTimeAsync(10_000);
      });
      await flush();
      expect(browserApiMocks.openPreviewTarget).toHaveBeenCalledTimes(5);
    } finally {
      globalThis.WebSocket = originalWs;
      vi.useRealTimers();
    }
  });
});
