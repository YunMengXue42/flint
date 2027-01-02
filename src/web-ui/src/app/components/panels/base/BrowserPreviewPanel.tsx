import React, { useCallback, useEffect, useRef, useState } from 'react';
import {
  ArrowLeft,
  ArrowRight,
  ExternalLink,
  Globe,
  Monitor,
  RefreshCw,
  Shield,
} from 'lucide-react';
import {
  fingerprintBrowserAPI,
  type PreviewTargetInfo,
} from '@/infrastructure/api/service-api/FingerprintBrowserAPI';
import { systemAPI } from '@/infrastructure/api/service-api/SystemAPI';
import { isDesktopRuntime } from '@/infrastructure/runtime';
import { notificationService } from '@/shared/notification-system';
import {
  CdpScreencastClient,
  computeCdpModifiers,
  type ScreencastFrame,
} from './cdpScreencastClient';
import './BrowserPreviewPanel.scss';

export interface BrowserPreviewPanelProps {
  url?: string;
  title?: string;
  resizeSuspended?: boolean;
}

type PreviewRenderMode = 'live' | 'iframe';

export function normalizePreviewUrl(raw?: string): string {
  const trimmed = String(raw ?? '').trim();
  if (!trimmed) return '';
  // Reject control characters and whitespace inside URL input
  if (/[\u0000-\u001f\u007f\s]/.test(trimmed)) return '';
  // If an explicit scheme is present (RFC 3986 scheme syntax), only allow http: or https:
  const schemeMatch = /^([a-zA-Z][a-zA-Z0-9+.-]*):/.exec(trimmed);
  let candidate: string;
  if (schemeMatch) {
    const scheme = schemeMatch[1].toLowerCase();
    const restAfterColon = trimmed.slice(schemeMatch[0].length);
    // Distinguish `host:port` (e.g. `localhost:3000`, `example.com:8443/app`) from an explicit URI scheme.
    if (/^\d+(?:[/?#]|$)/.test(restAfterColon)) {
      candidate = `https://${trimmed}`;
    } else if (scheme === 'http' || scheme === 'https') {
      if (!/^https?:\/\//i.test(trimmed)) {
        return '';
      }
      candidate = trimmed;
    } else {
      return '';
    }
  } else if (trimmed.startsWith('//')) {
    return '';
  } else {
    candidate = `https://${trimmed}`;
  }
  try {
    const parsed = new URL(candidate);
    if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') {
      return '';
    }
    if (!parsed.hostname) {
      return '';
    }
    return parsed.toString();
  } catch {
    return '';
  }
}

export function isSameOriginAsHost(url: string, hostOrigin?: string): boolean {
  const origin = hostOrigin ?? (typeof window !== 'undefined' ? window.location?.origin : undefined);
  if (!origin || origin === 'null') return false;
  try {
    return new URL(url).origin === origin;
  } catch {
    return false;
  }
}

export function resolvePreviewIframeSandbox(url: string, hostOrigin?: string): string {
  if (isSameOriginAsHost(url, hostOrigin)) {
    // Never combine `allow-scripts` with `allow-same-origin` on a same-origin document:
    // doing so lets the embedded page remove its own sandbox attribute and access the host DOM/IPC.
    return 'allow-scripts allow-forms allow-popups allow-downloads';
  }
  return 'allow-scripts allow-same-origin allow-forms allow-popups allow-downloads';
}
function isLocalUrl(url: string): boolean {
  try {
    const host = new URL(url).hostname.toLowerCase();
    return host === 'localhost' || host === '127.0.0.1' || host === '::1' || host.endsWith('.local');
  } catch {
    return false;
  }
}

function pointerButtonName(button: number): 'left' | 'middle' | 'right' | 'none' {
  if (button === 0) return 'left';
  if (button === 1) return 'middle';
  if (button === 2) return 'right';
  return 'none';
}

export const BrowserPreviewPanel: React.FC<BrowserPreviewPanelProps> = ({
  url,
  title,
  resizeSuspended = false,
}) => {
  const initialUrl = normalizePreviewUrl(url);
  const [activeUrl, setActiveUrl] = useState(initialUrl);
  const [draftUrl, setDraftUrl] = useState(initialUrl);
  const [reloadNonce, setReloadNonce] = useState(0);
  const [launchingFp, setLaunchingFp] = useState(false);

  const isDesktop = isDesktopRuntime();
  const [kernelReady, setKernelReady] = useState<boolean | null>(isDesktop ? null : false);
  const [renderMode, setRenderMode] = useState<PreviewRenderMode>('iframe');
  const [liveState, setLiveState] = useState<'idle' | 'connecting' | 'connected' | 'error'>('idle');
  const [liveError, setLiveError] = useState<string | null>(null);
  const [hasFrame, setHasFrame] = useState(false);

  const viewportRef = useRef<HTMLDivElement | null>(null);
  const canvasRef = useRef<HTMLCanvasElement | null>(null);
  const imeInputRef = useRef<HTMLInputElement | null>(null);
  const clientRef = useRef<CdpScreencastClient | null>(null);
  const targetRef = useRef<PreviewTargetInfo | null>(null);
  const deviceSizeRef = useRef<{ width: number; height: number }>({ width: 1024, height: 720 });
  const lastMoveTsRef = useRef<number>(0);
  const composingRef = useRef<boolean>(false);
  const reconnectAttemptsRef = useRef<number>(0);
  const reconnectTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const hadConnectedRef = useRef<boolean>(false);

  const releasePreviewTarget = useCallback(() => {
    const owned = targetRef.current;
    targetRef.current = null;
    if (owned) {
      void fingerprintBrowserAPI.closePreviewTarget(owned.profileId, owned.targetId).catch(() => {});
    }
  }, []);

  useEffect(() => () => {
    releasePreviewTarget();
  }, [releasePreviewTarget]);

  const renderModeRef = useRef<PreviewRenderMode>(renderMode);
  useEffect(() => {
    renderModeRef.current = renderMode;
  }, [renderMode]);

  useEffect(() => {
    const next = normalizePreviewUrl(url);
    setActiveUrl(next);
    setDraftUrl(next);
    if (clientRef.current && renderModeRef.current === 'live' && next) {
      void clientRef.current.navigate(next).catch(() => {});
    }
  }, [url]);

  // Detect if managed fingerprint-chromium kernel is installed & enabled; if so, prefer live mode.
  useEffect(() => {
    if (!isDesktop) {
      setKernelReady(false);
      setRenderMode('iframe');
      return;
    }
    let cancelled = false;
    void fingerprintBrowserAPI
      .getStatus()
      .then(status => {
        if (cancelled) return;
        const ready = Boolean(status.installed && status.enabled && status.engine !== 'camoufox');
        setKernelReady(ready);
        if (ready) {
          setRenderMode('live');
        }
      })
      .catch(() => {
        if (!cancelled) {
          setKernelReady(false);
          setRenderMode('iframe');
        }
      });
    return () => {
      cancelled = true;
    };
  }, [isDesktop]);

  const drawFrame = useCallback((frame: ScreencastFrame) => {
    const canvas = canvasRef.current;
    if (!canvas) return;
    if (frame.metadata.deviceWidth > 0 && frame.metadata.deviceHeight > 0) {
      deviceSizeRef.current = {
        width: frame.metadata.deviceWidth,
        height: frame.metadata.deviceHeight,
      };
    }
    const img = new Image();
    img.onload = () => {
      const ctx = canvas.getContext('2d');
      if (!ctx) return;
      if (canvas.width !== img.naturalWidth || canvas.height !== img.naturalHeight) {
        canvas.width = img.naturalWidth;
        canvas.height = img.naturalHeight;
      }
      ctx.drawImage(img, 0, 0);
      setHasFrame(true);
    };
    img.src = `data:image/jpeg;base64,${frame.data}`;
  }, []);

  // Navigation uses the existing client. Only snapshot the URL when starting a connection.
  const activeUrlRef = useRef(activeUrl);
  useEffect(() => {
    activeUrlRef.current = activeUrl;
  }, [activeUrl]);
  const hasActiveUrl = Boolean(activeUrl);

  // Connect live CDP Screencast whenever `renderMode === 'live'`.
  useEffect(() => {
    if (reconnectTimerRef.current) {
      clearTimeout(reconnectTimerRef.current);
      reconnectTimerRef.current = null;
    }
    const connectionUrl = activeUrlRef.current;
    if (renderMode !== 'live' || !hasActiveUrl || !connectionUrl) {
      reconnectAttemptsRef.current = 0;
      hadConnectedRef.current = false;
      clientRef.current?.dispose();
      clientRef.current = null;
      releasePreviewTarget();
      setLiveState('idle');
      setHasFrame(false);
      return;
    }

    let cancelled = false;
    setLiveState('connecting');
    setLiveError(null);
    setHasFrame(false);

    const scheduleReconnect = () => {
      if (cancelled || !hadConnectedRef.current) return;
      const attempt = reconnectAttemptsRef.current;
      if (attempt >= 3) return;
      reconnectAttemptsRef.current = attempt + 1;
      const delayMs = 1000 * Math.pow(2, attempt);
      reconnectTimerRef.current = setTimeout(() => {
        reconnectTimerRef.current = null;
        if (!cancelled) {
          setReloadNonce(n => n + 1);
        }
      }, delayMs);
    };

    const start = async () => {
      try {
        const previousTargetId = targetRef.current?.targetId;
        const target = await fingerprintBrowserAPI.openPreviewTarget({
          url: connectionUrl,
          targetId: previousTargetId,
        });
        if (cancelled) {
          if (target.targetId !== previousTargetId) {
            void fingerprintBrowserAPI.closePreviewTarget(target.profileId, target.targetId).catch(() => {});
          }
          return;
        }
        targetRef.current = target;

        const rect = viewportRef.current?.getBoundingClientRect();
        const width = rect && rect.width >= 320 ? rect.width : 1024;
        const height = rect && rect.height >= 240 ? rect.height : 720;

        const client = new CdpScreencastClient(target.pageWsUrl, {
          onFrame: drawFrame,
          onUrlChanged: nextUrl => {
            if (!cancelled && nextUrl && nextUrl !== 'about:blank') {
              setDraftUrl(nextUrl);
            }
          },
          onStateChange: (state, detail) => {
            if (cancelled) return;
            if (state === 'connected') {
              hadConnectedRef.current = true;
              reconnectAttemptsRef.current = 0;
              setLiveState('connected');
              setLiveError(null);
            } else if (state === 'error' || state === 'closed') {
              setLiveState('error');
              setLiveError(detail || '指纹浏览器实时画面连接已断开');
              scheduleReconnect();
            }
          },
        });
        clientRef.current = client;

        await client.connect({
          width,
          height,
          deviceScaleFactor: window.devicePixelRatio || 1,
          initialUrl: connectionUrl,
          currentTargetUrl: target.url,
        });
      } catch (err) {
        if (cancelled) return;
        const msg = err instanceof Error ? err.message : String(err);
        setLiveState('error');
        setLiveError(msg);
      }
    };

    void start();

    return () => {
      cancelled = true;
      if (reconnectTimerRef.current) {
        clearTimeout(reconnectTimerRef.current);
        reconnectTimerRef.current = null;
      }
      clientRef.current?.dispose();
      clientRef.current = null;
    };
  }, [renderMode, hasActiveUrl, reloadNonce, drawFrame, releasePreviewTarget]);

  // Keep CDP viewport synchronized with panel size (debounced & paused while dragging split).
  useEffect(() => {
    if (
      renderMode !== 'live' ||
      resizeSuspended ||
      !viewportRef.current ||
      typeof ResizeObserver === 'undefined'
    ) {
      return;
    }
    const node = viewportRef.current;
    let timer: ReturnType<typeof setTimeout> | null = null;
    const observer = new ResizeObserver(entries => {
      const entry = entries[0];
      if (!entry || !clientRef.current) return;
      const { width, height } = entry.contentRect;
      if (width < 200 || height < 150) return;
      if (timer) clearTimeout(timer);
      timer = setTimeout(() => {
        void clientRef.current?.resize(width, height, window.devicePixelRatio || 1);
      }, 150);
    });
    observer.observe(node);
    return () => {
      if (timer) clearTimeout(timer);
      observer.disconnect();
    };
  }, [renderMode, resizeSuspended]);

  const toDeviceCoords = useCallback((clientX: number, clientY: number) => {
    const canvas = canvasRef.current;
    if (!canvas) return { x: 0, y: 0 };
    const rect = canvas.getBoundingClientRect();
    if (rect.width <= 0 || rect.height <= 0) return { x: 0, y: 0 };
    const { width, height } = deviceSizeRef.current;
    const x = Math.max(0, Math.min(width, Math.round(((clientX - rect.left) / rect.width) * width)));
    const y = Math.max(0, Math.min(height, Math.round(((clientY - rect.top) / rect.height) * height)));
    return { x, y };
  }, []);

  const handleNavigate = useCallback(
    (e: React.FormEvent) => {
      e.preventDefault();
      const next = normalizePreviewUrl(draftUrl);
      if (!next) return;
      setDraftUrl(next);
      if (renderMode === 'live' && clientRef.current) {
        setActiveUrl(next);
        void clientRef.current.navigate(next).catch(() => {});
      } else if (next === activeUrl) {
        setReloadNonce(n => n + 1);
      } else {
        setActiveUrl(next);
      }
    },
    [draftUrl, activeUrl, renderMode],
  );

  const handleReload = useCallback(() => {
    if (renderMode === 'live' && clientRef.current && liveState === 'connected') {
      void clientRef.current.reload().catch(() => {});
    } else {
      reconnectAttemptsRef.current = 0;
      setReloadNonce(n => n + 1);
    }
  }, [renderMode, liveState]);

  const handleOpenExternal = useCallback(async () => {
    const targetUrl = normalizePreviewUrl(draftUrl) || activeUrl;
    if (!targetUrl) return;
    try {
      await systemAPI.openExternal(targetUrl);
    } catch {
      window.open(targetUrl, '_blank', 'noopener,noreferrer');
    }
  }, [draftUrl, activeUrl]);

  const handleOpenInFingerprintWindow = useCallback(async () => {
    const targetUrl = normalizePreviewUrl(draftUrl) || activeUrl;
    if (!targetUrl) return;
    setLaunchingFp(true);
    try {
      await fingerprintBrowserAPI.launchProfile({
        mode: 'login',
        headed: true,
        url: targetUrl,
      });
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      notificationService.error(message, { duration: 4000 });
    } finally {
      setLaunchingFp(false);
    }
  }, [draftUrl, activeUrl]);

  const handlePointerDown = (e: React.PointerEvent<HTMLCanvasElement>) => {
    imeInputRef.current?.focus({ preventScroll: true });
    const client = clientRef.current;
    if (!client) return;
    const { x, y } = toDeviceCoords(e.clientX, e.clientY);
    client.dispatchMouseEvent({
      type: 'mousePressed',
      x,
      y,
      button: pointerButtonName(e.button),
      buttons: e.buttons,
      clickCount: Math.max(1, e.detail || 1),
      modifiers: computeCdpModifiers(e),
    });
  };

  const handlePointerUp = (e: React.PointerEvent<HTMLCanvasElement>) => {
    const client = clientRef.current;
    if (!client) return;
    const { x, y } = toDeviceCoords(e.clientX, e.clientY);
    client.dispatchMouseEvent({
      type: 'mouseReleased',
      x,
      y,
      button: pointerButtonName(e.button),
      buttons: e.buttons,
      clickCount: 1,
      modifiers: computeCdpModifiers(e),
    });
  };

  const handlePointerMove = (e: React.PointerEvent<HTMLCanvasElement>) => {
    const client = clientRef.current;
    if (!client) return;
    const now = performance.now();
    if (e.buttons === 0 && now - lastMoveTsRef.current < 33) return;
    lastMoveTsRef.current = now;
    const { x, y } = toDeviceCoords(e.clientX, e.clientY);
    client.dispatchMouseEvent({
      type: 'mouseMoved',
      x,
      y,
      button: 'none',
      buttons: e.buttons,
      modifiers: computeCdpModifiers(e),
    });
  };

  const handleWheel = (e: React.WheelEvent<HTMLCanvasElement>) => {
    const client = clientRef.current;
    if (!client) return;
    const { x, y } = toDeviceCoords(e.clientX, e.clientY);
    client.dispatchMouseEvent({
      type: 'mouseWheel',
      x,
      y,
      deltaX: e.deltaX,
      deltaY: e.deltaY,
      modifiers: computeCdpModifiers(e),
    });
  };

  const handleImeKeyDown = (e: React.KeyboardEvent<HTMLInputElement>) => {
    if (composingRef.current || e.nativeEvent.isComposing) return;
    const client = clientRef.current;
    if (!client) return;

    const modifiers = computeCdpModifiers(e);
    const hasCmdOrCtrl = e.ctrlKey || e.metaKey;

    if (hasCmdOrCtrl && e.key.toLowerCase() === 'v') {
      // Let `onPaste` deliver pasted text cleanly without requiring clipboard permission prompts.
      return;
    }

    if (hasCmdOrCtrl && e.key.length === 1) {
      e.preventDefault();
      client.dispatchKey(e.key, modifiers);
      return;
    }

    const controlKeys = [
      'Enter',
      'Backspace',
      'Tab',
      'Escape',
      'Delete',
      'ArrowLeft',
      'ArrowUp',
      'ArrowRight',
      'ArrowDown',
      'Home',
      'End',
      'PageUp',
      'PageDown',
    ];
    if (controlKeys.includes(e.key)) {
      e.preventDefault();
      client.dispatchKey(e.key, modifiers);
    }
  };

  const handleImeInput = (e: React.FormEvent<HTMLInputElement>) => {
    if (composingRef.current) return;
    const input = e.currentTarget;
    if (input.value) {
      clientRef.current?.insertText(input.value);
      input.value = '';
    }
  };

  const handleImeCompositionEnd = (e: React.CompositionEvent<HTMLInputElement>) => {
    composingRef.current = false;
    const text = e.data || e.currentTarget.value;
    if (text) {
      clientRef.current?.insertText(text);
    }
    e.currentTarget.value = '';
  };

  const handleImePaste = (e: React.ClipboardEvent<HTMLInputElement>) => {
    const text = e.clipboardData.getData('text');
    if (text) {
      e.preventDefault();
      clientRef.current?.insertText(text);
      e.currentTarget.value = '';
    }
  };

  if (!activeUrl) {
    return (
      <div className="openbitfun-browser-preview openbitfun-browser-preview--empty">
        <Globe size={28} />
        <p>请输入有效的 HTTP/HTTPS 网址进行预览</p>
      </div>
    );
  }

  const showExternalFrameHint = renderMode === 'iframe' && !isLocalUrl(activeUrl);

  return (
    <div
      className="openbitfun-browser-preview"
      data-openbitfun-component="browser-preview"
      data-openbitfun-part="root"
      data-preview-mode={renderMode}
    >
      <div className="openbitfun-browser-preview__toolbar">
        {renderMode === 'live' && (
          <>
            <button
              type="button"
              className="openbitfun-browser-preview__icon-btn"
              title="后退"
              aria-label="后退"
              onClick={() => void clientRef.current?.goBack().catch(() => {})}
            >
              <ArrowLeft size={13} />
            </button>
            <button
              type="button"
              className="openbitfun-browser-preview__icon-btn"
              title="前进"
              aria-label="前进"
              onClick={() => void clientRef.current?.goForward().catch(() => {})}
            >
              <ArrowRight size={13} />
            </button>
          </>
        )}

        <button
          type="button"
          className="openbitfun-browser-preview__icon-btn"
          title="刷新页面"
          aria-label="刷新页面"
          onClick={handleReload}
        >
          <RefreshCw size={13} />
        </button>

        <form className="openbitfun-browser-preview__address-form" onSubmit={handleNavigate}>
          <input
            type="text"
            className="openbitfun-browser-preview__address-input"
            value={draftUrl}
            onChange={e => setDraftUrl(e.target.value)}
            aria-label="预览地址"
            spellCheck={false}
          />
        </form>

        {isDesktop && (
          <button
            type="button"
            className={`openbitfun-browser-preview__action-btn ${
              renderMode === 'live' ? 'is-active' : ''
            }`}
            title={
              renderMode === 'live'
                ? '当前为指纹浏览器实时内嵌视图，点击切换为轻量 iframe'
                : '切换为指纹浏览器实时内嵌视图（可绕过 X-Frame-Options）'
            }
            onClick={() => setRenderMode(prev => (prev === 'live' ? 'iframe' : 'live'))}
          >
            <Shield size={12} />
            <span>{renderMode === 'live' ? '指纹实时' : '切到指纹内核'}</span>
          </button>
        )}

        {isDesktop && (
          <button
            type="button"
            className="openbitfun-browser-preview__action-btn"
            title="在独立指纹浏览器窗口中打开（适合完整视频或登录）"
            disabled={launchingFp}
            onClick={() => void handleOpenInFingerprintWindow()}
          >
            <Monitor size={12} />
            <span>独立窗</span>
          </button>
        )}

        <button
          type="button"
          className="openbitfun-browser-preview__action-btn"
          title="在系统默认浏览器中打开"
          onClick={() => void handleOpenExternal()}
        >
          <ExternalLink size={12} />
          <span>外部</span>
        </button>
      </div>

      {showExternalFrameHint && (
        <div className="openbitfun-browser-preview__hint">
          <span>
            {kernelReady
              ? '轻量 iframe 模式下部分外部站点会禁止内嵌；可点右上角「切到指纹内核」直接在 Flint 内预览。'
              : '轻量 iframe 模式下部分外部站点会禁止内嵌；在「设置 → 浏览器与桌面控制」安装指纹内核后可直接在 Flint 内实时预览。'}
          </span>
        </div>
      )}

      <div ref={viewportRef} className="openbitfun-browser-preview__viewport">
        {renderMode === 'live' ? (
          <>
            <input
              ref={imeInputRef}
              type="text"
              className="openbitfun-browser-preview__ime-proxy"
              aria-label="指纹浏览器键盘输入代理"
              autoComplete="off"
              autoCorrect="off"
              spellCheck={false}
              onKeyDown={handleImeKeyDown}
              onInput={handleImeInput}
              onCompositionStart={() => {
                composingRef.current = true;
              }}
              onCompositionEnd={handleImeCompositionEnd}
              onPaste={handleImePaste}
            />

            <canvas
              ref={canvasRef}
              className={`openbitfun-browser-preview__canvas ${
                resizeSuspended ? 'is-resize-suspended' : ''
              }`}
              data-testid="fingerprint-live-canvas"
              onPointerDown={handlePointerDown}
              onPointerUp={handlePointerUp}
              onPointerMove={handlePointerMove}
              onWheel={handleWheel}
              onContextMenu={e => e.preventDefault()}
            />

            {(!hasFrame || liveState === 'error') && (
              <div className="openbitfun-browser-preview__overlay">
                {liveState === 'error' ? (
                  <>
                    <p className="openbitfun-browser-preview__overlay-title">
                      无法启动指纹浏览器实时画面
                    </p>
                    {liveError && (
                      <p className="openbitfun-browser-preview__overlay-desc">{liveError}</p>
                    )}
                    <div className="openbitfun-browser-preview__overlay-actions">
                      <button
                        type="button"
                        className="openbitfun-browser-preview__action-btn"
                        onClick={() => setReloadNonce(n => n + 1)}
                      >
                        重试连接
                      </button>
                      <button
                        type="button"
                        className="openbitfun-browser-preview__action-btn"
                        onClick={() => setRenderMode('iframe')}
                      >
                        改用轻量 iframe
                      </button>
                    </div>
                  </>
                ) : (
                  <p className="openbitfun-browser-preview__overlay-desc">
                    正在连接指纹浏览器实时画面…
                  </p>
                )}
              </div>
            )}
          </>
        ) : (
          <iframe
            key={`${activeUrl}:${reloadNonce}`}
            className={`openbitfun-browser-preview__frame ${
              resizeSuspended ? 'is-resize-suspended' : ''
            }`}
            src={activeUrl}
            title={title || activeUrl}
            sandbox={resolvePreviewIframeSandbox(activeUrl)}
            referrerPolicy="no-referrer-when-downgrade"
          />
        )}
      </div>
    </div>
  );
};

export default BrowserPreviewPanel;
