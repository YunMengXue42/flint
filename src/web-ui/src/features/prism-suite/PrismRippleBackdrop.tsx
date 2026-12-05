import React, { useEffect, useRef } from 'react';
import { usePrismSuite } from './usePrismSuite';
import { loadRippleCore } from './vendorLoader';

export const PRISM_RIPPLE_MIN_FRAME_INTERVAL_MS = 1000 / 60;
export const PRISM_RIPPLE_REDUCED_BLUR_FRAME_INTERVAL_MS = 1000 / 30;

export function resolvePrismRippleFrameIntervalMs(reducedBlur: boolean): number {
  return reducedBlur
    ? PRISM_RIPPLE_REDUCED_BLUR_FRAME_INTERVAL_MS
    : PRISM_RIPPLE_MIN_FRAME_INTERVAL_MS;
}

export interface PrismRippleBackdropProps {
  /** Container element that owns sizing and receives pointer ripples. */
  hostRef: React.RefObject<HTMLElement>;
  /** Optional focal element (e.g. hero greeting) kept calm in the glyph matrix. */
  calmRef?: React.RefObject<HTMLElement>;
  /** Pause animation & timers when the enclosing scene tab is inactive. */
  active?: boolean;
  className?: string;
}

export function resolvePrismSpectrum(
  accentTone: string,
  appearanceId: string | null | undefined,
  isDark: boolean,
): string {
  if (accentTone === 'mono' || accentTone === 'cobalt' || accentTone === 'iris' || accentTone === 'amber') {
    return accentTone;
  }
  if (appearanceId === 'flint-prism-warm' || (!isDark && appearanceId === 'flint-prism-alabaster')) {
    return 'warm';
  }
  return 'default';
}

/**
 * 1:1 Obsidian Prism WebGL2 Horizon Glow + Interactive Glyph Ripple Matrix backdrop.
 * Driven directly by vendored `ripple-core.js` (`mountBrandHorizonGlow` + `createGlyphField` + `createWaveField`).
 */
export const PrismRippleBackdrop: React.FC<PrismRippleBackdropProps> = ({
  hostRef,
  calmRef,
  active = true,
  className = '',
}) => {
  const { isDarkMode, appearanceId, prefs } = usePrismSuite();
  const glowCanvasRef = useRef<HTMLCanvasElement>(null);
  const rippleCanvasRef = useRef<HTMLCanvasElement>(null);
  const minFrameIntervalRef = useRef<number>(resolvePrismRippleFrameIntervalMs(prefs.reducedBlur));
  minFrameIntervalRef.current = resolvePrismRippleFrameIntervalMs(prefs.reducedBlur);

  useEffect(() => {
    if (!active) return undefined;
    const host = hostRef.current;
    const glowCanvas = glowCanvasRef.current;
    const rippleCanvas = rippleCanvasRef.current;
    if (!host || !glowCanvas || !rippleCanvas) return undefined;

    const reducedMotion = window.matchMedia?.('(prefers-reduced-motion: reduce)')?.matches ?? false;
    const ambientIntensity = prefs.ambientAura ? 1 : 0;
    const spectrum = resolvePrismSpectrum(prefs.accentTone, appearanceId ?? null, isDarkMode);

    let disposed = false;
    let rafId = 0;
    let windowBlurred = typeof document !== 'undefined' && typeof document.hasFocus === 'function'
      ? !document.hasFocus()
      : false;
    let glow: any = null;
    let field: any = null;
    let waves: any = null;
    let ro: ResizeObserver | null = null;
    let cellW = 14;
    let cellH = 18;
    let hostW = 0;
    let hostH = 0;
    let hostLeft = 0;
    let hostTop = 0;
    let lastDraw = 0;
    let prevNow = performance.now();
    let animTime = prevNow;
    let mountedAt = prevNow;
    let forceOne = true;
    let lx: number | null = null;
    let ly: number | null = null;
    let lastMoveAt = 0;
    let carry = 0;
    const auraState = { x: 0, y: 0, active: false, f: 0 };
    const auraPayload = { x: 0, y: 0, radius: 230, strength: 0, active: false };

    const buildPalette = (nowMs: number) => {
      const dark = isDarkMode;
      const isWarm = appearanceId === 'flint-prism-warm' || appearanceId === 'flint-prism-alabaster';
      const ink = dark
        ? (isWarm ? [160, 152, 140] : [146, 148, 156])
        : (isWarm ? [120, 110, 96] : [104, 114, 134]);
      const wave = dark
        ? (isWarm ? [232, 214, 192] : [214, 218, 228])
        : spectrum === 'mono'
        ? [51, 65, 85]
        : spectrum === 'iris'
        ? [124, 58, 237]
        : spectrum === 'amber'
        ? [217, 119, 6]
        : spectrum === 'warm'
        ? [194, 89, 52]
        : [37, 99, 235];
      const auraOn = !reducedMotion && ambientIntensity > 0.001 && auraState.active && auraState.f > 0.005;
      auraPayload.x = auraOn ? auraState.x : 0;
      auraPayload.y = auraOn ? auraState.y : 0;
      auraPayload.radius = 230;
      auraPayload.strength = auraOn ? ambientIntensity * auraState.f : 0;
      auraPayload.active = auraOn;
      return {
        ink,
        wave,
        dark,
        fontFamily: 'ui-monospace, Consolas, Menlo, monospace',
        conv: false,
        alphaScale: 1,
        nebulaLiftScale: 1,
        auraLiftScale: 1,
        prismStrength: ambientIntensity * (spectrum === 'mono' ? 0.45 : 1),
        ambientIntensity,
        spectrum,
        nebula: ambientIntensity <= 0.001 ? false : undefined,
        aura: auraPayload,
        auraPhase: nowMs * 0.0006,
      };
    };

    const schedule = () => {
      if (disposed || rafId) return;
      rafId = window.requestAnimationFrame(drawFrame);
    };

    const updateCalmZone = () => {
      const calmEl = calmRef?.current;
      if (!field?.setCalmZones || !calmEl) return;
      const cRect = rippleCanvas.getBoundingClientRect();
      const gRect = calmEl.getBoundingClientRect();
      if (cRect.width > 0 && gRect.width > 0) {
        field.setCalmZones([
          {
            x: gRect.left - cRect.left - 28,
            y: gRect.top - cRect.top - 14,
            w: gRect.width + 56,
            h: gRect.height + 28,
          },
        ]);
      }
    };

    const drawFrame = (now: number) => {
      rafId = 0;
      if (disposed || document.hidden || windowBlurred) return;

      // Cap high-refresh-rate displays (e.g. 120Hz/200Hz/240Hz) so decorative canvas
      // updates never burn unnecessary renderer/GPU frames between draw intervals.
      const minFrameInterval = minFrameIntervalRef.current;
      if (!reducedMotion && !forceOne && lastDraw > 0 && now >= lastDraw && now - lastDraw < minFrameInterval) {
        schedule();
        return;
      }

      const dtMs = reducedMotion ? 0 : Math.min(50, Math.max(0, now - prevNow));
      prevNow = now;
      animTime += dtMs;

      if (waves?.advance) {
        waves.advance(reducedMotion ? 0 : Math.min(0.05, dtMs / 1000), 12);
      }

      let auraSettled = false;
      if (auraState.active && lastMoveAt > 0) {
        const age = Math.max(0, now - lastMoveAt);
        if (age >= 1200) {
          auraState.active = false;
          auraState.f = 0;
          auraSettled = true;
        } else {
          const u = age <= 750 ? 1 : (1200 - age) / 450;
          auraState.f = u * u * (3 - 2 * u);
        }
      }

      const introActive = !reducedMotion && ambientIntensity > 0.001 && now - mountedAt < 1800;
      const auraActive = !reducedMotion && ambientIntensity > 0.001 && auraState.active;
      const waveActive = !reducedMotion && Boolean(waves?.active?.());
      const fieldBusy = !reducedMotion && Boolean(field?.busy?.());
      const needsDraw = forceOne || auraSettled || introActive || auraActive || waveActive || fieldBusy;

      if (needsDraw && hostW > 0 && hostH > 0) {
        forceOne = false;
        const pal = buildPalette(animTime);
        if (glow && glow.mode !== 'none') {
          if (ambientIntensity <= 0.001) {
            glow.clear?.();
          } else {
            glow.draw?.(animTime, {
              dark: pal.dark,
              still: reducedMotion,
              strength: 1,
              reach: 0.47,
              ambientIntensity,
              spectrum,
            });
          }
        }
        if (field && field.mode !== 'none' && rippleCanvas.width > 0 && rippleCanvas.height > 0) {
          field.draw?.(animTime, pal, reducedMotion);
        }
        lastDraw = now;
      }

      // 0fps idle sleep when intro, aura fade, and wave ripples finish
      if (!reducedMotion && (introActive || auraActive || waveActive || fieldBusy || (lastDraw === 0))) {
        schedule();
      }
    };

    const onPointerMove = (ev: PointerEvent) => {
      if (disposed || reducedMotion || !waves || windowBlurred) return;
      const x = ev.clientX - hostLeft;
      const y = ev.clientY - hostTop;
      if (x < 0 || y < 0 || x > hostW || y > hostH) return;

      const now = performance.now();
      if (lx !== null && ly !== null) {
        const dist = Math.hypot(x - lx, y - ly);
        const speed = dist / Math.max(0.004, (now - lastMoveAt) / 1000);
        if (speed >= 220) {
          carry += dist;
          if (carry >= 42) {
            carry = Math.min(20, carry - 42);
            waves.skimmer?.(
              Math.floor(x / cellW),
              Math.floor(y / cellH),
              Math.max(0.05, Math.min(1, (speed - 220) / 1800)),
            );
          }
        } else {
          carry *= 0.85;
        }
      }
      lx = x;
      ly = y;
      lastMoveAt = now;
      if (ambientIntensity > 0.001) {
        auraState.x = x;
        auraState.y = y;
        auraState.active = true;
        auraState.f = 1;
      }
      prevNow = now;
      field?.invalidate?.();
      schedule();
    };

    const onPointerDown = (ev: PointerEvent) => {
      if (disposed || reducedMotion || ev.button !== 0 || !waves) return;
      const rect = host.getBoundingClientRect();
      const col = Math.floor((ev.clientX - rect.left) / cellW);
      const row = Math.floor((ev.clientY - rect.top) / cellH);
      prevNow = performance.now();
      waves.disturb?.(col, row);
      field?.invalidate?.();
      schedule();
    };

    const onPointerLeave = () => {
      lx = null;
      ly = null;
      carry = 0;
      if (auraState.active) {
        auraState.active = false;
        auraState.f = 0;
        forceOne = true;
        field?.invalidate?.();
        schedule();
      }
    };

    const onVisibilityChange = () => {
      if (disposed || document.hidden || windowBlurred) return;
      forceOne = true;
      prevNow = performance.now();
      field?.invalidate?.();
      glow?.invalidate?.();
      schedule();
    };
    const onWindowBlur = () => {
      windowBlurred = true;
      if (rafId) {
        window.cancelAnimationFrame(rafId);
        rafId = 0;
      }
      if (auraState.active) {
        auraState.active = false;
        auraState.f = 0;
      }
    };
    const onWindowFocus = () => {
      windowBlurred = false;
      if (disposed || document.hidden) return;
      forceOne = true;
      prevNow = performance.now();
      schedule();
    };
    document.addEventListener('visibilitychange', onVisibilityChange);
    window.addEventListener('blur', onWindowBlur);
    window.addEventListener('focus', onWindowFocus);

    void loadRippleCore()
      .then((rc) => {
        if (disposed || !rc?.createGlyphField || !rc?.createWaveField) return;
        cellW = rc.RIPPLE?.cellWidth || 14;
        cellH = rc.RIPPLE?.cellHeight || 18;

        const layout = () => {
          if (disposed) return;
          const rect = host.getBoundingClientRect();
          const w = Math.max(0, Math.floor(rect.width || host.clientWidth));
          const h = Math.max(0, Math.floor(rect.height || host.clientHeight));
          if (w <= 0 || h <= 0) return;
          hostW = w;
          hostH = h;
          hostLeft = rect.left;
          hostTop = rect.top;
          const dpr = Math.min(2, window.devicePixelRatio || 1);
          const cols = Math.max(1, Math.ceil(w / cellW));
          const rows = Math.max(1, Math.ceil(h / cellH));

          // Mount or resize WebGL2 horizon glow
          if (typeof rc.mountBrandHorizonGlow === 'function') {
            if (!glow) {
              glow = rc.mountBrandHorizonGlow(glowCanvas, { prefer2D: false, width: w, height: h });
              if (glow?.mode === 'none') {
                glow.dispose?.(true);
                glow = rc.mountBrandHorizonGlow(glowCanvas, { prefer2D: true, width: w, height: h });
              }
            }
            glow?.resize?.(w, h, Math.min(1.2, dpr * 0.7));
          }

          // Mount or resize Glyph Field + Wave Field
          rippleCanvas.width = Math.round(cols * cellW * dpr);
          rippleCanvas.height = Math.round(rows * cellH * dpr);
          rippleCanvas.style.width = `${cols * cellW}px`;
          rippleCanvas.style.height = `${rows * cellH}px`;

          waves = rc.createWaveField(cols, rows);
          if (field && field.mode !== 'none' && typeof field.resize === 'function') {
            field.resize(cols, rows, waves, dpr);
          } else {
            field?.dispose?.(true);
            field = rc.createGlyphField(rippleCanvas, cols, rows, waves, { prefer2D: false });
            if (field?.mode === 'none') {
              field.dispose?.(true);
              field = rc.createGlyphField(rippleCanvas, cols, rows, waves, { prefer2D: true });
            }
          }

          updateCalmZone();
          forceOne = true;
          mountedAt = performance.now();
          prevNow = mountedAt;
          schedule();
        };

        layout();
        if (typeof ResizeObserver === 'function') {
          ro = new ResizeObserver(layout);
          ro.observe(host);
        }
        host.addEventListener('pointermove', onPointerMove, { passive: true });
        host.addEventListener('pointerdown', onPointerDown, { passive: true });
        host.addEventListener('pointerleave', onPointerLeave, { passive: true });
      })
      .catch(() => {
        // Safe fallback in test/JSDOM environments without WebGL2/Canvas
      });

    return () => {
      disposed = true;
      if (rafId) window.cancelAnimationFrame(rafId);
      document.removeEventListener('visibilitychange', onVisibilityChange);
      window.removeEventListener('blur', onWindowBlur);
      window.removeEventListener('focus', onWindowFocus);
      ro?.disconnect();
      host.removeEventListener('pointermove', onPointerMove);
      host.removeEventListener('pointerdown', onPointerDown);
      host.removeEventListener('pointerleave', onPointerLeave);
      try {
        field?.dispose?.(true);
      } catch {
        // ignore
      }
      try {
        glow?.dispose?.(true);
      } catch {
        // ignore
      }
    };
  }, [active, hostRef, calmRef, isDarkMode, appearanceId, prefs.ambientAura, prefs.accentTone]);

  return (
    <div
      className={`prism-home-studio__backdrop${className ? ` ${className}` : ''}`}
      data-testid="prism-ripple-backdrop"
      aria-hidden="true"
    >
      <canvas ref={glowCanvasRef} className="prism-home-studio__glow-canvas" />
      <canvas ref={rippleCanvasRef} className="prism-home-studio__ripple-canvas" />
    </div>
  );
};
