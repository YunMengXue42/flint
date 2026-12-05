// @vitest-environment jsdom

import React, { act } from 'react';
import { createRoot } from 'react-dom/client';
import { renderToStaticMarkup } from 'react-dom/server';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import {
  resetPrismPreferences,
  updatePrismPreferences,
} from '@/infrastructure/appearance/flint/prismPreferences';
import { usePrismSuite } from './usePrismSuite';
import { PrismContextVialGlyph, PrismDualWindowQuota } from './PrismContextVial';
import { PrismEffortSlider } from './PrismEffortSlider';
import { PrismPeriodicModelPicker } from './PrismPeriodicModelPicker';
import { PrismMascotRig } from './PrismMascotRig';
import { PrismHomeStudio } from './PrismHomeStudio';
import { PrismWorkbenchEnhancer } from './PrismWorkbenchEnhancer';
import {
  PRISM_RIPPLE_MIN_FRAME_INTERVAL_MS,
  PRISM_RIPPLE_REDUCED_BLUR_FRAME_INTERVAL_MS,
  PrismRippleBackdrop,
  resolvePrismRippleFrameIntervalMs,
} from './PrismRippleBackdrop';
import * as vendorLoader from './vendorLoader';

function setRootTheme(id: string, mode: 'dark' | 'light' = 'dark'): void {
  document.documentElement.setAttribute('data-openbitfun-appearance', id);
  document.documentElement.setAttribute('data-openbitfun-appearance-mode', mode);
}

function SuiteProbe() {
  const suite = usePrismSuite();
  return (
    <div
      data-prism-theme={String(suite.isPrismTheme)}
      data-vial={String(suite.contextVialActive)}
      data-effort={String(suite.effortCrystalActive)}
      data-periodic={suite.periodicPickerMode}
      data-mascot={String(suite.mascotActive)}
      data-wallpaper={String(suite.wallpaperActive)}
      data-studio={String(suite.homeStudioActive)}
      data-ch15={String(suite.workbenchEnhancerActive)}
    />
  );
}

describe('Prism Optical Suite gating & widgets', () => {
  beforeEach(() => {
    window.localStorage.clear();
    resetPrismPreferences();
    setRootTheme('flint-obsidian', 'dark');
  });

  it('strictly disables every Prism widget on default Flint themes', () => {
    setRootTheme('flint-obsidian', 'dark');
    const html = renderToStaticMarkup(<SuiteProbe />);
    expect(html).toContain('data-prism-theme="false"');
    expect(html).toContain('data-vial="false"');
    expect(html).toContain('data-effort="false"');
    expect(html).toContain('data-periodic="off"');
    expect(html).toContain('data-mascot="false"');
    expect(html).toContain('data-wallpaper="false"');
    expect(html).toContain('data-studio="false"');
    expect(html).toContain('data-ch15="false"');

    // Mascot renders nothing when on default theme
    expect(renderToStaticMarkup(<PrismMascotRig />)).toBe('');
  });

  it('activates Prism widgets only when a flint-prism-* theme is selected', () => {
    setRootTheme('flint-prism-obsidian', 'dark');
    const html = renderToStaticMarkup(<SuiteProbe />);
    expect(html).toContain('data-prism-theme="true"');
    expect(html).toContain('data-vial="true"');
    expect(html).toContain('data-effort="true"');
    expect(html).toContain('data-periodic="2d"');
    expect(html).toContain('data-mascot="true"');
    expect(html).toContain('data-wallpaper="false"');
    expect(html).toContain('data-studio="true"');
    expect(html).toContain('data-ch15="true"');

    updatePrismPreferences({ periodicPicker: '3d', mascot: false, wallpaperEnabled: true });
    const updated = renderToStaticMarkup(<SuiteProbe />);
    expect(updated).toContain('data-periodic="3d"');
    expect(updated).toContain('data-mascot="false"');
    expect(updated).toContain('data-wallpaper="true"');
  });

  it('renders Context Vial, Effort Crystal Slider, 2D/3D Periodic Picker, Mascot Rig, and Home Studio', () => {
    setRootTheme('flint-prism-obsidian', 'dark');

    const vialHtml = renderToStaticMarkup(<PrismContextVialGlyph percentage={64} />);
    expect(vialHtml).toContain('data-testid="prism-context-vial"');

    const quotaHtml = renderToStaticMarkup(<PrismDualWindowQuota currentTokens={42000} maxTokens={200000} turnsCount={3} toolCallCount={5} />);
    expect(quotaHtml).toContain('data-testid="prism-dual-window-quota"');
    expect(quotaHtml).not.toContain('5 小时窗口');
    expect(quotaHtml).not.toContain('7 天周度窗口');

    const agyQuotaHtml = renderToStaticMarkup(
      <PrismDualWindowQuota
        currentTokens={155270}
        maxTokens={1_048_576}
        turnsCount={6}
        toolCallCount={90}
        isAntigravitySession
        initialAntigravityUsage={{
          status: 'ok',
          accountEmail: 'demo@example.com',
          checkedAt: '2026-12-04T01:38:00Z',
          cached: false,
          groups: [
            {
              name: 'Gemini Models',
              buckets: [
                { id: 'gemini-5h', name: 'Five Hour', window: '5h', remainingPercent: 39.8, usedPercent: 60.2 },
                { id: 'gemini-weekly', name: 'Weekly', window: 'weekly', remainingPercent: 27.3, usedPercent: 72.7 },
              ],
            },
            {
              name: 'Claude and GPT models',
              buckets: [
                { id: '3p-5h', name: 'Five Hour', window: '5h', remainingPercent: 100, usedPercent: 0 },
                { id: '3p-weekly', name: 'Weekly', window: 'weekly', remainingPercent: 60.1, usedPercent: 39.9 },
              ],
            },
          ],
        }}
      />,
    );
    expect(agyQuotaHtml).toContain('data-testid="antigravity-quota-grid"');
    expect(agyQuotaHtml).toContain('Antigravity 配额');
    expect(agyQuotaHtml).toContain('Gemini');
    expect(agyQuotaHtml).toContain('Claude &amp; GPT');
    expect(agyQuotaHtml).toContain('剩余 40%');
    expect(agyQuotaHtml).toContain('剩余 27%');

    const effortHtml = renderToStaticMarkup(
      <PrismEffortSlider
        ariaLabel="Reasoning"
        value="auto"
        options={[
          { value: 'auto', label: 'Auto' },
          { value: 'preset:low', label: 'Low' },
          { value: 'preset:high', label: 'High' },
        ]}
        onSelect={() => undefined}
      />,
    );
    expect(effortHtml).toContain('data-testid="prism-effort-slider"');
    expect(effortHtml).toContain('data-crystal="true"');

    const picker2dHtml = renderToStaticMarkup(
      <PrismPeriodicModelPicker
        mode="2d"
        selectedModelId="gemini-4-carbon"
        groups={[
          {
            key: 'google',
            providerName: 'Antigravity',
            models: [
              { id: 'gemini-4-carbon', modelName: 'Gemini 4 Carbon' },
              { id: 'claude-sonnet-4', modelName: 'Claude Sonnet 4' },
            ],
          },
        ]}
        onModeChange={() => undefined}
        onSelectModel={() => undefined}
      />,
    );
    expect(picker2dHtml).toContain('data-testid="prism-periodic-model-picker"');
    expect(picker2dHtml).toContain('data-periodic-mode="2d"');

    const picker3dHtml = renderToStaticMarkup(
      <PrismPeriodicModelPicker
        mode="3d"
        selectedModelId="gemini-2.5-pro"
        groups={[
          {
            key: 'google',
            providerName: 'Antigravity',
            models: [
              { id: 'gemini-2.5-pro', modelName: 'Gemini 2.5 Pro' },
              { id: 'claude-sonnet-4', modelName: 'Claude Sonnet 4' },
            ],
          },
        ]}
        onModeChange={() => undefined}
        onSelectModel={() => undefined}
      />,
    );
    expect(picker3dHtml).toContain('data-testid="prism-periodic-model-picker"');
    expect(picker3dHtml).toContain('data-testid="prism-periodic-oled"');
    expect(picker3dHtml).toContain('>Ge<');

    const mascotHtml = renderToStaticMarkup(<PrismMascotRig busy />);
    expect(mascotHtml).toContain('data-testid="prism-mascot-rig"');
    expect(mascotHtml).toContain('ag-cs-dual-stage');

    const studioHtml = renderToStaticMarkup(<PrismHomeStudio workspaceName="Flint" branchName="main" />);
    expect(studioHtml).toContain('data-testid="prism-home-studio"');
    expect(studioHtml).toContain('WORKSPACE READY');
    expect(studioHtml).toContain('相当于写下');
    expect(studioHtml).toContain('Flint');

    const backendStudioHtml = renderToStaticMarkup(
      <PrismHomeStudio
        embedded
        workspaceName="Flint"
        timeZone="Asia/Shanghai"
        usageNow={new Date('2026-12-04T04:00:00Z')}
        usageStats={{
          totalRequests: 1420,
          totalTokens: 110_000_000,
          totalInputTokens: 90_000_000,
          totalOutputTokens: 20_000_000,
          totalCachedTokens: 63_000_000,
          totalCacheWriteTokens: 1_000_000,
          totalCacheReportedInputTokens: 90_000_000,
          byModel: [],
          byGroup: [],
          byEndpoint: [],
          granularity: 'day',
          trend: [
            {
              bucket: '2026-12-03T16:00:00Z',
              inputTokens: 35_000_000,
              outputTokens: 10_700_000,
              cacheReadTokens: 20_000_000,
              cacheWriteTokens: 0,
              cacheHitRate: 0.7,
            },
          ],
        }}
      />,
    );
    expect(backendStudioHtml).toContain('prism-home-studio--embedded');
    expect(backendStudioHtml).toContain('全量统计');
    expect(backendStudioHtml).toContain('110.0M');
    expect(backendStudioHtml).toContain('45.7M');
    expect(backendStudioHtml).toContain('70%');
    expect(backendStudioHtml).toContain('相当于写下 1100.0 本书');
  });

  it('renders PrismEffortSlider as a compact segmented pill with click & keyboard selection', async () => {
    setRootTheme('flint-prism-crystal', 'light');
    (globalThis as any).IS_REACT_ACT_ENVIRONMENT = true;
    const container = document.createElement('div');
    document.body.appendChild(container);
    const root = createRoot(container);
    const onSelect = vi.fn();

    await act(async () => {
      root.render(
        <PrismEffortSlider
          ariaLabel="推理强度"
          value="preset:low"
          options={[
            { value: 'preset:low', label: 'Low' },
            { value: 'preset:medium', label: 'Medium' },
            { value: 'preset:high', label: 'High' },
            { value: 'preset:xhigh', label: 'XHigh' },
          ]}
          onSelect={onSelect}
        />,
      );
    });

    const group = container.querySelector<HTMLElement>('[role="radiogroup"]')!;
    expect(group).not.toBeNull();
    const stops = container.querySelectorAll<HTMLButtonElement>('[data-testid="prism-effort-stop"]');
    expect(stops).toHaveLength(4);
    expect(stops[0].getAttribute('aria-checked')).toBe('true');

    await act(async () => {
      stops[2].click();
    });
    expect(onSelect).toHaveBeenCalledExactlyOnceWith('preset:high');

    await act(async () => {
      group.dispatchEvent(new KeyboardEvent('keydown', { bubbles: true, key: 'End' }));
    });
    expect(onSelect).toHaveBeenLastCalledWith('preset:xhigh');

    await act(async () => {
      root.unmount();
    });
    container.remove();
  });

  it('PrismWorkbenchEnhancer avoids tearing down injected code bars on keyboard turn jumps', async () => {
    setRootTheme('flint-prism-crystal', 'light');
    (globalThis as any).IS_REACT_ACT_ENVIRONMENT = true;

    const host = document.createElement('div');
    const turn1 = document.createElement('div');
    turn1.setAttribute('data-openbitfun-component', 'user-message');
    turn1.textContent = 'First prompt';
    turn1.scrollIntoView = vi.fn();

    const turn2 = document.createElement('div');
    turn2.setAttribute('data-openbitfun-component', 'user-message');
    turn2.textContent = 'Second prompt';
    turn2.scrollIntoView = vi.fn();

    const pre = document.createElement('pre');
    pre.textContent = Array.from({ length: 55 }, (_, i) => `const line${i} = ${i};`).join('\n');

    const enhancerMount = document.createElement('div');
    host.append(turn1, pre, turn2, enhancerMount);
    document.body.appendChild(host);

    const paneRef = { current: host } as React.RefObject<HTMLElement>;
    const root = createRoot(enhancerMount);

    await act(async () => {
      root.render(<PrismWorkbenchEnhancer paneRef={paneRef} active />);
    });

    const initialBar = pre.querySelector('[data-prism-injected="true"]');
    expect(initialBar).not.toBeNull();
    expect(enhancerMount.textContent).toContain('2');

    // Alt+ArrowDown updates activeTurnIdx; the effect must NOT disconnect/cleanup & recreate code bars.
    await act(async () => {
      window.dispatchEvent(new KeyboardEvent('keydown', { key: 'ArrowDown', altKey: true, bubbles: true }));
    });

    expect(pre.querySelector('[data-prism-injected="true"]')).toBe(initialBar);

    await act(async () => {
      root.unmount();
    });
    host.remove();
  });

  it('PrismWorkbenchEnhancer skips full-pane rescans on streaming text mutations and incrementally enhances new code blocks and turns', async () => {
    setRootTheme('flint-prism-warm', 'dark');
    (globalThis as any).IS_REACT_ACT_ENVIRONMENT = true;
    vi.useFakeTimers();

    const host = document.createElement('div');
    const turn1 = document.createElement('div');
    turn1.setAttribute('data-openbitfun-component', 'user-message');
    turn1.textContent = 'First prompt';

    const existingPre = document.createElement('pre');
    existingPre.textContent = Array.from({ length: 52 }, (_, i) => `const a${i} = ${i};`).join('\n');

    const streamArea = document.createElement('div');
    const enhancerMount = document.createElement('div');
    host.append(turn1, existingPre, streamArea, enhancerMount);
    document.body.appendChild(host);

    const paneRef = { current: host } as React.RefObject<HTMLElement>;
    const root = createRoot(enhancerMount);

    try {
      await act(async () => {
        root.render(<PrismWorkbenchEnhancer paneRef={paneRef} active />);
      });

      expect(existingPre.dataset.prismCodeEnhanced).toBe('true');
      expect(existingPre.dataset.prismCodeLines).toBe('52');
      expect(enhancerMount.textContent).toContain('1');

      const qsaSpy = vi.spyOn(host, 'querySelectorAll');

      // Streaming assistant paragraphs/spans must not trigger any full-pane querySelectorAll rescan.
      await act(async () => {
        for (let i = 0; i < 10; i += 1) {
          const p = document.createElement('p');
          p.textContent = `Streaming chunk ${i}`;
          streamArea.appendChild(p);
        }
        await Promise.resolve();
        await vi.advanceTimersByTimeAsync(1000);
      });
      expect(qsaSpy).not.toHaveBeenCalled();

      // Appending a new long <pre> enhances only the candidate without scanning all turns.
      const streamedPre = document.createElement('pre');
      streamedPre.textContent = Array.from({ length: 10 }, (_, i) => `short ${i}`).join('\n');
      await act(async () => {
        streamArea.appendChild(streamedPre);
        await Promise.resolve();
        await vi.advanceTimersByTimeAsync(700);
      });
      expect(streamedPre.dataset.prismCodeEnhanced).toBeUndefined();

      // Streaming more lines into that <pre> past the 48-line threshold enhances it incrementally.
      await act(async () => {
        const tail = document.createElement('span');
        tail.textContent = '\n' + Array.from({ length: 45 }, (_, i) => `more ${i}`).join('\n');
        streamedPre.appendChild(tail);
        await Promise.resolve();
        await vi.advanceTimersByTimeAsync(700);
      });
      expect(streamedPre.dataset.prismCodeEnhanced).toBe('true');
      expect(streamedPre.querySelector('[data-prism-injected="true"]')).not.toBeNull();
      expect(qsaSpy).not.toHaveBeenCalled();

      // Appending a new user-message updates the outline count.
      await act(async () => {
        const turn2 = document.createElement('div');
        turn2.setAttribute('data-openbitfun-component', 'user-message');
        turn2.textContent = 'Second prompt';
        host.insertBefore(turn2, enhancerMount);
        await Promise.resolve();
        await vi.advanceTimersByTimeAsync(700);
      });
      expect(enhancerMount.textContent).toContain('2');

      qsaSpy.mockRestore();
      await act(async () => {
        root.unmount();
      });
    } finally {
      vi.useRealTimers();
      host.remove();
    }
  });

  it('PrismRippleBackdrop does not schedule an idle polling interval when active', async () => {
    setRootTheme('flint-prism-crystal', 'light');
    (globalThis as any).IS_REACT_ACT_ENVIRONMENT = true;

    const setIntervalSpy = vi.spyOn(window, 'setInterval');
    const host = document.createElement('div');
    document.body.appendChild(host);
    const hostRef = { current: host } as React.RefObject<HTMLElement>;
    const root = createRoot(host);

    await act(async () => {
      root.render(<PrismRippleBackdrop hostRef={hostRef} active />);
    });

    expect(setIntervalSpy).not.toHaveBeenCalled();

    await act(async () => {
      root.unmount();
    });
    setIntervalSpy.mockRestore();
    host.remove();
  });

  it('PrismRippleBackdrop caps high-refresh-rate draws to 60fps by default and 30fps in reduced-blur mode', async () => {
    expect(resolvePrismRippleFrameIntervalMs(false)).toBeCloseTo(PRISM_RIPPLE_MIN_FRAME_INTERVAL_MS, 2);
    expect(resolvePrismRippleFrameIntervalMs(true)).toBeCloseTo(PRISM_RIPPLE_REDUCED_BLUR_FRAME_INTERVAL_MS, 2);

    setRootTheme('flint-prism-warm', 'dark');
    (globalThis as any).IS_REACT_ACT_ENVIRONMENT = true;

    const glowDraw = vi.fn();
    const fieldDraw = vi.fn();
    const waveAdvance = vi.fn();
    const loadSpy = vi.spyOn(vendorLoader, 'loadRippleCore').mockResolvedValue({
      RIPPLE: { cellWidth: 14, cellHeight: 18 },
      createWaveField: () => ({
        advance: waveAdvance,
        active: () => true,
        skimmer: vi.fn(),
        disturb: vi.fn(),
      }),
      createGlyphField: () => ({
        mode: '2d',
        draw: fieldDraw,
        busy: () => true,
        invalidate: vi.fn(),
        resize: vi.fn(),
        dispose: vi.fn(),
      }),
      mountBrandHorizonGlow: () => ({
        mode: '2d',
        draw: glowDraw,
        clear: vi.fn(),
        invalidate: vi.fn(),
        resize: vi.fn(),
        dispose: vi.fn(),
      }),
    });

    const rafQueue: FrameRequestCallback[] = [];
    let nextRafId = 1;
    const rafSpy = vi.spyOn(window, 'requestAnimationFrame').mockImplementation(cb => {
      rafQueue.push(cb);
      return nextRafId++;
    });
    const cafSpy = vi.spyOn(window, 'cancelAnimationFrame').mockImplementation(() => undefined);
    const hasFocusSpy = vi.spyOn(document, 'hasFocus').mockReturnValue(true);

    const host = document.createElement('div');
    host.getBoundingClientRect = () => ({
      width: 640,
      height: 400,
      left: 0,
      top: 0,
      right: 640,
      bottom: 400,
      x: 0,
      y: 0,
      toJSON: () => ({}),
    });
    document.body.appendChild(host);
    const hostRef = { current: host } as React.RefObject<HTMLElement>;
    const root = createRoot(host);

    await act(async () => {
      root.render(<PrismRippleBackdrop hostRef={hostRef} active />);
      await Promise.resolve();
      await Promise.resolve();
    });

    const flushTick = (ts: number) => {
      const cb = rafQueue.shift();
      if (cb) cb(ts);
    };

    // Simulate 200Hz display ticks (5ms apart) over 50ms:
    // t=1000 (initial forced draw), t=1005/1010/1015 skipped, t=1020 draws, t=1025/1030/1035 skipped, t=1040 draws -> 3 draws total.
    for (let ts = 1000; ts <= 1045; ts += 5) {
      flushTick(ts);
    }
    expect(glowDraw).toHaveBeenCalledTimes(3);
    expect(fieldDraw).toHaveBeenCalledTimes(3);
    expect(waveAdvance).toHaveBeenCalledTimes(3);

    // Enable reduced-blur mode (30fps cap, >=33.33ms between draws) without remounting WebGL/Canvas contexts:
    glowDraw.mockClear();
    fieldDraw.mockClear();
    await act(async () => {
      updatePrismPreferences({ reducedBlur: true });
    });

    // Next ticks at 1050..1070 are < 33.33ms after lastDraw (1040) -> skipped; 1075 draws (delta 35ms).
    for (let ts = 1050; ts <= 1075; ts += 5) {
      flushTick(ts);
    }
    expect(glowDraw).toHaveBeenCalledTimes(1);
    expect(fieldDraw).toHaveBeenCalledTimes(1);

    await act(async () => {
      root.unmount();
    });
    loadSpy.mockRestore();
    rafSpy.mockRestore();
    cafSpy.mockRestore();
    hasFocusSpy.mockRestore();
    host.remove();
  });
});
