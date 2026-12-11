/** @vitest-environment jsdom */
import { readFileSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { act } from 'react';
import { createRoot, type Root } from 'react-dom/client';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { effortVisualsStore } from '@/infrastructure/appearance/preferences/effortVisualsStore';
import { ComposerEffortSurface } from './composer/ComposerEffortSurface';
import { ReasoningEffortSlider } from './ReasoningEffortSlider';

globalThis.IS_REACT_ACT_ENVIRONMENT = true;
const options = ['Auto', 'Off', 'Low', 'Medium', 'High', 'XHigh', 'Max'].map(label => ({
  value: label === 'Auto' ? 'auto' : `preset:${label.toLowerCase()}`, label,
}));

describe('ReasoningEffortSlider', () => {
  let host: HTMLDivElement;
  let root: Root;
  const onSelect = vi.fn();
  const rail = () => host.querySelector<HTMLElement>('[role="slider"]')!;
  const value = () => rail().getAttribute('aria-valuetext');
  const render = (stops = options, disabled = false, saved = 'auto') => {
    act(() => root.render(
      <ReasoningEffortSlider options={stops} value={saved} valueLabel="Auto" title="Reasoning effort"
        disabled={disabled} onSelect={onSelect} />,
    ));
  };
  const pointer = (type: string, x: number, id = 1, pointerType = 'mouse') => {
    const event = new MouseEvent(type, { clientX: x, bubbles: true, cancelable: true, button: 0 });
    Object.defineProperties(event, {
      pointerId: { value: id }, pointerType: { value: pointerType }, isPrimary: { value: id === 1 },
    });
    act(() => { rail().dispatchEvent(event); vi.advanceTimersToNextFrame(); });
  };
  const key = (key: string) => act(() => {
    rail().dispatchEvent(new KeyboardEvent('keydown', { key, bubbles: true, cancelable: true }));
  });
  beforeEach(() => {
    vi.useFakeTimers();
    host = document.body.appendChild(document.createElement('div'));
    root = createRoot(host);
    onSelect.mockReset();
    render();
    vi.spyOn(rail(), 'getBoundingClientRect').mockReturnValue({
      left: 10, right: 290, width: 280,
    } as DOMRect);
    let captured: number | undefined;
    rail().setPointerCapture = vi.fn(id => { captured = id; });
    rail().hasPointerCapture = id => captured === id;
    rail().releasePointerCapture = vi.fn(() => { captured = undefined; });
  });
  afterEach(() => {
    act(() => root.unmount());
    host.remove();
    effortVisualsStore.setState({ enabled: true });
    vi.restoreAllMocks();
    vi.useRealTimers();
  });

  it.each(['mouse', 'touch'])('snaps %s preview and commits only on release, including outside the rail', kind => {
    pointer('pointerdown', 32, 1, kind);
    expect(rail().setPointerCapture).toHaveBeenCalledWith(1);
    pointer('pointermove', 147, 1, kind);
    expect(value()).toBe('Medium');
    expect(rail().parentElement?.hasAttribute('data-sweep')).toBe(false);
    expect(host.querySelector('.openbitfun-effort-slider__value')?.textContent).toBe('Medium');
    pointer('pointerup', 290, 2, kind);
    expect(onSelect).not.toHaveBeenCalled();
    pointer('pointermove', 260, 1, kind);
    expect(value()).toBe('Max');
    pointer('pointerup', 400, 1, kind);
    pointer('pointerup', 400, 1, kind);
    expect(onSelect).toHaveBeenCalledExactlyOnceWith('preset:max');
    expect(rail().releasePointerCapture).toHaveBeenCalledWith(1);
    expect(rail().parentElement?.dataset.sweep).toBe('a');
    expect(rail().getBoundingClientRect).toHaveBeenCalledTimes(1);
  });

  it.each(['pointercancel', 'lostpointercapture', 'Escape'])('discards the draft on %s', reason => {
    pointer('pointerdown', 190);
    expect(value()).toBe('High');
    if (reason === 'Escape') key(reason);
    else pointer(reason, 190);
    pointer('pointerup', 190);
    expect(value()).toBe('Auto');
    expect(rail().parentElement?.hasAttribute('data-sweep')).toBe(false);
    expect(onSelect).not.toHaveBeenCalled();
  });

  it('invalidates an in-flight drag when locked, the catalog changes, or a new saved value arrives', () => {
    pointer('pointerdown', 280);
    render(options, true);
    pointer('pointerup', 280);
    expect(rail().getAttribute('aria-disabled')).toBe('true');
    render();
    pointer('pointerdown', 280);
    render(options.slice(0, 2));
    pointer('pointerup', 280);
    pointer('pointerdown', 280);
    render(options.slice(0, 2), false, 'preset:off');
    pointer('pointerup', 10);
    expect(onSelect).not.toHaveBeenCalled();
    expect(value()).toBe('Off');
  });

  it('supports a two-stop track, labels, bounds and a single tab stop', () => {
    render(options.slice(0, 2));
    expect(rail().getAttribute('aria-valuemin')).toBe('0');
    expect(rail().getAttribute('aria-valuemax')).toBe('1');
    expect(rail().getAttribute('aria-valuenow')).toBe('0');
    expect(rail().getAttribute('aria-orientation')).toBe('horizontal');
    expect(document.getElementById(rail().getAttribute('aria-labelledby')!)?.textContent).toBe('Reasoning effort');
    expect(Array.from(host.querySelectorAll('button')).every(el => el.tabIndex === -1)).toBe(true);
    key('Home');
    key('ArrowLeft');
    expect(onSelect).not.toHaveBeenCalled();
    key('End');
    expect(onSelect).toHaveBeenCalledExactlyOnceWith('preset:off');
    onSelect.mockClear();
    pointer('pointerdown', 250);
    pointer('pointerup', 250);
    expect(onSelect).toHaveBeenCalledExactlyOnceWith('preset:off');
    render(options.slice(0, 2), false, 'preset:off');
    act(() => host.querySelector<HTMLButtonElement>('button[data-openbitfun-value="auto"]')!.click());
    expect(onSelect).toHaveBeenLastCalledWith('auto');
    expect(document.activeElement).toBe(rail());
  });

  it('mirrors both pointer hit testing and horizontal arrows in RTL', () => {
    rail().style.direction = 'rtl';
    pointer('pointerdown', 11);
    expect(value()).toBe('Max');
    pointer('pointerup', 11);
    expect(onSelect).toHaveBeenCalledExactlyOnceWith('preset:max');
    key('ArrowLeft');
    expect(onSelect).toHaveBeenLastCalledWith('preset:off');
  });

  it('respects the fluid capsule and composer lighting toggle', () => {
    act(() => root.render(
      <ComposerEffortSurface className="openbitfun-chat-input__box">
        <ReasoningEffortSlider options={options} value="preset:max" valueLabel="Max" title="Reasoning effort" onSelect={onSelect} />
      </ComposerEffortSurface>,
    ));
    const surface = host.querySelector<HTMLDivElement>('.openbitfun-chat-input__box')!;
    expect(host.querySelector('.openbitfun-effort-slider')?.getAttribute('data-effort-fluid')).toBe('true');
    expect(surface.querySelector('.openbitfun-effort-surface__light')).not.toBeNull();

    act(() => effortVisualsStore.getState().setEnabled(false));
    expect(host.querySelector('.openbitfun-effort-slider')?.getAttribute('data-effort-fluid')).toBe('false');
    expect(surface.querySelector('.openbitfun-effort-surface__light')).toBeNull();
    expect(surface.hasAttribute('data-effort')).toBe(false);
    expect(surface.dataset.effortBand).toBeUndefined();
    key('ArrowLeft');
    expect(onSelect).toHaveBeenCalledWith('preset:xhigh');
    expect(host.querySelector('.openbitfun-effort-slider')?.hasAttribute('data-sweep')).toBe(false);
    expect(surface.dataset.effortPulse).toBeUndefined();

    act(() => effortVisualsStore.getState().setEnabled(true));
    expect(host.querySelector('.openbitfun-effort-slider')?.getAttribute('data-effort-fluid')).toBe('true');
    expect(surface.querySelector('.openbitfun-effort-surface__light')).not.toBeNull();
  });

  it('keeps idle effort stylesheets free of non-composited background-position animations', () => {
    const here = dirname(fileURLToPath(import.meta.url));
    const files = [
      resolve(here, 'composer/EffortMaterial.scss'),
      resolve(here, 'composer/ComposerEffortSurface.scss'),
      resolve(here, 'ReasoningPresetSelector.scss'),
      resolve(here, 'ReasoningEffortSlider.scss'),
    ];
    for (const file of files) {
      const css = readFileSync(file, 'utf8');
      expect(css, `${file} must not reference flint-effort-current`).not.toContain('flint-effort-current');
      expect(css, `${file} must not animate background-position`).not.toMatch(/background-position\s*:/);
    }
    const presetCss = readFileSync(resolve(here, 'ReasoningPresetSelector.scss'), 'utf8');
    expect(presetCss).not.toMatch(/animation\s*:[^;]*infinite/);
  });

  it('maps Tern heat ramp, circular glyph, and gates flux canvas on active state', () => {
    const semanticOptions = [
      { value: 'auto', label: 'Auto', meaning: 'auto' as const },
      { value: 'preset:low', label: 'Low', meaning: 'low' as const },
      { value: 'preset:medium', label: 'Medium', meaning: 'medium' as const },
      { value: 'preset:high', label: 'High', meaning: 'high' as const },
      { value: 'preset:xhigh', label: 'XHigh', meaning: 'xhigh' as const },
      { value: 'preset:max', label: 'Max', meaning: 'max' as const },
    ];
    act(() => root.render(
      <ReasoningEffortSlider options={semanticOptions} value="preset:max" valueLabel="Max" title="Reasoning effort" onSelect={onSelect} />,
    ));
    const slider = host.querySelector<HTMLElement>('.openbitfun-effort-slider')!;
    expect(slider.dataset.heat).toBe('5');
    expect(slider.querySelector('.flint-effort-ring')?.getAttribute('data-level')).toBe('max');
    expect(slider.querySelector('.openbitfun-effort-slider__chip-name')?.textContent).toBe('Max');
    expect(slider.querySelector('canvas.openbitfun-effort-slider__flux')).not.toBeNull();

    // Closing the popover (disabled=true) or toggling off fluid visuals tears down the flux canvas immediately.
    act(() => root.render(
      <ReasoningEffortSlider options={semanticOptions} value="preset:max" valueLabel="Max" title="Reasoning effort" disabled onSelect={onSelect} />,
    ));
    expect(host.querySelector('canvas.openbitfun-effort-slider__flux')).toBeNull();

    // Even when composer lighting (`effortVisuals`) is off, the open popover still
    // keeps its ephemeral Tern flux canvas alive, and tears it down on close (`disabled`).
    act(() => {
      effortVisualsStore.getState().setEnabled(false);
      root.render(
        <ReasoningEffortSlider options={semanticOptions} value="preset:high" valueLabel="High" title="Reasoning effort" onSelect={onSelect} />,
      );
    });
    expect(host.querySelector<HTMLElement>('.openbitfun-effort-slider')?.dataset.heat).toBe('3');
    expect(host.querySelector('canvas.openbitfun-effort-slider__flux')).not.toBeNull();
  });
});
