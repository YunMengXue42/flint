// @vitest-environment jsdom

import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { beforeEach, describe, expect, it } from 'vitest';

import {
  FLINT_PRISM_ALABASTER_ID,
  FLINT_PRISM_CRYSTAL_ID,
  FLINT_PRISM_OBSIDIAN_ID,
  FLINT_PRISM_WARM_ID,
  PRISM_APPEARANCE_IDS,
  isPrismAppearanceId,
} from './prismPalettes';
import {
  builtinAppearanceCatalog,
  getBuiltinAppearance,
  getBuiltinAppearanceSwatch,
} from './catalog';
import { AppearanceRuntime } from '../runtime/AppearanceRuntime';
import { createDefaultAppearanceRegistry } from '../registry/defaultAppearanceRegistry';
import {
  DEFAULT_PRISM_PREFERENCES,
  PRISM_ACCENT_TONES,
  PRISM_ACCENT_TONE_SWATCHES,
  applyPrismPreferencesToRoot,
  getPrismPreferences,
  resetPrismPreferences,
  setPrismAccentTone,
  setPrismAmbientAura,
  setPrismReducedBlur,
  subscribePrismPreferences,
} from '../flint/prismPreferences';

const prismOpticsCss = readFileSync(
  resolve(process.cwd(), 'src/infrastructure/appearance/flint/prismOptics.css'),
  'utf8',
);
const flintGeometryCss = readFileSync(
  resolve(process.cwd(), 'src/infrastructure/appearance/flint/flintGeometry.css'),
  'utf8',
);
const flintCraftCss = readFileSync(
  resolve(process.cwd(), 'src/infrastructure/appearance/flint/flintCraft.css'),
  'utf8',
);

describe('Prism optical appearance suite', () => {
  it('registers all four dark and light Prism optical themes in the builtin catalog', () => {
    const expectedModes = new Map<string, 'dark' | 'light'>([
      [FLINT_PRISM_OBSIDIAN_ID, 'dark'],
      [FLINT_PRISM_WARM_ID, 'dark'],
      [FLINT_PRISM_CRYSTAL_ID, 'light'],
      [FLINT_PRISM_ALABASTER_ID, 'light'],
    ]);

    for (const id of PRISM_APPEARANCE_IDS) {
      expect(isPrismAppearanceId(id)).toBe(true);
      const entry = builtinAppearanceCatalog.find(item => item.id === id);
      expect(entry, `${id} should appear in catalog`).toBeDefined();
      expect(entry?.mode).toBe(expectedModes.get(id));

      const pkg = getBuiltinAppearance(id);
      expect(pkg?.renderers?.['theme-tokens']?.settings.tokens).toBeDefined();
      expect(pkg?.renderers?.monaco?.settings.colors).toBeDefined();

      const swatch = getBuiltinAppearanceSwatch(id);
      expect(swatch).toMatchObject({
        mode: expectedModes.get(id),
      });
      expect(swatch?.sidebar).toMatch(/^#[0-9a-f]{6}$/i);
      expect(swatch?.canvas).toMatch(/^#[0-9a-f]{6}$/i);
      expect(swatch?.accent).toMatch(/^#[0-9a-f]{6}$/i);
    }

    expect(isPrismAppearanceId('flint-paper')).toBe(false);
    expect(isPrismAppearanceId('flint-obsidian')).toBe(false);
  });

  it('passes AppearanceRuntime preflight and applyPackage for all four Prism themes', async () => {
    const runtime = new AppearanceRuntime(createDefaultAppearanceRegistry());
    for (const id of PRISM_APPEARANCE_IDS) {
      const pkg = getBuiltinAppearance(id)!;
      expect(() => runtime.preflight(pkg, {})).not.toThrow();
      const applied = await runtime.applyPackage(pkg, {});
      expect(applied.id).toBe(id);
    }
    await runtime.dispose();
  });

  it('keeps prism optical CSS strictly scoped to flint-prism-* themes with accessibility guards', () => {
    expect(prismOpticsCss).toContain(":root[data-openbitfun-appearance^='flint-prism-']");
    expect(prismOpticsCss).toContain(":root[data-openbitfun-appearance='flint-prism-warm']");
    expect(prismOpticsCss).toContain(":root[data-openbitfun-appearance='flint-prism-crystal']");
    expect(prismOpticsCss).toContain(":root[data-openbitfun-appearance='flint-prism-alabaster']");
    expect(prismOpticsCss).toContain('@media (prefers-reduced-motion: reduce)');
    expect(prismOpticsCss).toContain('@media (prefers-reduced-transparency: reduce), (prefers-contrast: more)');
    expect(prismOpticsCss).toContain("[data-flint-prism-aura='on']");
    expect(prismOpticsCss).toContain("[data-flint-prism-aura='off']");
    expect(prismOpticsCss).toContain("[data-flint-prism-reduced-blur='on']");
    for (const tone of ['cobalt', 'iris', 'amber', 'mono'] as const) {
      expect(prismOpticsCss).toContain(`[data-openbitfun-appearance-mode='dark'][data-flint-prism-accent='${tone}']`);
      expect(prismOpticsCss).toContain(`[data-openbitfun-appearance-mode='light'][data-flint-prism-accent='${tone}']`);
    }
  });

  it('uses attached document tabs for all flint-prism-* themes without underline overrides', () => {
    expect(flintGeometryCss).toContain(
      ":root[data-openbitfun-appearance^='flint-']:not([data-openbitfun-appearance^='flint-prism-'])",
    );
    expect(flintCraftCss).not.toMatch(
      /\[data-openbitfun-appearance\^='flint-'\]\s+\.openbitfun-scene-bar\s+\[data-openbitfun-component='tab-group'\]/,
    );
    expect(flintCraftCss).toContain(
      "[data-openbitfun-appearance^='flint-']:not([data-openbitfun-appearance^='flint-prism-']) .openbitfun-scene-bar [data-openbitfun-component='tab-group'] [role='tab']",
    );
    expect(prismOpticsCss).not.toContain("[role='tab'][aria-selected='true']::after");
    expect(prismOpticsCss).toContain('--openbitfun-control-tab-group-item-radius: 9px 9px 0 0;');
    expect(prismOpticsCss).toContain('--openbitfun-control-tab-group-item-height-sm: 34px;');
    expect(prismOpticsCss).toContain('border-bottom: 0;');
  });
});

describe('Prism ambient aura and accent tone preferences', () => {
  beforeEach(() => {
    window.localStorage.clear();
    document.documentElement.removeAttribute('data-flint-prism-aura');
    document.documentElement.removeAttribute('data-flint-prism-accent');
    document.documentElement.removeAttribute('data-flint-prism-reduced-blur');
    resetPrismPreferences();
  });

  it('defines swatches for all five accent tones and applies root attributes', () => {
    expect(PRISM_ACCENT_TONES).toEqual(['follow', 'cobalt', 'iris', 'amber', 'mono']);
    for (const tone of PRISM_ACCENT_TONES) {
      expect(PRISM_ACCENT_TONE_SWATCHES[tone]).toBeTruthy();
    }

    applyPrismPreferencesToRoot();
    expect(getPrismPreferences()).toEqual(DEFAULT_PRISM_PREFERENCES);
    expect(document.documentElement.getAttribute('data-flint-prism-aura')).toBe('on');
    expect(document.documentElement.getAttribute('data-flint-prism-accent')).toBe('follow');
    expect(document.documentElement.getAttribute('data-flint-prism-reduced-blur')).toBe('off');
  });

  it('persists ambient aura, accent tone, and reduced blur changes and notifies subscribers', () => {
    let calls = 0;
    const unsubscribe = subscribePrismPreferences(() => {
      calls += 1;
    });

    setPrismAmbientAura(false);
    setPrismAccentTone('iris');
    setPrismReducedBlur(true);

    expect(calls).toBe(3);
    expect(getPrismPreferences()).toMatchObject({ ambientAura: false, accentTone: 'iris', reducedBlur: true });
    expect(document.documentElement.getAttribute('data-flint-prism-aura')).toBe('off');
    expect(document.documentElement.getAttribute('data-flint-prism-accent')).toBe('iris');
    expect(document.documentElement.getAttribute('data-flint-prism-reduced-blur')).toBe('on');

    const stored = JSON.parse(window.localStorage.getItem('flint.appearance.prism.prefs.v1') ?? '{}');
    expect(stored).toMatchObject({ ambientAura: false, accentTone: 'iris', reducedBlur: true });

    unsubscribe();
  });

  it('defaults reducedBlur to false when reading legacy stored preferences', () => {
    const legacyPayload = JSON.stringify({
      ambientAura: false,
      accentTone: 'amber',
      mascot: false,
    });
    window.localStorage.setItem('flint.appearance.prism.prefs.v1', legacyPayload);
    window.dispatchEvent(new StorageEvent('storage', { key: 'flint.appearance.prism.prefs.v1' }));

    expect(getPrismPreferences()).toMatchObject({
      ambientAura: false,
      accentTone: 'amber',
      mascot: false,
      reducedBlur: false,
    });
    expect(document.documentElement.getAttribute('data-flint-prism-reduced-blur')).toBe('off');
  });
});
