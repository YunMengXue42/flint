import { useSyncExternalStore } from 'react';

export const PRISM_ACCENT_TONES = Object.freeze([
  'follow',
  'cobalt',
  'iris',
  'amber',
  'mono',
] as const);

export type PrismAccentTone = typeof PRISM_ACCENT_TONES[number];

export const PRISM_PERIODIC_PICKER_MODES = Object.freeze([
  '2d',
  '3d',
  'off',
] as const);

export type PrismPeriodicPickerMode = typeof PRISM_PERIODIC_PICKER_MODES[number];

export const PRISM_ACCENT_TONE_SWATCHES: Readonly<Record<PrismAccentTone, string>> = Object.freeze({
  follow: 'conic-gradient(from 210deg, #4c8df6, #9b72cb, #e06c75, #f2b84b, #4c8df6)',
  cobalt: '#4e7fd1',
  iris: '#8a60be',
  amber: '#df9a49',
  mono: 'linear-gradient(135deg, #e4e4ea 0%, #64748b 100%)',
});

export interface PrismPreferences {
  ambientAura: boolean;
  accentTone: PrismAccentTone;
  /** Disable expensive live backdrop-filter blur and lower decorative canvas FPS for smoother rendering */
  reducedBlur: boolean;
  /** Ch13: 512K physical context liquid vial & dual-window quota popover */
  contextVial: boolean;
  /** Ch14: Starfield / cut-crystal reasoning effort slider */
  effortCrystal: boolean;
  /** Ch8: Periodic model picker ('2d' default | '3d' keyboard | 'off') */
  periodicPicker: PrismPeriodicPickerMode;
  /** Ch10: Dual pixel mascot rig & day/night props above composer */
  mascot: boolean;
  /** Ch7: Custom static / video wallpaper (Beta, default off) */
  wallpaperEnabled: boolean;
  wallpaperOpacity: number;
  wallpaperBlur: number;
  wallpaperScrim: number;
  /** Ch12: Studio home dashboard & subtle glyph ripple matrix */
  homeStudio: boolean;
  /** Ch15: Long code fold, sticky header, prompt outline & Alt+Up/Down jump */
  workbenchEnhancer: boolean;
}

const STORAGE_KEY = 'flint.appearance.prism.prefs.v1';
const AURA_ATTR = 'data-flint-prism-aura';
const ACCENT_ATTR = 'data-flint-prism-accent';
const WALLPAPER_ATTR = 'data-flint-prism-wallpaper';
const REDUCED_BLUR_ATTR = 'data-flint-prism-reduced-blur';

export const DEFAULT_PRISM_PREFERENCES: Readonly<PrismPreferences> = Object.freeze({
  ambientAura: true,
  accentTone: 'follow',
  reducedBlur: false,
  contextVial: true,
  effortCrystal: true,
  periodicPicker: '2d',
  mascot: true,
  wallpaperEnabled: false,
  wallpaperOpacity: 0.42,
  wallpaperBlur: 2,
  wallpaperScrim: 0.46,
  homeStudio: true,
  workbenchEnhancer: true,
});

function isPrismAccentTone(value: unknown): value is PrismAccentTone {
  return typeof value === 'string' && (PRISM_ACCENT_TONES as readonly string[]).includes(value);
}

function isPrismPeriodicPickerMode(value: unknown): value is PrismPeriodicPickerMode {
  return typeof value === 'string' && (PRISM_PERIODIC_PICKER_MODES as readonly string[]).includes(value);
}

function clampNumber(value: unknown, min: number, max: number, fallback: number): number {
  if (typeof value !== 'number' || !Number.isFinite(value)) return fallback;
  return Math.min(max, Math.max(min, value));
}

function readStoredPreferences(): PrismPreferences {
  if (typeof window === 'undefined' || typeof window.localStorage === 'undefined') {
    return { ...DEFAULT_PRISM_PREFERENCES };
  }
  try {
    const raw = window.localStorage.getItem(STORAGE_KEY);
    if (!raw) return { ...DEFAULT_PRISM_PREFERENCES };
    const parsed = JSON.parse(raw) as Partial<PrismPreferences> | null;
    if (!parsed || typeof parsed !== 'object') return { ...DEFAULT_PRISM_PREFERENCES };
    return {
      ambientAura: typeof parsed.ambientAura === 'boolean' ? parsed.ambientAura : DEFAULT_PRISM_PREFERENCES.ambientAura,
      accentTone: isPrismAccentTone(parsed.accentTone) ? parsed.accentTone : DEFAULT_PRISM_PREFERENCES.accentTone,
      reducedBlur: typeof parsed.reducedBlur === 'boolean' ? parsed.reducedBlur : DEFAULT_PRISM_PREFERENCES.reducedBlur,
      contextVial: typeof parsed.contextVial === 'boolean' ? parsed.contextVial : DEFAULT_PRISM_PREFERENCES.contextVial,
      effortCrystal: typeof parsed.effortCrystal === 'boolean' ? parsed.effortCrystal : DEFAULT_PRISM_PREFERENCES.effortCrystal,
      periodicPicker: isPrismPeriodicPickerMode(parsed.periodicPicker) ? parsed.periodicPicker : DEFAULT_PRISM_PREFERENCES.periodicPicker,
      mascot: typeof parsed.mascot === 'boolean' ? parsed.mascot : DEFAULT_PRISM_PREFERENCES.mascot,
      wallpaperEnabled: typeof parsed.wallpaperEnabled === 'boolean' ? parsed.wallpaperEnabled : DEFAULT_PRISM_PREFERENCES.wallpaperEnabled,
      wallpaperOpacity: clampNumber(parsed.wallpaperOpacity, 0.1, 1, DEFAULT_PRISM_PREFERENCES.wallpaperOpacity),
      wallpaperBlur: clampNumber(parsed.wallpaperBlur, 0, 24, DEFAULT_PRISM_PREFERENCES.wallpaperBlur),
      wallpaperScrim: clampNumber(parsed.wallpaperScrim, 0, 0.9, DEFAULT_PRISM_PREFERENCES.wallpaperScrim),
      homeStudio: typeof parsed.homeStudio === 'boolean' ? parsed.homeStudio : DEFAULT_PRISM_PREFERENCES.homeStudio,
      workbenchEnhancer: typeof parsed.workbenchEnhancer === 'boolean' ? parsed.workbenchEnhancer : DEFAULT_PRISM_PREFERENCES.workbenchEnhancer,
    };
  } catch {
    return { ...DEFAULT_PRISM_PREFERENCES };
  }
}

let currentPreferences: PrismPreferences = Object.freeze(readStoredPreferences());
const listeners = new Set<() => void>();
let storageListenerBound = false;

export function applyPrismPreferencesToRoot(prefs: PrismPreferences = currentPreferences): void {
  if (typeof document === 'undefined' || !document.documentElement) return;
  const root = document.documentElement;
  root.setAttribute(AURA_ATTR, prefs.ambientAura ? 'on' : 'off');
  root.setAttribute(ACCENT_ATTR, prefs.accentTone);
  root.setAttribute(WALLPAPER_ATTR, prefs.wallpaperEnabled ? 'on' : 'off');
  root.setAttribute(REDUCED_BLUR_ATTR, prefs.reducedBlur ? 'on' : 'off');
  root.style.setProperty('--prism-wallpaper-scrim', String(prefs.wallpaperScrim));
}

function emit(): void {
  listeners.forEach(listener => listener());
}

function ensureStorageListener(): void {
  if (storageListenerBound || typeof window === 'undefined') return;
  storageListenerBound = true;
  window.addEventListener('storage', event => {
    if (event.key !== STORAGE_KEY) return;
    currentPreferences = Object.freeze(readStoredPreferences());
    applyPrismPreferencesToRoot(currentPreferences);
    emit();
  });
}

function persist(next: PrismPreferences): void {
  currentPreferences = Object.freeze(next);
  applyPrismPreferencesToRoot(currentPreferences);
  if (typeof window !== 'undefined' && typeof window.localStorage !== 'undefined') {
    try {
      window.localStorage.setItem(STORAGE_KEY, JSON.stringify(currentPreferences));
    } catch {
      // Ignore storage quota or private-mode failures.
    }
  }
  emit();
}

export function getPrismPreferences(): PrismPreferences {
  return currentPreferences;
}

export function updatePrismPreferences(patch: Partial<PrismPreferences>): void {
  const next: PrismPreferences = {
    ...currentPreferences,
    ...patch,
    accentTone: patch.accentTone !== undefined && isPrismAccentTone(patch.accentTone)
      ? patch.accentTone
      : currentPreferences.accentTone,
    periodicPicker: patch.periodicPicker !== undefined && isPrismPeriodicPickerMode(patch.periodicPicker)
      ? patch.periodicPicker
      : currentPreferences.periodicPicker,
    wallpaperOpacity: patch.wallpaperOpacity !== undefined
      ? clampNumber(patch.wallpaperOpacity, 0.1, 1, currentPreferences.wallpaperOpacity)
      : currentPreferences.wallpaperOpacity,
    wallpaperBlur: patch.wallpaperBlur !== undefined
      ? clampNumber(patch.wallpaperBlur, 0, 24, currentPreferences.wallpaperBlur)
      : currentPreferences.wallpaperBlur,
    wallpaperScrim: patch.wallpaperScrim !== undefined
      ? clampNumber(patch.wallpaperScrim, 0, 0.9, currentPreferences.wallpaperScrim)
      : currentPreferences.wallpaperScrim,
  };
  const changed = (Object.keys(next) as Array<keyof PrismPreferences>).some(
    key => next[key] !== currentPreferences[key],
  );
  if (!changed) return;
  persist(next);
}

export function setPrismAmbientAura(enabled: boolean): void {
  updatePrismPreferences({ ambientAura: enabled });
}

export function setPrismAccentTone(tone: PrismAccentTone): void {
  updatePrismPreferences({ accentTone: tone });
}

export function setPrismReducedBlur(enabled: boolean): void {
  updatePrismPreferences({ reducedBlur: enabled });
}

export function resetPrismPreferences(): void {
  persist({ ...DEFAULT_PRISM_PREFERENCES });
}

export function subscribePrismPreferences(listener: () => void): () => void {
  ensureStorageListener();
  listeners.add(listener);
  return () => listeners.delete(listener);
}

export function usePrismPreferences(): PrismPreferences & {
  setAmbientAura: (enabled: boolean) => void;
  setAccentTone: (tone: PrismAccentTone) => void;
  setReducedBlur: (enabled: boolean) => void;
  updatePreferences: (patch: Partial<PrismPreferences>) => void;
} {
  const snapshot = useSyncExternalStore(
    subscribePrismPreferences,
    getPrismPreferences,
    getPrismPreferences,
  );
  return {
    ...snapshot,
    setAmbientAura: setPrismAmbientAura,
    setAccentTone: setPrismAccentTone,
    setReducedBlur: setPrismReducedBlur,
    updatePreferences: updatePrismPreferences,
  };
}
