// @vitest-environment jsdom

import React from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { AppearancePackageConfigSection } from './AppearancePackageConfigSection';

const selectAppearanceMock = vi.hoisted(() => vi.fn());
const appearanceStateMock = vi.hoisted(() => ({
  selectedAppearanceId: 'system',
  appearances: [
    {
      id: 'openbitfun-dark',
      name: 'Dark',
      description: 'Default dark appearance',
      version: '1.0.0',
      mode: 'dark',
      source: 'builtin',
    },
    {
      id: 'openbitfun-light',
      name: 'Light',
      description: 'Default light appearance',
      version: '1.0.0',
      mode: 'light',
      source: 'builtin',
    },
  ] as Array<{
    id: string;
    name: string;
    description: string;
    version: string;
    mode: 'dark' | 'light';
    source: 'builtin';
  }>,
}));

vi.mock('react-i18next', async importOriginal => ({
  ...await importOriginal<typeof import('react-i18next')>(),
  useTranslation: () => ({ t: (key: string) => key }),
}));

vi.mock('@/infrastructure/appearance', async importOriginal => ({
  ...await importOriginal<typeof import('@/infrastructure/appearance')>(),
  SYSTEM_APPEARANCE_ID: 'system',
  useAppearance: () => ({
    appearances: appearanceStateMock.appearances,
    selectedAppearanceId: appearanceStateMock.selectedAppearanceId,
    initialized: true,
    status: 'ready',
    select: selectAppearanceMock,
  }),
}));

describe('AppearancePackageConfigSection', () => {
  beforeEach(() => {
    appearanceStateMock.selectedAppearanceId = 'system';
    appearanceStateMock.appearances = [
      {
        id: 'openbitfun-dark',
        name: 'Dark',
        description: 'Default dark appearance',
        version: '1.0.0',
        mode: 'dark',
        source: 'builtin',
      },
      {
        id: 'openbitfun-light',
        name: 'Light',
        description: 'Default light appearance',
        version: '1.0.0',
        mode: 'light',
        source: 'builtin',
      },
    ];
    selectAppearanceMock.mockReset();
  });

  it('offers the built-in picker and an expandable JSON skin editor', () => {
    const html = renderToStaticMarkup(<AppearancePackageConfigSection />);

    expect(html).toContain('theme.nativeName');
    expect(html).toContain('data-testid="appearance-builtin-theme-select"');
    expect(html.match(/data-testid="appearance-builtin-theme-option"/g)).toHaveLength(3);
    expect(html).toContain('data-openbitfun-package-type="native"');
    expect(html).toContain('flintSkin.title');
    expect(html).not.toContain('flintSkin.apply');
  });

  it('renders one-click Prism optical swatch cards when Prism themes are present', () => {
    appearanceStateMock.appearances = [
      { id: 'flint-paper', name: 'Flint Paper', description: '', version: '1.0.0', mode: 'light', source: 'builtin' },
      { id: 'flint-obsidian', name: 'Flint Obsidian', description: '', version: '1.0.0', mode: 'dark', source: 'builtin' },
      { id: 'flint-prism-obsidian', name: 'Prism Obsidian', description: '', version: '1.0.0', mode: 'dark', source: 'builtin' },
      { id: 'flint-prism-warm', name: 'Prism Warm', description: '', version: '1.0.0', mode: 'dark', source: 'builtin' },
      { id: 'flint-prism-crystal', name: 'Prism Crystal', description: '', version: '1.0.0', mode: 'light', source: 'builtin' },
      { id: 'flint-prism-alabaster', name: 'Prism Alabaster', description: '', version: '1.0.0', mode: 'light', source: 'builtin' },
    ];
    appearanceStateMock.selectedAppearanceId = 'flint-prism-obsidian';

    const html = renderToStaticMarkup(<AppearancePackageConfigSection />);
    expect(html).toContain('data-testid="appearance-prism-swatches"');
    expect(html).toContain('data-appearance-id="flint-prism-obsidian"');
    expect(html).toContain('data-appearance-id="flint-prism-warm"');
    expect(html).toContain('data-appearance-id="flint-prism-crystal"');
    expect(html).toContain('data-appearance-id="flint-prism-alabaster"');
    expect(html).toContain('data-testid="appearance-prism-controls"');
    expect(html).toContain('data-prism-active="true"');
    expect(html).toContain('data-testid="prism-ambient-aura-toggle"');
    expect(html).toContain('data-testid="prism-reduced-blur-toggle"');
    expect(html).toContain('data-accent-tone="follow"');
    expect(html).toContain('data-accent-tone="cobalt"');
    expect(html).toContain('data-accent-tone="iris"');
    expect(html).toContain('data-accent-tone="amber"');
    expect(html).toContain('data-accent-tone="mono"');
  });

  it('falls back to the system option when a persisted package selection is unavailable', () => {
    appearanceStateMock.selectedAppearanceId = 'removed.appearance';
    const html = renderToStaticMarkup(<AppearancePackageConfigSection />);
    expect(html).toContain('data-testid="appearance-builtin-theme-select"');
  });
});
