import { ActionCard, Icon, Select } from '@openbitfun/ui';
import { Check, Monitor, Sparkles } from 'lucide-react';
import { useMemo, useState, type CSSProperties } from 'react';
import { useTranslation } from 'react-i18next';
import type { TFunction } from 'i18next';

import {
  DEFAULT_DARK_APPEARANCE_ID,
  DEFAULT_LIGHT_APPEARANCE_ID,
  PRISM_ACCENT_TONES,
  PRISM_ACCENT_TONE_SWATCHES,
  SYSTEM_APPEARANCE_ID,
  getBuiltinAppearanceSwatch,
  isPrismAppearanceId,
  useAppearance,
  usePrismPreferences,
  type AppearanceCatalogEntry,
} from '@/infrastructure/appearance';
import { ConfigPageSection, formatStandaloneUiText } from './common';
import { FlintSkinEditor } from './FlintSkinEditor';
import { PrismWidgetsSettingsCard } from '@/features/prism-suite/PrismWidgetsSettingsCard';
import './AppearancePackageConfigSection.scss';

const DEFAULT_APPEARANCE_PREVIEW_SRC = '/assets/appearance/openbitfun-default-preview@4x.png';

function builtinAppearanceDisplayName(
  appearance: AppearanceCatalogEntry,
  t: TFunction,
): string {
  if (appearance.id === 'flint-obsidian' || appearance.id === 'flint-paper') return appearance.name;
  const presetId = appearance.id.replace(/^builtin\./, '');
  return t(`appearance.presets.${presetId}.name`, { defaultValue: appearance.name });
}

function swatchStyle(appearanceId: string): CSSProperties | undefined {
  const swatch = getBuiltinAppearanceSwatch(appearanceId);
  if (!swatch) return undefined;
  return {
    '--swatch-sidebar': swatch.sidebar,
    '--swatch-canvas': swatch.canvas,
    '--swatch-surface': swatch.surface,
    '--swatch-accent': swatch.accent,
    '--swatch-text': swatch.text,
    '--swatch-border': swatch.border,
  } as CSSProperties;
}

/** The built-in appearance selector is the bridge to the new design system. */
export function AppearancePackageConfigSection() {
  const { t } = useTranslation('settings/appearance');
  const { t: tApplication } = useTranslation('settings/application');
  const [editorOpen, setEditorOpen] = useState(false);
  const {
    appearances: appearanceCatalog,
    selectedAppearanceId,
    select,
    initialized,
    status,
  } = useAppearance();
  const {
    ambientAura,
    accentTone,
    reducedBlur,
    setAmbientAura,
    setAccentTone,
    setReducedBlur,
  } = usePrismPreferences();
  const builtinAppearances = useMemo(
    () => appearanceCatalog.filter(appearance => appearance.source === 'builtin'),
    [appearanceCatalog],
  );
  const prismAppearances = useMemo(
    () => builtinAppearances.filter(appearance => isPrismAppearanceId(appearance.id)),
    [builtinAppearances],
  );
  const classicAppearances = useMemo(
    () => builtinAppearances.filter(
      appearance => appearance.id === DEFAULT_LIGHT_APPEARANCE_ID || appearance.id === DEFAULT_DARK_APPEARANCE_ID,
    ),
    [builtinAppearances],
  );
  const builtinThemeOptions = useMemo(() => [
    {
      value: SYSTEM_APPEARANCE_ID,
      label: tApplication('appearance.systemAppearance'),
      group: t('theme.builtinTheme'),
      testId: 'appearance-builtin-theme-option',
      testAttributes: { 'data-appearance-id': SYSTEM_APPEARANCE_ID },
    },
    ...builtinAppearances.map(appearance => ({
      value: appearance.id,
      label: builtinAppearanceDisplayName(appearance, tApplication),
      group: t('theme.builtinTheme'),
      testId: 'appearance-builtin-theme-option',
      testAttributes: { 'data-appearance-id': appearance.id },
    })),
    ...appearanceCatalog.filter(appearance => appearance.isFlintSkin).map(appearance => ({
      value: appearance.id,
      label: appearance.name,
      group: t('flintSkin.title'),
    })),
  ], [appearanceCatalog, builtinAppearances, t, tApplication]);
  const selectedBuiltinThemeId = builtinThemeOptions.some(option => option.value === selectedAppearanceId)
    ? selectedAppearanceId
    : SYSTEM_APPEARANCE_ID;
  const prismActive = isPrismAppearanceId(selectedBuiltinThemeId);
  const busy = !initialized || status === 'applying';
  const selected = builtinThemeOptions.some(option => option.value === selectedAppearanceId);

  return (
    <ConfigPageSection
      className="appearance-package-config"
      title={t('theme.title')}
      bodySurface={false}
      fieldSurface="ambient"
      data-openbitfun-component="appearance-settings"
      data-openbitfun-part="packageSection"
      data-openbitfun-package-type="native"
      data-openbitfun-state={busy ? 'disabled' : undefined}
    >
      <div className="appearance-package-config__gallery">
        <article
          className="appearance-package-config__card"
          aria-label={t('theme.nativeName')}
          data-testid="appearance-package-card"
          data-appearance-id={SYSTEM_APPEARANCE_ID}
          data-openbitfun-component="appearance-settings"
          data-openbitfun-part="packagePreview"
          data-openbitfun-package-type="native"
          data-openbitfun-state={busy ? 'disabled' : undefined}
        >
          <ActionCard
            className="appearance-package-config__card-action"
            triggerClassName="appearance-package-config__card-select"
            selected={selected}
            aria-label={t('theme.nativeName')}
            aria-pressed={selected}
            disabled={busy}
            body={(
              <>
                <span className="appearance-package-config__card-preview appearance-package-config__card-preview--builtin">
                  <img src={DEFAULT_APPEARANCE_PREVIEW_SRC} alt="" />
                </span>
                <span className="appearance-package-config__card-body appearance-package-config__card-body--inline">
                  <span className="appearance-package-config__card-copy">
                    <strong>{t('theme.nativeName')}</strong>
                    <span className="appearance-package-config__card-description">
                      {formatStandaloneUiText(t('theme.nativeDescription'))}
                    </span>
                  </span>
                  <span
                    className="appearance-package-config__builtin-theme-select"
                    data-openbitfun-component="appearance-settings"
                    data-openbitfun-part="packageBuiltinTheme"
                  >
                    <Select
                      size="sm"
                      value={selectedBuiltinThemeId}
                      placeholder={t('theme.builtinTheme')}
                      options={builtinThemeOptions}
                      onValueChange={value => void select(String(value))}
                      disabled={busy}
                      aria-label={t('theme.builtinTheme')}
                      data-testid="appearance-builtin-theme-select"
                    />
                  </span>
                </span>
              </>
            )}
          />
        </article>
      </div>

      {prismAppearances.length > 0 && (
        <div className="appearance-package-config__swatches" data-testid="appearance-prism-swatches">
          <div className="appearance-package-config__swatch-group">
            <div className="appearance-package-config__swatch-header">
              <span className="appearance-package-config__swatch-title">{t('theme.prismGroupTitle')}</span>
              <span className="appearance-package-config__swatch-hint">{t('theme.prismGroupHint')}</span>
            </div>
            <div className="appearance-package-config__prism-grid" role="group" aria-label={t('theme.prismGroupTitle')}>
              {prismAppearances.map(appearance => {
                const isSelected = selectedBuiltinThemeId === appearance.id;
                const displayName = builtinAppearanceDisplayName(appearance, tApplication);
                const modeLabel = appearance.mode === 'dark' ? t('theme.modeDark') : t('theme.modeLight');
                return (
                  <button
                    key={appearance.id}
                    type="button"
                    className={`appearance-package-config__prism-card${isSelected ? ' is-selected' : ''}`}
                    style={swatchStyle(appearance.id)}
                    aria-pressed={isSelected}
                    disabled={busy}
                    data-testid="appearance-theme-swatch"
                    data-appearance-id={appearance.id}
                    onClick={() => void select(appearance.id)}
                  >
                    <span className="appearance-package-config__mini-window" aria-hidden="true">
                      <span className="appearance-package-config__mini-sidebar">
                        <span className="appearance-package-config__mini-nav-bar is-accent" />
                        <span className="appearance-package-config__mini-nav-bar" />
                        <span className="appearance-package-config__mini-nav-bar is-short" />
                      </span>
                      <span className="appearance-package-config__mini-main">
                        <span className="appearance-package-config__mini-lines">
                          <span className="appearance-package-config__mini-line is-wide" />
                          <span className="appearance-package-config__mini-line is-narrow" />
                        </span>
                        <span className="appearance-package-config__mini-composer">
                          <span className="appearance-package-config__mini-send" />
                        </span>
                      </span>
                    </span>
                    <span className="appearance-package-config__prism-meta">
                      <span className="appearance-package-config__prism-name">{displayName}</span>
                      <span className="appearance-package-config__prism-badge">
                        {isSelected && <Icon glyph={Check} size="xs" aria-hidden="true" />}
                        {modeLabel}
                      </span>
                    </span>
                  </button>
                );
              })}
            </div>

            <div
              className={`appearance-package-config__prism-controls${prismActive ? '' : ' is-inactive'}`}
              data-testid="appearance-prism-controls"
              data-prism-active={prismActive ? 'true' : 'false'}
            >
              <div className="appearance-package-config__controls-header">
                <span className="appearance-package-config__controls-title">
                  <Icon glyph={Sparkles} size="xs" aria-hidden="true" />
                  <span>{t('theme.prismEffectsTitle')}</span>
                </span>
                {!prismActive && (
                  <span className="appearance-package-config__controls-note">
                    {t('theme.prismOnlyHint')}
                  </span>
                )}
              </div>

              <div className="appearance-package-config__control-row">
                <span className="appearance-package-config__control-copy">
                  <span className="appearance-package-config__control-label">{t('theme.ambientAura')}</span>
                  <span className="appearance-package-config__control-desc">{t('theme.ambientAuraHint')}</span>
                </span>
                <button
                  type="button"
                  role="switch"
                  aria-checked={ambientAura}
                  aria-label={t('theme.ambientAura')}
                  className={`appearance-package-config__switch${ambientAura ? ' is-checked' : ''}`}
                  data-testid="prism-ambient-aura-toggle"
                  onClick={() => setAmbientAura(!ambientAura)}
                >
                  <span className="appearance-package-config__switch-thumb" aria-hidden="true" />
                </button>
              </div>

              <div className="appearance-package-config__control-row">
                <span className="appearance-package-config__control-copy">
                  <span className="appearance-package-config__control-label">{t('theme.reducedBlur')}</span>
                  <span className="appearance-package-config__control-desc">{t('theme.reducedBlurHint')}</span>
                </span>
                <button
                  type="button"
                  role="switch"
                  aria-checked={reducedBlur}
                  aria-label={t('theme.reducedBlur')}
                  className={`appearance-package-config__switch${reducedBlur ? ' is-checked' : ''}`}
                  data-testid="prism-reduced-blur-toggle"
                  onClick={() => setReducedBlur(!reducedBlur)}
                >
                  <span className="appearance-package-config__switch-thumb" aria-hidden="true" />
                </button>
              </div>

              <div className="appearance-package-config__control-row">
                <span className="appearance-package-config__control-label">{t('theme.accentTone')}</span>
                <div
                  className="appearance-package-config__tone-group"
                  role="group"
                  aria-label={t('theme.accentTone')}
                >
                  {PRISM_ACCENT_TONES.map(tone => {
                    const isSelected = accentTone === tone;
                    return (
                      <button
                        key={tone}
                        type="button"
                        className={`appearance-package-config__tone-chip${isSelected ? ' is-selected' : ''}`}
                        aria-pressed={isSelected}
                        data-testid="prism-accent-tone-option"
                        data-accent-tone={tone}
                        onClick={() => setAccentTone(tone)}
                      >
                        <span
                          className="appearance-package-config__tone-dot"
                          style={{ '--tone-swatch': PRISM_ACCENT_TONE_SWATCHES[tone] } as CSSProperties}
                          aria-hidden="true"
                        />
                        <span>{t(`theme.accentTones.${tone}`)}</span>
                      </button>
                    );
                  })}
                </div>
              </div>
            </div>

            <PrismWidgetsSettingsCard prismActive={prismActive} />
          </div>

          {classicAppearances.length > 0 && (
            <div className="appearance-package-config__swatch-group">
              <span className="appearance-package-config__swatch-title">{t('theme.classicGroupTitle')}</span>
              <div className="appearance-package-config__classic-row">
                <button
                  type="button"
                  className={`appearance-package-config__classic-chip${selectedBuiltinThemeId === SYSTEM_APPEARANCE_ID ? ' is-selected' : ''}`}
                  aria-pressed={selectedBuiltinThemeId === SYSTEM_APPEARANCE_ID}
                  disabled={busy}
                  data-testid="appearance-theme-swatch"
                  data-appearance-id={SYSTEM_APPEARANCE_ID}
                  onClick={() => void select(SYSTEM_APPEARANCE_ID)}
                >
                  <Icon glyph={Monitor} size="xs" aria-hidden="true" />
                  <span>{tApplication('appearance.systemAppearance')}</span>
                </button>
                {classicAppearances.map(appearance => {
                  const isSelected = selectedBuiltinThemeId === appearance.id;
                  return (
                    <button
                      key={appearance.id}
                      type="button"
                      className={`appearance-package-config__classic-chip${isSelected ? ' is-selected' : ''}`}
                      style={swatchStyle(appearance.id)}
                      aria-pressed={isSelected}
                      disabled={busy}
                      data-testid="appearance-theme-swatch"
                      data-appearance-id={appearance.id}
                      onClick={() => void select(appearance.id)}
                    >
                      <span className="appearance-package-config__chip-dot" aria-hidden="true" />
                      <span>{builtinAppearanceDisplayName(appearance, tApplication)}</span>
                    </button>
                  );
                })}
              </div>
            </div>
          )}
        </div>
      )}

      <details className="m-3" onToggle={event => setEditorOpen(event.currentTarget.open)}>
        <summary className="mb-3 cursor-pointer text-fg">{t('flintSkin.title')}</summary>
        {editorOpen && <FlintSkinEditor disabled={busy} />}
      </details>
    </ConfigPageSection>
  );
}
