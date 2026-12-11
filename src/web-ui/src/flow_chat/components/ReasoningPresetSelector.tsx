import React, { useEffect, useId, useLayoutEffect, useMemo, useRef, useState } from 'react';
import { useStore } from 'zustand';
import { OverflowText, Portal, Tooltip } from '@openbitfun/ui';
import { effortVisualsStore } from '@/infrastructure/appearance/preferences/effortVisualsStore';
import { useI18n } from '@/infrastructure/i18n';
import { RetainedMountBoundary } from '@/shared/presence';
import { getAppearanceOverlayHost } from '@/infrastructure/appearance/runtime/AppearanceOverlayHost';
import type { ReasoningCatalogProjection } from '@/infrastructure/config/types';
import { usePrismSuite } from '@/features/prism-suite/usePrismSuite';
import { getModelSelectorAnchor, getModelSelectorDropdownLayout } from './modelSelectorDropdownPosition';
import {
  presetDisplayLabel, reasoningEffortGlyphLevel, reasoningEffortHeatLevel, reasoningEffortPaint, reasoningSelectionLabel,
  reasoningSliderChoices, reasoningSliderValue, resolveReasoningPresetChoice,
} from './reasoningPresetPresentation';
import { useComposerEffort } from './composer/ComposerEffortSurface';
import { EffortRingGlyph } from './EffortRingGlyph';
import { ReasoningEffortSlider } from './ReasoningEffortSlider';
import './ReasoningPresetSelector.scss';

interface ReasoningPresetSelectorProps {
  projection?: ReasoningCatalogProjection | null;
  selectedPreset?: string | null;
  allowDefaultReset?: boolean;
  requireConfirmation?: boolean;
  disabled?: boolean;
  loading?: boolean;
  triggerPresentation?: 'meter' | 'label';
  dropdownPlacement?: 'top' | 'bottom';
  modelMenuOpen?: boolean;
  onRequestOpen?: () => void;
  onSelect: (presetId: string | null) => void | Promise<boolean | void>;
}

export const ReasoningPresetSelector: React.FC<ReasoningPresetSelectorProps> = ({
  projection, selectedPreset, allowDefaultReset = true, requireConfirmation, disabled, loading,
  triggerPresentation = 'meter', dropdownPlacement = 'top', modelMenuOpen, onRequestOpen, onSelect,
}) => {
  const { t } = useI18n('flow-chat');
  const { effortCrystalActive } = usePrismSuite();
  const fluidVisuals = useStore(effortVisualsStore, state => state.enabled);
  const [expanded, setExpanded] = useState(false);
  const [keyboardOpen, setKeyboardOpen] = useState(false);
  const [pending, setPending] = useState(false);
  const pendingRef = useRef(false);
  const triggerRef = useRef<HTMLButtonElement>(null);
  const menuRef = useRef<HTMLDivElement>(null);
  const sliderRef = useRef<HTMLDivElement>(null);
  const menuId = useId();
  const [menuStyle, setMenuStyle] = useState<React.CSSProperties>({ position: 'fixed', opacity: 0 });
  const [resolvedPlacement, setResolvedPlacement] = useState(dropdownPlacement);

  const presets = useMemo(
    () => (projection?.status === 'known' ? projection.presets ?? [] : []), [projection],
  );
  const choices = reasoningSliderChoices(presets, allowDefaultReset, t);
  const selected = resolveReasoningPresetChoice(presets.find(preset => preset.id === selectedPreset), presets);
  const feedback = useComposerEffort();
  const owner = useRef(Symbol());
  const stop = Math.max(0, choices.findIndex(choice => choice.value === reasoningSliderValue(selected)));
  const { position: fraction, band } = reasoningEffortPaint(choices, stop);
  const heatLevel = reasoningEffortHeatLevel(choices, stop);
  const baseGlyphLevel = reasoningEffortGlyphLevel(choices, stop);
  const glyphLevel = heatLevel === 5 ? 'max' : baseGlyphLevel;
  const visible = choices.length > 0;
  useLayoutEffect(() => {
    feedback?.select(owner.current, visible ? { position: fraction, band } : null);
    return () => feedback?.select(owner.current, null);
  }, [feedback, visible, fraction, band]);
  const statusLabel = reasoningSelectionLabel(selected, t);
  const showLabel = triggerPresentation === 'label' || Boolean(selected);
  const defaultPreset = resolveReasoningPresetChoice(presets.find(preset => preset.id === projection?.default_preset), presets);
  const tooltip = selected
    ? t('reasoningSelector.current', { preset: statusLabel })
    : t('reasoningSelector.currentAuto', {
        preset: defaultPreset ? presetDisplayLabel(defaultPreset, t) : t('reasoningSelector.modelDefault'),
      });
  const open = expanded && !modelMenuOpen && presets.length > 0;
  const locked = disabled || loading || pending;
  useEffect(() => {
    if (modelMenuOpen || !presets.length) setExpanded(false);
  }, [modelMenuOpen, presets.length]);

  useLayoutEffect(() => {
    if (!open) return;
    const updatePosition = () => {
      const menu = menuRef.current;
      const trigger = triggerRef.current;
      if (!trigger || !menu) return;
      const composerEl = trigger.closest('.openbitfun-chat-input__box');
      const composerRect = composerEl?.getBoundingClientRect();
      const triggerRect = trigger.getBoundingClientRect();
      const maxWidth = composerRect && composerRect.width > 0
        ? Math.max(180, Math.floor(composerRect.width))
        : undefined;
      const measuredWidth = maxWidth ? Math.min(menu.offsetWidth, maxWidth) : menu.offsetWidth;
      // Opening transforms scale the painted rect, not the final layout box.
      const layout = getModelSelectorDropdownLayout(
        getModelSelectorAnchor(trigger), { width: measuredWidth, height: menu.scrollHeight },
        dropdownPlacement, { width: window.innerWidth, height: window.innerHeight }, 'center',
      );

      let left = Number.parseFloat(layout.style.left);
      if (composerRect && composerRect.width > 0) {
        const triggerCenter = triggerRect.left + triggerRect.width / 2;
        const idealLeft = triggerCenter - measuredWidth / 2;
        const minLeft = Math.max(8, composerRect.left);
        const maxLeft = Math.max(minLeft, Math.min(window.innerWidth - 8, composerRect.right) - measuredWidth);
        left = Math.round(Math.max(minLeft, Math.min(maxLeft, idealLeft)));
      }

      setMenuStyle({
        ...layout.style,
        left: `${left}px`,
        ...(maxWidth ? { maxWidth: `${maxWidth}px` } : {}),
        overflowY: menu.scrollHeight > Number.parseFloat(layout.style.maxHeight) ? 'auto' : undefined,
      });
      setResolvedPlacement(layout.placement);
    };
    updatePosition();
    const observer = new ResizeObserver(updatePosition);
    if (triggerRef.current) {
      observer.observe(triggerRef.current);
      const composer = triggerRef.current.closest('.openbitfun-chat-input__box');
      if (composer) observer.observe(composer);
    }
    if (menuRef.current) observer.observe(menuRef.current);
    window.addEventListener('scroll', updatePosition, true);
    window.addEventListener('resize', updatePosition);
    return () => {
      observer.disconnect();
      window.removeEventListener('scroll', updatePosition, true);
      window.removeEventListener('resize', updatePosition);
    };
  }, [dropdownPlacement, open]);

  useLayoutEffect(() => {
    if (open && menuStyle.visibility === 'visible') sliderRef.current?.focus({ preventScroll: true });
  }, [open, menuStyle.visibility]);

  function requestOpen(keyboard: boolean) {
    if (locked) return;
    onRequestOpen?.();
    setKeyboardOpen(keyboard);
    setExpanded(true);
  }

  async function select(value: string) {
    const choice = choices.find(item => item.value === value);
    if (!open || locked || pendingRef.current || !choice || (!requireConfirmation && choice.presetId === (selectedPreset ?? null))) return;
    pendingRef.current = true;
    setPending(true);
    try {
      await onSelect(choice.presetId);
    } finally {
      pendingRef.current = false;
      setPending(false);
    }
  }

  if (!presets.length) return null;
  return (
    <div
      className="openbitfun-reasoning-preset-selector"
      data-openbitfun-component="reasoning-preset-selector"
      data-openbitfun-part="root"
      data-openbitfun-state={open ? 'open' : undefined}
      data-openbitfun-presentation={showLabel ? 'label' : 'meter'}
    >
      <Tooltip content={tooltip} disabled={open}>
        <button data-overflow-trigger
          ref={triggerRef}
          type="button"
          className="openbitfun-reasoning-preset-selector__trigger"
          data-openbitfun-component="reasoning-preset-selector"
          data-openbitfun-part="trigger"
          data-openbitfun-state={open ? 'open' : undefined}
          data-testid="chat-reasoning-preset-selector-btn"
          aria-label={tooltip}
          aria-haspopup="dialog"
          aria-expanded={open}
          aria-controls={open ? menuId : undefined}
          disabled={locked}
          onClick={event => open ? setExpanded(false) : requestOpen(event.detail === 0)}
          onKeyDown={event => {
            if (event.key === 'ArrowDown' || event.key === 'ArrowUp') {
              event.preventDefault();
              requestOpen(true);
            }
          }}
        >
          <span aria-hidden="true" className="openbitfun-reasoning-preset-selector__meter" data-effort-band={band}
            data-effort-fluid={fluidVisuals ? 'true' : 'false'}
            style={{ '--meter-fill': `${fraction * 100}%` } as React.CSSProperties}>
            <EffortRingGlyph level={glyphLevel} size={14} animate={false} />
            <span className="openbitfun-reasoning-preset-selector__meter-stops" hidden>
              {choices.slice(0, 7).map((choice, i) => <i key={choice.value} data-lit={i <= Math.round(fraction * (Math.min(7, choices.length) - 1))} />)}
            </span>
          </span>
          {showLabel && (
            <OverflowText className="openbitfun-reasoning-preset-selector__trigger-label">{statusLabel}</OverflowText>
          )}
        </button>
      </Tooltip>

      <RetainedMountBoundary present={open}>
        <Portal
          target={getAppearanceOverlayHost}
          open={open}
          ownerRef={triggerRef}
          surfaceRef={menuRef}
          dismissOnPointerOutside
          onDismiss={reason => {
            if (reason === 'escape-key') triggerRef.current?.focus({ preventScroll: true });
            setExpanded(false);
          }}
        >
          <div
            ref={menuRef}
            role="dialog"
            id={menuId}
            className="openbitfun-reasoning-preset-selector__menu"
            data-openbitfun-component="reasoning-preset-selector"
            data-openbitfun-part="menu"
            data-placement={resolvedPlacement}
            data-open={open}
            data-keyboard-open={keyboardOpen}
            style={menuStyle}
            aria-hidden={!open}
            {...(!open ? { inert: '' } : {})}
            aria-busy={pending || loading || undefined}
            aria-label={t('reasoningSelector.title')}
            data-testid="chat-reasoning-preset-selector-menu"
          >
            <div className="openbitfun-reasoning-preset-selector__sheet">
              <ReasoningEffortSlider
                options={choices}
                value={reasoningSliderValue(selected)}
                valueLabel={statusLabel}
                title={t('reasoningSelector.title')}
                disabled={locked || !open}
                sourceLabel={allowDefaultReset && presets.every(p => p.source === 'adapter_fallback') ? t('reasoningSelector.inferred') : undefined}
                crystal={effortCrystalActive}
                sliderRef={sliderRef}
                onSelect={value => { void select(value); }}
              />
            </div>
          </div>
        </Portal>
      </RetainedMountBoundary>
    </div>
  );
};

export default ReasoningPresetSelector;
