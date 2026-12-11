import { useId, useLayoutEffect, useRef, useState, type CSSProperties, type KeyboardEvent, type PointerEvent, type RefObject } from 'react';
import { useStore } from 'zustand';
import { OverflowText } from '@openbitfun/ui';
import { effortVisualsStore } from '@/infrastructure/appearance/preferences/effortVisualsStore';
import {
  reasoningEffortGlyphLevel,
  reasoningEffortHeatLevel,
  reasoningEffortPaint,
  type EffortStop,
} from './reasoningPresetPresentation';
import { useComposerEffort } from './composer/ComposerEffortSurface';
import { EFFORT_FLUX_PALETTES, EffortFluxCanvas } from './EffortFluxCanvas';
import { EffortRingGlyph } from './EffortRingGlyph';
import './ReasoningEffortSlider.scss';

interface Props {
  options: readonly (EffortStop & { label: string })[];
  value: string;
  valueLabel: string;
  title: string;
  disabled?: boolean;
  crystal?: boolean;
  /** A collapsing settings row lets the user explore before Enter applies. */
  confirmHint?: string;
  sourceLabel?: string;
  sliderRef?: RefObject<HTMLDivElement>;
  onSelect: (value: string) => void;
}

/**
 * 1:1 port of Tern's single-row `.pk-level` thinking-effort pill slider (MIT, Stencil Labs):
 * left thinking icon + 26px GPU `flux()` pill track + centered frosted chip + bottom step dots.
 */
export function ReasoningEffortSlider({
  options, value, valueLabel, title, disabled, crystal, confirmHint, sourceLabel, sliderRef, onSelect,
}: Props) {
  const titleId = useId();
  const hintId = useId();
  const fluidVisuals = useStore(effortVisualsStore, state => state.enabled);
  const ownRef = useRef<HTMLDivElement>(null);
  const rail = sliderRef ?? ownRef;
  const feedback = useComposerEffort();
  const owner = useRef(Symbol());
  const surface = useRef<HTMLDivElement>(null);
  const frame = useRef(0);
  const position = useRef(0);
  const pointer = useRef<number | null>(null);
  const geometry = useRef({ left: 0, width: 1, rtl: false });
  const [preview, setPreview] = useState<string | null>(null);
  const index = options.findIndex(option => option.value === (preview ?? value));
  const safeIndex = Math.max(0, index);
  const last = options.length - 1;
  const paint = reasoningEffortPaint(options, index);
  const heatLevel = reasoningEffortHeatLevel(options, safeIndex);
  const baseGlyphLevel = reasoningEffortGlyphLevel(options, safeIndex);
  // Match Tern: when the top step ignites to heat 5 (fire + sparks), the chip ring catches fire too.
  const chipGlyphLevel = heatLevel === 5 ? 'max' : baseGlyphLevel;
  const fluxPalette = EFFORT_FLUX_PALETTES[heatLevel];
  const label = options[index]?.label ?? valueLabel;
  const optionKeys = JSON.stringify(options.map(option => option.value));
  // Ephemeral popover WebGL flux runs whenever open (!disabled); torn down immediately on close.
  const fluxActive = !disabled;

  function clearPreview() {
    cancelAnimationFrame(frame.current);
    frame.current = 0;
    surface.current?.style.removeProperty('--effort-position-ratio');
    surface.current?.removeAttribute('data-dragging');
    feedback?.preview(owner.current, null);
  }

  // A retained exit, new target catalog or externally changed selection must
  // not turn the tail of an old gesture into a write against the new state.
  useLayoutEffect(() => {
    setPreview(null);
    const node = rail.current;
    return () => {
      clearPreview();
      const id = pointer.current;
      pointer.current = null;
      if (id !== null && node?.hasPointerCapture?.(id)) node.releasePointerCapture(id);
    };
  }, [disabled, optionKeys, rail, value, feedback]);

  function cancel() {
    clearPreview();
    const id = pointer.current;
    pointer.current = null;
    if (id !== null && rail.current?.hasPointerCapture?.(id)) rail.current.releasePointerCapture(id);
    setPreview(null);
  }

  function choose(next: number) {
    cancel();
    if (!disabled && options[next]) {
      // Alternate names so a second release can restart an unfinished sweep.
      const node = surface.current;
      if (node && fluidVisuals) node.dataset.sweep = node.dataset.sweep === 'a' ? 'b' : 'a';
      feedback?.settle();
      onSelect(options[next].value);
    }
  }

  function stopAt(event: PointerEvent<HTMLDivElement>) {
    const { left, width, rtl } = geometry.current;
    const x = rtl ? left + width - event.clientX : event.clientX - left;
    // Stops sit in the centers of equal-width label cells.
    return Math.max(0, Math.min(last, x / Math.max(1, width) * options.length - 0.5));
  }

  function drag(event: PointerEvent<HTMLDivElement>) {
    position.current = stopAt(event);
    feedback?.preview(owner.current, reasoningEffortPaint(options, position.current), true);
    if (frame.current) return;
    frame.current = requestAnimationFrame(() => {
      frame.current = 0;
      const x = position.current;
      const fraction = last > 0 ? x / last : 0;
      surface.current?.setAttribute('data-dragging', '');
      surface.current?.style.setProperty('--effort-position-ratio', `${fraction}`);

      setPreview(options[Math.round(x)].value);
    });
  }

  function keyDown(event: KeyboardEvent<HTMLDivElement>) {
    if (event.key === 'Escape') {
      cancel();
      return; // The owning popover/expanded row handles dismissal and focus.
    }
    if (disabled || event.altKey || event.ctrlKey || event.metaKey || pointer.current !== null) return;
    const rtl = getComputedStyle(event.currentTarget).direction === 'rtl';
    let next: number;
    switch (event.key) {
      case 'Home': next = 0; break;
      case 'End': next = last; break;
      case 'ArrowLeft': next = index + (rtl ? 1 : -1); break;
      case 'ArrowRight': next = index + (rtl ? -1 : 1); break;
      case 'ArrowUp': next = index + 1; break;
      case 'ArrowDown': next = index - 1; break;
      case 'Enter': case ' ':
        event.preventDefault();
        event.stopPropagation();
        if (!event.repeat) choose(index);
        return;
      default: return;
    }
    event.preventDefault();
    event.stopPropagation();
    next = Math.max(0, Math.min(last, next));
    if (confirmHint) {
      setPreview(options[next].value);
      feedback?.preview(owner.current, reasoningEffortPaint(options, next));
    }
    else if (index !== next) choose(next);
  }

  if (!options.length) return null;
  return (
    <div
      ref={surface}
      className="openbitfun-effort-slider"
      data-testid={crystal ? 'prism-effort-slider' : 'reasoning-effort-slider'}
      data-crystal={crystal ? String(options[index]?.value === 'auto') : undefined}
      data-effort-fluid={fluidVisuals ? 'true' : 'false'}
      data-disabled={disabled || undefined}
      data-effort-band={paint.band}
      data-heat={heatLevel}
      style={{
        '--effort-count': options.length,
        '--effort-fill-ratio': `${paint.position}`,
        '--effort-flux-start': fluxPalette.startCss,
        '--effort-flux-end': fluxPalette.endCss,
      } as CSSProperties}
    >
      <span
        className="openbitfun-effort-slider__lead"
        title={sourceLabel ? `${title} · ${sourceLabel}` : title}
        data-openbitfun-component="reasoning-preset-selector"
        data-openbitfun-part="header"
      >
        <svg
          className="openbitfun-effort-slider__lead-ico"
          viewBox="0 0 24 24"
          fill="none"
          stroke="currentColor"
          strokeWidth="1.75"
          strokeLinecap="round"
          strokeLinejoin="round"
          aria-hidden="true"
        >
          <path d="M12 5a3 3 0 1 0-5.997.125 4 4 0 0 0-2.526 5.77 4 4 0 0 0 .556 6.588A4 4 0 1 0 12 18Z" />
          <path d="M12 5a3 3 0 1 1 5.997.125 4 4 0 0 1 2.526 5.77 4 4 0 0 1-.556 6.588A4 4 0 1 1 12 18Z" />
          <path d="M15 13a4.5 4.5 0 0 1-3-4 4.5 4.5 0 0 1-3 4" />
          <path d="M12 18v-5" />
        </svg>
        <span id={titleId} className="openbitfun-effort-slider__sr-only">{title}</span>
      </span>

      <div
        className="openbitfun-effort-slider__rail"
        ref={rail}
        role="slider"
        tabIndex={disabled ? -1 : 0}
        aria-labelledby={titleId}
        aria-describedby={confirmHint ? hintId : undefined}
        aria-orientation="horizontal"
        aria-valuemin={0}
        aria-valuemax={last}
        aria-valuenow={safeIndex}
        aria-valuetext={label}
        aria-disabled={disabled || undefined}
        onKeyDown={keyDown}
        onBlur={cancel}
        onPointerDown={event => {
          if (disabled || pointer.current !== null || event.button !== 0 || event.isPrimary === false) return;
          event.preventDefault();
          event.currentTarget.focus({ preventScroll: true });
          const { left, width } = event.currentTarget.getBoundingClientRect();
          geometry.current = { left, width, rtl: getComputedStyle(event.currentTarget).direction === 'rtl' };
          event.currentTarget.setPointerCapture(event.pointerId);
          pointer.current = event.pointerId;
          drag(event);
        }}
        onPointerMove={event => {
          if (!disabled && pointer.current === event.pointerId) drag(event);
        }}
        onPointerUp={event => {
          if (pointer.current === event.pointerId) choose(Math.round(stopAt(event)));
        }}
        onPointerCancel={event => { if (pointer.current === event.pointerId) cancel(); }}
        onLostPointerCapture={event => { if (pointer.current === event.pointerId) cancel(); }}
      >
        <div className="openbitfun-effort-slider__track" aria-hidden="true">
          {index >= 0 && <span className="openbitfun-effort-slider__glow" />}
          {index >= 0 && (
            <span className="openbitfun-effort-slider__fill">
              <EffortFluxCanvas heatStep={heatLevel} active={fluxActive} />
            </span>
          )}
          <span className="openbitfun-effort-slider__ticks">
            {options.map((option, i) => {
              const frac = last > 0 ? i / last : 0;
              const isMid = options.length > 2 && Math.abs(frac - 0.5) < 0.13;
              return (
                <span
                  key={option.value}
                  className={`openbitfun-effort-slider__tick${isMid ? ' is-mid' : ''}`}
                  data-filled={i <= index}
                  data-current={i === index || undefined}
                  style={{ '--tick-ratio': frac } as CSSProperties}
                />
              );
            })}
          </span>
          <span className="openbitfun-effort-slider__chip">
            <EffortRingGlyph
              level={chipGlyphLevel}
              size={12}
              onDark
              animate={!disabled}
            />
            <span key={label} className="openbitfun-effort-slider__chip-name openbitfun-effort-slider__value">
              {label}
            </span>
            {sourceLabel && (
              <span className="openbitfun-effort-slider__chip-note">{sourceLabel}</span>
            )}
          </span>
        </div>
      </div>

      {/* Accessible discrete step buttons kept for keyboard/assistive tech & contract compatibility */}
      <div
        className="openbitfun-effort-slider__labels openbitfun-effort-slider__sr-only"
        data-openbitfun-component="reasoning-preset-selector"
        data-openbitfun-part="options"
      >
        {options.map((option, i) => {
          const props = {
            type: 'button' as const,
            tabIndex: -1,
            disabled,
            'aria-pressed': i === index,
            'data-overflow-trigger': true,
            'data-openbitfun-state': i === index ? 'selected' : undefined,
            'data-openbitfun-value': option.value,
            'data-testid': crystal ? 'prism-effort-stop' : undefined,
            onClick: () => {
              rail.current?.focus({ preventScroll: true });
              choose(i);
            },
            children: <OverflowText>{option.label}</OverflowText>,
          };
          return option.value === 'auto'
            ? <button key={option.value} {...props} data-openbitfun-component="reasoning-preset-selector" data-openbitfun-part="auto" />
            : <button key={option.value} {...props} data-openbitfun-component="reasoning-preset-selector" data-openbitfun-part="option" data-preset-id={option.value.slice('preset:'.length)} />;
        })}
      </div>
      {confirmHint && <span className="openbitfun-effort-slider__hint" id={hintId}>{confirmHint}</span>}
    </div>
  );
}
