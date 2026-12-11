import { useId } from 'react';
import './EffortRingGlyph.scss';

export type EffortGlyphLevel =
  | 'auto'
  | 'off'
  | 'minimal'
  | 'low'
  | 'medium'
  | 'high'
  | 'xhigh'
  | 'max';

const RADIUS = 5.25;
const CIRCUMFERENCE = 2 * Math.PI * RADIUS;

const RUNG_BY_LEVEL: Record<EffortGlyphLevel, number> = {
  auto: 0,
  off: 0,
  minimal: 1,
  low: 2,
  medium: 3,
  high: 4,
  xhigh: 5,
  max: 6,
};

const CROWN_PATH =
  'M2.8 7.27C1.4 5.4 2 3 3.3 1.3C4.1 .3 4.4-.9 4.1-2.4C6.2-1.2 7.3.4 7.3 1.8C8.2 1.1 8.8.1 8.9-1C10.8.3 11.7 1.9 11.6 3.2C12.2 2.9 12.7 2.4 13.1 1.8C14.2 3.4 14.3 5.4 13.2 7.27A5.25 5.25 0 0 0 2.8 7.27Z';

const EMBER_PATH =
  'M8 11.2C6.6 11.2 5.9 10.1 6.2 8.9C6.4 9.4 6.8 9.6 7.2 9.6C7 8.3 7.6 7.1 8.9 6.5C8.7 7.7 10.1 8.4 9.9 9.8C9.8 10.6 9 11.2 8 11.2Z';

export interface EffortRingGlyphProps {
  level: EffortGlyphLevel;
  size?: number;
  onDark?: boolean;
  animate?: boolean;
  className?: string;
}

/**
 * Tern-inspired circular thinking-effort ring glyph (MIT, Stencil Labs).
 * Fills clockwise 1/6 per rung and catches fire at `max`.
 */
export function EffortRingGlyph({
  level,
  size = 14,
  onDark = false,
  animate = false,
  className,
}: EffortRingGlyphProps) {
  const gradId = useId();
  const rung = RUNG_BY_LEVEL[level] ?? 0;
  const arcLen = rung > 0 ? (CIRCUMFERENCE * rung) / 6 : 0;
  const isUnknown = level === 'auto';

  return (
    <span
      aria-hidden="true"
      className={[
        'flint-effort-ring',
        isUnknown ? 'is-unknown' : '',
        onDark ? 'is-on-dark' : '',
        animate ? 'is-animated' : '',
        className ?? '',
      ].filter(Boolean).join(' ')}
      data-level={level}
      style={{ width: size, height: size }}
    >
      <svg className="flint-effort-ring__svg" viewBox="0 0 16 16" aria-hidden="true">
        <defs>
          <linearGradient id={gradId} gradientUnits="userSpaceOnUse" x1="8" y1="14" x2="8" y2="-2">
            <stop offset="0%" className="lo" />
            <stop offset="100%" className="hi" />
          </linearGradient>
        </defs>
        <circle className="track" cx="8" cy="8" r={RADIUS} />
        <circle
          className="arc"
          cx="8"
          cy="8"
          r={RADIUS}
          transform="rotate(-90 8 8)"
          style={{
            strokeDasharray: arcLen > 0 ? `${arcLen.toFixed(2)} ${CIRCUMFERENCE.toFixed(2)}` : `0 ${CIRCUMFERENCE.toFixed(2)}`,
            opacity: arcLen > 0 && level !== 'max' ? 1 : 0,
          }}
        />
        {/* Re-center and fit the rising flame crown cleanly inside 0..16 so it never
            clips or rides high against pill borders or adjacent label text. */}
        <g className="fire-group" transform="translate(8 9.25) scale(0.84) translate(-8 -8)">
          <path className="crown" d={CROWN_PATH} fill={`url(#${gradId})`} />
          <circle className="blaze" cx="8" cy="8" r={RADIUS} stroke={`url(#${gradId})`} />
          <path className="ember" d={EMBER_PATH} />
        </g>
      </svg>
    </span>
  );
}
