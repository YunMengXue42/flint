import { describe, expect, it } from 'vitest';
import {
  buildContextWindowQuickPresets,
  DEFAULT_MODEL_CONTEXT_WINDOW_TOKENS,
  DETECTED_MAX_CONTEXT_METADATA_KEY,
  formatCompactContextTokens,
  readDetectedMaxContextFromMetadata,
  resolveDefaultModelContextWindow,
} from './modelContext';

describe('modelContext constants and helpers', () => {
  it('defaults large and unknown models to 200K while capping smaller models at their detected max', () => {
    expect(DEFAULT_MODEL_CONTEXT_WINDOW_TOKENS).toBe(200_000);
    expect(resolveDefaultModelContextWindow(1_050_000)).toBe(200_000);
    expect(resolveDefaultModelContextWindow(1_000_000)).toBe(200_000);
    expect(resolveDefaultModelContextWindow(262_144)).toBe(200_000);
    expect(resolveDefaultModelContextWindow(200_000)).toBe(200_000);
    expect(resolveDefaultModelContextWindow(128_000)).toBe(128_000);
    expect(resolveDefaultModelContextWindow(64_000)).toBe(64_000);
    expect(resolveDefaultModelContextWindow(32_000)).toBe(32_000);
    expect(resolveDefaultModelContextWindow(undefined)).toBe(200_000);
    expect(resolveDefaultModelContextWindow(0)).toBe(200_000);
    expect(resolveDefaultModelContextWindow(Number.NaN)).toBe(200_000);
  });

  it('reads detected max context from persisted metadata safely', () => {
    expect(
      readDetectedMaxContextFromMetadata({
        [DETECTED_MAX_CONTEXT_METADATA_KEY]: 1_050_000,
      }),
    ).toBe(1_050_000);
    expect(
      readDetectedMaxContextFromMetadata({
        max_context_window: 262_144,
      }),
    ).toBe(262_144);
    expect(readDetectedMaxContextFromMetadata({ [DETECTED_MAX_CONTEXT_METADATA_KEY]: 0 })).toBeUndefined();
    expect(readDetectedMaxContextFromMetadata(undefined)).toBeUndefined();
  });

  it('formats compact token labels for quick presets', () => {
    expect(formatCompactContextTokens(128_000)).toBe('128K');
    expect(formatCompactContextTokens(200_000)).toBe('200K');
    expect(formatCompactContextTokens(400_000)).toBe('400K');
    expect(formatCompactContextTokens(1_000_000)).toBe('1M');
    expect(formatCompactContextTokens(1_048_576)).toBe('1M');
    expect(formatCompactContextTokens(1_050_000)).toBe('1.05M');
  });

  it('builds ascending quick presets tailored to the detected max context', () => {
    expect(buildContextWindowQuickPresets(1_050_000)).toEqual([200_000, 400_000, 1_050_000]);
    expect(buildContextWindowQuickPresets(262_144)).toEqual([200_000, 262_144]);
    expect(buildContextWindowQuickPresets(128_000)).toEqual([128_000]);
    expect(buildContextWindowQuickPresets(undefined)).toEqual([200_000, 400_000, 1_000_000]);
  });
});
