/** Default context window assigned to newly added models (capped by detected max for smaller models). */
export const DEFAULT_MODEL_CONTEXT_WINDOW_TOKENS = 200_000;

/** Minimum allowed context window for chat models. */
export const MIN_MODEL_CONTEXT_WINDOW_TOKENS = 32_000;

/** Floor upper bound for manual context window entry when model max is unknown or smaller. */
export const MAX_MODEL_CONTEXT_WINDOW_INPUT_TOKENS = 10_000_000;

/** Context sizes above this threshold warrant a chat-toolbar long-context warning. */
export const LONG_CONTEXT_WARNING_THRESHOLD_TOKENS = 400_000;

/** Metadata key storing the provider/catalog detected maximum context window. */
export const DETECTED_MAX_CONTEXT_METADATA_KEY = 'detected_max_context_window';

/** Normalize a raw context token value into a positive integer, or undefined if absent/invalid. */
export function normalizePositiveContextTokens(value: unknown): number | undefined {
  if (typeof value !== 'number' || !Number.isFinite(value) || value <= 0) {
    return undefined;
  }
  const truncated = Math.trunc(value);
  return truncated > 0 ? truncated : undefined;
}

/**
 * Resolve the initial/default context window for a model.
 * - Models supporting >= 200K (e.g. 1M / 1.05M) default to 200K so users opt into
 *   higher cost/latency intentionally.
 * - Smaller models (e.g. 32K / 64K / 128K) are capped at their detected maximum.
 * - Unknown models default to 200K.
 */
export function resolveDefaultModelContextWindow(detectedMaxContext?: number): number {
  const normalized = normalizePositiveContextTokens(detectedMaxContext);
  if (!normalized) {
    return DEFAULT_MODEL_CONTEXT_WINDOW_TOKENS;
  }
  return Math.min(DEFAULT_MODEL_CONTEXT_WINDOW_TOKENS, normalized);
}

/** Read a previously persisted detected maximum context window from model metadata. */
export function readDetectedMaxContextFromMetadata(
  metadata?: Record<string, unknown> | null,
): number | undefined {
  if (!metadata || typeof metadata !== 'object') {
    return undefined;
  }
  return (
    normalizePositiveContextTokens(metadata[DETECTED_MAX_CONTEXT_METADATA_KEY])
    ?? normalizePositiveContextTokens(metadata.max_context_window)
  );
}

/** Format a token count concisely for quick-preset labels (e.g. 200K, 1M, 1.05M). */
export function formatCompactContextTokens(tokens: number): string {
  if (tokens >= 1_000_000) {
    const millions = tokens / 1_000_000;
    if (Math.abs(tokens - 1_048_576) <= 1024 || Math.abs(millions - Math.round(millions)) < 0.005) {
      return `${Math.round(millions)}M`;
    }
    return `${Number(millions.toFixed(2))}M`;
  }
  if (tokens >= 1_000) {
    return `${Math.round(tokens / 1_000)}K`;
  }
  return String(tokens);
}

/**
 * Build ascending quick-adjust context presets for the model editor.
 * Always includes the model's baseline default (200K or smaller detected max),
 * plus upward steps up to the detected max (or standard 400K / 1M steps when max is unknown).
 */
export function buildContextWindowQuickPresets(detectedMaxContext?: number): number[] {
  const normalizedMax = normalizePositiveContextTokens(detectedMaxContext);
  const baseline = resolveDefaultModelContextWindow(normalizedMax);
  const presets: number[] = [baseline];

  if (normalizedMax !== undefined) {
    if (normalizedMax > baseline) {
      if (normalizedMax >= 600_000) {
        presets.push(400_000);
      }
      presets.push(normalizedMax);
    }
  } else {
    presets.push(400_000, 1_000_000);
  }

  return Array.from(new Set(presets)).sort((left, right) => left - right);
}
