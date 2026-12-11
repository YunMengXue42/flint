import type {
  AIModelConfig,
  ReasoningCatalogProjection,
  ReasoningPresetDescriptor,
} from '@/infrastructure/config/types';

type Translate = (key: string, options?: Record<string, unknown>) => string;
const effortLevels = ['minimal', 'low', 'medium', 'high', 'xhigh', 'max'] as const;
export const CANONICAL_REASONING_EFFORT_ORDER = ['none', ...effortLevels] as const;
type ReasoningPresetSemanticKey = typeof effortLevels[number] | 'off' | 'on' | 'auto' | 'adaptive';

export function normalizeSupportedReasoningEfforts(
  efforts: readonly string[] | undefined,
): string[] | undefined {
  if (efforts === undefined) return undefined;
  const seen = new Set<string>();
  for (const raw of efforts) {
    const normalized = raw.trim().toLowerCase();
    const canonical = normalized === 'off' ? 'none' : normalized;
    if ((CANONICAL_REASONING_EFFORT_ORDER as readonly string[]).includes(canonical)) {
      seen.add(canonical);
    }
  }
  return CANONICAL_REASONING_EFFORT_ORDER.filter(level => seen.has(level));
}

export function buildReasoningPresetsFromEfforts(
  efforts: readonly string[],
): ReasoningPresetDescriptor[] {
  const normalized = normalizeSupportedReasoningEfforts(efforts) ?? [];
  return normalized.map((level, index) => ({
    id: level === 'none' ? 'off' : level,
    label: level === 'none' ? 'Off' : level,
    order: index,
    source: 'model_config' as const,
    effective_effort: level,
    actions: level === 'none'
      ? [{ type: 'toggle' as const, enabled: false }]
      : [{ type: 'effort' as const, value: level }],
  }));
}

export function resolveModelReasoningProjection(
  modelConfig: Pick<AIModelConfig, 'supported_reasoning_efforts'> | undefined,
  catalogProjection: ReasoningCatalogProjection | null | undefined,
  catalogSupportedEfforts?: readonly string[],
): ReasoningCatalogProjection | null {
  const efforts = modelConfig?.supported_reasoning_efforts ?? catalogSupportedEfforts;
  if (efforts?.length === 0) return { status: 'unsupported', presets: [] };
  // The executing host has already applied exclusions, authored overrides and
  // protocol limits. Rebuilding this list can resurrect a disabled preset or
  // replace a budget/patch ID with an effort the host will reject.
  if (catalogProjection) return catalogProjection;
  // Older hosts may publish only the probed list.
  if (!efforts) return null;
  const presets = buildReasoningPresetsFromEfforts(efforts);
  return { status: presets.length ? 'known' : 'unsupported', presets };
}

function semanticKey(value: string): ReasoningPresetSemanticKey | undefined {
  const normalized = value.trim().toLowerCase().replace(/[\s-]+/g, '_');
  if (normalized === 'none' || normalized === 'disabled' || normalized === 'off') return 'off';
  if (normalized === 'default' || normalized === 'auto' || normalized === 'adaptive') return normalized === 'adaptive' ? 'adaptive' : 'auto';
  if (normalized === 'min' || normalized === 'minimal') return 'minimal';
  if (normalized === 'low') return 'low';
  if (normalized === 'med' || normalized === 'medium') return 'medium';
  if (normalized === 'high') return 'high';
  if (normalized === 'xhigh' || normalized === 'extra_high' || normalized === 'very_high') return 'xhigh';
  if (normalized === 'max' || normalized === 'maximum') return 'max';
  if (normalized === 'on') return 'on';
  return undefined;
}

export function presetLabel(preset: ReasoningPresetDescriptor, t: Translate): string {
  if (preset.source === 'model_config') return preset.label || preset.id;
  return t(`reasoningEffort.${preset.id}`, { defaultValue: preset.label || preset.id });
}

export function presetDisplayLabel(preset: ReasoningPresetDescriptor, t: Translate): string {
  const fallback = presetLabel(preset, t);
  if (isAutomaticReasoningPreset(preset)) return t('reasoningSelector.auto');
  if (preset.source === 'model_config') {
    const labelKey = semanticKey(preset.label || preset.id);
    if (!labelKey) return fallback;
    if (labelKey === 'auto' || labelKey === 'adaptive') return t('reasoningSelector.auto');
    return t(`reasoningSelector.levels.${labelKey}`, { defaultValue: fallback });
  }
  const meaning = presetSemanticKey(preset) ?? semanticKey(preset.label || preset.id);
  if (meaning === 'auto' || meaning === 'adaptive') return t('reasoningSelector.auto');
  return meaning ? t(`reasoningSelector.levels.${meaning}`, { defaultValue: fallback }) : fallback;
}

function presetActions(preset: ReasoningPresetDescriptor) {
  return Array.isArray(preset.actions) ? preset.actions : [];
}

export function presetSemanticKey(preset: ReasoningPresetDescriptor): ReasoningPresetSemanticKey | undefined {
  if (preset.effective_effort) return semanticKey(preset.effective_effort);
  const actions = presetActions(preset);
  // Actions own meaning. Authored names never turn a budget or patch into an effort level.
  if (actions.some(action => action.type === 'request_patch')) return undefined;
  const toggle = actions.find(action => action.type === 'toggle');
  if (toggle?.type === 'toggle' && !toggle.enabled) return 'off';
  const effort = actions.find(action => action.type === 'effort');
  if (effort?.type === 'effort') return semanticKey(effort.value);
  if (actions.some(action => action.type === 'budget_tokens')) return undefined;
  if (toggle?.type === 'toggle') return 'on';
  return preset.source === 'model_config' ? undefined : semanticKey(preset.id);
}

export function reasoningPresetKind(preset: ReasoningPresetDescriptor): 'level' | 'budget' | 'special' | 'custom' {
  const meaning = presetSemanticKey(preset);
  if (meaning === 'off' || meaning === 'on' || meaning === 'auto' || meaning === 'adaptive') return 'special';
  const actions = presetActions(preset);
  if (actions.some(action => action.type === 'request_patch')) return 'custom';
  if (actions.some(action => action.type === 'effort')) return 'level';
  if (actions.some(action => action.type === 'budget_tokens')) return 'budget';
  return meaning ? 'level' : 'custom';
}

function equivalenceKey(preset: ReasoningPresetDescriptor): string {
  // Only the executing adapter may declare provider aliases equivalent.
  // Authored presets may combine effort with other actions and keep their names.
  if (preset.source !== 'model_config' && presetSemanticKey(preset) === 'off') return 'special:off';
  return preset.source !== 'model_config' && preset.effective_effort
    ? `effort:${preset.effective_effort}` : `preset:${preset.id}`;
}

export function isAutomaticReasoningPreset(preset: ReasoningPresetDescriptor): boolean {
  const meaning = presetSemanticKey(preset);
  return (meaning === 'on' || meaning === 'auto' || meaning === 'adaptive')
    && (preset.source !== 'model_config' || ['on', 'auto', 'adaptive'].includes(preset.id));
}

/** One Auto choice; the execution channel owns its concrete request. */
export function reasoningAutomaticValue(
  presets: ReasoningPresetDescriptor[],
  allowDefaultReset: boolean,
): string | null | undefined {
  const automatic = presets.filter(isAutomaticReasoningPreset);
  const explicit = automatic.find(preset => presetSemanticKey(preset) !== 'on');
  if (explicit) return explicit.id;
  // Toggle-only models need an explicit enable action to leave Off.
  const hasIntensity = presets.some(preset => ['level', 'budget'].includes(reasoningPresetKind(preset)));
  if ((!hasIntensity || !allowDefaultReset) && automatic.length > 0) return automatic[0].id;
  return allowDefaultReset ? null : undefined;
}

export function reasoningPresetChoices(presets: ReasoningPresetDescriptor[]): ReasoningPresetDescriptor[] {
  const choices = new Map<string, ReasoningPresetDescriptor>();
  for (const preset of [...presets].sort((left, right) => (left.order ?? 0) - (right.order ?? 0))) {
    const key = equivalenceKey(preset);
    const existing = choices.get(key);
    const canonical = presetActions(preset).some(action => action.type === 'effort' && action.value === preset.effective_effort);
    if (!existing || canonical) choices.set(key, preset);
  }
  return [...choices.values()];
}

export function resolveReasoningPresetChoice(
  preset: ReasoningPresetDescriptor | undefined,
  presets: ReasoningPresetDescriptor[],
): ReasoningPresetDescriptor | undefined {
  return preset && (reasoningPresetChoices(presets).find(candidate => equivalenceKey(candidate) === equivalenceKey(preset)) ?? preset);
}

const effortBands = ['auto', 'low', 'medium', 'high', 'xhigh', 'max'] as const;
export interface EffortStop {
  value: string;
  meaning?: ReasoningPresetSemanticKey;
}
export interface EffortPaint {
  position: number;
  band: typeof effortBands[number];
}

export type EffortGlyphLevelKey =
  | 'auto'
  | 'off'
  | 'minimal'
  | 'low'
  | 'medium'
  | 'high'
  | 'xhigh'
  | 'max';

export type EffortHeatLevel = 0 | 1 | 2 | 3 | 4 | 5;

const glyphRamp: readonly EffortGlyphLevelKey[] = [
  'off', 'minimal', 'low', 'medium', 'high', 'xhigh', 'max',
];

/** Maps an effort stop to Tern's circular ring glyph rung (`auto`, `off`, `minimal`..`max`). */
export function reasoningEffortGlyphLevel(
  options: readonly EffortStop[], stop: number,
): EffortGlyphLevelKey {
  const last = options.length - 1;
  const bounded = Math.max(0, Math.min(stop, last));
  const position = last > 0 ? bounded / last : 0;
  const option = options[Math.round(bounded)];
  switch (option?.meaning) {
    case 'auto': case 'adaptive': case 'on': return 'auto';
    case 'off': return 'off';
    case 'minimal': return 'minimal';
    case 'low': return 'low';
    case 'medium': return 'medium';
    case 'high': return 'high';
    case 'xhigh': return 'xhigh';
    case 'max': return 'max';
    default:
      return option?.value === 'auto'
        ? 'auto'
        : glyphRamp[Math.round(position * (glyphRamp.length - 1))];
  }
}

/** Maps an effort stop to Tern's 0..5 flux heat ladder by its position on the
 * ladder: off/auto stays still slate (0), active stops heat up through sky (1),
 * blue (2), violet (3), magenta (4), and fire with sparks (5) on the top step. */
export function reasoningEffortHeatLevel(
  options: readonly EffortStop[], stop: number,
): EffortHeatLevel {
  const last = options.length - 1;
  const bounded = Math.max(0, Math.min(stop, last));
  const idx = Math.round(bounded);
  const option = options[idx];
  const isZero = (item: EffortStop | undefined) =>
    item?.meaning === 'auto'
    || item?.meaning === 'adaptive'
    || item?.meaning === 'on'
    || item?.meaning === 'off'
    || item?.value === 'auto';
  if (isZero(option)) return 0;

  const activeIndices: number[] = [];
  for (let i = 0; i < options.length; i += 1) {
    if (!isZero(options[i])) activeIndices.push(i);
  }
  const activeRank = activeIndices.indexOf(idx);
  const activeCount = activeIndices.length;
  if (activeRank < 0 || activeCount <= 0) return 0;
  if (activeCount === 1) return 3;
  // Top active step always ignites to heat 5 (fire + sparks), matching Tern's pk-level ladder.
  if (activeRank === activeCount - 1) return 5;
  if (activeCount === 4) {
    return ([1, 2, 3, 5] as const)[activeRank];
  }
  const scaled = 1 + (activeRank / (activeCount - 1)) * 4;
  return Math.max(1, Math.min(4, Math.round(scaled))) as EffortHeatLevel;
}

/** Named levels keep their material even in sparse catalogs (e.g. High without
 * Max). For opaque provider presets, use their ordered place on this rail. */
export function reasoningEffortPaint(
  options: readonly EffortStop[], stop: number,
): EffortPaint {
  const last = options.length - 1;
  const bounded = Math.max(0, Math.min(stop, last));
  const position = last > 0 ? bounded / last : 0;
  const option = options[Math.round(bounded)];
  const meaning = option?.meaning;
  switch (meaning) {
    case 'off': case 'on': case 'adaptive': case 'auto': return { position, band: 'auto' };
    case 'minimal': case 'low': return { position, band: 'low' };
    case 'medium': case 'high': case 'xhigh': case 'max': return { position, band: meaning };
    default: return { position, band: effortBands[Math.round(position * (effortBands.length - 1))] };
  }
}

/** Presentation keys are never sent to the provider. In particular, Auto may
 * mean a null reset, an explicit enable/adaptive ID, or no choice at all. */
export function reasoningSliderChoices(presets: ReasoningPresetDescriptor[], allowDefaultReset: boolean, t: Translate) {
  const ordered = reasoningPresetChoices(presets);
  if (!ordered.length) return [];
  const automatic = reasoningAutomaticValue(ordered, allowDefaultReset);
  return [
    ...(automatic === undefined ? [] : [{ value: 'auto', meaning: 'auto' as const, presetId: automatic, label: t('reasoningSelector.auto') }]),
    ...ordered.filter(preset => !isAutomaticReasoningPreset(preset)).map(preset => ({
      value: `preset:${preset.id}`, meaning: presetSemanticKey(preset), presetId: preset.id, label: presetDisplayLabel(preset, t),
    })),
  ];
}

export function reasoningSliderValue(selected: ReasoningPresetDescriptor | undefined) {
  return selected && !isAutomaticReasoningPreset(selected) ? `preset:${selected.id}` : 'auto';
}

export function reasoningSelectionLabel(
  selected: ReasoningPresetDescriptor | undefined,
  t: Translate,
): string {
  return selected ? presetDisplayLabel(selected, t) : t('reasoningSelector.auto');
}
