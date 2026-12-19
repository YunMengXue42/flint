import type {
  SubscriptionAccount,
  SubscriptionLoginMethod,
} from '@/infrastructure/api/service-api/AIApi';
import { stableJson } from '@/infrastructure/config/components/modelConnectionTestPlan';
import {
  getModelEditorRequestSettings,
  type ModelEditorRequestSettings,
} from '@/infrastructure/config/components/modelEditorRequestSettings';
import { isOpenCodeApiKeyConfig } from '@/infrastructure/config/components/openCodeApiKeyRouting';
import {
  normalizeChannelRouting,
  subscriptionProviderOf,
} from '@/infrastructure/config/components/modelRouting';
import { getModelUserTags } from '@/infrastructure/config/services/modelTags';
import {
  getProviderDisplayName,
  type ProviderModelGroup,
} from '@/infrastructure/config/services/modelConfigs';
import type {
  AIModelConfig as AIModelConfigType,
  ModelCategory,
  ModelChannelRouting,
  ReasoningCatalogBinding,
  ReasoningCatalogProjection,
  ReasoningConfig,
  SubscriptionProvider,
} from '@/infrastructure/config/types';
import { canonicalReasoningConfig } from '@/infrastructure/config/utils/reasoningPresets';
import {
  DEFAULT_MODEL_CONTEXT_WINDOW_TOKENS,
  normalizePositiveContextTokens,
  readDetectedMaxContextFromMetadata,
} from '@/shared/constants/modelContext';

export const NEW_MODEL_CONTEXT_WINDOW_TOKENS = DEFAULT_MODEL_CONTEXT_WINDOW_TOKENS;

/** Rows the preset picker shows before the user searches or expands the list. */
export const COLLAPSED_PROVIDER_COUNT = 6;

export const SUBSCRIPTION_LOGIN_TIMEOUT_MS = 5 * 60 * 1000;

export interface RemoteModelOption {
  id: string;
  display_name?: string;
  routing?: { format: string; base_url: string; request_url: string };
  context_window?: number;
  is_embedding?: boolean;
}

export interface SelectedModelDraft {
  key: string;
  configId?: string;
  modelName: string;
  manualRequestFormat?: string;
  category: ModelCategory;
  contextWindow: number;
  /** Provider/catalog detected maximum context window (informational; does not force default above 200K). */
  detectedMaxContext?: number;
  contextWindowEdited?: boolean;
  maxTokens?: number;
  /** Undefined preserves the latest saved tags until the user edits this model. */
  userTags?: string[];
  reasoning: ReasoningConfig;
  requestSettings: ModelEditorRequestSettings;
  /** Backup channels for this model; kept from the saved config until edited. */
  channelRouting?: ModelChannelRouting;
  reasoningProjectionCatalog?: ReasoningCatalogBinding;
  reasoningProjectionSnapshot?: {
    catalog: ReasoningCatalogBinding;
    projection?: ReasoningCatalogProjection | null;
  };
}

export type ProviderGroup = ProviderModelGroup<AIModelConfigType>;

export interface SubscriptionLoginPanelState {
  provider: SubscriptionProvider;
  method?: SubscriptionLoginMethod;
  authorizationUrl: string;
  userCode?: string | null;
  deadlineMs?: number;
  status: 'starting' | 'pending' | 'cancelling' | 'failed';
  error?: string;
}

export interface SubscriptionLogoutRequest {
  account: SubscriptionAccount;
  accountId: string;
  affectedModels: AIModelConfigType[];
}

export interface ModelDeleteRequest {
  kind: 'model';
  config: AIModelConfigType;
  modelIds: string[];
  referenceCount: number;
}

export interface ProviderDeleteRequest {
  kind: 'provider';
  groupKey: string;
  providerName: string;
  modelIds: string[];
  modelCount: number;
  referenceCount: number;
  discardsRetainedDraft: boolean;
}

export type DeleteRequest = ModelDeleteRequest | ProviderDeleteRequest;

export interface PendingEditorOpen {
  open: () => void;
}

export interface ActiveConnectionTest {
  token: symbol;
  signature: string;
}

export function subscriptionLoginCancelledError(): Error {
  const error = new Error('Login cancelled');
  error.name = 'SubscriptionLoginCancelled';
  return error;
}

export function createModelDraft(
  modelName: string,
  baseConfig?: Partial<AIModelConfigType>,
  overrides?: Partial<SelectedModelDraft>,
): SelectedModelDraft {
  const trimmedModelName = modelName.trim();
  const reasoning = overrides?.reasoning ?? canonicalReasoningConfig(baseConfig as AIModelConfigType);

  return {
    key:
      overrides?.key ??
      overrides?.configId ??
      baseConfig?.id ??
      `model-draft:${Date.now()}:${Math.random().toString(36).slice(2, 9)}`,
    configId: overrides?.configId ?? baseConfig?.id,
    modelName: trimmedModelName,
    manualRequestFormat: overrides?.manualRequestFormat ?? baseConfig?.provider,
    category: overrides?.category ?? baseConfig?.category ?? 'general_chat',
    contextWindow:
      overrides?.contextWindow ?? baseConfig?.context_window ?? NEW_MODEL_CONTEXT_WINDOW_TOKENS,
    detectedMaxContext:
      normalizePositiveContextTokens(overrides?.detectedMaxContext)
      ?? readDetectedMaxContextFromMetadata(baseConfig?.metadata),
    maxTokens: overrides?.maxTokens ?? baseConfig?.max_tokens,
    reasoning,
    requestSettings: overrides?.requestSettings ?? getModelEditorRequestSettings(baseConfig),
    channelRouting: overrides?.channelRouting ?? baseConfig?.channel_routing,
    reasoningProjectionCatalog: overrides?.reasoningProjectionCatalog ?? reasoning.catalog,
  };
}

export function reasoningCatalogBindingsEqual(
  left?: ReasoningCatalogBinding,
  right?: ReasoningCatalogBinding,
): boolean {
  return JSON.stringify(left ?? { source: 'auto' }) === JSON.stringify(right ?? { source: 'auto' });
}

export function uniqModelNames(modelNames: string[]): string[] {
  return Array.from(new Set(modelNames.map((name) => name.trim()).filter(Boolean)));
}

export function modelNameLookupKey(name: string): string {
  return name.trim().toLowerCase();
}

/**
 * Trim, optionally collapse to single selection, then dedupe so one provider
 * instance cannot list the same logical model twice.
 */
export function normalizeProviderModelNameList(
  modelNames: string[],
  singleSelection: boolean,
): string[] {
  let list = uniqModelNames(modelNames);
  if (singleSelection) {
    list = list.slice(0, 1);
  }
  const seen = new Set<string>();
  const out: string[] = [];
  for (const raw of list) {
    const resolved = raw.trim();
    if (!resolved) continue;
    const key = modelNameLookupKey(resolved);
    if (seen.has(key)) continue;
    seen.add(key);
    out.push(resolved);
  }
  return out;
}

export function parseOptionalPositiveIntegerInput(value: string): number | null | undefined {
  const trimmed = value.trim();
  if (trimmed === '') {
    return null;
  }

  if (!/^\d+$/.test(trimmed)) {
    return undefined;
  }

  const parsed = Number(trimmed);
  if (!Number.isSafeInteger(parsed) || parsed <= 0) {
    return undefined;
  }

  return parsed;
}

export function generateProviderInstanceId(): string {
  return `provider_${Date.now()}_${Math.random().toString(36).slice(2, 9)}`;
}

/** Last line of defense: same logical model name once per save; prefer draft tied to an existing config id. */
export function dedupeSelectedModelDraftsByModelName(
  drafts: SelectedModelDraft[],
): SelectedModelDraft[] {
  const out: SelectedModelDraft[] = [];
  for (const draft of drafts) {
    const k = modelNameLookupKey(draft.modelName);
    const i = out.findIndex((d) => modelNameLookupKey(d.modelName) === k);
    if (i < 0) {
      out.push(draft);
      continue;
    }
    const prev = out[i];
    out[i] = !prev.configId && draft.configId ? draft : prev;
  }
  return out;
}

export function hasHttpUrlScheme(value: string): boolean {
  return /^https?:\/\//i.test(value.trim());
}

export function normalizeComparableString(value: string | undefined): string {
  return (value || '').trim();
}

// Normalize effective defaults only for comparison; retain the saved shape.
export function comparableRequestSettings(
  config: Partial<AIModelConfigType>,
): ModelEditorRequestSettings {
  return {
    ...getModelEditorRequestSettings(config),
    custom_headers: config.custom_headers || {},
    custom_headers_mode: config.custom_headers_mode || 'merge',
    custom_request_body: normalizeComparableString(config.custom_request_body),
    custom_request_body_mode: config.custom_request_body_mode || 'merge',
  };
}

// Only editable provider values belong in the baseline. Request URLs are derived,
// and opening disclosures or reselecting a default must not create a draft.
export function providerEditorSnapshot(config: Partial<AIModelConfigType>): string {
  return stableJson({
    name: normalizeComparableString(config.name),
    provider: config.provider || 'openai',
    base_url: normalizeComparableString(config.base_url),
    api_key: normalizeComparableString(config.api_key),
    auth: config.auth || { type: 'api_key' },
    ...comparableRequestSettings(config),
  });
}

export function modelDraftHasUnsavedChanges(
  draft: SelectedModelDraft,
  persistedModels: AIModelConfigType[],
): boolean {
  const persisted = draft.configId
    ? persistedModels.find((model) => model.id === draft.configId)
    : undefined;

  if (!persisted) return true;

  return (
    normalizeComparableString(draft.modelName) !== normalizeComparableString(persisted.model_name) ||
    (isOpenCodeApiKeyConfig(persisted) && draft.manualRequestFormat !== persisted.provider) ||
    draft.category !== (persisted.category ?? 'general_chat') ||
    draft.contextWindow !== (persisted.context_window || NEW_MODEL_CONTEXT_WINDOW_TOKENS) ||
    draft.maxTokens !== persisted.max_tokens ||
    stableJson(normalizeChannelRouting(draft.channelRouting)) !==
      stableJson(normalizeChannelRouting(persisted.channel_routing)) ||
    stableJson(draft.reasoning) !== stableJson(canonicalReasoningConfig(persisted)) ||
    stableJson(comparableRequestSettings(draft.requestSettings)) !==
      stableJson(comparableRequestSettings(persisted)) ||
    (draft.userTags !== undefined &&
      stableJson(draft.userTags) !== stableJson(getModelUserTags(persisted)))
  );
}

export function getPoolProviderKey(model: AIModelConfigType): string {
  const provider = subscriptionProviderOf(model.auth);
  return provider ? `subscription:${provider}` : `api:${getProviderDisplayName(model)}`;
}
