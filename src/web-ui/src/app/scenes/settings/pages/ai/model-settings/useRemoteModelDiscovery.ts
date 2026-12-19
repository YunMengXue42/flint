import React, { useCallback, useEffect, useRef, useState } from 'react';
import { aiApi } from '@/infrastructure/api';
import type {
  SubscriptionAccount,
  SubscriptionAccountInstance,
} from '@/infrastructure/api/service-api/AIApi';
import { ModelDiscoveryCoordinator } from '@/infrastructure/config/components/modelDiscoveryCoordinator';
import { selectedAccountIds, subscriptionProviderOf } from '@/infrastructure/config/components/modelRouting';
import {
  isOpenCodeZenOAuth,
  openCodeApiKey,
  openCodeZenModels,
} from '@/infrastructure/config/components/openCodeApiKeyRouting';
import type { AIModelConfig as AIModelConfigType, SubscriptionProvider } from '@/infrastructure/config/types';
import { canonicalReasoningConfig } from '@/infrastructure/config/utils/reasoningPresets';
import { getActiveSurfaceScope } from '@/infrastructure/peer-device/deviceSurface';
import { createLogger } from '@/shared/utils/logger';
import { resolveCatalogContextWindow } from '../modelContextFallback';
import type { ModelDiscoveryOption } from '../ModelDiscoveryPicker';
import { resolveRequestUrl } from '../modelRequestUrl';
import {
  NEW_MODEL_CONTEXT_WINDOW_TOKENS,
  type RemoteModelOption,
  type SelectedModelDraft,
} from '../modelSettingsDraftHelpers';

const log = createLogger('ModelSettingsDiscovery');

export interface UseRemoteModelDiscoveryOptions {
  modelDiscoverySurface: string;
  currentTemplate: {
    baseUrl?: string;
    format?: string;
    models: string[];
  } | null;
  selectedModelDrafts: SelectedModelDraft[];
  editingConfig: Partial<AIModelConfigType> | null;
  setSubscriptionAccounts: React.Dispatch<React.SetStateAction<SubscriptionAccount[]>>;
  setAccountInstances: React.Dispatch<React.SetStateAction<SubscriptionAccountInstance[]>>;
  onSurfaceReset: () => void;
  t: (key: string, options?: Record<string, unknown>) => string;
}

export function buildDiscoveryModelOptions(params: {
  remoteModelOptions: RemoteModelOption[];
  editingSubscriptionProvider: SubscriptionProvider | null | undefined;
  catalogModelOptions: ModelDiscoveryOption[];
  templateModels?: string[];
  providerCatalog: Parameters<typeof resolveCatalogContextWindow>[0];
  selectedProviderId: string | null;
}): ModelDiscoveryOption[] {
  const {
    remoteModelOptions,
    editingSubscriptionProvider,
    catalogModelOptions,
    templateModels,
    providerCatalog,
    selectedProviderId,
  } = params;
  if (remoteModelOptions.length > 0) {
    return remoteModelOptions.map(model => ({
      label: model.display_name || model.id,
      value: model.id,
      description: model.display_name && model.display_name !== model.id ? model.id : undefined,
      contextWindow: model.context_window ?? resolveCatalogContextWindow(
        providerCatalog,
        selectedProviderId,
        model.id,
      ),
      isEmbedding: model.is_embedding === true,
    }));
  }
  if (editingSubscriptionProvider) return [];
  if (catalogModelOptions.length > 0) return catalogModelOptions;
  return (templateModels || []).map(model => ({
    label: model,
    value: model,
  }));
}

export function useRemoteModelDiscovery({
  modelDiscoverySurface,
  currentTemplate,
  selectedModelDrafts,
  editingConfig,
  setSubscriptionAccounts,
  setAccountInstances,
  onSurfaceReset,
  t,
}: UseRemoteModelDiscoveryOptions) {
  const [remoteModelOptions, setRemoteModelOptions] = useState<RemoteModelOption[]>([]);
  const [isFetchingRemoteModels, setIsFetchingRemoteModels] = useState(false);
  const [remoteModelsError, setRemoteModelsError] = useState<string | null>(null);
  const [hasAttemptedRemoteFetch, setHasAttemptedRemoteFetch] = useState(false);
  const [modelPickerOpen, setModelPickerOpen] = useState(false);
  const modelDiscoveryRef = useRef(new ModelDiscoveryCoordinator());

  const resetRemoteModelDiscovery = useCallback(() => {
    setModelPickerOpen(false);
    setRemoteModelOptions([]);
    setIsFetchingRemoteModels(false);
    setRemoteModelsError(null);
    setHasAttemptedRemoteFetch(false);
    modelDiscoveryRef.current.reset();
  }, []);

  useEffect(() => {
    const coordinator = modelDiscoveryRef.current;
    resetRemoteModelDiscovery();
    onSurfaceReset();
    return () => coordinator.reset();
  }, [modelDiscoverySurface, onSurfaceReset, resetRemoteModelDiscovery]);

  const buildModelDiscoveryConfig = (config: Partial<AIModelConfigType>): AIModelConfigType | null => {
    const resolvedBaseUrl = (config.base_url || currentTemplate?.baseUrl || '').trim();
    const resolvedProvider = (config.provider || currentTemplate?.format || 'openai').trim();
    const resolvedAuth = config.auth || { type: 'api_key' };
    const resolvedApiKey = openCodeApiKey({ ...config, base_url: resolvedBaseUrl });
    const resolvedModelName = (
      config.model_name ||
      selectedModelDrafts[0]?.modelName ||
      currentTemplate?.models[0] ||
      'model-discovery'
    ).trim();

    const requiresApiKey = resolvedAuth.type === 'api_key';
    if (!resolvedBaseUrl || !resolvedProvider || (requiresApiKey && !resolvedApiKey)) {
      return null;
    }

    return {
      id: config.id || 'model_discovery',
      name: config.name || 'Model Discovery',
      provider: resolvedProvider,
      api_key: resolvedApiKey,
      base_url: resolvedBaseUrl,
      request_url: config.request_url || resolveRequestUrl(resolvedBaseUrl, resolvedProvider, resolvedModelName),
      model_name: resolvedModelName,
      context_window: config.context_window || NEW_MODEL_CONTEXT_WINDOW_TOKENS,
      max_tokens: config.max_tokens,
      temperature: config.temperature,
      top_p: config.top_p,
      enabled: config.enabled ?? true,
      category: config.category || 'general_chat',
      capabilities: config.capabilities || ['text_chat'],
      recommended_for: config.recommended_for || [],
      metadata: config.metadata || {},
      inline_think_in_text: config.inline_think_in_text ?? true,
      reasoning: canonicalReasoningConfig(config),
      custom_headers: config.custom_headers,
      custom_headers_mode: config.custom_headers_mode,
      skip_ssl_verify: config.skip_ssl_verify ?? false,
      custom_request_body: config.custom_request_body,
      custom_request_body_mode: config.custom_request_body_mode,
      auth: resolvedAuth,
    };
  };

  const buildModelDiscoverySignature = (config: AIModelConfigType): string => JSON.stringify({
    provider: config.provider,
    base_url: config.base_url,
    api_key: openCodeApiKey(config),
    model_name: config.model_name,
    inline_think_in_text: config.inline_think_in_text ?? true,
    skip_ssl_verify: config.skip_ssl_verify ?? false,
    custom_headers_mode: config.custom_headers_mode || null,
    custom_headers: config.custom_headers || null,
    custom_request_body: config.custom_request_body || null,
    custom_request_body_mode: config.custom_request_body_mode || null,
    auth: config.auth || { type: 'api_key' },
  });

  const fetchRemoteModels = async (config: Partial<AIModelConfigType> | null, force = false) => {
    if (!config) return;
    const discoveryConfig = buildModelDiscoveryConfig(config);
    if (!discoveryConfig) {
      setRemoteModelOptions([]);
      setRemoteModelsError(t('providerSelection.fillApiKeyBeforeFetch'));
      setHasAttemptedRemoteFetch(true);
      return;
    }
    const coordinator = modelDiscoveryRef.current;
    const scope = getActiveSurfaceScope();
    const operation = coordinator.begin(scope.key(buildModelDiscoverySignature(discoveryConfig)), force);
    if (!operation) return;
    const subscription = !!subscriptionProviderOf(discoveryConfig.auth);
    setIsFetchingRemoteModels(true);
    setRemoteModelsError(null);
    setHasAttemptedRemoteFetch(true);
    let succeeded = false;
    try {
      let remoteModels: RemoteModelOption[];
      if (isOpenCodeZenOAuth(discoveryConfig)) {
        const slot = selectedAccountIds(discoveryConfig.auth)[0] || 'opencode';
        const account = await aiApi.refreshSubscriptionAccountForSlot('opencode', slot);
        if (!scope.isCurrent() || !coordinator.isCurrent(operation)) return;
        if (slot === 'opencode') setSubscriptionAccounts(current => current.map(item => item.provider === 'opencode' ? account : item));
        setAccountInstances(current => current.map(item => item.account_id === slot ? { ...item, account } : item));
        remoteModels = openCodeZenModels(account.api_offerings ?? []);
      } else {
        remoteModels = await aiApi.listModelsByConfig(discoveryConfig);
      }
      if (!scope.isCurrent() || !coordinator.isCurrent(operation)) return;
      const dedupedModels = remoteModels.filter((model, index, arr) => (
        !!model.id && arr.findIndex(item => item.id === model.id) === index
      ));
      setRemoteModelOptions(dedupedModels);
      if (dedupedModels.length === 0) {
        setRemoteModelsError(t(subscription
          ? 'providerSelection.subscriptionFetchEmpty'
          : 'providerSelection.fetchEmptyFallback'));
        return;
      }
      succeeded = true;
    } catch (error) {
      if (!scope.isCurrent() || !coordinator.isCurrent(operation)) return;
      log.warn('Failed to fetch remote model list', { error });
      setRemoteModelOptions([]);
      setRemoteModelsError(t(subscription
        ? 'providerSelection.subscriptionFetchFailed'
        : 'providerSelection.fetchFailedFallback'));
    } finally {
      if (coordinator.complete(operation, succeeded) && scope.isCurrent()) setIsFetchingRemoteModels(false);
    }
  };

  const handleModelSelectionOpenChange = (isOpen: boolean) => {
    setModelPickerOpen(isOpen);
    if (!isOpen || !editingConfig || isFetchingRemoteModels) return;
    const authType = editingConfig.auth?.type ?? 'api_key';
    if (authType === 'api_key' && !editingConfig.api_key?.trim()) return;
    if (hasAttemptedRemoteFetch) return;
    if (remoteModelOptions.length > 0) return;
    void fetchRemoteModels(editingConfig);
  };

  return {
    remoteModelOptions,
    isFetchingRemoteModels,
    remoteModelsError,
    hasAttemptedRemoteFetch,
    modelPickerOpen,
    setModelPickerOpen,
    resetRemoteModelDiscovery,
    buildModelDiscoveryConfig,
    fetchRemoteModels,
    handleModelSelectionOpenChange,
  };
}
