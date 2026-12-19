import { supportsBtwModelDefaults } from '@/infrastructure/config/services/btwModelDefaults';
import { modelSelectionsConfigPath } from '@/infrastructure/config/services/modelSelections';
import '@/app/scenes/settings/pages/ai/ModelSettingsPage.scss';
import { ChannelSyncPanel } from '@/features/channel-sync/ChannelSyncPanel';
import { ModelDiscoveryPicker, type ModelDiscoveryOption } from './ModelDiscoveryPicker';
import { resolveCatalogContextWindow } from './modelContextFallback';
import { MagpieSourceSection } from './MagpieSourceSection';
import { isMagpieModel } from '@/infrastructure/config/services/magpieModels';
import { ModelPoolCardActions } from './ModelPoolCardActions';
import { OpenCodeModelQuota } from './OpenCodeModelQuota';
import {
  endpointPresetsForFormat,
  findSelectedEndpointPreset,
  previewRequestUrl,
  remapBaseUrlForFormat,
  resolveRequestUrl,
} from './modelRequestUrl';
import { SubscriptionQuotaPanel } from './SubscriptionQuotaPanel';
import { SubscriptionCapsuleList } from './SubscriptionCapsuleList';
import { SubscriptionProviderBrowser } from './SubscriptionProviderBrowser';
import { ProductBrandIcon } from '@/shared/ui/ProductBrandIcon';
import { getProductBrandIcon } from '@/shared/ui/productBrandIcons';
import { modelsUsingSubscriptionAccount, groupSubscriptionServices, isRetiredSubscriptionProvider, isZcodeProvider, preferredZcodeProvider, countSubscriptionServices } from './subscriptionServices';
import { ModelPoolGrid, type ModelPoolGridActions } from './model-settings/ModelPoolGrid';
import { ProviderSelectionView } from './model-settings/ProviderSelectionView';
import { SubscriptionManagerView } from './model-settings/SubscriptionManagerView';
import {
  buildDiscoveryModelOptions,
  useRemoteModelDiscovery,
} from './model-settings/useRemoteModelDiscovery';
import { useStreamTimeoutsController } from './model-settings/useStreamTimeoutsController';
import { useSubscriptionAccountsController } from './model-settings/useSubscriptionAccountsController';
import { aiApi } from '@/infrastructure/api';
import type {
  SubscriptionAccount,
  SubscriptionAccountInstance,
} from '@/infrastructure/api/service-api/AIApi';
import {
  ConfigActionBar,
  ConfigDisclosureGroup,
  ConfigLoadingState,
  ConfigCollectionItem,
  ConfigEmptyState,
  ConfigFieldStatus,
  ConfigPageContent,
  ConfigPageHeader,
  ConfigPageLayout,
  ConfigPageRow,
  ConfigPageSection,
  ConfigRetryState,
} from '@/infrastructure/config/components/common';
import DefaultModelConfig from '@/infrastructure/config/components/DefaultModelConfig';
import { openChatWithSettingsPrompt } from '../shared/SettingsPage';
import { useSettingsStore } from '../../settingsStore';
import ModelTagsField from '@/infrastructure/config/components/ModelTagsField';
import {
  configsNeedingAutoTest,
  stableJson,
} from '@/infrastructure/config/components/modelConnectionTestPlan';
import {
  getModelEditorRequestSettings,
  prepareModelEditorRequestSettingsForSave,
  updateModelEditorRequestSettings,
  type ModelEditorRequestSettings,
} from '@/infrastructure/config/components/modelEditorRequestSettings';
import { openCodeApiKey, isOpenCodeZenApiKeyConfig, isOpenCodeApiKeyConfig, isOpenCodeZenOAuth, openCodeZenModels, resolveOpenCodeModelRoute, savedOpenCodeApiKeyRoute } from '@/infrastructure/config/components/openCodeApiKeyRouting';
import ReasoningConfigPanel, { type ReasoningConfigApplyResult } from '@/infrastructure/config/components/ReasoningConfigPanel';
import { getSubscriptionAccountState } from '@/infrastructure/config/components/subscriptionAccountState';
import {
  authForAccounts,
  isEligibleBackup,
  moveItem,
  newAccountSlotId,
  normalizeChannelRouting,
  pruneChannelReferences,
  selectedAccountIds,
  subscriptionProviderOf,
} from '@/infrastructure/config/components/modelRouting';
import { resolveProviderTemplates } from '@/infrastructure/config/services/builtinProviderCatalog';
import { useConfigSeed } from '@/infrastructure/config/hooks/useConfigSeed';
import { ConfigConflictError, configManager } from '@/infrastructure/config/services/ConfigManager';
import { getCapabilitiesByCategory, getEffectiveModelCapabilities, resolveModelCategory } from '@/infrastructure/config/services/modelCategory';
import { getModelTags, getModelUserTags, preserveModelAnnotations } from '@/infrastructure/config/services/modelTags';
import {
  allocateModelConfigId,
  countModelConfigReferences,
  getModelDisplayName,
  getProviderDisplayName,
  getProviderGroupKey,
  getProviderInstanceId,
  getProviderTemplateId,
  groupModelConfigsByProvider,
  PROVIDER_INSTANCE_METADATA_KEY,
  removeProviderModelConfigs,
} from '@/infrastructure/config/services/modelConfigs';
import { normalizeProviderBaseUrl } from '@/infrastructure/config/services/providerCatalog';
import {
  useSettingsDraft,
} from '@/infrastructure/config/settingsDraftRegistry';
import type { DefaultModelsConfig, ModelCapability, SubscriptionProvider } from '@/infrastructure/config/types';
import {
  AIModelConfig as AIModelConfigType,
  ModelCategory,
  ReasoningCatalogProjection,
  ReasoningConfig,
} from '@/infrastructure/config/types';
import {
  canonicalReasoningConfig,
  cloneReasoningConfig,
  toPersistedReasoningConfig,
  validateReasoningConfig,
} from '@/infrastructure/config/utils/reasoningPresets';
import { i18nService, useI18n } from '@/infrastructure/i18n';
import { getActiveSurfaceScope, onSurfaceActivated } from '@/infrastructure/peer-device/deviceSurface';
import { ResponsesRequestSettingsFields } from '@/infrastructure/config/components/ResponsesRequestSettingsFields';
import { usePeerDeviceModeOptional } from '@/infrastructure/peer-device/peerDeviceContextState';
import { canEditAccountPoolsOnSurface, canEditChannelRoutingOnSurface, canQuerySubscriptionQuotaOnSurface, canQueryModelQuotaOnSurface, canQueryGrokQuotaOnSurface } from '@/infrastructure/peer-device/peerCapabilityResolution';
import {
  buildContextWindowQuickPresets,
  DEFAULT_MODEL_CONTEXT_WINDOW_TOKENS,
  DETECTED_MAX_CONTEXT_METADATA_KEY,
  formatCompactContextTokens,
  MAX_MODEL_CONTEXT_WINDOW_INPUT_TOKENS,
  MIN_MODEL_CONTEXT_WINDOW_TOKENS,
  normalizePositiveContextTokens,
  readDetectedMaxContextFromMetadata,
  resolveDefaultModelContextWindow,
} from '@/shared/constants/modelContext';
import { useNotification } from '@/shared/notification-system';
import type { ProviderRegion } from '@/shared/types';
import { translateConnectionTestMessage } from '@/shared/utils/aiConnectionTestMessages';
import { createLogger } from '@/shared/utils/logger';
import { captureConfirmationAnchor,
  Button,
  Capsule,
  Card,
  CardFooter,
  CardHeader,
  Checkbox,
  Combobox,
  ConfirmDialog,
  Dialog,
  DialogBody,
  DialogClose,
  DialogFooter,
  DialogHeader,
  DialogHeaderActions,
  DialogHeaderLeading,
  DialogHeading,
  DialogTitle,
  Disclosure,
  FieldGroup,
  Icon,
  IconButton,
  Input,
  NumberInput,
  OverflowText,
  ScrollArea,
  SearchField,
  SegmentedControl,
  Select,
  StatusPill,
  Switch,
  Textarea,
  ToolbarGroup,
  Tooltip,
  type ComboboxOption,
} from '@openbitfun/ui';
import { AlertTriangle, EyeOff, Loader, Sparkles, Wifi } from 'lucide-react';
import React, { useCallback, useEffect, useMemo, useState } from 'react';

import {
  COLLAPSED_PROVIDER_COUNT,
  NEW_MODEL_CONTEXT_WINDOW_TOKENS,
  createModelDraft,
  dedupeSelectedModelDraftsByModelName,
  generateProviderInstanceId,
  getPoolProviderKey,
  hasHttpUrlScheme,
  modelDraftHasUnsavedChanges,
  modelNameLookupKey,
  normalizeProviderModelNameList,
  providerEditorSnapshot,
  reasoningCatalogBindingsEqual,
  uniqModelNames,
  type ActiveConnectionTest,
  type DeleteRequest,
  type PendingEditorOpen,
  type ProviderGroup,
  type SelectedModelDraft,
} from './modelSettingsDraftHelpers';

const log = createLogger('ModelSettings');

const ModelSettingsPage: React.FC = () => {
  const accountSelectionId = React.useId();
  const { t, i18n } = useI18n('settings/models');
  const { t: tDefault } = useI18n('settings/default-model');
  const { t: tComponents } = useI18n('components');
  const { t: tMedia } = useI18n('settings/media');

  const peerDevice = usePeerDeviceModeOptional();
  const modelDiscoverySurface = peerDevice?.peerMode.active ? peerDevice.peerMode.deviceId : 'local';
  const connectionTestSupported = !peerDevice?.peerMode.active
    || peerDevice.currentPeerCapabilities?.hostKind !== 'cli';
  const modelSeed = useConfigSeed(['ai.models', 'ai.default_models']);
  const [aiModels, setAiModels] = useState<AIModelConfigType[]>(modelSeed.get<AIModelConfigType[] | null>('ai.models', null) ?? []);
  const [poolDefaults, setPoolDefaults] = useState<DefaultModelsConfig>(modelSeed.get<DefaultModelsConfig | null>('ai.default_models', null) ?? {});
  const [poolQuery, setPoolQuery] = useState('');
  const [poolCapability, setPoolCapability] = useState<ModelCapability | ''>('');
  const [poolProvider, setPoolProvider] = useState('');
  const [activeModelTab, setActiveModelTab] = useState<'pool' | 'providers' | 'subscriptions'>('pool');
  const [showTagSyncNotice, setShowTagSyncNotice] = useState(false);
  const [showSubscriptionManager, setShowSubscriptionManager] = useState(false);
  const [subscriptionDialogMode, setSubscriptionDialogMode] = useState<'import' | 'accounts'>('import');
  const [showProviderManager, setShowProviderManager] = useState(false);
  const [showChannelSync, setShowChannelSync] = useState(false);
  const [lastChannelSync, setLastChannelSync] = useState<{ channelName: string; count: number } | null>(null);
  const [showAdvancedSettings, setShowAdvancedSettings] = useState(false);
  const [isConfigLoading, setIsConfigLoading] = useState(!modelSeed.loaded);
  const [configLoadError, setConfigLoadError] = useState(false);
  const modelConfigReady = !isConfigLoading && !configLoadError;
  const [modelCatalog, setModelCatalog] = useState<Awaited<ReturnType<typeof aiApi.getModelCatalog>> | null>(null);
  const [isEditing, setIsEditing] = useState(false);
  const [isEditorSaving, setIsEditorSaving] = useState(false);
  const [editingConfig, setEditingConfig] = useState<Partial<AIModelConfigType> | null>(null);
  const newProviderInitialSnapshotRef = React.useRef<string | null>(null);
  const initializeNewProvider = useCallback((config: Partial<AIModelConfigType>) => {
    newProviderInitialSnapshotRef.current = providerEditorSnapshot(config);
    setEditingConfig(config);
  }, []);
  const [editingTargetKey, setEditingTargetKey] = useState<string | null>(null);
  const [draftCloseConfirmOpen, setDraftCloseConfirmOpen] = useState(false);
  const [draftConflictConfirmOpen, setDraftConflictConfirmOpen] = useState(false);
  const [showApiKey, setShowApiKey] = useState(false);
  const [testingConfigs, setTestingConfigs] = useState<Record<string, boolean>>({});
  const [testResults, setTestResults] = useState<Record<string, { success: boolean; message: string } | null>>({});
  const [expandedIds, setExpandedIds] = useState<Set<string>>(new Set());
  const [expandedProviderGroupKeys, setExpandedProviderGroupKeys] = useState<Set<string>>(new Set());
  const notification = useNotification();

  const {
    timeoutSeed,
    streamTimeoutLoadState,
    streamIdleTimeoutInput,
    setStreamIdleTimeoutInput,
    streamTtftTimeoutInput,
    setStreamTtftTimeoutInput,
    isStreamTimeoutInvalid,
    isStreamTimeoutDirty,
    isStreamTimeoutSaving,
    streamTimeoutSaveError,
    loadStreamTimeouts,
    handleSaveStreamTimeouts,
    discardStreamTimeoutDraft,
  } = useStreamTimeoutsController({ t, notification });

  const [creationMode, setCreationMode] = useState<'selection' | 'form' | null>(null);
  const [providerQuery, setProviderQuery] = useState('');
  const [showAllProviders, setShowAllProviders] = useState(false);
  const providerSelectionRef = React.useRef<HTMLDivElement | null>(null);
  const returnProviderFocusIdRef = React.useRef<string | null>(null);
  useEffect(() => {
    if (creationMode !== 'selection' || !returnProviderFocusIdRef.current) return;
    const providerId = returnProviderFocusIdRef.current;
    const trigger = Array.from(providerSelectionRef.current?.querySelectorAll<HTMLButtonElement>('button[data-provider-id]') || [])
      .find(button => button.dataset.providerId === providerId);
    trigger?.focus();
    returnProviderFocusIdRef.current = null;
  }, [creationMode]);

  const [selectedProviderId, setSelectedProviderId] = useState<string | null>(null);
  const [selectedModelDrafts, setSelectedModelDrafts] = useState<SelectedModelDraft[]>([]);
  const [showModelValidation, setShowModelValidation] = useState(false);
  useEffect(() => { setShowModelValidation(false); }, [editingTargetKey, isEditing]);
  const missingModelFields = {
    name: !editingConfig?.name?.trim(),
    baseUrl: !editingConfig?.base_url?.trim(),
    apiKey: !subscriptionProviderOf(editingConfig?.auth) && !openCodeApiKey(editingConfig || {}),
    model: selectedModelDrafts.length === 0 || selectedModelDrafts.some(draft => !draft.modelName.trim()),
  };
  const missingModelFieldLabels = [
    missingModelFields.name && t('form.configName'),
    missingModelFields.baseUrl && t('form.baseUrl'),
    missingModelFields.apiKey && t('form.apiKey'),
    missingModelFields.model && t('form.modelName'),
  ].filter((field): field is string => typeof field === 'string');
  const modelValidationMessage = missingModelFieldLabels.length === 0 ? null : t('messages.missingFields', {
    fields: missingModelFieldLabels.length > 1
      ? `${missingModelFieldLabels.slice(0, -1).join(t('messages.fieldSeparator'))}${t('messages.lastFieldSeparator')}${missingModelFieldLabels.at(-1)}`
      : missingModelFieldLabels[0],
  });

  const editingModelsSnapshotRef = React.useRef<AIModelConfigType[]>([]);
  const [editingProviderModelIds, setEditingProviderModelIds] = useState<Set<string>>(new Set());
  const providerIdentityLocked = !!editingConfig?.id || editingProviderModelIds.size > 0;
  const configuredProvider = aiModels.find(model => editingConfig?.id
    ? model.id === editingConfig.id
    : editingProviderModelIds.has(model.id || ''));
  const [manualModelInput, setManualModelInput] = useState('');
  const [isAddingCustomModel, setIsAddingCustomModel] = useState(false);
  const manualModelInputActiveRef = React.useRef(false);
  const manualModelAddButtonRef = React.useRef<HTMLButtonElement | null>(null);
  const [managingSubscriptionProvider, setManagingSubscriptionProvider] = useState<SubscriptionProvider | null>(null);
  const subscriptionManageButtonRef = React.useRef<HTMLButtonElement | null>(null);
  const subscriptionManagementRef = React.useRef<HTMLDivElement | null>(null);
  const returnSubscriptionFocusRef = React.useRef(false);
  const [modelPanelDraftKey, setModelPanelDraftKey] = useState<string | null>(null);
  const modelPanelInitialRef = React.useRef<{ draft: SelectedModelDraft; advancedOpen: boolean } | null>(null);
  const modelCapsuleRefs = React.useRef(new Map<string, HTMLButtonElement>());
  const returnModelFocusKeyRef = React.useRef<string | null>(null);
  const modelPanelDraft = modelPanelDraftKey
    ? selectedModelDrafts.find(draft => draft.key === modelPanelDraftKey)
    : undefined;
  const singleModelEditorDraft = modelPanelDraft || (editingConfig?.id ? selectedModelDrafts[0] : undefined);
  const [reasoningPanelDraftKey, setReasoningPanelDraftKey] = useState<string | null>(null);
  const reasoningPanelInitialRef = React.useRef<Pick<
    SelectedModelDraft,
    'key' | 'reasoning' | 'reasoningProjectionCatalog' | 'reasoningProjectionSnapshot'
  > | null>(null);
  const resetEditorPanels = useCallback(() => {
    setModelPickerOpen(false);
    manualModelInputActiveRef.current = false;
    setIsAddingCustomModel(false);
    setManualModelInput('');
    setManagingSubscriptionProvider(null);
    returnSubscriptionFocusRef.current = false;
    setModelPanelDraftKey(null);
    modelPanelInitialRef.current = null;
    returnModelFocusKeyRef.current = null;
    setReasoningPanelDraftKey(null);
    reasoningPanelInitialRef.current = null;
  }, []);
  useEffect(() => {
    const draftKey = returnModelFocusKeyRef.current;
    if (isEditing && !modelPanelDraftKey && !reasoningPanelDraftKey && draftKey) {
      modelCapsuleRefs.current.get(draftKey)?.focus();
      returnModelFocusKeyRef.current = null;
    }
  }, [isEditing, modelPanelDraftKey, reasoningPanelDraftKey]);
  useEffect(() => {
    if (isEditing && managingSubscriptionProvider) {
      subscriptionManagementRef.current?.focus();
    } else if (isEditing && returnSubscriptionFocusRef.current) {
      subscriptionManageButtonRef.current?.focus();
      returnSubscriptionFocusRef.current = false;
    }
  }, [isEditing, managingSubscriptionProvider]);
  const accountSurface = React.useSyncExternalStore(onSurfaceActivated, getActiveSurfaceScope, getActiveSurfaceScope);
  const canQuerySubscriptionQuota = canQuerySubscriptionQuotaOnSurface(
    Boolean(peerDevice?.peerMode.active), peerDevice?.currentPeerCapabilities ?? null,
  );
  const canEditAccountPools = canEditAccountPoolsOnSurface(
    Boolean(peerDevice?.peerMode.active),
    peerDevice?.currentPeerCapabilities ?? null,
  );
  const canEditResponses = !peerDevice?.peerMode.active || peerDevice.currentPeerCapabilities?.responsesWebsocketV1 === true;
  const canEditChannelRouting = canEditChannelRoutingOnSurface(
    Boolean(peerDevice?.peerMode.active),
    peerDevice?.currentPeerCapabilities ?? null,
  );
  const {
    subscriptionAccounts,
    setSubscriptionAccounts,
    accountInstances,
    setAccountInstances,
    availableSubscriptionAccounts,
    subscriptionLoadError,
    subscriptionUnavailable,
    quotaRefreshVersions,
    refreshingSubscriptionProviders,
    isLoadingSubscriptions,
    loggingInProvider,
    subscriptionLoginPanel,
    setSubscriptionLoginPanel,
    subscriptionLoginClock,
    subscriptionLoginAccountId,
    setSubscriptionLoginAccountId,
    subscriptionLogoutRequest,
    setSubscriptionLogoutRequest,
    subscriptionRemovalCopy,
    subscriptionName,
    subscriptionRegionName,
    subscriptionConnectionName,
    subscriptionAccountDescriptor,
    refreshSubscriptionAccounts,
    handleSubscriptionLogin,
    handleCancelSubscriptionLogin,
    handleOpenSubscriptionAuthorization,
    handleCopySubscriptionCode,
    requestSubscriptionLogout,
    confirmSubscriptionLogout,
    handleSubscriptionRefresh,
  } = useSubscriptionAccountsController({
    accountSurface,
    aiModels,
    showSubscriptionManager,
    setShowSubscriptionManager,
    subscriptionDialogMode,
    setEditingConfig,
    setManagingSubscriptionProvider,
    t,
    notification,
  });
  const [deleteAnchor, setDeleteAnchor] = useState<ReturnType<typeof captureConfirmationAnchor>>(undefined);
  const [deleteRequest, setDeleteRequest] = useState<DeleteRequest | null>(null);
  const editorSavingRef = React.useRef(false);
  const pendingEditorOpenRef = React.useRef<PendingEditorOpen | null>(null);
  const activeConnectionTestsRef = React.useRef<Record<string, ActiveConnectionTest>>({});
  const connectionTestEpochRef = React.useRef(accountSurface.epoch);
  useEffect(() => {
    const invalidate = () => {
      activeConnectionTestsRef.current = {};
      setTestingConfigs({});
      setTestResults({});
    };
    connectionTestEpochRef.current = accountSurface.epoch;
    invalidate();
    const unsubscribe = configManager.onConfigChange(path => {
      if (!accountSurface.isCurrent()) return;
      if (!path || path === 'ai' || [
        'ai.model_routing', 'ai.proxy', 'ai.stream_idle_timeout_secs', 'ai.stream_ttft_timeout_secs',
      ].some(owner => path === owner || path.startsWith(`${owner}.`))) invalidate();
    });
    accountSurface.signal.addEventListener('abort', invalidate);
    return () => {
      unsubscribe();
      accountSurface.signal.removeEventListener('abort', invalidate);
      activeConnectionTestsRef.current = {};
    };
  }, [accountSurface]);

  const requestFormatOptions = useMemo(
    () => [
      { label: 'OpenAI (chat/completions)', value: 'openai' },
      { label: 'OpenAI (responses)', value: 'responses' },
      { label: 'Anthropic (messages)', value: 'anthropic' },
      { label: 'Gemini (generateContent)', value: 'gemini' },
      { label: 'Gemini Code Assist (cloudcode-pa)', value: 'gemini-code-assist' },
    ],
    []
  );
  const requestFormatLabelMap = useMemo(
    () => Object.fromEntries(
      requestFormatOptions.map(option => [String(option.value), option.label])
    ) as Record<string, string>,
    [requestFormatOptions]
  );

  const categoryOptions = useMemo<ComboboxOption[]>(
    () => [
      { label: t('category.general_chat'), value: 'general_chat' },
      { label: t('category.multimodal'), value: 'multimodal' },
      { label: t('category.speech_recognition'), value: 'speech_recognition' },
    ],
    [t]
  );

  const getCustomRequestBodyTrimHint = useCallback((provider?: string): string => {
    switch (provider) {
      case 'responses':
        return t('advancedSettings.customRequestBody.trimHintResponses');
      case 'anthropic':
        return t('advancedSettings.customRequestBody.trimHintAnthropic');
      case 'gemini':
        return t('advancedSettings.customRequestBody.trimHintGemini');
      case 'openai':
      default:
        return t('advancedSettings.customRequestBody.trimHintOpenAI');
    }
  }, [t]);

  const getCustomRequestBodyModeHint = useCallback((provider?: string, mode?: string | null): string => {
    return mode === 'trim'
      ? getCustomRequestBodyTrimHint(provider)
      : t('advancedSettings.customRequestBody.modeMergeHint');
  }, [getCustomRequestBodyTrimHint, t]);

  const loadModelCatalog = useCallback(async () => {
    const scope = getActiveSurfaceScope();
    try {
      // Host-owned facts (configured models, defaults, session selection) come
      // from the rendered host. The provider templates and the reasoning
      // catalog describe the public models.dev catalog instead, so this
      // controller composes them from its own snapshot: shipping a peer's copy
      // would put a multi-MiB body on the connection for every settings open,
      // and that data is identical by construction. Per-model reasoning
      // projections stay host-computed, so they still describe the host config
      // that is being edited.
      const [hostCatalog, localCatalogs] = await Promise.all([
        aiApi.getModelCatalog(),
        aiApi.getLocalModelsDevCatalogs().catch((error: unknown) => {
          log.warn('Failed to load local models.dev catalogs', { error });
          return null;
        }),
      ]);
      if (!scope.isCurrent()) return;
      setModelCatalog(localCatalogs
        ? {
          ...hostCatalog,
          provider_catalog: localCatalogs.provider_catalog,
          models_dev_reasoning_catalog: localCatalogs.models_dev_reasoning_catalog,
        }
        : hostCatalog);
    } catch (error) {
      if (!scope.isCurrent()) return;
      setModelCatalog(null);
      log.warn('Failed to load model reasoning catalog', { error });
    }
  }, []);

  const loadConfig = useCallback(async () => {
    const scope = getActiveSurfaceScope();
    setIsConfigLoading(true);
    setConfigLoadError(false);
    try {
      // Optional reads preserve missing-key compatibility while propagating host
      // failures, instead of presenting a failed model read as an empty pool.
      const [models, defaults] = await Promise.all([
        configManager.getOptionalConfig<AIModelConfigType[]>('ai.models'),
        configManager.getOptionalConfig<DefaultModelsConfig>('ai.default_models'),
      ]);
      if (!scope.isCurrent()) return;
      setAiModels(models || []);
      setPoolDefaults(defaults || {});
    } catch (error) {
      if (!scope.isCurrent()) return;
      log.error('Failed to load AI model config', error);
      setConfigLoadError(true);
    } finally {
      if (scope.isCurrent()) setIsConfigLoading(false);
    }
  }, []);

  useEffect(() => {
    const unsubscribeCatalog = aiApi.onModelCatalogUpdated(() => {
      void loadModelCatalog();
    });
    // Independent sections become usable as soon as their own data is ready.
    if (!modelSeed.loaded) void loadConfig();
    if (!timeoutSeed.loaded) void loadStreamTimeouts();
    void loadModelCatalog();
    return unsubscribeCatalog;
  }, [loadConfig, loadStreamTimeouts, loadModelCatalog, modelDiscoverySurface, modelSeed, timeoutSeed]);

  // Provider options with translations (must be at top level, before any conditional returns)
  const providerTemplates = useMemo(
    () => resolveProviderTemplates(modelCatalog?.provider_catalog),
    [modelCatalog?.provider_catalog],
  );
  const providerOrder = useMemo(
    () => Object.values(providerTemplates)
      .sort((left, right) => (left.displayOrder ?? 999) - (right.displayOrder ?? 999))
      .map(provider => provider.id),
    [providerTemplates],
  );
  // A Chinese UI leads with mainland providers, every other UI leads with the
  // international ones. Both keep the full list, only the order changes.
  const preferredProviderRegion: ProviderRegion = i18n.language.toLowerCase().startsWith('zh') ? 'cn' : 'global';
  const providers = useMemo(() => {
    const regionRank = (region: ProviderRegion) => {
      if (region === 'any') return 0;
      return region === preferredProviderRegion ? 1 : 2;
    };

    // Dynamically get translated name and description
    return Object.values(providerTemplates)
      .map(provider => {
        const localizedName = t(`providers.${provider.id}.name`);
        const localizedDescription = t(`providers.${provider.id}.description`);
        return {
          ...provider,
          name: localizedName,
          description: localizedDescription,
          // Keeps the catalog's English name searchable while a CJK locale renders the localized one.
          searchText: [provider.id, provider.name, localizedName, localizedDescription, ...provider.models]
            .join(' ')
            .toLowerCase(),
        };
      })
      .sort((left, right) => (
        regionRank(left.region ?? 'any') - regionRank(right.region ?? 'any')
        || (left.displayOrder ?? 999) - (right.displayOrder ?? 999)
        || left.name.localeCompare(right.name)
      ));
  }, [preferredProviderRegion, providerTemplates, t]);

  const normalizedProviderQuery = providerQuery.trim().toLowerCase();
  const matchedProviders = useMemo(() => (
    normalizedProviderQuery
      ? providers.filter(provider => provider.searchText.includes(normalizedProviderQuery))
      : providers
  ), [normalizedProviderQuery, providers]);
  // Searching always reveals every hit; only the resting list stays short.
  const canToggleProviderList = !normalizedProviderQuery
    && matchedProviders.length > COLLAPSED_PROVIDER_COUNT;
  const isProviderListCollapsed = canToggleProviderList && !showAllProviders;
  const visibleProviders = isProviderListCollapsed
    ? matchedProviders.slice(0, COLLAPSED_PROVIDER_COUNT)
    : matchedProviders;

  // Current template with translations (must be at top level, before any conditional returns)
  const currentTemplate = useMemo(() => {
    if (!selectedProviderId) return null;
    const template = providerTemplates[selectedProviderId];
    if (!template) return null;
    // Dynamically get translated name, description, and baseUrlOptions notes
    return {
      ...template,
      name: t(`providers.${template.id}.name`),
      description: t(`providers.${template.id}.description`),
      baseUrlOptions: template.baseUrlOptions?.map(opt => ({
        ...opt,
        note: t(`providers.${template.id}.urlOptions.${opt.note}`, { defaultValue: opt.note })
      }))
    };
  }, [providerTemplates, selectedProviderId, t]);

  const draftUnsavedMap = useMemo(() => {
    const map = new Map<string, boolean>();
    for (const draft of selectedModelDrafts) {
      map.set(draft.key, modelDraftHasUnsavedChanges(draft, aiModels));
    }
    return map;
  }, [aiModels, selectedModelDrafts]);

  const anySelectedDraftChanged = useMemo(() => {
    for (const dirty of draftUnsavedMap.values()) {
      if (dirty) return true;
    }
    return false;
  }, [draftUnsavedMap]);

  const editingModalHasUnsavedChanges = useMemo(() => {
    if (!editingConfig) return false;
    if (isAddingCustomModel && manualModelInput.trim()) return true;
    const persistedModels = editingConfig.id
      ? aiModels.filter(model => model.id === editingConfig.id)
      : aiModels.filter(model => editingProviderModelIds.has(model.id || ''));
    if (persistedModels.length === 0) {
      // Missing persisted records remain dirty; only new editors have a baseline.
      if (!editingTargetKey?.startsWith('new-provider:')) return true;
      return selectedModelDrafts.length > 0
        || providerEditorSnapshot(editingConfig) !== newProviderInitialSnapshotRef.current;
    }

    const persisted = persistedModels[0];
    const comparableConfig = { ...persisted, ...editingConfig } as AIModelConfigType;
    const providerFieldsChanged = providerEditorSnapshot(comparableConfig)
      !== providerEditorSnapshot({ ...persisted, name: getProviderDisplayName(persisted) });
    const persistedIds = new Set(persistedModels.map(model => model.id).filter(Boolean));
    const draftIds = new Set(selectedModelDrafts.map(draft => draft.configId).filter(Boolean));
    const selectionChanged = persistedIds.size !== draftIds.size
      || Array.from(persistedIds).some(id => !draftIds.has(id));

    return providerFieldsChanged || anySelectedDraftChanged || selectionChanged;
  }, [aiModels, anySelectedDraftChanged, editingConfig, editingProviderModelIds, editingTargetKey, isAddingCustomModel, manualModelInput, selectedModelDrafts]);

  const createDraftsFromConfigs = (configs: AIModelConfigType[]) => (
    configs.map(config => createModelDraft(config.model_name, config, {
      configId: config.id,
      contextWindow: config.context_window || NEW_MODEL_CONTEXT_WINDOW_TOKENS,
      detectedMaxContext: readDetectedMaxContextFromMetadata(config.metadata),
      maxTokens: config.max_tokens,
      reasoning: canonicalReasoningConfig(config),
    }))
  );

  const handleDiscoverySurfaceReset = useCallback(() => {
    setPoolProvider('');
  }, []);

  const {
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
  } = useRemoteModelDiscovery({
    modelDiscoverySurface,
    currentTemplate: currentTemplate ?? null,
    selectedModelDrafts,
    editingConfig,
    setSubscriptionAccounts,
    setAccountInstances,
    onSurfaceReset: handleDiscoverySurfaceReset,
    t,
  });

  useEffect(() => {
    let disposed = false;
    let revision = 0;
    const refreshPool = async () => {
      const scope = getActiveSurfaceScope();
      const requestRevision = ++revision;
      try {
        const [models, defaults] = await Promise.all([
          configManager.getOptionalConfig<AIModelConfigType[]>('ai.models'),
          configManager.getOptionalConfig<DefaultModelsConfig>('ai.default_models'),
        ]);
        if (disposed || !scope.isCurrent() || revision !== requestRevision) return;
        setAiModels(models || []);
        setPoolDefaults(defaults || {});
      } catch (error) {
        if (!disposed && scope.isCurrent()) log.warn('Failed to refresh model pool', { error });
      }
    };
    const unsubscribe = configManager.onConfigChange(path => {
      if (!path || path === 'ai' || path.startsWith('ai.models') || path.startsWith('ai.default_models')) {
        void refreshPool();
      }
    });
    return () => { disposed = true; unsubscribe(); };
  }, [modelDiscoverySurface]);

  /**
   * Newly quick-added OpenAI-compatible drafts probe the endpoint once so the
   * draft carries real `supported_reasoning_efforts` + `reasoning_off_strategy`
   * when the user saves. Failures stay silent: the Reasoning settings panel
   * keeps its manual probe button.
   */
  const queueDraftReasoningProbes = (createdDrafts: SelectedModelDraft[]) => {
    if (createdDrafts.length === 0) return;
    const discoveryConfig = editingConfig ? buildModelDiscoveryConfig(editingConfig) : null;
    if (!discoveryConfig) return;
    const format = (discoveryConfig.provider || 'openai').trim();
    // DeepSeek, vLLM, OpenRouter and friends speak the OpenAI wire format;
    // Anthropic and Gemini have their own capability surfaces.
    const probeable = format === 'openai' || format === 'responses';
    if (!probeable) return;
    for (const draft of createdDrafts) {
      void aiApi.probeModelReasoningCapabilities({
        base_url: discoveryConfig.base_url,
        api_key: discoveryConfig.api_key,
        format,
        model_id: draft.modelName,
        custom_headers: discoveryConfig.custom_headers,
      }).then(result => {
        const efforts = result.supported_reasoning_efforts ?? [];
        if (efforts.length === 0) return;
        setSelectedModelDrafts(current => current.map(item => {
          if (modelNameLookupKey(item.modelName) !== modelNameLookupKey(draft.modelName)) return item;
          if (item.reasoning.supported_reasoning_efforts?.length) return item;
          return {
            ...item,
            reasoning: {
              ...item.reasoning,
              supported_reasoning_efforts: [...efforts],
              ...(result.reasoning_off_strategy
                ? { reasoning_off_strategy: result.reasoning_off_strategy as ReasoningConfig['reasoning_off_strategy'] }
                : {}),
            },
          };
        }));
      }).catch(() => {
        // Probe is best-effort; the Reasoning settings panel still allows manual probing.
      });
    }
  };

  const syncSelectedModelDrafts = (
    modelNames: string[],
    baseConfig?: Partial<AIModelConfigType>,
    singleSelection = false
  ) => {
    const nextModelNames = normalizeProviderModelNameList(
      modelNames,
      singleSelection
    );

    const pinnedRowId =
      singleSelection && baseConfig?.id ? String(baseConfig.id) : undefined;

    setSelectedModelDrafts(prevDrafts => {
      const createdDrafts: SelectedModelDraft[] = [];
      const nextDrafts = nextModelNames.map(modelName => {
        const lookupKey = modelNameLookupKey(modelName);
        const existingDraft = prevDrafts.find(
          draft => modelNameLookupKey(draft.modelName) === lookupKey
        );

        if (existingDraft) {
          const configId = pinnedRowId ?? existingDraft.configId;
          return {
            ...existingDraft,
            modelName,
            configId,
            key: existingDraft.key,
          };
        }

        const draftBaseConfig = baseConfig
          ? { ...baseConfig, max_tokens: undefined }
          : undefined;

        const catalogContextWindow = resolveCatalogContextWindow(
          modelCatalog?.provider_catalog,
          selectedProviderId,
          modelName,
        );
        // Remote /v1/models and models.dev provide the model's detected maximum
        // context window; new model drafts default to 200K (or the smaller
        // detected maximum) so users opt into longer context intentionally.
        const fetchedModel = remoteModelOptions.find(model => model.id === modelName);
        const detectedMaxContext = normalizePositiveContextTokens(fetchedModel?.context_window)
          ?? normalizePositiveContextTokens(catalogContextWindow)
          ?? readDetectedMaxContextFromMetadata(baseConfig?.metadata);
        const initialContextWindow = pinnedRowId && normalizePositiveContextTokens(baseConfig?.context_window)
          ? normalizePositiveContextTokens(baseConfig?.context_window)!
          : resolveDefaultModelContextWindow(detectedMaxContext);
        const draft = createModelDraft(modelName, draftBaseConfig, {
          configId: pinnedRowId,
          contextWindow: initialContextWindow,
          detectedMaxContext,
          // New selections start as multimodal; existing model edits retain their category.
          category: pinnedRowId ? (baseConfig?.category ?? 'general_chat') : 'multimodal',
        });
        createdDrafts.push(draft);
        return draft;
      });
      queueDraftReasoningProbes(createdDrafts);
      return nextDrafts;
    });

    setEditingConfig(prev => {
      if (!prev) return prev;

      const nextPrimaryModel = nextModelNames[0] || '';
      const providerName = currentTemplate?.name || prev.name || '';
      const oldAutoName = prev.model_name ? `${providerName} - ${prev.model_name}` : '';
      const isAutoGenerated = !prev.name || prev.name === oldAutoName || prev.name === providerName;

      return {
        ...prev,
        model_name: nextPrimaryModel,
        request_url: resolveRequestUrl(
          prev.base_url || currentTemplate?.baseUrl || '',
          prev.provider || currentTemplate?.format || 'openai',
          nextPrimaryModel
        ),
        name: isAutoGenerated ? providerName : prev.name
      };
    });
  };

  const updateModelDraft = (draftKey: string, updates: Partial<SelectedModelDraft>) => {
    setSelectedModelDrafts(prevDrafts => prevDrafts.map(draft => (
      draft.key === draftKey ? { ...draft, ...updates } : draft
    )));
  };

  const resolveDraftCatalogEntry = (draft: SelectedModelDraft) => (
    modelCatalog?.models.find(model => (
      model.id === draft.configId
      || model.id === editingConfig?.id
      || (
        model.model_name === draft.modelName
        && model.provider === (editingConfig?.provider || 'openai')
        && model.base_url === editingConfig?.base_url
      )
    ))
  );

  const resolveDraftReasoningProjection = (draft: SelectedModelDraft) => {
    const snapshot = draft.reasoningProjectionSnapshot;
    if (snapshot && reasoningCatalogBindingsEqual(draft.reasoning.catalog, snapshot.catalog)) {
      return snapshot.projection ?? undefined;
    }
    if (reasoningCatalogBindingsEqual(draft.reasoning.catalog, draft.reasoningProjectionCatalog)) {
      return resolveDraftCatalogEntry(draft)?.reasoning;
    }
    return undefined;
  };

  const openModelPanel = (draft: SelectedModelDraft) => {
    modelPanelInitialRef.current = {
      draft,
      advancedOpen: showAdvancedSettings,
    };
    setModelPanelDraftKey(draft.key);
    setShowModelValidation(false);
    const settings = draft.requestSettings;
    setShowAdvancedSettings(
      !!settings.responses || !!settings.responses_defaults
      || !!settings.skip_ssl_verify
      || settings.custom_request_body_mode === 'trim'
      || !!settings.custom_request_body?.trim()
      || settings.max_images_per_request !== undefined
      || Object.keys(settings.custom_headers || {}).length > 0,
    );
  };

  const returnToProviderEditor = () => {
    returnModelFocusKeyRef.current = modelPanelDraftKey;
    setShowAdvancedSettings(modelPanelInitialRef.current?.advancedOpen ?? false);
    setModelPanelDraftKey(null);
    modelPanelInitialRef.current = null;
    setShowModelValidation(false);
  };

  const finishModelPanel = () => {
    if (!modelPanelDraft) return;
    setShowModelValidation(true);
    const modelName = modelPanelDraft.modelName.trim();
    if (!modelName) {
      notification.warning(t('messages.missingFields', { fields: t('form.modelName') }));
      return;
    }
    if (selectedModelDrafts.some(draft => draft.key !== modelPanelDraft.key
      && modelNameLookupKey(draft.modelName) === modelNameLookupKey(modelName))) {
      notification.warning(t('messages.duplicateModelNameUnderProvider'));
      return;
    }
    if (modelPanelDraft.contextWindow < 32000) {
      notification.warning(t('messages.contextWindowTooSmall'));
      return;
    }
    updateModelDraft(modelPanelDraft.key, { modelName });
    returnToProviderEditor();
  };

  const cancelModelPanel = () => {
    const initial = modelPanelInitialRef.current;
    if (initial && initial.draft.key === modelPanelDraftKey) {
      updateModelDraft(initial.draft.key, initial.draft);
    }
    returnToProviderEditor();
  };

  const removeSelectedModelDraft = (modelName: string) => {
    const remainingModelNames = selectedModelDrafts
      .filter(draft => draft.modelName !== modelName)
      .map(draft => draft.modelName);

    syncSelectedModelDrafts(remainingModelNames, editingConfig || undefined, !!editingConfig?.id);
  };

  const startManualModelDraft = () => {
    setModelPickerOpen(false);
    setManualModelInput('');
    manualModelInputActiveRef.current = true;
    setIsAddingCustomModel(true);
  };

  const cancelManualModelDraft = () => {
    manualModelInputActiveRef.current = false;
    setIsAddingCustomModel(false);
    setManualModelInput('');
  };

  const addManualModelDraft = () => {
    if (!manualModelInputActiveRef.current || isEditorSaving) return;
    // Enter unmounts the input and may also trigger blur; apply the draft only once.
    cancelManualModelDraft();
    const trimmedModelName = manualModelInput.trim();
    if (!trimmedModelName) return;

    const alreadyInDrafts = selectedModelDrafts.some(
      draft => modelNameLookupKey(draft.modelName) === modelNameLookupKey(trimmedModelName)
    );

    if (alreadyInDrafts) {
      notification.info(t('providerSelection.modelAlreadyInList'));
      return;
    }

    const nextModelNames = editingConfig?.id
      ? [trimmedModelName]
      : uniqModelNames([
        ...selectedModelDrafts.map(draft => draft.modelName),
        trimmedModelName,
      ]);

    syncSelectedModelDrafts(nextModelNames, editingConfig || undefined, !!editingConfig?.id);
  };

  const requestEditorOpen = useCallback((targetKey: string, open: () => void) => {
    const matchesSuspendedDraft = editingTargetKey === targetKey
      || (targetKey === 'new-provider' && editingTargetKey?.startsWith('new-provider:'));
    if (!isEditing && editingConfig && editingModalHasUnsavedChanges) {
      if (matchesSuspendedDraft) {
        setShowProviderManager(false);
        setShowSubscriptionManager(false);
        setIsEditing(true);
        return;
      }
      pendingEditorOpenRef.current = { open };
      setDraftConflictConfirmOpen(true);
      return;
    }
    resetEditorPanels();
    open();
  }, [editingConfig, editingModalHasUnsavedChanges, editingTargetKey, isEditing, resetEditorPanels]);

  const handleCreateNew = () => {
    requestEditorOpen('new-provider', () => {
      setShowProviderManager(false);
      resetRemoteModelDiscovery();
      setSelectedModelDrafts([]);
      setEditingProviderModelIds(new Set());
      setManualModelInput('');
      setShowApiKey(false);
      setSelectedProviderId(null);
      setProviderQuery('');
      setShowAllProviders(false);
      setEditingTargetKey(null);
      setCreationMode('selection');
    });
  };

  const handleImportFromSubscription = useCallback((
    account: SubscriptionAccount,
    accountId: string = account.provider,
  ) => {
    const targetKey = `new-provider:subscription:${account.provider}:${accountId}`;
    requestEditorOpen(targetKey, () => {
      setShowSubscriptionManager(false);
      resetRemoteModelDiscovery();
      setManualModelInput('');
      setShowApiKey(false);
      setSelectedProviderId(null);
      setEditingTargetKey(targetKey);
      initializeNewProvider({
        name: subscriptionConnectionName(account),
        provider: account.suggested_format,
        base_url: account.provider === 'opencode' ? 'https://opencode.ai/zen/v1' : account.suggested_base_url,
        // Leave request_url + model_name empty so the user must pick a model
        // from the live list. We never inject a hard-coded default slug.
        request_url: '',
        api_key: '',
        model_name: '',
        enabled: true,
        context_window: NEW_MODEL_CONTEXT_WINDOW_TOKENS,
        category: 'multimodal',
        capabilities: getCapabilitiesByCategory('multimodal'),
        recommended_for: [],
        metadata: {},
        inline_think_in_text: true,
        auth: {
          type: 'subscription',
          provider: account.provider,
          ...(accountId !== account.provider ? { account_id: accountId } : {}),
        },
      });
      setSelectedModelDrafts([]);
      setEditingProviderModelIds(new Set());
      setShowAdvancedSettings(false);
      setCreationMode('form');
      setIsEditing(true);
    });
  }, [initializeNewProvider, requestEditorOpen, resetRemoteModelDiscovery, subscriptionConnectionName]);

  const handleSelectProvider = (providerId: string) => {
    const template = providerTemplates[providerId];
    if (!template) return;
    resetRemoteModelDiscovery();
    setManualModelInput('');
    setShowApiKey(false);
    setSelectedProviderId(providerId);
    setEditingTargetKey(`new-provider:${providerId}`);

    // Dynamically get translated name
    const providerName = t(`providers.${template.id}.name`);

    initializeNewProvider({
      name: providerName,
      base_url: template.baseUrl,
      request_url: '',
      // Magpie accepts an app identity as the key on loopback. A remote
      // gateway requires the user's gateway key in its place.
      api_key: providerId === 'magpie' ? 'magpie-openbitfun' : '',
      model_name: '',
      provider: template.format,
      enabled: true,
      context_window: NEW_MODEL_CONTEXT_WINDOW_TOKENS,
      category: 'multimodal',
      capabilities: getCapabilitiesByCategory('multimodal'),
      recommended_for: [],
      metadata: providerId === 'magpie' ? { model_source: 'magpie' } : {},
      inline_think_in_text: true,
    });
    // Provider templates supply available choices, never an implicit selection.
    setSelectedModelDrafts([]);
    setEditingProviderModelIds(new Set());
    setShowAdvancedSettings(false);
    setCreationMode('form');
    setIsEditing(true);
  };

  const handleSelectCustom = () => {
    resetRemoteModelDiscovery();
    setManualModelInput('');
    setEditingProviderModelIds(new Set());
    setShowApiKey(false);
    setSelectedProviderId(null);
    setEditingTargetKey('new-provider:custom');
    initializeNewProvider({
      name: '',
      base_url: '',
      request_url: '',
      api_key: '',
      model_name: '',
      provider: 'openai',
      enabled: true,
      context_window: NEW_MODEL_CONTEXT_WINDOW_TOKENS,
      category: 'multimodal',
      capabilities: getCapabilitiesByCategory('multimodal'),
      recommended_for: [],
      metadata: {},
      inline_think_in_text: true,
    });
    setSelectedModelDrafts([]);
    setShowAdvancedSettings(false);
    setCreationMode('form');
    setIsEditing(true);
  };

  const handleEditProvider = (config: AIModelConfigType) => {
    const providerName = getProviderDisplayName(config);
    const providerGroupKey = getProviderGroupKey(config);
    const targetKey = `provider:${providerGroupKey}`;
    requestEditorOpen(targetKey, () => {
      editingModelsSnapshotRef.current = structuredClone(aiModels);
      setShowProviderManager(false);
      resetRemoteModelDiscovery();
      setManualModelInput('');
      setShowApiKey(false);

      const configuredProviderModels = aiModels
        .filter(model => getProviderGroupKey(model) === providerGroupKey)
        .sort((a, b) => a.model_name.localeCompare(b.model_name));
      const providerTemplateId = getProviderTemplateId(config);
      setEditingProviderModelIds(new Set(
        configuredProviderModels
          .map(model => model.id)
          .filter((id): id is string => !!id)
      ));
      setSelectedProviderId(providerTemplateId || null);
      setEditingTargetKey(targetKey);
      setEditingConfig({
        name: providerName,
        base_url: config.base_url,
        request_url: resolveRequestUrl(config.base_url, config.provider || 'openai'),
        api_key: config.api_key || '',
        model_name: '',
        provider: config.provider,
        enabled: true,
        context_window: config.context_window || NEW_MODEL_CONTEXT_WINDOW_TOKENS,
        max_tokens: config.max_tokens,
        category: config.category || 'general_chat',
        capabilities: config.capabilities || getCapabilitiesByCategory(config.category || 'general_chat'),
        recommended_for: config.recommended_for || [],
        metadata: config.metadata || {},
        inline_think_in_text: config.inline_think_in_text ?? true,
        custom_headers: config.custom_headers,
        custom_headers_mode: config.custom_headers_mode,
        skip_ssl_verify: config.skip_ssl_verify ?? false,
        custom_request_body: config.custom_request_body,
        custom_request_body_mode: config.custom_request_body_mode,
        responses_defaults: config.responses_defaults,
        auth: config.auth || { type: 'api_key' },
      });
      if (subscriptionProviderOf(config.auth)) void refreshSubscriptionAccounts();
      setSelectedModelDrafts(createDraftsFromConfigs(configuredProviderModels));
      setShowAdvancedSettings(
        !!config.skip_ssl_verify ||
        config.custom_request_body_mode === 'trim' ||
        (!!config.custom_request_body && config.custom_request_body.trim() !== '') ||
        configuredProviderModels.some(model => model.max_images_per_request !== undefined) ||
        (!!config.custom_headers && Object.keys(config.custom_headers).length > 0)
      );
      setCreationMode('form');
      setIsEditing(true);
    });
  };

  const handleEdit = (config: AIModelConfigType) => {
    const targetKey = `model:${config.id || `${config.provider}:${config.base_url}:${config.model_name}`}`;
    requestEditorOpen(targetKey, () => {
      editingModelsSnapshotRef.current = structuredClone(aiModels);
      setShowProviderManager(false);
      resetRemoteModelDiscovery();
      setManualModelInput('');
      setEditingProviderModelIds(new Set());
      setShowApiKey(false);
      setEditingTargetKey(targetKey);
      setEditingConfig({ ...config, name: getProviderDisplayName(config) });
      setSelectedModelDrafts([
        createModelDraft(config.model_name, config, {
          contextWindow: config.context_window || NEW_MODEL_CONTEXT_WINDOW_TOKENS,
          detectedMaxContext: readDetectedMaxContextFromMetadata(config.metadata),
          maxTokens: config.max_tokens,
          reasoning: canonicalReasoningConfig(config),
        })
      ]);

      const hasCustomHeaders = !!config.custom_headers && Object.keys(config.custom_headers).length > 0;
      const hasCustomBody = !!config.custom_request_body && config.custom_request_body.trim() !== '';
      setShowAdvancedSettings(
        hasCustomHeaders ||
        hasCustomBody ||
        config.custom_request_body_mode === 'trim' ||
        !!config.skip_ssl_verify ||
        config.max_images_per_request !== undefined
      );
      setIsEditing(true);
    });
  };

  const runConfigConnectionTest = useCallback(async (config: AIModelConfigType) => {
    const configId = config.id;
    if (!configId || !connectionTestSupported) return;

    const scope = getActiveSurfaceScope();
    const signature = stableJson([scope.key('model-connection-test'), config]);
    const activeTest = activeConnectionTestsRef.current[configId];
    if (activeTest?.signature === signature) return;

    const token = Symbol(configId);
    activeConnectionTestsRef.current[configId] = { token, signature };
    setTestingConfigs(previous => ({ ...previous, [configId]: true }));
    setTestResults(previous => ({ ...previous, [configId]: null }));

    try {
      const result = await aiApi.testAIConfigConnection(config);
      if (!scope.isCurrent() || activeConnectionTestsRef.current[configId]?.token !== token) return;

      const baseMessage = result.success ? t('messages.testSuccess') : t('messages.testFailed');
      let message = baseMessage + (result.response_time_ms ? ` (${result.response_time_ms}ms)` : '');
      const localizedMessage = translateConnectionTestMessage(result.message_code, t);

      if (localizedMessage) {
        message += `\n${localizedMessage}`;
      }
      if (result.error_details) {
        message += result.success
          ? `\n${result.error_details}`
          : `\n${t('messages.errorDetails')}: ${result.error_details}`;
      }

      setTestResults(previous => ({
        ...previous,
        [configId]: { success: result.success, message },
      }));
    } catch (error) {
      if (!scope.isCurrent() || activeConnectionTestsRef.current[configId]?.token !== token) return;
      const message = `${t('messages.testFailed')}\n${t('messages.errorDetails')}: ${error}`;
      setTestResults(previous => ({
        ...previous,
        [configId]: { success: false, message },
      }));
      log.warn('Model connection test failed', { configId, error });
    } finally {
      if (scope.isCurrent() && activeConnectionTestsRef.current[configId]?.token === token) {
        delete activeConnectionTestsRef.current[configId];
        setTestingConfigs(previous => ({ ...previous, [configId]: false }));
      }
    }
  }, [connectionTestSupported, t]);

  const handleSave = async (): Promise<boolean> => {
    if (editorSavingRef.current) return false;

    if (!editingConfig) return false;
    if (providerIdentityLocked && !configuredProvider) {
      notification.error(t('messages.providerRemoved'));
      return false;
    }
    // Persist the saved identity, including legacy API-key configs without auth.
    // Removing controls alone must not allow a retained draft to migrate a service.
    // Within the same subscription provider only the account selection may
    // change; the service itself stays locked.
    const savedAuth = configuredProvider?.auth || { type: 'api_key' as const };
    const savedProvider = subscriptionProviderOf(savedAuth);
    const providerConfig = configuredProvider ? {
      ...editingConfig,
      name: getProviderDisplayName(configuredProvider),
      auth: savedProvider && subscriptionProviderOf(editingConfig.auth) === savedProvider
        ? editingConfig.auth
        : savedAuth,
    } : editingConfig;
    setShowModelValidation(true);
    // Passive notifications wait for modal closure. Keep required-field
    // feedback in the editor, and do not queue a stale toast after correction.
    if (modelValidationMessage) return false;

    editorSavingRef.current = true;
    setIsEditorSaving(true);
    try {
      const providerName = providerConfig.name?.trim() || '';
      const baseUrl = providerConfig.base_url?.trim() || '';
      if (!hasHttpUrlScheme(baseUrl)) {
        notification.warning(t('messages.invalidBaseUrlScheme'));
        return false;
      }
      const draftsToSave = dedupeSelectedModelDraftsByModelName(selectedModelDrafts)
        .map(draft => ({ ...draft, modelName: draft.modelName.trim() }));
      if (draftsToSave.length !== selectedModelDrafts.length) {
        notification.warning(t('messages.duplicateModelNameUnderProvider'));
        return false;
      }
      if (draftsToSave.some(draft => draft.contextWindow < 32000)) {
        notification.warning(t('messages.contextWindowTooSmall'));
        return false;
      }
      const reasoningValidationResults = draftsToSave.map(draft => ({
        modelName: draft.modelName,
        reasoning: draft.reasoning,
        projectionCatalog: draft.reasoningProjectionCatalog,
        snapshotCatalog: draft.reasoningProjectionSnapshot?.catalog,
        generatedPresetIds: resolveDraftReasoningProjection(draft)?.presets
          ?.filter(preset => preset.source !== 'model_config')
          .map(preset => preset.id) ?? [],
      })).map(entry => ({
        ...entry,
        validationError: validateReasoningConfig(entry.reasoning, entry.generatedPresetIds),
      }));
      if (reasoningValidationResults.some(entry => entry.validationError !== null)) {
        notification.warning(t('messages.invalidReasoningPresets'));
        return false;
      }
      const existingProviderInstanceId = getProviderInstanceId(providerConfig);
      const isProviderGroupEdit = !providerConfig.id && editingProviderModelIds.size > 0;
      const providerInstanceId = existingProviderInstanceId || generateProviderInstanceId();
      const providerGroupModelIds = isProviderGroupEdit
        ? editingProviderModelIds
        : new Set<string>();
      const allocatedConfigIds = new Set(
        aiModels
          .map(model => model.id?.trim())
          .filter((id): id is string => Boolean(id))
      );
      let apiKeyModels = remoteModelOptions;
      const zenOAuth = isOpenCodeZenOAuth(providerConfig);
      const routeConfig = providerConfig;
      if (zenOAuth && apiKeyModels.length === 0) {
        const scope = getActiveSurfaceScope();
        const slot = selectedAccountIds(providerConfig.auth)[0] || 'opencode';
        const account = await aiApi.refreshSubscriptionAccountForSlot('opencode', slot);
        if (!scope.isCurrent()) return false;
        apiKeyModels = openCodeZenModels(account.api_offerings ?? []);
      }
      if (isOpenCodeApiKeyConfig(providerConfig) && apiKeyModels.length === 0) {
        const scope = getActiveSurfaceScope();
        const discoveryConfig = buildModelDiscoveryConfig(providerConfig);
        if (!discoveryConfig) throw new Error(t('providerSelection.fillApiKeyBeforeFetch'));
        apiKeyModels = await aiApi.listModelsByConfig(discoveryConfig);
        if (!scope.isCurrent()) return false;
      }
      const configsToSave: AIModelConfigType[] = draftsToSave.map((draft) => {
        const id = providerConfig.id
          || draft.configId
          || allocateModelConfigId(draft.modelName, allocatedConfigIds);
        allocatedConfigIds.add(id);
        const apiKeyRoute = resolveOpenCodeModelRoute(routeConfig, draft.modelName, apiKeyModels);
        if ((zenOAuth || isOpenCodeApiKeyConfig(routeConfig)) && !apiKeyRoute
          && apiKeyModels.some(model => model.id === draft.modelName.trim())) {
          throw new Error(t('providerSelection.modelRoutingUnavailable'));
        }
        const existingModel = isOpenCodeApiKeyConfig(providerConfig)
          ? aiModels.find(model => model.id === (draft.configId || providerConfig.id)
            && model.model_name === draft.modelName && model.base_url === baseUrl)
          : undefined;
        const format = apiKeyRoute?.format
          || (isOpenCodeApiKeyConfig(routeConfig) ? draft.manualRequestFormat : undefined)
          || existingModel?.provider || providerConfig.provider || 'openai';
        const modelBaseUrl = apiKeyRoute?.base_url || baseUrl;
        const existingSavedModel = aiModels.find(model => model.id === id);
        const detectedMaxContext = normalizePositiveContextTokens(
          apiKeyModels.find(model => model.id === draft.modelName)?.context_window,
        )
          ?? normalizePositiveContextTokens(draft.detectedMaxContext)
          ?? readDetectedMaxContextFromMetadata(existingSavedModel?.metadata)
          ?? normalizePositiveContextTokens(
            resolveCatalogContextWindow(
              modelCatalog?.provider_catalog,
              selectedProviderId,
              draft.modelName,
            ),
          );
        const baseMetadata: Record<string, unknown> = {
          ...(providerConfig.metadata || {}),
        };
        delete baseMetadata[DETECTED_MAX_CONTEXT_METADATA_KEY];
        const modelMetadata: Record<string, unknown> = {
          ...baseMetadata,
          [PROVIDER_INSTANCE_METADATA_KEY]: providerInstanceId,
          ...(detectedMaxContext
            ? { [DETECTED_MAX_CONTEXT_METADATA_KEY]: detectedMaxContext }
            : {}),
        };
        return {
          id,
          name: providerName,
          base_url: modelBaseUrl,
          request_url: apiKeyRoute?.request_url || resolveRequestUrl(
            modelBaseUrl,
            format,
            draft.modelName
          ),
          api_key: openCodeApiKey(providerConfig),
          model_name: draft.modelName,
          provider: format,
          enabled: providerConfig.enabled ?? true,
          context_window: draft.contextWindow,
          max_tokens: draft.maxTokens,
          category: resolveModelCategory(
            draft.modelName,
            draft.category,
            format
          ),
          capabilities: getCapabilitiesByCategory(
            resolveModelCategory(
              draft.modelName,
              draft.category,
              format
            )
          ),
          recommended_for: providerConfig.recommended_for || [],
          metadata: modelMetadata,
          reasoning: toPersistedReasoningConfig(draft.reasoning),
          ...(draft.reasoning?.supported_reasoning_efforts?.length
            ? { supported_reasoning_efforts: draft.reasoning.supported_reasoning_efforts }
            : {}),
          ...(draft.reasoning?.reasoning_off_strategy
            ? { reasoning_off_strategy: draft.reasoning.reasoning_off_strategy }
            : {}),
          ...prepareModelEditorRequestSettingsForSave(draft.requestSettings),
          auth: providerConfig.auth || { type: 'api_key' },
          channel_routing: normalizeChannelRouting(draft.channelRouting),
        };
      });
      if (!canEditResponses && configsToSave.some(config => {
        const existing = aiModels.find(model => model.id === config.id);
        return stableJson([config.responses, config.responses_defaults]) !== stableJson([existing?.responses, existing?.responses_defaults]);
      })) {
        notification.warning(t('advancedSettings.responses.unsupported'));
        return false;
      }
      let previousModelsBeforeSave: AIModelConfigType[] = [];
      const updatedModels = await configManager.updateConfig<AIModelConfigType[]>('ai.models', current => {
        previousModelsBeforeSave = current;
        if (providerConfig.id) {
          if (!current.some(model => model.id === providerConfig.id)) {
            throw new Error('The model was removed while it was being edited');
          }
          return current.map(model => model.id === providerConfig.id
            ? { ...model, ...preserveModelAnnotations(model, configsToSave[0], draftsToSave[0].userTags) }
            : model);
        }
        if (isProviderGroupEdit) {
          // Models dropped from this provider leave every backup route too.
          const keptIds = new Set(configsToSave.map(config => config.id));
          const removedIds = new Set([...providerGroupModelIds].filter(id => !keptIds.has(id)));
          return pruneChannelReferences([
            ...current.filter(model => !providerGroupModelIds.has(model.id || '')),
            ...configsToSave.map((config, index) => preserveModelAnnotations(
              current.find(model => model.id === config.id), config, draftsToSave[index].userTags,
            )),
          ], removedIds);
        }
        return [...current, ...configsToSave.map((config, index) => (
          preserveModelAnnotations(undefined, config, draftsToSave[index].userTags)
        ))];
      }, providerIdentityLocked ? { expectedValue: editingModelsSnapshotRef.current } : undefined);
      const configsToAutoTest = configsNeedingAutoTest(
        previousModelsBeforeSave,
        configsToSave,
        isProviderGroupEdit
      );
      setAiModels(updatedModels);
      // The host reconciles default selectors using model capabilities.

      setIsEditing(false);
      setEditingConfig(null);
      setCreationMode(null);
      setSelectedProviderId(null);
      setEditingProviderModelIds(new Set());
      setSelectedModelDrafts([]);
      resetEditorPanels();
      setEditingTargetKey(null);
      setDraftCloseConfirmOpen(false);
      setDraftConflictConfirmOpen(false);

      const autoTestConfigIds = configsToAutoTest.map(config => config.id).filter((id): id is string => !!id);
      if (connectionTestSupported && autoTestConfigIds.length > 0) {
        setExpandedIds(prev => new Set([...prev, ...autoTestConfigIds]));
      }

      if (connectionTestSupported) {
        void (async () => {
          for (const config of configsToAutoTest) {
            await runConfigConnectionTest(config);
          }
        })();
      } else if (configsToAutoTest.length > 0) {
        notification.info(t('messages.testUnsupportedOnHost'));
      }
      return true;
    } catch (error) {
      log.error('Failed to save config', error);
      notification.error(t(error instanceof ConfigConflictError ? 'messages.configChanged' : 'messages.saveFailed'));
      return false;
    } finally {
      editorSavingRef.current = false;
      setIsEditorSaving(false);
    }
  };

  const finishSubscriptionManagement = () => {
    if (loggingInProvider) return;
    returnSubscriptionFocusRef.current = true;
    setManagingSubscriptionProvider(null);
  };

  const closeEditingModal = () => {
    resetRemoteModelDiscovery();
    resetEditorPanels();
    setSelectedModelDrafts([]);
    setEditingProviderModelIds(new Set());
    setManualModelInput('');
    setShowApiKey(false);
    setIsEditing(false);
    setEditingConfig(null);
    setCreationMode(null);
    setSelectedProviderId(null);
    setEditingTargetKey(null);
    setProviderQuery('');
    setShowAllProviders(false);
    setDraftCloseConfirmOpen(false);
    setDraftConflictConfirmOpen(false);
    pendingEditorOpenRef.current = null;
  };

  const inspectModelReferenceCount = async (modelIds: string[]): Promise<number> => {
    const [defaultModels, taskModels, agentModelDefaults, btwDefaults] = await Promise.all([
      configManager.getConfig<unknown>('ai.default_models'),
      configManager.getConfig<unknown>('ai.task_models'),
      configManager.getConfig<unknown>(modelSelectionsConfigPath()),
      supportsBtwModelDefaults() ? configManager.getConfig<unknown>('ai.btw') : undefined,
    ]);
    const ids = new Set(modelIds);
    return [defaultModels, taskModels, agentModelDefaults, btwDefaults]
      .reduce<number>((count, value) => count + countModelConfigReferences(value, ids), 0);
  };

  const requestDelete = async (config: AIModelConfigType, trigger?: HTMLElement) => {
    const anchor = captureConfirmationAnchor(trigger);
    if (!config.id) return;
    try {
      const referenceCount = await inspectModelReferenceCount([config.id]);
      setDeleteAnchor(anchor);
      setDeleteRequest({ kind: 'model', config, modelIds: [config.id], referenceCount });
    } catch (error) {
      log.error('Failed to inspect model references before deletion', { configId: config.id, error });
      notification.error(t('messages.referenceCheckFailed'));
    }
  };

  const requestProviderDelete = async (group: ProviderGroup) => {
    const modelIds = group.models
      .map(model => model.id)
      .filter((id): id is string => !!id);
    try {
      const referenceCount = await inspectModelReferenceCount(modelIds);
      setDeleteRequest({
        kind: 'provider',
        groupKey: group.key,
        providerName: group.providerName,
        modelIds,
        modelCount: group.models.length,
        referenceCount,
        discardsRetainedDraft: editingModalHasUnsavedChanges
          && editingTargetKey === `provider:${group.key}`,
      });
    } catch (error) {
      log.error('Failed to inspect provider model references before deletion', {
        providerGroupKey: group.key,
        error,
      });
      notification.error(t('messages.providerReferenceCheckFailed'));
    }
  };

  const handleDelete = async () => {
    const request = deleteRequest;
    if (!request) return;
    let deletedModelIds = request.modelIds;
    try {
      const updatedModels = await configManager.updateConfig<AIModelConfigType[]>(
        'ai.models',
        (current) => {
          if (request.kind === 'provider') {
            const result = removeProviderModelConfigs(current, request.groupKey);
            deletedModelIds = result.removed
              .map(model => model.id)
              .filter((id): id is string => !!id);
            return pruneChannelReferences(result.remaining, new Set(deletedModelIds));
          }
          return pruneChannelReferences(
            current.filter(model => model.id !== request.config.id),
            new Set(request.config.id ? [request.config.id] : []),
          );
        },
      );
      const deletedIdSet = new Set(deletedModelIds);
      deletedIdSet.forEach(id => {
        delete activeConnectionTestsRef.current[id];
      });
      setTestingConfigs(current => Object.fromEntries(
        Object.entries(current).filter(([id]) => !deletedIdSet.has(id)),
      ));
      setTestResults(current => Object.fromEntries(
        Object.entries(current).filter(([id]) => !deletedIdSet.has(id)),
      ));
      setExpandedIds(current => new Set([...current].filter(id => !deletedIdSet.has(id))));
      if (request.kind === 'provider') {
        setExpandedProviderGroupKeys(current => {
          const next = new Set(current);
          next.delete(request.groupKey);
          return next;
        });
        if (editingTargetKey === `provider:${request.groupKey}`) {
          closeEditingModal();
        }
      } else if (editingTargetKey === `model:${request.config.id}`) {
        closeEditingModal();
      }
      setAiModels(updatedModels);
      setDeleteRequest(null);
      notification.success(t(
        request.kind === 'provider'
          ? 'messages.providerDeleteSuccess'
          : 'messages.deleteSuccess',
      ));
    } catch (error) {
      log.error(
        request.kind === 'provider' ? 'Failed to delete provider config' : 'Failed to delete model config',
        request.kind === 'provider'
          ? { providerGroupKey: request.groupKey, error }
          : { configId: request.config.id, error },
      );
      notification.error(t(
        request.kind === 'provider'
          ? 'messages.providerDeleteFailed'
          : 'messages.deleteFailed',
      ));
    }
  };

  const toggleExpanded = (id: string) => {
    setExpandedIds(prev => {
      const next = new Set(prev);
      if (next.has(id)) {
        next.delete(id);
      } else {
        next.add(id);
      }
      return next;
    });
  };

  const handleTest = async (config: AIModelConfigType) => {
    await runConfigConnectionTest(config);
  };

  const handleToggleEnabled = async (config: AIModelConfigType, enabled: boolean) => {
    if (!config.id) return;

    try {
      const updatedModels = await configManager.updateConfig<AIModelConfigType[]>(
        'ai.models', current => current.map(model => model.id === config.id ? { ...model, enabled } : model)
      );
      setAiModels(updatedModels);
    } catch (error) {
      log.error('Failed to toggle model status', { configId: config.id, enabled, error });
      notification.error(t('messages.saveFailed'));
    }
  };

  const preserveEditingDraftAndClose = () => {
    setDraftCloseConfirmOpen(false);
    setIsEditing(false);
  };

  const discardEditingDraftAndClose = () => {
    const returnToProviderSelection = editingTargetKey?.startsWith('new-provider:')
      && !editingTargetKey.startsWith('new-provider:subscription:');
    closeEditingModal();
    if (returnToProviderSelection) {
      returnProviderFocusIdRef.current = selectedProviderId || 'custom';
      setCreationMode('selection');
      setProviderQuery(providerQuery);
      setShowAllProviders(showAllProviders);
    }
  };

  const requestCloseEditingModal = () => {
    if (editorSavingRef.current) return;
    if (editingModalHasUnsavedChanges) {
      setDraftCloseConfirmOpen(true);
      return;
    }
    discardEditingDraftAndClose();
  };

  const continueEditingCurrentDraft = () => {
    pendingEditorOpenRef.current = null;
    setDraftConflictConfirmOpen(false);
    setShowProviderManager(false);
    setShowSubscriptionManager(false);
    setIsEditing(true);
  };

  const discardDraftBeforeOpeningPendingEditor = () => {
    const pending = pendingEditorOpenRef.current;
    closeEditingModal();
    pending?.open();
  };

  const cancelPendingEditorOpen = () => {
    pendingEditorOpenRef.current = null;
    setDraftConflictConfirmOpen(false);
  };

  useSettingsDraft({
    id: 'model-provider-editor',
    pageId: 'ai.models',
    label: editingConfig?.id
      ? t('editModel')
      : getProviderInstanceId(editingConfig)
        ? t('editProvider')
        : t('newProvider'),
    dirty: editingConfig !== null && editingModalHasUnsavedChanges,
    saving: isEditorSaving,
    save: handleSave,
    discard: closeEditingModal,
  });

  const hasSuspendedEditorDraft = !isEditing
    && editingConfig !== null
    && editingModalHasUnsavedChanges;

  const providerGroups = useMemo<ProviderGroup[]>(() => {
    const grouped = groupModelConfigsByProvider(aiModels);

    return Array.from(grouped.values()).sort((a, b) => {
      const indexA = a.providerId ? providerOrder.indexOf(a.providerId) : -1;
      const indexB = b.providerId ? providerOrder.indexOf(b.providerId) : -1;

      if (indexA !== indexB) {
        return (indexA === -1 ? 999 : indexA) - (indexB === -1 ? 999 : indexB);
      }

      return a.providerName.localeCompare(b.providerName);
    });
  }, [aiModels, providerOrder]);

  const apiProviderGroups = useMemo(
    () => providerGroups.filter(group => !subscriptionProviderOf(group.models[0].auth) && !isMagpieModel(group.models[0])),
    [providerGroups],
  );
  const subscriptionProviderGroups = useMemo(() => (
    providerGroups
      .filter(group => !!subscriptionProviderOf(group.models[0].auth))
      .map(group => {
        const accountLabels = availableSubscriptionAccounts
          .filter(({ account, accountId }) => modelsUsingSubscriptionAccount(group.models, account.provider, accountId).length > 0)
          .map(({ account, accountId, enabled }) => subscriptionAccountDescriptor(account, accountId, enabled));
        return { ...group, label: [group.providerName, ...accountLabels].join(' · ') };
      })
  ), [availableSubscriptionAccounts, providerGroups, subscriptionAccountDescriptor]);
  // One ZCode account must not read as two imported services just because both
  // of its regions, or two of its slots, own models.
  const subscriptionServiceCount = useMemo(() => countSubscriptionServices(subscriptionProviderGroups.flatMap(group => (
    group.models
      .map(model => subscriptionProviderOf(model.auth))
      .filter((provider): provider is SubscriptionProvider => provider !== undefined)
  ))), [subscriptionProviderGroups]);
  const editingProviderGroup = useMemo(
    () => providerGroups.find(group => editingTargetKey === `provider:${group.key}`),
    [editingTargetKey, providerGroups],
  );
  const unconfiguredSubscriptionAccounts = useMemo(() => availableSubscriptionAccounts.filter(({ account, accountId }) => (
    !modelsUsingSubscriptionAccount(aiModels, account.provider, accountId).length
  )), [aiModels, availableSubscriptionAccounts]);

  const toggleProviderGroup = (groupKey: string) => {
    setExpandedProviderGroupKeys(previous => {
      const next = new Set(previous);
      if (next.has(groupKey)) {
        next.delete(groupKey);
      } else {
        next.add(groupKey);
      }
      return next;
    });
  };

  // The slot badges are projections of the existing selectors, not a second
  // set of defaults stored with each model's descriptive tags.
  const poolRoles = useMemo(() => [
    { modelId: poolDefaults.primary, label: tDefault('core.primary.label') },
    { modelId: poolDefaults.fast, label: tDefault('core.fast.label') },
    { modelId: poolDefaults.economy, label: tDefault('core.economy.label') },
    { modelId: poolDefaults.image_understanding, label: tDefault('optional.capabilities.image_understanding.label') },
  ], [poolDefaults, tDefault]);

  const importedSubscriptions = useMemo(() => {
    const providers = new Set<SubscriptionProvider>();
    aiModels.forEach(model => {
      const provider = subscriptionProviderOf(model.auth);
      if (provider) providers.add(provider);
    });
    return [...providers].map(provider => ({
      provider,
      label: (() => {
        const account = subscriptionAccounts.find(account => account.provider === provider);
        return account ? subscriptionConnectionName(account) : t(`subscriptionAuth.options.${provider}`);
      })(),
    }));
  }, [aiModels, subscriptionAccounts, subscriptionConnectionName, t]);
  const poolProviderOptions = useMemo(() => {
    const providers = new Map<string, string>();
    aiModels.forEach(model => {
      const auth = model.auth;
      const authProvider = subscriptionProviderOf(auth);
      const label = authProvider
        ? importedSubscriptions.find(item => item.provider === authProvider)?.label
        : undefined;
      providers.set(getPoolProviderKey(model), label || getProviderDisplayName(model));
    });
    return [...providers].map(([value, label]) => ({ value, label }))
      .sort((a, b) => a.label.localeCompare(b.label));
  }, [aiModels, importedSubscriptions]);
  const subscriptionModelCount = useMemo(
    () => aiModels.filter(model => !!subscriptionProviderOf(model.auth)).length,
    [aiModels],
  );
  const visiblePoolModels = useMemo(() => {
    const query = poolQuery.trim().toLowerCase();
    const priority = (model: AIModelConfigType) => (
      model.id === poolDefaults.primary ? 0 : model.id === poolDefaults.fast ? 1 : 2
    );
    return aiModels.filter(model => {
      if (poolCapability && !getEffectiveModelCapabilities(model).includes(poolCapability)) return false;
      if (poolProvider && getPoolProviderKey(model) !== poolProvider) return false;
      const labels = poolRoles.filter(role => role.modelId && role.modelId === model.id).map(role => role.label);
      return !query || [model.model_name, getProviderDisplayName(model), ...labels, ...getModelTags(model)]
        .join(' ').toLowerCase().includes(query);
    }).sort((a, b) => priority(a) - priority(b));
  }, [aiModels, poolQuery, poolCapability, poolProvider, poolRoles, poolDefaults]);

  const poolCardActionsRef = React.useRef<ModelPoolGridActions>({
    onEdit: handleEdit,
    onTest: config => { void handleTest(config); },
    onDelete: (config, trigger) => { void requestDelete(config, trigger); },
    onToggleEnabled: (config, enabled) => { void handleToggleEnabled(config, enabled); },
  });
  poolCardActionsRef.current.onEdit = handleEdit;
  poolCardActionsRef.current.onTest = config => { void handleTest(config); };
  poolCardActionsRef.current.onDelete = (config, trigger) => { void requestDelete(config, trigger); };
  poolCardActionsRef.current.onToggleEnabled = (config, enabled) => { void handleToggleEnabled(config, enabled); };

  const editingBaseUrl = editingConfig?.base_url || '';
  const editingProviderFormat = editingConfig?.provider || '';
  const editingSubscriptionProvider = subscriptionProviderOf(editingConfig?.auth);
  const catalogProvider = useMemo(
    () => selectedProviderId
      ? modelCatalog?.provider_catalog?.providers.find(provider => provider.id === selectedProviderId)
      : undefined,
    [modelCatalog?.provider_catalog, selectedProviderId],
  );
  const selectedEndpointId = useMemo(() => {
    if (!catalogProvider) return undefined;
    const normalizedEditingBaseUrl = editingBaseUrl
      ? normalizeProviderBaseUrl(editingBaseUrl)
      : '';
    return catalogProvider.endpoints
      .filter(endpoint => !editingProviderFormat || endpoint.api_format === editingProviderFormat)
      .sort((left, right) => (
        normalizeProviderBaseUrl(right.base_url).length
        - normalizeProviderBaseUrl(left.base_url).length
      ))
      .find(endpoint => {
        const normalizedEndpoint = normalizeProviderBaseUrl(endpoint.base_url);
        return normalizedEndpoint === normalizedEditingBaseUrl
          || normalizedEndpoint.startsWith(`${normalizedEditingBaseUrl}/`)
          || normalizedEditingBaseUrl.startsWith(`${normalizedEndpoint}/`);
      })?.id;
  }, [catalogProvider, editingBaseUrl, editingProviderFormat]);
  const catalogModelOptions = useMemo<ModelDiscoveryOption[]>(() => (
    (catalogProvider?.models || [])
      .filter(model => (
        !selectedEndpointId
        || !model.endpoint_ids?.length
        || model.endpoint_ids.includes(selectedEndpointId)
      ))
      .map(model => ({
        label: model.display_name || model.id,
        value: model.id,
        description: model.display_name && model.display_name !== model.id ? model.id : undefined,
        contextWindow: model.limits?.context,
        source: model.source,
      }))
  ), [catalogProvider, selectedEndpointId]);
  const fetchedOrPresetModelOptions = useMemo<ModelDiscoveryOption[]>(() => buildDiscoveryModelOptions({
    remoteModelOptions,
    editingSubscriptionProvider,
    catalogModelOptions,
    templateModels: currentTemplate?.models,
    providerCatalog: modelCatalog?.provider_catalog,
    selectedProviderId,
  }), [
    catalogModelOptions,
    currentTemplate?.models,
    editingSubscriptionProvider,
    modelCatalog?.provider_catalog,
    remoteModelOptions,
    selectedProviderId,
  ]);
  const selectedModelValues = useMemo(
    () => selectedModelDrafts.map(draft => draft.modelName),
    [selectedModelDrafts],
  );

  if (creationMode === 'selection') {
    return (
      <ProviderSelectionView
        providerSelectionRef={providerSelectionRef}
        providerQuery={providerQuery}
        normalizedProviderQuery={normalizedProviderQuery}
        visibleProviders={visibleProviders}
        matchedProvidersCount={matchedProviders.length}
        canToggleProviderList={canToggleProviderList}
        isProviderListCollapsed={isProviderListCollapsed}
        onBack={() => setCreationMode(null)}
        onSelectCustom={handleSelectCustom}
        onProviderQueryChange={setProviderQuery}
        onSelectProvider={handleSelectProvider}
        onToggleProviderList={() => setShowAllProviders(previous => !previous)}
        t={t}
      />
    );
  }

  const renderEditingForm = () => {
    if (!isEditing || !editingConfig) return null;
    const isFromTemplate = !editingConfig.id && !!currentTemplate;
    // Presets are filtered by the request format so the picker only chooses a
    // host/plan; the format select stays the single owner of the API format.
    const endpointPresetOptions = isFromTemplate
      ? endpointPresetsForFormat(currentTemplate?.baseUrlOptions, editingConfig.provider || 'openai')
      : [];
    const selectedEndpointPreset = findSelectedEndpointPreset(
      endpointPresetOptions,
      editingConfig.base_url || '',
      editingConfig.provider || 'openai',
    );
    const showEndpointPresetPicker = endpointPresetOptions.length > 1
      || (endpointPresetOptions.length === 1 && !selectedEndpointPreset);
    const zenOAuth = isOpenCodeZenOAuth(editingConfig);
    const routeConfig = editingConfig;
    const automaticOpenCodeRouting = zenOAuth || isOpenCodeApiKeyConfig(routeConfig);
    const isProviderScopedEditing = !editingConfig.id && !modelPanelDraft;
    const requestSettings = singleModelEditorDraft?.requestSettings
      ?? getModelEditorRequestSettings(editingConfig);
    const updateRequestSettings = (updates: Partial<ModelEditorRequestSettings>) => {
      setSelectedModelDrafts(drafts => updateModelEditorRequestSettings(drafts, updates, singleModelEditorDraft?.key));
      if (!modelPanelDraft) {
        setEditingConfig(previous => previous ? { ...previous, ...updates } : previous);
      }
    };
    const modelFetchHint = isFetchingRemoteModels
      ? t('providerSelection.fetchingModels')
      : remoteModelsError
        ? remoteModelsError
        : remoteModelOptions.length > 0
          ? null
          : fetchedOrPresetModelOptions.length > 0
            ? t('providerSelection.usingPresetModels')
            : hasAttemptedRemoteFetch
              ? t('providerSelection.noPresetModels')
              : null;
    const apiKeyVisibilityLabel = showApiKey ? tComponents('hide') : tComponents('show');
    const apiKeySuffix = (
      <IconButton
        type="button"
        className="openbitfun-model-settings__input-visibility-toggle"
        onClick={() => setShowApiKey(prev => !prev)}
        aria-label={apiKeyVisibilityLabel}
        title={apiKeyVisibilityLabel}
        icon={showApiKey ? <EyeOff size={14} /> : <Icon name="eye" size="sm" />}
      />
    );

    const formatReasoningSummary = (
      draft: SelectedModelDraft,
      generatedProjection?: ReasoningCatalogProjection,
    ) => {
      const presetCount = draft.reasoning.presets?.length ?? 0;
      const catalogSource = draft.reasoning.catalog?.source ?? 'auto';
      const catalogLabel = catalogSource === 'models_dev'
        ? t('reasoningPresets.catalogSummary.modelsDev')
        : catalogSource === 'disabled'
          ? t('reasoningPresets.catalogSummary.disabled')
          : t('reasoningPresets.catalogSummary.auto');
      const selected = draft.reasoning.presets?.find(
        preset => preset.id === draft.reasoning.default_preset,
      ) ?? generatedProjection?.presets?.find(
        preset => preset.id === draft.reasoning.default_preset,
      );
      const defaultLabel = draft.reasoning.default_preset
        ? selected?.label?.trim() || selected?.id || draft.reasoning.default_preset
        : t('reasoningPresets.autoShort');
      return presetCount > 0
        ? t('reasoningPresets.summaryWithCustom', {
          source: catalogLabel,
          default: defaultLabel,
          count: presetCount,
        })
        : t('reasoningPresets.summary', {
          source: catalogLabel,
          default: defaultLabel,
        });
    };

    const renderModelField = (
      label: string,
      control: React.ReactElement,
      options: { hint?: string; description?: React.ReactNode; className?: string } = {},
    ) => {
      const labelAction = options.hint ? (
        <Tooltip content={options.hint} placement="top">
          <IconButton
            size="xs"
            variant="quiet"
            aria-label={options.hint}
            icon={<Icon name="info" size="sm" />}
          />
        </Tooltip>
      ) : undefined;

      return (
        <ConfigPageRow
          label={labelAction ? (
            <span className="openbitfun-model-settings__inline-header-main">{label}{labelAction}</span>
          ) : label}
          description={options.description}
          className={options.className}
          align="center"
        >
          {control}
        </ConfigPageRow>
      );
    };

    const renderModelFields = (draft: SelectedModelDraft) => {
      const reasoningProjection = resolveDraftReasoningProjection(draft);
      const catalogHasModel = remoteModelOptions.some(model => model.id === draft.modelName.trim());
      const canEditManualRoute = remoteModelOptions.length > 0 && !catalogHasModel && !isFetchingRemoteModels;
      const savedModelId = draft.configId || editingConfig.id;
      const savedModel = savedModelId ? aiModels.find(model => model.id === savedModelId) : undefined;
      const modelRoute = resolveOpenCodeModelRoute(routeConfig, draft.modelName, remoteModelOptions)
        || (!catalogHasModel && !canEditManualRoute ? savedOpenCodeApiKeyRoute(
          { ...routeConfig, id: savedModelId },
          draft.modelName,
          savedModel,
        ) : undefined);
      const manualFormat = draft.manualRequestFormat || editingConfig.provider || 'openai';
      const detectedMaxContext = normalizePositiveContextTokens(
        remoteModelOptions.find(model => model.id === draft.modelName)?.context_window,
      )
        ?? normalizePositiveContextTokens(draft.detectedMaxContext)
        ?? readDetectedMaxContextFromMetadata(savedModel?.metadata)
        ?? normalizePositiveContextTokens(
          resolveCatalogContextWindow(
            modelCatalog?.provider_catalog,
            selectedProviderId,
            draft.modelName,
          ),
        );
      const contextPresets = buildContextWindowQuickPresets(detectedMaxContext);
      const showContextPresets = contextPresets.length > 1
        || (contextPresets.length === 1 && draft.contextWindow !== contextPresets[0]);
      const exceedsDetectedMax = detectedMaxContext !== undefined
        && draft.contextWindow > detectedMaxContext;
      const exceedsDefaultContext = draft.contextWindow > DEFAULT_MODEL_CONTEXT_WINDOW_TOKENS;
      const contextInputMax = Math.max(
        MAX_MODEL_CONTEXT_WINDOW_INPUT_TOKENS,
        detectedMaxContext ?? 0,
        draft.contextWindow,
      );
      const contextDescribedByIds: string[] = [];
      if (exceedsDetectedMax) {
        contextDescribedByIds.push(`model-context-exceeds-max-${draft.key}`);
      }
      if (exceedsDefaultContext) {
        contextDescribedByIds.push(`model-context-warning-${draft.key}`);
      }
      const contextDescription = (
        <div className="openbitfun-model-settings__context-window-description">
          {(detectedMaxContext !== undefined || showContextPresets) && (
            <div
              className="openbitfun-model-settings__context-window-meta"
              data-testid="settings-model-context-meta"
            >
              {detectedMaxContext !== undefined && (
                <span
                  className="openbitfun-model-settings__context-window-detected"
                  data-testid="settings-model-context-detected-max"
                >
                  {t('form.contextWindowDetectedMax', {
                    max: i18nService.formatNumber(detectedMaxContext, {
                      useGrouping: true,
                      maximumFractionDigits: 0,
                    }),
                  })}
                </span>
              )}
              {showContextPresets && (
                <div
                  className="openbitfun-model-settings__context-window-presets"
                  data-testid="settings-model-context-presets"
                >
                  {contextPresets.map(preset => {
                    const isDetectedMaxPreset = detectedMaxContext !== undefined
                      && preset === detectedMaxContext
                      && detectedMaxContext > DEFAULT_MODEL_CONTEXT_WINDOW_TOKENS;
                    const isActive = draft.contextWindow === preset;
                    const compactLabel = formatCompactContextTokens(preset);
                    return (
                      <button
                        key={preset}
                        type="button"
                        className={`openbitfun-model-settings__context-window-preset-btn ${isActive ? 'is-active' : ''}`}
                        aria-pressed={isActive}
                        data-testid={isDetectedMaxPreset
                          ? 'settings-model-context-apply-max'
                          : `settings-model-context-preset-${preset}`}
                        onClick={() => updateModelDraft(draft.key, {
                          contextWindow: preset,
                          contextWindowEdited: true,
                        })}
                      >
                        {isDetectedMaxPreset
                          ? t('form.contextWindowUseDetectedMax', { max: compactLabel })
                          : compactLabel}
                      </button>
                    );
                  })}
                </div>
              )}
            </div>
          )}
          {exceedsDetectedMax && detectedMaxContext !== undefined && (
            <span
              role="status"
              id={`model-context-exceeds-max-${draft.key}`}
              data-testid="settings-model-context-exceeds-max-warning"
              className="openbitfun-model-settings__warning-inline openbitfun-model-settings__context-window-warning"
            >
              <AlertTriangle size={14} />
              <span>
                {t('form.contextWindowExceedsDetectedMax', {
                  max: i18nService.formatNumber(detectedMaxContext, {
                    useGrouping: true,
                    maximumFractionDigits: 0,
                  }),
                })}
              </span>
            </span>
          )}
          {exceedsDefaultContext && (
            <span
              role="status"
              id={`model-context-warning-${draft.key}`}
              data-testid="settings-model-context-above-default-hint"
              className="openbitfun-model-settings__warning-inline openbitfun-model-settings__context-window-warning"
            >
              <AlertTriangle size={14} />
              <span>{t('form.contextWindowAboveDefaultWarning')}</span>
            </span>
          )}
        </div>
      );
      const editReasoning = () => {
        reasoningPanelInitialRef.current = {
          key: draft.key,
          reasoning: cloneReasoningConfig(draft.reasoning),
          reasoningProjectionCatalog: draft.reasoningProjectionCatalog,
          reasoningProjectionSnapshot: draft.reasoningProjectionSnapshot,
        };
        setReasoningPanelDraftKey(draft.key);
      };

      return (
        <>
          {automaticOpenCodeRouting && renderModelField(
            t('form.provider'),
            modelRoute ? (
              <span>{requestFormatLabelMap[modelRoute.format] || modelRoute.format}</span>
            ) : canEditManualRoute ? (
              <Select
                aria-label={t('form.provider')}
                value={manualFormat}
                onValueChange={value => updateModelDraft(draft.key, { manualRequestFormat: String(value) })}
                options={requestFormatOptions.filter(option => ['openai', 'responses', 'anthropic'].includes(String(option.value)))}
                size="sm"
              />
            ) : (
              <span>{t(catalogHasModel ? 'providerSelection.modelRoutingUnavailable' : 'providerSelection.modelRoutingPending')}</span>
            ),
          )}
          {renderModelField(
            t('category.label'),
            <Combobox
              aria-label={t('category.label')}
              value={draft.category}
              onValueChange={value => updateModelDraft(draft.key, { category: value as ModelCategory })}
              options={categoryOptions}
              size="sm"
              className="openbitfun-model-settings__selected-model-category-select"
            />,
          )}
          {renderModelField(
            t('form.contextWindow'),
            <NumberInput
              aria-label={t('form.contextWindow')}
              aria-describedby={contextDescribedByIds.length > 0 ? contextDescribedByIds.join(' ') : undefined}
              className="openbitfun-model-settings__selected-model-context-input"
              value={draft.contextWindow}
              formatValue={value => i18nService.formatNumber(value, { useGrouping: true, maximumFractionDigits: 0 })}
              onValueChange={value => updateModelDraft(draft.key, { contextWindow: value, contextWindowEdited: true })}
              min={MIN_MODEL_CONTEXT_WINDOW_TOKENS}
              max={contextInputMax}
              step={1000}
              size="sm"
              disableWheel
            />,
            {
              hint: t('form.contextWindowHint'),
              description: contextDescription,
              className: 'openbitfun-model-settings__context-window-row',
            },
          )}
          {automaticOpenCodeRouting && (modelRoute || canEditManualRoute) && renderModelField(
            t('form.resolvedUrlLabel'),
            <span className="openbitfun-model-settings__resolved-url-value">
              {modelRoute?.request_url || resolveRequestUrl(editingConfig.base_url || '', manualFormat, draft.modelName)}
            </span>,
          )}
          <ModelTagsField
            key={draft.key}
            layout="row"
            tags={draft.userTags ?? getModelUserTags(savedModel ?? {})}
            recommendedTags={savedModel?.recommended_for}
            disabled={isEditorSaving}
            onChange={userTags => updateModelDraft(draft.key, { userTags })}
          />
          <ConfigPageRow
            label={t('reasoningPresets.configTitle')}
            description={formatReasoningSummary(draft, reasoningProjection)}
            align="center"
          >
            <Button
              variant="outline"
              size="sm"
              onClick={editReasoning}
              data-testid="settings-model-reasoning-edit"
            >
              {t('actions.edit')}
            </Button>
          </ConfigPageRow>
          {canEditChannelRouting && renderChannelRoutingRows(draft, savedModelId)}
        </>
      );
    };

    function renderChannelRoutingRows(draft: SelectedModelDraft, savedModelId?: string) {
      const routing = draft.channelRouting;
      const fallbackIds = routing?.fallback_model_ids ?? [];
      const updateRouting = (next: { fallback_model_ids?: string[]; manual_channel?: string | null }) => {
        const fallback = next.fallback_model_ids ?? fallbackIds;
        const manual = next.manual_channel === undefined ? routing?.manual_channel : next.manual_channel ?? undefined;
        updateModelDraft(draft.key, {
          channelRouting: {
            version: routing?.version ?? 1,
            fallback_model_ids: fallback,
            ...(manual && (manual === savedModelId || fallback.includes(manual)) ? { manual_channel: manual } : {}),
          },
        });
      };
      // A backup cannot carry its own route (the host rejects nested routes).
      const backupFor = savedModelId
        ? aiModels.filter(model => model.channel_routing?.fallback_model_ids.includes(savedModelId))
        : [];
      if (backupFor.length > 0 && fallbackIds.length === 0) {
        return (
          <ConfigPageRow
            label={t('channelRouting.label')}
            description={t('channelRouting.isBackupOf', {
              names: backupFor.map(model => `${getProviderDisplayName(model)} · ${model.model_name}`).join(', '),
            })}
          >
            {null}
          </ConfigPageRow>
        );
      }
      const modelLabel = (id: string) => {
        const model = aiModels.find(item => item.id === id);
        return model ? `${getProviderDisplayName(model)} · ${model.model_name}` : t('channelRouting.missing');
      };
      const primary = {
        id: savedModelId,
        context_window: draft.contextWindow,
        max_tokens: draft.maxTokens,
        capabilities: getCapabilitiesByCategory(draft.category),
      };
      const candidates = aiModels.filter(model => (
        model.id
        && !fallbackIds.includes(model.id)
        && !(editingProviderModelIds.has(model.id) && model.id === savedModelId)
        && isEligibleBackup(primary, model)
      ));
      const modeOptions: ComboboxOption[] = [
        { value: '__auto__', label: t('channelRouting.auto') },
        ...(savedModelId ? [{ value: savedModelId, label: t('channelRouting.fixedSelf') }] : []),
        ...fallbackIds.map(id => ({ value: id, label: t('channelRouting.fixed', { name: modelLabel(id) }) })),
      ];
      return (
        <>
          <ConfigPageRow
            className="openbitfun-model-settings__channel-route-row"
            data-has-fallbacks={fallbackIds.length > 0 ? 'true' : undefined}
            label={t('channelRouting.label')}
            description={t('channelRouting.hint')}
            align="center"
          >
            <div className="openbitfun-model-settings__channel-route" data-testid="settings-model-channel-route">
              <div className="openbitfun-model-settings__channel-route-picker">
                {candidates.length > 0 || fallbackIds.length > 0 ? (
                  <Select
                    aria-label={t('channelRouting.add')}
                    placeholder={t('channelRouting.add')}
                    leading={<Icon name="plus" size="sm" />}
                    popupWidth="content"
                    disabled={isEditorSaving || candidates.length === 0}
                    value=""
                    onValueChange={value => {
                      const id = String(value);
                      if (id) updateRouting({ fallback_model_ids: [...fallbackIds, id] });
                    }}
                    options={candidates.map(model => ({
                      value: model.id as string,
                      label: `${getProviderDisplayName(model)} · ${model.model_name}`,
                    }))}
                    size="sm"
                  />
                ) : (
                  <span className="openbitfun-model-settings__channel-route-empty">
                    {t('channelRouting.noCandidates')}
                  </span>
                )}
              </div>
              {fallbackIds.length > 0 && (
                <ol className="openbitfun-model-settings__channel-route-list">
                  {fallbackIds.map((id, index) => {
                    const model = aiModels.find(item => item.id === id);
                    const providerName = model ? getProviderDisplayName(model) : undefined;
                    const fullLabel = model ? `${providerName} · ${model.model_name}` : id;
                    return (
                      <li key={id} className="openbitfun-model-settings__channel-route-item">
                        <span className="openbitfun-model-settings__channel-route-index" aria-hidden="true">
                          {i18nService.formatNumber(index + 1)}
                        </span>
                        <div className="openbitfun-model-settings__channel-route-summary">
                          {model ? (
                            <OverflowText
                              behavior="marquee"
                              title={fullLabel}
                              className="openbitfun-model-settings__channel-route-name"
                            >
                              <span className="openbitfun-model-settings__channel-route-provider">{providerName}</span>
                              <span className="openbitfun-model-settings__channel-route-separator" aria-hidden="true">·</span>
                              <span className="openbitfun-model-settings__channel-route-model">{model.model_name}</span>
                            </OverflowText>
                          ) : (
                            <>
                              <OverflowText className="openbitfun-model-settings__channel-route-name is-missing">
                                {id}
                              </OverflowText>
                              <StatusPill tone="warning">{t('channelRouting.missing')}</StatusPill>
                            </>
                          )}
                        </div>
                        <ToolbarGroup className="openbitfun-model-settings__channel-route-actions">
                          {fallbackIds.length > 1 && (
                            <>
                              <Tooltip content={t('subscriptionAuth.pool.moveUp')}>
                                <IconButton
                                  size="xs"
                                  variant="quiet"
                                  aria-label={t('subscriptionAuth.pool.moveUp')}
                                  icon={<Icon name="arrow-up" size="sm" />}
                                  disabled={isEditorSaving || index === 0}
                                  onClick={() => updateRouting({ fallback_model_ids: moveItem(fallbackIds, index, -1) })}
                                />
                              </Tooltip>
                              <Tooltip content={t('subscriptionAuth.pool.moveDown')}>
                                <IconButton
                                  size="xs"
                                  variant="quiet"
                                  aria-label={t('subscriptionAuth.pool.moveDown')}
                                  icon={<Icon name="arrow-down" size="sm" />}
                                  disabled={isEditorSaving || index === fallbackIds.length - 1}
                                  onClick={() => updateRouting({ fallback_model_ids: moveItem(fallbackIds, index, 1) })}
                                />
                              </Tooltip>
                            </>
                          )}
                          <Tooltip content={t('channelRouting.remove')}>
                            <IconButton
                              size="xs"
                              variant="quiet"
                              aria-label={t('channelRouting.remove')}
                              icon={<Icon name="delete" size="sm" />}
                              disabled={isEditorSaving}
                              onClick={() => updateRouting({ fallback_model_ids: fallbackIds.filter(item => item !== id) })}
                            />
                          </Tooltip>
                        </ToolbarGroup>
                      </li>
                    );
                  })}
                </ol>
              )}
            </div>
          </ConfigPageRow>
          {fallbackIds.length > 0 && renderModelField(
            t('channelRouting.mode'),
            <Select
              aria-label={t('channelRouting.mode')}
              popupWidth="content"
              disabled={isEditorSaving}
              value={routing?.manual_channel || '__auto__'}
              onValueChange={value => updateRouting({ manual_channel: value === '__auto__' ? null : String(value) })}
              options={modeOptions}
              size="sm"
            />,
            { hint: t('channelRouting.modeHint') },
          )}
        </>
      );
    }

    const renderSelectedModelRows = () => {
      return (
        <div
          className="openbitfun-model-settings__selected-models-list"
          data-testid="settings-model-selected-list"
          data-selected-count={selectedModelDrafts.length}
        >
          {selectedModelDrafts.length === 0 && !isAddingCustomModel && (
            <small
              className="openbitfun-model-settings__selected-models-empty"
              data-testid="settings-model-selected-list-empty"
              data-selected-count="0"
            >
              {t('providerSelection.noModelsSelected')}
            </small>
          )}
          {selectedModelDrafts.map(draft => (
            <Capsule
              size="xs"
              key={draft.key}
              className="openbitfun-model-settings__model-capsule"
              data-testid="settings-model-selected-row"
              data-model-id={draft.modelName}
              data-model-name={draft.modelName}
              data-selected="true"
              data-unsaved={draftUnsavedMap.get(draft.key) ? 'true' : 'false'}
              action={(
                <Tooltip content={t('providerSelection.removeModel')}>
                  <IconButton
                    className="openbitfun-model-settings__model-capsule-dismiss"
                    aria-label={t('providerSelection.removeModelByName', { name: draft.modelName })}
                    data-testid="settings-model-selected-remove-btn"
                    data-model-id={draft.modelName}
                    data-model-name={draft.modelName}
                    size="xs"
                    shape="circle"
                    variant="quiet"
                    onClick={() => removeSelectedModelDraft(draft.modelName)}
                    disabled={isEditorSaving}
                    icon={<Icon name="xmark" size="xs" />}
                  />
                </Tooltip>
              )}
            >
              <Button
                ref={element => {
                  if (element) modelCapsuleRefs.current.set(draft.key, element);
                  else modelCapsuleRefs.current.delete(draft.key);
                }}
                variant="fill"
                size="xs"
                className="openbitfun-model-settings__model-capsule-edit"
                data-testid="settings-model-capsule-edit"
                aria-label={t('providerSelection.editModelSettings', { name: draft.modelName })}
                onClick={() => openModelPanel(draft)}
                disabled={isEditorSaving}
              >
                {draft.modelName}
              </Button>
            </Capsule>
          ))}
          {isAddingCustomModel && (
            <Input
              autoFocus
              size="xs"
              shape="pill"
              className="openbitfun-model-settings__manual-model-input"
              data-testid="settings-model-manual-name-input"
              aria-label={t('providerSelection.addCustomModel')}
              placeholder={t('providerSelection.inputModelName')}
              value={manualModelInput}
              disabled={isEditorSaving}
              onChange={event => setManualModelInput(event.target.value)}
              onBlur={addManualModelDraft}
              onKeyDown={event => {
                if (event.nativeEvent.isComposing || event.keyCode === 229) return;
                if (event.key !== 'Enter' && event.key !== 'Escape') return;
                event.preventDefault();
                event.stopPropagation();
                if (event.key === 'Enter') addManualModelDraft();
                else cancelManualModelDraft();
                requestAnimationFrame(() => manualModelAddButtonRef.current?.focus());
              }}
            />
          )}
        </div>
      );
    };

    const authIsSubscription = !!subscriptionProviderOf(editingConfig.auth);
    const showSubscriptionAuthTag = authIsSubscription && providerIdentityLocked;
    const selectedSubscriptionProvider: SubscriptionProvider | undefined =
      subscriptionProviderOf(editingConfig.auth);
    const legacyOpenCode = selectedSubscriptionProvider === 'opencode' && !zenOAuth;
    const authSelectValue = legacyOpenCode ? 'subscription:opencode:go' : authIsSubscription ? `subscription:${isZcodeProvider(selectedSubscriptionProvider) ? 'zcode' : selectedSubscriptionProvider || 'codex'}` : 'api_key';
    const authOptions: ComboboxOption[] = [
      { value: 'api_key', label: t('subscriptionAuth.options.apiKey') },
      { value: 'subscription:codex', label: t('subscriptionAuth.options.codex') },
      { value: 'subscription:grok', label: t('subscriptionAuth.options.grok') },
      { value: 'subscription:hermes', label: t('subscriptionAuth.options.hermes') },
      { value: 'subscription:zcode', label: t('subscriptionAuth.options.zcode') },

      { value: 'subscription:opencode', label: t('subscriptionAuth.options.opencode') },
    ];
    if (legacyOpenCode) authOptions.push({ value: 'subscription:opencode:go', label: t('subscriptionAuth.openCodeRemoved') });
    // A retired provider is never offered again, but a model an earlier release
    // saved under it keeps showing its own value so the switch is explicit.
    if (isRetiredSubscriptionProvider(selectedSubscriptionProvider)) {
      authOptions.push({
        value: `subscription:${selectedSubscriptionProvider}`,
        label: t(`subscriptionAuth.options.${selectedSubscriptionProvider}`),
      });
    }
    const matchedSubscription = selectedSubscriptionProvider
      ? subscriptionAccounts.find((account) => account.provider === selectedSubscriptionProvider)
      : undefined;
    const subscriptionState = getSubscriptionAccountState(
      matchedSubscription, isLoadingSubscriptions, subscriptionLoadError,
    );
    const subscriptionStatusLabels = {
      loading: t('subscriptionAuth.accountState.loading'),
      loadFailed: t('subscriptionAuth.accountState.loadFailed'),
      unavailable: t('subscriptionAuth.accountState.unavailable'),
      vaultUnavailable: t('subscriptionAuth.accountState.vaultUnavailable'),
      reauthenticationRequired: t('subscriptionAuth.accountState.reauthenticationRequired'),
      disconnected: t('subscriptionAuth.notSignedIn'),
      refreshRequired: t('subscriptionAuth.accountState.refreshRequired'),
      connected: t('subscriptionAuth.accountState.connected'),
    };
    const subscriptionAccountLabel = matchedSubscription?.account?.trim()
      || (subscriptionState === 'loading'
        ? t('subscriptionAuth.loadingAccount')
        : matchedSubscription?.connected
          ? t('subscriptionAuth.accountIdentityUnavailable')
          : t('subscriptionAuth.accountUnavailable'));
    const subscriptionAccountHint = isRetiredSubscriptionProvider(selectedSubscriptionProvider)
      ? t('subscriptionAuth.retiredProvider')
      : legacyOpenCode
      ? t(providerIdentityLocked ? 'subscriptionAuth.openCodeLegacyConnection' : 'subscriptionAuth.openCodeRemoved')
      : subscriptionState === 'loadFailed'
        ? t('acquisition.loadFailed')
        : subscriptionState === 'unavailable'
          ? t('subscriptionAuth.serviceUnavailable')
          : subscriptionState === 'vaultUnavailable'
            ? t('subscriptionAuth.vaultUnavailable')
            : subscriptionState === 'reauthenticationRequired'
              ? t('subscriptionAuth.reauthenticationRequired')
              : subscriptionState === 'refreshRequired'
                ? t('subscriptionAuth.credentialExpired')
                : subscriptionState === 'disconnected'
                  ? t('subscriptionAuth.signInToUse')
                  : subscriptionState === 'connected' && matchedSubscription?.expires_at != null
                    ? t('subscriptionAuth.credentialExpiresAt', {
                      time: i18nService.formatDate(new Date(matchedSubscription.expires_at * 1000), {
                        dateStyle: 'short', timeStyle: 'short',
                      }),
                    })
                    : null;

    const renderAuthRow = () => (
      <ConfigPageRow label={t('subscriptionAuth.label')}
        description={selectedSubscriptionProvider && isZcodeProvider(selectedSubscriptionProvider) ? subscriptionRegionName(selectedSubscriptionProvider) : undefined}
        align="center" wide>
        {providerIdentityLocked ? (
          <span className="openbitfun-model-settings__connection-value" data-testid="settings-model-auth-readonly">
            {t(authIsSubscription ? 'subscriptionAuth.accountAuthentication' : 'subscriptionAuth.options.apiKey')}
          </span>
        ) : (
          <Select
            value={authSelectValue}
            onValueChange={(value) => {
              const next = String(value);
              if (next === 'api_key') {
                setEditingConfig(prev => prev ? ({
                  ...prev,
                  api_key: legacyOpenCode ? '' : prev.api_key,
                  auth: { type: 'api_key' },
                }) : prev);
                return;
              }
              const selected = next.split(':')[1] as SubscriptionProvider;
              const provider = selected === 'zcode' ? preferredZcodeProvider(subscriptionAccounts) : selected;
              if (next === 'subscription:opencode:go') return;
              resetRemoteModelDiscovery();
              const account = subscriptionAccounts.find(item => item.provider === provider);
              setEditingConfig(prev => prev ? ({
                ...prev,
                provider: account?.suggested_format || prev.provider,
                base_url: provider === 'opencode' ? 'https://opencode.ai/zen/v1' : account?.suggested_base_url || prev.base_url,
                request_url: '',
                auth: { type: 'subscription', provider },
              }) : prev);
            }}
            options={authOptions}
            size="sm"
          />
        )}
      </ConfigPageRow>
    );

    const providerInstances = selectedSubscriptionProvider && canEditAccountPools && !legacyOpenCode
      ? accountInstances.filter(instance => instance.account.provider === selectedSubscriptionProvider)
      : [];
    const selectedAccounts = selectedAccountIds(editingConfig.auth);
    const setSelectedAccounts = (accounts: string[]) => {
      if (!selectedSubscriptionProvider || accounts.length === 0) return;
      setEditingConfig(prev => prev ? ({
        ...prev,
        auth: authForAccounts(selectedSubscriptionProvider, accounts, prev.auth),
      }) : prev);
    };
    const instanceLabel = (instance: SubscriptionAccountInstance) => {
      const name = instance.account.account?.trim();
      const marker = instance.is_default ? t('subscriptionAuth.pool.defaultAccount')
        : t('subscriptionAuth.accountMarker', { marker: instance.account_id.slice(-8) });
      const duplicate = name && providerInstances.filter(item => item.account.account?.trim() === name).length > 1;
      return name ? duplicate ? `${name} · ${marker}` : name : marker;
    };

    const renderAccountPoolRow = () => {
      const ordered = [
        ...selectedAccounts
          .map(id => providerInstances.find(instance => instance.account_id === id)
            ?? { missing: true as const, account_id: id }),
        ...providerInstances.filter(instance => !selectedAccounts.includes(instance.account_id)),
      ];
      const showAccountSelection = ordered.length > 1;
      return (
        <div className="openbitfun-model-settings__connection-row openbitfun-model-settings__connection-row--single openbitfun-model-settings__subscription-account-row">
          <ConfigPageRow label={t('subscriptionAuth.pool.label')} align="start" wide>
            <div className="openbitfun-model-settings__account-pool" data-testid="settings-model-account-pool">
              <FieldGroup appearance="plain">
                {ordered.map(entry => {
                  const selectedIndex = selectedAccounts.indexOf(entry.account_id);
                  const checked = selectedIndex >= 0;
                  const instance = 'missing' in entry ? undefined : entry;
                  const state = instance
                    ? (instance.enabled ? getSubscriptionAccountState(instance.account, false, false) : 'disabled')
                    : 'missing';
                  const stateLabel = state === 'disabled'
                    ? t('subscriptionAuth.pool.disabled')
                    : state === 'missing'
                      ? t('subscriptionAuth.pool.missing')
                      : subscriptionStatusLabels[state];
                  const accountName = instance ? instanceLabel(instance) : entry.account_id;
                  const checkboxId = showAccountSelection ? `${accountSelectionId}-${entry.account_id}` : undefined;
                  const accountLabel = <label htmlFor={checkboxId} className="openbitfun-model-settings__account-pool-label">
                    <OverflowText className="openbitfun-model-settings__subscription-account-name">{accountName}</OverflowText>
                  </label>;
                  const orderActions = checked && selectedAccounts.length > 1 ? (
                    <ToolbarGroup>
                      <IconButton
                        size="xs"
                        variant="quiet"
                        aria-label={t('subscriptionAuth.pool.moveUp')}
                        icon={<Icon name="arrow-up" size="sm" />}
                        disabled={selectedIndex === 0}
                        onClick={() => setSelectedAccounts(moveItem(selectedAccounts, selectedIndex, -1))}
                      />
                      <IconButton
                        size="xs"
                        variant="quiet"
                        aria-label={t('subscriptionAuth.pool.moveDown')}
                        icon={<Icon name="arrow-down" size="sm" />}
                        disabled={selectedIndex === selectedAccounts.length - 1}
                        onClick={() => setSelectedAccounts(moveItem(selectedAccounts, selectedIndex, 1))}
                      />
                    </ToolbarGroup>
                  ) : null;
                  const accountSelection = showAccountSelection ? (
                    <Checkbox
                      className="openbitfun-model-settings__account-pool-choice"
                      id={checkboxId}
                      size="sm"
                      aria-label={accountName}
                      checked={checked}
                      disabled={isEditorSaving || (checked && selectedAccounts.length === 1)}
                      onChange={(event) => setSelectedAccounts(event.target.checked
                        ? [...selectedAccounts, entry.account_id]
                        : selectedAccounts.filter(id => id !== entry.account_id))}
                    />
                  ) : null;
                  return (
                    <div key={entry.account_id} className="openbitfun-model-settings__account-pool-entry" data-testid="settings-model-account-pool-item">
                      <div className="openbitfun-model-settings__account-pool-content">
                        {checked && instance?.enabled && instance.account.connected ? (
                          <SubscriptionQuotaPanel provider={instance.account.provider} accountId={instance.account_id}
                            identity={`${instance.upstream_account_id || ''}:${instance.account.expires_at || ''}`}
                            active={isEditing && checked && !managingSubscriptionProvider}
                            supported={canQuerySubscriptionQuota && (instance.account.provider !== 'grok' || canQueryGrokQuotaOnSurface(Boolean(peerDevice?.peerMode.active), peerDevice?.currentPeerCapabilities ?? null))}
                            refreshVersion={quotaRefreshVersions[instance.account.provider]} compact inline
                            accountLabel={accountLabel} headerLeading={accountSelection} headerActions={orderActions} />
                        ) : (
                          <div className="openbitfun-model-settings__account-pool-item">
                            {accountSelection}
                            {accountLabel}
                            {state !== 'connected' && <StatusPill tone="warning">{stateLabel}</StatusPill>}
                            {orderActions}
                          </div>
                        )}
                      </div>
                    </div>
                  );
                })}
              </FieldGroup>
              <div className="openbitfun-model-settings__subscription-account-actions">
                <Button
                  size="sm"
                  variant="outline"
                  leadingIcon={<Icon name="plus" size="sm" />}
                  disabled={!!loggingInProvider}
                  data-testid="settings-model-account-pool-add"
                  onClick={() => {
                    if (!selectedSubscriptionProvider) return;
                    setManagingSubscriptionProvider(selectedSubscriptionProvider);
                    void handleSubscriptionLogin(selectedSubscriptionProvider, newAccountSlotId(selectedSubscriptionProvider));
                  }}
                >
                  {t('subscriptionAuth.pool.addAccount')}
                </Button>
                <Button
                  ref={subscriptionManageButtonRef}
                  size="sm"
                  variant="outline"
                  onClick={() => {
                    if (selectedSubscriptionProvider) setManagingSubscriptionProvider(selectedSubscriptionProvider);
                  }}
                >
                  {t('subscriptionAuth.manageAccount')}
                </Button>
              </div>
            </div>
          </ConfigPageRow>
          {selectedAccounts.length > 1 && (
            <div className="openbitfun-model-settings__subscription-account-hint" aria-live="polite">
              {t('subscriptionAuth.pool.rotationHint')}
            </div>
          )}
        </div>
      );
    };

    const renderSubscriptionAccountRow = () => providerInstances.length > 0 ? renderAccountPoolRow() : (
      <div className="openbitfun-model-settings__connection-row openbitfun-model-settings__connection-row--single openbitfun-model-settings__subscription-account-row">
        <ConfigPageRow label={t('subscriptionAuth.accountLabel')} align="center" wide>
          <div className="openbitfun-model-settings__subscription-account" data-testid="settings-model-subscription-account">
            <div className="openbitfun-model-settings__subscription-account-heading" aria-live="polite" aria-busy={isLoadingSubscriptions}>
              <OverflowText className="openbitfun-model-settings__subscription-account-name">
                {subscriptionAccountLabel}
              </OverflowText>
              <StatusPill tone={subscriptionState === 'connected' ? 'success' : subscriptionState === 'loading' ? 'neutral' : 'warning'}>
                {subscriptionStatusLabels[subscriptionState]}
              </StatusPill>
            </div>
            <div className="openbitfun-model-settings__subscription-account-actions">
              <Tooltip content={t('subscriptionAuth.rescan')}>
                <IconButton
                  size="sm"
                  variant="quiet"
                  aria-label={t('subscriptionAuth.rescan')}
                  icon={<Icon name="refresh" size="sm" />}
                  disabled={isLoadingSubscriptions}
                  onClick={() => void refreshSubscriptionAccounts()}
                />
              </Tooltip>
              <Button
                ref={subscriptionManageButtonRef}
                size="sm"
                variant="outline"
                onClick={() => {
                  if (selectedSubscriptionProvider) setManagingSubscriptionProvider(selectedSubscriptionProvider);
                }}
              >
                {t('subscriptionAuth.manageAccount')}
              </Button>
            </div>
          </div>
        </ConfigPageRow>
        {selectedSubscriptionProvider && matchedSubscription?.connected && (
          <SubscriptionQuotaPanel provider={selectedSubscriptionProvider}
            identity={`${matchedSubscription.account || ''}:${matchedSubscription.expires_at || ''}`}
            active={isEditing && !managingSubscriptionProvider}
            supported={canQuerySubscriptionQuota && (selectedSubscriptionProvider !== 'grok' || canQueryGrokQuotaOnSurface(Boolean(peerDevice?.peerMode.active), peerDevice?.currentPeerCapabilities ?? null))}
            refreshVersion={quotaRefreshVersions[selectedSubscriptionProvider]} compact inline />
        )}
        {subscriptionAccountHint && (
          <div className="openbitfun-model-settings__subscription-account-hint" aria-live="polite">
            {subscriptionAccountHint}
          </div>
        )}
      </div>
    );

    const apiKeyRequired = !isOpenCodeZenApiKeyConfig(editingConfig);
    const renderApiKeyRow = (label: string) => (
      <ConfigPageRow label={label} required={apiKeyRequired} align="center" wide
        description={selectedProviderId === 'magpie' ? t('magpie.keyHint') : undefined}>
        <Input
          data-testid="settings-model-api-key-input"
          hideNativePasswordReveal
          invalid={showModelValidation && missingModelFields.apiKey}
          required={apiKeyRequired}
          type={showApiKey ? 'text' : 'password'}
          value={editingConfig.api_key || ''}
          onChange={(e) => {
            resetRemoteModelDiscovery();
            setEditingConfig(prev => ({ ...prev, api_key: e.target.value }));
          }}
          placeholder={t(apiKeyRequired ? 'form.apiKeyPlaceholder' : 'form.openCodeZenApiKeyPlaceholder')}
          trailing={apiKeySuffix}
          size="sm"
        />
      </ConfigPageRow>
    );

    const renderSingleModelEditor = () => {
      const draft = singleModelEditorDraft;
      if (!draft) return null;

      return (
        <FieldGroup
          data-testid="settings-model-editor"
          className="openbitfun-model-settings__single-model-fields"
          appearance="plain"
          dividers={false}
          fieldSurface="filled"
        >
          <ConfigPageRow label={t('form.modelName')} required align="center">
            <Input
              aria-label={t('form.modelName')}
              data-testid="settings-model-name-input"
              required
              invalid={showModelValidation && !draft.modelName.trim()}
              autoFocus={!!modelPanelDraft}
              value={draft.modelName}
              onChange={event => updateModelDraft(draft.key, { modelName: event.target.value })}
              size="sm"
            />
          </ConfigPageRow>
          {renderModelFields(draft)}
        </FieldGroup>
      );
    };

    const selectedRequestFormat = automaticOpenCodeRouting && singleModelEditorDraft
      ? resolveOpenCodeModelRoute(routeConfig, singleModelEditorDraft.modelName, remoteModelOptions)?.format
        || singleModelEditorDraft.manualRequestFormat || editingConfig.provider
      : editingConfig.provider;
    const showResponsesSettings = ['response', 'responses'].includes(selectedRequestFormat ?? '')
      || (isProviderScopedEditing && automaticOpenCodeRouting);
    const renderAdvancedSettings = () => (
      (!authIsSubscription || showResponsesSettings) && (
        <Disclosure
          data-testid="settings-model-advanced-toggle"
          summary={t('advancedSettings.title')}
          className={isProviderScopedEditing
            ? 'openbitfun-model-settings__advanced-settings'
            : 'openbitfun-model-settings__single-model-advanced'}
          renderHeader={isProviderScopedEditing ? trigger => (
            <button {...trigger} data-overflow-trigger className="openbitfun-model-settings__advanced-settings-trigger">
              <Icon name="chevron-right" size="sm" aria-hidden="true"
                className="openbitfun-model-settings__advanced-settings-indicator" />
              <span className="openbitfun-model-settings__advanced-settings-heading">
                <OverflowText className="openbitfun-model-settings__advanced-settings-title">{t('advancedSettings.title')}</OverflowText>
              </span>
            </button>
          ) : undefined}
          contentInnerClassName="openbitfun-model-settings__advanced-settings-content"
          open={showAdvancedSettings}
          onOpenChange={setShowAdvancedSettings}
        >
          {showAdvancedSettings && (
            <FieldGroup appearance="plain" dividers={false} fieldSurface="filled">
              {showResponsesSettings && (
                <ResponsesRequestSettingsFields
                  value={isProviderScopedEditing ? requestSettings.responses_defaults : requestSettings.responses ?? requestSettings.responses_defaults}
                  supported={canEditResponses}
                  onChange={responses => updateRequestSettings(isProviderScopedEditing ? { responses_defaults: responses } : { responses })}
                  onReset={!isProviderScopedEditing && requestSettings.responses ? () => updateRequestSettings({ responses: undefined }) : undefined} />
              )}
              {!authIsSubscription && <>
              {(editingConfig.provider === 'openai' || editingConfig.provider === 'anthropic') && (
                <ConfigPageRow
                  label={t('advancedSettings.inlineThinkInText.label')}
                  description={t('advancedSettings.inlineThinkInText.hint')}
                  align="center"
                  className="openbitfun-model-settings__toggle-row"
                >
                  <Switch
                    checked={requestSettings.inline_think_in_text ?? true}
                    onChange={(e) => updateRequestSettings({ inline_think_in_text: e.target.checked })}
                  />
                </ConfigPageRow>
              )}
              <ConfigPageRow
                label={t('advancedSettings.maxImagesPerRequest.label')}
                description={t('advancedSettings.maxImagesPerRequest.hint')}
                align="center"
              >
                <Input
                  aria-label={t('advancedSettings.maxImagesPerRequest.label')}
                  data-testid="settings-model-image-limit"
                  type="number"
                  min={1}
                  step={1}
                  size="sm"
                  value={requestSettings.max_images_per_request ?? ''}
                  onChange={event => {
                    const value = event.target.value;
                    const count = Number(value);
                    if (value === '' || (Number.isSafeInteger(count) && count > 0)) {
                      updateRequestSettings({ max_images_per_request: value === '' ? undefined : count });
                    }
                  }}
                />
              </ConfigPageRow>
              <ConfigPageRow
                label={t('advancedSettings.skipSslVerify.label')}
                description={requestSettings.skip_ssl_verify ? (
                  <span className="openbitfun-model-settings__warning-inline">
                    <AlertTriangle size={14} />
                    <span>{t('advancedSettings.skipSslVerify.warning')}</span>
                  </span>
                ) : undefined}
                align="center"
                className="openbitfun-model-settings__toggle-row"
              >
                <Switch
                  checked={requestSettings.skip_ssl_verify || false}
                  onChange={(e) => updateRequestSettings({ skip_ssl_verify: e.target.checked })}
                />
              </ConfigPageRow>
              <ConfigPageRow
                label={(
                  <span className="openbitfun-model-settings__inline-header">
                    <span className="openbitfun-model-settings__inline-header-main">
                      <span>{t('advancedSettings.customHeaders.label')}</span>
                      <Tooltip
                        content={(
                          <span className="openbitfun-model-settings__header-tooltip">
                            <span>{t('advancedSettings.customHeaders.hint')}</span>
                            <span>
                              {(requestSettings.custom_headers_mode || 'merge') === 'replace'
                                ? t('advancedSettings.customHeaders.modeReplaceHint')
                                : t('advancedSettings.customHeaders.modeMergeHint')}
                            </span>
                          </span>
                        )}
                        placement="top"
                      >
                        <span
                          className="openbitfun-model-settings__inline-header-info"
                          role="button"
                          tabIndex={0}
                          aria-label={t('advancedSettings.customHeaders.hint')}
                        >
                          <Icon name="info" size="sm" />
                        </span>
                      </Tooltip>
                    </span>
                    <span className="openbitfun-model-settings__inline-header-actions">
                      <Tooltip content={t('advancedSettings.customHeaders.modeMergeHint')} placement="top">
                        <Button
                          type="button"
                          variant={(requestSettings.custom_headers_mode || 'merge') === 'merge' ? 'fill' : 'outline'}
                          size="sm"
                          className="openbitfun-model-settings__mode-button"
                          onClick={() => updateRequestSettings({ custom_headers_mode: 'merge' })}
                        >
                          {t('advancedSettings.customHeaders.modeMerge')}
                        </Button>
                      </Tooltip>
                      <Tooltip content={t('advancedSettings.customHeaders.modeReplaceHint')} placement="top">
                        <Button
                          type="button"
                          variant={requestSettings.custom_headers_mode === 'replace' ? 'fill' : 'outline'}
                          size="sm"
                          className="openbitfun-model-settings__mode-button"
                          onClick={() => updateRequestSettings({ custom_headers_mode: 'replace' })}
                        >
                          {t('advancedSettings.customHeaders.modeReplace')}
                        </Button>
                      </Tooltip>
                    </span>
                  </span>
                )}
                multiline
                className="openbitfun-model-settings__custom-headers-row"
              >
                <div className="openbitfun-model-settings__row-control--stack">
                  <div className="openbitfun-model-settings__custom-headers">
                    {Object.entries(requestSettings.custom_headers || {}).map(([key, value], index) => (
                      <div key={index} className="openbitfun-model-settings__header-row">
                        <Input
                          value={key}
                          onChange={(e) => { const nh = { ...requestSettings.custom_headers }; const ov = nh[key]; delete nh[key]; if (e.target.value) nh[e.target.value] = ov; updateRequestSettings({ custom_headers: nh }); }}
                          placeholder={t('advancedSettings.customHeaders.keyPlaceholder')}
                          className="openbitfun-model-settings__header-key"
                          size="sm"
                        />
                        <Input
                          value={value}
                          onChange={(e) => { const nh = { ...requestSettings.custom_headers }; nh[key] = e.target.value; updateRequestSettings({ custom_headers: nh }); }}
                          placeholder={t('advancedSettings.customHeaders.valuePlaceholder')}
                          className="openbitfun-model-settings__header-value"
                          size="sm"
                        />
                        <Tooltip content={t('actions.delete')}>
                          <IconButton
                            aria-label={t('actions.delete')}
                            size="sm"
                            onClick={() => { const nh = { ...requestSettings.custom_headers }; delete nh[key]; updateRequestSettings({ custom_headers: Object.keys(nh).length > 0 ? nh : undefined }); }}
                            icon={<Icon name="xmark" size="sm" />}
                          />
                        </Tooltip>
                      </div>
                    ))}
                    <Button type="button" variant="outline" size="sm" onClick={() => updateRequestSettings({ custom_headers: { ...requestSettings.custom_headers, '': '' } })} className="openbitfun-model-settings__add-header-btn" leadingIcon={<Icon name="plus" size="sm" />}>{t('advancedSettings.customHeaders.addHeader')}</Button>
                  </div>
                </div>
              </ConfigPageRow>
              <ConfigPageRow
                label={(
                  <span className="openbitfun-model-settings__inline-header">
                    <span className="openbitfun-model-settings__inline-header-main">
                      <span>{t('advancedSettings.customRequestBody.label')}</span>
                      <Tooltip
                        content={(
                          <span className="openbitfun-model-settings__header-tooltip">
                            <span>{t('advancedSettings.customRequestBody.hint')}</span>
                            <span>{getCustomRequestBodyModeHint(editingConfig.provider, requestSettings.custom_request_body_mode)}</span>
                          </span>
                        )}
                        placement="top"
                      >
                        <span
                          className="openbitfun-model-settings__inline-header-info"
                          role="button"
                          tabIndex={0}
                          aria-label={t('advancedSettings.customRequestBody.hint')}
                        >
                          <Icon name="info" size="sm" />
                        </span>
                      </Tooltip>
                    </span>
                    <span className="openbitfun-model-settings__inline-header-actions">
                      <Tooltip content={t('advancedSettings.customRequestBody.modeMergeHint')} placement="top">
                        <Button
                          type="button"
                          variant={(requestSettings.custom_request_body_mode || 'merge') === 'merge' ? 'fill' : 'outline'}
                          size="sm"
                          className="openbitfun-model-settings__mode-button"
                          onClick={() => updateRequestSettings({ custom_request_body_mode: 'merge' })}
                        >
                          {t('advancedSettings.customRequestBody.modeMerge')}
                        </Button>
                      </Tooltip>
                      <Tooltip content={getCustomRequestBodyTrimHint(editingConfig.provider)} placement="top">
                        <Button
                          type="button"
                          variant={requestSettings.custom_request_body_mode === 'trim' ? 'fill' : 'outline'}
                          size="sm"
                          className="openbitfun-model-settings__mode-button"
                          onClick={() => updateRequestSettings({ custom_request_body_mode: 'trim' })}
                        >
                          {t('advancedSettings.customRequestBody.modeTrim')}
                        </Button>
                      </Tooltip>
                    </span>
                  </span>
                )}
                multiline
                className="openbitfun-model-settings__custom-request-body-row"
              >
                <div className="openbitfun-model-settings__row-control--stack">
                  <Textarea value={requestSettings.custom_request_body || ''} onChange={(e) => updateRequestSettings({ custom_request_body: e.target.value })} placeholder={t('advancedSettings.customRequestBody.placeholder')} rows={8} style={{ fontFamily: 'var(--openbitfun-type-code-md-font-family)', fontSize: 'var(--openbitfun-type-code-md-font-size)' }} />
                  {requestSettings.custom_request_body && requestSettings.custom_request_body.trim() !== '' && (() => {
                    try { JSON.parse(requestSettings.custom_request_body); return <small className="openbitfun-model-settings__json-status openbitfun-model-settings__json-status--success">{t('advancedSettings.customRequestBody.validJson')}</small>; }
                    catch { return <small className="openbitfun-model-settings__json-status openbitfun-model-settings__json-status--error">{t('advancedSettings.customRequestBody.invalidJson')}</small>; }
                  })()}
                </div>
              </ConfigPageRow>
              </>}
            </FieldGroup>
          )}
        </Disclosure>
      )
    );

    return (
      <>
        <div className={[
          'openbitfun-model-settings__form openbitfun-model-settings__form--modal',
          !isProviderScopedEditing && 'openbitfun-model-settings__form--single-model',
        ].filter(Boolean).join(' ')} data-openbitfun-component="model-settings" data-openbitfun-part="form">
          <div className="openbitfun-model-settings__form-content" data-openbitfun-component="model-settings" data-openbitfun-part="formBody">
            {showModelValidation && modelValidationMessage && (
              <ConfigFieldStatus status="error" message={modelValidationMessage} />
            )}
            {isProviderScopedEditing && (
              <ConfigPageSection
                title={t('editProviderSettingsTitle')}
                className="openbitfun-model-settings__edit-section openbitfun-model-settings__connection-section"
                bodySurface={false}
                fieldSurface="filled"
              >
                <div className={[
                  'openbitfun-model-settings__connection-row',
                  showSubscriptionAuthTag && 'openbitfun-model-settings__connection-row--single',
                ].filter(Boolean).join(' ')}>
                  <ConfigPageRow label={t('form.configName')} required={!providerIdentityLocked} align="center" wide>
                    {providerIdentityLocked ? (
                      <div className="openbitfun-model-settings__provider-identity">
                        <OverflowText className="openbitfun-model-settings__connection-value" data-testid="settings-model-provider-readonly">
                          {configuredProvider ? getProviderDisplayName(configuredProvider) : editingConfig.name}
                        </OverflowText>
                        {showSubscriptionAuthTag && (
                          <StatusPill tone="neutral" data-testid="settings-model-auth-readonly">
                            {t('subscriptionAuth.accountAuthentication')}
                          </StatusPill>
                        )}
                      </div>
                    ) : (
                      <Input
                        data-testid="settings-model-provider-name-input"
                        invalid={showModelValidation && missingModelFields.name}
                        required
                        value={editingConfig.name || ''}
                        onChange={(e) => setEditingConfig(prev => ({ ...prev, name: e.target.value }))}
                        placeholder={t('form.configNamePlaceholder')}
                        size="sm"
                      />
                    )}
                  </ConfigPageRow>
                  {!showSubscriptionAuthTag && renderAuthRow()}
                </div>
                {authIsSubscription && renderSubscriptionAccountRow()}
                {!authIsSubscription && (
                  <>
                    <div className={`openbitfun-model-settings__connection-row${automaticOpenCodeRouting ? ' openbitfun-model-settings__connection-row--single' : ''}`}>
                      {renderApiKeyRow(t('form.apiKey'))}
                      <OpenCodeModelQuota draft={{ ...editingConfig, id: editingConfig.id || configuredProvider?.id }} saved={configuredProvider}
                        active={isEditing && !managingSubscriptionProvider}
                        supported={canQueryModelQuotaOnSurface(Boolean(peerDevice?.peerMode.active), peerDevice?.currentPeerCapabilities ?? null)} />
                      {!automaticOpenCodeRouting && (
                        <ConfigPageRow label={t('form.provider')} align="center" wide>
                          <Select
                            data-testid="settings-model-request-format-select"
                            value={editingConfig.provider || 'openai'}
                            onValueChange={(value) => {
                              const provider = value as string;
                              resetRemoteModelDiscovery();
                              setEditingConfig(prev => {
                                // Saved providers move too, but only while their URL is still a preset.
                                const base_url = remapBaseUrlForFormat(
                                  currentTemplate?.baseUrlOptions,
                                  prev?.base_url || '',
                                  prev?.provider || 'openai',
                                  provider,
                                  currentTemplate?.baseUrl,
                                );
                                return {
                                  ...prev,
                                  provider,
                                  base_url,
                                  request_url: resolveRequestUrl(base_url, provider, prev?.model_name || '')
                                };
                              });
                            }}
                            placeholder={t('form.providerPlaceholder')}
                            options={requestFormatOptions}
                            size="sm"
                          />
                        </ConfigPageRow>
                      )}
                    </div>
                    <ConfigPageRow label={t('form.baseUrl')} required wide className="openbitfun-model-settings__endpoint-row">
                      <div className="openbitfun-model-settings__control-stack">
                        <div className="openbitfun-model-settings__endpoint-inputs">
                          {showEndpointPresetPicker && (
                            <Combobox
                              data-testid="settings-model-endpoint-preset-select"
                              invalid={showModelValidation && missingModelFields.baseUrl}
                              value={selectedEndpointPreset?.url ?? ''}
                              onValueChange={(value) => {
                                const url = value as string;
                                resetRemoteModelDiscovery();
                                setEditingConfig(prev => ({
                                  ...prev,
                                  base_url: url,
                                  request_url: resolveRequestUrl(url, prev?.provider || 'openai', prev?.model_name || ''),
                                }));
                              }}
                              placeholder={t('form.baseUrl')}
                              options={endpointPresetOptions.map(opt => ({
                                label: opt.note || requestFormatLabelMap[opt.format] || opt.format,
                                value: opt.url,
                              }))}
                              size="sm"
                            />
                          )}
                          <Input
                            data-testid="settings-model-base-url-input"
                            invalid={showModelValidation && missingModelFields.baseUrl}
                            required
                            type="url"
                            value={editingConfig.base_url || ''}
                            onChange={(e) => {
                              resetRemoteModelDiscovery();
                              setEditingConfig(prev => ({
                                ...prev,
                                base_url: e.target.value,
                                request_url: resolveRequestUrl(e.target.value, prev?.provider || 'openai', prev?.model_name || '')
                              }));
                            }}
                            onFocus={(e) => e.target.select()}
                            placeholder={isFromTemplate ? currentTemplate?.baseUrl : t('form.baseUrlPlaceholder')}
                            size="sm"
                          />
                        </div>
                        {editingConfig.base_url && !automaticOpenCodeRouting && (
                          <div className="openbitfun-model-settings__resolved-url">
                            <span className="openbitfun-model-settings__resolved-url-label">{t('form.resolvedUrlLabel')}</span>
                            <span className="openbitfun-model-settings__resolved-url-value">
                              {previewRequestUrl(editingConfig.base_url, editingConfig.provider || 'openai', selectedModelDrafts.length === 1 ? selectedModelDrafts[0].modelName : undefined)}
                            </span>
                          </div>
                        )}
                      </div>
                    </ConfigPageRow>
                  </>
                )}
              </ConfigPageSection>
            )}

            {isProviderScopedEditing ? (
              <ConfigPageSection
                title={t('title')}
                className="openbitfun-model-settings__edit-section openbitfun-model-settings__model-section"
                bodySurface={false}
                fieldSurface="filled"
                extra={(
                  <div className="openbitfun-model-settings__model-selection-actions">
                    <ModelDiscoveryPicker
                      open={modelPickerOpen}
                      onOpenChange={handleModelSelectionOpenChange}
                      options={fetchedOrPresetModelOptions}
                      value={selectedModelValues}
                      onValueChange={value => syncSelectedModelDrafts(value, editingConfig, false)}
                      loading={isFetchingRemoteModels}
                      fetched={remoteModelOptions.length > 0}
                      hint={modelFetchHint}
                      error={!!remoteModelsError}
                      invalid={showModelValidation && missingModelFields.model}
                      onRefresh={() => void fetchRemoteModels(editingConfig, true)}
                    />
                    <Button
                      ref={manualModelAddButtonRef}
                      data-testid="settings-model-add-custom-btn"
                      variant="fill"
                      size="xs"
                      disabled={isEditorSaving || isAddingCustomModel}
                      onClick={startManualModelDraft}
                    >
                      {t('providerSelection.addCustomModel')}
                    </Button>
                  </div>
                )}
              >
                {renderSelectedModelRows()}
              </ConfigPageSection>
            ) : (
              <>
                {renderSingleModelEditor()}
                {renderAdvancedSettings()}
              </>
            )}
            {isProviderScopedEditing && renderAdvancedSettings()}
          </div>

        </div>
      </>
    );
  };

  const handleSwitchZcodeEditorRegion = (
    region: SubscriptionProvider,
    group: SubscriptionAccount[],
    currentProvider: SubscriptionProvider,
  ) => {
    const account = group.find(item => item.provider === region);
    if (!account) return;
    resetRemoteModelDiscovery();
    setSelectedModelDrafts([]);
    setEditingConfig(prev => prev ? ({
      ...prev,
      name: prev.name === subscriptionConnectionName(group.find(item => item.provider === currentProvider) || account)
        ? subscriptionConnectionName(account) : prev.name,
      provider: account.suggested_format,
      base_url: account.suggested_base_url,
      request_url: '',
      model_name: '',
      auth: { type: 'subscription', provider: region },
    }) : prev);
    setEditingTargetKey(`new-provider:subscription:${region}:default`);
    setManagingSubscriptionProvider(region);
  };

  const renderSubscriptionManagerContent = (
    provider?: SubscriptionProvider,
    filter: SubscriptionProvider | 'all' = 'all',
  ) => (
    <SubscriptionManagerView
      provider={provider}
      filter={filter}
      subscriptionDialogMode={subscriptionDialogMode}
      subscriptionAccounts={subscriptionAccounts}
      accountInstances={accountInstances}
      providerIdentityLocked={providerIdentityLocked}
      canEditAccountPools={canEditAccountPools}
      canQuerySubscriptionQuota={canQuerySubscriptionQuota}
      peerModeActive={Boolean(peerDevice?.peerMode.active)}
      currentPeerCapabilities={peerDevice?.currentPeerCapabilities ?? null}
      accountSurface={accountSurface}
      modelDiscoverySurface={modelDiscoverySurface}
      modelConfigReady={modelConfigReady}
      showSubscriptionManager={showSubscriptionManager}
      managingSubscriptionProvider={managingSubscriptionProvider}
      subscriptionLoadError={subscriptionLoadError}
      subscriptionUnavailable={subscriptionUnavailable}
      isLoadingSubscriptions={isLoadingSubscriptions}
      loggingInProvider={loggingInProvider}
      subscriptionLoginPanel={subscriptionLoginPanel}
      subscriptionLoginClock={subscriptionLoginClock}
      subscriptionLoginAccountId={subscriptionLoginAccountId}
      refreshingSubscriptionProviders={refreshingSubscriptionProviders}
      quotaRefreshVersions={quotaRefreshVersions}
      subscriptionName={subscriptionName}
      subscriptionRegionName={subscriptionRegionName}
      subscriptionConnectionName={subscriptionConnectionName}
      onRefreshAccounts={refreshSubscriptionAccounts}
      onLogin={handleSubscriptionLogin}
      onCancelLogin={handleCancelSubscriptionLogin}
      onResetLoginPanel={() => {
        setSubscriptionLoginPanel(null);
        setSubscriptionLoginAccountId(null);
      }}
      onRefreshAccount={handleSubscriptionRefresh}
      onRequestLogout={requestSubscriptionLogout}
      onImportFromSubscription={handleImportFromSubscription}
      onCopyCode={handleCopySubscriptionCode}
      onOpenAuthorization={handleOpenSubscriptionAuthorization}
      onSwitchZcodeEditorRegion={handleSwitchZcodeEditorRegion}
      t={t}
    />
  );

  const renderModelCollectionItem = (config: AIModelConfigType, presentation: 'row' | 'card' = 'row') => {
    const isExpanded = expandedIds.has(config.id || '');
    const currentActivation = connectionTestEpochRef.current === accountSurface.epoch;
    const testResult = currentActivation && config.id ? testResults[config.id] : null;
    const isTesting = currentActivation && config.id ? !!testingConfigs[config.id] : false;
    const providerDisplayName = getProviderDisplayName(config);
    const modelDisplayName = getModelDisplayName(config);
    const modelLabel = config.model_name || modelDisplayName;
    const testStatusLabel = isTesting
      ? t('messages.testing')
      : testResult?.message.split('\n', 1)[0];

    const badge = (
      <>
        {presentation === 'row' && <span
          className="openbitfun-model-settings__meta-tag"
          data-openbitfun-component="model-settings"
          data-openbitfun-part="modelMeta"
        >
          {t(`category.${config.category}`)}
        </span>}
        {(isTesting || testResult) && (
          <span
            data-testid="settings-model-test-status"
            data-config-id={config.id || ''}
            data-model-id={config.model_name}
            data-model-name={config.model_name}
            data-status={isTesting ? 'testing' : testResult?.success ? 'success' : 'error'}
            className={`openbitfun-model-settings__status-dot ${isTesting ? 'is-testing' : testResult?.success ? 'is-success' : 'is-error'}`}
            role="status"
            aria-live="polite"
            aria-label={testStatusLabel}
            title={isTesting ? testStatusLabel : testResult?.message}
          />
        )}
      </>
    );

    const details = (
      <div
        className="openbitfun-model-settings__details"
        data-openbitfun-component="model-settings"
        data-openbitfun-part="modelDetails"
      >
        <div className="openbitfun-model-settings__details-section">
          <div className="openbitfun-model-settings__details-section-title">
            {t('details.basicInfo')}
          </div>
          <div className="openbitfun-model-settings__details-grid">
            <div className="openbitfun-model-settings__details-item">
              <span className="openbitfun-model-settings__details-label">{t('form.configName')}</span>
              <span className="openbitfun-model-settings__details-value">{providerDisplayName}</span>
            </div>
            <div className="openbitfun-model-settings__details-item">
              <span className="openbitfun-model-settings__details-label">{t('details.modelName')}</span>
              <span className="openbitfun-model-settings__details-value">{config.model_name}</span>
            </div>
            <div className="openbitfun-model-settings__details-item">
              <span className="openbitfun-model-settings__details-label">{t('details.contextWindow')}</span>
              <span className="openbitfun-model-settings__details-value">{i18nService.formatNumber(config.context_window ?? NEW_MODEL_CONTEXT_WINDOW_TOKENS)}</span>
            </div>
            <div className="openbitfun-model-settings__details-item openbitfun-model-settings__details-item--wide">
              <span className="openbitfun-model-settings__details-label">{t('details.apiUrl')}</span>
              <span className="openbitfun-model-settings__details-value">{config.base_url}</span>
            </div>
            {config.capabilities && config.capabilities.length > 0 && (
              <div className="openbitfun-model-settings__details-item openbitfun-model-settings__details-item--wide">
                <span className="openbitfun-model-settings__details-label">{t('details.capabilities')}</span>
                <div className="openbitfun-model-settings__details-tags">
                  {config.capabilities.map(capability => (
                    <span key={capability} className="openbitfun-model-settings__details-tag">
                      {t(`capabilities.${capability}`, { defaultValue: capability })}
                    </span>
                  ))}
                </div>
              </div>
            )}
          </div>
        </div>
        {testResult && (
          <div className="openbitfun-model-settings__details-section">
            <div className="openbitfun-model-settings__details-section-title">
              {t('actions.test')}
            </div>
            <div className={`openbitfun-model-settings__test-result ${testResult.success ? 'success' : 'error'}`}>
              {testResult.message}
            </div>
          </div>
        )}
      </div>
    );

    const control = (
      <>
        <span className="openbitfun-model-settings__model-enable">
          <Switch
            aria-label={t('pool.enableModel', { model: modelLabel })}
            checked={config.enabled}
            onChange={(e) => {
              void handleToggleEnabled(config, e.target.checked);
            }}
          />
        </span>
        <div
          className="openbitfun-model-settings__model-actions"
          data-openbitfun-component="model-settings"
          data-openbitfun-part="modelActions"
        >
          <Tooltip content={connectionTestSupported
            ? t('actions.test')
            : t('messages.testUnsupportedOnHost')}>
            <IconButton
              aria-label={t('actions.test')}
              size="sm"
              loading={isTesting}
              disabled={!connectionTestSupported}
              onClick={() => void handleTest(config)}
              icon={isTesting ? <Loader size={14} /> : <Wifi size={14} />}
            />
          </Tooltip>
          <Tooltip content={t('actions.edit')}>
            <IconButton
              aria-label={t('actions.edit')}
              size="sm"
              onClick={() => handleEdit(config)}
              icon={<Icon name="edit" size="sm" />}
            />
          </Tooltip>
          <Tooltip content={t('actions.delete')}>
            <IconButton
              aria-label={t('actions.delete')}
              tone="danger"
              size="sm"
              onClick={event => void requestDelete(config, event.currentTarget)}
              icon={<Icon name="delete" size="sm" />}
            />
          </Tooltip>
        </div>
      </>
    );

    if (presentation === 'card') {
      const roles = poolRoles.filter(role => role.modelId && role.modelId === config.id);
      const roleLabels = new Set(roles.map(role => role.label));
      const tags = getModelTags(config).filter(tag => !roleLabels.has(tag));
      return (
        <div key={config.id} className="openbitfun-model-settings__pool-item"
          data-openbitfun-component="model-settings" data-openbitfun-part="modelItem"
          data-openbitfun-state={!config.enabled ? 'disabled' : undefined}
          data-testid="settings-model-row" data-config-id={config.id || ''}
          data-model-id={config.model_name} data-model-name={config.model_name}>
          <Card appearance="subtle" padding="md" gap="sm" className="openbitfun-model-settings__pool-card">
            <CardHeader
              className="openbitfun-model-settings__pool-card-header"
              contentAlign="start"
              title={(
                <div className="openbitfun-model-settings__pool-card-title">
                  <OverflowText>{modelLabel}</OverflowText>
                  {(isTesting || testResult) && badge}
                </div>
              )}
              description={(roles.length > 0 || tags.length > 0) ? (
                <div className="openbitfun-model-settings__pool-tags">
                  {roles.map(role => <StatusPill key={role.label} tone="neutral">{role.label}</StatusPill>)}
                  {tags.map(tag => <StatusPill key={tag} tone="neutral">{tag}</StatusPill>)}
                </div>
              ) : undefined}
            />
            <CardFooter align="between" className="openbitfun-model-settings__pool-card-footer">
              <OverflowText className="openbitfun-model-settings__pool-card-source">
                {providerDisplayName}
              </OverflowText>
              <ModelPoolCardActions
                modelLabel={modelLabel}
                enabled={config.enabled}
                isTesting={isTesting}
                connectionTestSupported={connectionTestSupported}
                onEdit={() => handleEdit(config)}
                onTest={() => void handleTest(config)}
                onDelete={trigger => void requestDelete(config, trigger)}
                onEnabledChange={enabled => void handleToggleEnabled(config, enabled)}
              />
            </CardFooter>
          </Card>
        </div>
      );
    }

    return (
      <ConfigCollectionItem
        key={config.id}
        label={modelLabel}
        badge={badge}
        control={control}
        details={details}
        expanded={isExpanded}
        onToggle={() => config.id && toggleExpanded(config.id)}
        toggleOnRowClick
        disabled={!config.enabled}
        detailsDisabled={false}
        data-testid="settings-model-row"
        data-config-id={config.id || ''}
        data-model-id={config.model_name}
        data-model-name={config.model_name}
        data-openbitfun-component="model-settings"
        data-openbitfun-part="modelItem"
        data-openbitfun-state={[isExpanded && 'expanded', !config.enabled && 'disabled'].filter(Boolean).join(' ') || undefined}
      />
    );
  };

  const streamTtftTimeoutLabel = (
    <span className="openbitfun-model-settings__inline-header-main">
      <span>{t('streamTtftTimeout.label')}</span>
      <Tooltip content={t('streamTtftTimeout.hint')} placement="top">
        <span
          className="openbitfun-model-settings__inline-header-info"
          role="button"
          tabIndex={0}
          aria-label={t('streamTtftTimeout.hint')}
        >
          <Icon name="info" size="sm" />
        </span>
      </Tooltip>
    </span>
  );

  const streamIdleTimeoutLabel = (
    <span className="openbitfun-model-settings__inline-header-main">
      <span>{t('streamIdleTimeout.label')}</span>
      <Tooltip content={t('streamIdleTimeout.hint')} placement="top">
        <span
          className="openbitfun-model-settings__inline-header-info"
          role="button"
          tabIndex={0}
          aria-label={t('streamIdleTimeout.hint')}
        >
          <Icon name="info" size="sm" />
        </span>
      </Tooltip>
    </span>
  );
  const reasoningPanelDraft = reasoningPanelDraftKey
    ? selectedModelDrafts.find(draft => draft.key === reasoningPanelDraftKey)
    : undefined;
  const reasoningPanelProjection = reasoningPanelDraft
    ? resolveDraftReasoningProjection(reasoningPanelDraft)
    : undefined;
  const reasoningPanelProjectionRequest = reasoningPanelDraft && editingConfig
    ? {
      provider: editingConfig.provider || 'openai',
      modelName: reasoningPanelDraft.modelName,
      baseUrl: editingConfig.base_url || '',
      contextWindow: reasoningPanelDraft.contextWindow,
      maxTokens: reasoningPanelDraft.maxTokens,
    }
    : undefined;
  const updateReasoningPanelDraft = (result: ReasoningConfigApplyResult) => {
    if (!reasoningPanelDraft) return;
    updateModelDraft(reasoningPanelDraft.key, {
      reasoning: result.reasoning,
      reasoningProjectionCatalog: result.projectionCatalog,
      reasoningProjectionSnapshot: {
        catalog: result.projectionCatalog,
        projection: result.projection,
      },
    });
  };
  const finishReasoningPanel = () => {
    reasoningPanelInitialRef.current = null;
    setReasoningPanelDraftKey(null);
  };
  const cancelReasoningPanel = () => {
    const initial = reasoningPanelInitialRef.current;
    if (reasoningPanelDraft && initial?.key === reasoningPanelDraft.key) {
      updateModelDraft(reasoningPanelDraft.key, {
        reasoning: cloneReasoningConfig(initial.reasoning),
        reasoningProjectionCatalog: initial.reasoningProjectionCatalog,
        reasoningProjectionSnapshot: initial.reasoningProjectionSnapshot,
      });
    }
    finishReasoningPanel();
  };
  const pendingConfigSummary = (
    <span className="openbitfun-model-settings__pool-caption" role="status">
      {isConfigLoading ? t('messages.loading') : tDefault('messages.loadFailed')}
    </span>
  );
  const renderSectionLoadState = (state: 'loading' | 'ready' | 'error', onRetry: () => Promise<void>) => (
    state === 'loading' ? (
      <ConfigLoadingState label={t('messages.loading')} variant="list" />
    ) : state === 'error' ? (
      <ConfigRetryState message={t('messages.loadFailedLocked')} retryLabel={t('messages.retry')}
        onRetry={() => void onRetry()} />
    ) : null
  );
  const streamTimeoutPlaceholder = streamTimeoutLoadState === 'loading'
    ? t('messages.loading')
    : streamTimeoutLoadState === 'error' ? tDefault('messages.loadFailed') : undefined;
  const showProviderBrandHeader = !!editingConfig && !editingConfig.id
    && !modelPanelDraft && !reasoningPanelDraft && !managingSubscriptionProvider;
  const editorProviderId = editingConfig
    ? subscriptionProviderOf(editingConfig.auth) || selectedProviderId || getProviderTemplateId(editingConfig)
    : undefined;
  const editorBrandId = editorProviderId === 'openai' ? 'codex'
    : editorProviderId === 'anthropic' ? 'claude-code' : editorProviderId;
  const editorUsesSubscription = !!editingConfig && !!subscriptionProviderOf(editingConfig.auth);
  const editorProviderName = editingTargetKey === 'new-provider:custom' && !editorUsesSubscription
    ? t('providerSelection.customTitle')
    : editingConfig ? getProviderDisplayName(editingConfig) : t('newProvider');

  const isZh = i18n?.language?.startsWith('zh') ?? true;
  const askAiModelPrompt = isZh
    ? '帮我管理 AI 模型配置：先列出我当前已配置的模型和默认分配，然后告诉我你想添加或调整哪个模型（我会先让你确认再执行）。'
    : 'Help me manage my AI models: list my current configured models and default assignments first, then help me add or update models.';
  const timeoutSummaryParts: string[] = [];
  if (streamTtftTimeoutInput.trim()) {
    timeoutSummaryParts.push(`TTFT ${streamTtftTimeoutInput.trim()}s`);
  }
  if (streamIdleTimeoutInput.trim()) {
    timeoutSummaryParts.push(`${isZh ? '空闲' : 'Idle'} ${streamIdleTimeoutInput.trim()}s`);
  }
  const advancedSummary = timeoutSummaryParts.length > 0
    ? timeoutSummaryParts.join(' · ')
    : (isZh ? '默认超时 · 代理入口' : 'Default timeouts · Proxy');

  return (
    <ConfigPageLayout className="openbitfun-model-settings" data-openbitfun-component="model-settings" data-openbitfun-part="root" data-openbitfun-view="settings">
      <ConfigPageHeader
        title={t('title')}
        extra={(
          <div className="openbitfun-model-settings__header-actions">
            <Button
              type="button"
              variant="secondary"
              size="sm"
              onClick={() => openChatWithSettingsPrompt(askAiModelPrompt)}
            >
              <Sparkles size={14} aria-hidden="true" />
              <span>{isZh ? '让 AI 帮我配' : 'Configure with AI'}</span>
            </Button>
            <Button
              size="sm"
              variant="primary"
              onClick={handleCreateNew}
              disabled={!modelConfigReady}
              leadingIcon={<Icon name="plus" size="sm" />}
            >
              {t('actions.addModel')}
            </Button>
          </div>
        )}
      />

      <ConfigPageContent className="openbitfun-model-settings__content">
        <div className="openbitfun-model-settings__tabs-bar">
          <SegmentedControl
            variant="pills"
            tone="neutral"
            size="sm"
            aria-label={t('title')}
            value={activeModelTab}
            onValueChange={value => setActiveModelTab(value as 'pool' | 'providers' | 'subscriptions')}
            options={[
              {
                value: 'pool',
                label: isZh
                  ? `默认与模型池${modelConfigReady ? ` (${aiModels.length})` : ''}`
                  : `Defaults & Models${modelConfigReady ? ` (${aiModels.length})` : ''}`,
              },
              {
                value: 'providers',
                label: isZh
                  ? `API 与网关${modelConfigReady ? ` (${apiProviderGroups.length})` : ''}`
                  : `API & Gateways${modelConfigReady ? ` (${apiProviderGroups.length})` : ''}`,
              },
              {
                value: 'subscriptions',
                label: isZh
                  ? `订阅与渠道同步${modelConfigReady && subscriptionServiceCount > 0 ? ` (${subscriptionServiceCount})` : ''}`
                  : `Subscriptions & Sync${modelConfigReady && subscriptionServiceCount > 0 ? ` (${subscriptionServiceCount})` : ''}`,
              },
            ]}
          />
        </div>

        <div
          role="tabpanel"
          hidden={activeModelTab !== 'pool'}
          className="openbitfun-model-settings__tab-panel"
        >
          <ConfigPageSection title={t('sections.pool')} bodySurface={false}>
            <div className="openbitfun-model-settings__pool-slots">
              <DefaultModelConfig compact models={aiModels} defaultModels={poolDefaults}
                loading={isConfigLoading} disabled={configLoadError} onDefaultModelsChange={setPoolDefaults} />
            </div>
            {hasSuspendedEditorDraft && (
              <ConfigActionBar status="unsaved" statusMessage={t('draftClose.retainedHint')}
                saveLabel={t('draftClose.continueEditing')} discardLabel={t('draftClose.discardDraft')}
                onSave={() => setIsEditing(true)} onDiscard={closeEditingModal} />
            )}
            <div className="openbitfun-model-settings__pool-toolbar">
              <SearchField size="sm" value={poolQuery}
                onChange={event => setPoolQuery(event.target.value)} placeholder={t('pool.search')}
                aria-label={t('pool.search')} />
              <Select size="sm" value={poolCapability} aria-label={t('pool.capabilityFilter')}
                onValueChange={value => setPoolCapability(String(value) as ModelCapability | '')}
                options={[
                  { value: '', label: t('pool.allCapabilities') },
                  { value: 'text_chat', label: t('capabilities.text_chat') },
                  { value: 'image_understanding', label: t('capabilities.image_understanding') },
                  { value: 'speech_recognition', label: t('capabilities.speech_recognition') },
                  { value: 'function_calling', label: t('capabilities.function_calling') },
                ]} />
              <Select size="sm" value={poolProvider} aria-label={t('pool.providerFilter')}
                disabled={!modelConfigReady}
                onValueChange={value => setPoolProvider(String(value))}
                options={[{ value: '', label: t('pool.allProviders') }, ...poolProviderOptions]} />
            </div>
            {!modelConfigReady ? (
              renderSectionLoadState(isConfigLoading ? 'loading' : 'error', loadConfig)
            ) : aiModels.length > 0 ? (
              <>
                {visiblePoolModels.length > 0 ? (
                  <ModelPoolGrid
                    models={visiblePoolModels}
                    poolRoles={poolRoles}
                    testingConfigs={testingConfigs}
                    testResults={testResults}
                    currentActivation={connectionTestEpochRef.current === accountSurface.epoch}
                    connectionTestSupported={connectionTestSupported}
                    testingLabel={t('messages.testing')}
                    actionsRef={poolCardActionsRef}
                  />
                ) : (
                  <ConfigEmptyState icon={<Wifi aria-hidden="true" />} description={t('pool.noMatches')}
                    actions={<Button size="sm" onClick={() => { setPoolQuery(''); setPoolCapability(''); setPoolProvider(''); }}>{t('pool.clearFilter')}</Button>} />
                )}
              </>
            ) : (
              <ConfigEmptyState data-openbitfun-component="model-settings" data-openbitfun-part="empty"
                icon={<Wifi aria-hidden="true" />} description={t('pool.empty')}
                actions={<Button size="sm" onClick={() => { setSubscriptionDialogMode('import'); setShowSubscriptionManager(true); }} leadingIcon={<Icon name="plus" size="sm" />}>{t('acquisition.addSubscription')}</Button>} />
            )}
          </ConfigPageSection>

          <ConfigDisclosureGroup
            title={t('sections.more')}
            summaryValue={advancedSummary}
            className="openbitfun-model-settings__more-settings"
          >
            <div className="openbitfun-model-settings__advanced-sections">
              <ConfigPageSection
                title={t('streamIdleTimeout.title')}
              >
                <ConfigPageRow
                  label={streamTtftTimeoutLabel}
                  align="center"
                  compact
                >
                  <Input
                    value={streamTtftTimeoutInput}
                    onChange={(e) => setStreamTtftTimeoutInput(e.target.value)}
                    placeholder={streamTimeoutPlaceholder ?? t('streamTtftTimeout.placeholder')}
                    disabled={streamTimeoutLoadState !== 'ready'}
                    size="sm"
                  />
                </ConfigPageRow>
                <ConfigPageRow
                  label={streamIdleTimeoutLabel}
                  align="center"
                  compact
                >
                  <Input
                    value={streamIdleTimeoutInput}
                    onChange={(e) => setStreamIdleTimeoutInput(e.target.value)}
                    placeholder={streamTimeoutPlaceholder ?? t('streamIdleTimeout.placeholder')}
                    disabled={streamTimeoutLoadState !== 'ready'}
                    size="sm"
                  />
                </ConfigPageRow>
                {renderSectionLoadState(streamTimeoutLoadState, loadStreamTimeouts)}
                {streamTimeoutLoadState === 'ready' && <ConfigActionBar
                  status={isStreamTimeoutSaving
                    ? 'saving'
                    : streamTimeoutSaveError
                      ? 'error'
                      : isStreamTimeoutDirty
                        ? 'unsaved'
                        : 'saved'}
                  statusMessage={streamTimeoutSaveError}
                  saving={isStreamTimeoutSaving}
                  saveDisabled={isStreamTimeoutInvalid || !isStreamTimeoutDirty}
                  discardDisabled={!isStreamTimeoutDirty}
                  saveLabel={t('streamIdleTimeout.save')}
                  onSave={() => void handleSaveStreamTimeouts()}
                  onDiscard={discardStreamTimeoutDraft}
                />}
              </ConfigPageSection>

              <ConfigPageSection
                title={tDefault('sections.proxy')}
              >
                <ConfigPageRow
                  label={tDefault('sections.proxy')}
                  hint={t('proxyMovedHint', { defaultValue: '网络代理已独立到「应用与环境 → 网络与代理」统一配置' })}
                  align="center"
                  compact
                >
                  <Button
                    size="sm"
                    variant="outline"
                    onClick={() => useSettingsStore.getState().openPage('application.network')}
                  >
                    {t('openNetworkProxyPage', { defaultValue: '前往网络与代理' })}
                  </Button>
                </ConfigPageRow>
              </ConfigPageSection>
            </div>
          </ConfigDisclosureGroup>
        </div>

        <div
          role="tabpanel"
          hidden={activeModelTab !== 'providers'}
          className="openbitfun-model-settings__tab-panel"
        >
          <ConfigPageSection title={t('acquisition.api')}>
            <ConfigPageRow multiline className="openbitfun-model-settings__acquisition-row"
              label={(
                <div className="openbitfun-model-settings__import-row">
                  <div className="openbitfun-model-settings__import-heading">
                    <span>{t('acquisition.api')}</span>
                    {modelConfigReady && apiProviderGroups.length > 0 && (
                      <span className="openbitfun-model-settings__pool-caption">
                        {t('acquisition.configuredSummary', {
                          providers: i18nService.formatNumber(apiProviderGroups.length),
                          models: i18nService.formatNumber(aiModels.length - subscriptionModelCount),
                        })}
                      </span>
                    )}
                  </div>
                  <Button size="sm" onClick={handleCreateNew} disabled={!modelConfigReady} leadingIcon={<Icon name="plus" size="sm" />}>
                    {t('actions.addProvider')}
                  </Button>
                </div>
              )}
            >
              {!modelConfigReady ? pendingConfigSummary : apiProviderGroups.length > 0 ? (
                <ul className="openbitfun-model-settings__import-summary" aria-label={t('acquisition.api')}>
                  {apiProviderGroups.map(group => (
                    <li key={group.key} className="openbitfun-model-settings__import-item">
                      <Capsule size="sm" actionPlacement="reserved" action={(
                        <Tooltip content={t('actions.deleteProvider')} trigger="hover-focus">
                          <IconButton
                            className="openbitfun-model-settings__source-pill-delete"
                            aria-label={`${t('actions.deleteProvider')}: ${group.providerName}`}
                            size="xs"
                            shape="circle"
                            variant="quiet"
                            tone="danger"
                            onClick={() => void requestProviderDelete(group)}
                            icon={<Icon name="delete" size="xs" />}
                          />
                        </Tooltip>
                      )}>
                        <Tooltip content={group.models[0].base_url} trigger="hover-focus">
                          <Button size="sm" variant="outline" className="openbitfun-model-settings__source-pill"
                            aria-label={t('acquisition.configureProvider', { provider: group.providerName })}
                            onClick={() => handleEditProvider(group.models[0])}>
                            {group.providerName}
                          </Button>
                        </Tooltip>
                      </Capsule>
                    </li>
                  ))}
                </ul>
              ) : <span className="openbitfun-model-settings__pool-caption">{t('acquisition.noneConfigured')}</span>}
            </ConfigPageRow>
            <MagpieSourceSection models={aiModels} ready={modelConfigReady} onModelsChange={setAiModels}
              onManual={() => requestEditorOpen('new-provider:magpie', () => handleSelectProvider('magpie'))}
              onRemoveModel={(config, trigger) => { void requestDelete(config, trigger); }} />
            <ConfigPageRow
              align="center"
              compact
              label={tMedia('title')}
              hint={t('mediaMovedHint', { defaultValue: '图像生成、语音输入（STT）与实时语音通话已拆分至独立页面管理' })}
            >
              <Button
                size="sm"
                variant="outline"
                onClick={() => useSettingsStore.getState().openPage('ai.media')}
              >
                {t('openMediaVoicePage', { defaultValue: '前往语音与媒体' })}
              </Button>
            </ConfigPageRow>
          </ConfigPageSection>
        </div>

        <div
          role="tabpanel"
          hidden={activeModelTab !== 'subscriptions'}
          className="openbitfun-model-settings__tab-panel"
        >
          <ConfigPageSection title={t('acquisition.subscriptions')}>
            <ConfigPageRow multiline className="openbitfun-model-settings__acquisition-row"
              label={(
                <div className="openbitfun-model-settings__import-row">
                  <div className="openbitfun-model-settings__import-heading">
                    <span>{t('acquisition.subscriptions')}</span>
                    {modelConfigReady && subscriptionProviderGroups.length > 0 && (
                      <span className="openbitfun-model-settings__pool-caption">
                        {t('acquisition.importedSummary', {
                          providers: i18nService.formatNumber(subscriptionServiceCount),
                          models: i18nService.formatNumber(subscriptionModelCount),
                        })}
                      </span>
                    )}
                  </div>
                  <Button size="sm" onClick={() => { setSubscriptionDialogMode('import'); setShowSubscriptionManager(true); }} leadingIcon={<Icon name="plus" size="sm" />}>
                    {t('acquisition.addSubscription')}
                  </Button>
                </div>
              )}
            >
              <div className="openbitfun-model-settings__subscription-summary" data-testid="settings-subscription-services">
                {subscriptionLoadError && (
                  <ConfigRetryState message={t('acquisition.loadFailed')} retryLabel={t('messages.retry')}
                    loading={isLoadingSubscriptions} onRetry={() => void refreshSubscriptionAccounts()} />
                )}
                {subscriptionProviderGroups.length > 0 || unconfiguredSubscriptionAccounts.length > 0 ? (
                  <SubscriptionCapsuleList key={accountSurface.key('subscription-capsules')}
                    label={t('acquisition.subscriptions')} moreLabel={t('acquisition.more')}
                    onMore={() => { setSubscriptionDialogMode('accounts'); setShowSubscriptionManager(true); }}>
                    {subscriptionProviderGroups.map(group => (
                      <li key={group.key} className="openbitfun-model-settings__import-item">
                        <Capsule size="sm" actionPlacement="reserved" action={(
                          <Tooltip content={t('actions.deleteProvider')} trigger="hover-focus">
                            <IconButton
                              className="openbitfun-model-settings__source-pill-delete"
                              aria-label={`${t('actions.deleteProvider')}: ${group.providerName}`}
                              size="xs"
                              shape="circle"
                              variant="quiet"
                              tone="danger"
                              onClick={() => void requestProviderDelete(group)}
                              icon={<Icon name="delete" size="xs" />}
                            />
                          </Tooltip>
                        )}>
                          <Button size="sm" variant="outline" className="openbitfun-model-settings__source-pill"
                            aria-label={t('acquisition.configureProvider', { provider: group.label })}
                            onClick={() => handleEditProvider(group.models[0])}>
                            {group.label}
                          </Button>
                        </Capsule>
                      </li>
                    ))}
                    {unconfiguredSubscriptionAccounts.map(({ account, accountId, enabled }) => (
                      <li key={`${account.provider}:${accountId}`} className="openbitfun-model-settings__import-item" data-account-id={accountId}>
                        <Button size="sm" variant="outline" onClick={() => { setSubscriptionDialogMode('accounts'); setShowSubscriptionManager(true); }}>
                          {subscriptionName(account)} · {subscriptionAccountDescriptor(account, accountId, enabled)}
                        </Button>
                      </li>
                    ))}
                  </SubscriptionCapsuleList>
                ) : !modelConfigReady ? pendingConfigSummary
                  : isLoadingSubscriptions ? <ConfigLoadingState label={t('subscriptionAuth.loadingAccount')} variant="list" />
                    : !subscriptionLoadError && <span className="openbitfun-model-settings__pool-caption">{t('acquisition.noneImported')}</span>}
              </div>
            </ConfigPageRow>
            <ConfigPageRow
              align="center"
              compact
              label={(
                <span className="openbitfun-model-settings__channel-sync-heading">
                  <span>{t('channelSync.title')}</span>
                  {lastChannelSync && (
                    <StatusPill tone="success" shape="pill">
                      {t('channelSync.rowSyncedSummary', {
                        channel: lastChannelSync.channelName,
                        count: i18nService.formatNumber(lastChannelSync.count),
                      })}
                    </StatusPill>
                  )}
                </span>
              )}
              hint={t('channelSync.rowDescription')}
            >
              <Button
                size="sm"
                data-testid="settings-model-open-channel-sync-btn"
                onClick={() => setShowChannelSync(true)}
              >
                {t('channelSync.actions.configure')}
              </Button>
            </ConfigPageRow>
          </ConfigPageSection>
        </div>
      </ConfigPageContent>

      <Dialog
        open={showChannelSync}
        onOpenChange={setShowChannelSync}
        preset="panel"
        size="lg"
        className="openbitfun-model-settings__channel-sync-dialog"
      >
        <DialogHeader>
          <DialogHeading>
            <DialogTitle>{t('channelSync.title')}</DialogTitle>
          </DialogHeading>
          <DialogClose />
        </DialogHeader>
        <DialogBody>
          <ChannelSyncPanel
            onApplied={(payload, channelName) => {
              if (payload.applied.length > 0) {
                setLastChannelSync({ channelName, count: payload.applied.length });
              }
              if (payload.applied.some(item => item.targetId === 'flint')) {
                void loadConfig();
              }
            }}
          />
        </DialogBody>
      </Dialog>

      <Dialog open={showSubscriptionManager}
        className="openbitfun-model-settings__subscription-dialog"
        preset="panel"
        onOpenChange={open => {
          if (open || loggingInProvider) return;
          setShowSubscriptionManager(false);
          if (subscriptionDialogMode === 'import') {
            setSubscriptionLoginPanel(null);
            setSubscriptionLoginAccountId(null);
          }
        }}>
        <DialogHeader>
          <DialogHeading>
            <DialogTitle>{subscriptionDialogMode === 'import' && subscriptionLoginPanel
              ? t('subscriptionAuth.loginTitle', { provider: t(`subscriptionAuth.products.${isZcodeProvider(subscriptionLoginPanel.provider) ? 'zcode' : subscriptionLoginPanel.provider}`) })
              : t(subscriptionDialogMode === 'import' ? 'acquisition.importTitle' : 'subscriptionAuth.manageAccount')}</DialogTitle>
          </DialogHeading>
          <DialogHeaderActions>
            {subscriptionDialogMode === 'accounts' && <Tooltip content={t('subscriptionAuth.rescan')}>
              <IconButton size="sm" aria-label={t('subscriptionAuth.rescan')}
                onClick={() => void refreshSubscriptionAccounts(true)} disabled={isLoadingSubscriptions}
                icon={<Icon name="refresh" size="sm" />} />
            </Tooltip>}
            <DialogClose disabled={!!loggingInProvider} />
          </DialogHeaderActions>
        </DialogHeader>
        <DialogBody>
          {subscriptionDialogMode === 'accounts' ? (
            <SubscriptionProviderBrowser key={accountSurface.key('subscription-browser')}
              disabled={!!loggingInProvider}
              providers={groupSubscriptionServices(availableSubscriptionAccounts.filter(item => item.account.connected).map(item => item.account)).map(group => ({
                value: isZcodeProvider(group[0].provider) ? 'zcode' : group[0].provider,
                label: subscriptionName(group[0]),
                icon: getProductBrandIcon(group[0].provider)
                  ? <ProductBrandIcon productId={group[0].provider} size="100%" /> : undefined,
              }))}>
              {filter => renderSubscriptionManagerContent(undefined, filter)}
            </SubscriptionProviderBrowser>
          ) : renderSubscriptionManagerContent()}
        </DialogBody>
      </Dialog>

      <Dialog open={showProviderManager} onOpenChange={setShowProviderManager} preset="panel">
        <DialogHeader>
          <DialogHeading><DialogTitle>{t('pool.manageConnections')}</DialogTitle></DialogHeading>
          <DialogClose />
        </DialogHeader>
        <DialogBody>
          <ConfigPageSection
            className="openbitfun-model-settings__models-section"
            bodySurface={false}
            title={tDefault('sections.providers')}
            extra={(
              <Tooltip content={t('actions.addProvider')}>
                <IconButton
                  aria-label={t('actions.addProvider')}
                  size="sm"
                  onClick={handleCreateNew}
                  icon={<Icon name="plus" size="md" />}
                />
              </Tooltip>
            )}
          >
            {hasSuspendedEditorDraft && (
              <ConfigActionBar
                status="unsaved"
                statusMessage={t('draftClose.retainedHint')}
                saveLabel={t('draftClose.continueEditing')}
                discardLabel={t('draftClose.discardDraft')}
                onSave={() => setIsEditing(true)}
                onDiscard={closeEditingModal}
              />
            )}
            {aiModels.length === 0 ? (
              <ConfigEmptyState
                data-openbitfun-component="model-settings"
                data-openbitfun-part="empty"
                icon={<Wifi aria-hidden="true" />}
                description={t('empty.noModels')}
                actions={(
                  <Button data-testid="settings-model-create-first-config-btn" variant="primary" size="sm" onClick={handleCreateNew} leadingIcon={<Icon name="plus" size="sm" />}>
                    {t('actions.createFirst')}
                  </Button>
                )}
              />
            ) : (
              <div className="openbitfun-model-settings__collection" data-openbitfun-component="model-settings" data-openbitfun-part="collection" data-testid="settings-model-list">
                {providerGroups.map(group => {
                  const isExpanded = expandedProviderGroupKeys.has(group.key);

                  return (
                    <div
                      key={group.key}
                      className="openbitfun-model-settings__provider-group"
                      data-openbitfun-component="model-settings"
                      data-openbitfun-part="providerGroup"
                      data-openbitfun-state={isExpanded ? 'expanded' : undefined}
                    >
                      <div
                        className="openbitfun-model-settings__provider-group-header"
                        data-openbitfun-component="model-settings"
                        data-openbitfun-part="providerGroupHeader"
                        data-expanded={isExpanded ? 'true' : 'false'}
                      >
                        <button
                          type="button"
                          className="openbitfun-model-settings__provider-group-toggle"
                          aria-expanded={isExpanded}
                          aria-label={`${tComponents(isExpanded ? 'tooltip.collapse' : 'tooltip.expand')} ${group.providerName}`}
                          onClick={() => toggleProviderGroup(group.key)}
                        >
                          <Icon
                            name={isExpanded ? 'chevron-down' : 'chevron-right'}
                            size="sm"
                            className="openbitfun-model-settings__provider-group-chevron"
                            aria-hidden="true"
                          />
                          <span className="openbitfun-model-settings__provider-group-title" data-openbitfun-component="model-settings" data-openbitfun-part="providerGroupTitle">
                            <span>{group.providerName}</span>
                            <span className="openbitfun-model-settings__provider-group-count">{group.models.length}</span>
                            <span className="openbitfun-model-settings__meta-tag">
                              {requestFormatLabelMap[group.models[0]?.provider || 'openai'] || (group.models[0]?.provider || 'openai')}
                            </span>
                          </span>
                        </button>
                        <div className="openbitfun-model-settings__provider-group-actions" data-openbitfun-component="model-settings" data-openbitfun-part="providerGroupActions">
                          <Tooltip content={t('actions.edit')}>
                            <IconButton
                              aria-label={t('actions.edit')}
                              size="sm"
                              onClick={() => handleEditProvider(group.models[0])}
                              icon={<Icon name="edit" size="sm" />}
                            />
                          </Tooltip>
                          <Tooltip content={t('actions.deleteProvider')}>
                            <IconButton
                              aria-label={`${t('actions.deleteProvider')}: ${group.providerName}`}
                              tone="danger"
                              size="sm"
                              onClick={() => void requestProviderDelete(group)}
                              icon={<Icon name="delete" size="sm" />}
                            />
                          </Tooltip>
                        </div>
                      </div>
                      {isExpanded && (
                        <div className="openbitfun-model-settings__provider-group-list" data-openbitfun-component="model-settings" data-openbitfun-part="providerGroupList">
                          {group.models.map(config => renderModelCollectionItem(config))}
                        </div>
                      )}
                    </div>
                  );
                })}
              </div>
            )}
          </ConfigPageSection>
        </DialogBody>
      </Dialog>

      <Dialog open={showTagSyncNotice} onOpenChange={setShowTagSyncNotice} preset="panel">
        <DialogHeader>
          <DialogHeading><DialogTitle>{t('pool.syncTags')}</DialogTitle></DialogHeading>
          <DialogClose />
        </DialogHeader>
        <DialogBody><p>{t('pool.recommendationsUnavailable')}</p></DialogBody>
        <DialogFooter appearance="floating">
          <Button size="sm" variant="primary" onClick={() => setShowTagSyncNotice(false)}>{t('pool.acknowledge')}</Button>
        </DialogFooter>
      </Dialog>
      <Dialog
        open={!!subscriptionLogoutRequest}
        onOpenChange={(nextOpen) => { if (!nextOpen) setSubscriptionLogoutRequest(null); }}
        preset="panel"
        closeOnPointerOutside={false}
      >
        <DialogHeader>
          <DialogHeading>
            <DialogTitle>{t(subscriptionRemovalCopy.title)}</DialogTitle>
          </DialogHeading>
          <DialogClose />
        </DialogHeader>
        <DialogBody inset="none">
          <div className="openbitfun-model-settings__subscription-logout-confirm" data-openbitfun-component="model-settings" data-openbitfun-part="logoutConfirm">
            <p>
              {subscriptionLogoutRequest?.affectedModels.length
                ? t('subscriptionAuth.logoutAffectedModels', {
                  count: subscriptionLogoutRequest.affectedModels.length,
                })
                : t('subscriptionAuth.logoutNoAffectedModels')}
            </p>
            {!!subscriptionLogoutRequest?.affectedModels.length && (
              <ScrollArea className="openbitfun-model-settings__subscription-logout-list">
                <ul>
                  {subscriptionLogoutRequest.affectedModels.map((model) => (
                    <li key={model.id}>{model.name} · {model.model_name}</li>
                  ))}
                </ul>
              </ScrollArea>
            )}
            <p>{t(subscriptionRemovalCopy.consequence)}</p>
          </div>
        </DialogBody>
        <DialogFooter appearance="floating">{(
          <>
            <Button
              size="sm"
              variant="fill"
              onClick={() => setSubscriptionLogoutRequest(null)}
            >
              {t('subscriptionAuth.cancel')}
            </Button>
            <Button
              size="sm"
              variant="primary"
              tone="danger"
              onClick={() => void confirmSubscriptionLogout()}
            >
              {t(subscriptionRemovalCopy.confirm)}
            </Button>
          </>
        )}</DialogFooter>
      </Dialog>

      <Dialog
        open={isEditing && !!editingConfig}
        onOpenChange={(nextOpen) => {
          if (!nextOpen && !isEditorSaving && !(managingSubscriptionProvider && loggingInProvider)) {
            requestCloseEditingModal();
          }
        }}
        className="openbitfun-model-settings__editor-dialog"
        preset="panel"
      >
        <DialogHeader>
          {(modelPanelDraft || managingSubscriptionProvider) && !reasoningPanelDraft && (
            <DialogHeaderLeading>
              <IconButton
                variant="quiet"
                size="sm"
                aria-label={t('actions.back')}
                data-testid="settings-model-back-btn"
                icon={<Icon name="chevron-left" size="sm" />}
                onClick={managingSubscriptionProvider ? finishSubscriptionManagement : finishModelPanel}
                disabled={isEditorSaving || !!loggingInProvider}
              />
            </DialogHeaderLeading>
          )}
          <DialogHeading>
            <DialogTitle className={showProviderBrandHeader ? 'sr-only' : undefined}>{managingSubscriptionProvider
              ? t('subscriptionAuth.manageAccount')
              : reasoningPanelDraft
              ? t('reasoningPresets.dialogTitle', {
                provider: editingConfig?.name?.trim()
                  || currentTemplate?.name
                  || editingConfig?.provider
                  || '',
                model: reasoningPanelDraft.modelName,
              })
              : modelPanelDraft && editingConfig
                ? t('modelEditorTitle', {
                  model: modelPanelDraft.modelName || t('editModel'),
                  provider: getProviderDisplayName(editingConfig),
                })
              : singleModelEditorDraft
                ? singleModelEditorDraft.modelName || t('editModel')
                : (providerIdentityLocked
                  ? t('editProvider')
                  : (currentTemplate ? `${t('newProvider')} - ${currentTemplate.name}` : t('newProvider')))}</DialogTitle>
            {showProviderBrandHeader && <div className="openbitfun-model-settings__provider-editor-brand"
              role={editorUsesSubscription ? 'img' : 'heading'} aria-level={editorUsesSubscription ? undefined : 2}
              aria-label={editorProviderName} data-testid="settings-provider-editor-brand">
              {!editorUsesSubscription ? editorProviderName : editorBrandId && getProductBrandIcon(editorBrandId)
                ? <ProductBrandIcon productId={editorBrandId} size={64} />
                : <span aria-hidden="true">{editorProviderName.slice(0, 1)}</span>}
            </div>}
          </DialogHeading>
          <DialogHeaderActions>
            {managingSubscriptionProvider && (
              <IconButton size="sm" aria-label={t('subscriptionAuth.rescan')}
                onClick={() => void refreshSubscriptionAccounts(true)} disabled={isLoadingSubscriptions || !!loggingInProvider}
                icon={<Icon name="refresh" size="sm" />} />
            )}
            <DialogClose disabled={isEditorSaving || !!(managingSubscriptionProvider && loggingInProvider)} />
          </DialogHeaderActions>
        </DialogHeader>
        <DialogBody
          aria-busy={isEditorSaving}
          {...(isEditorSaving ? { inert: '' } : {})}
        >
          {managingSubscriptionProvider ? (
            <div
              ref={subscriptionManagementRef}
              className="openbitfun-model-settings__subscription-management"
              role="region"
              aria-label={t('subscriptionAuth.manageAccount')}
              tabIndex={-1}
            >
              {renderSubscriptionManagerContent(managingSubscriptionProvider)}
            </div>
          ) : reasoningPanelDraft ? (
            <ReasoningConfigPanel
              key={reasoningPanelDraft.key}
              value={reasoningPanelDraft.reasoning}
              generatedProjection={reasoningPanelProjection}
              modelsDevReasoningCatalog={modelCatalog?.models_dev_reasoning_catalog}
              projectionRequest={reasoningPanelProjectionRequest}
              apiKey={editingConfig?.api_key || undefined}
              requestFormatLabel={reasoningPanelProjectionRequest
                ? requestFormatLabelMap[reasoningPanelProjectionRequest.provider]
                || reasoningPanelProjectionRequest.provider
                : undefined}
              onCancel={cancelReasoningPanel}
              onDraftChange={updateReasoningPanelDraft}
              onApply={(result: ReasoningConfigApplyResult) => {
                updateReasoningPanelDraft(result);
                finishReasoningPanel();
              }}
            />
          ) : renderEditingForm()}
        </DialogBody>
        {!reasoningPanelDraft && (
          <DialogFooter appearance="floating">
            {managingSubscriptionProvider ? (
              <Button variant="primary" size="sm" onClick={finishSubscriptionManagement} disabled={!!loggingInProvider}>
                {t('actions.done')}
              </Button>
            ) : (
              <>
                {!modelPanelDraft && editingProviderGroup && (
                  <Button
                    variant="outline"
                    tone="danger"
                    size="sm"
                    onClick={() => void requestProviderDelete(editingProviderGroup)}
                    disabled={isEditorSaving}
                  >
                    {t('actions.deleteProvider')}
                  </Button>
                )}
                <Button variant="fill" size="sm" onClick={modelPanelDraft ? cancelModelPanel : requestCloseEditingModal} disabled={isEditorSaving}>
                  {t('actions.cancel')}
                </Button>
                <Button
                  data-testid="settings-model-save-btn"
                  variant="primary"
                  size="sm"
                  onClick={() => modelPanelDraft ? finishModelPanel() : void handleSave()}
                  loading={isEditorSaving}
                >
                  {t('actions.save')}
                </Button>
              </>
            )}
          </DialogFooter>
        )}
      </Dialog>
      <ConfirmDialog
        open={draftCloseConfirmOpen}
        onOpenChange={(open) => { if (!open) setDraftCloseConfirmOpen(false); }}
        onConfirm={preserveEditingDraftAndClose}
        onSecondary={discardEditingDraftAndClose}
        secondaryActionPlacement="start"
        title={t('draftClose.title')}
        message={t('draftClose.message')}
        confirmText={t('draftClose.keepAndClose')}
        secondaryText={t('draftClose.discard')}
        cancelText={t('draftClose.continueEditing')}
        closeOnPointerOutside={false}
        type="warning"
      />
      <ConfirmDialog
        open={draftConflictConfirmOpen}
        onOpenChange={(open) => { if (!open) cancelPendingEditorOpen(); }}
        onConfirm={continueEditingCurrentDraft}
        onSecondary={discardDraftBeforeOpeningPendingEditor}
        title={t('draftConflict.title')}
        message={t('draftConflict.message')}
        confirmText={t('draftConflict.continueDraft')}
        secondaryText={t('draftConflict.discardAndContinue')}
        cancelText={t('draftConflict.cancel')}
        closeOnPointerOutside={false}
        type="warning"
      />
      <ConfirmDialog
        anchor={deleteRequest?.kind === 'model' ? deleteAnchor : undefined}
        open={!!deleteRequest}
        onOpenChange={(open) => { if (!open) setDeleteRequest(null); }}
        onConfirm={handleDelete}
        title={t(deleteRequest?.kind === 'provider'
          ? 'providerDeleteConfirm.title'
          : 'deleteConfirm.title')}
        message={deleteRequest?.kind === 'provider'
          ? t(deleteRequest.discardsRetainedDraft
            ? 'providerDeleteConfirm.messageWithDraft'
            : 'providerDeleteConfirm.message', {
            name: deleteRequest.providerName,
            modelCount: deleteRequest.modelCount,
            referenceCount: deleteRequest.referenceCount,
          })
          : t('deleteConfirm.message', {
            name: deleteRequest?.config.model_name || '',
            count: deleteRequest?.referenceCount ?? 0,
          })}
        confirmText={t(deleteRequest?.kind === 'provider'
          ? 'providerDeleteConfirm.confirm'
          : 'deleteConfirm.confirm')}
        type="warning"
        confirmDanger
      />
    </ConfigPageLayout>
  );
};

export default ModelSettingsPage;
