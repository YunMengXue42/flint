/**
 * @vitest-environment jsdom
 *
 * The composer's mode picker for ACP sessions. An agent publishes its modes as
 * a `mode`-category config option, and it gets a trigger of its own beside the
 * model picker — the two are unrelated choices and used to share one dropdown.
 * This covers the agent that publishes only a mode, the agent that publishes
 * both, and the agent that has fixed the mode and left exactly one choice.
 */

import { activateSurface } from '@/infrastructure/peer-device/deviceSurface';
import { act } from 'react';
import { createRoot, type Root } from 'react-dom/client';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { ModelSelector } from './ModelSelector';
import { ACPClientAPI, type AcpSessionOptions } from '@/infrastructure/api/service-api/ACPClientAPI';
import { configManager } from '@/infrastructure/config/services/ConfigManager';

globalThis.IS_REACT_ACT_ENVIRONMENT = true;

const aiApiMocks = vi.hoisted(() => ({
  getModelCatalog: vi.fn(),
  onModelCatalogUpdated: vi.fn(),
}));

const flowChatStoreMocks = vi.hoisted(() => {
  type TestSession = {
    workspaceId?: string;
    workspacePath?: string;
    remoteConnectionId?: string;
    remoteSshHost?: string;
    config: { agentType?: string; modelName?: string; workspacePath?: string };
    draft?: { phase: 'editing' | 'ready'; workspaceId: string; turnId: string };
  };
  const sessions = new Map<string, TestSession>();
  const listeners = new Set<() => void>();
  const store = {
    getState: () => ({ sessions }),
    subscribe: vi.fn((listener: () => void) => {
      listeners.add(listener);
      return () => { listeners.delete(listener); };
    }),
    markBtwModelSelectionExplicit: vi.fn(),
    updateSessionModelName: vi.fn(),
    updateSessionReasoningPreset: vi.fn(),
    updateSessionMaxContextTokens: vi.fn(),
    updateAcpContextUsage: vi.fn(),
  };
  return { sessions, store, notify: () => listeners.forEach(listener => listener()) };
});

vi.mock('@/infrastructure/api/service-api/AIApi', () => ({ aiApi: aiApiMocks }));

vi.mock('@/infrastructure/runtime/environment', () => ({
  isTauriRuntime: () => true,
}));

vi.mock('react-i18next', () => ({
  initReactI18next: { type: '3rdParty', init: vi.fn() },
  useTranslation: () => ({ t: (key: string) => key }),
}));

vi.mock('@openbitfun/ui', async importOriginal => ({
  ...await importOriginal<typeof import('@openbitfun/ui')>(),
  // Keep the hover copy inspectable: descriptions live only in the tooltip now.
  Tooltip: ({ children, content }: { children: React.ReactNode; content?: React.ReactNode }) => (
    <span data-tooltip={typeof content === 'string' ? content : undefined}>{children}</span>
  ),
}));

vi.mock('@/infrastructure/config/services/ConfigManager', () => ({
  configManager: {
    getConfigs: vi.fn(async () => ({ 'ai.models': [] })),
    onConfigChange: vi.fn(() => () => undefined),
    setConfig: vi.fn(async () => undefined),
  },
}));

vi.mock('@/infrastructure/api/service-api/AgentAPI', () => ({
  agentAPI: { updateSessionModel: vi.fn(async () => undefined) },
}));

vi.mock('@/infrastructure/api/service-api/ACPClientAPI', () => ({
  ACPClientAPI: {
    getClientModels: vi.fn(async () => []),
    getSessionOptions: vi.fn(),
    setSessionModel: vi.fn(),
    setSessionConfigOption: vi.fn(),
    onSessionOptionsChanged: vi.fn(() => () => undefined),
  },
}));

const draftStartupMocks = vi.hoisted(() => ({ ensureBackendSession: vi.fn(), getWorkspaceState: vi.fn() }));

vi.mock('@/infrastructure/services/business/workspaceManager', () => ({
  workspaceManager: { getState: draftStartupMocks.getWorkspaceState },
}));

vi.mock('../services/FlowChatManager', () => ({
  FlowChatManager: { getInstance: () => draftStartupMocks },
}));

vi.mock('../services/flow-chat-manager/SessionModule', () => ({
  getModelMaxTokens: vi.fn(async () => 128_000),
}));

vi.mock('@/infrastructure/event-bus', () => ({
  globalEventBus: { emit: vi.fn(), on: vi.fn(), off: vi.fn() },
}));

vi.mock('../store/FlowChatStore', () => ({
  FlowChatStore: { getInstance: () => flowChatStoreMocks.store },
}));

/** The mode option as an unlocked agent publishes it. */
const MODE_OPTION = {
  id: 'agent-preset',
  name: 'Mode',
  category: 'mode',
  type: 'select' as const,
  currentValue: 'standard',
  options: [
    { value: 'standard', name: 'Standard', description: 'the default toolset' },
    { value: 'minimal', name: 'Minimal', description: 'bash and an editor' },
  ],
};

describe('ModelSelector ACP mode picker', () => {
  let container: HTMLDivElement;
  let root: Root;

  beforeEach(() => {
    activateSurface('local');
    draftStartupMocks.getWorkspaceState.mockReturnValue({ openedWorkspaces: new Map() });
    flowChatStoreMocks.sessions.clear();
    flowChatStoreMocks.sessions.set('acp-session', {
      workspaceId: 'workspace-1',
      workspacePath: '/tmp/project',
      config: { agentType: 'acp:dsh' },
    });
    const storage = new Map<string, string>();
    vi.stubGlobal('localStorage', {
      getItem: (key: string) => storage.get(key) ?? null,
      setItem: (key: string, value: string) => storage.set(key, String(value)),
      removeItem: (key: string) => storage.delete(key),
      clear: () => storage.clear(),
      key: (index: number) => [...storage.keys()][index] ?? null,
      get length() { return storage.size; },
    });
    aiApiMocks.getModelCatalog.mockResolvedValue({ version: 1, default_models: {}, models: [] });
    aiApiMocks.onModelCatalogUpdated.mockImplementation(() => () => undefined);
    class TestResizeObserver {
      observe() {}
      disconnect() {}
    }
    vi.stubGlobal('ResizeObserver', TestResizeObserver);
    container = document.createElement('div');
    document.body.appendChild(container);
    root = createRoot(container);
  });

  afterEach(() => {
    act(() => root.unmount());
    container.remove();
    vi.unstubAllGlobals();
    vi.useRealTimers();
    vi.clearAllMocks();
  });

  /** Render the selector against one set of ACP session options. */
  const renderWithOptions = async (
    configOptions: unknown[],
    session: { availableModels?: unknown[]; currentModelId?: string } = {},
  ) => {
    vi.mocked(ACPClientAPI.getSessionOptions).mockResolvedValue({
      availableModels: session.availableModels ?? [],
      ...(session.currentModelId ? { currentModelId: session.currentModelId } : {}),
      configOptions,
    } as never);
    await act(async () => {
      root.render(<ModelSelector currentMode="acp:dsh" sessionId="acp-session" reasoningTriggerPresentation="label" />);
      await Promise.resolve();
    });
    await act(async () => { await Promise.resolve(); });
  };

  it.each(['provider-a/glm-5.3-flash', undefined])('allows model selection on an ACP draft via client model discovery without reading an uncreated host session (%s)', async modelName => {
    vi.mocked(ACPClientAPI.getClientModels).mockResolvedValue([
      { id: 'provider-a/glm-5.3-flash', name: 'glm-5.3-flash', providerName: 'provider-a' },
      { id: 'openai/gpt-5.4', name: 'gpt-5.4', providerName: 'openai' },
    ]);
    const session = flowChatStoreMocks.sessions.get('acp-session')!;
    flowChatStoreMocks.sessions.set('acp-session', {
      ...session,
      config: { agentType: 'acp:omp', modelName },
      draft: { phase: 'editing', workspaceId: 'workspace-1', turnId: 'first' },
    });
    const onAvailabilityChange = vi.fn();
    await act(async () => {
      root.render(
        <ModelSelector currentMode="acp:omp" sessionId="acp-session" onAvailabilityChange={onAvailabilityChange} />,
      );
      await Promise.resolve();
    });
    await act(async () => { await Promise.resolve(); });
    const trigger = container.querySelector<HTMLButtonElement>('[data-testid="chat-model-selector-btn"]')!;
    expect(trigger.textContent).toContain(modelName ? 'glm-5.3-flash' : 'modelSelector.acpEngineDefault');
    expect(trigger.disabled).toBe(false);
    expect(ACPClientAPI.getClientModels).toHaveBeenCalledWith('omp');
    expect(ACPClientAPI.getSessionOptions).not.toHaveBeenCalled();
    expect(onAvailabilityChange).toHaveBeenLastCalledWith({ status: 'ready', canSend: true });

    await act(async () => { trigger.click(); await Promise.resolve(); });
    const gptOption = Array.from(document.body.querySelectorAll<HTMLButtonElement>('[data-testid="chat-model-selector-option"]'))
      .find(el => el.dataset.modelId === 'openai/gpt-5.4');
    expect(gptOption).toBeDefined();
    await act(async () => { gptOption!.click(); await Promise.resolve(); });
    expect(flowChatStoreMocks.store.updateSessionModelName).toHaveBeenCalledWith('acp-session', 'openai/gpt-5.4');
    expect(ACPClientAPI.setSessionModel).not.toHaveBeenCalled();

    flowChatStoreMocks.sessions.set('acp-session', { ...session, config: { agentType: 'acp:omp', modelName } });
    await renderWithOptions([], { availableModels: [{ id: 'host-model', name: 'Host model' }], currentModelId: 'host-model' });
    expect(ACPClientAPI.getSessionOptions).toHaveBeenCalledWith(expect.objectContaining({ clientId: 'omp', sessionId: 'acp-session' }));
  });

  it('keeps Antigravity assistant drafts on client model discovery without booting a backend session', async () => {
    draftStartupMocks.getWorkspaceState.mockReturnValue({
      openedWorkspaces: new Map([['workspace-1', { workspaceKind: 'assistant' }]]),
    });
    flowChatStoreMocks.sessions.set('acp-session', {
      ...flowChatStoreMocks.sessions.get('acp-session')!,
      config: { agentType: 'acp:antigravity' },
      draft: { phase: 'editing' as const, workspaceId: 'workspace-1', turnId: 'first' },
    });
    vi.mocked(ACPClientAPI.getClientModels).mockResolvedValue([
      { id: 'gemini-4-neon-high', name: 'Gemini 4 Neon (High)', providerName: 'google' },
    ]);
    const onAvailabilityChange = vi.fn();
    await act(async () => {
      root.render(<ModelSelector currentMode="acp:antigravity" sessionId="acp-session"
        onAvailabilityChange={onAvailabilityChange} />);
      await Promise.resolve();
    });
    await act(async () => { await Promise.resolve(); });
    expect(draftStartupMocks.ensureBackendSession).not.toHaveBeenCalled();
    expect(ACPClientAPI.getSessionOptions).not.toHaveBeenCalled();
    expect(ACPClientAPI.getClientModels).toHaveBeenCalledExactlyOnceWith('antigravity');
    expect(onAvailabilityChange).toHaveBeenLastCalledWith({ status: 'ready', canSend: true });
    const trigger = container.querySelector<HTMLButtonElement>('[data-testid="chat-model-selector-btn"]')!;
    await act(async () => { trigger.click(); await Promise.resolve(); });
    const cachedOption = Array.from(document.body.querySelectorAll<HTMLButtonElement>('[data-testid="chat-model-selector-option"]'))
      .find(el => el.dataset.modelId === 'gemini-4-neon-high');
    expect(cachedOption).toBeDefined();
  });

  it('reconnects an open Antigravity session before allowing Send, even with saved options', async () => {
    const options: AcpSessionOptions = {
      availableModels: [{ id: 'provider-high', name: 'Gemini (High)' }],
      currentModelId: 'provider-high',
      configOptions: [],
    };
    const session = flowChatStoreMocks.sessions.get('acp-session')!;
    flowChatStoreMocks.sessions.set('acp-session', { ...session, config: { agentType: 'acp:antigravity' } });
    let finishConnect!: (options: AcpSessionOptions) => void;
    vi.mocked(ACPClientAPI.getSessionOptions).mockImplementation(request => request.observeOnly
      ? Promise.resolve({ ...options, agentDisconnected: true })
      : new Promise(resolve => { finishConnect = resolve; }));
    const onAvailabilityChange = vi.fn();

    await act(async () => {
      root.render(<ModelSelector currentMode="acp:antigravity" sessionId="acp-session" isSceneActive={false}
        onAvailabilityChange={onAvailabilityChange} />);
    });
    expect(ACPClientAPI.getSessionOptions).toHaveBeenCalledTimes(1);
    expect(ACPClientAPI.getSessionOptions).toHaveBeenLastCalledWith(expect.objectContaining({ observeOnly: true }));

    await act(async () => {
      root.render(<ModelSelector currentMode="acp:antigravity" sessionId="acp-session" isSceneActive
        onAvailabilityChange={onAvailabilityChange} />);
    });
    expect(ACPClientAPI.getSessionOptions).toHaveBeenCalledTimes(3);
    expect(ACPClientAPI.getSessionOptions).toHaveBeenLastCalledWith(expect.objectContaining({
      clientId: 'antigravity', sessionId: 'acp-session', observeOnly: false,
    }));
    expect(onAvailabilityChange).toHaveBeenLastCalledWith({ status: 'loading', canSend: false });
    await act(async () => finishConnect(options));
    expect(onAvailabilityChange).toHaveBeenLastCalledWith({ status: 'ready', canSend: true });
  });

  it('reconnects an active Antigravity session when the Antigravity account is switched', async () => {
    const options: AcpSessionOptions = {
      availableModels: [{ id: 'provider-high', name: 'Gemini (High)' }],
      currentModelId: 'provider-high',
      configOptions: [],
    };
    const session = flowChatStoreMocks.sessions.get('acp-session')!;
    flowChatStoreMocks.sessions.set('acp-session', { ...session, config: { agentType: 'acp:antigravity' } });
    let observeCount = 0;
    vi.mocked(ACPClientAPI.getSessionOptions).mockImplementation(request => {
      if (request.observeOnly) {
        observeCount += 1;
        return Promise.resolve({ ...options, agentDisconnected: observeCount > 1 });
      }
      return Promise.resolve({ ...options, agentDisconnected: false });
    });

    await act(async () => {
      root.render(<ModelSelector currentMode="acp:antigravity" sessionId="acp-session" isSceneActive />);
    });
    expect(ACPClientAPI.getSessionOptions).toHaveBeenCalledTimes(1);

    await act(async () => {
      window.dispatchEvent(new CustomEvent('openbitfun:antigravity-account-switched', {
        detail: { accountId: 'account-b' },
      }));
      await Promise.resolve();
      await Promise.resolve();
    });

    expect(ACPClientAPI.getSessionOptions).toHaveBeenCalledWith(expect.objectContaining({
      clientId: 'antigravity',
      sessionId: 'acp-session',
      observeOnly: false,
    }));
  });

  it('deduplicates Antigravity effort variants into one model row and switches underlying variant IDs including XHigh', async () => {
    const antigravityOptions: AcpSessionOptions = {
      availableModels: [
        { id: 'gemini-4-neon-low', name: 'Gemini 4 Neon (Low)' },
        { id: 'gemini-4-neon-high', name: 'Gemini 4 Neon (High)' },
        { id: 'provider-specific-xhigh-id', name: 'Gemini 4 Neon (XHigh)' },
        { id: 'gemini-4-carbon-high', name: 'Gemini 4 Carbon (High)' },
      ],
      currentModelId: 'gemini-4-neon-high',
      configOptions: [],
    };
    const session = flowChatStoreMocks.sessions.get('acp-session')!;
    flowChatStoreMocks.sessions.set('acp-session', {
      ...session,
      config: { agentType: 'acp:antigravity' },
    });
    vi.mocked(ACPClientAPI.getSessionOptions).mockResolvedValue(antigravityOptions);
    vi.mocked(ACPClientAPI.setSessionModel).mockResolvedValue({
      ...antigravityOptions,
      currentModelId: 'provider-specific-xhigh-id',
    });

    await act(async () => {
      root.render(<ModelSelector currentMode="acp:antigravity" sessionId="acp-session" reasoningTriggerPresentation="label" />);
      await Promise.resolve();
    });
    await act(async () => { await Promise.resolve(); });

    const trigger = container.querySelector<HTMLButtonElement>('[data-testid="chat-model-selector-btn"]')!;
    expect(trigger.textContent).toContain('Gemini 4 Neon');
    expect(container.querySelector('[data-testid="chat-model-selector-trigger-reasoning"]')?.textContent)
      .toContain('reasoningSelector.levels.high');

    await act(async () => { trigger.click(); await Promise.resolve(); });
    await act(async () => {
      document.body.querySelector<HTMLButtonElement>('[data-testid="chat-model-selector-settings-model"]')?.click();
      await Promise.resolve();
    });
    const modelRows = Array.from(document.body.querySelectorAll<HTMLButtonElement>('[data-testid="chat-model-selector-option"]'));
    expect(modelRows.map(el => el.dataset.modelName)).toEqual(['Gemini 4 Neon', 'Gemini 4 Carbon']);

    // Go back to settings summary and switch effort tier to XHigh.
    await act(async () => {
      document.body.querySelector<HTMLButtonElement>('[data-testid="chat-model-selector-summary-back"], .openbitfun-model-selector__picker-back')?.click();
      await Promise.resolve();
    });
    await act(async () => {
      document.body.querySelector<HTMLButtonElement>('[data-testid="chat-model-selector-settings-reasoning"]')?.click();
      await Promise.resolve();
    });
    expect(document.body.querySelector('[data-openbitfun-value="preset:medium"]')).toBeNull();
    await act(async () => {
      document.body.querySelector<HTMLButtonElement>('[data-openbitfun-value="preset:xhigh"]')?.click();
      await Promise.resolve();
    });
    expect(ACPClientAPI.setSessionModel).toHaveBeenCalledWith(expect.objectContaining({
      sessionId: 'acp-session',
      clientId: 'antigravity',
      modelId: 'provider-specific-xhigh-id',
    }));
  });

  it('does not flash trigger spinner or aria-busy when reopening an already-loaded ACP model selector', async () => {
    const antigravityOptions: AcpSessionOptions = {
      availableModels: [
        { id: 'gemini-4-neon-high', name: 'Gemini 4 Neon (High)' },
        { id: 'gemini-4-neon-xhigh', name: 'Gemini 4 Neon (XHigh)' },
      ],
      currentModelId: 'gemini-4-neon-high',
      configOptions: [],
    };
    const session = flowChatStoreMocks.sessions.get('acp-session')!;
    flowChatStoreMocks.sessions.set('acp-session', {
      ...session,
      config: { agentType: 'acp:antigravity' },
    });
    let resolveRefresh!: (options: AcpSessionOptions) => void;
    vi.mocked(ACPClientAPI.getSessionOptions)
      .mockResolvedValueOnce(antigravityOptions)
      .mockImplementationOnce(() => new Promise(resolve => { resolveRefresh = resolve; }));

    await act(async () => {
      root.render(<ModelSelector currentMode="acp:antigravity" sessionId="acp-session" reasoningTriggerPresentation="label" />);
      await Promise.resolve();
    });
    await act(async () => { await Promise.resolve(); });

    const trigger = container.querySelector<HTMLButtonElement>('[data-testid="chat-model-selector-btn"]')!;
    expect(trigger.getAttribute('aria-busy')).toBeNull();
    await act(async () => { trigger.click(); await Promise.resolve(); });
    // Background refresh while opening must NOT inject a trigger spinner (prevents horizontal sibling jitter).
    expect(trigger.querySelector('.openbitfun-spinner, [role="progressbar"], svg.lucide-loader')).toBeNull();
    expect(trigger.textContent).toContain('Gemini 4 Neon');

    await act(async () => { resolveRefresh(antigravityOptions); await Promise.resolve(); });
  });

  it('shows adaptive per-model reasoning tiers on OMP drafts matching each model capabilities', async () => {
    vi.mocked(ACPClientAPI.getClientModels).mockResolvedValue([
      {
        id: 'provider-a/glm-5.3-flash',
        name: 'glm-5.3-flash',
        providerName: 'provider-a',
        supportedReasoningEfforts: ['off', 'low', 'high', 'max', 'auto'],
      },
      {
        id: '111/gpt-6.2-astra',
        name: 'gpt-6.2-astra',
        providerName: '111',
        supportedReasoningEfforts: ['off', 'low', 'medium', 'high', 'xhigh', 'max', 'auto'],
      },
    ]);
    const session = flowChatStoreMocks.sessions.get('acp-session')!;
    flowChatStoreMocks.sessions.set('acp-session', {
      ...session,
      config: { agentType: 'acp:omp', modelName: '111/gpt-6.2-astra' },
      draft: { phase: 'editing', workspaceId: 'workspace-1', turnId: 'first' },
    });

    await act(async () => {
      root.render(<ModelSelector currentMode="acp:omp" sessionId="acp-session" reasoningTriggerPresentation="label" />);
      await Promise.resolve();
    });
    await act(async () => { await Promise.resolve(); });

    const trigger = container.querySelector<HTMLButtonElement>('[data-testid="chat-model-selector-btn"]')!;
    expect(container.querySelector('[data-testid="chat-model-selector-trigger-reasoning"]')?.textContent)
      .toContain('reasoningSelector.auto');

    await act(async () => { trigger.click(); await Promise.resolve(); });
    await act(async () => {
      document.body.querySelector<HTMLButtonElement>('[data-testid="chat-model-selector-settings-reasoning"]')?.click();
      await Promise.resolve();
    });
    const optionValues = Array.from(
      document.body.querySelectorAll<HTMLButtonElement>('[data-testid="chat-model-selector-reasoning-options"] button'),
    ).map(el => el.dataset.openbitfunValue);
    expect(optionValues).toEqual([
      'auto', 'preset:off', 'preset:low', 'preset:medium', 'preset:high', 'preset:xhigh', 'preset:max',
    ]);

    await act(async () => {
      document.body.querySelector<HTMLButtonElement>('[data-openbitfun-value="preset:xhigh"]')?.click();
      await Promise.resolve();
    });
    expect(flowChatStoreMocks.store.updateSessionReasoningPreset).toHaveBeenCalledWith('acp-session', 'xhigh');
  });

  it('shows loading without duplicating the request and closes the model card for a mode-only response', async () => {
    vi.useFakeTimers();
    let resolveOptions!: (options: AcpSessionOptions) => void;
    vi.mocked(ACPClientAPI.getSessionOptions).mockReturnValueOnce(new Promise(resolve => {
      resolveOptions = resolve;
    }));
    await act(async () => root.render(<ModelSelector currentMode="acp:dsh" sessionId="acp-session" />));
    const trigger = container.querySelector<HTMLButtonElement>('[data-testid="chat-model-selector-btn"]')!;
    expect(trigger.getAttribute('aria-busy')).toBe('true');
    expect(trigger.disabled).toBe(false);
    await act(async () => trigger.click());
    expect(document.body.querySelector('[data-testid="chat-model-selector-loading"]')?.textContent)
      .toContain('modelSelector.status.loading');
    expect(ACPClientAPI.getSessionOptions).toHaveBeenCalledTimes(1);
    expect(ACPClientAPI.getSessionOptions).toHaveBeenCalledWith(expect.objectContaining({ workspaceId: 'workspace-1' }));
    await act(async () => { await vi.advanceTimersByTimeAsync(75_000); });
    expect(trigger.getAttribute('aria-busy')).toBe('true');

    await act(async () => resolveOptions({ availableModels: [], configOptions: [MODE_OPTION] }));
    expect(container.querySelector('[data-testid="chat-model-selector-btn"]')).toBeNull();
    expect(container.querySelector('[data-testid="chat-acp-mode-selector-btn"]')).not.toBeNull();
    expect(document.body.querySelector('[data-testid="chat-model-selector-menu"]')?.getAttribute('aria-hidden')).toBe('true');
  });

  it('leaves loading after an ACP failure and retries when the card is reopened', async () => {
    let rejectOptions!: (error: Error) => void;
    const onAvailabilityChange = vi.fn();
    vi.mocked(ACPClientAPI.getSessionOptions).mockReturnValueOnce(new Promise((_resolve, reject) => {
      rejectOptions = reject;
    }));
    await act(async () => root.render(
      <ModelSelector currentMode="acp:dsh" sessionId="acp-session" onAvailabilityChange={onAvailabilityChange} />,
    ));
    const trigger = container.querySelector<HTMLButtonElement>('[data-testid="chat-model-selector-btn"]')!;
    await act(async () => trigger.click());
    await act(async () => rejectOptions(new Error('Host offline')));
    expect(trigger.hasAttribute('aria-busy')).toBe(false);
    expect(document.body.querySelector('[data-testid="chat-model-selector-loading"]')).toBeNull();
    expect(document.body.querySelector('[data-testid="chat-model-selector-status"]')?.getAttribute('data-model-status')).toBe('load-error');
    expect(onAvailabilityChange).toHaveBeenLastCalledWith({ status: 'load-error', canSend: false });

    let resolveRetry!: (options: AcpSessionOptions) => void;
    vi.mocked(ACPClientAPI.getSessionOptions).mockReturnValueOnce(new Promise(resolve => {
      resolveRetry = resolve;
    }));
    await act(async () => trigger.click());
    await act(async () => trigger.click());
    expect(document.body.querySelector('[data-testid="chat-model-selector-loading"]')).not.toBeNull();
    expect(ACPClientAPI.getSessionOptions).toHaveBeenCalledTimes(2);
    await act(async () => resolveRetry({
      currentModelId: 'remote-model',
      availableModels: [{ id: 'remote-model', name: 'Remote Model' }],
      configOptions: [],
    }));
    expect(document.body.querySelector('[data-testid="chat-model-selector-loading"]')).toBeNull();
    expect(document.body.querySelector('[data-model-id="remote-model"]')).not.toBeNull();
    expect(onAvailabilityChange).toHaveBeenLastCalledWith({ status: 'ready', canSend: true });
  });

  it('restores an old session on opening and lets the startup notification retry a failure', async () => {
    const events: any[] = [];
    const handler = (event: Event) => events.push((event as CustomEvent).detail);
    window.addEventListener('openbitfun:acp-session-creation', handler);
    try {
      vi.mocked(ACPClientAPI.getSessionOptions)
        .mockResolvedValueOnce({ agentDisconnected: true, needsInitialOptions: true, availableModels: [], configOptions: [] })
        .mockRejectedValueOnce(new Error('Agent initialize failed'));
      await act(async () => root.render(<ModelSelector currentMode="acp:dsh" sessionId="acp-session" />));
      expect(ACPClientAPI.getSessionOptions).toHaveBeenNthCalledWith(1, expect.objectContaining({ observeOnly: true }));
      expect(ACPClientAPI.getSessionOptions).toHaveBeenLastCalledWith(expect.objectContaining({ observeOnly: false }));
      const failed = events.find(event => event.phase === 'finish');
      expect(failed).toMatchObject({ succeeded: false, error: 'Agent initialize failed', action: 'restore' });
      vi.mocked(ACPClientAPI.getSessionOptions).mockResolvedValueOnce({
        currentModelId: 'remote', availableModels: [{ id: 'remote', name: 'Remote' }], configOptions: [],
      });
      await act(async () => failed.retry());
      expect(events.filter(event => event.phase === 'start')).toHaveLength(2);
      expect(events.at(-1)).toMatchObject({ phase: 'finish', succeeded: true });
      expect(container.querySelector('[data-testid="chat-model-selector-btn"]')?.textContent).toContain('Remote');
      act(() => root.render(null));
      await failed.retry();
      expect(ACPClientAPI.getSessionOptions).toHaveBeenCalledTimes(3);
    } finally {
      window.removeEventListener('openbitfun:acp-session-creation', handler);
    }
  });

  it('opens an old session without blocking send while its first model snapshot arrives', async () => {
    const missing = { agentDisconnected: true, needsInitialOptions: true, availableModels: [], configOptions: [] };
    let resolve!: (options: AcpSessionOptions) => void;
    vi.mocked(ACPClientAPI.getSessionOptions).mockResolvedValueOnce(missing).mockResolvedValueOnce(missing)
      .mockReturnValueOnce(new Promise(done => { resolve = done; }));
    const availability = vi.fn();
    const selector = (active: boolean) => <ModelSelector currentMode="acp:dsh" sessionId="acp-session"
      isSceneActive={active} onAvailabilityChange={availability} />;
    await act(async () => root.render(selector(false)));
    expect(ACPClientAPI.getSessionOptions).toHaveBeenCalledTimes(1);
    expect(ACPClientAPI.getSessionOptions).toHaveBeenCalledWith(expect.objectContaining({ observeOnly: true }));
    await act(async () => root.render(selector(true)));
    const trigger = container.querySelector<HTMLButtonElement>('[data-testid="chat-model-selector-btn"]')!;
    expect(trigger.textContent).toContain('modelSelector.status.loading');
    expect(availability).toHaveBeenLastCalledWith({ status: 'loading', canSend: true });
    expect(ACPClientAPI.getSessionOptions).toHaveBeenLastCalledWith(expect.objectContaining({ observeOnly: false }));
    await act(async () => resolve({
      currentModelId: 'remote', availableModels: [{ id: 'remote', name: 'Remote' }], configOptions: [],
    }));
    expect(trigger.textContent).toContain('Remote');
    expect(availability).toHaveBeenLastCalledWith({ status: 'ready', canSend: true });
  });

  it('dismisses pending startup feedback when its session view is unmounted', async () => {
    const events: any[] = [];
    const handler = (event: Event) => events.push((event as CustomEvent).detail);
    window.addEventListener('openbitfun:acp-session-creation', handler);
    let resolve!: (options: AcpSessionOptions) => void;
    try {
      vi.mocked(ACPClientAPI.getSessionOptions)
        .mockResolvedValueOnce({ agentDisconnected: true, availableModels: [], configOptions: [] })
        .mockReturnValueOnce(new Promise(done => { resolve = done; }));
      await act(async () => root.render(<ModelSelector currentMode="acp:dsh" sessionId="acp-session" />));
      expect(events).toHaveLength(0);
      expect(ACPClientAPI.getSessionOptions).toHaveBeenLastCalledWith(expect.objectContaining({ observeOnly: true }));
      const trigger = container.querySelector<HTMLButtonElement>('[data-testid="chat-model-selector-btn"]')!;
      expect(trigger.textContent).toContain('modelSelector.modelSettings');
      await act(async () => trigger.click());
      expect(ACPClientAPI.getSessionOptions).toHaveBeenLastCalledWith(expect.objectContaining({ observeOnly: false }));
      act(() => root.render(null));
      expect(events.at(-1)).toMatchObject({ phase: 'finish', cancelled: true, requestId: events[0].requestId });
      await act(async () => resolve({ availableModels: [], configOptions: [] }));
      expect(events.at(-1)).toMatchObject({ phase: 'finish', succeeded: true });
    } finally {
      window.removeEventListener('openbitfun:acp-session-creation', handler);
    }
  });

  it('preserves cached ACP information when a background refresh fails', async () => {
    await renderWithOptions([], {
      currentModelId: 'remote-model',
      availableModels: [{ id: 'remote-model', name: 'Remote Model' }],
    });
    let rejectRefresh!: (error: Error) => void;
    vi.mocked(ACPClientAPI.getSessionOptions).mockReturnValueOnce(new Promise((_resolve, reject) => {
      rejectRefresh = reject;
    }));
    const trigger = container.querySelector<HTMLButtonElement>('[data-testid="chat-model-selector-btn"]')!;
    await act(async () => trigger.click());
    expect(trigger.getAttribute('aria-busy')).toBe('true');
    expect(document.body.querySelector('[data-testid="chat-model-selector-loading"]')).toBeNull();
    expect(document.body.querySelector('[data-model-id="remote-model"]')).not.toBeNull();

    await act(async () => rejectRefresh(new Error('Host offline')));
    expect(trigger.hasAttribute('aria-busy')).toBe(false);
    expect(trigger.textContent).toContain('Remote Model');
    expect(document.body.querySelector('[data-model-id="remote-model"]')).not.toBeNull();
  });

  it('ignores an earlier session response after the selected session changes', async () => {
    let resolvePrevious!: (options: AcpSessionOptions) => void;
    vi.mocked(ACPClientAPI.getSessionOptions).mockReturnValueOnce(new Promise(resolve => {
      resolvePrevious = resolve;
    })).mockResolvedValueOnce({
      currentModelId: 'new-model',
      availableModels: [{ id: 'new-model', name: 'New Model' }],
      configOptions: [],
    });
    flowChatStoreMocks.sessions.set('new-session', {
      workspacePath: '/tmp/new-project',
      config: { agentType: 'acp:dsh' },
    });
    await act(async () => root.render(<ModelSelector currentMode="acp:dsh" sessionId="acp-session" />));
    await act(async () => root.render(<ModelSelector currentMode="acp:dsh" sessionId="new-session" />));
    await act(async () => resolvePrevious({
      agentDisconnected: true, needsInitialOptions: true, currentModelId: 'old-model', availableModels: [], configOptions: [],
    }));
    expect(ACPClientAPI.getSessionOptions).toHaveBeenCalledTimes(2);
    const trigger = container.querySelector('[data-testid="chat-model-selector-btn"]');
    expect(trigger?.textContent).toContain('New Model');
    expect(trigger?.textContent).not.toContain('Old Model');
    expect(trigger?.hasAttribute('aria-busy')).toBe(false);
  });

  it.each(['local', 'peer-b'])('reloads the same session under a new %s activation and rejects stale options', async surfaceId => {
    let resolvePrevious!: (options: AcpSessionOptions) => void;
    vi.mocked(ACPClientAPI.getSessionOptions)
      .mockReturnValueOnce(new Promise(resolve => { resolvePrevious = resolve; }))
      .mockResolvedValueOnce({
        currentModelId: 'fresh-model', availableModels: [{ id: 'fresh-model', name: 'Fresh Model' }], configOptions: [],
      });
    await act(async () => root.render(<ModelSelector currentMode="acp:dsh" sessionId="acp-session" />));
    await act(async () => { activateSurface(surfaceId); });
    expect(ACPClientAPI.getSessionOptions).toHaveBeenCalledTimes(2);
    await act(async () => resolvePrevious({
      currentModelId: 'old-model', availableModels: [{ id: 'old-model', name: 'Old Model' }], configOptions: [],
    }));
    const trigger = container.querySelector('[data-testid="chat-model-selector-btn"]');
    expect(trigger?.textContent).toContain('Fresh Model');
    expect(trigger?.textContent).not.toContain('Old Model');
  });

  it('renders the mode as the whole picker when the agent offers no models', async () => {
    await renderWithOptions([MODE_OPTION]);

    const trigger = container.querySelector<HTMLButtonElement>('[data-testid="chat-acp-mode-selector-btn"]');
    // Without this the ACP branch used to return null on an empty model list,
    // leaving a dsh session with no picker at all.
    expect(trigger, 'the mode picker must render without models').not.toBeNull();
    expect(trigger?.textContent).toContain('Standard');
    // Nothing left for the model picker to show, so it stays away entirely.
    expect(container.querySelector('[data-testid="chat-model-selector-btn"]')).toBeNull();

    await act(async () => { trigger?.click(); });
    const options = document.body.querySelectorAll('[data-testid="chat-acp-mode-option"]');
    expect([...options].map(option => option.getAttribute('data-mode-value')))
      .toEqual(['standard', 'minimal']);
  });

  it('searches the ACP catalog and selects through the remote workspace adapter', async () => {
    Object.assign(flowChatStoreMocks.sessions.get('acp-session')!, {
      remoteConnectionId: 'ssh-connection', remoteSshHost: 'a100',
    });
    const availableModels = [
      { id: 'deepseek-official/deepseek-v4-flash', name: 'DeepSeek V4 Flash' },
      { id: 'deepseek-official/deepseek-v4-pro', name: 'DeepSeek V4 Pro' },
    ];
    await renderWithOptions([], { availableModels, currentModelId: availableModels[0].id });
    await act(async () => container.querySelector<HTMLButtonElement>('[data-testid="chat-model-selector-btn"]')!.click());
    expect(document.activeElement).toBe(document.body.querySelector(`[data-model-id="${availableModels[0].id}"]`));
    const input = document.body.querySelector<HTMLInputElement>('[data-testid="chat-model-selector-search-input"]')!;
    await act(async () => input.focus());
    expect(document.activeElement).toBe(input);
    await act(async () => {
      Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, 'value')!.set!.call(input, 'PRO');
      input.dispatchEvent(new Event('input', { bubbles: true }));
    });
    expect(document.body.querySelectorAll('[data-testid="chat-model-selector-option"]')).toHaveLength(1);
    vi.mocked(ACPClientAPI.setSessionModel).mockResolvedValue({
      availableModels, currentModelId: availableModels[1].id, configOptions: [],
    } as never);
    await act(async () => document.body.querySelector<HTMLButtonElement>('[data-testid="chat-model-selector-option"]')!.click());
    expect(ACPClientAPI.setSessionModel).toHaveBeenCalledExactlyOnceWith(expect.objectContaining({
      sessionId: 'acp-session', clientId: 'dsh', modelId: availableModels[1].id,
      remoteConnectionId: 'ssh-connection', remoteSshHost: 'a100',
    }));
    expect(configManager.setConfig).not.toHaveBeenCalled();
  });

  it('keeps the mode out of the model dropdown when the agent offers both', async () => {
    await renderWithOptions([MODE_OPTION], {
      availableModels: [
        { id: 'deepseek-official/deepseek-v4-flash', name: 'DeepSeek V4 Flash' },
        { id: 'deepseek-official/deepseek-v4-pro', name: 'DeepSeek V4 Pro' },
      ],
      currentModelId: 'deepseek-official/deepseek-v4-flash',
    });

    const modelTrigger = container.querySelector<HTMLButtonElement>('[data-testid="chat-model-selector-btn"]');
    const modeTrigger = container.querySelector<HTMLButtonElement>('[data-testid="chat-acp-mode-selector-btn"]');
    expect(modelTrigger, 'the model picker keeps its own trigger').not.toBeNull();
    expect(modeTrigger?.textContent).toContain('Standard');

    // The whole point of the split: one button, one kind of choice.
    await act(async () => { modelTrigger?.click(); });
    const modelMenu = document.body.querySelector('[data-testid="chat-model-selector-menu"]');
    expect(modelMenu?.querySelectorAll('[data-testid="chat-model-selector-option"]')).toHaveLength(2);
    expect(modelMenu?.querySelectorAll('[data-testid="chat-acp-mode-option"]')).toHaveLength(0);
    expect(modelMenu?.querySelector('[data-testid="chat-model-selector-pool-action"]')).toBeNull();
    expect(modelMenu?.querySelector('[data-testid="chat-model-selector-smart-action"]')).toBeNull();

    await act(async () => { modeTrigger?.click(); });
    expect(
      document.body.querySelectorAll('[data-testid="chat-acp-mode-selector-menu"] [data-testid="chat-acp-mode-option"]'),
    ).toHaveLength(2);
  });

  it('sends the chosen mode to the agent', async () => {
    await renderWithOptions([MODE_OPTION]);
    vi.mocked(ACPClientAPI.setSessionConfigOption).mockResolvedValue({
      availableModels: [],
      configOptions: [{ ...MODE_OPTION, currentValue: 'minimal' }],
    } as never);

    await act(async () => {
      container.querySelector<HTMLButtonElement>('[data-testid="chat-acp-mode-selector-btn"]')?.click();
    });
    await act(async () => {
      document.body.querySelector<HTMLButtonElement>(
        '[data-testid="chat-acp-mode-option"][data-mode-value="minimal"]',
      )?.click();
      await Promise.resolve();
    });

    expect(ACPClientAPI.setSessionConfigOption).toHaveBeenCalledWith(expect.objectContaining({
      sessionId: 'acp-session',
      clientId: 'dsh',
      configId: 'agent-preset',
      value: { type: 'select', value: 'minimal' },
    }));
    expect(
      container.querySelector('[data-testid="chat-acp-mode-selector-btn"]')?.textContent,
    ).toContain('Minimal');
  });

  it('disables the picker once the agent leaves one mode', async () => {
    // How an agent says "fixed" without a flag ACP does not have: it publishes
    // only the mode in force, and explains itself in the option description.
    await renderWithOptions([{
      ...MODE_OPTION,
      description: 'This conversation has already started, so its mode is fixed.',
      options: [MODE_OPTION.options[0]],
    }]);

    await act(async () => {
      container.querySelector<HTMLButtonElement>('[data-testid="chat-acp-mode-selector-btn"]')?.click();
    });
    const options = document.body.querySelectorAll<HTMLButtonElement>(
      '[data-testid="chat-acp-mode-option"]',
    );
    expect(options).toHaveLength(1);
    expect(options[0]?.disabled).toBe(true);
    // The row itself stays a bare mode name; the reason is hover-only.
    expect(options[0]?.textContent).toBe('Standard');
    expect(options[0]?.getAttribute('title')).toContain('already started');

    await act(async () => {
      options[0]?.click();
      await Promise.resolve();
    });
    expect(ACPClientAPI.setSessionConfigOption).not.toHaveBeenCalled();
  });

  const reasoningOption = {
    id: 'reasoning-effort', name: 'Reasoning', category: 'thought_level',
    type: 'select' as const, currentValue: 'medium',
    options: [{ value: 'medium', name: 'Medium' }, { value: 'high', name: 'High' }],
  };
  const modelOptions = {
    availableModels: [{ id: 'remote-model', name: 'Remote Model' }],
    currentModelId: 'remote-model',
  };
  const click = async (testId: string) => {
    const button = document.body.querySelector<HTMLButtonElement>(`[data-testid="${testId}"]`);
    expect(button).not.toBeNull();
    await act(async () => { button?.click(); });
  };

  it('selects ACP models through the settings entry and its transport', async () => {
    Object.assign(flowChatStoreMocks.sessions.get('acp-session')!, {
      remoteConnectionId: 'ssh-connection', remoteSshHost: 'a100',
    });
    const sessionOptions = {
      availableModels: [
        { id: 'model-one', name: 'Model One', providerName: 'Acme' },
        { id: 'model-two', name: 'Model Two', providerName: 'Acme' },
        { id: 'other-model', name: 'Other Model', providerName: 'Umbra' },
      ],
      currentModelId: 'model-one',
    };
    await renderWithOptions([reasoningOption], sessionOptions);
    await click('chat-model-selector-btn');
    await click('chat-model-selector-settings-model');
    expect(document.body.querySelector('[data-testid="chat-model-selector-provider"]')).toBeNull();
    expect(document.body.querySelector('[data-model-id="other-model"]')).not.toBeNull();
    expect(document.body.querySelector('[data-model-id="model-one"]')?.getAttribute('aria-checked')).toBe('true');
    vi.mocked(ACPClientAPI.setSessionModel).mockResolvedValue({
      ...sessionOptions, currentModelId: 'model-two', configOptions: [reasoningOption],
    } as never);
    const model = document.body.querySelector<HTMLButtonElement>('[data-model-id="model-two"]');
    expect(model).not.toBeNull();
    await act(async () => { model!.click(); });

    expect(ACPClientAPI.setSessionModel).toHaveBeenCalledExactlyOnceWith(expect.objectContaining({
      sessionId: 'acp-session', clientId: 'dsh', modelId: 'model-two',
      remoteConnectionId: 'ssh-connection', remoteSshHost: 'a100',
    }));
    expect(configManager.setConfig).not.toHaveBeenCalled();
  });

  it('shares model and reasoning settings and writes the selected value through the remote ACP adapter', async () => {
    Object.assign(flowChatStoreMocks.sessions.get('acp-session')!, {
      remoteConnectionId: 'ssh-connection', remoteSshHost: 'a100',
    });
    await renderWithOptions([MODE_OPTION, reasoningOption], modelOptions);
    expect(container.querySelector('[data-testid="chat-reasoning-preset-selector-btn"]')).toBeNull();
    expect(container.querySelector('[data-testid="chat-model-selector-trigger-reasoning"]')?.textContent)
      .toContain('reasoningSelector.levels.medium');
    await click('chat-model-selector-btn');
    expect(document.body.querySelector('[data-testid="chat-model-selector-settings-model"]')).not.toBeNull();
    await click('chat-model-selector-settings-model');
    expect(document.body.querySelectorAll('[data-testid="chat-model-selector-option"]')).toHaveLength(1);
    await act(async () => document.body.querySelector<HTMLElement>('[data-testid="chat-model-selector-options"]')!
      .dispatchEvent(new KeyboardEvent('keydown', { key: 'Escape', bubbles: true, cancelable: true })));
    await click('chat-model-selector-settings-reasoning');
    expect(document.body.querySelector('[data-openbitfun-value="preset:auto"]')).toBeNull();
    vi.mocked(ACPClientAPI.setSessionConfigOption).mockResolvedValue({
      ...modelOptions, configOptions: [MODE_OPTION, { ...reasoningOption, currentValue: 'high' }],
    } as never);
    await act(async () => {
      document.body.querySelector<HTMLButtonElement>('[data-openbitfun-value="preset:high"]')?.click();
    });
    expect(ACPClientAPI.setSessionConfigOption).toHaveBeenCalledWith(expect.objectContaining({
      sessionId: 'acp-session', clientId: 'dsh', configId: 'reasoning-effort',
      remoteConnectionId: 'ssh-connection', remoteSshHost: 'a100',
      value: { type: 'select', value: 'high' },
    }));
    expect(container.querySelector('[data-testid="chat-model-selector-trigger-reasoning"]')?.textContent)
      .toContain('reasoningSelector.levels.high');
    expect(container.querySelector('[data-testid="chat-model-selector-btn"]')?.getAttribute('aria-expanded')).toBe('true');
    expect(document.activeElement).toBe(document.body.querySelector('[data-testid="chat-model-selector-settings-reasoning"]'));
  });

  it('keeps reasoning accessible when ACP advertises no model list', async () => {
    await renderWithOptions([MODE_OPTION, reasoningOption]);
    await click('chat-model-selector-btn');
    expect(document.body.querySelector('[data-testid="chat-model-selector-settings-model"]')).toBeNull();
    await click('chat-model-selector-settings-reasoning');
    expect(document.body.querySelectorAll('[data-testid="chat-model-selector-reasoning-options"] button:not(:disabled)')).toHaveLength(2);
    expect(document.body.querySelector('[data-openbitfun-value="unavailable:xhigh"]')).toBeNull();
    expect(container.querySelector('[data-testid="chat-acp-mode-selector-btn"]')).not.toBeNull();
  });

  it.each(['choices', 'summary'] as const)('preserves keyboard focus when the opening frame runs in the %s view', async (frameTarget) => {
    vi.useFakeTimers({ toFake: ['requestAnimationFrame', 'cancelAnimationFrame'] });
    await renderWithOptions([reasoningOption], modelOptions);
    await click('chat-model-selector-btn');
    const row = document.body.querySelector<HTMLButtonElement>('[data-testid="chat-model-selector-settings-reasoning"]')!;
    await act(async () => {
      row.focus();
      row.dispatchEvent(new KeyboardEvent('keydown', { key: 'ArrowRight', bubbles: true }));
    });
    expect(document.activeElement?.getAttribute('data-openbitfun-value')).toBe('preset:medium');
    if (frameTarget === 'choices') {
      await act(async () => { vi.advanceTimersToNextFrame(); });
      expect(document.activeElement?.getAttribute('data-openbitfun-value')).toBe('preset:medium');
    }
    await act(async () => {
      document.activeElement?.dispatchEvent(new KeyboardEvent('keydown', { key: 'Escape', bubbles: true, cancelable: true }));
    });
    const returnedRow = document.body.querySelector<HTMLButtonElement>('[data-testid="chat-model-selector-settings-reasoning"]')!;
    expect(document.activeElement).toBe(returnedRow);
    // Deliver the initial menu-focus frame after the user has already returned
    // from the choices, as can happen under a busy browser or CI runner.
    await act(async () => { vi.advanceTimersToNextFrame(); });
    expect(document.activeElement).toBe(returnedRow);
    await act(async () => {
      returnedRow.dispatchEvent(new KeyboardEvent('keydown', { key: 'Escape', bubbles: true }));
    });
    expect(document.activeElement).toBe(container.querySelector('[data-testid="chat-model-selector-btn"]'));
  });

  it('retains the current reasoning value after an ACP update fails', async () => {
    await renderWithOptions([reasoningOption], modelOptions);
    vi.mocked(ACPClientAPI.setSessionConfigOption).mockRejectedValueOnce(new Error('Host offline'));
    await click('chat-model-selector-btn');
    await click('chat-model-selector-settings-reasoning');
    await act(async () => {
      document.body.querySelector<HTMLButtonElement>('[data-openbitfun-value="preset:high"]')?.click();
    });
    expect(container.querySelector('[data-testid="chat-model-selector-trigger-reasoning"]')?.textContent)
      .toContain('reasoningSelector.levels.medium');
    expect(container.querySelector<HTMLButtonElement>('[data-testid="chat-model-selector-btn"]')?.disabled).toBe(false);
  });

  it('keeps the advertised ACP fast mode in the model list rather than the homepage', async () => {
    const fastMode = { id: 'fast-mode', name: 'Fast', type: 'boolean', currentValue: false };
    await renderWithOptions([reasoningOption, fastMode], modelOptions);
    await click('chat-model-selector-btn');
    expect(document.body.querySelector('[data-testid="chat-model-selector-settings-fast"]')).toBeNull();
    await click('chat-model-selector-settings-model');
    const fastRow = document.body.querySelector<HTMLButtonElement>('[role="menuitemcheckbox"]');
    expect(fastRow).not.toBeNull();
    vi.mocked(ACPClientAPI.setSessionConfigOption).mockResolvedValue({
      ...modelOptions, configOptions: [reasoningOption, { ...fastMode, currentValue: true }],
    } as never);
    await act(async () => { fastRow?.click(); });
    expect(ACPClientAPI.setSessionConfigOption).toHaveBeenCalledWith(expect.objectContaining({
      configId: 'fast-mode', value: { type: 'boolean', value: true },
    }));
  });


  it('uses an advertised ACP auto value instead of synthesizing a local reset', async () => {
    const withAuto = { ...reasoningOption, options: [...reasoningOption.options, { value: 'auto', name: 'Auto' }] };
    await renderWithOptions([withAuto], modelOptions);
    await click('chat-model-selector-btn');
    await click('chat-model-selector-settings-reasoning');
    expect(document.body.querySelectorAll('[data-openbitfun-value="auto"]')).toHaveLength(1);
    const autoOptions = {
      ...modelOptions, configOptions: [{ ...withAuto, currentValue: 'auto' }],
    };
    vi.mocked(ACPClientAPI.setSessionConfigOption).mockResolvedValue(autoOptions as never);
    vi.mocked(ACPClientAPI.getSessionOptions).mockResolvedValue(autoOptions as never);
    await act(async () => { document.body.querySelector<HTMLButtonElement>('[data-openbitfun-value="auto"]')?.click(); });
    expect(ACPClientAPI.setSessionConfigOption).toHaveBeenCalledWith(expect.objectContaining({
      configId: 'reasoning-effort', value: { type: 'select', value: 'auto' },
    }));
    expect(container.querySelector('[data-testid="chat-model-selector-btn"]')?.getAttribute('aria-expanded')).toBe('true');
    expect(document.body.querySelector('[data-reasoning-mode="auto"]')).not.toBeNull();
    expect(document.body.querySelector('[data-testid="chat-model-selector-intensity-option"]')).toBeNull();
    expect(document.body.querySelector('[data-testid="chat-model-selector-settings-reasoning"]')?.textContent)
      .toBe('modelSelector.home.effortreasoningSelector.auto');
  });

  it('shows an advertised model when an older ACP payload omits the current model id', async () => {
    await renderWithOptions([reasoningOption], { availableModels: modelOptions.availableModels });
    expect(container.querySelector('[data-testid="chat-model-selector-btn"]')?.textContent).toContain('Remote Model');
  });

  it('hides redundant Default-only and Default+Plan ACP mode pickers alongside the unified model capsule', async () => {
    await renderWithOptions([
      {
        id: 'mode',
        name: 'Mode',
        category: 'mode',
        type: 'select',
        currentValue: 'default',
        options: [{ value: 'default', name: 'Default' }],
      },
      reasoningOption,
    ], modelOptions);

    expect(container.querySelector('[data-testid="chat-model-selector-btn"]')).not.toBeNull();
    expect(container.querySelector('[data-testid="chat-acp-mode-selector-btn"]')).toBeNull();

    await renderWithOptions([
      {
        id: 'mode',
        name: 'Mode',
        category: 'mode',
        type: 'select',
        currentValue: 'default',
        options: [
          { value: 'default', name: 'Default' },
          { value: 'plan', name: 'Plan' },
        ],
      },
      reasoningOption,
    ], modelOptions);

    expect(container.querySelector('[data-testid="chat-model-selector-btn"]')).not.toBeNull();
    expect(container.querySelector('[data-testid="chat-acp-mode-selector-btn"]')).toBeNull();
  });

  it('groups Freehand models by channel and displays concrete model names', async () => {
    flowChatStoreMocks.sessions.set('acp-session', {
      workspaceId: 'workspace-1',
      workspacePath: '/tmp/project',
      config: { agentType: 'acp:freehand' },
    });
    vi.mocked(configManager.getConfigs).mockResolvedValue({
      'ai.models': [
        {
          id: 'mdl_provider_a_1',
          name: 'ProviderA',
          model_name: 'glm-5',
          provider: 'openai',
          base_url: 'https://provider-a.example.com/v1',
          enabled: true,
          context_window: 200_000,
        },
        {
          id: 'mdl_provider_a_2',
          name: 'ProviderA',
          model_name: 'deepseek-r1',
          provider: 'openai',
          base_url: 'https://provider-a.example.com/v1',
          enabled: true,
          context_window: 128_000,
        },
        {
          id: 'mdl_acme_1',
          name: 'Acme',
          model_name: 'gpt-5.4',
          provider: 'openai',
          base_url: 'https://acme.example.com/v1',
          enabled: true,
          context_window: 400_000,
        },
      ],
      'ai.default_models': {},
      'ai.agent_model_selections': {
        mode: { kind: 'model', model_ref: 'primary' },
        subagents: {
          default: { kind: 'inherit' },
          fork: { kind: 'inherit' },
          builtin: {},
        },
      },
    } as never);
    vi.mocked(ACPClientAPI.getSessionOptions).mockResolvedValue({
      currentModelId: 'mdl_acme_1',
      availableModels: [
        { id: 'mdl_provider_a_1', name: 'ProviderA', providerName: 'Chat Completions', description: 'Chat Completions / glm-5' },
        { id: 'mdl_provider_a_2', name: 'ProviderA', providerName: 'Chat Completions', description: 'Chat Completions / deepseek-r1' },
        { id: 'mdl_acme_1', name: 'Acme', providerName: 'Chat Completions', description: 'Chat Completions / gpt-5.4' },
      ],
      configOptions: [reasoningOption],
    } as never);

    await act(async () => {
      root.render(<ModelSelector currentMode="acp:freehand" sessionId="acp-session" reasoningTriggerPresentation="label" />);
      await Promise.resolve();
    });
    await act(async () => { await Promise.resolve(); });

    const trigger = container.querySelector<HTMLButtonElement>('[data-testid="chat-model-selector-btn"]')!;
    expect(trigger.textContent).toContain('gpt-5.4');
    expect(trigger.textContent).not.toContain('Acme');

    await click('chat-model-selector-btn');
    await click('chat-model-selector-settings-model');

    const groupLabels = Array.from(document.body.querySelectorAll('.openbitfun-model-selector__group-label'))
      .map(node => node.textContent?.trim());
    expect(groupLabels).toContain('Acme1');
    expect(groupLabels).toContain('ProviderA2');
    expect(groupLabels.join(' ')).not.toContain('Chat Completions');

    const optionNames = Array.from(document.body.querySelectorAll('[data-testid="chat-model-selector-option"]'))
      .map(node => node.getAttribute('data-model-name'));
    expect(optionNames).toEqual(['gpt-5.4', 'glm-5', 'deepseek-r1']);
  });

  it('shows newly added ai.models in an existing Freehand session with a stale saved model list and switches to them', async () => {
    flowChatStoreMocks.sessions.set('acp-session', {
      workspaceId: 'workspace-1',
      workspacePath: '/tmp/project',
      config: { agentType: 'acp:freehand' },
    });
    const baseSelections = {
      mode: { kind: 'model', model_ref: 'primary' },
      subagents: {
        default: { kind: 'inherit' },
        fork: { kind: 'inherit' },
        builtin: {},
      },
    };
    vi.mocked(configManager.getConfigs).mockResolvedValue({
      'ai.models': [
        {
          id: 'mdl_old_1',
          name: 'Acme',
          model_name: 'gpt-6.2-astra',
          provider: 'responses',
          base_url: 'https://acme.example.com/v1',
          enabled: true,
          context_window: 200_000,
        },
        {
          id: 'mdl_new_2',
          name: 'AnthropicProxy',
          model_name: 'claude-sonnet-4-6',
          provider: 'anthropic',
          base_url: 'https://anthropic.example.com/v1',
          enabled: true,
          context_window: 400_000,
        },
        {
          id: 'mdl_disabled_3',
          name: 'DisabledProvider',
          model_name: 'disabled-model',
          provider: 'openai',
          base_url: 'https://disabled.example.com/v1',
          enabled: false,
          context_window: 128_000,
        },
      ],
      'ai.default_models': {},
      'ai.agent_model_selections': baseSelections,
    } as never);
    // Persisted snapshot from an older conversation only knows about mdl_old_1.
    const staleSnapshot = {
      agentDisconnected: true,
      currentModelId: 'mdl_old_1',
      availableModels: [
        { id: 'mdl_old_1', name: 'gpt-6.2-astra', providerName: 'Acme', description: 'Acme / gpt-6.2-astra' },
      ],
      configOptions: [reasoningOption],
    };
    vi.mocked(ACPClientAPI.getSessionOptions).mockResolvedValue(staleSnapshot as never);
    vi.mocked(ACPClientAPI.setSessionModel).mockResolvedValue({
      currentModelId: 'mdl_new_2',
      // Simulate an already-live session returning its older availableModels snapshot.
      availableModels: staleSnapshot.availableModels,
      configOptions: [reasoningOption],
    } as never);

    await act(async () => {
      root.render(<ModelSelector currentMode="acp:freehand" sessionId="acp-session" reasoningTriggerPresentation="label" />);
      await Promise.resolve();
    });
    await act(async () => { await Promise.resolve(); });

    await click('chat-model-selector-btn');
    await click('chat-model-selector-settings-model');

    const optionNames = Array.from(document.body.querySelectorAll('[data-testid="chat-model-selector-option"]'))
      .map(node => node.getAttribute('data-model-name'));
    expect(optionNames).toEqual(['gpt-6.2-astra', 'claude-sonnet-4-6']);

    const newModelOption = document.body.querySelector<HTMLButtonElement>('[data-model-id="mdl_new_2"]')!;
    await act(async () => {
      newModelOption.click();
      await Promise.resolve();
    });
    await act(async () => { await Promise.resolve(); });

    expect(ACPClientAPI.setSessionModel).toHaveBeenCalledWith(expect.objectContaining({
      sessionId: 'acp-session',
      clientId: 'freehand',
      modelId: 'mdl_new_2',
    }));
    expect(flowChatStoreMocks.store.updateSessionMaxContextTokens).toHaveBeenCalledWith('acp-session', 400_000);
    const trigger = container.querySelector<HTMLButtonElement>('[data-testid="chat-model-selector-btn"]')!;
    expect(trigger.textContent).toContain('claude-sonnet-4-6');
  });

  it('updates an open Freehand conversation automatically when ai.models changes in config', async () => {
    flowChatStoreMocks.sessions.set('acp-session', {
      workspaceId: 'workspace-1',
      workspacePath: '/tmp/project',
      config: { agentType: 'acp:freehand' },
    });
    const configListeners = new Set<(path?: string) => void>();
    vi.mocked(configManager.onConfigChange).mockImplementation((listener) => {
      configListeners.add(listener);
      return () => { configListeners.delete(listener); };
    });
    const baseSelections = {
      mode: { kind: 'model', model_ref: 'primary' },
      subagents: {
        default: { kind: 'inherit' },
        fork: { kind: 'inherit' },
        builtin: {},
      },
    };
    let configuredModels = [
      {
        id: 'mdl_old_1',
        name: 'Acme',
        model_name: 'gpt-6.2-astra',
        provider: 'responses',
        base_url: 'https://acme.example.com/v1',
        enabled: true,
        context_window: 200_000,
      },
    ];
    vi.mocked(configManager.getConfigs).mockImplementation(async () => ({
      'ai.models': configuredModels,
      'ai.default_models': {},
      'ai.agent_model_selections': baseSelections,
    }) as never);
    vi.mocked(ACPClientAPI.getSessionOptions).mockResolvedValue({
      currentModelId: 'mdl_old_1',
      availableModels: [
        { id: 'mdl_old_1', name: 'gpt-6.2-astra', providerName: 'Acme', description: 'Acme / gpt-6.2-astra' },
      ],
      configOptions: [reasoningOption],
    } as never);

    await act(async () => {
      root.render(<ModelSelector currentMode="acp:freehand" sessionId="acp-session" reasoningTriggerPresentation="label" />);
      await Promise.resolve();
    });
    await act(async () => { await Promise.resolve(); });

    // User adds a new model and disables the old one in Settings while the conversation stays open.
    configuredModels = [
      {
        ...configuredModels[0],
        enabled: false,
      },
      {
        id: 'mdl_added_live',
        name: 'FreshProvider',
        model_name: 'gemini-3-pro',
        provider: 'gemini',
        base_url: 'https://fresh.example.com/v1',
        enabled: true,
        context_window: 1_000_000,
      },
    ];
    await act(async () => {
      configListeners.forEach(listener => listener('ai.models'));
      await Promise.resolve();
    });
    await act(async () => { await Promise.resolve(); });

    // Disabled active model still keeps its readable name on the trigger.
    const trigger = container.querySelector<HTMLButtonElement>('[data-testid="chat-model-selector-btn"]')!;
    expect(trigger.textContent).toContain('gpt-6.2-astra');

    await click('chat-model-selector-btn');
    await click('chat-model-selector-settings-model');

    const optionNames = Array.from(document.body.querySelectorAll('[data-testid="chat-model-selector-option"]'))
      .map(node => node.getAttribute('data-model-name'));
    expect(optionNames).toEqual(['gemini-3-pro']);
  });

  it('keeps remote SSH Freehand sessions isolated from local ai.models', async () => {
    flowChatStoreMocks.sessions.set('acp-session', {
      workspaceId: 'workspace-remote',
      workspacePath: '/srv/project',
      remoteConnectionId: 'ssh-conn-1',
      remoteSshHost: 'remote.example.internal',
      config: { agentType: 'acp:freehand' },
    });
    vi.mocked(configManager.getConfigs).mockResolvedValue({
      'ai.models': [
        {
          id: 'mdl_local_only',
          name: 'LocalProvider',
          model_name: 'local-only-model',
          provider: 'openai',
          base_url: 'https://local.example.com/v1',
          enabled: true,
        },
      ],
      'ai.default_models': {},
      'ai.agent_model_selections': {
        mode: { kind: 'model', model_ref: 'primary' },
        subagents: {
          default: { kind: 'inherit' },
          fork: { kind: 'inherit' },
          builtin: {},
        },
      },
    } as never);
    vi.mocked(ACPClientAPI.getSessionOptions).mockResolvedValue({
      currentModelId: 'remote-env-model',
      availableModels: [
        { id: 'remote-env-model', name: 'remote-env-model', providerName: 'OpenAI Responses' },
      ],
      configOptions: [reasoningOption],
    } as never);

    await act(async () => {
      root.render(<ModelSelector currentMode="acp:freehand" sessionId="acp-session" reasoningTriggerPresentation="label" />);
      await Promise.resolve();
    });
    await act(async () => { await Promise.resolve(); });

    await click('chat-model-selector-btn');
    await click('chat-model-selector-settings-model');

    const optionNames = Array.from(document.body.querySelectorAll('[data-testid="chat-model-selector-option"]'))
      .map(node => node.getAttribute('data-model-name'));
    expect(optionNames).toEqual(['remote-env-model']);
  });

});
