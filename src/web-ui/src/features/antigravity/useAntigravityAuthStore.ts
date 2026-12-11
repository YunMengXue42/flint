import { useSyncExternalStore } from 'react';
import { createStore, useStore, type StoreApi } from 'zustand';
import { getActiveSurfaceId, onSurfaceActivated, type DeviceSurfaceId } from '@/infrastructure/peer-device/deviceSurface';
import { isDesktopRuntime } from '@/infrastructure/runtime';
import {
  AntigravityAuthIpcError,
  extractErrorCode,
  fetchAntigravityAuthStatus,
  isAntigravityBackendUnavailable,
  removeAntigravityAccount,
  resetAntigravityAuthBackendAvailability,
  setAntigravityApiKey,
  startAntigravitySignIn,
  completeAntigravitySignIn,
  cancelAntigravitySignIn,
  switchAntigravityAccount,
} from './antigravityAuthApi';
import {
  fetchAntigravityUsage,
  seedCachedAntigravityUsages,
} from './antigravityUsageApi';
import {
  type AntigravityAccountList,
  type AntigravityAuthSnapshot,
  type AntigravitySignInFlow,
  type AntigravitySignInIntent,
  type AntigravityUsageSnapshot,
  isSettledSignInPhase,
} from './types';

const REFRESH_TTL_MS = 30_000;
const FOCUS_DEBOUNCE_MS = 600;
const SIGN_IN_POLL_MS = 1_000;
const SIGN_IN_DEADLINE_MS = 310_000;
const ACP_CLIENTS_CHANGED_EVENT = 'openbitfun:acp-clients-changed';
export const ANTIGRAVITY_ACCOUNT_SWITCHED_EVENT = 'openbitfun:antigravity-account-switched';

function notifyAntigravityAccountSwitched(accountId: string | null | undefined): void {
  if (!accountId || typeof window === 'undefined' || typeof CustomEvent === 'undefined') return;
  window.dispatchEvent(new CustomEvent(ANTIGRAVITY_ACCOUNT_SWITCHED_EVENT, {
    detail: { accountId },
  }));
}

export interface AntigravityRefreshOptions {
  force?: boolean;
  geminiDir?: string;
  /** Keep an action error visible across the follow-up refresh it triggered. */
  preserveError?: boolean;
}

export interface AntigravityAuthStoreState {
  snapshot: AntigravityAuthSnapshot;
  signIn: AntigravitySignInFlow | null;
  initialized: boolean;
  refreshing: boolean;
  refreshingUsageAccountId: string | null;
  switchingAccountId: string | null;
  pendingAccountId: string | null;
  errorCode: string | null;
  recoveryDismissed: boolean;

  initialize: () => void;
  refresh: (options?: AntigravityRefreshOptions) => Promise<void>;
  refreshAccountUsage: (accountId: string, options?: { force?: boolean }) => Promise<AntigravityUsageSnapshot | null>;
  applyAccountUsage: (usage: AntigravityUsageSnapshot) => void;
  retry: () => Promise<void>;
  startSignIn: (options?: { intent?: AntigravitySignInIntent; geminiDir?: string }) => Promise<boolean>;
  completeSignIn: (code: string) => Promise<boolean>;
  cancelSignIn: () => Promise<void>;
  dismissSignIn: () => void;
  switchAccount: (accountId: string) => Promise<boolean>;
  removeAccount: (accountId: string) => Promise<boolean>;
  setApiKey: (apiKey: string, geminiDir?: string) => Promise<boolean>;
  dismissRecovery: () => void;
  markAuthenticationRequired: () => void;
}

function createInitialSnapshot(): AntigravityAuthSnapshot {
  const desktop = isDesktopRuntime();
  return {
    status: desktop ? 'checking' : 'unavailable',
    accounts: [],
    activeAccountId: null,
    backendAvailable: desktop,
    checkedAt: new Date().toISOString(),
    ...(desktop ? {} : { error: 'antigravity.desktop_only' }),
  };
}

function errorCodeOf(error: unknown): string {
  if (error instanceof AntigravityAuthIpcError && error.code) return error.code;
  if (isAntigravityBackendUnavailable(error)) return 'antigravity.backend_unavailable';
  if (error instanceof Error && /antigravity\.[a-z0-9_.-]+/i.test(error.message)) {
    return /antigravity\.[a-z0-9_.-]+/i.exec(error.message)![0].toLowerCase();
  }
  return 'antigravity.unknown';
}

function snapshotErrorCode(error: string | undefined): string | null {
  if (!error) return null;
  return extractErrorCode(error) ?? 'antigravity.unknown';
}

function unavailableSnapshot(error: string, previous?: AntigravityAuthSnapshot): AntigravityAuthSnapshot {
  return {
    ...(previous ?? createInitialSnapshot()),
    status: 'unavailable',
    backendAvailable: false,
    checkedAt: new Date().toISOString(),
    error,
  };
}

function createAuthStore(surfaceId: DeviceSurfaceId) {
  const isActive = () => getActiveSurfaceId() === surfaceId;

let refreshPromise: Promise<void> | null = null;
let lastRefreshAt = 0;
let focusDebounceTimer: ReturnType<typeof setTimeout> | null = null;
let signInPollTimer: ReturnType<typeof setInterval> | null = null;
let signInPollInFlight = false;
let signInStartedAt = 0;
let listenersAttached = false;
let detachListeners: (() => void) | null = null;

function stopSignInPolling(): void {
  if (signInPollTimer !== null) {
    clearInterval(signInPollTimer);
    signInPollTimer = null;
  }
}

function ensureSignInPolling(): void {
  if (signInPollTimer !== null || !isDesktopRuntime()) return;
  signInPollTimer = setInterval(() => {
    void pollSignIn();
  }, SIGN_IN_POLL_MS);
}

async function pollSignIn(): Promise<void> {
  if (!isActive()) {
    stopSignInPolling();
    return;
  }
  if (signInPollInFlight) return;
  signInPollInFlight = true;
  try {
    const current = store.getState();
    if (!current.signIn || isSettledSignInPhase(current.signIn.phase)) {
      stopSignInPolling();
      return;
    }
    if (Date.now() - signInStartedAt > SIGN_IN_DEADLINE_MS) {
      store.setState({
        signIn: { ...current.signIn, phase: 'expired' },
        errorCode: 'antigravity.expired',
      });
      stopSignInPolling();
      return;
    }
    const snapshot = await fetchAntigravityAuthStatus({ refresh: true });
    applySnapshot(snapshot);
    if (snapshot.status === 'unavailable') stopSignInPolling();
  } catch (error) {
    store.setState({ errorCode: errorCodeOf(error) });
    if (isAntigravityBackendUnavailable(error)) stopSignInPolling();
  } finally {
    signInPollInFlight = false;
  }
}

function mergeCachedUsageIntoAccounts(
  previousAccounts: AntigravityAuthSnapshot['accounts'],
  incomingAccounts: AntigravityAuthSnapshot['accounts'],
): AntigravityAuthSnapshot['accounts'] {
  const prevById = new Map(previousAccounts.map(account => [account.id, account.usage]));
  return incomingAccounts.map(account => {
    const incomingUsage = account.usage ?? null;
    const previousUsage = prevById.get(account.id) ?? null;
    if (incomingUsage && previousUsage) {
      const inTs = Date.parse(incomingUsage.checkedAt);
      const prevTs = Date.parse(previousUsage.checkedAt);
      if (Number.isFinite(prevTs) && (!Number.isFinite(inTs) || prevTs > inTs)) {
        return { ...account, usage: previousUsage };
      }
    }
    if (!incomingUsage && previousUsage) {
      return { ...account, usage: previousUsage };
    }
    return account;
  });
}

function maybeAutoProbeActiveUsage(): void {
  const state = store.getState();
  if (!isActive() || state.refreshingUsageAccountId) return;
  const activeId = state.snapshot.activeAccountId;
  if (!activeId) return;
  const activeAccount = state.snapshot.accounts.find(account => account.id === activeId);
  if (!activeAccount || activeAccount.authKind !== 'google_oauth') return;
  if (activeAccount.usage && activeAccount.usage.status !== 'unavailable') return;
  void state.refreshAccountUsage(activeId, { force: false });
}

function applySnapshot(snapshot: AntigravityAuthSnapshot): void {
  const previous = store.getState();
  const mergedAccounts = mergeCachedUsageIntoAccounts(previous.snapshot.accounts, snapshot.accounts);
  const nextSnapshot: AntigravityAuthSnapshot = {
    ...snapshot,
    accounts: mergedAccounts,
  };
  seedCachedAntigravityUsages(mergedAccounts);
  let signIn = previous.signIn;
  if (nextSnapshot.flow) {
    signIn = nextSnapshot.flow;
    if (!isSettledSignInPhase(nextSnapshot.flow.phase)) {
      if (!signInStartedAt) signInStartedAt = Date.now();
    }
  } else if (signIn && !isSettledSignInPhase(signIn.phase) && nextSnapshot.status === 'signed_in') {
    signIn = { ...signIn, phase: 'signed_in' };
  }

  store.setState({
    snapshot: nextSnapshot,
    signIn,
    errorCode: nextSnapshot.status === 'unavailable'
      ? snapshotErrorCode(nextSnapshot.error) ?? 'antigravity.backend_unavailable'
      : null,
  });

  if (
    previous.snapshot.activeAccountId
    && nextSnapshot.activeAccountId
    && previous.snapshot.activeAccountId !== nextSnapshot.activeAccountId
  ) {
    notifyAntigravityAccountSwitched(nextSnapshot.activeAccountId);
    maybeAutoProbeActiveUsage();
  } else if (
    previous.signIn
    && !isSettledSignInPhase(previous.signIn.phase)
    && signIn?.phase === 'signed_in'
  ) {
    maybeAutoProbeActiveUsage();
  }

  if (signIn && !isSettledSignInPhase(signIn.phase) && nextSnapshot.status !== 'unavailable') {
    ensureSignInPolling();
  } else {
    stopSignInPolling();
  }
}

function applyAccountList(list: AntigravityAccountList): void {
  const previous = store.getState().snapshot;
  const mergedAccounts = mergeCachedUsageIntoAccounts(previous.accounts, list.accounts);
  seedCachedAntigravityUsages(mergedAccounts);
  const snapshot: AntigravityAuthSnapshot = {
    ...previous,
    accounts: mergedAccounts,
    activeAccountId: list.activeAccountId,
    authKind: list.authKind,
    adcAvailable: list.adcAvailable,
    status: list.status,
    backendAvailable: list.backendAvailable,
    checkedAt: list.checkedAt,
    ...(list.error ? { error: list.error } : {}),
  };
  if (list.status === 'unavailable') {
    store.setState({
      snapshot,
      errorCode: snapshotErrorCode(list.error) ?? 'antigravity.backend_unavailable',
    });
    return;
  }
  store.setState({
    snapshot,
    errorCode: null,
  });
  lastRefreshAt = Date.now();
}

function attachListeners(): void {
  if (listenersAttached || typeof window === 'undefined' || typeof document === 'undefined') return;
  const scheduleRefresh = () => {
    if (focusDebounceTimer !== null) clearTimeout(focusDebounceTimer);
    focusDebounceTimer = setTimeout(() => {
      focusDebounceTimer = null;
      if (!isActive() || Date.now() - lastRefreshAt < REFRESH_TTL_MS) return;
      void store.getState().refresh({ force: true });
    }, FOCUS_DEBOUNCE_MS);
  };
  const handleVisibility = () => {
    if (document.visibilityState === 'visible') scheduleRefresh();
  };
  const handleClientsChanged = () => {
    if (isActive()) void store.getState().retry();
  };
  window.addEventListener('focus', scheduleRefresh);
  document.addEventListener('visibilitychange', handleVisibility);
  window.addEventListener(ACP_CLIENTS_CHANGED_EVENT, handleClientsChanged);
  const unlistenSurface = onSurfaceActivated(() => {
    if (isActive()) void store.getState().refresh({ force: true });
    else stopSignInPolling();
  });
  listenersAttached = true;
  detachListeners = () => {
    window.removeEventListener('focus', scheduleRefresh);
    document.removeEventListener('visibilitychange', handleVisibility);
    window.removeEventListener(ACP_CLIENTS_CHANGED_EVENT, handleClientsChanged);
    unlistenSurface();
    listenersAttached = false;
    detachListeners = null;
  };
}

const store = createStore<AntigravityAuthStoreState>((set, get) => ({
  snapshot: createInitialSnapshot(),
  signIn: null,
  initialized: false,
  refreshing: false,
  refreshingUsageAccountId: null,
  switchingAccountId: null,
  pendingAccountId: null,
  errorCode: null,
  recoveryDismissed: false,

  initialize: () => {
    if (get().initialized) return;
    set({ initialized: true });
    if (!isDesktopRuntime()) {
      set({
        snapshot: unavailableSnapshot('antigravity.desktop_only'),
        errorCode: 'antigravity.desktop_only',
      });
      return;
    }
    attachListeners();
    void get().refresh({ force: true });
  },

  refresh: (options = {}) => {
    if (!isActive()) return Promise.resolve();
    if (refreshPromise) return refreshPromise;
    if (!isDesktopRuntime()) {
      set({
        snapshot: unavailableSnapshot('antigravity.desktop_only', get().snapshot),
        errorCode: 'antigravity.desktop_only',
      });
      return Promise.resolve();
    }
    const now = Date.now();
    if (!options.force && now - lastRefreshAt < REFRESH_TTL_MS && get().snapshot.status !== 'checking') {
      return Promise.resolve();
    }

    refreshPromise = (async () => {
      set({ refreshing: true });
      try {
        const snapshot = await fetchAntigravityAuthStatus({
          refresh: Boolean(options.force),
          ...(options.geminiDir ? { geminiDir: options.geminiDir } : {}),
        });
        lastRefreshAt = Date.now();
        set({ refreshing: false });
        const preservedError = options.preserveError ? get().errorCode : null;
        applySnapshot(snapshot);
        if (preservedError) set({ errorCode: preservedError });
      } catch (error) {
        const code = errorCodeOf(error);
        set({
          refreshing: false,
          errorCode: code,
          snapshot: unavailableSnapshot(code, get().snapshot),
        });
      } finally {
        refreshPromise = null;
      }
    })();
    return refreshPromise;
  },

  refreshAccountUsage: async (accountId: string, options = {}) => {
    if (!isActive() || !accountId.trim()) return null;
    if (get().refreshingUsageAccountId) return null;
    set({ refreshingUsageAccountId: accountId });
    try {
      const result = await fetchAntigravityUsage({
        accountId,
        force: options.force ?? true,
      });
      get().applyAccountUsage({
        ...result,
        accountId: result.accountId ?? accountId,
      });
      return result;
    } finally {
      if (get().refreshingUsageAccountId === accountId) {
        set({ refreshingUsageAccountId: null });
      }
    }
  },

  applyAccountUsage: (usage: AntigravityUsageSnapshot) => {
    const targetId = usage.accountId?.trim();
    if (!targetId) return;
    const current = get().snapshot;
    let changed = false;
    const nextAccounts = current.accounts.map(account => {
      if (account.id !== targetId) return account;
      // Do not clobber a previously known good snapshot with a transient unavailable error.
      if (usage.status === 'unavailable' && account.usage?.status === 'ok') {
        return account;
      }
      changed = true;
      return { ...account, usage };
    });
    if (changed) {
      seedCachedAntigravityUsages(nextAccounts);
      set({ snapshot: { ...current, accounts: nextAccounts } });
    }
  },

  retry: async () => {
    if (!isActive()) return;
    resetAntigravityAuthBackendAvailability();
    await get().refresh({ force: true });
  },

  startSignIn: async (options = {}) => {
    if (!isActive()) return false;
    const current = get().signIn;
    if (current && !isSettledSignInPhase(current.phase)) {
      return false;
    }
    set({ errorCode: null });
    try {
      const result = await startAntigravitySignIn({
        intent: options.intent ?? (
          get().snapshot.accounts.length > 0 || get().snapshot.status === 'signed_in'
            ? 'add_account'
            : 'sign_in'
        ),
        ...(options.geminiDir ? { geminiDir: options.geminiDir } : {}),
      });
      signInStartedAt = Date.now();
      set({ signIn: result });
      if (isSettledSignInPhase(result.phase)) {
        stopSignInPolling();
        if (result.phase === 'signed_in') void get().refresh({ force: true });
      } else {
        ensureSignInPolling();
      }
      return true;
    } catch (error) {
      set({ errorCode: errorCodeOf(error) });
      return false;
    }
  },

  completeSignIn: async (code: string) => {
    if (!isActive()) return false;
    const current = get().signIn;
    const trimmed = code.trim();
    if (!current || !trimmed) return false;
    set({
      signIn: { ...current, phase: 'verifying', error: undefined },
      errorCode: null,
    });
    try {
      const result = await completeAntigravitySignIn(current.flowId, trimmed);
      set({ signIn: result });
      if (isSettledSignInPhase(result.phase)) {
        stopSignInPolling();
        if (result.phase === 'signed_in') {
          void get().refresh({ force: true });
        } else if (result.error) {
          set({ errorCode: snapshotErrorCode(result.error) });
        }
      } else {
        ensureSignInPolling();
      }
      return true;
    } catch (error) {
      const errorCode = errorCodeOf(error);
      set({
        errorCode,
        signIn: errorCode === 'antigravity.code_rejected'
          ? { ...current, phase: 'waiting' }
          : { ...current, phase: 'failed', error: errorCode },
      });
      if (errorCode !== 'antigravity.code_rejected') stopSignInPolling();
      return false;
    }
  },

  cancelSignIn: async () => {
    if (!isActive()) return;
    const current = get().signIn;
    if (!current) return;
    stopSignInPolling();
    set({ signIn: { ...current, phase: 'cancelled' } });
    try {
      await cancelAntigravitySignIn(current.flowId);
    } catch (error) {
      set({ errorCode: errorCodeOf(error) });
    }
  },

  dismissSignIn: () => {
    stopSignInPolling();
    signInStartedAt = 0;
    set({ signIn: null, errorCode: null });
  },

  switchAccount: async (accountId: string) => {
    if (!isActive()) return false;
    const before = get().snapshot;
    if (!accountId || accountId === before.activeAccountId) return true;
    if (get().switchingAccountId) return false;

    set({
      switchingAccountId: accountId,
      errorCode: null,
      snapshot: {
        ...before,
        activeAccountId: accountId,
        authKind: before.accounts.find(account => account.id === accountId)?.authKind,
        accounts: before.accounts.map(account => ({
          ...account,
          active: account.id === accountId,
        })),
      },
    });

    try {
      const list = await switchAntigravityAccount(accountId);
      applyAccountList(list);
      set({ switchingAccountId: null });
      notifyAntigravityAccountSwitched(list.activeAccountId ?? accountId);
      maybeAutoProbeActiveUsage();
      return true;
    } catch (error) {
      const code = errorCodeOf(error);
      set({ snapshot: before, switchingAccountId: null, errorCode: code });
      if (!isAntigravityBackendUnavailable(error)) {
        void get().refresh({ force: true, preserveError: true });
      }
      return false;
    }
  },

  removeAccount: async (accountId: string) => {
    if (!isActive()) return false;
    if (!accountId || get().pendingAccountId) return false;
    if (get().snapshot.activeAccountId === accountId) {
      set({ errorCode: 'antigravity.account_in_use' });
      return false;
    }
    set({ pendingAccountId: accountId, errorCode: null });
    try {
      const list = await removeAntigravityAccount(accountId);
      applyAccountList(list);
      return true;
    } catch (error) {
      set({ errorCode: errorCodeOf(error) });
      return false;
    } finally {
      set({ pendingAccountId: null });
    }
  },

  setApiKey: async (apiKey: string, geminiDir?: string) => {
    if (!isActive()) return false;
    if (!apiKey.trim() || get().pendingAccountId) return false;
    set({ pendingAccountId: 'api_key', errorCode: null });
    try {
      const previousActiveId = get().snapshot.activeAccountId;
      const list = await setAntigravityApiKey(apiKey.trim(), geminiDir?.trim() || undefined);
      applyAccountList(list);
      if (list.activeAccountId && list.activeAccountId !== previousActiveId) {
        notifyAntigravityAccountSwitched(list.activeAccountId);
      }
      return true;
    } catch (error) {
      set({ errorCode: errorCodeOf(error) });
      return false;
    } finally {
      set({ pendingAccountId: null });
    }
  },

  dismissRecovery: () => set({ recoveryDismissed: true }),

  markAuthenticationRequired: () => {
    const snapshot = get().snapshot;
    if (snapshot.status !== 'signed_in') {
      set({ recoveryDismissed: false });
      return;
    }
    set({
      recoveryDismissed: false,
      snapshot: {
        ...snapshot,
        status: 'expired',
        checkedAt: new Date().toISOString(),
      },
    });
  },
}));

function dispose(): void {
  stopSignInPolling();
  if (focusDebounceTimer !== null) {
    clearTimeout(focusDebounceTimer);
    focusDebounceTimer = null;
  }
  detachListeners?.();
}

  return { store, dispose };
}

interface AuthStoreEntry {
  store: StoreApi<AntigravityAuthStoreState>;
  dispose: () => void;
}

const stores = new Map<DeviceSurfaceId, AuthStoreEntry>();

function storeFor(surfaceId: DeviceSurfaceId): StoreApi<AntigravityAuthStoreState> {
  let entry = stores.get(surfaceId);
  if (!entry) {
    entry = createAuthStore(surfaceId);
    stores.set(surfaceId, entry);
  }
  return entry.store;
}

export const useAntigravityAuthStore = Object.assign(
  <T,>(select: (state: AntigravityAuthStoreState) => T): T => {
    const surfaceId = useSyncExternalStore(onSurfaceActivated, getActiveSurfaceId, getActiveSurfaceId);
    return useStore(storeFor(surfaceId), select);
  },
  {
    getState: () => storeFor(getActiveSurfaceId()).getState(),
    setState: (state: Partial<AntigravityAuthStoreState>) => storeFor(getActiveSurfaceId()).setState(state),
  },
);

export function resetAntigravityAuthStoreForTests(): void {
  for (const entry of stores.values()) entry.dispose();
  stores.clear();
}
