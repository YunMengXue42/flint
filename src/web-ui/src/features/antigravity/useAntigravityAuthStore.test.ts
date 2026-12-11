/* @vitest-environment node */
import { beforeEach, describe, expect, it, vi } from 'vitest';

const apiMocks = vi.hoisted(() => ({
  isTauriRuntime: vi.fn(() => true),
  fetchStatus: vi.fn(),
  listAccounts: vi.fn(),
  startSignIn: vi.fn(),
  completeSignIn: vi.fn(),
  cancelSignIn: vi.fn(),
  switchAccount: vi.fn(),
  removeAccount: vi.fn(),
  setApiKey: vi.fn(),
  fetchUsage: vi.fn(),
}));

vi.mock('@/infrastructure/runtime', () => ({
  isDesktopRuntime: apiMocks.isTauriRuntime,
  isTauriRuntime: apiMocks.isTauriRuntime,
}));

vi.mock('./antigravityAuthApi', () => ({
  AntigravityAuthIpcError: class AntigravityAuthIpcError extends Error {
    code: string | null;
    backendUnavailable = false;
    constructor(message: string, options: { code?: string | null } = {}) {
      super(message);
      this.code = options.code ?? null;
    }
  },
  extractErrorCode: (message: string) =>
    /antigravity\.[a-z0-9_.-]+/i.exec(message)?.[0]?.toLowerCase() ?? null,
  fetchAntigravityAuthStatus: apiMocks.fetchStatus,
  fetchAntigravityAccounts: apiMocks.listAccounts,
  startAntigravitySignIn: apiMocks.startSignIn,
  completeAntigravitySignIn: apiMocks.completeSignIn,
  cancelAntigravitySignIn: apiMocks.cancelSignIn,
  switchAntigravityAccount: apiMocks.switchAccount,
  removeAntigravityAccount: apiMocks.removeAccount,
  setAntigravityApiKey: apiMocks.setApiKey,
  isAntigravityBackendUnavailable: () => false,
  resetAntigravityAuthBackendAvailability: vi.fn(),
}));

vi.mock('./antigravityUsageApi', () => ({
  fetchAntigravityUsage: apiMocks.fetchUsage,
  seedCachedAntigravityUsages: vi.fn(),
}));

import {
  resetAntigravityAuthStoreForTests,
  useAntigravityAuthStore,
} from './useAntigravityAuthStore';
import type { AntigravityAuthSnapshot } from './types';
import { activateSurface, LOCAL_SURFACE_ID } from '@/infrastructure/peer-device/deviceSurface';

function snapshot(overrides: Partial<AntigravityAuthSnapshot> = {}): AntigravityAuthSnapshot {
  return {
    status: 'signed_in',
    accounts: [
      {
        id: 'account-a',
        email: 'a@example.com',
        displayName: 'Account A',
        authKind: 'google_oauth',
        geminiDir: '/home/user/.antigravity/a',
        active: true,
        lastVerifiedAt: '2026-11-28T10:00:00.000Z',
      },
      {
        id: 'account-b',
        email: 'b@example.com',
        displayName: 'Account B',
        authKind: 'google_oauth',
        geminiDir: '/home/user/.antigravity/b',
        active: false,
        lastVerifiedAt: '2026-11-27T10:00:00.000Z',
      },
    ],
    activeAccountId: 'account-a',
    backendAvailable: true,
    checkedAt: '2026-11-29T10:00:00.000Z',
    ...overrides,
  };
}

describe('useAntigravityAuthStore', () => {
  beforeEach(() => {
    resetAntigravityAuthStoreForTests();
    for (const mock of Object.values(apiMocks)) mock.mockReset();
    apiMocks.isTauriRuntime.mockReturnValue(true);
    apiMocks.fetchStatus.mockResolvedValue(snapshot());
    apiMocks.fetchUsage.mockResolvedValue({
      status: 'ok',
      accountId: 'account-b',
      groups: [],
      checkedAt: '2026-11-29T11:00:00.000Z',
      cached: false,
    });
  });

  it('detects the host sign-in silently on initialize', async () => {
    useAntigravityAuthStore.getState().initialize();

    expect(useAntigravityAuthStore.getState().snapshot.status).toBe('checking');
    await vi.waitFor(() => {
      expect(useAntigravityAuthStore.getState().snapshot.status).toBe('signed_in');
    });
    expect(apiMocks.fetchStatus).toHaveBeenCalledTimes(1);
    expect(apiMocks.fetchStatus).toHaveBeenCalledWith({ refresh: true });
  });

  it('keeps in-flight status and account data on the device that initiated the refresh', async () => {
    const local = Promise.withResolvers<AntigravityAuthSnapshot>();
    apiMocks.fetchStatus.mockReturnValueOnce(local.promise).mockResolvedValueOnce(snapshot({ accounts: [], activeAccountId: null, status: 'signed_out' }));
    try {
      const pending = useAntigravityAuthStore.getState().refresh({ force: true });
      activateSurface('account-peer');
      await useAntigravityAuthStore.getState().refresh({ force: true });
      local.resolve(snapshot());
      await pending;
      expect(useAntigravityAuthStore.getState().snapshot.accounts).toEqual([]);
      expect(useAntigravityAuthStore.getState().snapshot.status).toBe('signed_out');

      activateSurface(LOCAL_SURFACE_ID);
      expect(useAntigravityAuthStore.getState().snapshot.activeAccountId).toBe('account-a');
    } finally {
      activateSurface(LOCAL_SURFACE_ID);
    }
  });

  it('shares one in-flight detection across concurrent refreshes', async () => {
    const { promise, resolve: resolveStatus } = Promise.withResolvers<AntigravityAuthSnapshot>();
    apiMocks.fetchStatus.mockReturnValue(promise);

    const first = useAntigravityAuthStore.getState().refresh({ force: true });
    const second = useAntigravityAuthStore.getState().refresh({ force: true });

    expect(apiMocks.fetchStatus).toHaveBeenCalledTimes(1);
    resolveStatus(snapshot());
    await Promise.all([first, second]);
    expect(useAntigravityAuthStore.getState().snapshot.status).toBe('signed_in');
  });

  it('switches optimistically and rolls back when the host rejects the switch', async () => {
    useAntigravityAuthStore.setState({ snapshot: snapshot(), initialized: true });
    apiMocks.switchAccount.mockRejectedValue(new Error('antigravity.switch_unverified'));

    const pending = useAntigravityAuthStore.getState().switchAccount('account-b');

    expect(useAntigravityAuthStore.getState().snapshot.activeAccountId).toBe('account-b');
    expect(
      useAntigravityAuthStore.getState().snapshot.accounts.find(account => account.id === 'account-b')?.active,
    ).toBe(true);

    await expect(pending).resolves.toBe(false);

    expect(apiMocks.switchAccount).toHaveBeenCalledWith('account-b');
    expect(useAntigravityAuthStore.getState().snapshot.activeAccountId).toBe('account-a');
    expect(useAntigravityAuthStore.getState().errorCode).toBe('antigravity.switch_unverified');
    expect(apiMocks.fetchStatus).toHaveBeenCalledTimes(1);
  });

  it('replaces the optimistic account state with the host list on success', async () => {
    useAntigravityAuthStore.setState({ snapshot: snapshot({ adcAvailable: true }), initialized: true });
    apiMocks.switchAccount.mockResolvedValue({
      accounts: [
        { ...snapshot().accounts[0], active: false },
        { ...snapshot().accounts[1], active: true },
      ],
      activeAccountId: 'account-b',
      authKind: 'google_oauth',
      adcAvailable: false,
      status: 'signed_in',
      backendAvailable: true,
      checkedAt: '2026-11-29T11:00:00.000Z',
    });

    await expect(
      useAntigravityAuthStore.getState().switchAccount('account-b'),
    ).resolves.toBe(true);

    expect(useAntigravityAuthStore.getState().snapshot).toMatchObject({
      activeAccountId: 'account-b',
      authKind: 'google_oauth',
      adcAvailable: false,
    });
    expect(useAntigravityAuthStore.getState().switchingAccountId).toBeNull();
    expect(useAntigravityAuthStore.getState().errorCode).toBeNull();
    await vi.waitFor(() => {
      expect(apiMocks.fetchUsage).toHaveBeenCalledWith({
        accountId: 'account-b',
        force: false,
      });
    });
  });

  it('refuses to remove the active account without calling the host', async () => {
    useAntigravityAuthStore.setState({ snapshot: snapshot(), initialized: true });

    await expect(
      useAntigravityAuthStore.getState().removeAccount('account-a'),
    ).resolves.toBe(false);

    expect(apiMocks.removeAccount).not.toHaveBeenCalled();
    expect(useAntigravityAuthStore.getState().errorCode).toBe('antigravity.account_in_use');
  });

  it('surfaces an observed auth failure as expired and re-opens recovery', () => {
    useAntigravityAuthStore.setState({
      snapshot: snapshot(),
      recoveryDismissed: true,
      initialized: true,
    });

    useAntigravityAuthStore.getState().markAuthenticationRequired();

    const state = useAntigravityAuthStore.getState();
    expect(state.snapshot.status).toBe('expired');
    expect(state.recoveryDismissed).toBe(false);
  });
});
