// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from 'vitest';
import { orchestrationApi } from '@/core/orchestration/orchestrationApi';
import { api } from '@/infrastructure/api/service-api/ApiClient';
import {
  activateSurface,
  getActiveSurfaceId,
  LOCAL_SURFACE_ID,
  onSurfaceActivated,
  SurfaceChangedError,
} from '@/infrastructure/peer-device/deviceSurface';
import { superAgentApi } from './superAgentApi';
import type { BatchApprovalResult, ChiefMemorySearchResponse, SuperAgentOverview } from './types';
import {
  SUPER_AGENT_REMOTE_WORKSPACE_UNSUPPORTED_ERROR,
  useSuperAgentStore,
} from './useSuperAgentStore';
import { workspaceManager } from '@/infrastructure/services/business/workspaceManager';
import { WorkspaceKind } from '@/shared/types/global-state';

const store = useSuperAgentStore;
const batchResult: BatchApprovalResult = {
  results: [], approvedCount: 1, rejectedCount: 0, conflictCount: 0, failedCount: 0,
};
const searchResult: ChiefMemorySearchResponse = { query: 'old surface', hits: [], vectorEnabled: false };

function commitSurface(surfaceId: string, hydrate = true) {
  activateSurface(surfaceId, (scope) => store.getState().resetForSurface(scope, hydrate));
}

const emptyProjection = {
  overview: null,
  loading: false,
  error: null,
  busyAction: null,
  lastBatchResult: null,
  searchResult: null,
  searching: false,
};

let unsubscribe: (() => void) | undefined;

afterEach(() => {
  unsubscribe?.();
  unsubscribe = undefined;
  commitSurface(LOCAL_SURFACE_ID, false);
  vi.restoreAllMocks();
  vi.useRealTimers();
  localStorage.clear();
});

describe('Chief device projection', () => {
  it('clears atomically and reloads for the new device without moving stale results or listener timers', async () => {
    const localOverview = await superAgentApi.overview();
    const peerOverview = {
      ...localOverview,
      chiefConfig: { ...localOverview.chiefConfig, displayName: 'Peer Chief' },
    };
    const pendingOverview = Promise.withResolvers<SuperAgentOverview>();
    const pendingSearch = Promise.withResolvers<ChiefMemorySearchResponse>();
    const pendingBatch = Promise.withResolvers<BatchApprovalResult>();
    const pendingConfig = Promise.withResolvers<SuperAgentOverview['chiefConfig']>();
    const overview = vi.spyOn(superAgentApi, 'overview').mockImplementation(() =>
      getActiveSurfaceId() === LOCAL_SURFACE_ID ? pendingOverview.promise : Promise.resolve(peerOverview),
    );
    vi.spyOn(superAgentApi, 'chiefSearch').mockReturnValue(pendingSearch.promise);
    vi.spyOn(superAgentApi, 'resolveApprovals').mockReturnValue(pendingBatch.promise);
    vi.spyOn(superAgentApi, 'updateChiefConfig').mockReturnValue(pendingConfig.promise);
    const stopUpdated = vi.fn();
    const stopAlert = vi.fn();
    const listenUpdated = vi.spyOn(superAgentApi, 'listenUpdated').mockReturnValue(stopUpdated);
    const listenAlert = vi.spyOn(superAgentApi, 'listenChiefAlert').mockReturnValue(stopAlert);
    vi.useFakeTimers();
    store.setState({ overview: localOverview, searchResult, lastBatchResult: batchResult });
    unsubscribe = store.getState().ensureSubscribed();
    listenUpdated.mock.calls[0][0]();

    const oldRead = store.getState().refresh();
    await Promise.resolve();
    listenUpdated.mock.calls[0][0]();
    const oldSearch = expect(store.getState().searchChiefMemory('old surface')).rejects.toBeInstanceOf(SurfaceChangedError);
    const oldBatch = expect(store.getState().resolveApprovals({ approvalIds: ['old'], decision: 'approve' })).rejects.toBeInstanceOf(SurfaceChangedError);
    const oldConfig = expect(store.getState().updateChiefConfig({ displayName: 'Old name' })).rejects.toBeInstanceOf(SurfaceChangedError);
    store.setState({ error: 'Old error', loading: true });
    let projectionAtActivation: unknown;
    const unlistenSurface = onSurfaceActivated(() => { projectionAtActivation = store.getState(); });
    try {
      commitSurface('peer-chief');
    } finally {
      unlistenSurface();
    }
    expect(projectionAtActivation).toMatchObject({ ...emptyProjection, subscribed: true });
    expect(overview).toHaveBeenCalledTimes(1);
    await vi.advanceTimersByTimeAsync(0);
    expect(overview).toHaveBeenCalledTimes(2);
    expect(store.getState().overview).toBe(peerOverview);

    pendingOverview.resolve(localOverview);
    pendingSearch.resolve(searchResult);
    pendingBatch.resolve(batchResult);
    pendingConfig.reject(new Error('old configuration failure'));
    expect(await oldRead).toBeNull();
    await Promise.all([oldSearch, oldBatch, oldConfig]);
    await vi.advanceTimersByTimeAsync(120);
    expect(overview).toHaveBeenCalledTimes(2);
    expect(store.getState()).toMatchObject({ ...emptyProjection, overview: peerOverview, subscribed: true });
    expect(listenUpdated).toHaveBeenCalledTimes(1);
    expect(listenAlert).toHaveBeenCalledTimes(1);
    expect(stopUpdated).not.toHaveBeenCalled();
    expect(stopAlert).not.toHaveBeenCalled();

    listenAlert.mock.calls[0][0]();
    await vi.advanceTimersByTimeAsync(120);
    expect(overview).toHaveBeenCalledTimes(3);
  });

  it('invalidates an in-flight hydrate even when the device id is unchanged', async () => {
    const localOverview = await superAgentApi.overview();
    const pendingOverview = Promise.withResolvers<SuperAgentOverview>();
    const overview = vi.spyOn(superAgentApi, 'overview').mockReturnValue(pendingOverview.promise);
    const oldRead = store.getState().refresh();
    await Promise.resolve();
    commitSurface(LOCAL_SURFACE_ID, false);
    pendingOverview.resolve(localOverview);
    expect(await oldRead).toBeNull();
    expect(overview).toHaveBeenCalledTimes(1);
    expect(store.getState()).toMatchObject(emptyProjection);
  });

  it('shares concurrent refreshes and publishes only the replay after invalidation', async () => {
    const stale = await superAgentApi.overview();
    const fresh = { ...stale, chiefConfig: { ...stale.chiefConfig, displayName: 'Fresh Chief' } };
    const first = Promise.withResolvers<SuperAgentOverview>();
    const replay = Promise.withResolvers<SuperAgentOverview>();
    const overview = vi.spyOn(superAgentApi, 'overview')
      .mockReturnValueOnce(first.promise)
      .mockReturnValueOnce(replay.promise);

    const initialRead = store.getState().refresh();
    await Promise.resolve();
    expect(store.getState().refresh()).toBe(initialRead);
    expect(store.getState().refresh()).toBe(initialRead);
    expect(overview).toHaveBeenCalledTimes(1);

    first.resolve(stale);
    await Promise.resolve();
    expect(overview).toHaveBeenCalledTimes(2);
    expect(store.getState()).toMatchObject({ overview: null, loading: true, error: null });

    replay.resolve(fresh);
    expect(await initialRead).toBe(fresh);
    expect(store.getState()).toMatchObject({ ...emptyProjection, overview: fresh });
  });

  it('does not let an in-flight overview overwrite a completed vector update', async () => {
    const stale = await superAgentApi.overview();
    const pending = Promise.withResolvers<SuperAgentOverview>();
    vi.spyOn(superAgentApi, 'overview').mockReturnValueOnce(pending.promise);
    store.setState({ overview: stale });

    const read = store.getState().refresh();
    await Promise.resolve();
    const vectorConfig = await store.getState().updateVectorConfig({
      enabled: true,
      providerKind: 'cloud_open_ai',
      endpoint: 'https://example.test',
      model: 'embedding',
    });

    pending.resolve(stale);
    expect(await read).toMatchObject({ vectorConfig });
    expect(store.getState().overview?.vectorConfig).toEqual(vectorConfig);
  });

  it('refreshes for worker updates, replays updates during a read, and stops on unsubscribe', async () => {
    vi.useFakeTimers();
    const current = await superAgentApi.overview();
    const fresh = { ...current, chiefConfig: { ...current.chiefConfig, displayName: 'Updated Chief' } };
    const pending = Promise.withResolvers<SuperAgentOverview>();
    const overview = vi.spyOn(superAgentApi, 'overview')
      .mockReturnValueOnce(pending.promise)
      .mockResolvedValueOnce(fresh);
    const stopWorker = vi.fn();
    const listenWorker = vi.spyOn(orchestrationApi, 'listenWorkerUpdated').mockReturnValue(stopWorker);
    store.setState({ overview: current });
    unsubscribe = store.getState().ensureSubscribed();
    const notify = listenWorker.mock.calls[0][0];
    const worker = { id: 'worker', title: 'Worker', status: 'working' as const, startedAt: '', updatedAt: '' };

    notify(worker);
    notify(worker);
    await vi.advanceTimersByTimeAsync(120);
    expect(overview).toHaveBeenCalledTimes(1);

    notify(worker);
    notify(worker);
    pending.reject(new Error('obsolete overview failure'));
    await vi.advanceTimersByTimeAsync(120);
    expect(overview).toHaveBeenCalledTimes(2);
    expect(store.getState()).toMatchObject({ ...emptyProjection, overview: fresh, subscribed: true });

    notify(worker);
    unsubscribe();
    unsubscribe = undefined;
    await vi.advanceTimersByTimeAsync(120);
    expect(stopWorker).toHaveBeenCalledTimes(1);
    expect(overview).toHaveBeenCalledTimes(2);
  });

  it('does not replace a peer command failure with a controller preview', async () => {
    const localOverview = await superAgentApi.overview();
    store.setState({ overview: localOverview });
    const invoke = vi.spyOn(api, 'invoke').mockRejectedValue(new Error('Chief is unsupported on this peer'));

    commitSurface('peer-without-chief');
    expect(await store.getState().refresh()).toBeNull();
    expect(invoke).toHaveBeenCalledWith('flint_super_agent_overview', { request: {} });
    expect(store.getState()).toMatchObject({ overview: null, loading: false, error: 'Chief is unsupported on this peer' });
  });

  it('guards local-surface remote workspaces with an explicit unsupported error and reloads when switching back to local', async () => {
    const localOverview = await superAgentApi.overview();
    const overviewSpy = vi.spyOn(superAgentApi, 'overview').mockResolvedValue(localOverview);
    let currentWorkspace: { id: string; workspaceKind: WorkspaceKind } | null = {
      id: 'remote-ssh-1',
      workspaceKind: WorkspaceKind.Remote,
    };
    const workspaceListeners = new Set<() => void>();
    vi.spyOn(workspaceManager, 'getState').mockImplementation(() => ({
      currentWorkspace,
    }) as any);
    vi.spyOn(workspaceManager, 'addEventListener').mockImplementation((listener) => {
      workspaceListeners.add(listener as () => void);
      return () => { workspaceListeners.delete(listener as () => void); };
    });

    unsubscribe = store.getState().ensureSubscribed();
    expect(overviewSpy).not.toHaveBeenCalled();
    expect(store.getState()).toMatchObject({
      overview: null,
      loading: false,
      error: SUPER_AGENT_REMOTE_WORKSPACE_UNSUPPORTED_ERROR,
    });

    // Explicit refresh on remote workspace still reports explicit unsupported state without IPC.
    expect(await store.getState().refresh()).toBeNull();
    expect(overviewSpy).not.toHaveBeenCalled();

    // Switching back to a local workspace triggers automatic overview hydration.
    currentWorkspace = { id: 'local-1', workspaceKind: WorkspaceKind.Assistant };
    workspaceListeners.forEach((fn) => fn());
    await vi.waitFor(() => expect(overviewSpy).toHaveBeenCalledTimes(1));
    expect(store.getState()).toMatchObject({
      overview: localOverview,
      loading: false,
      error: null,
    });

    // Switching back to remote clears overview and re-enters explicit unsupported state.
    currentWorkspace = { id: 'remote-ssh-1', workspaceKind: WorkspaceKind.Remote };
    workspaceListeners.forEach((fn) => fn());
    expect(store.getState()).toMatchObject({
      overview: null,
      loading: false,
      error: SUPER_AGENT_REMOTE_WORKSPACE_UNSUPPORTED_ERROR,
    });
    expect(overviewSpy).toHaveBeenCalledTimes(1);
  });

  it('does not block peer-device overview refresh when the local workspace state is remote', async () => {
    const peerOverview = await superAgentApi.overview();
    const overviewSpy = vi.spyOn(superAgentApi, 'overview').mockResolvedValue(peerOverview);
    vi.spyOn(workspaceManager, 'getState').mockReturnValue({
      currentWorkspace: { id: 'remote-ssh-1', workspaceKind: WorkspaceKind.Remote },
    } as any);

    commitSurface('peer-chief', false);
    expect(await store.getState().refresh()).toBe(peerOverview);
    expect(overviewSpy).toHaveBeenCalledTimes(1);
    expect(store.getState()).toMatchObject({ overview: peerOverview, loading: false, error: null });
  });
});

describe('Chief command receipts', () => {
  it('does not claim Chief delegation or steer delivery in the local preview', async () => {
    const request = { leadAssistantId: 'assistant', title: 'Review', templateIds: ['verifier'] };
    await expect(store.getState().dispatchMission({ ...request, callerTier: 'chief' }))
      .rejects.toThrow('Chief delegation requires a running host.');
    expect(await superAgentApi.overview()).toMatchObject({ missions: [], workers: [] });

    const { mission, workers } = await store.getState().dispatchMission(request);
    expect(mission.delegatedByChief).toBe(false);
    expect(await store.getState().steerWorker(workers[0].id, 'continue')).toBe(false);
  });

  it('returns the host acknowledgments for steer and dismiss and propagates host errors', async () => {
    const overview = await superAgentApi.overview();
    commitSurface('peer-chief', false);
    vi.spyOn(superAgentApi, 'overview').mockResolvedValue(overview);
    const invoke = vi.spyOn(api, 'invoke')
      .mockResolvedValueOnce(false)
      .mockResolvedValueOnce(true)
      .mockResolvedValueOnce({ updated: false })
      .mockResolvedValueOnce({ updated: true })
      .mockRejectedValueOnce(new Error('Worker disconnected'));

    expect(await store.getState().steerWorker('worker', 'continue')).toBe(false);
    expect(await store.getState().steerWorker('worker', 'continue')).toBe(true);
    expect(await store.getState().dismissAlert('alert', 900)).toBe(false);
    expect(await store.getState().dismissAlert('alert', 900)).toBe(true);
    await expect(store.getState().steerWorker('worker', 'continue')).rejects.toThrow('Worker disconnected');
    expect(invoke).toHaveBeenCalledWith('flint_worker_steer', { request: { workerId: 'worker', content: 'continue' } });
    expect(invoke).toHaveBeenCalledWith('flint_super_agent_dismiss_alert', { request: { alertId: 'alert', snoozeSecs: 900 } });
    expect(store.getState()).toMatchObject({ busyAction: null, error: 'Worker disconnected' });
  });
});
