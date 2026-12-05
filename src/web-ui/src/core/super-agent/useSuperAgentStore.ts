import { create } from 'zustand';
import { orchestrationApi } from '@/core/orchestration/orchestrationApi';
import {
  getActiveSurfaceScope,
  isLocalSurface,
  type SurfaceScope,
} from '@/infrastructure/peer-device/deviceSurface';
import { workspaceManager } from '@/infrastructure/services/business/workspaceManager';
import { isRemoteWorkspace } from '@/shared/types/global-state';
import { createLogger } from '@/shared/utils/logger';
import { superAgentApi } from './superAgentApi';
import type {
  AssistantProfileCard,
  BatchApprovalResult,
  ChiefConfig,
  ChiefConfigPatch,
  ChiefMemorySearchResponse,
  DispatchMissionRequest,
  DispatchMissionResult,
  ProactiveAlert,
  ReinforceSquadRequest,
  ResolveApprovalsRequest,
  ResumeWorkerRequest,
  SuperAgentOverview,
  UpdateAssistantProfileRequest,
  VectorModelConfig,
  VectorModelConfigWrite,
  WorkerRunRecord,
} from './types';

const log = createLogger('useSuperAgentStore');

export const SUPER_AGENT_REMOTE_WORKSPACE_UNSUPPORTED_ERROR =
  'Flint Super-Agent orchestration is unsupported for remote workspaces';

function isLocalSurfaceOnRemoteWorkspace(scope: SurfaceScope): boolean {
  if (!isLocalSurface(scope.surfaceId)) return false;
  return isRemoteWorkspace(workspaceManager.getState().currentWorkspace);
}

interface SuperAgentState {
  overview: SuperAgentOverview | null;
  loading: boolean;
  error: string | null;
  busyAction: string | null;
  lastBatchResult: BatchApprovalResult | null;
  searchResult: ChiefMemorySearchResponse | null;
  searching: boolean;
  subscribed: boolean;

  /** Clear the outgoing projection inside the transport commit for this activation. */
  resetForSurface: (scope: SurfaceScope, hydrate: boolean) => void;
  refresh: () => Promise<SuperAgentOverview | null>;
  ensureSubscribed: () => () => void;
  updateChiefConfig: (patch: ChiefConfigPatch) => Promise<ChiefConfig>;
  updateVectorConfig: (config: VectorModelConfigWrite) => Promise<VectorModelConfig>;
  updateProfile: (request: UpdateAssistantProfileRequest) => Promise<AssistantProfileCard>;
  dispatchMission: (request: DispatchMissionRequest) => Promise<DispatchMissionResult>;
  reinforceSquad: (request: ReinforceSquadRequest) => Promise<WorkerRunRecord>;
  resolveApprovals: (request: ResolveApprovalsRequest) => Promise<BatchApprovalResult>;
  resumeWorker: (request: ResumeWorkerRequest) => Promise<WorkerRunRecord>;
  steerWorker: (workerId: string, content: string) => Promise<boolean>;
  runPatrol: () => Promise<ProactiveAlert[]>;
  dismissAlert: (alertId: string, snoozeSecs?: number) => Promise<boolean>;
  searchChiefMemory: (query: string, includeSuperseded?: boolean) => Promise<ChiefMemorySearchResponse>;
  clearSearch: () => void;
}

interface OverviewRefresh {
  scope: SurfaceScope;
  dirty: boolean;
  promise: Promise<SuperAgentOverview | null>;
}

let activeSubscribers = 0;
let unlistenUpdated: (() => void) | null = null;
let unlistenAlert: (() => void) | null = null;
let unlistenWorker: (() => void) | null = null;
let unlistenWorkspace: (() => void) | null = null;
let refreshTimer: ReturnType<typeof setTimeout> | null = null;

const emptyProjection = {
  overview: null,
  loading: false,
  error: null,
  busyAction: null,
  lastBatchResult: null,
  searchResult: null,
  searching: false,
};

function cancelScheduledRefresh(): void {
  if (refreshTimer !== null) {
    clearTimeout(refreshTimer);
    refreshTimer = null;
  }
}

export const useSuperAgentStore = create<SuperAgentState>((set, get) => {
  let refreshFlight: OverviewRefresh | null = null;

  /** Replay invalidated reads before publishing a snapshot for this activation. */
  async function refreshOverview(flight: OverviewRefresh): Promise<SuperAgentOverview | null> {
    const isCurrent = () => refreshFlight === flight && flight.scope.isCurrent();
    while (isCurrent()) {
      flight.dirty = false;
      if (isLocalSurfaceOnRemoteWorkspace(flight.scope)) {
        refreshFlight = null;
        set({
          overview: null,
          loading: false,
          error: SUPER_AGENT_REMOTE_WORKSPACE_UNSUPPORTED_ERROR,
        });
        return null;
      }
      let overview: SuperAgentOverview;
      try {
        overview = await superAgentApi.overview();
      } catch (error) {
        if (!isCurrent()) return null;
        if (flight.dirty) continue;
        refreshFlight = null;
        const message = error instanceof Error ? error.message : String(error);
        log.warn('Failed to refresh Super-Agent overview', { error: message });
        set({ loading: false, error: message });
        return null;
      }
      if (!isCurrent()) return null;
      if (flight.dirty) continue;
      refreshFlight = null;
      set({ overview, loading: false, error: null });
      return flight.scope.isCurrent() ? overview : null;
    }
    return null;
  }

  async function mutate<T>(
    action: string,
    invoke: () => Promise<T>,
    apply?: (state: SuperAgentState, result: T) => Partial<SuperAgentState>,
    reload?: 'background' | 'await',
  ): Promise<T> {
    const scope = getActiveSurfaceScope();
    set({ busyAction: action, error: null });
    try {
      scope.assertCurrent(action);
      const result = await invoke();
      scope.assertCurrent(action);
      if ((apply || reload) && refreshFlight?.scope === scope) refreshFlight.dirty = true;
      set((state) => ({ busyAction: null, ...apply?.(state, result) }));
      scope.assertCurrent(action);
      if (reload === 'background') {
        void get().refresh();
      } else if (reload === 'await') {
        await get().refresh();
        scope.assertCurrent(action);
      }
      return result;
    } catch (error) {
      scope.assertCurrent(action);
      set({ busyAction: null, error: error instanceof Error ? error.message : String(error) });
      throw error;
    }
  }

  const refreshIfSubscribed = () => {
    const { overview, error, loading, refresh } = get();
    if (activeSubscribers > 0 && (!overview || error !== null) && !loading) void refresh();
  };

  return {
    ...emptyProjection,
    subscribed: false,

    resetForSurface: (scope, hydrate) => {
      cancelScheduledRefresh();
      refreshFlight = null;
      set(emptyProjection);
      // Start network work only after the synchronous transport commit completes.
      if (hydrate && activeSubscribers > 0) {
        queueMicrotask(() => {
          if (scope.isCurrent()) refreshIfSubscribed();
        });
      }
    },

    refresh: () => {
      const scope = getActiveSurfaceScope();
      if (isLocalSurfaceOnRemoteWorkspace(scope)) {
        cancelScheduledRefresh();
        refreshFlight = null;
        set({
          overview: null,
          loading: false,
          error: SUPER_AGENT_REMOTE_WORKSPACE_UNSUPPORTED_ERROR,
        });
        return Promise.resolve(null);
      }
      if (refreshFlight?.scope === scope) {
        refreshFlight.dirty = true;
        return refreshFlight.promise;
      }
      cancelScheduledRefresh();
      const flight: OverviewRefresh = {
        scope,
        dirty: false,
        promise: Promise.resolve().then(() => refreshOverview(flight)),
      };
      refreshFlight = flight;
      set((state) => ({ loading: state.overview === null, error: null }));
      return flight.promise;
    },

    ensureSubscribed: () => {
      activeSubscribers += 1;
      if (activeSubscribers === 1) {
        const scheduleRefresh = () => {
          const scope = getActiveSurfaceScope();
          if (isLocalSurfaceOnRemoteWorkspace(scope)) {
            cancelScheduledRefresh();
            refreshFlight = null;
            set({
              overview: null,
              loading: false,
              error: SUPER_AGENT_REMOTE_WORKSPACE_UNSUPPORTED_ERROR,
            });
            return;
          }
          if (refreshFlight?.scope === scope) {
            refreshFlight.dirty = true;
            return;
          }
          cancelScheduledRefresh();
          refreshTimer = setTimeout(() => {
            refreshTimer = null;
            if (scope.isCurrent()) void get().refresh();
          }, 120);
        };
        let lastKnownRemote = isLocalSurfaceOnRemoteWorkspace(getActiveSurfaceScope());
        unlistenWorkspace = workspaceManager.addEventListener(() => {
          const scope = getActiveSurfaceScope();
          if (!isLocalSurface(scope.surfaceId)) return;
          const nowRemote = isLocalSurfaceOnRemoteWorkspace(scope);
          if (nowRemote === lastKnownRemote) return;
          lastKnownRemote = nowRemote;
          if (nowRemote) {
            cancelScheduledRefresh();
            refreshFlight = null;
            set({
              overview: null,
              loading: false,
              error: SUPER_AGENT_REMOTE_WORKSPACE_UNSUPPORTED_ERROR,
            });
          } else {
            void get().refresh();
          }
        });
        unlistenUpdated = superAgentApi.listenUpdated(scheduleRefresh);
        unlistenAlert = superAgentApi.listenChiefAlert(scheduleRefresh);
        unlistenWorker = orchestrationApi.listenWorkerUpdated(scheduleRefresh);
        set({ subscribed: true });
      }
      refreshIfSubscribed();
      return () => {
        activeSubscribers = Math.max(0, activeSubscribers - 1);
        if (activeSubscribers === 0) {
          unlistenUpdated?.();
          unlistenAlert?.();
          unlistenWorker?.();
          unlistenWorkspace?.();
          unlistenUpdated = null;
          unlistenAlert = null;
          unlistenWorker = null;
          unlistenWorkspace = null;
          cancelScheduledRefresh();
          set({ subscribed: false });
        }
      };
    },

    updateChiefConfig: (patch) => mutate(
      'chiefConfig',
      () => superAgentApi.updateChiefConfig(patch),
      ({ overview }, chiefConfig) => ({ overview: overview ? { ...overview, chiefConfig } : null }),
      'background',
    ),

    updateVectorConfig: (config) => mutate(
      'vectorConfig',
      () => superAgentApi.setVectorConfig(config),
      ({ overview }, vectorConfig) => ({ overview: overview ? { ...overview, vectorConfig } : null }),
    ),

    updateProfile: (request) => mutate(
      `profile:${request.assistantId}`,
      () => superAgentApi.updateProfile(request),
      ({ overview }, profile) => {
        if (!overview) return {};
        const exists = overview.profiles.some((p) => p.assistantId === profile.assistantId);
        const profiles = exists
          ? overview.profiles.map((p) => (p.assistantId === profile.assistantId ? profile : p))
          : [...overview.profiles, profile];
        return { overview: { ...overview, profiles } };
      },
    ),

    dispatchMission: (request) => mutate(
      'dispatch', () => superAgentApi.dispatchMission(request), undefined, 'await',
    ),

    reinforceSquad: (request) => mutate(
      `reinforce:${request.missionId}`, () => superAgentApi.reinforceSquad(request), undefined, 'await',
    ),

    resolveApprovals: (request) => mutate(
      'resolveApprovals',
      () => superAgentApi.resolveApprovals(request),
      (_state, lastBatchResult) => ({ lastBatchResult }),
      'await',
    ),

    resumeWorker: (request) => mutate(
      `resume:${request.workerId}`, () => superAgentApi.resumeWorker(request), undefined, 'await',
    ),

    steerWorker: (workerId, content) => mutate(
      `steer:${workerId}`, () => superAgentApi.steerWorker(workerId, content),
    ),

    runPatrol: () => mutate(
      'patrol', async () => (await superAgentApi.runPatrol()).surfacedAlerts, undefined, 'await',
    ),

    dismissAlert: (alertId, snoozeSecs) => mutate(
      `alert:${alertId}`,
      async () => (await superAgentApi.dismissAlert({ alertId, snoozeSecs })).updated,
      undefined,
      'await',
    ),

    searchChiefMemory: async (query, includeSuperseded = false) => {
      const action = 'search Chief memory';
      const scope = getActiveSurfaceScope();
      set({ searching: true, error: null });
      try {
        scope.assertCurrent(action);
        const searchResult = await superAgentApi.chiefSearch({ query, includeSuperseded, limit: 16 });
        scope.assertCurrent(action);
        set({ searchResult, searching: false });
        scope.assertCurrent(action);
        return searchResult;
      } catch (error) {
        scope.assertCurrent(action);
        set({ searching: false, error: error instanceof Error ? error.message : String(error) });
        throw error;
      }
    },

    clearSearch: () => set({ searchResult: null }),
  };
});
