import React, { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import {
  AlertTriangle,
  Plus,
  Radar,
  RefreshCw,
  Send,
  SlidersHorizontal,
} from 'lucide-react';
import { Button } from '@openbitfun/ui';
import { flowChatStore } from '@/flow_chat/store/FlowChatStore';
import {
  BUILTIN_SUBAGENT_TEMPLATES,
  ensureChiefAssistantWorkspace,
  findChiefAssistantWorkspace,
  isChiefAssistantWorkspace,
  pickExecutionOptions,
  resolveChiefDisplayName,
  superAgentApi,
  useSuperAgentStore,
  type ApprovalItem,
  type AssistantProfileCard,
  type DelegationRecord,
  type DispatchMissionRequest,
  type MissionRecord,
  type UpdateAssistantProfileRequest,
  type UpsertWorkflowDraftRequest,
} from '@/core/super-agent';
import {
  getActiveSurfaceId,
  getActiveSurfaceScope,
  isSurfaceChangedError,
} from '@/infrastructure/peer-device/deviceSurface';
import { useWorkspaceContext } from '@/infrastructure/contexts/WorkspaceContext';
import { resolveAssistantName } from '@/shared/utils/assistantName';
import { notificationService } from '@/shared/notification-system';
import { isDesktopRuntime } from '@/infrastructure/runtime';
import { useSceneStore } from '@/app/stores/sceneStore';
import { SceneChromeContribution } from '@/app/components/SceneTopBar/SceneChrome';
import { useSceneChromeContext } from '@/app/components/SceneTopBar/sceneChromeContext';
import { useWorkbenchSnapStore } from '@/app/workbench/snap/workbenchSnapStore';
import { useNurseryStore } from '@/app/scenes/profile/nurseryStore';
import { AssistantAvatar } from '@/app/components/AssistantAvatar';
import type { DispatchSettingsSeed } from './ExecutionSettings';
import DispatchMissionModal, {
  type AssistantDispatchOption,
  type PlaybookDispatchPlan,
  type ProjectRepoOption,
  type UpstreamMissionOption,
} from './DispatchMissionModal';
import SuperAgentChiefPane from './SuperAgentChiefPane';
import SuperAgentOpsPanel from './SuperAgentOpsPanel';
import SuperAgentLivePane from './SuperAgentLivePane';
import SuperAgentApprovalDock from './SuperAgentApprovalDock';
import {
  collectSuperAgentArtifacts,
  createPinnedPreviewItem,
  loadPinnedPreviews,
  savePinnedPreviews,
  type PinnedPreviewItem,
} from './superAgentArtifacts';
import {
  colorForAssistant,
  isActiveDelegationStatus,
  isActiveWorkerStatus,
  loadHiddenMissionIds,
  loadPersistedChiefSessionId,
  loadSplitRatio,
  matchesAssistantId,
  saveHiddenMissionIds,
  savePersistedChiefSessionId,
  saveSplitRatio,
  shortEngineBadge,
  type AssistantViewItem,
  type LiveTarget,
  type QuoteDraft,
  type RightOpsTab,
} from './superAgentViewModel';
import './SuperAgentScene.scss';

export interface SuperAgentSceneProps {
  isActive?: boolean;
}

function actionErrorMessage(error: unknown, fallback: string): string {
  return error instanceof Error ? error.message : typeof error === 'string' ? error : fallback;
}

type RosterMember = Omit<AssistantViewItem, 'activeCount' | 'pendingApprovalCount' | 'currentTask' | 'status'>;

function buildRosterIndex(members: RosterMember[]) {
  const byId = new Map<string, number[]>();
  const byName = new Map<string, number[]>();
  const byWorkspace = new Map<string, number[]>();
  function append<K>(map: Map<K, number[]>, key: K, slot: number) {
    const slots = map.get(key);
    if (slots) slots.push(slot);
    else map.set(key, [slot]);
  }
  members.forEach(({ id, name, workspaceId }, slot) => {
    append(byId, id, slot);
    if (workspaceId !== undefined && workspaceId !== id) append(byId, workspaceId, slot);
    append(byName, name.trim().toLowerCase(), slot);
    if (workspaceId) append(byWorkspace, workspaceId, slot);
  });

  // Mirror matchesAssistantId: trim the candidate, but only case-fold names.
  function aliases(candidate: string) {
    const key = candidate?.trim();
    return [key ? byId.get(key) : undefined, key ? byName.get(key.toLowerCase()) : undefined] as const;
  }
  function owners(candidate: string, workspaceSlots?: number[]): Iterable<number> {
    const [exact, names] = aliases(candidate);
    if (!workspaceSlots && !names) return exact ?? [];
    if (!workspaceSlots && !exact) return names ?? [];
    // A row counts once per member, even if several of its aliases match.
    return new Set([...(exact ?? []), ...(names ?? []), ...(workspaceSlots ?? [])]);
  }
  return {
    owners,
    delegationOwners: (d: DelegationRecord) => owners(
      d.targetAssistantId, d.targetWorkspaceId ? byWorkspace.get(d.targetWorkspaceId) : undefined,
    ),
    first(candidate: string): RosterMember | undefined {
      const [exact, names] = aliases(candidate);
      // First in roster order, not necessarily the exact-id match.
      return members[Math.min(exact?.[0] ?? members.length, names?.[0] ?? members.length)];
    },
  };
}

function indexActivity<T extends { title: string }>(
  rows: readonly T[] | undefined,
  isActive: (row: T) => boolean,
  owners: (row: T) => Iterable<number>,
) {
  const activity: Array<{ count: number; firstTitle: string } | undefined> = [];
  for (const row of rows ?? []) {
    if (!isActive(row)) continue;
    for (const slot of owners(row)) {
      const prior = activity[slot];
      if (prior) prior.count += 1;
      else activity[slot] = { count: 1, firstTitle: row.title };
    }
  }
  return activity;
}

const SuperAgentScene: React.FC<SuperAgentSceneProps> = ({ isActive = true }) => {
  const { t } = useTranslation('scenes/profile');
  const {
    assistantWorkspacesList,
    allAssistantWorkspacesList,
    openedWorkspacesList,
    normalWorkspacesList,
    setActiveWorkspace,
  } = useWorkspaceContext();

  const overview = useSuperAgentStore((s) => s.overview);
  const storeError = useSuperAgentStore((s) => s.error);
  const busyAction = useSuperAgentStore((s) => s.busyAction);
  const searchResult = useSuperAgentStore((s) => s.searchResult);
  const searching = useSuperAgentStore((s) => s.searching);
  const refresh = useSuperAgentStore((s) => s.refresh);
  const ensureSubscribed = useSuperAgentStore((s) => s.ensureSubscribed);
  const dispatchMission = useSuperAgentStore((s) => s.dispatchMission);
  const cancelMission = useSuperAgentStore((s) => s.cancelMission);
  const resolveApprovals = useSuperAgentStore((s) => s.resolveApprovals);
  const resumeWorker = useSuperAgentStore((s) => s.resumeWorker);
  const steerWorker = useSuperAgentStore((s) => s.steerWorker);
  const runPatrol = useSuperAgentStore((s) => s.runPatrol);
  const dismissAlert = useSuperAgentStore((s) => s.dismissAlert);
  const searchChiefMemory = useSuperAgentStore((s) => s.searchChiefMemory);
  const clearSearch = useSuperAgentStore((s) => s.clearSearch);
  const updateProfile = useSuperAgentStore((s) => s.updateProfile);
  const upsertWorkflowDraft = useSuperAgentStore((s) => s.upsertWorkflowDraft);
  const discardWorkflowDraft = useSuperAgentStore((s) => s.discardWorkflowDraft);
  const launchWorkflowDraft = useSuperAgentStore((s) => s.launchWorkflowDraft);

  useEffect(() => ensureSubscribed(), [ensureSubscribed]);

  const surfaceId = getActiveSurfaceId();
  const [chiefSessionId, setChiefSessionId] = useState<string | null>(() =>
    loadPersistedChiefSessionId(surfaceId),
  );
  const [newChatNonce, setNewChatNonce] = useState(0);
  const [hiddenMissionIds, setHiddenMissionIds] = useState<string[]>(() =>
    loadHiddenMissionIds(surfaceId),
  );
  const [rightTab, setRightTab] = useState<RightOpsTab>('board');
  const [boardViewMode, setBoardViewMode] = useState<'canvas' | 'list'>('canvas');
  const [liveTarget, setLiveTarget] = useState<LiveTarget | null>(null);
  const [selectedArtifactId, setSelectedArtifactId] = useState<string | null>(null);
  const [previewAssistantFilterId, setPreviewAssistantFilterId] = useState<string | null>(null);
  const [pinnedPreviews, setPinnedPreviews] = useState<PinnedPreviewItem[]>(() =>
    loadPinnedPreviews(surfaceId),
  );
  const [rightExpanded, setRightExpanded] = useState(false);
  const [chatArtifactVersion, setChatArtifactVersion] = useState(0);
  const [quoteDraft, setQuoteDraft] = useState<QuoteDraft | null>(null);
  const [dispatchOpen, setDispatchOpen] = useState(false);
  const [dispatchSeed, setDispatchSeed] = useState<DispatchSettingsSeed>();
  const [steerDrafts, setSteerDrafts] = useState<Partial<Record<string, string>>>({});
  const [ensuredChiefWorkspace, setEnsuredChiefWorkspace] = useState<{
    id: string;
    rootPath: string;
    harnessType?: string;
  } | null>(null);
  const autoProvisionChiefRef = useRef(false);

  // Resizable 2-pane split (default 58% / 42%)
  const [splitRatio, setSplitRatio] = useState<number>(() => loadSplitRatio());
  const [isDraggingSplit, setIsDraggingSplit] = useState(false);
  const workspaceRef = useRef<HTMLDivElement | null>(null);
  const latestRatioRef = useRef(splitRatio);
  latestRatioRef.current = splitRatio;

  // Reload persisted Chief session, hidden mission list & pinned previews when surface switches
  useEffect(() => {
    setDispatchOpen(false);
    setDispatchSeed(undefined);
    setChiefSessionId(loadPersistedChiefSessionId(surfaceId));
    setHiddenMissionIds(loadHiddenMissionIds(surfaceId));
    setPinnedPreviews(loadPinnedPreviews(surfaceId));
  }, [surfaceId]);

  // Refresh live-sniffed session artifacts only when viewing the Preview tab (throttled
  // so 60Hz streaming text chunks do not trigger continuous regex scans across sessions).
  useEffect(() => {
    if (!isActive || liveTarget || rightTab !== 'preview') return;
    let timer: ReturnType<typeof setTimeout> | null = null;
    const unsub = flowChatStore.subscribe(() => {
      if (timer !== null) return;
      timer = setTimeout(() => {
        timer = null;
        setChatArtifactVersion((v) => v + 1);
      }, 500);
    });
    return () => {
      unsub();
      if (timer !== null) clearTimeout(timer);
    };
  }, [isActive, liveTarget, rightTab]);

  const handleChiefSessionChange = useCallback(
    (nextSessionId: string | null) => {
      setChiefSessionId(nextSessionId);
      savePersistedChiefSessionId(surfaceId, nextSessionId);
    },
    [surfaceId],
  );

  // Resolve the real L2 Chief assistant workspace instead of grabbing an arbitrary peer assistant.
  const chiefWorkspace = useMemo(
    () =>
      findChiefAssistantWorkspace(openedWorkspacesList ?? [])
      ?? findChiefAssistantWorkspace(allAssistantWorkspacesList ?? []),
    [allAssistantWorkspacesList, openedWorkspacesList],
  );

  useEffect(() => {
    if (chiefWorkspace || autoProvisionChiefRef.current || !isActive) return;
    // Only auto-provision when running in a real host with workspaceManager available.
    if (!isDesktopRuntime()) return;
    autoProvisionChiefRef.current = true;
    void ensureChiefAssistantWorkspace(overview?.chiefConfig)
      .then((ws) => {
        setEnsuredChiefWorkspace({
          id: ws.id,
          rootPath: ws.rootPath,
          harnessType: ws.harnessType,
        });
      })
      .catch(() => {
        autoProvisionChiefRef.current = false;
      });
  }, [chiefWorkspace, isActive, overview?.chiefConfig]);

  const chiefDisplayName = resolveChiefDisplayName(
    overview?.chiefConfig.displayName,
    t('chief.title'),
  );
  const chiefEngineBadge = shortEngineBadge(
    chiefWorkspace?.harnessType ?? ensuredChiefWorkspace?.harnessType ?? overview?.chiefConfig.engine,
  );

  // Build unified assistant roster:
  // - `assistants`: live peer assistants (excludes L2 Chief itself and ghost profiles without local workspaces)
  // - `allKnownAssistants`: includes historical profiles so old missions/memories still resolve names & colors
  const profiles = overview?.profiles;
  const { members, liveCount } = useMemo(() => {
    const rawLive: Array<{
      id: string;
      name: string;
      engine: string;
      avatarPresetId?: string;
      avatarEmoji?: string;
      workspaceId?: string;
      workspacePath?: string;
      profile?: AssistantProfileCard;
    }> = [];
    const rawHistorical: typeof rawLive = [];
    const seen = new Set<string>();

    const profilesById = new Map((profiles ?? []).map((p) => [p.assistantId, p]));
    // Use opened/active assistant workspaces for the live team roster so closed/inactive
    // recent workspaces (e.g. a previously closed "助理 8") do not reappear in Super Agent.
    // Falls back to allAssistantWorkspacesList only when a test mock omits assistantWorkspacesList.
    const liveAssistantWorkspaces = assistantWorkspacesList ?? allAssistantWorkspacesList ?? [];

    for (const ws of liveAssistantWorkspaces) {
      const id = ws.assistantId?.trim() || ws.id;
      seen.add(id);
      seen.add(ws.id);
      if (isChiefAssistantWorkspace(ws)) {
        continue;
      }
      const profile = profilesById.get(id) ?? profilesById.get(ws.id);
      const name = resolveAssistantName(ws, t('shared:agents.Claw'));
      const engine = ws.harnessType?.trim() || profile?.engine || 'Standard';
      rawLive.push({
        id,
        name,
        engine,
        avatarPresetId: ws.identity?.avatar,
        avatarEmoji: ws.identity?.emoji,
        workspaceId: ws.id,
        workspacePath: ws.rootPath,
        profile,
      });
    }

    // Keep closed assistant workspaces in historical lookup so past missions/memories
    // still resolve their real names and avatars without polluting the active roster.
    for (const ws of allAssistantWorkspacesList ?? []) {
      const id = ws.assistantId?.trim() || ws.id;
      if (seen.has(id) || seen.has(ws.id)) {
        continue;
      }
      seen.add(id);
      seen.add(ws.id);
      if (isChiefAssistantWorkspace(ws)) {
        continue;
      }
      const profile = profilesById.get(id) ?? profilesById.get(ws.id);
      const name = resolveAssistantName(ws, t('shared:agents.Claw'));
      const engine = ws.harnessType?.trim() || profile?.engine || 'Standard';
      rawHistorical.push({
        id,
        name,
        engine,
        avatarPresetId: ws.identity?.avatar,
        avatarEmoji: ws.identity?.emoji,
        workspaceId: ws.id,
        workspacePath: ws.rootPath,
        profile,
      });
    }

    for (const profile of profiles ?? []) {
      if (!seen.has(profile.assistantId)) {
        seen.add(profile.assistantId);
        rawHistorical.push({
          id: profile.assistantId,
          name: profile.displayName || profile.assistantId,
          engine: profile.engine || 'Standard',
          profile,
        });
      }
    }

    const buildMembers = (items: typeof rawLive): RosterMember[] => {
      const nameCounts = new Map<string, number>();
      for (const item of items) {
        nameCounts.set(item.name, (nameCounts.get(item.name) ?? 0) + 1);
      }

      return items.map((item) => {
        const engineLabel = shortEngineBadge(item.engine);
        const duplicate = (nameCounts.get(item.name) ?? 0) > 1;
        const disambig = duplicate ? engineLabel : '';
        const displayLabel = disambig ? `${item.name} · ${disambig}` : item.name;

        const specialty =
          item.profile?.specialties?.length
            ? item.profile.specialties.join(' · ')
            : item.profile?.activeFocus?.length
              ? `近期聚焦：${item.profile.activeFocus.slice(0, 3).join(' · ')}`
              : item.profile?.personaSummary?.trim()
                || item.profile?.notes?.trim()
                || '';

        return {
          id: item.id,
          name: item.name,
          disambig,
          displayLabel,
          engine: item.engine,
          engineLabel,
          color: colorForAssistant(item.id),
          avatarPresetId: item.avatarPresetId,
          avatarEmoji: item.avatarEmoji,
          workspaceId: item.workspaceId,
          workspacePath: item.workspacePath,
          specialty,
          profile: item.profile,
        };
      });
    };

    return {
      members: [...buildMembers(rawLive), ...buildMembers(rawHistorical)],
      liveCount: rawLive.length,
    };
  }, [allAssistantWorkspacesList, assistantWorkspacesList, profiles, t]);

  const rosterIndex = useMemo(() => buildRosterIndex(members), [members]);
  const workers = overview?.workers;
  const delegations = overview?.delegations;
  const approvals = overview?.pendingApprovals;
  const missions = overview?.missions;
  const workerActivity = useMemo(() => indexActivity(
    workers, (w) => isActiveWorkerStatus(w.status), (w) => rosterIndex.owners(w.leadAssistantId),
  ), [workers, rosterIndex]);
  const delegationActivity = useMemo(() => indexActivity(
    delegations, (d) => isActiveDelegationStatus(d.status), rosterIndex.delegationOwners,
  ), [delegations, rosterIndex]);
  const approvalActivity = useMemo(() => indexActivity(
    approvals, (a) => a.status === 'pending', (a) => rosterIndex.owners(a.leadAssistantId),
  ), [approvals, rosterIndex]);
  const missionActivity = useMemo(() => indexActivity(
    missions, (m) => m.status === 'running' || m.status === 'needs_approval', (m) => rosterIndex.owners(m.leadAssistantId),
  ), [missions, rosterIndex]);

  const { assistants, allKnownAssistants } = useMemo(() => {
    const allKnownAssistants = members.map((member, slot): AssistantViewItem => {
      const worker = workerActivity[slot];
      const delegation = delegationActivity[slot];
      const activeCount = (worker?.count ?? 0) + (delegation?.count ?? 0);
      const pendingApprovalCount = approvalActivity[slot]?.count ?? 0;
      return {
        ...member,
        activeCount,
        pendingApprovalCount,
        status: activeCount > 0 ? 'running' : pendingApprovalCount > 0 ? 'warn' : 'idle',
        currentTask: delegation?.firstTitle ?? worker?.firstTitle ?? missionActivity[slot]?.firstTitle ?? '',
      };
    });
    return { assistants: allKnownAssistants.slice(0, liveCount), allKnownAssistants };
  }, [members, liveCount, workerActivity, delegationActivity, approvalActivity, missionActivity]);

  const dispatchAssistants = useMemo<AssistantDispatchOption[]>(
    () =>
      members.slice(0, liveCount).map((a) => ({
        id: a.id,
        label: a.displayLabel,
        engine: a.engine,
        workspaceId: a.workspaceId,
        workspacePath: a.workspacePath,
      })),
    [members, liveCount],
  );

  const projectRepos = useMemo<ProjectRepoOption[]>(
    () =>
      (normalWorkspacesList ?? []).map((ws) => ({
        id: ws.id,
        label: ws.name || ws.rootPath,
        rootPath: ws.rootPath,
      })),
    [normalWorkspacesList],
  );

  const upstreamMissionOptions = useMemo<UpstreamMissionOption[]>(
    () =>
      (missions ?? [])
        .filter((m) => m.status === 'running' || m.status === 'planned' || m.status === 'needs_approval')
        .map((m) => {
          const owner = rosterIndex.first(m.leadAssistantId);
          return {
            id: m.id,
            label: `${owner?.displayLabel ?? m.leadAssistantId} · ${m.title}`,
          };
        }),
    [rosterIndex, missions],
  );

  const artifacts = useMemo(() => {
    void chatArtifactVersion;
    return collectSuperAgentArtifacts({
      overview,
      assistants: members,
      findAssistant: rosterIndex.first,
      pinnedItems: pinnedPreviews,
      projectWorkspaces: projectRepos,
    });
  }, [members, rosterIndex, chatArtifactVersion, overview, pinnedPreviews, projectRepos]);

  const artifactCountByMission = useMemo(() => {
    const counts = new Map<string, number>();
    for (const item of artifacts) {
      if (!item.missionId) continue;
      counts.set(item.missionId, (counts.get(item.missionId) ?? 0) + 1);
    }
    return counts;
  }, [artifacts]);

  const artifactCountByAssistant = useMemo(() => {
    const counts = new Map<string, number>();
    for (const item of artifacts) {
      if (!item.assistantId) continue;
      const owner = rosterIndex.first(item.assistantId);
      const key = owner?.id ?? item.assistantId;
      counts.set(key, (counts.get(key) ?? 0) + 1);
    }
    return counts;
  }, [rosterIndex, artifacts]);

  const pendingApprovals = useMemo(
    () =>
      (overview?.pendingApprovals ?? []).filter(
        (a) => a.status === 'pending' || a.status === 'applying' || a.status === 'needs_review',
      ),
    [overview?.pendingApprovals],
  );

  const activeLiveMissionId = useMemo(() => {
    if (!liveTarget) return null;
    if (liveTarget.type === 'mission') return liveTarget.missionId;
    if (liveTarget.type === 'worker') {
      return overview?.workers.find((w) => w.id === liveTarget.workerId)?.missionId ?? null;
    }
    return null;
  }, [liveTarget, overview?.workers]);

  const handleRightTabChange = useCallback((nextTab: RightOpsTab) => {
    setRightTab(nextTab);
    if (nextTab !== 'preview' && nextTab !== 'board') {
      setRightExpanded(false);
    }
  }, []);

  const handleOpenPreviewForMission = useCallback(
    (missionId: string, approvalId?: string) => {
      const match =
        (approvalId ? artifacts.find((a) => a.approvalId === approvalId) : undefined)
        ?? artifacts.find((a) => a.missionId === missionId && a.kind !== 'report')
        ?? artifacts.find((a) => a.missionId === missionId);
      if (match) {
        setSelectedArtifactId(match.id);
      }
      setPreviewAssistantFilterId(null);
      setLiveTarget(null);
      setRightTab('preview');
    },
    [artifacts],
  );

  const handleOpenPreviewForAssistant = useCallback(
    (assistantId: string) => {
      setPreviewAssistantFilterId(assistantId);
      const matchedAssistant = allKnownAssistants.find((a) => a.id === assistantId);
      const first = artifacts.find((a) =>
        matchedAssistant ? matchesAssistantId(a.assistantId, matchedAssistant) : a.assistantId === assistantId,
      );
      if (first) {
        setSelectedArtifactId(first.id);
      }
      setLiveTarget(null);
      setRightTab('preview');
    },
    [allKnownAssistants, artifacts],
  );

  const handlePinPreviewTarget = useCallback(
    (rawTarget: string) => {
      const item = createPinnedPreviewItem(rawTarget);
      if (!item) return;
      setPinnedPreviews((prev) => {
        const next = [item, ...prev.filter((p) => p.target !== item.target)];
        savePinnedPreviews(surfaceId, next);
        return next;
      });
      setPreviewAssistantFilterId(null);
      setSelectedArtifactId(item.id);
      setLiveTarget(null);
      setRightTab('preview');
    },
    [surfaceId],
  );

  const handleUnpinPreviewTarget = useCallback(
    (pinId: string) => {
      setPinnedPreviews((prev) => {
        const next = prev.filter((p) => p.id !== pinId);
        savePinnedPreviews(surfaceId, next);
        return next;
      });
    },
    [surfaceId],
  );

  const hostWorkspace = useMemo(() => {
    if (chiefWorkspace) {
      return { id: chiefWorkspace.id, rootPath: chiefWorkspace.rootPath };
    }
    if (ensuredChiefWorkspace) {
      return { id: ensuredChiefWorkspace.id, rootPath: ensuredChiefWorkspace.rootPath };
    }
    const first = assistantWorkspacesList?.[0] ?? allAssistantWorkspacesList?.[0];
    return first ? { id: first.id, rootPath: first.rootPath } : null;
  }, [allAssistantWorkspacesList, assistantWorkspacesList, chiefWorkspace, ensuredChiefWorkspace]);

  const activeLiveAssistantId = useMemo(() => {
    if (!liveTarget) return null;
    if (liveTarget.type === 'assistant') return liveTarget.assistantId;
    if (liveTarget.type === 'mission') {
      const m = overview?.missions.find((x) => x.id === liveTarget.missionId);
      if (!m) return null;
      return assistants.find((a) => matchesAssistantId(m.leadAssistantId, a))?.id ?? null;
    }
    const w = overview?.workers.find((x) => x.id === liveTarget.workerId);
    if (!w) return null;
    return assistants.find((a) => matchesAssistantId(w.leadAssistantId, a))?.id ?? null;
  }, [assistants, liveTarget, overview?.missions, overview?.workers]);

  // Dragging splitter
  const handleResizerMouseDown = useCallback((e: React.MouseEvent) => {
    e.preventDefault();
    setIsDraggingSplit(true);
  }, []);

  useEffect(() => {
    if (!isDraggingSplit) return;
    const onMove = (event: MouseEvent) => {
      const el = workspaceRef.current;
      if (!el) return;
      const rect = el.getBoundingClientRect();
      if (rect.width <= 0) return;
      const pct = ((event.clientX - rect.left) / rect.width) * 100;
      const clamped = Math.max(35, Math.min(72, pct));
      setSplitRatio(clamped);
    };
    const onUp = () => {
      setIsDraggingSplit(false);
      saveSplitRatio(latestRatioRef.current);
    };
    window.addEventListener('mousemove', onMove);
    window.addEventListener('mouseup', onUp);
    return () => {
      window.removeEventListener('mousemove', onMove);
      window.removeEventListener('mouseup', onUp);
    };
  }, [isDraggingSplit]);

  const handleResetSplit = useCallback(() => {
    setSplitRatio(58);
    saveSplitRatio(58);
  }, []);

  // Handlers
  const handleQuoteToChief = useCallback((label: string, text?: string) => {
    setQuoteDraft({
      id: Date.now(),
      label,
      text: text || label,
    });
  }, []);

  const handleClearQuote = useCallback(() => {
    setQuoteDraft(null);
  }, []);

  const handleNewChiefChat = useCallback(() => {
    handleChiefSessionChange(null);
    setNewChatNonce((n) => n + 1);
    setQuoteDraft(null);
    notificationService.success('已开启新的 Super Agent 对话');
  }, [handleChiefSessionChange]);

  const handleHideMission = useCallback((missionId: string) => {
    setHiddenMissionIds((prev) => {
      if (prev.includes(missionId)) return prev;
      const next = [...prev, missionId];
      saveHiddenMissionIds(surfaceId, next);
      return next;
    });
  }, [surfaceId]);

  const handleClearFailedMissions = useCallback((missionIds: string[]) => {
    if (missionIds.length === 0) return;
    setHiddenMissionIds((prev) => {
      const next = Array.from(new Set([...prev, ...missionIds]));
      saveHiddenMissionIds(surfaceId, next);
      return next;
    });
    notificationService.success(`已清理 ${missionIds.length} 条历史失败/中断记录`);
  }, [surfaceId]);

  const handleRestoreHiddenMissions = useCallback(() => {
    setHiddenMissionIds([]);
    saveHiddenMissionIds(surfaceId, []);
  }, [surfaceId]);

  const handleCancelMission = useCallback(async (missionId: string) => {
    try {
      await cancelMission(missionId);
      notificationService.success('已中止该任务');
    } catch (error) {
      if (!isSurfaceChangedError(error)) {
        notificationService.error(actionErrorMessage(error, '中止任务失败'));
      }
    }
  }, [cancelMission]);

  const handleConfigureDispatch = useCallback((seed: DispatchSettingsSeed) => {
    const owner = assistants.find((a) => matchesAssistantId(seed.leadAssistantId, a));
    if (!owner) {
      notificationService.warning(t('superAgent.execution.ownerUnavailable'));
      return;
    }
    setDispatchSeed({ ...seed, leadAssistantId: owner.id });
    setDispatchOpen(true);
  }, [assistants, t]);

  const handleRetryMission = useCallback(async (selected: MissionRecord) => {
    try {
      // A display preview must never become the mandate of a new run.
      const scope = getActiveSurfaceScope();
      const source = overview?.historyTotals ? await superAgentApi.overview(selected.id) : overview;
      scope.assertCurrent('retry mission');
      const mission = source?.missions.find((m) => m.id === selected.id);
      if (!mission) return;
      const targetAssistant = assistants.find((a) => matchesAssistantId(mission.leadAssistantId, a));
      if (!targetAssistant) {
        notificationService.warning(t('superAgent.execution.ownerUnavailable', {
          defaultValue: '原承接助理当前不可用，请手动重新派发',
        }));
        return;
      }
      const prior = source?.delegations?.find((d) => d.missionId === mission.id)
        ?? source?.workers.find((w) => w.missionId === mission.id && !w.supersededBy)?.mandate;
      const result = await dispatchMission({
        ...pickExecutionOptions(prior),
        callerTier: 'chief',
        leadAssistantId: targetAssistant.id,
        title: mission.title,
        summary: mission.summary || undefined,
        workspacePath: mission.workspacePath || undefined,
        kind: 'solo',
        templateIds: [],
      });
      notificationService.success(`已重新派发给 ${targetAssistant.displayLabel}：${mission.title}`);
      if (result?.mission?.id) {
        setLiveTarget({ type: 'mission', missionId: result.mission.id });
      }
    } catch (error) {
      if (!isSurfaceChangedError(error)) {
        notificationService.error(actionErrorMessage(error, '重新派发失败'));
      }
    }
  }, [assistants, dispatchMission, overview, t]);

  const handleRunPatrol = useCallback(async () => {
    try {
      const surfaced = await runPatrol();
      notificationService.success(t('chief.actions.patrolDone', { count: surfaced.length }));
      if (surfaced.length > 0) {
        setLiveTarget(null);
        setRightTab('alerts');
      }
    } catch (error) {
      if (!isSurfaceChangedError(error)) {
        notificationService.error(t('chief.actions.patrolFailed'));
      }
    }
  }, [runPatrol, t]);

  const handleOpenChiefSettings = useCallback(() => {
    void import('@/app/scenes/settings/settingsStore').then(({ useSettingsStore }) => {
      useSettingsStore.getState().openDestination({ pageId: 'ai.execution', sectionId: 'chief' });
      useSceneStore.getState().openScene('settings');
    });
  }, []);

  const handleOpenFullScreenAssistant = useCallback(async (workspaceId: string) => {
    try {
      await setActiveWorkspace(workspaceId);
      useSceneStore.getState().openScene('session');
    } catch {
      useNurseryStore.getState().openAssistant(workspaceId);
      useSceneStore.getState().openScene('assistant');
    }
  }, [setActiveWorkspace]);

  const handleDispatchFollowUp = useCallback(async (request: DispatchMissionRequest) => {
    try {
      await dispatchMission(request);
      notificationService.success(`已挂载下游接力：${request.title}`);
    } catch (error) {
      if (!isSurfaceChangedError(error)) {
        notificationService.error(actionErrorMessage(error, t('superAgent.dispatch.failedToast')));
      }
      throw error;
    }
  }, [dispatchMission, t]);

  const handleUpsertWorkflowDraft = useCallback(async (request: UpsertWorkflowDraftRequest) => {
    try {
      return await upsertWorkflowDraft(request);
    } catch (error) {
      if (!isSurfaceChangedError(error)) {
        notificationService.error(actionErrorMessage(error, '保存规划草案失败'));
      }
      throw error;
    }
  }, [upsertWorkflowDraft]);

  const handleDiscardWorkflowDraft = useCallback(async (draftId: string) => {
    try {
      const ok = await discardWorkflowDraft(draftId);
      if (ok) notificationService.success('已丢弃该规划草案');
      return ok;
    } catch (error) {
      if (!isSurfaceChangedError(error)) {
        notificationService.error(actionErrorMessage(error, '丢弃规划草案失败'));
      }
      throw error;
    }
  }, [discardWorkflowDraft]);

  const handleLaunchWorkflowDraft = useCallback(async (draftId: string) => {
    try {
      const result = await launchWorkflowDraft(draftId);
      notificationService.success(`已启动规划（共 ${result.missions.length} 步，自动接力推进）`);
      return { workflowId: result.workflowId };
    } catch (error) {
      if (!isSurfaceChangedError(error)) {
        notificationService.error(actionErrorMessage(error, '启动规划失败'));
      }
      throw error;
    }
  }, [launchWorkflowDraft]);

  const handleDispatchSubmit = useCallback(async (request: DispatchMissionRequest) => {
    try {
      const result = await dispatchMission(request);
      notificationService.success(t('superAgent.dispatch.dispatchedToast', { title: request.title }));
      if (result?.mission?.id) {
        setLiveTarget({ type: 'mission', missionId: result.mission.id });
      }
    } catch (error) {
      if (!isSurfaceChangedError(error)) {
        notificationService.error(actionErrorMessage(error, t('superAgent.dispatch.failedToast')));
      }
      throw error;
    }
  }, [dispatchMission, t]);

  const handleDispatchPlaybook = useCallback(async (plan: PlaybookDispatchPlan) => {
    const workflowId = `wf_${plan.kind}_${Date.now().toString(36)}`;
    const createdMissionIds: string[] = [];
    try {
      for (const step of plan.steps) {
        const dependsOnMissionIds = (step.dependsOnStepIndices ?? [])
          .map((idx) => createdMissionIds[idx])
          .filter((id): id is string => Boolean(id));
        const res = await dispatchMission({
          ...plan.execution,
          callerTier: 'chief',
          leadAssistantId: step.leadAssistantId,
          title: step.title,
          summary: step.summary,
          kind: 'solo',
          workflowId,
          dependsOnMissionIds: dependsOnMissionIds.length ? dependsOnMissionIds : undefined,
          workspacePath: plan.workspacePath,
          projectWorkspaceId: plan.projectWorkspaceId,
          templateIds: step.readonly ? ['researcher'] : [],
          doneMeans: step.doneMeans,
        });
        createdMissionIds.push(res.mission.id);
      }
      notificationService.success(`已发起「${plan.label}」（共 ${createdMissionIds.length} 步，自动推进）`);
      setLiveTarget(null);
      setRightTab('board');
    } catch (error) {
      if (!isSurfaceChangedError(error)) {
        notificationService.error(actionErrorMessage(error, t('superAgent.dispatch.failedToast')));
      }
      throw error;
    }
  }, [dispatchMission, t]);

  const handleSingleApproval = useCallback(
    async (item: ApprovalItem, decision: 'approve' | 'reject') => {
      try {
        const res = await resolveApprovals({ approvalIds: [item.id], decision });
        if (res.failedCount > 0) {
          notificationService.error(res.results[0]?.message || t('superAgent.approvals.actionFailed'));
        } else if (res.conflictCount > 0) {
          notificationService.warning(res.results[0]?.message || t('superAgent.approvals.singleConflictToast'));
        } else {
          notificationService.success(
            decision === 'approve'
              ? t('superAgent.approvals.approvedToast')
              : t('superAgent.approvals.rejectedToast'),
          );
        }
      } catch (error) {
        if (!isSurfaceChangedError(error)) {
          notificationService.error(actionErrorMessage(error, t('superAgent.approvals.actionFailed')));
        }
      }
    },
    [resolveApprovals, t],
  );

  const handleApproveAll = useCallback(
    async (items: ApprovalItem[]) => {
      if (items.length === 0) return;
      try {
        const res = await resolveApprovals({
          approvalIds: items.map((i) => i.id),
          decision: 'approve',
        });
        if (res.failedCount > 0) {
          notificationService.error(
            t('superAgent.mc.batchFailedToast', {
              approved: res.approvedCount,
              failed: res.failedCount,
              conflicts: res.conflictCount,
            }),
          );
        } else if (res.conflictCount > 0) {
          notificationService.warning(
            t('superAgent.approvals.batchConflictToast', {
              approved: res.approvedCount,
              conflicts: res.conflictCount,
            }),
          );
        } else {
          notificationService.success(
            t('superAgent.approvals.batchApprovedToast', { approved: res.approvedCount }),
          );
        }
      } catch (error) {
        if (!isSurfaceChangedError(error)) {
          notificationService.error(actionErrorMessage(error, t('superAgent.approvals.actionFailed')));
        }
      }
    },
    [resolveApprovals, t],
  );

  const handleResumeWorker = useCallback(
    async (workerId: string, overrideEngine?: string) => {
      try {
        await resumeWorker({ workerId, overrideEngine: overrideEngine?.trim() || undefined });
        notificationService.success(t('superAgent.recovery.resumedToast'));
      } catch (error) {
        if (!isSurfaceChangedError(error)) {
          notificationService.error(actionErrorMessage(error, t('superAgent.recovery.failedToast')));
        }
      }
    },
    [resumeWorker, t],
  );

  const handleSteerWorker = useCallback(
    async (workerId: string, content: string): Promise<boolean> => {
      try {
        const ok = await steerWorker(workerId, content);
        if (!ok) {
          notificationService.error(t('superAgent.mc.steerNotDelivered'));
          return false;
        }
        notificationService.success(t('superAgent.mc.steerSent', { worker: workerId }));
        return true;
      } catch (error) {
        if (!isSurfaceChangedError(error)) {
          notificationService.error(t('superAgent.mc.steerFailed'));
        }
        return false;
      }
    },
    [steerWorker, t],
  );

  const handleDismissAlert = useCallback(
    async (alertId: string, snoozeSecs?: number) => {
      try {
        if (!(await dismissAlert(alertId, snoozeSecs))) {
          notificationService.error(t('superAgent.mc.alertNotUpdated'));
        }
      } catch (error) {
        if (!isSurfaceChangedError(error)) {
          notificationService.error(t('superAgent.mc.alertActionFailed'));
        }
      }
    },
    [dismissAlert, t],
  );

  const handleSearchMemory = useCallback(
    (query: string, includeSuperseded: boolean) => {
      void searchChiefMemory(query, includeSuperseded).catch((error) => {
        if (!isSurfaceChangedError(error)) {
          notificationService.error(actionErrorMessage(error, t('chief.actions.searchFailed')));
        }
      });
    },
    [searchChiefMemory, t],
  );

  const handleUpdateAssistantProfile = useCallback(
    async (request: UpdateAssistantProfileRequest) => {
      try {
        await updateProfile(request);
        notificationService.success('助理画像已更新');
      } catch (error) {
        if (!isSurfaceChangedError(error)) {
          notificationService.error(actionErrorMessage(error, '保存助理画像失败'));
        }
        throw error;
      }
    },
    [updateProfile],
  );

  const sceneChrome = useSceneChromeContext();
  const snapActive = useWorkbenchSnapStore((s) => s.active);
  const hostedInShellTopBar = Boolean(sceneChrome && !snapActive);

  const templates = overview?.templates.length ? overview.templates : BUILTIN_SUBAGENT_TEMPLATES;
  const poolHint = overview
    ? `${overview.poolStats.activeWriteWorkers}/${overview.poolStats.maxConcurrentWriteWorkers} 写槽位`
    : undefined;

  const topbarActions = (
    <div className={hostedInShellTopBar ? 'sa2-shell-chrome' : 'sa2-topbar__actions'}>
      {hostedInShellTopBar && (
        <>
          <button
            type="button"
            className="sa2-shell-chrome__identity"
            data-testid="sa-brand-home-btn"
            onClick={() => {
              setLiveTarget(null);
              setRightTab('board');
            }}
            title={`${chiefDisplayName} · 返回指挥面板`}
          >
            {chiefWorkspace ? (
              <span className="sa2-brand__avatar" aria-hidden="true">
                <AssistantAvatar
                  size={18}
                  presetId={chiefWorkspace.identity?.avatar}
                  emoji={chiefWorkspace.identity?.emoji}
                  stableKey={chiefWorkspace.assistantId || chiefWorkspace.id}
                  name={chiefDisplayName}
                />
              </span>
            ) : (
              <Radar size={14} aria-hidden="true" />
            )}
            <span className="sa2-shell-chrome__engine">{chiefEngineBadge}</span>
          </button>
          <span className="sa2-shell-chrome__sep" aria-hidden="true" />
        </>
      )}

      <button
        type="button"
        className="sa2-top-btn"
        data-testid="sa-new-chat-btn"
        onClick={handleNewChiefChat}
        title="开启新的 Super Agent 对话"
      >
        <Plus size={14} />
        <span>新对话</span>
      </button>

      <button
        type="button"
        className="sa2-top-btn"
        data-testid="sa-patrol-btn"
        disabled={busyAction === 'patrol'}
        onClick={() => void handleRunPatrol()}
        title="立即执行全局巡检"
      >
        <RefreshCw size={14} />
        <span>巡检</span>
      </button>

      <button
        type="button"
        className="sa2-top-btn sa2-top-btn--dispatch"
        data-testid="sa-open-dispatch-btn"
        onClick={() => { setDispatchSeed(undefined); setDispatchOpen(true); }}
        title="向助理派发新任务"
      >
        <Send size={13} />
        <span>派发</span>
      </button>

      <button
        type="button"
        className="sa2-top-btn sa2-top-btn--icon"
        data-testid="sa-chief-settings-btn"
        onClick={handleOpenChiefSettings}
        title="Super Agent 配置"
        aria-label="Super Agent 配置"
      >
        <SlidersHorizontal size={14} />
      </button>
    </div>
  );

  return (
    <div
      className={`super-agent-scene ${hostedInShellTopBar ? 'super-agent-scene--shell-hosted' : ''} ${isDraggingSplit ? 'super-agent-scene--dragging' : ''}`}
      data-testid="super-agent-scene"
    >
      {hostedInShellTopBar ? (
        <SceneChromeContribution sceneId="super-agent">
          {topbarActions}
        </SceneChromeContribution>
      ) : (
        /* Fallback local topbar when rendered outside the main shell (Snap multi-pane / standalone tests) */
        <header className="sa2-topbar">
          <div className="sa2-topbar__left">
            <button
              type="button"
              className="sa2-brand"
              data-testid="sa-brand-home-btn"
              onClick={() => {
                setLiveTarget(null);
                setRightTab('board');
              }}
              title="返回指挥面板"
            >
              {chiefWorkspace ? (
                <span className="sa2-brand__avatar" aria-hidden="true">
                  <AssistantAvatar
                    size={22}
                    presetId={chiefWorkspace.identity?.avatar}
                    emoji={chiefWorkspace.identity?.emoji}
                    stableKey={chiefWorkspace.assistantId || chiefWorkspace.id}
                    name={chiefDisplayName}
                  />
                </span>
              ) : (
                <span className="sa2-brand__icon">
                  <Radar size={13} />
                </span>
              )}
              <span>{chiefDisplayName}</span>
            </button>

            <span className="sa2-engine-chip">{chiefEngineBadge}</span>
          </div>

          {topbarActions}
        </header>
      )}

      {storeError && (
        <div className="sa2-error-banner" role="alert">
          <span className="sa2-error-banner__msg">
            <AlertTriangle size={13} />
            {t('superAgent.mc.loadErrorBanner', { error: storeError })}
          </span>
          <Button type="button" variant="outline" size="xs" onClick={() => void refresh()}>
            {t('superAgent.mc.retryLoad')}
          </Button>
        </div>
      )}

      {/* ── Main Resizable 2-Pane Split (A + C) ────────────────────────── */}
      <div className="sa2-workspace" ref={workspaceRef}>
        <section
          className="sa2-left-pane"
          style={{
            width: `${!liveTarget && (rightTab === 'preview' || rightTab === 'board') && rightExpanded ? 30 : splitRatio}%`,
          }}
        >
          <SuperAgentChiefPane
            chiefDisplayName={chiefDisplayName}
            chiefSessionId={chiefSessionId}
            newChatNonce={newChatNonce}
            onSessionIdChange={handleChiefSessionChange}
            hostWorkspace={hostWorkspace}
            overview={overview}
            assistants={assistants}
            quoteDraft={quoteDraft}
            onClearQuote={handleClearQuote}
            isActive={isActive}
            isDraggingSplit={isDraggingSplit}
          />
        </section>

        <div
          className={`sa2-resizer ${isDraggingSplit ? 'is-dragging' : ''}`}
          role="separator"
          aria-orientation="vertical"
          aria-label="拖动调整左右比例"
          title="拖动调整左右比例（双击重置）"
          onMouseDown={(e) => {
            if (rightExpanded) setRightExpanded(false);
            handleResizerMouseDown(e);
          }}
          onDoubleClick={() => {
            setRightExpanded(false);
            handleResetSplit();
          }}
        />

        <aside className="sa2-right-pane">
          {liveTarget ? (
            <SuperAgentLivePane
              target={liveTarget}
              overview={overview}
              assistants={allKnownAssistants}
              busyAction={busyAction}
              isActive={isActive}
              isDraggingSplit={isDraggingSplit}
              steerDrafts={steerDrafts}
              onSteerDraftChange={(workerId, value) =>
                setSteerDrafts((prev) => ({ ...prev, [workerId]: value }))
              }
              onClearSteerDraft={(workerId, expected) =>
                setSteerDrafts((prev) => {
                  if (prev[workerId] !== expected) return prev;
                  const next = { ...prev };
                  delete next[workerId];
                  return next;
                })
              }
              onBackToOps={() => setLiveTarget(null)}
              onOpenLiveTarget={setLiveTarget}
              hasMissionArtifacts={Boolean(
                activeLiveMissionId && (artifactCountByMission.get(activeLiveMissionId) ?? 0) > 0,
              )}
              onOpenPreviewForMission={(missionId) => handleOpenPreviewForMission(missionId)}
              hasAssistantArtifacts={Boolean(
                activeLiveAssistantId && (artifactCountByAssistant.get(activeLiveAssistantId) ?? 0) > 0,
              )}
              onOpenPreviewForAssistant={handleOpenPreviewForAssistant}
              onQuoteToChief={handleQuoteToChief}
              onOpenFullScreenAssistant={(wsId) => void handleOpenFullScreenAssistant(wsId)}
              onSteerWorker={handleSteerWorker}
              onResumeWorker={(workerId) => handleResumeWorker(workerId)}
              onCancelMission={(missionId) => void handleCancelMission(missionId)}
              onConfigureDispatch={handleConfigureDispatch}
              onRetryMission={(mission) => void handleRetryMission(mission)}
            />
          ) : (
            <SuperAgentOpsPanel
              overview={overview}
              assistants={assistants}
              assistantLookup={allKnownAssistants}
              projectRepos={projectRepos}
              hiddenMissionIds={hiddenMissionIds}
              rightTab={rightTab}
              onRightTabChange={handleRightTabChange}
              boardViewMode={boardViewMode}
              onBoardViewModeChange={setBoardViewMode}
              artifacts={artifacts}
              artifactCountByMission={artifactCountByMission}
              selectedArtifactId={selectedArtifactId}
              previewAssistantFilterId={previewAssistantFilterId}
              onPreviewAssistantFilterChange={setPreviewAssistantFilterId}
              isActive={isActive}
              isDraggingSplit={isDraggingSplit}
              rightExpanded={rightExpanded}
              onToggleRightExpanded={() => setRightExpanded((prev) => !prev)}
              onSelectArtifact={setSelectedArtifactId}
              onPinPreviewTarget={handlePinPreviewTarget}
              onUnpinPreviewTarget={handleUnpinPreviewTarget}
              busyAction={busyAction}
              searching={searching}
              searchResult={searchResult}
              steerDrafts={steerDrafts}
              onSteerDraftChange={(workerId, value) =>
                setSteerDrafts((prev) => ({ ...prev, [workerId]: value }))
              }
              onClearSteerDraft={(workerId, expected) =>
                setSteerDrafts((prev) => {
                  if (prev[workerId] !== expected) return prev;
                  const next = { ...prev };
                  delete next[workerId];
                  return next;
                })
              }
              onOpenLiveTarget={(target) => {
                setRightExpanded(false);
                setLiveTarget(target);
              }}
              onOpenPreviewForMission={handleOpenPreviewForMission}
              onOpenPreviewForAssistant={handleOpenPreviewForAssistant}
              onQuoteToChief={handleQuoteToChief}
              onApproveSingle={(item, decision) => void handleSingleApproval(item, decision)}
              onApproveAll={(items) => void handleApproveAll(items)}
              onResumeWorker={(workerId, overrideEngine) => void handleResumeWorker(workerId, overrideEngine)}
              onSteerWorker={handleSteerWorker}
              onCancelMission={(missionId) => void handleCancelMission(missionId)}
              onConfigureDispatch={handleConfigureDispatch}
              onRetryMission={(mission) => void handleRetryMission(mission)}
              onDispatchFollowUp={handleDispatchFollowUp}
              onUpsertWorkflowDraft={handleUpsertWorkflowDraft}
              onDiscardWorkflowDraft={handleDiscardWorkflowDraft}
              onLaunchWorkflowDraft={handleLaunchWorkflowDraft}
              onHideMission={handleHideMission}
              onClearFailedMissions={handleClearFailedMissions}
              onRestoreHiddenMissions={handleRestoreHiddenMissions}
              onRunPatrol={() => void handleRunPatrol()}
              onDismissAlert={(alertId, snoozeSecs) => void handleDismissAlert(alertId, snoozeSecs)}
              onSearchMemory={handleSearchMemory}
              onClearMemorySearch={clearSearch}
              onUpdateAssistantProfile={handleUpdateAssistantProfile}
            />
          )}

          {(Boolean(liveTarget) || rightTab !== 'board') && pendingApprovals.length > 0 && (
            <SuperAgentApprovalDock
              pendingApprovals={pendingApprovals}
              busyAction={busyAction}
              onOpenPreviewForMission={handleOpenPreviewForMission}
              onApproveSingle={(item, decision) => void handleSingleApproval(item, decision)}
              onViewAllApprovals={() => {
                setLiveTarget(null);
                setRightExpanded(false);
                setRightTab('board');
              }}
            />
          )}
        </aside>
      </div>

      <DispatchMissionModal
        open={dispatchOpen}
        onOpenChange={setDispatchOpen}
        assistants={dispatchAssistants}
        projectRepos={projectRepos}
        upstreamMissions={upstreamMissionOptions}
        defaultLeadId={dispatchSeed?.leadAssistantId ?? activeLiveAssistantId ?? assistants[0]?.id ?? 'assistant-default'}
        defaultCallerTier={dispatchSeed?.callerTier ?? (activeLiveAssistantId ? 'assistant' : 'chief')}
        initialExecution={dispatchSeed?.execution}
        templates={templates}
        poolHint={poolHint}
        submitting={busyAction === 'dispatch'}
        onSubmit={handleDispatchSubmit}
        onSubmitPlaybook={handleDispatchPlaybook}
      />
    </div>
  );
};

export default SuperAgentScene;
