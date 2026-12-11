/**
 * SceneViewport — renders the active scene component.
 *
 * Open scene hosts stay mounted, but only the active host is visible. Workspace
 * session tabs share one Session host backed by the authoritative selection;
 * their resource identity is independent of the host's mounting lifetime.
 *
 * When no scene is selected, the viewport renders WelcomeScene as a shell-owned
 * landing surface rather than manufacturing a tab for it. Background tabs may
 * remain open while the shell is idle.
 */
import { lazyWithRecovery } from '@/shared/utils/lazyWithRecovery';

import React, {
  Suspense,
  useCallback,
  useEffect,
  useLayoutEffect,
  useMemo,
  useRef,
  useState,
} from 'react';
import type { SceneTabId } from '../components/SceneBar/types';
import { getSceneViewId, isSessionSceneId, parseSessionSceneTabId } from '../components/SceneBar/types';
import type { ConversationSessionRef } from '@/flow_chat/contexts/conversationViewScope';
import {
  getHistorySessionOpenTransitionSnapshot,
  subscribeHistorySessionOpenTransition,
} from '@/flow_chat/services/sessionOpenIntent';
import { useSceneManager } from '../hooks/useSceneManager';
import { useI18n } from '@/infrastructure/i18n/hooks/useI18n';
import { useDialogCompletionNotify } from '../hooks/useDialogCompletionNotify';
import { Spinner, SplitViewSurface } from '@openbitfun/ui';
import { sceneSelection, selectedScene, standaloneSettingsPane, tabPane } from '../workbench/scenePaneModel';
import { useWorkbenchPaneLayout, workbenchSplitMode } from '../workbench/workbenchPaneLayoutStore';
import {
  findSnapCellForView,
  getSnapMemberTone,
  useSnapDeck,
  useSnapFlip,
} from '../workbench/snap/snapDeckContext';
import { SnapPaneChrome } from '../workbench/snap/SnapPaneChrome';
import type { SnapRect } from '../workbench/snap/snapTree';
import type { SnapMemberId } from '../workbench/snap/workbenchSnapStore';
import { useSceneStore } from '../stores/sceneStore';
import SettingsScene from './settings/SettingsScene';
import { useSettingsStore } from './settings/settingsStore';
import { prepareLocalPluginInstaller } from './extensions/localPlugins';
import { DEFAULT_SETTINGS_PAGE_ID, preloadSettingsPage } from './settings/settingsRegistry';
import { backgroundTaskScheduler } from '@/shared/utils/backgroundTaskScheduler';
import WelcomeScene from './welcome/WelcomeScene';
import { useContentResourceStore } from '../workbench/contentResourceStore';
import './SceneViewport.scss';

const SessionScene = lazyWithRecovery(() => import('./session/SessionScene'));
const ContentResourceView = lazyWithRecovery(() => import('../workbench/ContentResourceView'));

// Share the render's loader without gating restore or marking a scene ready.
// A failed speculative import can be retried when the scene actually mounts.
function useSessionIntentPreload(): void {
  useEffect(() => {
    const warm = () => { void SessionScene.preload().catch(() => {}); };
    const onHistoryIntent = () => { if (getHistorySessionOpenTransitionSnapshot()) warm(); };
    onHistoryIntent();
    const stopHistory = subscribeHistorySessionOpenTransition(onHistoryIntent);
    // A restored pinned tab can start disk/peer hydration before a history
    // record exists; its pending destination already identifies the view.
    if (isSessionSceneId(useSceneStore.getState().pendingTabId)) warm();
    const stopPending = useSceneStore.subscribe((next, previous) => {
      if (next.pendingTabId !== previous.pendingTabId && isSessionSceneId(next.pendingTabId)) warm();
    });
    return () => { stopPending(); stopHistory(); };
  }, []);
}

const TerminalScene   = lazyWithRecovery(() => import('./terminal/TerminalScene'));
const GitScene        = lazyWithRecovery(() => import('./git/GitScene'));
const PersonalOverviewScene = lazyWithRecovery(() => import('./personal-overview/PersonalOverviewScene'));
const ProjectResourcesScene = lazyWithRecovery(() => import('./project-resources/ProjectResourcesScene'));
const AgentsScene       = lazyWithRecovery(() => import('./agents/AgentsScene'));
const AssistantScene    = lazyWithRecovery(() => import('./assistant/AssistantScene'));
const SuperAgentScene   = lazyWithRecovery(() => import('./super-agent/SuperAgentScene'));
const SkillsScene     = lazyWithRecovery(() => import('./skills/SkillsScene'));
const MiniAppGalleryScene = lazyWithRecovery(() => import('./sparks/MiniAppGalleryScene'));
const TodosScene      = lazyWithRecovery(() => import('./todos/TodosScene'));
const MiniAppScene    = lazyWithRecovery(() => import('./sparks/MiniAppScene'));
const PluginWorkbenchScene = lazyWithRecovery(() => import('./extensions/PluginWorkbenchScene'));

// The plugin form needs a synchronous validation result on its first submit.
// Both settings hosts share this prerequisite and the page's Suspense boundary.
const ReadyPluginInstaller = lazyWithRecovery(async () => {
  await prepareLocalPluginInstaller();
  return { default: () => null };
});

export function PluginInstallerPrerequisite({ active }: { active: boolean }) {
  const needed = useSettingsStore(state => active && state.activePageId === 'tools.modules');
  return needed ? <ReadyPluginInstaller /> : null;
}

const SCENE_ENTRY_DURATION_MS = 120;

/**
 * Scenes a user opens first get their code ready while the app is idle, so
 * opening one renders at once instead of fetching and parsing its chunk on the
 * click. One at a time, at idle priority, after startup has settled.
 */
const WARM_SCENES: ReadonlyArray<() => Promise<unknown>> = [
  () => preloadSettingsPage(DEFAULT_SETTINGS_PAGE_ID),
  () => PersonalOverviewScene.preload(),
  () => SuperAgentScene.preload(),
  () => AssistantScene.preload(),
  () => AgentsScene.preload(),
  () => MiniAppGalleryScene.preload(),
  () => SkillsScene.preload(),
  () => ProjectResourcesScene.preload(),
  () => TerminalScene.preload(),
  () => GitScene.preload(),
];
const SCENE_WARMUP_DELAY_MS = 2_500;

function useSceneWarmup(): void {
  useEffect(() => {
    if (import.meta.env.MODE === 'test') return undefined;
    let cancelled = false;
    const handles: Array<{ cancel: () => void }> = [];
    const timer = window.setTimeout(() => {
      let chain: Promise<unknown> = Promise.resolve();
      for (const warm of WARM_SCENES) {
        chain = chain.then(() => {
          if (cancelled) return undefined;
          const handle = backgroundTaskScheduler.schedule(() => warm(), { priority: 'low', idle: true });
          handles.push(handle);
          return handle.promise.catch(() => undefined);
        });
      }
    }, SCENE_WARMUP_DELAY_MS);
    return () => {
      cancelled = true;
      window.clearTimeout(timer);
      handles.forEach(handle => handle.cancel());
    };
  }, []);
}
const EMPTY_SCENE_ID = '__empty-scene__' as const;
type RenderedSceneId = SceneTabId | typeof EMPTY_SCENE_ID;

interface SceneTransition {
  outgoingTabId: RenderedSceneId | null;
  incomingTabId: RenderedSceneId | null;
  phase: 'holding' | 'preparing' | 'running';
}

interface SceneReadyBoundaryProps {
  sceneId: SceneTabId;
  onReady: (sceneId: SceneTabId) => () => void;
  children: React.ReactNode;
}

/**
 * This effect commits only after a lazy scene has resolved through Suspense.
 * It lets the viewport hold the outgoing pixels until the incoming tree is
 * actually paintable instead of exposing a fallback between the two scenes.
 */
const SceneReadyBoundary: React.FC<SceneReadyBoundaryProps> = ({
  sceneId,
  onReady,
  children,
}) => {
  useLayoutEffect(() => {
    return onReady(sceneId);
  }, [onReady, sceneId]);

  return <>{children}</>;
};

interface SceneViewportProps {
  workspacePath?: string;
  isEntering?: boolean;
  paned?: boolean;
  settingsPresentedAsModal?: boolean;
  settingsModalBackdropTabId?: SceneTabId | null;
}

interface SceneContentProps {
  sceneId: SceneTabId;
  workspacePath?: string;
  isEntering?: boolean;
  isActive: boolean;
  sessionSurfaceId?: string;
  sessionId?: string;
  sessionViewId?: string;
}

// Keep retained scenes subscribed to their own data/context, without rendering
// every open scene again for each navigation and transition phase in the deck.
const SceneContent = React.memo(function SceneContent({
  sceneId, workspacePath, isEntering, isActive, sessionSurfaceId, sessionId, sessionViewId,
}: SceneContentProps) {
  const sessionRef = useMemo<ConversationSessionRef | undefined>(
    () => (sessionSurfaceId && sessionId ? { surfaceId: sessionSurfaceId, sessionId } : undefined),
    [sessionSurfaceId, sessionId],
  );
  return renderScene(sceneId, workspacePath, isEntering, isActive, sessionRef, sessionViewId);
});

interface SceneHostSurfaceProps {
  paned: boolean;
  location: 'primary' | 'secondary';
  isEmpty: boolean;
  isActive: boolean;
  isVisible: boolean;
  isIncoming: boolean;
  isOutgoing: boolean;
  motionPhase?: string;
  tabId: RenderedSceneId;
  snapActive: boolean;
  snapCell: number | null;
  snapMemberId: SnapMemberId | null;
  snapRect: SnapRect | null;
  snapFocused: boolean;
  snapDragging: boolean;
  snapResizing: boolean;
  snapStageOffset: { x: number; y: number };
  onFocusScene?: () => void;
  children: React.ReactNode;
}

const SceneHostSurface: React.FC<SceneHostSurfaceProps> = ({
  paned,
  location,
  isEmpty,
  isActive,
  isVisible,
  isIncoming,
  isOutgoing,
  motionPhase,
  tabId,
  snapActive,
  snapCell,
  snapMemberId,
  snapRect,
  snapFocused,
  snapDragging,
  snapResizing,
  snapStageOffset,
  onFocusScene,
  children,
}) => {
  const bodyRef = useRef<HTMLDivElement>(null);
  const surfaceElRef = useRef<HTMLElement | null>(null);
  const inSnapCell = snapActive && snapCell !== null && snapMemberId !== null && snapRect !== null;
  useLayoutEffect(() => {
    surfaceElRef.current = bodyRef.current?.parentElement ?? null;
  });
  useSnapFlip(surfaceElRef, inSnapCell ? snapRect : null, inSnapCell, snapResizing);

  const Host: React.ElementType = paned ? SplitViewSurface : 'div';
  const snapStyle: React.CSSProperties | undefined = inSnapCell
    ? {
        left: snapStageOffset.x + snapRect.x,
        top: snapStageOffset.y + snapRect.y,
        width: snapRect.width,
        height: snapRect.height,
      }
    : undefined;

  return (
    <Host
      {...(paned ? { pane: location, active: isVisible } : {})}
      style={snapStyle}
      onPointerDownCapture={paned ? onFocusScene : undefined}
      onFocusCapture={paned ? onFocusScene : undefined}
      className={[
        'openbitfun-scene-viewport__scene',
        isEmpty && 'openbitfun-scene-viewport__scene--empty',
        isActive && 'openbitfun-scene-viewport__scene--active',
        isVisible && 'openbitfun-scene-viewport__scene--visible',
        isIncoming && 'openbitfun-scene-viewport__scene--incoming',
        isOutgoing && 'openbitfun-scene-viewport__scene--outgoing',
        inSnapCell && snapFocused && 'is-snap-focused',
        inSnapCell && snapDragging && 'is-snap-dragging',
      ].filter(Boolean).join(' ')}
      aria-hidden={!isActive || !isVisible}
      {...(!isActive || !isVisible ? { inert: '' } : {})}
      data-testid="scene-viewport-scene"
      data-scene-id={tabId}
      data-pane-motion-phase={motionPhase}
      data-shortcut-scope={String(tabId).startsWith('content:') ? 'workbench-content' : undefined}
      data-scene-active={isActive ? 'true' : 'false'}
      data-snap-surface={snapActive ? 'true' : undefined}
      data-snap-cell={inSnapCell ? snapCell : undefined}
      data-snap-hidden={snapActive && !inSnapCell ? 'true' : undefined}
      data-snap-tone={inSnapCell ? getSnapMemberTone(snapMemberId) : undefined}
      data-openbitfun-scene="workbench"
      data-openbitfun-part="scene"
      data-openbitfun-scene-id={isEmpty ? 'welcome' : tabId.startsWith('session:') ? 'session' : tabId.startsWith('project-resources:') ? 'project-resources' : tabId.startsWith('content:') ? 'content' : tabId.startsWith('spark:') ? 'spark' : tabId}
      data-openbitfun-state={[
        isActive && 'active',
        isEmpty && 'empty',
      ].filter(Boolean).join(' ') || undefined}
    >
      {inSnapCell && <SnapPaneChrome key="__snap_chrome" cell={snapCell} memberId={snapMemberId} />}
      <div ref={bodyRef} key="__scene_body" className="openbitfun-scene-viewport__body openbitfun-snap-pane-body">
        {children}
      </div>
    </Host>
  );
};

const SceneViewport: React.FC<SceneViewportProps> = ({
  workspacePath,
  isEntering = false,
  paned = false,
  settingsPresentedAsModal = false,
  settingsModalBackdropTabId = null,
}) => {
  const {
    openTabs,
    activeTabId,
    navigationMotion,
    navigationSequence,
    paneSelections: rawPaneSelections,
  } = useSceneManager();
  const paneSelections = useMemo(() => {
    if (!settingsPresentedAsModal) return rawPaneSelections;
    const backdropSelection = settingsModalBackdropTabId
      ? sceneSelection(settingsModalBackdropTabId)
      : ({ kind: 'empty' } as const);
    return {
      primary: selectedScene(rawPaneSelections.primary) === 'settings' ? backdropSelection : rawPaneSelections.primary,
      secondary: selectedScene(rawPaneSelections.secondary) === 'settings' ? backdropSelection : rawPaneSelections.secondary,
    };
  }, [rawPaneSelections, settingsModalBackdropTabId, settingsPresentedAsModal]);
  const effectiveActiveTabId = settingsPresentedAsModal && activeTabId === 'settings'
    ? settingsModalBackdropTabId
    : activeTabId;
  const { t } = useI18n('common');
  const resources = useContentResourceStore(state => state.resources);
  const { mode, hasSession } = useWorkbenchPaneLayout();
  const snap = useSnapDeck();
  const snapActive = Boolean(paned && snap?.active);
  const splitMode = paned ? workbenchSplitMode(mode, standaloneSettingsPane(paneSelections, hasSession)) : 'split';
  const primaryTabId = paned ? selectedScene(paneSelections.primary) : effectiveActiveTabId;
  const secondaryTabId = paned ? selectedScene(paneSelections.secondary) : null;
  const activeRenderedSceneId: RenderedSceneId | null = primaryTabId ? getSceneViewId(primaryTabId)
    : paned && paneSelections.primary.kind === 'canvas' ? null : EMPTY_SCENE_ID;
  const secondarySceneId = secondaryTabId ? getSceneViewId(secondaryTabId) : null;
  const primaryTransition = useSceneTransition(activeRenderedSceneId, navigationMotion, navigationSequence);
  const secondaryTransition = useSceneTransition(secondarySceneId, navigationMotion, navigationSequence);
  const pendingTransition = primaryTransition.pendingTransition;
  useDialogCompletionNotify();
  useSceneWarmup();
  useSessionIntentPreload();
  const primarySnapSessionRef = useRef<SceneTabId | null>(null);
  const snapSessionMembers: SceneTabId[] = snapActive && snap
    ? Object.entries(snap.members)
        .sort((a, b) => Number(a[0]) - Number(b[0]))
        .map(([, memberId]) => memberId)
        .filter((memberId): memberId is SceneTabId => memberId !== 'canvas' && isSessionSceneId(memberId))
    : [];
  if (!snapActive || snapSessionMembers.length === 0) {
    primarySnapSessionRef.current = null;
  } else if (!primarySnapSessionRef.current || !snapSessionMembers.includes(primarySnapSessionRef.current)) {
    primarySnapSessionRef.current = (primaryTabId && snapSessionMembers.includes(primaryTabId))
      ? primaryTabId
      : snapSessionMembers[0];
  }
  const primarySnapSessionId = snapActive ? primarySnapSessionRef.current : null;

  const candidateTabIds: RenderedSceneId[] = [
    ...new Set(
      openTabs
        .filter(tab => !(settingsPresentedAsModal && tab.id === 'settings'))
        .map(tab => getSceneViewId(tab.id)),
    ),
  ];
  const pinnedTabIds = new Set<RenderedSceneId>();
  if (activeRenderedSceneId) pinnedTabIds.add(activeRenderedSceneId);
  if (secondarySceneId) pinnedTabIds.add(secondarySceneId);
  if (snapActive && snap) {
    for (const memberId of Object.values(snap.members)) {
      if (memberId === 'canvas') continue;
      if (isSessionSceneId(memberId)) {
        const hostId: SceneTabId = memberId === primarySnapSessionId ? 'session' : memberId;
        if (!candidateTabIds.includes(hostId)) candidateTabIds.push(hostId);
        pinnedTabIds.add(hostId);
      } else {
        const viewId = getSceneViewId(memberId);
        if (!candidateTabIds.includes(viewId)) candidateTabIds.push(viewId);
        pinnedTabIds.add(viewId);
      }
    }
  }
  for (const resource of Object.values(resources)) {
    const id: SceneTabId = `content:${resource.id}`;
    if (resource.target.kind === 'file') {
      if (!candidateTabIds.includes(id)) candidateTabIds.push(id);
      if (resource.isDirty) pinnedTabIds.add(id);
    }
  }
  if (!snapActive && activeRenderedSceneId === EMPTY_SCENE_ID) {
    candidateTabIds.push(EMPTY_SCENE_ID);
    pinnedTabIds.add(EMPTY_SCENE_ID);
  }
  for (const transition of [primaryTransition, secondaryTransition]) {
    if (
      transition.outgoingTabId
      && !(settingsPresentedAsModal && transition.outgoingTabId === 'settings')
    ) {
      if (!candidateTabIds.includes(transition.outgoingTabId)) {
        candidateTabIds.push(transition.outgoingTabId);
      }
      pinnedTabIds.add(transition.outgoingTabId);
    }
  }
  // Retain a visited chat (including its draft/scroll position), but do not
  // instantiate a restored background tab just to display the welcome screen.
  const sessionOpen = candidateTabIds.includes('session');
  const presentingSession = pinnedTabIds.has('session');
  const visitedSession = useRef(false);
  useLayoutEffect(() => {
    if (!sessionOpen) visitedSession.current = false;
    else if (presentingSession) visitedSession.current = true;
  }, [sessionOpen, presentingSession]);
  if (sessionOpen && visitedSession.current) pinnedTabIds.add('session');

  // Bounded LRU eviction for inactive non-dirty scenes (cap at 6 inactive retained scenes).
  const MAX_RETAINED_INACTIVE_SCENES = 6;
  const lastUsedByViewId = new Map<RenderedSceneId, number>();
  for (const tab of openTabs) {
    const viewId = getSceneViewId(tab.id);
    const prev = lastUsedByViewId.get(viewId) ?? -1;
    if ((tab.lastUsed ?? 0) > prev) {
      lastUsedByViewId.set(viewId, tab.lastUsed ?? 0);
    }
  }
  const retainedInactiveIds = new Set(
    candidateTabIds
      .filter(id => id !== 'session' && !pinnedTabIds.has(id))
      .sort((a, b) => (lastUsedByViewId.get(b) ?? 0) - (lastUsedByViewId.get(a) ?? 0))
      .slice(0, MAX_RETAINED_INACTIVE_SCENES),
  );
  const renderedTabIds: RenderedSceneId[] = candidateTabIds.filter(
    id => pinnedTabIds.has(id) || retainedInactiveIds.has(id),
  );

  return (
    <div
      className={`openbitfun-scene-viewport${paned ? ' openbitfun-scene-viewport--paned' : ''}`}
      data-testid="scene-viewport"
      data-openbitfun-scene="workbench"
      data-openbitfun-part="viewport"
      data-openbitfun-state={activeRenderedSceneId === EMPTY_SCENE_ID ? 'empty' : undefined}
    >
      <div
        className="openbitfun-scene-viewport__clip"
        data-testid="scene-viewport-clip"
        data-scene-motion-phase={pendingTransition?.phase}
        data-openbitfun-scene="workbench"
        data-openbitfun-part="viewportClip"
      >
        {renderedTabIds.map(tabId => {
          const isEmpty = tabId === EMPTY_SCENE_ID;
          const snapHit = snapActive && snap && !isEmpty
            ? findSnapCellForView(snap.members, tabId, primarySnapSessionId)
            : null;
          const snapRect = snapHit && snap ? (snap.cells[snapHit.cell] ?? null) : null;
          const snapSessionTarget = snapActive && snapHit && snapHit.memberId !== 'canvas' && isSessionSceneId(snapHit.memberId)
            ? (openTabs.find(item => item.id === snapHit.memberId)?.session ?? parseSessionSceneTabId(snapHit.memberId))
            : null;
          const isSecondary = tabId === secondarySceneId || (tabId !== activeRenderedSceneId && (
            tabId === secondaryTransition.outgoingTabId || openTabs.some(tab => getSceneViewId(tab.id) === tabId && tabPane(tab) === 'secondary')));
          const location = paned && isSecondary ? 'secondary' : 'primary';
          const selectedId = location === 'secondary' ? secondarySceneId : activeRenderedSceneId;
          const transition = location === 'secondary' ? secondaryTransition : primaryTransition;
          const paneVisible = splitMode === 'split' || splitMode === location;
          const isActive = snapActive ? Boolean(snapHit) : tabId === selectedId && paneVisible;
          const isOutgoing = !snapActive && !isActive && tabId === transition.outgoingTabId;
          const isIncoming = !snapActive && isActive && transition.pendingTransition?.incomingTabId === tabId;
          const phase = transition.pendingTransition?.phase;
          // Holding shows only the outgoing scene; once the incoming one is
          // ready both are shown and the outgoing one fades out above it.
          const isVisible = snapActive
            ? Boolean(snapHit)
            : paneVisible && (phase === 'holding' && transition.outgoingTabId
              ? isOutgoing : isActive || (!paned && isOutgoing && (phase === 'preparing' || phase === 'running')));
          const focusScene = () => {
            if (snapActive && snap && snapHit) {
              snap.focusCell(snapHit.cell);
              return;
            }
            if (isActive) useSceneStore.getState().focusPane(location);
          };
          return (
            <SceneHostSurface
              key={tabId}
              paned={paned}
              location={snapActive ? 'primary' : location}
              isEmpty={isEmpty}
              isActive={isActive}
              isVisible={isVisible}
              isIncoming={isIncoming}
              isOutgoing={isOutgoing}
              motionPhase={transition.pendingTransition?.phase}
              tabId={tabId}
              snapActive={snapActive}
              snapCell={snapHit?.cell ?? null}
              snapMemberId={snapHit?.memberId ?? null}
              snapRect={snapRect}
              snapFocused={Boolean(snapHit && snap && snap.focusedCell === snapHit.cell)}
              snapDragging={Boolean(snapHit && snap && snap.draggingMemberId === snapHit.memberId)}
              snapResizing={Boolean(snap?.resizing)}
              snapStageOffset={snap?.stageOffset ?? { x: 0, y: 0 }}
              onFocusScene={focusScene}
            >
              {isEmpty ? (
                <div
                  className="openbitfun-scene-viewport__empty"
                  data-testid="scene-viewport-empty"
                  data-openbitfun-scene="workbench"
                  data-openbitfun-part="empty"
                  data-openbitfun-state="empty"
                >
                  <WelcomeScene isActive={isActive && isVisible} />
                </div>
              ) : (
                <Suspense
                  fallback={
                    isActive ? (
                      <div
                        className="openbitfun-scene-viewport__lazy-fallback"
                        role="status"
                        aria-busy="true"
                        aria-label={t('loading.scenes')}
                        data-openbitfun-scene="workbench"
                        data-openbitfun-part="loading"
                      >
                        <Spinner size="md" />
                      </div>
                    ) : null
                  }
                >
                  <SceneReadyBoundary sceneId={tabId} onReady={transition.markSceneReady}>
                    <SceneContent
                      sceneId={tabId}
                      workspacePath={workspacePath}
                      isEntering={isEntering}
                      isActive={isActive}
                      sessionSurfaceId={snapSessionTarget?.surfaceId}
                      sessionId={snapSessionTarget?.sessionId}
                      sessionViewId={snapSessionTarget && snapHit ? `snap:${snapHit.memberId}` : undefined}
                    />
                  </SceneReadyBoundary>
                </Suspense>
              )}
            </SceneHostSurface>
          );
        })}
      </div>
    </div>
  );
};

function useSceneTransition(activeRenderedSceneId: RenderedSceneId | null,
  navigationMotion: string, navigationSequence: number) {
  const [transition, setTransition] = useState<SceneTransition | null>(null);
  const [readyVersion, setReadyVersion] = useState(0);
  const readySceneIdsRef = useRef<Set<RenderedSceneId>>(new Set([EMPTY_SCENE_ID]));
  const previousActiveTabIdRef = useRef<RenderedSceneId | null>(activeRenderedSceneId);
  // Remember the last scene that actually reached ready/presented state so rapid
  // cold switches (A -> cold B -> cold C) keep A visible instead of promoting
  // suspended B as the outgoing surface and flashing a blank frame.
  const lastPresentedTabIdRef = useRef<RenderedSceneId | null>(activeRenderedSceneId);

  const isSceneReady = (sceneId: RenderedSceneId | null): boolean =>
    !sceneId || readySceneIdsRef.current.has(sceneId);

  const markSceneReady = useCallback((sceneId: SceneTabId) => {
    if (!readySceneIdsRef.current.has(sceneId)) {
      readySceneIdsRef.current.add(sceneId);
      setReadyVersion(version => version + 1);
    }
    // Readiness belongs to the mounted tree, not a tab id that may be reopened.
    return () => { readySceneIdsRef.current.delete(sceneId); };
  }, []);

  // Derive the outgoing id during render as well as from state. Pointer
  // navigation keeps the last presented scene as the only visible surface until
  // the target has resolved through Suspense, then swaps atomically.
  const activeSceneChanged = previousActiveTabIdRef.current !== activeRenderedSceneId;
  const resolvedOutgoingTabId = isSceneReady(previousActiveTabIdRef.current)
    ? previousActiveTabIdRef.current
    : lastPresentedTabIdRef.current;
  const pendingTransition: SceneTransition | null = activeSceneChanged
    && navigationMotion === 'pointer'
    && resolvedOutgoingTabId !== activeRenderedSceneId
    ? {
        outgoingTabId: resolvedOutgoingTabId,
        incomingTabId: activeRenderedSceneId,
        phase: isSceneReady(activeRenderedSceneId)
          ? 'preparing'
          : 'holding',
      }
    : activeSceneChanged
      ? null
      : transition;
  const outgoingTabId = pendingTransition?.outgoingTabId ?? null;
  useLayoutEffect(() => {
    const previousActiveTabId = previousActiveTabIdRef.current;
    previousActiveTabIdRef.current = activeRenderedSceneId;

    if (isSceneReady(previousActiveTabId)) {
      lastPresentedTabIdRef.current = previousActiveTabId;
    }

    if (previousActiveTabId === activeRenderedSceneId) {
      if (isSceneReady(activeRenderedSceneId)) {
        lastPresentedTabIdRef.current = activeRenderedSceneId;
      }
      return;
    }

    const nextOutgoingTabId = isSceneReady(previousActiveTabId)
      ? previousActiveTabId
      : lastPresentedTabIdRef.current;

    if (isSceneReady(activeRenderedSceneId)) {
      lastPresentedTabIdRef.current = activeRenderedSceneId;
    }

    if (navigationMotion !== 'pointer' || nextOutgoingTabId === activeRenderedSceneId) {
      setTransition(null);
      return;
    }

    setTransition({
      outgoingTabId: nextOutgoingTabId,
      incomingTabId: activeRenderedSceneId,
      phase: isSceneReady(activeRenderedSceneId) ? 'preparing' : 'holding',
    });
  }, [activeRenderedSceneId, navigationMotion, navigationSequence]);

  useLayoutEffect(() => {
    if (
      transition?.phase !== 'holding'
      || transition.incomingTabId !== null && !readySceneIdsRef.current.has(transition.incomingTabId)
    ) {
      return;
    }

    if (transition.incomingTabId === activeRenderedSceneId) {
      lastPresentedTabIdRef.current = transition.incomingTabId;
    }

    setTransition(current => (
      current?.incomingTabId === transition.incomingTabId
        ? { ...current, phase: 'preparing' }
        : current
    ));
  }, [activeRenderedSceneId, readyVersion, transition]);

  useEffect(() => {
    if (transition?.phase !== 'preparing') return;

    const preparedTransition = transition;
    let runningFrame: number | null = null;
    const preparationFrame = window.requestAnimationFrame(() => {
      runningFrame = window.requestAnimationFrame(() => {
        setTransition(current => (
          current === preparedTransition
            ? { ...current, phase: 'running' }
            : current
        ));
      });
    });

    return () => {
      window.cancelAnimationFrame(preparationFrame);
      if (runningFrame !== null) {
        window.cancelAnimationFrame(runningFrame);
      }
    };
  }, [transition]);

  useEffect(() => {
    if (transition?.phase !== 'running') return;

    const completedTransition = transition;
    const entryTimer = window.setTimeout(() => {
      setTransition(current => (
        current === completedTransition ? null : current
      ));
    }, SCENE_ENTRY_DURATION_MS);

    return () => window.clearTimeout(entryTimer);
  }, [transition]);

  return { pendingTransition, outgoingTabId, markSceneReady };
}

function renderScene(
  id: SceneTabId,
  workspacePath?: string,
  isEntering?: boolean,
  isActive: boolean = false,
  sessionRef?: ConversationSessionRef,
  sessionViewId?: string,
) {
  switch (id) {
    case 'session':
      return (
        <SessionScene
          workspacePath={workspacePath}
          isEntering={isEntering}
          isActive={isActive}
          sessionRef={sessionRef}
          viewId={sessionViewId}
        />
      );
    case 'terminal':
      return <TerminalScene isActive={isActive} />;
    case 'git':
      return <GitScene workspacePath={workspacePath} isActive={isActive} />;
    case 'settings':
      return (
        <>
          <PluginInstallerPrerequisite active={isActive} />
          <SettingsScene isActive={isActive} />
        </>
      );
    case 'personal-overview':
      return <PersonalOverviewScene isActive={isActive} />;
    case 'agents':
      return <AgentsScene />;
    case 'assistant':
      return <AssistantScene />;
    case 'super-agent':
      return <SuperAgentScene isActive={isActive} />;
    case 'skills':
      return <SkillsScene />;
    case 'sparks':
      return <MiniAppGalleryScene />;
    case 'todos':
      return <TodosScene isActive={isActive} />;
    case 'shell':
      return <TerminalScene isActive={isActive} />;
    default:
      if (id.startsWith('session:')) {
        return (
          <SessionScene
            workspacePath={workspacePath}
            isEntering={isEntering}
            isActive={isActive}
            sessionRef={sessionRef}
            viewId={sessionViewId}
          />
        );
      }
      if (id.startsWith('plugin:')) {
        return <PluginWorkbenchScene moduleId={id.slice('plugin:'.length)} />;
      }
      if (id.startsWith('project-resources:')) {
        return <ProjectResourcesScene sceneId={id} isActive={isActive} />;
      }
      if (id.startsWith('content:')) {
        return <ContentResourceView resourceId={id.slice('content:'.length)} isActive={isActive} />;
      }
      if (typeof id === 'string' && id.startsWith('spark:')) {
        return <MiniAppScene appId={id.slice('spark:'.length)} />;
      }
      return null;
  }
}

export default SceneViewport;
