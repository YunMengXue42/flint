import { lazyWithRecovery } from '@/shared/utils/lazyWithRecovery';
import { importWithRetry } from '@/shared/utils/moduleLoader';
import { lazy, Suspense, useEffect, useCallback, useLayoutEffect, useState, useRef } from 'react';
import { ChatProvider } from '../infrastructure/contexts/ChatProvider';
import { ViewModeProvider } from '../infrastructure/contexts/ViewModeProvider';
import { SSHRemoteProvider } from '../features/ssh-remote';
import { ContextMenuRenderer } from '../shared/context-menu-system/components/ContextMenuRenderer';
import { NotificationContainer, notificationService } from '../shared/notification-system';
import { NotificationCenter } from '../shared/notification-system/components/NotificationCenter';
import { ConfirmDialogRenderer } from '@/infrastructure/confirm-dialog';
import { createLogger } from '@/shared/utils/logger';
import { startupTrace } from '@/shared/utils/startupTrace';
import { isDesktopRuntime, isElectronRuntime } from '@/infrastructure/runtime';
import { api } from '@/infrastructure/api/service-api/ApiClient';
import { useWorkspaceContext } from '../infrastructure/contexts/WorkspaceContext';
import { useGlobalSceneShortcuts } from './hooks/useGlobalSceneShortcuts';
import { useDebugInspector } from '@/infrastructure/debug/useDebugInspector';
import { useDraftPersistenceBridge } from '@/core/drafts/useDraftPersistenceBridge';
import { useI18n } from '@/infrastructure/i18n';
import { scheduleDeferredStartupSystems } from './startup/deferredStartupSystems';
import { shouldScheduleDeferredStartupSystems } from './startup/deferredStartupGate';
import {
  getStartupOverlayElapsedMs,
  handoffStartupOverlay,
  hideStartupOverlay,
  isStartupOverlayPresent,
} from './startup/startupOverlay';
import {
  clearStartupModuleReloadAttempt,
  retryStartupAfterModuleLoadFailure,
} from './startup/startupModuleRecovery';
import { ToolbarModeProvider } from '../flow_chat/components/toolbar-mode/ToolbarModeProvider';
import AskUserAnnouncer from './components/NavPanel/AskUserAnnouncer';
import { handleBrowserShortcut } from './browserShortcutPolicy';
import {
  globalActionRegistry,
  globalPresentationRegistry,
  globalUndoManager,
} from '@/infrastructure/interaction';
import { fontPreferenceService } from '@/infrastructure/font-preference/core/FontPreferenceService';
import { activateCreationRuntime } from '@/infrastructure/creation/creationRuntime';
import { attachCreationRuntime, recordCreationActivationError } from '@/infrastructure/creation/creationBridge';
import { createCreationUiApi } from './creation/creationUiApi';
import { usePeerDeviceModeOptional } from '@/infrastructure/peer-device/peerDeviceContextState';
import { useOrchestrationStore } from '@/core/orchestration/useOrchestrationStore';
import { useSceneStore } from './stores/sceneStore';
import { selectedSessionTab } from './workbench/scenePaneModel';
import { isSessionSceneId } from './components/SceneBar/types';
import { useGlobalSearchStore } from './global-search/globalSearchStore';
import { GlobalSearchShortcutTrigger } from './global-search/GlobalSearchShortcutTrigger';

const log = createLogger('App');

function isBackgroundTaskCancelledError(error: unknown): boolean {
  return error instanceof Error && error.name === 'BackgroundTaskCancelledError';
}

interface AppLayoutStartupGateProps {
  onReady: () => void;
}

const LazyAppLayout = lazy(async () => {
  startupTrace.markPhase('app_layout_import_start');
  try {
    // Overlap a restored session's code with layout import and history I/O.
    // A pinned but unselected tab must not warm chat on the welcome screen.
    const scenes = useSceneStore.getState();
    if (isSessionSceneId(scenes.activeTabId) || isSessionSceneId(scenes.pendingTabId) || selectedSessionTab(scenes)) {
      void import('./scenes/session/SessionScene').catch(() => {}); // The scene boundary owns retry/UI.
    }
    const module = await importWithRetry(() => import('./layout/AppLayout'));
    clearStartupModuleReloadAttempt();
    startupTrace.markPhase('app_layout_import_end');
    return {
      default: function AppLayoutStartupGate({ onReady }: AppLayoutStartupGateProps) {
        useLayoutEffect(() => {
          startupTrace.markPhase('app_layout_ready');
          onReady();
        }, [onReady]);

        return <module.default />;
      },
    };
  } catch (error) {
    startupTrace.markPhase('app_layout_import_failed');
    if (retryStartupAfterModuleLoadFailure(error)) {
      startupTrace.markPhase('app_layout_import_reload_requested');
      return await new Promise<never>(() => undefined);
    }
    // The static overlay otherwise hides AppErrorBoundary and makes a real
    // startup failure look like an endless loading state.
    void hideStartupOverlay();
    throw error;
  }
});

const LazyGlobalSearchRoot = lazyWithRecovery(() => import('./global-search/GlobalSearchRoot'));

/**
 * OpenBitFun main application component.
 *
 * Unified architecture:
 * - Use a single AppLayout component
 * - AppLayout switches content based on workspace presence
 * - Without a workspace: show startup content (branding + actions)
 * - With a workspace: show workspace panels
 * - Header is always present; elements toggle by state
 */
// Keep hidden tray setup out of the first post-handoff interaction window.
// Close-to-tray initializes it on demand if the user closes earlier.
const DEFERRED_TRAY_INIT_DELAY_MS = 1500;

function App() {
  const { t } = useI18n('settings/application');

  // Workspace loading state — drives splash exit timing
  const { loading: workspaceLoading } = useWorkspaceContext();
  const peerSurfaceActive = usePeerDeviceModeOptional()?.peerMode.active ?? false;

  const [startupOverlayVisible, setStartupOverlayVisible] = useState(isStartupOverlayPresent);
  const mainWindowShownRef = useRef(false);
  const userCloseRequestedRef = useRef(false);
  const interactiveShellReadyRef = useRef(false);
  const interactiveShellReadyFrameRef = useRef<number | null>(null);
  const reportedFrontendTransactionRef = useRef<string | null>(null);
  const openBitFunControlStartupRef = useRef(false);
  const [openBitFunControlReady, setOpenBitFunControlReady] = useState(false);
  const workspaceLoadingRef = useRef(workspaceLoading);
  const appLayoutReadyRef = useRef(false);
  const [interactiveShellReady, setInteractiveShellReady] = useState(false);
  const [appLayoutReady, setAppLayoutReady] = useState(false);
  const globalSearchOpen = useGlobalSearchStore((state) => state.open);
  const [globalSearchMounted, setGlobalSearchMounted] = useState(globalSearchOpen);
  useEffect(() => {
    if (globalSearchOpen) {
      setGlobalSearchMounted(true);
    }
  }, [globalSearchOpen]);

  workspaceLoadingRef.current = workspaceLoading;

  const releaseInteractiveShellReadyIfReady = useCallback((reason: string, afterPaint = true) => {
    const latestWorkspaceLoading = workspaceLoadingRef.current;
    const latestAppLayoutReady = appLayoutReadyRef.current;
    startupTrace.markPhase('interactive_shell_ready_gate_check', {
      workspaceLoading: latestWorkspaceLoading,
      appLayoutReady: latestAppLayoutReady,
      alreadyReady: interactiveShellReadyRef.current,
      reason,
      afterPaint,
    });
    if (latestWorkspaceLoading || !latestAppLayoutReady || interactiveShellReadyRef.current) {
      return;
    }
    if (interactiveShellReadyFrameRef.current !== null) {
      window.cancelAnimationFrame(interactiveShellReadyFrameRef.current);
      interactiveShellReadyFrameRef.current = null;
    }
    interactiveShellReadyRef.current = true;
    startupTrace.markPhase('interactive_shell_ready', { reason, afterPaint });
    window.dispatchEvent(new CustomEvent('openbitfun:interactive-shell-ready', {
      detail: { reason },
    }));
    setInteractiveShellReady(true);
  }, []);

  const markInteractiveShellReadyIfReady = useCallback((reason: string) => {
    const latestWorkspaceLoading = workspaceLoadingRef.current;
    const latestAppLayoutReady = appLayoutReadyRef.current;
    startupTrace.markPhase('interactive_shell_ready_gate_check', {
      workspaceLoading: latestWorkspaceLoading,
      appLayoutReady: latestAppLayoutReady,
      alreadyReady: interactiveShellReadyRef.current,
      alreadyScheduled: interactiveShellReadyFrameRef.current !== null,
      reason,
    });
    if (
      latestWorkspaceLoading ||
      !latestAppLayoutReady ||
      interactiveShellReadyRef.current ||
      interactiveShellReadyFrameRef.current !== null
    ) {
      return;
    }

    startupTrace.markPhase('interactive_shell_ready_after_paint_scheduled', { reason });
    interactiveShellReadyFrameRef.current = window.requestAnimationFrame(() => {
      interactiveShellReadyFrameRef.current = null;
      releaseInteractiveShellReadyIfReady(`${reason}-after-paint`);
    });
  }, [releaseInteractiveShellReadyIfReady]);

  const handleAppLayoutReady = useCallback(() => {
    startupTrace.markPhase('app_layout_ready_state_update_requested');
    appLayoutReadyRef.current = true;
    setAppLayoutReady(true);
    markInteractiveShellReadyIfReady('app-layout-ready');
  }, [markInteractiveShellReadyIfReady]);

  useEffect(() => {
    return () => {
      if (interactiveShellReadyFrameRef.current !== null) {
        window.cancelAnimationFrame(interactiveShellReadyFrameRef.current);
        interactiveShellReadyFrameRef.current = null;
      }
    };
  }, []);

  useEffect(() => {
    const disconnect = useOrchestrationStore.getState().connectEvents();
    void useOrchestrationStore.getState().loadBgJobs();
    return disconnect;
  }, []);

  // A Creative frontend candidate is not confirmable merely because its HTML
  // finished loading. Report readiness only after the real app layout and
  // workspace shell have rendered through the infrastructure adapter. The
  // immutable host confirmation window keeps its primary action disabled
  // until this handshake succeeds.
  useEffect(() => {
    if (!interactiveShellReady || !openBitFunControlReady || !isDesktopRuntime() || peerSurfaceActive) {
      return;
    }
    const transactionId = new URLSearchParams(window.location.search)
      .get('openbitfunFrontendTransaction');
    const controller = new AbortController();
    const creation = createCreationUiApi(controller.signal);
    recordCreationActivationError(null);
    let detachCreation: (() => void) | undefined;
    let cancelled = false;
    let retryTimer: number | undefined;
    const retryUntil = Date.now() + 12_000;
    const reportReady = async (): Promise<void> => {
      try {
        await api.invoke('frontend_update_candidate_ready', {
          request: { transactionId },
        });
        if (!cancelled) {
          reportedFrontendTransactionRef.current = transactionId;
        }
      } catch (error) {
        if (cancelled) {
          return;
        }
        if (Date.now() < retryUntil) {
          retryTimer = window.setTimeout(() => void reportReady(), 250);
          return;
        }
        log.error('Failed to report Creative frontend readiness', error);
      }
    };
    void activateCreationRuntime({
      api: creation.api, disposeApi: creation.dispose, signal: controller.signal,
    }).then(() => {
      if (cancelled) return;
      detachCreation = attachCreationRuntime(creation);
      if (!cancelled && transactionId && reportedFrontendTransactionRef.current !== transactionId) {
        return reportReady();
      }
    }).catch(async error => {
      if (cancelled) return;
      recordCreationActivationError(error);
      log.error('Failed to activate UI customization', error);
      if (transactionId) {
        try {
          await api.invoke('frontend_update_candidate_failed', {
            request: { transactionId, message: error instanceof Error ? error.message : String(error) },
          });
        } catch (reportError) {
          // An older host can reject this additive command; its independent
          // deadline still rolls back. Never send success on the failure path.
          log.warn('Failed to report UI customization failure', reportError);
        }
      }
    });
    return () => {
      cancelled = true;
      detachCreation?.();
      controller.abort();
      if (retryTimer !== undefined) {
        window.clearTimeout(retryTimer);
      }
    };
  }, [interactiveShellReady, openBitFunControlReady, peerSurfaceActive]);

  // A committed layout and a loaded workspace are sufficient: let the real
  // exit animation, not a minimum splash duration, own the handoff.
  useEffect(() => {
    const handoff = handoffStartupOverlay(workspaceLoading, appLayoutReady);
    if (!handoff) return;
    let cancelled = false;
    startupTrace.markPhase('startup_overlay_hide_start', {
      elapsedMs: getStartupOverlayElapsedMs(),
    });
    void handoff.then(() => {
      if (cancelled) return;
      setStartupOverlayVisible(false);
      startupTrace.markPhase('startup_overlay_hidden');
      // An occluded WebKit window can suspend frames even after layout commits.
      releaseInteractiveShellReadyIfReady('startup-overlay-hidden', false);
    });
    return () => { cancelled = true; };
  }, [workspaceLoading, appLayoutReady, releaseInteractiveShellReadyIfReady]);

  useEffect(() => {
    if (!isDesktopRuntime()) {
      return;
    }

    let unlisten: (() => void) | null = null;
    let disposed = false;

    void import('@/infrastructure/desktop-host')
      .then(({ listenDesktopEvent }) => listenDesktopEvent('openbitfun_main_window_close_requested', () => {
        userCloseRequestedRef.current = true;
        startupTrace.markPhase('main_window_user_close_requested', { reason: 'user-close-requested' });
      }))
      .then(removeListener => {
        if (disposed) {
          removeListener();
          return;
        }
        unlisten = removeListener;
      })
      .catch(error => {
        if (!disposed) {
          log.warn('Failed to listen for main window close request in startup visibility guard', error);
        }
      });

    return () => {
      disposed = true;
      unlisten?.();
    };
  }, []);

  const showMainWindow = useCallback(async (reason: string) => {
    if (mainWindowShownRef.current) {
      return;
    }
    mainWindowShownRef.current = true;

    if (isElectronRuntime()) {
      try {
        const { focusDesktopWindow, showDesktopWindow } = await import('@/infrastructure/desktop-host');
        await showDesktopWindow();
        await focusDesktopWindow();
        log.debug('Main window shown via Electron host bridge', { reason });
        startupTrace.markPhase('main_window_shown', { reason });
        window.dispatchEvent(new CustomEvent('openbitfun:main-window-shown', { detail: { reason } }));
      } catch (error) {
        log.error('Failed to show Electron main window', error);
        mainWindowShownRef.current = false;
      }
      return;
    }

    try {
      await api.invoke('show_main_window');
      log.debug('Main window shown', { reason });
      startupTrace.markPhase('main_window_shown', { reason });
      window.dispatchEvent(new CustomEvent('openbitfun:main-window-shown', { detail: { reason } }));
    } catch (error: any) {
      log.error('Failed to show main window', error);

      try {
        const { focusDesktopWindow, showDesktopWindow } = await import('@/infrastructure/desktop-host');
        await showDesktopWindow();
        await focusDesktopWindow();
        log.debug('Main window shown via fallback', { reason });
        startupTrace.markPhase('main_window_shown_fallback', { reason });
        window.dispatchEvent(new CustomEvent('openbitfun:main-window-shown', { detail: { reason } }));
      } catch (fallbackError) {
        log.error('Fallback window show failed', fallbackError);
        mainWindowShownRef.current = false;
      }
    }
  }, []);

  const verifyMainWindowVisible = useCallback(async (reason: string) => {
    if (userCloseRequestedRef.current) {
      log.debug('Skipping main window startup visibility retry after user close request', {
        reason,
        closeReason: 'user-close-requested',
      });
      return;
    }

    if (!isDesktopRuntime()) {
      void showMainWindow(reason);
      return;
    }

    try {
      const { isDesktopWindowVisible } = await import('@/infrastructure/desktop-host');
      if (await isDesktopWindowVisible()) {
        return;
      }

      log.warn('Main window is not visible after native startup show, retrying', { reason });
      mainWindowShownRef.current = false;
      await showMainWindow(reason);
    } catch (error) {
      log.warn('Failed to verify main window visibility after native startup show', { reason, error });
    }
  }, [showMainWindow]);

  // Desktop shows the startup splash from the native window creation path.
  // Mark it here so deferred work can wait until the first visible shell exists.
  useEffect(() => {
    startupTrace.markPhase('app_effect_mounted');
    if (isDesktopRuntime()) {
      mainWindowShownRef.current = true;
      startupTrace.markPhase('main_window_shown', { reason: 'startup-native' });
      window.dispatchEvent(new CustomEvent('openbitfun:main-window-shown', {
        detail: { reason: 'startup-native' },
      }));
      return;
    }
    void showMainWindow('startup-overlay');
  }, [showMainWindow]);

  useEffect(() => {
    if (appLayoutReady) {
      appLayoutReadyRef.current = true;
    }
    markInteractiveShellReadyIfReady('workspace-or-layout-state');
  }, [workspaceLoading, appLayoutReady, markInteractiveShellReadyIfReady]);

  // If the early reveal path fails, keep the old post-splash show as a retry.
  useEffect(() => {
    if (startupOverlayVisible) {
      return;
    }

    const timer = window.setTimeout(() => {
      void verifyMainWindowVisible('startup-complete');
    }, 50);

    return () => window.clearTimeout(timer);
  }, [startupOverlayVisible, verifyMainWindowVisible]);

  // Safety net: if startup gets stuck, reveal the window so the user can see errors.
  useEffect(() => {
    const timer = window.setTimeout(() => {
      void verifyMainWindowVisible('startup-watchdog');
    }, 10000);

    return () => window.clearTimeout(timer);
  }, [verifyMainWindowVisible]);

  useEffect(() => {
    if (!isDesktopRuntime()) return;
    const subscription = import('@/infrastructure/api/adapters/figureInspectionBridge')
      .then(bridge => bridge.listenForFigureChecks())
      .catch(error => { log.error('Failed to attach the figure renderer', error); });
    return () => { void subscription.then(off => off?.()); };
  }, []);

  // Register presentation routing as soon as the product surface is usable.
  // Native discovery, readback, and settings mutations are installed during
  // Desktop setup; only UI navigation/product actions require this handshake.
  useEffect(() => {
    if (
      !isDesktopRuntime()
      || !shouldScheduleDeferredStartupSystems({ interactiveShellReady, startupOverlayVisible })
      || openBitFunControlStartupRef.current
    ) {
      return;
    }
    openBitFunControlStartupRef.current = true;
    void import('./global-search/openBitFunControlBridge')
      .then(({ initializeOpenBitFunControlBridge }) => initializeOpenBitFunControlBridge())
      .then(() => {
        startupTrace.markPhase('openbitfun_control_surface_ready');
        setOpenBitFunControlReady(true);
      })
      .catch(error => {
        openBitFunControlStartupRef.current = false;
        log.error('Failed to initialize the OpenBitFun control surface', error);
      });
  }, [interactiveShellReady, startupOverlayVisible]);

  // Non-critical systems are delayed until the shell is interactive and the
  // startup overlay has fully handed off to the app surface.
  useEffect(() => {
    if (!shouldScheduleDeferredStartupSystems({ interactiveShellReady, startupOverlayVisible })) {
      return;
    }

    log.info('Application visible and interactive, scheduling deferred systems');
    const startupSystemsHandle = scheduleDeferredStartupSystems();
    startupSystemsHandle.promise.catch(error => {
      if (!isBackgroundTaskCancelledError(error)) {
        log.warn('Deferred startup systems task failed', error);
      }
    });

    return () => startupSystemsHandle.cancel();
  }, [interactiveShellReady, startupOverlayVisible]);

  useEffect(() => {
    if (!isDesktopRuntime() || !interactiveShellReady || startupOverlayVisible) {
      return;
    }

    let disposed = false;
    let trayInitHandle: { promise: Promise<void>; cancel: () => void } | null = null;

    const timer = window.setTimeout(() => {
      void import('@/shared/utils/backgroundTaskScheduler')
        .then(({ backgroundTaskScheduler }) => {
          if (disposed) {
            return;
          }

          trayInitHandle = backgroundTaskScheduler.schedule(async signal => {
            if (signal.aborted || disposed) {
              return;
            }
            startupTrace.markPhase('desktop_tray_deferred_init_start');
            const { systemAPI } = await import('@/infrastructure/api/service-api/SystemAPI');
            if (signal.aborted || disposed) {
              return;
            }
            await systemAPI.initializeTrayAfterStartup();
            startupTrace.markPhase('desktop_tray_deferred_init_end');
          }, {
            idle: true,
            inFlightKey: 'desktop-tray:startup-init',
            priority: 'low',
          });

          trayInitHandle.promise.catch(error => {
            if (!disposed && !isBackgroundTaskCancelledError(error)) {
              log.warn('Deferred tray initialization failed', error);
            }
          });
        })
        .catch(error => {
          if (!disposed) {
            log.warn('Failed to schedule deferred tray initialization', error);
          }
        });
    }, DEFERRED_TRAY_INIT_DELAY_MS);

    return () => {
      disposed = true;
      window.clearTimeout(timer);
      trayInitHandle?.cancel();
    };
  }, [interactiveShellReady, startupOverlayVisible]);

  useEffect(() => {
    if (!isDesktopRuntime()) return;
    let disposed = false;
    const subscription = import('@/infrastructure/api/service-api/DesktopExternalControlAPI')
      .then(({ listenForControllerSessionOpen }) => listenForControllerSessionOpen(async (sessionId, workspaceId) => {
        if (disposed) return;
        try {
          const { openAgentCompanionSession } = await import('./services/openAgentCompanionSession');
          if (!disposed && !await openAgentCompanionSession(sessionId, 'local', workspaceId)) {
            log.warn('External controller session could not be opened', { sessionId });
          }
        } catch (error) {
          log.warn('Failed to navigate to external controller session', { sessionId, error });
        }
      }))
      .catch(error => { log.warn('Failed to subscribe to external controller navigation', { error }); });
    return () => { disposed = true; void subscription.then(remove => remove?.()); };
  }, []);

  // Control typography and block browser-native find/print. Reload remains available while the
  // frontend runs in dev mode and is blocked in release builds. The desktop
  // host independently applies the matching Rust build-profile policy.
  useEffect(() => {
    const handleKeyDown = (e: KeyboardEvent) => {
      handleBrowserShortcut(e, import.meta.env.DEV, delta => {
        void fontPreferenceService.adjustUiSize(delta);
      });
    };
    window.addEventListener('keydown', handleKeyDown, { capture: true });

    // Attach unified priority ActionRegistry (Arc Round 7) for non-input global
    // undo/redo and top-most PresentationRegistry dismissal.
    const unregisterUndo = globalActionRegistry.registerAction({
      id: 'global.undo',
      label: 'Undo',
      shortcut: 'Mod+Z',
      priority: 30,
      allowInInput: false,
      when: (ctx) => !ctx.isEditableTarget && globalUndoManager.canUndo,
      handler: () => {
        void globalUndoManager.undo();
      },
    });
    const unregisterRedo = globalActionRegistry.registerAction({
      id: 'global.redo',
      label: 'Redo',
      shortcut: 'Mod+Shift+Z',
      priority: 30,
      allowInInput: false,
      when: (ctx) => !ctx.isEditableTarget && globalUndoManager.canRedo,
      handler: () => {
        void globalUndoManager.redo();
      },
    });
    const unregisterEscape = globalActionRegistry.registerAction({
      id: 'presentation.dismissTop',
      label: 'Dismiss Top Presentation',
      shortcut: 'Escape',
      priority: 50,
      when: (ctx) => Boolean(ctx.activePresentationKind),
      handler: () => {
        const top = globalPresentationRegistry.getTopPresentation();
        if (!top) return false;
        globalPresentationRegistry.requestClose(top.presentationId);
        return true;
      },
    });
    const detachActionRegistry = globalActionRegistry.attachGlobalListener(window, () => ({
      activePresentationKind: globalPresentationRegistry.getTopPresentation()?.kind ?? null,
    }));

    return () => {
      window.removeEventListener('keydown', handleKeyDown, { capture: true });
      detachActionRegistry();
      unregisterUndo();
      unregisterRedo();
      unregisterEscape();
    };
  }, []);

  // Top SceneBar: Mod+Alt+1..9 / Mod+Alt+PageUp/PageDown
  useGlobalSceneShortcuts();

  // Crash-safe silent composer draft persistence (Ctrl+K palette + drafts feature).
  useDraftPersistenceBridge();

  // Debug inspector shortcuts (desktop devtools only)
  useDebugInspector();

  useEffect(() => {
    if (!isDesktopRuntime() || !interactiveShellReady) {
      return;
    }

    let cancelled = false;
    void (async () => {
      try {
        const { configAPI, workspaceAPI } = await import('@/infrastructure/api');
        const runtimeInfo = await configAPI.getRuntimeLoggingInfo();
        if (cancelled || !runtimeInfo.previousUnexpectedExit?.notifyOnStartup) {
          return;
        }
        const recoveryKey = `openbitfun:unexpected-exit-notice:${runtimeInfo.previousUnexpectedExit.sessionLogDir || 'unknown'}`;
        if (sessionStorage.getItem(recoveryKey) === 'shown') {
          return;
        }
        sessionStorage.setItem(recoveryKey, 'shown');

        notificationService.warning(t('logging.startupRecovery.message'), {
          title: t('logging.startupRecovery.title'),
          duration: 0,
          actions: [
            {
              label: t('logging.actions.exportDiagnostics'),
              variant: 'primary',
              onClick: () => {
                void (async () => {
                  try {
                    const result = await configAPI.exportDiagnosticsBundle();
                    notificationService.success(t('logging.messages.diagnosticsExported'), { duration: 3000 });
                    await workspaceAPI.revealInExplorer(result.bundlePath);
                  } catch (error) {
                    log.error('Failed to export diagnostics bundle from startup notification', error);
                    notificationService.error(t('logging.messages.diagnosticsExportFailed'), { duration: 5000 });
                  }
                })();
              },
            },
            {
              label: t('logging.actions.openLoggingSettings'),
              onClick: () => {
                void import('@/shared/services/ide-control').then(({ quickActions }) => {
                  quickActions.openSettings({ pageId: 'data.diagnostics' });
                });
              },
            },
          ],
          metadata: {
            source: 'startup-crash-diagnostics',
            sessionLogDir: runtimeInfo.previousUnexpectedExit.sessionLogDir,
            crashReportPath: runtimeInfo.previousUnexpectedExit.crashReportPath,
          },
        });
      } catch (error) {
        log.warn('Failed to check previous unexpected exit status', error);
      }
    })();

    return () => {
      cancelled = true;
    };
  }, [interactiveShellReady, t]);

  // Unified layout via a single AppLayout
  return (
    <ChatProvider>
        <ViewModeProvider defaultMode="coder">
          <SSHRemoteProvider>
            <ToolbarModeProvider>
              {/* One shell-owned command/search surface for every scene and nav mode.
                  Deferred until first trigger so startup skips loading the capability catalog. */}
              {globalSearchMounted ? (
                <Suspense fallback={null}>
                  <LazyGlobalSearchRoot />
                </Suspense>
              ) : (
                <GlobalSearchShortcutTrigger />
              )}

              {/* Unified app layout with startup/workspace modes */}
              <Suspense fallback={null}>
                <LazyAppLayout onReady={handleAppLayoutReady} />
              </Suspense>

              {/* Context menu renderer */}
              <ContextMenuRenderer />

              {/* Notification system */}
              <NotificationContainer />
              <NotificationCenter />

              {/* Confirm dialog */}
              <ConfirmDialogRenderer />

              {/* AskUserQuestion waiting-state aria-live announcer.
                  Mounted here (inside ToolbarModeProvider, outside LazyAppLayout)
                  so it persists across both normal and Toolbar Mode. */}
              <AskUserAnnouncer />
            </ToolbarModeProvider>
          </SSHRemoteProvider>
        </ViewModeProvider>
    </ChatProvider>
  );
}

export default App;
