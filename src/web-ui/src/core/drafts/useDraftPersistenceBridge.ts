import { useEffect } from 'react';

import { getActiveSurfaceId, type DeviceSurfaceId } from '@/infrastructure/peer-device/deviceSurface';
import { flowChatStore } from '@/flow_chat/store/FlowChatStore';
import { sessionComposerStore } from '@/flow_chat/store/sessionComposerStore';
import type { SessionComposerDraft, SessionComposerState } from '@/flow_chat/store/sessionComposerStore';
import {
  findOrphanedLargePastePlaceholders,
  pickReferencedLargePastes,
} from '@/flow_chat/utils/largePasteMetadata';
import { notificationService } from '@/shared/notification-system';
import { i18nService } from '@/infrastructure/i18n';

import {
  attachDraftFlushListeners,
  draftPersistenceStore,
} from './draftPersistenceStore';

function parseDraftKey(key: string): { surfaceId: DeviceSurfaceId; sessionId: string } | null {
  try {
    const parsed = JSON.parse(key);
    if (
      Array.isArray(parsed)
      && parsed.length === 2
      && typeof parsed[0] === 'string'
      && typeof parsed[1] === 'string'
      && parsed[0].length > 0
      && parsed[1].length > 0
    ) {
      return { surfaceId: parsed[0] as DeviceSurfaceId, sessionId: parsed[1] };
    }
  } catch {
    // Ignore malformed keys.
  }
  return null;
}

/**
 * Mirrors the in-memory composer draft store into crash-safe local persistence.
 *
 * Mount this once near the app shell: it subscribes to `sessionComposerStore`,
 * persists every changed session's composer text and referenced large-paste
 * bodies (including background failed-send recoveries) with a 250ms debounce,
 * clears persisted drafts when empty, rehydrates persisted drafts on session
 * activation, and flushes synchronously on `beforeunload` / `visibilitychange`.
 */
export function useDraftPersistenceBridge(): void {
  useEffect(() => {
    const store = draftPersistenceStore;
    const detachFlush = attachDraftFlushListeners(store);
    const warnedOrphanKeys = new Set<string>();
    let previousDrafts: Record<string, SessionComposerDraft> = sessionComposerStore.getState().drafts;

    const persistEntry = (
      sessionId: string,
      surfaceId: DeviceSurfaceId,
      draft: SessionComposerDraft | undefined,
    ) => {
      if (!draft) {
        store.clearDraft('session', sessionId, surfaceId);
        return;
      }
      const referencedLargePastes = pickReferencedLargePastes(draft.pendingLargePastes, draft.value);
      if (draft.value.length === 0 && !referencedLargePastes) {
        store.clearDraft('session', sessionId, surfaceId);
      } else {
        store.saveDraft(
          'session',
          sessionId,
          {
            text: draft.value,
            largePastes: referencedLargePastes ?? undefined,
          },
          surfaceId,
        );
      }
    };

    const mirrorChangedDrafts = (state: SessionComposerState) => {
      const nextDrafts = state.drafts;
      const keys = new Set([...Object.keys(previousDrafts), ...Object.keys(nextDrafts)]);
      let mirroredAny = false;
      for (const key of keys) {
        if (nextDrafts[key] === previousDrafts[key]) continue;
        const parsed = parseDraftKey(key);
        if (!parsed) continue;
        persistEntry(parsed.sessionId, parsed.surfaceId, nextDrafts[key]);
        mirroredAny = true;
      }
      previousDrafts = nextDrafts;
      if (!mirroredAny) {
        const sessionId = flowChatStore.getState().activeSessionId;
        if (!sessionId) return;
        const surfaceId = getActiveSurfaceId();
        persistEntry(sessionId, surfaceId, state.getDraft(sessionId, surfaceId));
      }
    };

    const seedFromPersistence = (sessionId: string | null) => {
      if (!sessionId) return;
      const surfaceId = getActiveSurfaceId();
      const composerState = sessionComposerStore.getState();
      const existing = composerState.getDraft(sessionId, surfaceId);
      if (existing.value.length > 0 || Object.keys(existing.pendingLargePastes).length > 0) return;
      const persisted = store.getDraft('session', sessionId, surfaceId);
      if (!persisted) return;
      const restoredLargePastes = pickReferencedLargePastes(persisted.largePastes, persisted.text) ?? {};
      if (Object.keys(restoredLargePastes).length > 0) {
        composerState.setPendingLargePastes(sessionId, restoredLargePastes, surfaceId);
      }
      composerState.setValue(sessionId, persisted.text, surfaceId);
      const orphaned = findOrphanedLargePastePlaceholders(persisted.text, restoredLargePastes);
      if (orphaned.length > 0) {
        const warnKey = `${surfaceId}:${sessionId}:${persisted.updatedAt}`;
        if (!warnedOrphanKeys.has(warnKey)) {
          warnedOrphanKeys.add(warnKey);
          notificationService.warning(
            i18nService.t('flow-chat:input.largePasteMissingBody', {
              defaultValue: 'Restored draft contains a pasted content placeholder whose original text was not saved. Please re-paste or remove the placeholder before sending.',
            }),
            { duration: 6000 },
          );
        }
      }
    };

    seedFromPersistence(flowChatStore.getState().activeSessionId);

    const unsubscribeComposer = sessionComposerStore.subscribe((state) => {
      mirrorChangedDrafts(state);
    });
    const unsubscribeFlowChat = flowChatStore.subscribeSelector(
      (state) => state.activeSessionId,
      (activeSessionId) => {
        seedFromPersistence(activeSessionId);
      },
    );

    return () => {
      // Flush the tail so a hot reload keeps the newest keystrokes.
      mirrorChangedDrafts(sessionComposerStore.getState());
      unsubscribeComposer();
      unsubscribeFlowChat();
      detachFlush();
    };
  }, []);
}
