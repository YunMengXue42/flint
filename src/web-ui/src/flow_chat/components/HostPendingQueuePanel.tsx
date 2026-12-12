import { pendingQueueManager } from '../services/flow-chat-manager/PendingQueueModule';
import type { QueuedMessage } from '../types/flow-chat';
import { useEffect, useState, useSyncExternalStore, type ReactNode } from 'react';
import { useI18n } from '@/infrastructure/i18n';
import { Button, Icon, IconButton, OverflowText, Tooltip } from '@openbitfun/ui';
import { Paperclip, RotateCw, X, Zap } from 'lucide-react';
import './HostPendingQueuePanel.scss';
import { hostQueueErrorKey } from '../utils/hostQueueErrors';
import { createLogger } from '@/shared/utils/logger';
import { isDesktopRuntime } from '@/infrastructure/runtime';
import { getActiveSurfaceScope, isLocalSurface } from '@/infrastructure/peer-device/deviceSurface';
import { isSystemWakeupOrigin } from '@/core/orchestration/types';
import { useOrchestrationStore } from '@/core/orchestration/useOrchestrationStore';
import { hostQueuePresentation, observePresentedHostQueue } from '../services/hostQueuePresentation';
import { HostDialogQueue, type QueueOutboxRecord, type QueueItem, type QueueSnapshot } from '../../../../shared/dialog-queue/HostDialogQueue';
import {
  ChatComposerQueue,
  ChatComposerQueueList,
  ChatComposerQueueItem,
  ChatComposerQueueItemContent,
  ChatComposerQueueItemMessage,
  ChatComposerQueueItemActions,
  ChatComposerQueueItemStatus,
  ChatComposerQueueAttachmentBadge,
} from '@openbitfun/ui/flow-chat';

const log = createLogger('HostPendingQueuePanel');

/**
 * The queue state a snapshot describes. Every poll publishes a new snapshot
 * object, so object identity cannot tell whether anything changed.
 */
function snapshotVersion(snapshot: QueueSnapshot | null): string | null {
  return snapshot ? `${snapshot.queueEpoch}:${snapshot.revision}` : null;
}

/** A failure this panel already describes with its own translated copy. */
class QueuePanelError extends Error {
  constructor(readonly key: string) { super(key); }
}

function QueueAction({ label, icon, disabled, onClick, testId }: { label: string; icon: ReactNode; disabled: boolean; onClick: () => void; testId?: string }) {
  return (
    <Tooltip content={label}>
      <IconButton
        data-openbitfun-product-component="pending-queue-panel"
        data-openbitfun-product-part="action"
        data-testid={testId}
        size="xs"
        variant="annotation"
        aria-label={label}
        icon={icon}
        disabled={disabled}
        onClick={onClick}
      />
    </Tooltip>
  );
}

export function HostPendingQueuePanel({ queue, onRestore }: { queue: HostDialogQueue; onRestore: (item: QueuedMessage) => boolean }) {
  const { t } = useI18n('flow-chat');
  const view = useSyncExternalStore(queue.subscribe, queue.getSnapshot, queue.getSnapshot);
  const presentation = hostQueuePresentation(queue);
  const projected = useSyncExternalStore(presentation.subscribe, presentation.getSnapshot, presentation.getSnapshot);
  const [busy, setBusy] = useState(false);
  // The queue version a failed operation was judged against. A later read of
  // a changed queue (new epoch or revision) retires the stale failure.
  const [error, setError] = useState<{ key: string | null; version: string | null } | null>(null);
  const version = snapshotVersion(view.snapshot);
  useEffect(() => observePresentedHostQueue(queue), [queue]);
  useEffect(() => {
    if (error && !busy && view.error === null && version !== error.version) setError(null);
  }, [busy, error, view.error, version]);
  const run = async (operation: () => Promise<unknown>) => {
    setBusy(true); setError(null);
    try { await operation(); } catch (e) {
      log.warn('Host queue operation failed', { sessionId: queue.sessionId, error: e });
      setError({
        key: e instanceof QueuePanelError ? e.key : hostQueueErrorKey(String(e)),
        version: snapshotVersion(queue.getSnapshot().snapshot),
      });
    }
    finally { setBusy(false); }
  };
  const restoreDraft = async (saved: QueueOutboxRecord, knownItem?: QueueItem) => {
    if (saved.request.action !== 'submit') return;
    await queue.prepareRestore(saved);
    const message = saved.request.message;
    const item = knownItem ?? await queue.receipt(message.turnId, saved.request.queueEpoch);
    if (!item) throw new QueuePanelError('hostQueue.unknown');
    if (item.status !== 'cancelled') {
      const result = await queue.act(item, 'cancel');
      if (result.receipt?.status !== 'cancelled') throw new QueuePanelError('hostQueue.unknown');
    }
    const cache = saved.draft as Partial<QueuedMessage> | undefined;
    const restored = onRestore({
      ...cache, id: item.turnId, sessionId: queue.sessionId,
      content: message.content, displayMessage: message.displayContent, agentType: message.agentType,
      timestamp: item.createdAtMs, status: 'queued', retryCount: cache?.retryCount ?? 0,
      userMessageMetadata: message.metadata,
    });
    if (!restored) {
      // Preserve the complete draft if the composer changed during cancellation.
      pendingQueueManager.enqueue({
        ...cache, sessionId: queue.sessionId,
        content: message.content, displayMessage: message.displayContent,
        agentType: message.agentType, userMessageMetadata: message.metadata,
        retryCount: 1, initialStatus: 'failed',
      });
    }
    await queue.dismiss(saved);
  };
  const items = (view.snapshot?.items ?? [])
    .filter(item => !isSystemWakeupOrigin(item.origin))
    .filter(item => item.status === 'blocked' || !projected.has(item.turnId));
  const errorKey = error ? error.key : hostQueueErrorKey(view.error);
  const suppressPreviewPollError = !isDesktopRuntime() && !error && !items.length && !view.pending.length;
  const visibleError = errorKey && !suppressPreviewPollError ? t(errorKey) : null;
  if (!items.length && !view.pending.length && !visibleError) return null;
  const locked = busy || !!view.error;

  const renderPreview = (text: string, onActivate?: () => void) => onActivate
    ? (
      <button
        type="button"
        className="host-pending-queue__preview-edit"
        data-openbitfun-product-component="pending-queue-panel"
        data-openbitfun-product-part="preview"
        data-overflow-trigger
        tabIndex={0}
        aria-label={t('hostQueue.edit')}
        title={t('hostQueue.edit')}
        onClick={onActivate}
      >
        <OverflowText behavior="fade">{text}</OverflowText>
      </button>
    )
    : (
      <OverflowText
        data-openbitfun-product-component="pending-queue-panel"
        data-openbitfun-product-part="preview"
        behavior="fade"
        data-overflow-trigger
        tabIndex={0}
      >
        {text}
      </OverflowText>
    );

  const renderLeadingDot = (state: 'default' | 'sending' | 'failed') => (
    <span
      className={`host-pending-queue__dot host-pending-queue__dot--${state}`}
      aria-hidden="true"
    />
  );

  const renderItem = (item: QueueItem) => {
    const steering = item.status === 'steering_pending';
    const blocked = item.status === 'blocked';
    const rowState = blocked ? 'failed' : steering ? 'sending' : 'default';
    // Scheme A: clicking the queued message text pulls the draft back into the
    // composer; the row keeps only two crisp icon actions (Zap steer + X remove).
    const editQueued = () => void run(async () => {
      const saved = await queue.savedDraft(item.turnId);
      if (saved && saved.request.action === 'submit') {
        await restoreDraft(saved, item);
        return;
      }

      // Check orchestration store for locally enqueued drafts (e.g. via flint_turn_enqueue_or_steer).
      const orchestrationPrompt = useOrchestrationStore
        .getState()
        .queueBySession[queue.sessionId]
        ?.find(entry => entry.id === item.turnId);

      // Never cancel and overwrite with a truncated preview or lose attachments,
      // even on the local surface, unless the full composer draft is available.
      const hasFullOrchestrationDraft = Boolean(
        orchestrationPrompt?.composerDraft
        || (orchestrationPrompt?.content && item.attachmentCount === 0),
      );
      const canFallbackFromItem =
        hasFullOrchestrationDraft || (!item.previewTruncated && item.attachmentCount === 0);
      if (!canFallbackFromItem) {
        throw new QueuePanelError('hostQueue.noDraft');
      }

      if (item.status !== 'cancelled') {
        const result = await queue.act(item, 'cancel');
        const stillQueued = result.items.some(candidate => candidate.turnId === item.turnId);
        if (result.receipt?.status !== 'cancelled' && stillQueued) {
          throw new QueuePanelError('hostQueue.unknown');
        }
      }

      const fallbackText = orchestrationPrompt?.composerDraft?.value
        ?? orchestrationPrompt?.content
        ?? item.displayContent;
      const fallbackComposerDraft = orchestrationPrompt?.composerDraft
        ? {
            value: typeof orchestrationPrompt.composerDraft.value === 'string'
              ? orchestrationPrompt.composerDraft.value
              : fallbackText,
            contexts: Array.isArray(orchestrationPrompt.composerDraft.contexts)
              ? [...orchestrationPrompt.composerDraft.contexts]
              : [],
            pendingLargePastes: orchestrationPrompt.composerDraft.pendingLargePastes
              && typeof orchestrationPrompt.composerDraft.pendingLargePastes === 'object'
              ? { ...orchestrationPrompt.composerDraft.pendingLargePastes }
              : {},
          }
        : {
            value: fallbackText,
            contexts: [],
            pendingLargePastes: {},
          };
      const restoredMessage: QueuedMessage = {
        id: item.turnId,
        sessionId: queue.sessionId,
        content: orchestrationPrompt?.content ?? fallbackText,
        displayMessage: fallbackText,
        composerDraft: fallbackComposerDraft,
        agentType: item.agentType,
        timestamp: item.createdAtMs,
        status: 'queued',
        retryCount: 0,
      };
      const restored = onRestore(restoredMessage);
      if (!restored) {
        pendingQueueManager.enqueue({
          sessionId: queue.sessionId,
          content: restoredMessage.content,
          displayMessage: restoredMessage.displayMessage,
          composerDraft: restoredMessage.composerDraft,
          agentType: restoredMessage.agentType,
          retryCount: 1,
          initialStatus: 'failed',
        });
      }
    });
    return (
      <ChatComposerQueueItem
        data-openbitfun-product-component="pending-queue-panel"
        data-openbitfun-product-part="item"
        key={item.turnId}
        leadingIcon={renderLeadingDot(rowState)}
        state={rowState}
      >
        <ChatComposerQueueItemContent data-openbitfun-product-component="pending-queue-panel" data-openbitfun-product-part="content">
          <ChatComposerQueueItemMessage>
            {blocked || steering
              ? renderPreview(item.displayContent || t('pendingQueue.emptyPlaceholder'))
              : renderPreview(item.displayContent || t('pendingQueue.emptyPlaceholder'), editQueued)}
            <ChatComposerQueueAttachmentBadge
              count={item.attachmentCount}
              icon={<Icon glyph={Paperclip} size="xs" />}
              label={t('hostQueue.attachments', { count: item.attachmentCount })}
            />
          </ChatComposerQueueItemMessage>
          {(blocked || steering) && (
            <ChatComposerQueueItemStatus
              data-openbitfun-product-component="pending-queue-panel"
              data-openbitfun-product-part="status"
              tone={blocked ? 'warning' : 'neutral'}
            >
              {blocked ? t('hostQueue.blocked') : t('hostQueue.steeringPending')}
            </ChatComposerQueueItemStatus>
          )}
          {item.reason && (
            <ChatComposerQueueItemStatus
              data-openbitfun-product-component="pending-queue-panel"
              data-openbitfun-product-part="status"
              tone={blocked ? 'warning' : 'neutral'}
            >
              {item.reason}
            </ChatComposerQueueItemStatus>
          )}
        </ChatComposerQueueItemContent>
        <ChatComposerQueueItemActions data-openbitfun-product-component="pending-queue-panel" data-openbitfun-product-part="actions">
          {item.status === 'queued' && (
            <QueueAction
              label={t('hostQueue.steerNow')}
              icon={<Icon glyph={Zap} size="sm" />}
              disabled={locked || steering}
              testId="host-queue-steer"
              onClick={() => void run(() => queue.act(item, 'interrupt'))}
            />
          )}
          <QueueAction
            label={t('hostQueue.cancel')}
            icon={<Icon glyph={X} size="sm" />}
            disabled={locked || steering}
            testId="host-queue-remove"
            onClick={() => void run(() => queue.act(item, 'cancel'))}
          />
        </ChatComposerQueueItemActions>
      </ChatComposerQueueItem>
    );
  };

  const renderPending = (record: QueueOutboxRecord) => {
    const message = record.request.action === 'submit' ? record.request.message : null;
    return (
      <ChatComposerQueueItem
        data-openbitfun-product-component="pending-queue-panel"
        data-openbitfun-product-part="item"
        key={record.key}
        leadingIcon={renderLeadingDot('failed')}
        state="failed"
      >
        <ChatComposerQueueItemContent data-openbitfun-product-component="pending-queue-panel" data-openbitfun-product-part="content">
          {message && <ChatComposerQueueItemMessage>{renderPreview(message.displayContent ?? message.content)}</ChatComposerQueueItemMessage>}
          <ChatComposerQueueItemStatus data-openbitfun-product-component="pending-queue-panel" data-openbitfun-product-part="status" tone="warning">
            {record.notSubmitted ? t('hostQueue.notSent') : t('hostQueue.unknown')}
          </ChatComposerQueueItemStatus>
        </ChatComposerQueueItemContent>
        <ChatComposerQueueItemActions data-openbitfun-product-component="pending-queue-panel" data-openbitfun-product-part="actions">
          <Tooltip content={t(record.restoreIntent && message ? 'hostQueue.edit' : 'hostQueue.checkRetry')}>
            <Button
              data-openbitfun-product-component="pending-queue-panel"
              data-openbitfun-product-part="action"
              variant="text"
              size="xs"
              labelBehavior="static"
              disabled={busy}
              aria-label={t(record.restoreIntent && message ? 'hostQueue.edit' : 'hostQueue.checkRetry')}
              leadingIcon={record.restoreIntent && message ? <Icon name="edit" size="sm" /> : <Icon glyph={RotateCw} size="sm" />}
              onClick={() => void run(() => record.restoreIntent && message ? restoreDraft(record) : queue.retry(record))}
            >
              {t(record.restoreIntent && message ? 'hostQueue.edit' : 'hostQueue.retry')}
            </Button>
          </Tooltip>
          {message && (
            <QueueAction
              label={t('hostQueue.copyDraft')}
              icon={<Icon name="duplicate" size="sm" />}
              disabled={busy}
              onClick={() => {
                const cache = record.draft as Partial<QueuedMessage> | undefined;
                // Copy locally even after an owner restart. Keep the unresolved
                // receipt: copying is neither a cancellation nor a resend.
                onRestore({
                  ...cache, id: message.turnId, sessionId: queue.sessionId,
                  content: message.content, displayMessage: message.displayContent,
                  agentType: message.agentType, timestamp: cache?.timestamp ?? Date.now(),
                  status: 'queued', retryCount: cache?.retryCount ?? 0,
                  userMessageMetadata: message.metadata,
                });
              }}
            />
          )}
          <QueueAction
            label={t('hostQueue.dismiss')}
            icon={<Icon glyph={X} size="sm" />}
            disabled={busy}
            onClick={() => void run(() => queue.dismiss(record))}
          />
        </ChatComposerQueueItemActions>
      </ChatComposerQueueItem>
    );
  };

  return (
    <ChatComposerQueue
      data-openbitfun-product-component="pending-queue-panel"
      data-openbitfun-product-part="root"
      data-testid="host-pending-queue-card"
      className="host-pending-queue"
      aria-label={t('pendingQueue.label', { count: items.length + view.pending.length })}
    >
      {visibleError && (
        <div
          data-openbitfun-product-component="pending-queue-panel"
          data-openbitfun-product-part="status"
          role="alert"
          className="host-pending-queue__error"
        >
          <span className="host-pending-queue__error-text">{visibleError}</span>
          <Button size="xs" variant="text" disabled={busy} onClick={() => void run(() => queue.refresh())}>
            {t('hostQueue.refresh')}
          </Button>
        </div>
      )}
      {(items.length > 0 || view.pending.length > 0) && (
        <ChatComposerQueueList data-openbitfun-product-component="pending-queue-panel" data-openbitfun-product-part="list">
          {items.map(renderItem)}
          {view.pending.map(renderPending)}
        </ChatComposerQueueList>
      )}
    </ChatComposerQueue>
  );
}
