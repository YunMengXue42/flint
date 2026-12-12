import { useI18n } from '@/infrastructure/i18n';
import { createOverlayPortal, Icon, Menu, MenuItem, MenuSection, MenuSeparator, Tooltip } from '@openbitfun/ui';
import { GitBranch, GitBranchPlus, Trash2 } from 'lucide-react';
import React, { useCallback, useEffect, useRef, useState } from 'react';
import { confirmWarning } from '@/infrastructure/confirm-dialog';
import { notificationService } from '@/shared/notification-system';
import type { WorktreeSummary } from '@/infrastructure/api';
import { WorktreeCommandError } from '@/infrastructure/api';
import { useWorktreeSwitcherSession, useWorktreeSwitcherSnapshot } from './useWorktreeSwitcher';
import './WorktreeSwitcher.scss';

function shortCommit(commit: string | undefined): string {
  return (commit ?? '').slice(0, 7);
}

const WorktreeSwitcher: React.FC = () => {
  const { t } = useI18n('worktrees');
  const { session, store } = useWorktreeSwitcherSession();
  const snapshot = useWorktreeSwitcherSnapshot(store);
  const [menuOpen, setMenuOpen] = useState(false);
  const [creating, setCreating] = useState(false);
  const [taskName, setTaskName] = useState('');
  const [baseBranch, setBaseBranch] = useState('');
  const [menuPosition, setMenuPosition] = useState<{ top: number; left: number } | null>(null);
  const triggerRef = useRef<HTMLButtonElement>(null);
  const menuRef = useRef<HTMLDivElement>(null);
  const taskInputRef = useRef<HTMLInputElement>(null);

  const status = snapshot.phase === 'ready' ? snapshot.status : null;
  const worktrees = snapshot.phase === 'ready' ? snapshot.worktrees : [];
  const isRemote = !!session?.remoteConnectionId || !!session?.config?.remoteConnectionId;

  useEffect(() => {
    if (creating) {
      taskInputRef.current?.focus();
    }
  }, [creating]);

  const handleToggle = useCallback(() => {
    setMenuOpen(previous => !previous);
  }, []);

  useEffect(() => {
    if (!menuOpen) {
      setMenuPosition(null);
      return;
    }
    const rect = triggerRef.current?.getBoundingClientRect();
    if (rect) {
      const clampedLeft = Math.max(8, Math.min(rect.left, window.innerWidth - 276));
      setMenuPosition({ top: rect.bottom + 6, left: clampedLeft });
    }
    const handlePointerDown = (event: PointerEvent) => {
      const target = event.target as Node;
      if (!menuRef.current?.contains(target) && !triggerRef.current?.contains(target)) {
        setMenuOpen(false);
        setCreating(false);
      }
    };
    const handleKeyDown = (event: KeyboardEvent) => {
      if (event.key === 'Escape') {
        setMenuOpen(false);
        setCreating(false);
      }
    };
    document.addEventListener('pointerdown', handlePointerDown, true);
    document.addEventListener('keydown', handleKeyDown, true);
    return () => {
      document.removeEventListener('pointerdown', handlePointerDown, true);
      document.removeEventListener('keydown', handleKeyDown, true);
    };
  }, [menuOpen]);

  const handleCreate = useCallback(async () => {
    if (!store || !taskName.trim()) return;
    try {
      const worktree = await store.create(taskName, baseBranch);
      setCreating(false);
      setTaskName('');
      setBaseBranch('');
      notificationService.success(
        t('switcher.create.submit') + ' — ' + worktree.path,
      );
    } catch (error) {
      const code = error instanceof WorktreeCommandError ? error.code : null;
      const messageKey = code === 'invalid_base_ref'
        ? 'switcher.errors.invalidBaseRef'
        : code === 'branch_exists'
          ? 'switcher.errors.branchExists'
          : 'switcher.create.createFailed';
      notificationService.error(t(messageKey));
    }
  }, [baseBranch, store, t, taskName]);

  const requestRemove = useCallback(async (worktree: WorktreeSummary) => {
    if (!store) return;
    const hasLocalWork = worktree.dirty || worktree.hasUnpublishedCommits;
    const label = worktree.branch ?? shortCommit(worktree.head);
    const targetDetail = `${label} (${worktree.path})`;
    const title = hasLocalWork
      ? t('switcher.delete.dirtyTitle')
      : t('switcher.delete.confirmTitle', { defaultValue: 'Remove worktree?' });
    const message = hasLocalWork
      ? `${t('switcher.delete.dirtyMessage')}\n${targetDetail}`
      : `${t('switcher.delete.confirmMessage', { defaultValue: 'This will remove the checked-out worktree:' })}\n${targetDetail}`;
    const confirmed = await confirmWarning(
      title,
      message,
      {
        confirmText: hasLocalWork
          ? t('switcher.delete.confirmDiscard')
          : t('switcher.delete.confirmRemove', { defaultValue: 'Remove' }),
        cancelText: t('switcher.delete.cancel'),
        confirmDanger: true,
      },
    );
    if (!confirmed) return;
    try {
      await store.remove(worktree.worktreeId, hasLocalWork);
    } catch {
      notificationService.error(t('switcher.delete.deleteFailed'));
    }
  }, [store, t]);

  if (!session || !status) {
    return null;
  }

  const branchLabel = status.currentBranch
    ?? t('switcher.detached', { commit: shortCommit(status.detachedHead) });
  const isolationLabel = status.isIsolated
    ? t('switcher.isolatedBranch')
    : t('switcher.mainBranch');
  const showCreateForm = creating && !isRemote && status.isGitRepository;

  if (!status.isGitRepository) {
    return null;
  }

  return (
    <div
      className="openbitfun-worktree-switcher"
      data-testid="worktree-switcher"
      data-openbitfun-component="worktree-switcher"
      data-openbitfun-part="root"
    >
      <Tooltip content={t('switcher.label')} placement="bottom">
        <button
          ref={triggerRef}
          type="button"
          className={`openbitfun-worktree-switcher__trigger${menuOpen ? ' is-active' : ''}`}
          data-openbitfun-component="worktree-switcher"
          data-openbitfun-part="trigger"
          onClick={handleToggle}
          aria-haspopup="menu"
          aria-expanded={menuOpen}
          aria-label={t('switcher.openMenu')}
        >
          <Icon name="git" size="xs" />
          <span className="openbitfun-worktree-switcher__branch">{branchLabel}</span>
          {status.isIsolated ? (
            <span className="openbitfun-worktree-switcher__isolated-badge">
              {isolationLabel}
            </span>
          ) : null}
          <Icon name="chevron-down" size="xs" />
        </button>
      </Tooltip>

      {menuOpen && menuPosition
        ? createOverlayPortal(
            <Menu
              ref={menuRef}
              className="openbitfun-worktree-switcher__menu"
              data-openbitfun-component="worktree-switcher"
              data-openbitfun-part="menu"
              aria-label={t('switcher.openMenu')}
              style={{
                top: `${menuPosition.top}px`,
                left: `${menuPosition.left}px`,
              }}
            >
              {isRemote ? (
                <MenuSection title={t('switcher.remoteUnsupported')}>
                  <MenuItem disabled>
                    {t('switcher.remoteUnsupported')}
                  </MenuItem>
                </MenuSection>
              ) : (
                <>
                  <MenuSection title={isolationLabel}>
                    <MenuItem disabled>
                      <span className="openbitfun-worktree-switcher__branch-row">
                        <GitBranch size={12} />
                        {branchLabel}
                        {status.isIsolated && status.managedWorktree?.dirty
                          ? <span className="openbitfun-worktree-switcher__dirty">{t('switcher.dirty')}</span>
                          : null}
                      </span>
                    </MenuItem>
                  </MenuSection>
                  {worktrees.length > 0 ? (
                    <>
                      <MenuSeparator />
                      <MenuSection title={t('switcher.openMenu')}>
                        {worktrees.map((worktree) => {
                          const wtLabel = worktree.branch ?? shortCommit(worktree.head);
                          return (
                            <div
                              key={worktree.worktreeId}
                              className="openbitfun-worktree-switcher__worktree-item"
                              title={worktree.path}
                            >
                              <span className="openbitfun-worktree-switcher__worktree-label">
                                <GitBranch size={12} />
                                <span className="openbitfun-worktree-switcher__branch-name">{wtLabel}</span>
                              </span>
                              <button
                                type="button"
                                className="openbitfun-worktree-switcher__remove-btn"
                                aria-label={`Remove worktree ${wtLabel}`}
                                title={t('switcher.delete.confirmRemove', { defaultValue: 'Remove worktree' })}
                                onClick={(event) => {
                                  event.stopPropagation();
                                  void requestRemove(worktree);
                                }}
                              >
                                <Trash2 size={12} />
                              </button>
                            </div>
                          );
                        })}
                      </MenuSection>
                    </>
                  ) : null}
                  <MenuSeparator />
                  <MenuItem onClick={() => setCreating(true)}>
                    <span className="openbitfun-worktree-switcher__create-row">
                      <GitBranchPlus size={12} />
                      {t('switcher.create.action')}
                    </span>
                  </MenuItem>
                  {showCreateForm ? (
                    <div
                      className="openbitfun-worktree-switcher__form"
                      data-openbitfun-component="worktree-switcher"
                      data-openbitfun-part="form"
                    >
                      <p className="openbitfun-worktree-switcher__form-description">
                        {t('switcher.create.description')}
                      </p>
                      <label className="openbitfun-worktree-switcher__form-field">
                        <span>{t('switcher.create.taskName')}</span>
                        <input
                          ref={taskInputRef}
                          value={taskName}
                          onChange={(event) => setTaskName(event.target.value)}
                          placeholder={t('switcher.create.taskNamePlaceholder')}
                          data-testid="worktree-task-name-input"
                        />
                      </label>
                      <label className="openbitfun-worktree-switcher__form-field">
                        <span>{t('switcher.create.baseBranch')}</span>
                        <input
                          value={baseBranch}
                          onChange={(event) => setBaseBranch(event.target.value)}
                          placeholder={t('switcher.create.baseBranchPlaceholder')}
                          data-testid="worktree-base-branch-input"
                        />
                      </label>
                      <div className="openbitfun-worktree-switcher__form-actions">
                        <button type="button" onClick={() => setCreating(false)}>
                          {t('switcher.create.cancel')}
                        </button>
                        <button
                          type="button"
                          className="is-primary"
                          disabled={!taskName.trim()}
                          onClick={() => void handleCreate()}
                          data-testid="worktree-create-submit"
                        >
                          {t('switcher.create.submit')}
                        </button>
                      </div>
                    </div>
                  ) : null}
                </>
              )}
            </Menu>,
          )
        : null}
    </div>
  );
};

WorktreeSwitcher.displayName = 'WorktreeSwitcher';

export default WorktreeSwitcher;
