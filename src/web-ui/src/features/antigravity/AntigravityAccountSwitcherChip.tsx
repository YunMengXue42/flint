import React, { useCallback, useEffect, useLayoutEffect, useRef, useState } from 'react';
import { Check, ChevronDown, RefreshCw, Settings, Trash2, UserPlus } from 'lucide-react';
import {
  createOverlayPortal,
  OverflowText,
  Spinner,
  useDismissibleLayer,
} from '@openbitfun/ui';
import { useI18n } from '@/infrastructure/i18n';
import { quickActions } from '@/shared/services/ide-control';
import { notificationService } from '@/shared/notification-system';
import { AntigravityLoginModal } from './AntigravityLoginModal';
import {
  formatShortResetCountdown,
  formatUsageStatusNotice,
  summarizeAccountUsage,
  type AccountUsageSummary,
  type CompactQuotaMetric,
} from './antigravityUsageApi';
import { useAntigravityAuthStore } from './useAntigravityAuthStore';
import {
  isAntigravityAgentType,
  type AntigravityAccountRecord,
  type AntigravityAuthKind,
} from './types';
import './AntigravityAccountSwitcherChip.scss';

export interface AntigravityAccountSwitcherChipProps {
  agentType: string | null | undefined;
  className?: string;
}

function accountPrimaryLabel(
  account: AntigravityAccountRecord,
  fallback: string,
): string {
  return account.email?.trim() || account.displayName?.trim() || fallback;
}

function authKindBadge(kind: AntigravityAuthKind): string {
  switch (kind) {
    case 'api_key':
      return 'API Key';
    case 'vertex':
      return 'Vertex';
    default:
      return 'Google';
  }
}

function metricChipPrefix(metric: CompactQuotaMetric): string {
  if (metric.groupKey === 'gemini') return 'G';
  if (metric.groupKey === 'third_party') return 'C';
  return metric.shortLabel.slice(0, 2);
}

function formatMetricTooltip(metric: CompactQuotaMetric, staleLabel: string | null): string {
  const parts: string[] = [metric.shortLabel];
  if (metric.fiveHourRemaining !== null) {
    const reset = metric.fiveHourResetPassed
      ? '已过重置点'
      : formatShortResetCountdown(metric.fiveHourResetsAt);
    parts.push(`5h 剩余 ${metric.fiveHourRemaining}%${reset ? `（${reset}）` : ''}`);
  }
  if (metric.weeklyRemaining !== null) {
    const reset = metric.weeklyResetPassed
      ? '已过重置点'
      : formatShortResetCountdown(metric.weeklyResetsAt);
    parts.push(`7d 剩余 ${metric.weeklyRemaining}%${reset ? `（${reset}）` : ''}`);
  }
  if (staleLabel) {
    parts.push(`${staleLabel}记录`);
  }
  return parts.join(' · ');
}

function formatTriggerUsageTitle(
  baseTitle: string,
  summary: AccountUsageSummary | null,
): string {
  if (!summary || summary.status !== 'ok' || summary.metrics.length === 0) {
    return baseTitle;
  }
  const detail = summary.metrics
    .map(m => {
      const fh = m.fiveHourRemaining !== null
        ? (m.fiveHourResetPassed ? '5h 已重置' : `5h ${m.fiveHourRemaining}%`)
        : null;
      const wk = m.weeklyRemaining !== null
        ? (m.weeklyResetPassed ? '7d 已重置' : `7d ${m.weeklyRemaining}%`)
        : null;
      return `${m.shortLabel} ${[fh, wk].filter(Boolean).join('/')}`;
    })
    .join(' · ');
  return `${baseTitle}（${detail}${summary.staleLabel ? `，${summary.staleLabel}` : ''}）`;
}

export function AntigravityAccountSwitcherChip({
  agentType,
  className,
}: AntigravityAccountSwitcherChipProps) {
  const { t } = useI18n('flow-chat');
  const enabled = isAntigravityAgentType(agentType);
  const snapshot = useAntigravityAuthStore(state => state.snapshot);
  const switchingAccountId = useAntigravityAuthStore(state => state.switchingAccountId);
  const pendingAccountId = useAntigravityAuthStore(state => state.pendingAccountId);
  const refreshingUsageAccountId = useAntigravityAuthStore(state => state.refreshingUsageAccountId);
  const initialize = useAntigravityAuthStore(state => state.initialize);
  const switchAccount = useAntigravityAuthStore(state => state.switchAccount);
  const removeAccount = useAntigravityAuthStore(state => state.removeAccount);
  const refreshAccountUsage = useAntigravityAuthStore(state => state.refreshAccountUsage);

  const [menuOpen, setMenuOpen] = useState(false);
  const [loginModalOpen, setLoginModalOpen] = useState(false);
  const [popoverStyle, setPopoverStyle] = useState<React.CSSProperties>({});

  const triggerRef = useRef<HTMLButtonElement | null>(null);
  const popoverRef = useRef<HTMLDivElement | null>(null);

  useEffect(() => {
    if (enabled) initialize();
  }, [enabled, initialize]);

  const closeMenu = useCallback(() => setMenuOpen(false), []);

  useDismissibleLayer({
    enabled: menuOpen,
    layerRef: popoverRef,
    branchRefs: [triggerRef],
    dismissOnEscape: true,
    dismissOnPointerOutside: true,
    onDismiss: closeMenu,
  });

  useLayoutEffect(() => {
    if (!menuOpen) return;

    const updatePosition = () => {
      const trigger = triggerRef.current;
      if (!trigger) return;
      const rect = trigger.getBoundingClientRect();
      const width = Math.min(348, window.innerWidth - 16);
      const left = Math.max(8, Math.min(rect.left, window.innerWidth - width - 8));
      const bottom = Math.max(8, window.innerHeight - rect.top + 6);
      setPopoverStyle({
        position: 'fixed',
        left: `${left}px`,
        bottom: `${bottom}px`,
        width: `${width}px`,
      });
    };

    updatePosition();
    window.addEventListener('resize', updatePosition);
    window.addEventListener('scroll', updatePosition, true);
    return () => {
      window.removeEventListener('resize', updatePosition);
      window.removeEventListener('scroll', updatePosition, true);
    };
  }, [menuOpen]);

  if (!enabled || !snapshot.backendAvailable) return null;
  if (snapshot.status === 'cli_missing' && snapshot.accounts.length === 0) return null;

  const fallbackLabel = t('antigravityChip.accountFallback', { defaultValue: 'Antigravity 账号' });
  const activeAccount =
    snapshot.accounts.find(account => account.id === snapshot.activeAccountId)
    ?? snapshot.accounts.find(account => account.active)
    ?? null;
  const label = activeAccount
    ? accountPrimaryLabel(activeAccount, fallbackLabel)
    : t('antigravityChip.signInTrigger', { defaultValue: '登录 Antigravity' });
  const isAsciiLabel = /^[\x20-\x7E]+$/.test(label);
  const labelOpticalClass = isAsciiLabel
    ? (label.includes('@') || !/[A-Z]/.test(label)
      ? 'openbitfun-antigravity-chip__label--latin-lower'
      : 'openbitfun-antigravity-chip__label--latin')
    : '';

  const activeSummary = activeAccount?.authKind === 'google_oauth'
    ? summarizeAccountUsage(activeAccount.usage)
    : null;
  const dotTone = activeSummary?.overallTone ?? 'muted';
  const triggerBaseTitle = t('antigravityChip.activeAccount', {
    account: label,
    defaultValue: `当前 Antigravity 账号：${label}`,
  });
  const triggerTitle = formatTriggerUsageTitle(triggerBaseTitle, activeSummary);

  const busy = Boolean(switchingAccountId) || Boolean(pendingAccountId);

  const handleRefreshSingleUsage = async (
    event: React.MouseEvent,
    account: AntigravityAccountRecord,
  ) => {
    event.stopPropagation();
    if (busy || refreshingUsageAccountId) return;
    const result = await refreshAccountUsage(account.id, { force: true });
    if (result && result.status !== 'ok' && result.message) {
      notificationService.warning(result.message);
    }
  };

  const handleSelectAccount = async (account: AntigravityAccountRecord) => {
    if (busy) return;
    if (account.id === activeAccount?.id) {
      setMenuOpen(false);
      return;
    }
    const targetLabel = accountPrimaryLabel(account, fallbackLabel);
    const ok = await switchAccount(account.id);
    if (ok) {
      setMenuOpen(false);
      notificationService.success(
        t('antigravityChip.switchedTo', {
          account: targetLabel,
          defaultValue: `已切换至 ${targetLabel}`,
        }),
      );
    } else {
      notificationService.error(
        t('antigravityChip.switchFailed', {
          defaultValue: '切换账号失败，请重试或重新登录该账号',
        }),
      );
    }
  };

  const handleRemoveAccount = async (
    event: React.MouseEvent,
    account: AntigravityAccountRecord,
  ) => {
    event.stopPropagation();
    if (busy) return;
    const targetLabel = accountPrimaryLabel(account, fallbackLabel);
    const ok = await removeAccount(account.id);
    if (ok) {
      notificationService.success(
        t('antigravityChip.removedAccount', {
          account: targetLabel,
          defaultValue: `已移除账号 ${targetLabel}`,
        }),
      );
    }
  };

  const handleTriggerClick = () => {
    if (snapshot.accounts.length === 0) {
      setLoginModalOpen(true);
      return;
    }
    setMenuOpen(prev => !prev);
  };

  return (
    <div
      className={[
        'openbitfun-antigravity-chip',
        className ?? '',
      ].filter(Boolean).join(' ')}
      data-openbitfun-component="antigravity-account-switcher"
      data-openbitfun-part="root"
    >
      <button
        ref={triggerRef}
        type="button"
        className={`openbitfun-antigravity-chip__trigger ${menuOpen ? 'openbitfun-antigravity-chip__trigger--open' : ''}`}
        aria-haspopup="menu"
        aria-expanded={menuOpen}
        aria-label={t('antigravityChip.switchAccount', { defaultValue: '切换 Antigravity 账号' })}
        title={triggerTitle}
        disabled={busy}
        onClick={handleTriggerClick}
      >
        {activeAccount && (
          <span
            className={`openbitfun-antigravity-chip__dot openbitfun-antigravity-chip__dot--${dotTone}`}
            data-status-tone={dotTone}
            aria-hidden="true"
          />
        )}
        <OverflowText
          className={[
            'openbitfun-antigravity-chip__label',
            labelOpticalClass,
          ].filter(Boolean).join(' ')}
        >
          {label}
        </OverflowText>
        {busy ? (
          <Spinner size="xs" />
        ) : (
          <ChevronDown
            size={12}
            aria-hidden
            className="openbitfun-antigravity-chip__chevron"
          />
        )}
      </button>

      {menuOpen && createOverlayPortal(
        <div
          ref={popoverRef}
          className="openbitfun-antigravity-chip__popover"
          style={popoverStyle}
          role="menu"
          aria-label={t('antigravityChip.switchAccount', { defaultValue: '切换 Antigravity 账号' })}
        >
          <div className="openbitfun-antigravity-chip__popover-header">
            <span>{t('antigravityChip.accountsHeading', { defaultValue: 'Antigravity 账号' })}</span>
            <span className="openbitfun-antigravity-chip__popover-meta">
              <span>隔离池 · 缓存</span>
              <span className="openbitfun-antigravity-chip__popover-count">
                {snapshot.accounts.length}
              </span>
            </span>
          </div>

          <div className="openbitfun-antigravity-chip__list">
            {snapshot.accounts.map(account => {
              const isActive = account.id === activeAccount?.id;
              const isSwitching = switchingAccountId === account.id;
              const isRefreshingUsage = refreshingUsageAccountId === account.id;
              const canRemove = !isActive && account.id !== 'native' && account.id !== 'adc';
              const canProbeUsage = account.authKind === 'google_oauth';
              const rowLabel = accountPrimaryLabel(account, fallbackLabel);
              const summary = canProbeUsage ? summarizeAccountUsage(account.usage) : null;

              return (
                <div
                  key={account.id}
                  className={`openbitfun-antigravity-chip__row ${isActive ? 'openbitfun-antigravity-chip__row--active' : ''}`}
                >
                  <button
                    type="button"
                    role="menuitemradio"
                    aria-checked={isActive}
                    className="openbitfun-antigravity-chip__row-btn"
                    disabled={busy}
                    onClick={() => void handleSelectAccount(account)}
                  >
                    <span className="openbitfun-antigravity-chip__row-main">
                      <span className="openbitfun-antigravity-chip__row-top">
                        <OverflowText className="openbitfun-antigravity-chip__row-name">
                          {rowLabel}
                        </OverflowText>
                        <span className="openbitfun-antigravity-chip__row-badge">
                          {authKindBadge(account.authKind)}
                        </span>
                        {isSwitching ? (
                          <Spinner size="xs" />
                        ) : isActive ? (
                          <Check
                            size={14}
                            aria-hidden
                            className="openbitfun-antigravity-chip__row-check"
                          />
                        ) : null}
                      </span>

                      {canProbeUsage && (
                        <span className="openbitfun-antigravity-chip__quota-line">
                          {summary && summary.status === 'ok' && summary.metrics.length > 0 ? (
                            <>
                              <span className="openbitfun-antigravity-chip__quota-pills">
                                {summary.metrics.map(metric => {
                                  const fhText = metric.fiveHourRemaining !== null
                                    ? (metric.fiveHourResetPassed ? '5h 已重置' : `5h ${metric.fiveHourRemaining}%`)
                                    : null;
                                  const wkText = metric.weeklyRemaining !== null
                                    ? (metric.weeklyResetPassed ? '7d 已重置' : `7d ${metric.weeklyRemaining}%`)
                                    : null;
                                  return (
                                    <span
                                      key={metric.shortLabel}
                                      className={`openbitfun-antigravity-chip__quota-pill openbitfun-antigravity-chip__quota-pill--${metric.tone}`}
                                      title={formatMetricTooltip(metric, summary.staleLabel)}
                                    >
                                      <span className="openbitfun-antigravity-chip__quota-prefix">
                                        {metricChipPrefix(metric)}
                                      </span>
                                      <span>{[fhText, wkText].filter(Boolean).join(' · ')}</span>
                                    </span>
                                  );
                                })}
                              </span>
                              {summary.staleLabel && (
                                <span className="openbitfun-antigravity-chip__quota-age">
                                  {summary.staleLabel}
                                </span>
                              )}
                            </>
                          ) : (() => {
                            const notice = formatUsageStatusNotice(summary, 'compact');
                            return (
                              <span
                                className={`openbitfun-antigravity-chip__quota-status${notice.tone === 'danger' ? ' openbitfun-antigravity-chip__quota-status--danger' : ''}`}
                                title={notice.title}
                              >
                                {notice.text}
                              </span>
                            );
                          })()}
                        </span>
                      )}
                    </span>
                  </button>
                  <div className="openbitfun-antigravity-chip__row-actions">
                    {canProbeUsage && (
                      <button
                        type="button"
                        className={`openbitfun-antigravity-chip__row-icon-btn ${isRefreshingUsage ? 'openbitfun-antigravity-chip__row-icon-btn--visible' : ''}`}
                        title="仅查询此账号最新额度（不批量请求）"
                        aria-label="查询此账号最新额度"
                        disabled={busy || Boolean(refreshingUsageAccountId)}
                        onClick={event => void handleRefreshSingleUsage(event, account)}
                      >
                        <RefreshCw
                          size={11}
                          aria-hidden
                          className={isRefreshingUsage ? 'openbitfun-antigravity-chip__spin' : undefined}
                        />
                      </button>
                    )}
                    {canRemove && (
                      <button
                        type="button"
                        className="openbitfun-antigravity-chip__row-icon-btn openbitfun-antigravity-chip__row-icon-btn--danger"
                        title={t('antigravityChip.removeAccount', { defaultValue: '移除此账号' })}
                        aria-label={t('antigravityChip.removeAccount', { defaultValue: '移除此账号' })}
                        disabled={busy}
                        onClick={event => void handleRemoveAccount(event, account)}
                      >
                        <Trash2 size={11} aria-hidden />
                      </button>
                    )}
                  </div>
                </div>
              );
            })}
          </div>

          <div className="openbitfun-antigravity-chip__footer">
            <button
              type="button"
              role="menuitem"
              className="openbitfun-antigravity-chip__action"
              onClick={() => {
                setMenuOpen(false);
                setLoginModalOpen(true);
              }}
            >
              <UserPlus size={13} aria-hidden />
              <span>{t('antigravityChip.addAccount', { defaultValue: '添加 Google 账号' })}</span>
            </button>
            <button
              type="button"
              role="menuitem"
              className="openbitfun-antigravity-chip__action"
              onClick={() => {
                setMenuOpen(false);
                quickActions.openSettings({ pageId: 'tools.external-agents' });
              }}
            >
              <Settings size={13} aria-hidden />
              <span>{t('antigravityChip.manageAccounts', { defaultValue: '管理账号与凭据' })}</span>
            </button>
          </div>
        </div>,
      )}

      <AntigravityLoginModal
        open={loginModalOpen}
        intent={snapshot.accounts.length > 0 ? 'add_account' : 'sign_in'}
        onClose={() => setLoginModalOpen(false)}
      />
    </div>
  );
}
