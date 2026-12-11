import React, { useEffect, useMemo, useState } from 'react';
import { Loader2, RefreshCw, Trash2, UserPlus } from 'lucide-react';
import {
  Alert,
  Button,
  FormSection,
  IconButton,
  Input,
  Select,
  Spinner,
  StatusPill,
  Tooltip,
} from '@openbitfun/ui';
import { useI18n } from '@/infrastructure/i18n';
import { antigravityErrorKey } from './antigravityErrors';
import {
  formatShortResetCountdown,
  formatUsageStatusNotice,
  summarizeAccountUsage,
} from './antigravityUsageApi';
import { AntigravitySignInPanel } from './AntigravitySignInPanel';
import { useAntigravityAuthStore } from './useAntigravityAuthStore';
import type { AntigravityAccountRecord, AntigravityAuthKind, AntigravityAuthStatus } from './types';
import './AntigravityAccountsSection.scss';

type PillTone = 'neutral' | 'accent' | 'info' | 'success' | 'warning' | 'danger';

function isGenericAccountLabel(
  value: string | null | undefined,
  t: (key: string) => string,
): boolean {
  if (!value) return true;
  const normalized = value.trim().toLowerCase();
  if (!normalized) return true;
  return normalized === 'antigravity account'
    || normalized === 'antigravity'
    || normalized === t('antigravity.accountFallback').trim().toLowerCase()
    || normalized === t('antigravity.legacyPlaceholder').trim().toLowerCase();
}

function resolveAccountPrimaryLabel(
  account: AntigravityAccountRecord,
  t: (key: string) => string,
): string {
  if (account.email?.trim()) return account.email.trim();
  if (account.displayName?.trim() && !isGenericAccountLabel(account.displayName, t)) {
    return account.displayName.trim();
  }
  if (account.authKind === 'api_key') return t('antigravity.authKind.apiKey');
  if (account.authKind === 'vertex') return t('antigravity.authKind.vertex');
  return t('antigravity.systemDefaultGoogleAccount');
}

function statusPresentation(
  status: AntigravityAuthStatus,
  t: (key: string) => string,
): { tone: PillTone; label: string } {
  switch (status) {
    case 'signed_in':
      return { tone: 'success', label: t('antigravity.status.signedIn') };
    case 'signed_out':
      return { tone: 'warning', label: t('antigravity.status.signedOut') };
    case 'expired':
      return { tone: 'danger', label: t('antigravity.status.expired') };
    case 'cli_missing':
      return { tone: 'warning', label: t('antigravity.status.cliMissing') };
    case 'checking':
      return { tone: 'neutral', label: t('antigravity.status.checking') };
    default:
      return { tone: 'neutral', label: t('antigravity.status.unavailable') };
  }
}

function normalizeMethodValue(value: string | number | (string | number)[]): AntigravityAuthKind {
  const raw = String(Array.isArray(value) ? (value[0] ?? 'google_oauth') : value);
  if (raw === 'api_key' || raw === 'vertex') return raw;
  return 'google_oauth';
}

export function AntigravityAccountsSection() {
  const { t, formatDate } = useI18n('settings/acp-agents');
  const snapshot = useAntigravityAuthStore(state => state.snapshot);
  const signIn = useAntigravityAuthStore(state => state.signIn);
  const errorCode = useAntigravityAuthStore(state => state.errorCode);
  const refreshing = useAntigravityAuthStore(state => state.refreshing);
  const refreshingUsageAccountId = useAntigravityAuthStore(state => state.refreshingUsageAccountId);
  const switchingAccountId = useAntigravityAuthStore(state => state.switchingAccountId);
  const pendingAccountId = useAntigravityAuthStore(state => state.pendingAccountId);
  const initialize = useAntigravityAuthStore(state => state.initialize);
  const refresh = useAntigravityAuthStore(state => state.refresh);
  const refreshAccountUsage = useAntigravityAuthStore(state => state.refreshAccountUsage);
  const retry = useAntigravityAuthStore(state => state.retry);
  const startSignIn = useAntigravityAuthStore(state => state.startSignIn);
  const switchAccount = useAntigravityAuthStore(state => state.switchAccount);
  const removeAccount = useAntigravityAuthStore(state => state.removeAccount);
  const submitApiKey = useAntigravityAuthStore(state => state.setApiKey);

  const [pickedMethod, setPickedMethod] = useState<AntigravityAuthKind | null>(null);
  const [startingSignIn, setStartingSignIn] = useState(false);
  const [apiKey, setApiKey] = useState('');
  const [geminiDir, setGeminiDir] = useState('');
  const [savingApiKey, setSavingApiKey] = useState(false);
  const [confirmRemoveId, setConfirmRemoveId] = useState<string | null>(null);

  useEffect(() => {
    initialize();
  }, [initialize]);

  // Older hosts describe the active method only on the selected account row.
  const activeAuthKind = snapshot.authKind === undefined
    ? snapshot.accounts.find(account => account.id === snapshot.activeAccountId || account.active)?.authKind
    : snapshot.authKind;
  const selectedMethod = pickedMethod ?? activeAuthKind ?? 'google_oauth';

  const googleAccounts = useMemo(
    () => snapshot.accounts.filter(account => account.authKind === 'google_oauth'),
    [snapshot.accounts],
  );
  const apiKeyAccounts = useMemo(
    () => snapshot.accounts.filter(account => account.authKind === 'api_key'),
    [snapshot.accounts],
  );
  const vertexAccounts = useMemo(
    () => snapshot.accounts.filter(account => account.authKind === 'vertex'),
    [snapshot.accounts],
  );
  const adcAvailable = snapshot.adcAvailable ?? vertexAccounts.length > 0;
  const nativeGoogleSignedIn = snapshot.status === 'signed_in'
    && (activeAuthKind === 'google_oauth' || activeAuthKind === undefined);
  const hasGoogleAccount = googleAccounts.length > 0 || nativeGoogleSignedIn;

  const methodOptions = useMemo(() => [
    { value: 'google_oauth', label: t('antigravity.authKind.google') },
    { value: 'api_key', label: t('antigravity.authKind.apiKey') },
    { value: 'vertex', label: t('antigravity.authKind.vertex') },
  ], [t]);

  const status = statusPresentation(snapshot.status, t);
  const unavailable = snapshot.status === 'unavailable';
  const cliMissing = snapshot.status === 'cli_missing';
  const busy = refreshing || Boolean(switchingAccountId) || Boolean(pendingAccountId);

  const handleMethodChange = (value: string | number | (string | number)[]) => {
    setPickedMethod(normalizeMethodValue(value));
    setConfirmRemoveId(null);
  };

  const handleStartGoogleSignIn = async () => {
    if (startingSignIn || unavailable || cliMissing) return;
    setStartingSignIn(true);
    try {
      await startSignIn({ intent: hasGoogleAccount ? 'add_account' : 'sign_in' });
    } finally {
      setStartingSignIn(false);
    }
  };

  const handleSetApiKey = async (event: React.FormEvent) => {
    event.preventDefault();
    if (!apiKey.trim() || savingApiKey) return;
    setSavingApiKey(true);
    try {
      const saved = await submitApiKey(apiKey, geminiDir);
      if (saved) {
        setApiKey('');
        setGeminiDir('');
      }
    } finally {
      setSavingApiKey(false);
    }
  };

  const renderAccountRow = (account: AntigravityAccountRecord) => {
    const primary = resolveAccountPrimaryLabel(account, t);
    const displayNameDetail = account.displayName?.trim()
      && account.displayName.trim() !== primary
      && !isGenericAccountLabel(account.displayName, t)
      ? account.displayName.trim()
      : null;
    const isActive = account.id === snapshot.activeAccountId || account.active;
    const isSwitching = switchingAccountId === account.id;
    const isPending = pendingAccountId === account.id;
    const isRefreshingUsage = refreshingUsageAccountId === account.id;
    const canProbeUsage = account.authKind === 'google_oauth';
    const usageSummary = canProbeUsage ? summarizeAccountUsage(account.usage) : null;
    const lastVerifiedAt = account.lastVerifiedAt ? Date.parse(account.lastVerifiedAt) : NaN;
    const lastVerified = Number.isNaN(lastVerifiedAt)
      ? null
      : formatDate(new Date(lastVerifiedAt), {
          year: 'numeric',
          month: 'short',
          day: 'numeric',
        });
    const detailText = [
      displayNameDetail,
      lastVerified ? t('antigravity.lastVerified', { date: lastVerified }) : null,
    ].filter(Boolean).join(' · ');

    return (
      <div
        key={account.id}
        className="openbitfun-antigravity-accounts__row"
        role="listitem"
        data-active={isActive ? 'true' : 'false'}
        data-testid={`antigravity-account-row-${account.id}`}
      >
        <div className="openbitfun-antigravity-accounts__identity">
          <div className="openbitfun-antigravity-accounts__primary-line">
            <span className="openbitfun-antigravity-accounts__name" title={primary}>
              {primary}
            </span>
            {isActive && (
              <StatusPill tone="success">{t('antigravity.active')}</StatusPill>
            )}
          </div>
          {detailText && (
            <span className="openbitfun-antigravity-accounts__meta">{detailText}</span>
          )}
          {canProbeUsage && (
            <div className="openbitfun-antigravity-accounts__quota-row">
              {usageSummary && usageSummary.status === 'ok' && usageSummary.metrics.length > 0 ? (
                <>
                  {usageSummary.metrics.map(metric => {
                    const fhText = metric.fiveHourRemaining !== null
                      ? (metric.fiveHourResetPassed ? '5h 已重置' : `5h ${metric.fiveHourRemaining}%`)
                      : null;
                    const wkText = metric.weeklyRemaining !== null
                      ? (metric.weeklyResetPassed ? '7d 已重置' : `7d ${metric.weeklyRemaining}%`)
                      : null;
                    const fhReset = !metric.fiveHourResetPassed
                      ? formatShortResetCountdown(metric.fiveHourResetsAt)
                      : null;
                    return (
                      <span
                        key={metric.shortLabel}
                        className={`openbitfun-antigravity-accounts__quota-pill openbitfun-antigravity-accounts__quota-pill--${metric.tone}`}
                        title={fhReset ? `${metric.shortLabel} · 5h ${fhReset}` : metric.shortLabel}
                      >
                        <span className="openbitfun-antigravity-accounts__quota-label">
                          {metric.shortLabel}
                        </span>
                        <span>{[fhText, wkText].filter(Boolean).join(' · ')}</span>
                      </span>
                    );
                  })}
                  {usageSummary.staleLabel && (
                    <span className="openbitfun-antigravity-accounts__meta">
                      {usageSummary.staleLabel}
                    </span>
                  )}
                </>
              ) : (() => {
                const notice = formatUsageStatusNotice(usageSummary, 'detailed');
                return notice.tone === 'danger' ? (
                  <span
                    className="openbitfun-antigravity-accounts__quota-pill openbitfun-antigravity-accounts__quota-pill--danger"
                    title={notice.title}
                  >
                    {notice.text}
                  </span>
                ) : (
                  <span className="openbitfun-antigravity-accounts__meta" title={notice.title}>
                    {notice.text}
                  </span>
                );
              })()}
            </div>
          )}
        </div>
        <div className="openbitfun-antigravity-accounts__actions">
          {canProbeUsage && (
            <Tooltip content="仅查询该账号当前配额（按需单查，不批量请求）">
              <IconButton
                variant="quiet"
                size="xs"
                aria-label="查询该账号配额"
                disabled={busy || Boolean(refreshingUsageAccountId)}
                icon={isRefreshingUsage
                  ? <Loader2 size={12} className="openbitfun-antigravity-accounts__spin" aria-hidden="true" />
                  : <RefreshCw size={12} aria-hidden="true" />}
                onClick={() => void refreshAccountUsage?.(account.id, { force: true })}
              />
            </Tooltip>
          )}
          {isSwitching && <Spinner size="xs" />}
          {!isActive && (
            <>
              <Button
                variant="quiet"
                size="xs"
                disabled={busy}
                onClick={() => void switchAccount(account.id)}
              >
                {t('antigravity.switch')}
              </Button>
              {confirmRemoveId === account.id ? (
                <>
                  <Button
                    variant="secondary"
                    tone="danger"
                    size="xs"
                    loading={isPending}
                    onClick={() => {
                      void removeAccount(account.id).then(removed => {
                        if (removed) setConfirmRemoveId(null);
                      });
                    }}
                  >
                    {t('antigravity.confirmRemove')}
                  </Button>
                  <Button
                    variant="quiet"
                    size="xs"
                    disabled={isPending}
                    onClick={() => setConfirmRemoveId(null)}
                  >
                    {t('antigravity.cancel')}
                  </Button>
                </>
              ) : (
                <Button
                  variant="quiet"
                  size="xs"
                  disabled={busy}
                  leadingIcon={<Trash2 size={12} aria-hidden="true" />}
                  onClick={() => setConfirmRemoveId(account.id)}
                >
                  {t('antigravity.remove')}
                </Button>
              )}
            </>
          )}
        </div>
      </div>
    );
  };

  return (
    <div data-openbitfun-component="antigravity-accounts" data-openbitfun-part="root">
      <FormSection
        className="openbitfun-antigravity-accounts"
        headingAs="h3"
      title={t('antigravity.title')}
      description={t('antigravity.description')}
      actions={(
        <Tooltip content={t('antigravity.refresh')}>
          <IconButton
            variant="quiet"
            size="sm"
            aria-label={t('antigravity.refresh')}
            disabled={unavailable || refreshing}
            icon={refreshing
              ? <Loader2 size={14} className="openbitfun-antigravity-accounts__spin" aria-hidden="true" />
              : <RefreshCw size={14} aria-hidden="true" />}
            onClick={() => void refresh({ force: true })}
          />
        </Tooltip>
      )}
    >
      <div className="openbitfun-antigravity-accounts__body">
        <div className="openbitfun-antigravity-accounts__card" data-testid="antigravity-unified-card">
          {/* Top header row: Sign-in method selector */}
          <div className="openbitfun-antigravity-accounts__method-row">
            <div className="openbitfun-antigravity-accounts__method-heading">
              <span className="openbitfun-antigravity-accounts__method-title">
                {t('antigravity.signInMethod.label')}
              </span>
              <div className="openbitfun-antigravity-accounts__status-inline">
                <StatusPill tone={status.tone}>{status.label}</StatusPill>
                {snapshot.cliVersion && (
                  <span className="openbitfun-antigravity-accounts__meta">
                    {t('antigravity.cliVersion', { version: snapshot.cliVersion })}
                  </span>
                )}
              </div>
            </div>
            <div className="openbitfun-antigravity-accounts__method-select">
              <Select
                size="sm"
                value={selectedMethod}
                options={methodOptions}
                disabled={unavailable}
                aria-label={t('antigravity.signInMethod.label')}
                data-testid="antigravity-sign-in-method"
                onValueChange={handleMethodChange}
              />
            </div>
          </div>

          {unavailable && (
            <div className="openbitfun-antigravity-accounts__alert-row">
              <Alert
                tone="warning"
                message={t('antigravity.unavailable')}
                description={t('antigravity.unavailableDescription')}
              />
              <Button variant="secondary" size="xs" loading={refreshing} onClick={() => void retry()}>
                {t('antigravity.retry')}
              </Button>
            </div>
          )}

          {cliMissing && (
            <div className="openbitfun-antigravity-accounts__alert-row">
              <Alert
                tone="warning"
                message={t('antigravity.cliMissing')}
                description={t('antigravity.cliMissingDescription')}
              />
            </div>
          )}

          {errorCode && !unavailable && !cliMissing && !signIn && (
            <div className="openbitfun-antigravity-accounts__alert-row">
              <Alert tone="error" message={t(antigravityErrorKey(errorCode))} />
            </div>
          )}

          {/* Google Account mode */}
          {!unavailable && selectedMethod === 'google_oauth' && (
            <>
              {googleAccounts.length > 0 ? (
                <div className="openbitfun-antigravity-accounts__rows" role="list">
                  {googleAccounts.map(renderAccountRow)}
                </div>
              ) : !signIn ? (
                <div className="openbitfun-antigravity-accounts__empty-row">
                  <span className="openbitfun-antigravity-accounts__empty">
                    {nativeGoogleSignedIn
                      ? t('antigravity.nativeLoginOnly')
                      : t('antigravity.noAccounts')}
                  </span>
                </div>
              ) : null}

              <div className="openbitfun-antigravity-accounts__footer-row">
                {signIn ? (
                  <AntigravitySignInPanel compact />
                ) : (
                  <>
                    <span className="openbitfun-antigravity-accounts__meta">
                      {hasGoogleAccount
                        ? t('antigravity.addAccountHint')
                        : t('antigravity.signInHint')}
                    </span>
                    <Button
                      variant={hasGoogleAccount ? 'secondary' : 'primary'}
                      size="xs"
                      loading={startingSignIn}
                      disabled={cliMissing || busy}
                      leadingIcon={<UserPlus size={13} aria-hidden="true" />}
                      data-testid="antigravity-add-account-btn"
                      onClick={() => void handleStartGoogleSignIn()}
                    >
                      {hasGoogleAccount
                        ? t('antigravity.signIn.addAccount')
                        : t('antigravity.signIn.signInWithGoogle')}
                    </Button>
                  </>
                )}
              </div>
            </>
          )}

          {/* Gemini API key mode */}
          {!unavailable && selectedMethod === 'api_key' && (
            <>
              {apiKeyAccounts.length > 0 && (
                <div className="openbitfun-antigravity-accounts__rows" role="list">
                  {apiKeyAccounts.map(renderAccountRow)}
                </div>
              )}
              <form
                className="openbitfun-antigravity-accounts__key-form"
                data-testid="antigravity-api-key-form"
                onSubmit={event => void handleSetApiKey(event)}
              >
                <div className="openbitfun-antigravity-accounts__key-inputs">
                  <Input
                    type="password"
                    size="sm"
                    value={apiKey}
                    onValueChange={setApiKey}
                    placeholder={t('antigravity.apiKey.placeholder')}
                    aria-label={t('antigravity.apiKey.placeholder')}
                    autoComplete="off"
                    spellCheck={false}
                    disabled={cliMissing || savingApiKey}
                  />
                  <Input
                    size="sm"
                    value={geminiDir}
                    onValueChange={setGeminiDir}
                    placeholder={
                      snapshot.defaultGeminiDir
                        ? t('antigravity.apiKey.geminiDirDefault', { path: snapshot.defaultGeminiDir })
                        : t('antigravity.apiKey.geminiDirPlaceholder')
                    }
                    aria-label={t('antigravity.apiKey.geminiDirLabel')}
                    autoComplete="off"
                    spellCheck={false}
                    disabled={cliMissing || savingApiKey}
                  />
                </div>
                <div className="openbitfun-antigravity-accounts__key-actions">
                  <span className="openbitfun-antigravity-accounts__meta">
                    {t('antigravity.apiKey.storageNote')}
                  </span>
                  <Button
                    type="submit"
                    variant="primary"
                    size="xs"
                    loading={savingApiKey}
                    disabled={cliMissing || !apiKey.trim()}
                  >
                    {t('antigravity.apiKey.save')}
                  </Button>
                </div>
              </form>
            </>
          )}

          {/* gcloud ADC mode */}
          {!unavailable && selectedMethod === 'vertex' && (
            <>
              {vertexAccounts.length > 0 && (
                <div className="openbitfun-antigravity-accounts__rows" role="list">
                  {vertexAccounts.map(renderAccountRow)}
                </div>
              )}
              <div className="openbitfun-antigravity-accounts__adc-row" data-testid="antigravity-adc-panel">
                <div className="openbitfun-antigravity-accounts__identity">
                  <span className="openbitfun-antigravity-accounts__name">
                    {t('antigravity.adc.title')}
                  </span>
                  <span className="openbitfun-antigravity-accounts__meta">
                    {adcAvailable
                      ? t('antigravity.adc.detected')
                      : t('antigravity.adc.notDetected')}
                  </span>
                </div>
                <Button
                  variant="secondary"
                  size="xs"
                  loading={refreshing}
                  disabled={cliMissing}
                  onClick={() => void refresh({ force: true })}
                >
                  {t('antigravity.adc.recheck')}
                </Button>
              </div>
            </>
          )}
        </div>

        <p className="openbitfun-antigravity-accounts__note">
          {t('antigravity.isolationNote')}
        </p>
      </div>
      </FormSection>
    </div>
  );
}
