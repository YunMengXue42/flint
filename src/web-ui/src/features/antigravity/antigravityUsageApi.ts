import { api } from '@/infrastructure/api/service-api/ApiClient';
import { isDesktopRuntime } from '@/infrastructure/runtime';
import type {
  AntigravityAccountRecord,
  AntigravityUsageBucket,
  AntigravityUsageGroup,
  AntigravityUsageRequest,
  AntigravityUsageSnapshot,
  AntigravityUsageStatus,
} from './types';

export const ANTIGRAVITY_USAGE_COMMAND = 'flint_agy_auth_usage';

const USAGE_TIMEOUT_MS = 35_000;
const CLIENT_CACHE_TTL_MS = 5 * 60_000;
const DEFAULT_CACHE_KEY = '__active__';

interface CachedEntry {
  /** 0 when seeded passively from backend disk cache; timestamp when fetched live in this session. */
  fetchedAt: number;
  snapshot: AntigravityUsageSnapshot;
}

const cachedUsageByAccount = new Map<string, CachedEntry>();
const inFlightUsageByAccount = new Map<string, Promise<AntigravityUsageSnapshot>>();
let lastActiveCacheKey: string | null = null;

function asRecord(value: unknown): Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : {};
}

function normalizeStatus(value: unknown): AntigravityUsageStatus {
  switch (value) {
    case 'ok':
    case 'unavailable':
    case 'unsupported':
    case 'update_required':
    case 'signed_out':
    case 'cli_missing':
      return value;
    default:
      return 'unavailable';
  }
}

function clampPct(value: unknown): number {
  if (typeof value !== 'number' || !Number.isFinite(value)) return 0;
  return Math.max(0, Math.min(100, Math.round(value * 10) / 10));
}

function normalizeBucket(value: unknown): AntigravityUsageBucket | null {
  const rec = asRecord(value);
  const id = typeof rec.id === 'string' && rec.id.trim() ? rec.id.trim() : '';
  const window = typeof rec.window === 'string' && rec.window.trim() ? rec.window.trim() : 'other';
  if (!id && typeof rec.remainingPercent !== 'number') return null;
  const remainingPercent = clampPct(rec.remainingPercent);
  const usedPercent = typeof rec.usedPercent === 'number'
    ? clampPct(rec.usedPercent)
    : clampPct(100 - remainingPercent);
  return {
    id: id || window,
    name: typeof rec.name === 'string' && rec.name.trim() ? rec.name.trim() : window,
    window,
    remainingPercent,
    usedPercent,
    ...(typeof rec.resetsAt === 'string' && rec.resetsAt.trim() ? { resetsAt: rec.resetsAt.trim() } : {}),
    ...(typeof rec.windowDurationMins === 'number' && Number.isFinite(rec.windowDurationMins)
      ? { windowDurationMins: rec.windowDurationMins }
      : {}),
  };
}

export function normalizeAntigravityUsageSnapshot(raw: unknown): AntigravityUsageSnapshot {
  const rec = asRecord(raw);
  const rawGroups = Array.isArray(rec.groups) ? rec.groups : [];
  const groups: AntigravityUsageGroup[] = [];
  for (const item of rawGroups) {
    const groupRec = asRecord(item);
    const rawBuckets = Array.isArray(groupRec.buckets) ? groupRec.buckets : [];
    const buckets = rawBuckets
      .map(normalizeBucket)
      .filter((b): b is AntigravityUsageBucket => b !== null);
    if (buckets.length === 0) continue;
    groups.push({
      name: typeof groupRec.name === 'string' && groupRec.name.trim()
        ? groupRec.name.trim()
        : 'Antigravity',
      ...(typeof groupRec.description === 'string' && groupRec.description.trim()
        ? { description: groupRec.description.trim() }
        : {}),
      buckets,
    });
  }

  return {
    status: normalizeStatus(rec.status),
    ...(typeof rec.accountId === 'string' && rec.accountId.trim() ? { accountId: rec.accountId.trim() } : {}),
    ...(typeof rec.accountEmail === 'string' && rec.accountEmail.trim()
      ? { accountEmail: rec.accountEmail.trim() }
      : {}),
    groups,
    checkedAt: typeof rec.checkedAt === 'string' && rec.checkedAt.trim()
      ? rec.checkedAt.trim()
      : new Date().toISOString(),
    cached: Boolean(rec.cached),
    ...(typeof rec.message === 'string' && rec.message.trim() ? { message: rec.message.trim() } : {}),
  };
}

export function seedCachedAntigravityUsages(
  accounts: readonly AntigravityAccountRecord[],
): void {
  for (const account of accounts) {
    if (!account.usage) continue;
    const existing = cachedUsageByAccount.get(account.id);
    const incomingTime = Date.parse(account.usage.checkedAt);
    const existingTime = existing ? Date.parse(existing.snapshot.checkedAt) : NaN;
    if (
      !existing
      || (Number.isFinite(incomingTime) && (!Number.isFinite(existingTime) || incomingTime > existingTime))
    ) {
      cachedUsageByAccount.set(account.id, {
        fetchedAt: existing?.fetchedAt ?? 0,
        snapshot: { ...account.usage, accountId: account.usage.accountId ?? account.id, cached: true },
      });
    }
    if (account.active) {
      lastActiveCacheKey = account.id;
    }
  }
}

export function getCachedAntigravityUsage(
  accountId?: string | null,
  options?: { allowStale?: boolean },
): AntigravityUsageSnapshot | null {
  const key = accountId?.trim() || lastActiveCacheKey || DEFAULT_CACHE_KEY;
  const entry = cachedUsageByAccount.get(key);
  if (!entry) return null;
  const allowStale = options?.allowStale ?? false;
  if (!allowStale) {
    if (entry.fetchedAt === 0 || Date.now() - entry.fetchedAt >= CLIENT_CACHE_TTL_MS) {
      return null;
    }
  }
  return { ...entry.snapshot, cached: true };
}

export function invalidateAntigravityUsageCache(accountId?: string | null): void {
  const trimmed = accountId?.trim();
  if (trimmed) {
    cachedUsageByAccount.delete(trimmed);
    inFlightUsageByAccount.delete(trimmed);
    if (lastActiveCacheKey === trimmed) {
      lastActiveCacheKey = null;
    }
    return;
  }
  cachedUsageByAccount.clear();
  inFlightUsageByAccount.clear();
  lastActiveCacheKey = null;
}

export async function fetchAntigravityUsage(
  request: AntigravityUsageRequest = {},
): Promise<AntigravityUsageSnapshot> {
  const force = Boolean(request.force);
  const requestedKey = request.accountId?.trim() || lastActiveCacheKey || DEFAULT_CACHE_KEY;

  if (!force) {
    const cached = getCachedAntigravityUsage(request.accountId, { allowStale: false });
    if (cached && (!request.accountId || cached.accountId === request.accountId)) {
      return cached;
    }
    const existingInFlight = inFlightUsageByAccount.get(requestedKey);
    if (existingInFlight) {
      return existingInFlight;
    }
  }

  if (!isDesktopRuntime()) {
    return {
      status: 'unavailable',
      groups: [],
      checkedAt: new Date().toISOString(),
      cached: false,
      message: '当前非桌面端环境，无法调用 agy usage。',
    };
  }

  const pending = api
    .invoke<unknown>(
      ANTIGRAVITY_USAGE_COMMAND,
      { request },
      { timeout: USAGE_TIMEOUT_MS },
    )
    .then(raw => {
      const normalized = normalizeAntigravityUsageSnapshot(raw);
      const resolvedKey = normalized.accountId?.trim() || request.accountId?.trim() || DEFAULT_CACHE_KEY;
      if (!request.accountId && resolvedKey !== DEFAULT_CACHE_KEY) {
        lastActiveCacheKey = resolvedKey;
      }
      if (
        normalized.status === 'ok'
        || normalized.status === 'signed_out'
        || normalized.status === 'unsupported'
      ) {
        cachedUsageByAccount.set(resolvedKey, {
          fetchedAt: Date.now(),
          snapshot: normalized,
        });
      }
      return normalized;
    })
    .catch((error: unknown): AntigravityUsageSnapshot => {
      const msg = error instanceof Error ? error.message : String(error);
      return {
        status: 'unavailable',
        ...(request.accountId ? { accountId: request.accountId } : {}),
        groups: [],
        checkedAt: new Date().toISOString(),
        cached: false,
        message: /not found/i.test(msg)
          ? '桌面端后端尚未升级，请重启应用以启用 Antigravity 配额。'
          : '读取 Antigravity 配额失败，点击刷新重试。',
      };
    })
    .finally(() => {
      if (inFlightUsageByAccount.get(requestedKey) === pending) {
        inFlightUsageByAccount.delete(requestedKey);
      }
    });

  if (!force) {
    inFlightUsageByAccount.set(requestedKey, pending);
  }
  return pending;
}

export type AntigravityQuotaTone = 'healthy' | 'warning' | 'danger' | 'reset' | 'muted';

export interface CompactQuotaMetric {
  groupKey: 'gemini' | 'third_party' | 'other';
  shortLabel: string;
  fiveHourRemaining: number | null;
  fiveHourResetPassed: boolean;
  fiveHourResetsAt?: string;
  weeklyRemaining: number | null;
  weeklyResetPassed: boolean;
  weeklyResetsAt?: string;
  tone: AntigravityQuotaTone;
}

export interface AccountUsageSummary {
  status: AntigravityUsageStatus;
  metrics: CompactQuotaMetric[];
  overallTone: AntigravityQuotaTone;
  minEffectiveRemaining: number | null;
  checkedAt: string;
  staleLabel: string | null;
  message?: string;
}

export function isBucketResetPassed(bucket: AntigravityUsageBucket, nowMs: number): boolean {
  if (!bucket.resetsAt) return false;
  const targetMs = Date.parse(bucket.resetsAt);
  return Number.isFinite(targetMs) && targetMs <= nowMs;
}

export function resolveEffectiveRemaining(
  bucket: AntigravityUsageBucket,
  nowMs: number,
): { remaining: number; resetPassed: boolean } {
  const resetPassed = isBucketResetPassed(bucket, nowMs);
  if (resetPassed && bucket.remainingPercent < 99.5) {
    return { remaining: 100, resetPassed: true };
  }
  return { remaining: Math.round(bucket.remainingPercent), resetPassed: false };
}

export function resolveQuotaToneFromPercent(
  remainingPercent: number,
  resetPassed = false,
): AntigravityQuotaTone {
  if (resetPassed) return 'reset';
  if (remainingPercent < 20) return 'danger';
  if (remainingPercent < 50) return 'warning';
  return 'healthy';
}

export function formatUsageAge(checkedAt: string | undefined, nowMs = Date.now()): string | null {
  if (!checkedAt) return null;
  const ts = Date.parse(checkedAt);
  if (!Number.isFinite(ts)) return null;
  const diffSec = Math.max(0, Math.floor((nowMs - ts) / 1000));
  if (diffSec < 60) return '刚刚';
  const diffMin = Math.floor(diffSec / 60);
  if (diffMin < 60) return `${diffMin}分钟前`;
  const diffHr = Math.floor(diffMin / 60);
  if (diffHr < 24) return `${diffHr}小时前`;
  const diffDays = Math.floor(diffHr / 24);
  return `${diffDays}天前`;
}

export function formatShortResetCountdown(
  resetsAt: string | undefined,
  nowMs = Date.now(),
): string | null {
  if (!resetsAt) return null;
  const targetMs = Date.parse(resetsAt);
  if (!Number.isFinite(targetMs)) return null;
  const diffMs = targetMs - nowMs;
  if (diffMs <= 60_000) return '已过重置点';
  const totalMins = Math.round(diffMs / 60_000);
  const days = Math.floor(totalMins / (24 * 60));
  const hours = Math.floor((totalMins % (24 * 60)) / 60);
  const mins = totalMins % 60;
  if (days > 0) return hours > 0 ? `${days}d${hours}h后重置` : `${days}d后重置`;
  if (hours > 0) return mins > 0 ? `${hours}h${mins}m后重置` : `${hours}h后重置`;
  return `${mins}m后重置`;
}

export function summarizeAccountUsage(
  usage: AntigravityUsageSnapshot | null | undefined,
  nowMs = Date.now(),
): AccountUsageSummary | null {
  if (!usage) return null;
  const staleLabel = formatUsageAge(usage.checkedAt, nowMs);
  if (usage.status !== 'ok' || usage.groups.length === 0) {
    return {
      status: usage.status,
      metrics: [],
      overallTone: usage.status === 'signed_out' ? 'danger' : 'muted',
      minEffectiveRemaining: null,
      checkedAt: usage.checkedAt,
      staleLabel,
      message: usage.message,
    };
  }

  const metrics: CompactQuotaMetric[] = usage.groups.map(group => {
    const trimmed = group.name.trim();
    const isGemini = /gemini/i.test(trimmed);
    const isThirdParty = /claude|gpt/i.test(trimmed);
    const fiveHour = group.buckets.find(b => b.window === '5h');
    const weekly = group.buckets.find(b => b.window === 'weekly');

    const fh = fiveHour ? resolveEffectiveRemaining(fiveHour, nowMs) : null;
    const wk = weekly ? resolveEffectiveRemaining(weekly, nowMs) : null;

    const candidates = [fh?.remaining, wk?.remaining].filter((v): v is number => typeof v === 'number');
    const worst = candidates.length > 0 ? Math.min(...candidates) : 100;
    const allResetPassed = Boolean(
      (fh?.resetPassed || !fh)
      && (wk?.resetPassed || !wk)
      && (fh?.resetPassed || wk?.resetPassed),
    );
    const tone = resolveQuotaToneFromPercent(worst, allResetPassed && worst >= 99.5);

    return {
      groupKey: isGemini ? 'gemini' : isThirdParty ? 'third_party' : 'other',
      shortLabel: isGemini ? 'Gemini' : isThirdParty ? 'Claude/GPT' : trimmed,
      fiveHourRemaining: fh ? fh.remaining : null,
      fiveHourResetPassed: fh?.resetPassed ?? false,
      ...(fiveHour?.resetsAt ? { fiveHourResetsAt: fiveHour.resetsAt } : {}),
      weeklyRemaining: wk ? wk.remaining : null,
      weeklyResetPassed: wk?.resetPassed ?? false,
      ...(weekly?.resetsAt ? { weeklyResetsAt: weekly.resetsAt } : {}),
      tone,
    };
  });

  const allValues = metrics.flatMap(m =>
    [m.fiveHourRemaining, m.weeklyRemaining].filter((v): v is number => typeof v === 'number'),
  );
  const minEffectiveRemaining = allValues.length > 0 ? Math.min(...allValues) : null;
  const overallTone = minEffectiveRemaining === null
    ? 'muted'
    : resolveQuotaToneFromPercent(minEffectiveRemaining);

  return {
    status: usage.status,
    metrics,
    overallTone,
    minEffectiveRemaining,
    checkedAt: usage.checkedAt,
    staleLabel,
    message: usage.message,
  };
}

export interface UsageStatusNotice {
  text: string;
  tone: 'danger' | 'muted';
  title?: string;
}

export function formatUsageStatusNotice(
  summary: AccountUsageSummary | null | undefined,
  mode: 'compact' | 'detailed',
): UsageStatusNotice {
  if (!summary) {
    return {
      text: mode === 'compact' ? '暂无缓存额度' : '暂无本地额度缓存（可点右侧单号查额度）',
      tone: 'muted',
    };
  }
  switch (summary.status) {
    case 'signed_out':
      return {
        text: '凭据失效 · 需重登',
        tone: 'danger',
        ...(summary.message ? { title: summary.message } : {}),
      };
    case 'unsupported':
      return {
        text: mode === 'compact'
          ? '账号暂不支持配额'
          : (summary.message ?? '该账号暂不支持查询 5h / 7d 配额'),
        tone: 'muted',
        ...(summary.message ? { title: summary.message } : {}),
      };
    case 'update_required':
      return {
        text: mode === 'compact'
          ? '需升级 agy CLI'
          : (summary.message ?? '请将 agy 升级至 1.5.22 或更高版本以查看配额'),
        tone: 'muted',
        ...(summary.message ? { title: summary.message } : {}),
      };
    case 'cli_missing':
      return {
        text: mode === 'compact'
          ? '未检测到 agy CLI'
          : (summary.message ?? '未找到 Antigravity CLI (agy)'),
        tone: 'muted',
        ...(summary.message ? { title: summary.message } : {}),
      };
    case 'unavailable':
      return {
        text: mode === 'compact'
          ? '配额获取失败 · 可重试'
          : (summary.message ?? '读取 Antigravity 配额失败，点击刷新重试'),
        tone: 'muted',
        ...(summary.message ? { title: summary.message } : {}),
      };
    default:
      return {
        text: mode === 'compact' ? '暂无缓存额度' : '暂无本地额度缓存（可点右侧单号查额度）',
        tone: 'muted',
      };
  }
}
