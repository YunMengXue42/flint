/* @vitest-environment node */
import { beforeEach, describe, expect, it, vi } from 'vitest';

const mocks = vi.hoisted(() => ({
  isTauriRuntime: vi.fn(() => true),
  invoke: vi.fn(),
}));

vi.mock('@/infrastructure/runtime', () => ({
  isDesktopRuntime: mocks.isTauriRuntime,
  isTauriRuntime: mocks.isTauriRuntime,
}));

vi.mock('@/infrastructure/api/service-api/ApiClient', () => ({
  api: { invoke: mocks.invoke },
}));

import {
  fetchAntigravityUsage,
  formatUsageStatusNotice,
  getCachedAntigravityUsage,
  invalidateAntigravityUsageCache,
  seedCachedAntigravityUsages,
  summarizeAccountUsage,
} from './antigravityUsageApi';
import type { AntigravityAccountRecord, AntigravityUsageSnapshot } from './types';

function makeUsage(
  accountId: string,
  remaining5h: number,
  resetsAt?: string,
  checkedAt = '2026-12-04T10:00:00.000Z',
): AntigravityUsageSnapshot {
  return {
    status: 'ok',
    accountId,
    accountEmail: `${accountId}@example.com`,
    groups: [
      {
        name: 'Gemini Models',
        buckets: [
          {
            id: 'gemini-5h',
            name: 'Five Hour Limit Remaining',
            window: '5h',
            remainingPercent: remaining5h,
            usedPercent: 100 - remaining5h,
            ...(resetsAt ? { resetsAt } : {}),
          },
          {
            id: 'gemini-weekly',
            name: 'Weekly Limit Remaining',
            window: 'weekly',
            remainingPercent: 60,
            usedPercent: 40,
          },
        ],
      },
    ],
    checkedAt,
    cached: true,
  };
}

describe('antigravityUsageApi', () => {
  beforeEach(() => {
    invalidateAntigravityUsageCache();
    mocks.isTauriRuntime.mockReturnValue(true);
    mocks.invoke.mockReset();
  });

  it('keeps cached usage snapshots isolated per account and supports single-account invalidation', async () => {
    const accounts: AntigravityAccountRecord[] = [
      {
        id: 'acct-a',
        email: 'a@example.com',
        displayName: 'A',
        authKind: 'google_oauth',
        geminiDir: '/isolated/a',
        active: true,
        lastVerifiedAt: null,
        usage: makeUsage('acct-a', 80),
      },
      {
        id: 'acct-b',
        email: 'b@example.com',
        displayName: 'B',
        authKind: 'google_oauth',
        geminiDir: '/isolated/b',
        active: false,
        lastVerifiedAt: null,
        usage: makeUsage('acct-b', 15),
      },
    ];

    seedCachedAntigravityUsages(accounts);

    expect(getCachedAntigravityUsage('acct-a', { allowStale: true })?.groups[0].buckets[0].remainingPercent).toBe(80);
    expect(getCachedAntigravityUsage('acct-b', { allowStale: true })?.groups[0].buckets[0].remainingPercent).toBe(15);

    invalidateAntigravityUsageCache('acct-a');
    expect(getCachedAntigravityUsage('acct-a', { allowStale: true })).toBeNull();
    expect(getCachedAntigravityUsage('acct-b', { allowStale: true })?.groups[0].buckets[0].remainingPercent).toBe(15);

    mocks.invoke.mockResolvedValueOnce(makeUsage('acct-a', 92, undefined, '2026-12-04T11:00:00.000Z'));
    const fresh = await fetchAntigravityUsage({ accountId: 'acct-a', force: true });
    expect(fresh.groups[0].buckets[0].remainingPercent).toBe(92);
    expect(getCachedAntigravityUsage('acct-a', { allowStale: false })?.groups[0].buckets[0].remainingPercent).toBe(92);
    expect(getCachedAntigravityUsage('acct-b', { allowStale: true })?.groups[0].buckets[0].remainingPercent).toBe(15);
  });

  it('marks expired reset windows as reset without needing any network call', () => {
    const nowMs = Date.parse('2026-12-05T02:00:00.000Z');
    const exhaustedThenReset = makeUsage(
      'acct-a',
      0,
      '2026-12-05T01:00:00.000Z',
      '2026-12-04T23:00:00.000Z',
    );
    const summary = summarizeAccountUsage(exhaustedThenReset, nowMs);
    expect(summary).not.toBeNull();
    expect(summary?.metrics[0].fiveHourResetPassed).toBe(true);
    expect(summary?.metrics[0].fiveHourRemaining).toBe(100);
    expect(summary?.metrics[0].weeklyRemaining).toBe(60);
    expect(summary?.overallTone).toBe('healthy');
    expect(summary?.staleLabel).toBe('3小时前');
  });

  it('formats actionable status notices for unsupported, unavailable, and signed_out accounts', () => {
    const unsupported = summarizeAccountUsage({
      status: 'unsupported',
      groups: [],
      checkedAt: '2026-12-12T03:20:00.000Z',
      cached: true,
      message: '该账号当前所在地区或资格暂不支持查询 5h / 7d 配额。',
    });
    expect(formatUsageStatusNotice(unsupported, 'compact')).toEqual({
      text: '账号暂不支持配额',
      tone: 'muted',
      title: '该账号当前所在地区或资格暂不支持查询 5h / 7d 配额。',
    });
    expect(formatUsageStatusNotice(unsupported, 'detailed').text).toContain('不支持');

    const unavailable = summarizeAccountUsage({
      status: 'unavailable',
      groups: [],
      checkedAt: '2026-12-12T03:20:00.000Z',
      cached: false,
      message: '读取 Antigravity 配额失败：timeout',
    });
    expect(formatUsageStatusNotice(unavailable, 'compact').text).toBe('配额获取失败 · 可重试');
    expect(formatUsageStatusNotice(null, 'compact').text).toBe('暂无缓存额度');
  });
});
