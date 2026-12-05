import type { FileOperationDiffStats } from '../tool-cards/fileOperationDiffStats';
import { FlowChatResourceCache } from './resourceCache';

export const MISSING_OPERATION_SUMMARY_TTL_MS = 60_000;
const MAX_MISSING_ENTRIES = 256;

const cache = new FlowChatResourceCache<string, FileOperationDiffStats | null>(256 * 128, 256);
const missingUntil = new Map<string, number>();
const pending = new Map<string, { promise: Promise<FileOperationDiffStats | null>; readers: Set<() => boolean> }>();
const waiting: Array<() => void> = [];
let running = 0;
let api: Promise<typeof import('../../infrastructure/api')> | undefined;

function isOperationNotFoundError(error: unknown): boolean {
  const message = error instanceof Error ? error.message : String(error ?? '');
  return /operation not found/i.test(message);
}

function recordMissingOperation(key: string): void {
  if (missingUntil.has(key)) {
    missingUntil.delete(key);
  } else if (missingUntil.size >= MAX_MISSING_ENTRIES) {
    const oldestKey = missingUntil.keys().next().value;
    if (oldestKey !== undefined) missingUntil.delete(oldestKey);
  }
  missingUntil.set(key, Date.now() + MISSING_OPERATION_SUMMARY_TTL_MS);
}

/** One bounded IO lane across headers and cards in all desktop panes. */
export function loadOperationSummary(session: string, operation: string, epoch: number, isCurrent: () => boolean) {
  if (!isCurrent()) return Promise.resolve(null);
  const key = JSON.stringify([epoch, session, operation]);
  if (cache.has(key)) return Promise.resolve(cache.get(key)!);
  const missingExpiresAt = missingUntil.get(key);
  if (missingExpiresAt !== undefined) {
    if (Date.now() < missingExpiresAt) return Promise.resolve(null);
    missingUntil.delete(key);
  }
  const existing = pending.get(key);
  if (existing) { existing.readers.add(isCurrent); return existing.promise; }
  const readers = new Set([isCurrent]);
  const needed = () => [...readers].some(current => current());
  const promise = new Promise<FileOperationDiffStats | null>((resolve, reject) => {
    const run = async () => {
      running++;
      try {
        if (!needed()) { resolve(null); return; }
        const { snapshotAPI } = await (api ??= import('../../infrastructure/api'));
        if (!needed()) { resolve(null); return; }
        const summary = await snapshotAPI.getOperationSummary(session, operation);
        const result = summary ? { additions: Number(summary.linesAdded ?? 0), deletions: Number(summary.linesRemoved ?? 0) } : null;
        // A snapshot may not have been persisted yet. Null responses remain
        // retryable when the card re-enters the viewport.
        if (needed() && result) {
          missingUntil.delete(key);
          cache.set(key, result, key.length * 2 + 32);
        }
        resolve(result);
      } catch (error) {
        // Explicit "Operation not found" rejections happen repeatedly for
        // historical or non-snapshot file tools on every remount; negatively
        // cache them with a bounded TTL so scrolling does not spam failing IPC.
        if (needed() && isOperationNotFoundError(error)) {
          recordMissingOperation(key);
          resolve(null);
          return;
        }
        reject(error);
      }
      finally { running--; pending.delete(key); waiting.shift()?.(); }
    };
    if (running < 4) void run(); else waiting.push(run);
  });
  pending.set(key, { promise, readers });
  return promise;
}
