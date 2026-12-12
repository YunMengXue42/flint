import {
  getActiveSurfaceId,
  surfaceScopedKey,
  type DeviceSurfaceId,
} from '@/infrastructure/peer-device/deviceSurface';
import { createLogger } from '@/shared/utils/logger';

const log = createLogger('DraftPersistence');

/**
 * Crash-safe silent draft persistence for composer text and lightweight
 * attachment references.
 *
 * Storage layout (localStorage key `openbitfun:drafts:v1`):
 *   { __version__: 1, drafts: { [storageKey]: StoredDraft } }
 * where storageKey is `session:<surfaceScopedKey(sessionId)>` or `item:<itemId>`
 * (both include the device surface so a peer-device draft never leaks onto the
 * controller). Writes are debounced; `beforeunload`/`visibilitychange` flush
 * synchronously so a crash or reload never loses the tail of a draft.
 */

export const DRAFT_STORAGE_KEY = 'openbitfun:drafts:v1';

const STORAGE_VERSION = 1;
const DEFAULT_DEBOUNCE_MS = 250;
const DEFAULT_MAX_PAYLOAD_BYTES = 512 * 1024;
const DEFAULT_MAX_DRAFT_AGE_MS = 30 * 24 * 60 * 60 * 1000;
const MAX_DRAFTS = 200;

/** Attachment metadata kept intentionally lightweight: ids and labels, not payloads. */
export interface DraftAttachmentReference {
  id: string;
  label?: string;
}

export interface PersistedDraft {
  text: string;
  attachments: DraftAttachmentReference[];
  largePastes?: Record<string, string>;
  updatedAt: number;
}

interface StoredDraft {
  text: string;
  attachments: DraftAttachmentReference[];
  largePastes?: Record<string, string>;
  updatedAt: number;
}

interface StoredShape {
  __version__: typeof STORAGE_VERSION;
  drafts: Record<string, StoredDraft>;
}

export interface DraftStoreOptions {
  debounceMs?: number;
  maxPayloadBytes?: number;
  maxDraftAgeMs?: number;
  storage?: Pick<Storage, 'getItem' | 'setItem' | 'removeItem'>;
  now?: () => number;
}

function sanitizeLargePastes(raw: unknown): Record<string, string> | undefined {
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) return undefined;
  const entries = Object.entries(raw as Record<string, unknown>).filter(
    (entry): entry is [string, string] => entry[0].length > 0 && typeof entry[1] === 'string',
  );
  return entries.length > 0 ? Object.fromEntries(entries) : undefined;
}

function safeParseStoredShape(raw: string | null): Record<string, StoredDraft> {
  if (!raw) return {};
  try {
    const parsed = JSON.parse(raw) as StoredShape;
    if (parsed?.__version__ !== STORAGE_VERSION || typeof parsed.drafts !== 'object' || parsed.drafts === null) {
      return {};
    }
    const drafts: Record<string, StoredDraft> = {};
    for (const [key, value] of Object.entries(parsed.drafts)) {
      if (!value || typeof value.text !== 'string' || typeof value.updatedAt !== 'number') continue;
      const largePastes = sanitizeLargePastes(value.largePastes);
      drafts[key] = {
        text: value.text,
        attachments: Array.isArray(value.attachments)
          ? value.attachments.filter(entry => entry && typeof entry.id === 'string')
          : [],
        ...(largePastes ? { largePastes } : {}),
        updatedAt: value.updatedAt,
      };
    }
    return drafts;
  } catch (error) {
    // Corrupt storage must never break startup: drop the payload, keep going.
    log.warn('Ignoring corrupt draft storage payload', { error });
    return {};
  }
}

function serializeDrafts(drafts: Record<string, StoredDraft>): string {
  return JSON.stringify({ __version__: STORAGE_VERSION, drafts } satisfies StoredShape);
}

function payloadByteSize(
  text: string,
  attachments: DraftAttachmentReference[],
  largePastes?: Record<string, string>,
): number {
  let bytes = text.length * 2 + JSON.stringify(attachments).length;
  if (largePastes) {
    for (const [placeholder, body] of Object.entries(largePastes)) {
      bytes += (placeholder.length + body.length) * 2;
    }
  }
  return bytes;
}

export class DraftPersistenceStore {
  private drafts = new Map<string, StoredDraft>();
  private readonly pendingWrites = new Map<string, StoredDraft | null>();
  private debounceTimer: number | null = null;
  private readonly storage: Pick<Storage, 'getItem' | 'setItem' | 'removeItem'>;
  private readonly debounceMs: number;
  private readonly maxPayloadBytes: number;
  private readonly maxDraftAgeMs: number;
  private readonly now: () => number;

  constructor(options: DraftStoreOptions = {}) {
    this.storage = options.storage ?? (typeof localStorage !== 'undefined' ? localStorage : undefined as unknown as Storage);
    this.debounceMs = options.debounceMs ?? DEFAULT_DEBOUNCE_MS;
    this.maxPayloadBytes = options.maxPayloadBytes ?? DEFAULT_MAX_PAYLOAD_BYTES;
    this.maxDraftAgeMs = options.maxDraftAgeMs ?? DEFAULT_MAX_DRAFT_AGE_MS;
    this.now = options.now ?? Date.now;
    this.load();
  }

  /** Stable storage key: `session:<surfaceScopedKey(id)>` / `item:<surfaceScopedKey(id)>`. */
  key(scope: 'session' | 'item', id: string, surfaceId: DeviceSurfaceId = getActiveSurfaceId()): string {
    return scope === 'session'
      ? `session:${surfaceScopedKey(surfaceId, id)}`
      : `item:${surfaceScopedKey(surfaceId, id)}`;
  }

  getDraft(scope: 'session' | 'item', id: string, surfaceId?: DeviceSurfaceId): PersistedDraft | null {
    return this.drafts.get(this.key(scope, id, surfaceId)) ?? null;
  }

  /** Queues a debounced write; oversized payloads are rejected, not truncated. */
  saveDraft(
    scope: 'session' | 'item',
    id: string,
    draft: { text: string; attachments?: DraftAttachmentReference[]; largePastes?: Record<string, string> },
    surfaceId?: DeviceSurfaceId,
  ): void {
    const key = this.key(scope, id, surfaceId);
    const attachments = draft.attachments ?? [];
    const largePastes = sanitizeLargePastes(draft.largePastes);
    if (draft.text.length === 0 && attachments.length === 0 && !largePastes) {
      this.clearDraft(scope, id, surfaceId);
      return;
    }
    if (payloadByteSize(draft.text, attachments, largePastes) > this.maxPayloadBytes) {
      log.warn('Draft payload exceeds the size cap; keeping the previously persisted draft', { key });
      return;
    }
    const stored: StoredDraft = {
      text: draft.text,
      attachments,
      ...(largePastes ? { largePastes } : {}),
      updatedAt: this.now(),
    };
    this.drafts.set(key, stored);
    this.pendingWrites.set(key, stored);
    this.scheduleFlush();
  }

  /** Removes the draft from storage; atomic with the debounced queue. */
  clearDraft(scope: 'session' | 'item', id: string, surfaceId?: DeviceSurfaceId): void {
    const key = this.key(scope, id, surfaceId);
    if (!this.drafts.has(key) && !this.pendingWrites.has(key)) return;
    this.drafts.delete(key);
    this.pendingWrites.set(key, null);
    this.scheduleFlush();
  }

  /** Rehydrates a previously persisted draft for a composer mount. */
  consumeDraft(scope: 'session' | 'item', id: string, surfaceId?: DeviceSurfaceId): PersistedDraft | null {
    return this.drafts.get(this.key(scope, id, surfaceId)) ?? null;
  }

  /** Synchronously writes every pending change (used by `beforeunload`). */
  flush(): void {
    if (this.debounceTimer !== null) {
      window.clearTimeout(this.debounceTimer);
      this.debounceTimer = null;
    }
    this.writePending();
  }

  /** Synchronous test hook: drop the debounce timer without writing. */
  dispose(): void {
    if (this.debounceTimer !== null) {
      window.clearTimeout(this.debounceTimer);
      this.debounceTimer = null;
    }
  }

  private load(): void {
    if (!this.storage) return;
    try {
      const raw = this.storage.getItem(DRAFT_STORAGE_KEY);
      for (const [key, value] of Object.entries(safeParseStoredShape(raw))) {
        this.drafts.set(key, value);
      }
      this.evictStale();
    } catch (error) {
      log.warn('Failed to read draft storage', { error });
    }
  }

  private scheduleFlush(): void {
    if (this.debounceTimer !== null) return;
    this.debounceTimer = window.setTimeout(() => {
      this.debounceTimer = null;
      this.writePending();
    }, this.debounceMs);
  }

  private writePending(): void {
    if (!this.storage || this.pendingWrites.size === 0) return;
    const batch = new Map(this.pendingWrites);
    const nextDrafts = new Map(this.drafts);
    for (const [key, draft] of batch) {
      if (draft) nextDrafts.set(key, draft);
      else nextDrafts.delete(key);
    }
    this.evictStaleFrom(nextDrafts);
    try {
      this.storage.setItem(DRAFT_STORAGE_KEY, serializeDrafts(Object.fromEntries(nextDrafts)));
      this.drafts = nextDrafts;
      for (const [key, value] of batch) {
        if (this.pendingWrites.get(key) === value) {
          this.pendingWrites.delete(key);
        }
      }
    } catch (error) {
      // Keep pendingWrites intact so a subsequent flush retries once storage space frees up.
      log.warn('Failed to persist drafts', { error });
    }
  }

  /** LRU eviction: stale drafts past the age cap, then oldest beyond the count cap. */
  private evictStale(): void {
    this.evictStaleFrom(this.drafts);
  }

  private evictStaleFrom(target: Map<string, StoredDraft>): void {
    const now = this.now();
    for (const [key, draft] of target) {
      if (now - draft.updatedAt > this.maxDraftAgeMs) {
        target.delete(key);
      }
    }
    if (target.size > MAX_DRAFTS) {
      const ordered = [...target.entries()].sort((left, right) => left[1].updatedAt - right[1].updatedAt);
      for (const [key] of ordered.slice(0, target.size - MAX_DRAFTS)) {
        target.delete(key);
      }
    }
  }
}

/** Binds the store's lifecycle to the document: flush before unload or hide. */
export function attachDraftFlushListeners(store: DraftPersistenceStore): () => void {
  const flush = () => store.flush();
  window.addEventListener('beforeunload', flush);
  document.addEventListener('visibilitychange', flush);
  return () => {
    window.removeEventListener('beforeunload', flush);
    document.removeEventListener('visibilitychange', flush);
  };
}

export const draftPersistenceStore = new DraftPersistenceStore();
