import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import {
  DRAFT_STORAGE_KEY,
  DraftPersistenceStore,
  attachDraftFlushListeners,
} from './draftPersistenceStore';

function memoryStorage(): Storage {
  const backing = new Map<string, string>();
  return {
    get length() { return backing.size; },
    clear: () => backing.clear(),
    getItem: (key: string) => backing.get(key) ?? null,
    key: (index: number) => [...backing.keys()][index] ?? null,
    removeItem: (key: string) => { backing.delete(key); },
    setItem: (key: string, value: string) => { backing.set(key, value); },
  };
}

const SURFACE = 'local' as never;

function store(options: Partial<ConstructorParameters<typeof DraftPersistenceStore>[0]> = {}): DraftPersistenceStore {
  return new DraftPersistenceStore({
    storage: memoryStorage(),
    debounceMs: 5,
    now: () => 1_000_000,
    ...options,
  });
}

describe('DraftPersistenceStore', () => {
  beforeEach(() => {
    vi.stubGlobal('window', { setTimeout, clearTimeout, addEventListener: vi.fn(), removeEventListener: vi.fn() });
  });

  afterEach(() => {
    vi.unstubAllGlobals();
  });

  it('scopes keys by surface and scope', () => {
    const persistence = store();
    const key = persistence.key('session', 'session-1', SURFACE);
    expect(key).toContain('session:');
    expect(key).not.toBe(persistence.key('item', 'session-1', SURFACE));
    expect(key).not.toBe(persistence.key('session', 'session-1', 'other' as never));
  });

  it('writes debounced: one save within the window produces a single write', async () => {
    const storage = memoryStorage();
    const setItem = vi.spyOn(storage, 'setItem');
    const persistence = store({ storage, debounceMs: 20 });
    persistence.saveDraft('session', 's1', { text: 'hello' }, SURFACE);
    persistence.saveDraft('session', 's1', { text: 'hello world' }, SURFACE);
    expect(setItem).not.toHaveBeenCalled();
    await vi.waitFor(() => expect(setItem).toHaveBeenCalledTimes(1));
    const persisted = JSON.parse(storage.getItem(DRAFT_STORAGE_KEY)!);
    const key = persistence.key('session', 's1', SURFACE);
    expect(persisted.drafts[key].text).toBe('hello world');
  });

  it('flush() writes synchronously before unload', () => {
    const storage = memoryStorage();
    const persistence = store({ storage });
    persistence.saveDraft('session', 's1', { text: 'crash tail' }, SURFACE);
    persistence.flush();
    const persisted = JSON.parse(storage.getItem(DRAFT_STORAGE_KEY)!);
    expect(persisted.drafts[persistence.key('session', 's1', SURFACE)].text).toBe('crash tail');
  });

  it('rehydrates a persisted draft', () => {
    const storage = memoryStorage();
    const persistence = new DraftPersistenceStore({ storage, debounceMs: 5, now: () => 1_000_000 });
    persistence.saveDraft('session', 's1', { text: 'restore me' }, SURFACE);
    persistence.flush();
    const fresh = new DraftPersistenceStore({ storage, debounceMs: 5, now: () => 1_000_000 });
    expect(fresh.consumeDraft('session', 's1', SURFACE)?.text).toBe('restore me');
  });

  it('clears atomically on send and does not resurrect the draft', async () => {
    const storage = memoryStorage();
    const persistence = store({ storage });
    persistence.saveDraft('session', 's1', { text: 'outbox' }, SURFACE);
    persistence.flush();
    persistence.clearDraft('session', 's1', SURFACE);
    expect(persistence.getDraft('session', 's1', SURFACE)).toBeNull();
    persistence.flush();
    const persisted = JSON.parse(storage.getItem(DRAFT_STORAGE_KEY)!);
    expect(persisted.drafts[persistence.key('session', 's1', SURFACE)]).toBeUndefined();
    expect(persistence.consumeDraft('session', 's1', SURFACE)).toBeNull();
    await Promise.resolve();
  });

  it('survives corrupt JSON storage without breaking startup', () => {
    const storage = memoryStorage();
    storage.setItem(DRAFT_STORAGE_KEY, '{not-json');
    const persistence = store({ storage });
    expect(persistence.consumeDraft('session', 's1', SURFACE)).toBeNull();
    // New drafts still persist after the corrupt payload was replaced.
    persistence.saveDraft('session', 's1', { text: 'after corruption' }, SURFACE);
    persistence.flush();
    expect(persistence.consumeDraft('session', 's1', SURFACE)?.text).toBe('after corruption');
  });

  it('rejects oversized payloads instead of truncating', () => {
    const storage = memoryStorage();
    const persistence = store({ storage, maxPayloadBytes: 16 });
    persistence.saveDraft('session', 's1', { text: 'x'.repeat(64) }, SURFACE);
    persistence.flush();
    expect(storage.getItem(DRAFT_STORAGE_KEY)).toBeNull();
  });

  it('evicts drafts older than the age cap (LRU)', () => {
    const storage = memoryStorage();
    storage.setItem(DRAFT_STORAGE_KEY, JSON.stringify({
      __version__: 1,
      drafts: {
        [`${'session'}:${JSON.stringify([SURFACE, 'old'])}`]: { text: 'stale', attachments: [], updatedAt: 1 },
        [`${'session'}:${JSON.stringify([SURFACE, 'new'])}`]: { text: 'fresh', attachments: [], updatedAt: Date.now() },
      },
    }));
    const persistence = new DraftPersistenceStore({ storage, debounceMs: 5, now: () => Date.now() });
    expect(persistence.consumeDraft('session', 'old', SURFACE)).toBeNull();
    expect(persistence.consumeDraft('session', 'new', SURFACE)?.text).toBe('fresh');
  });

  it('caps the number of stored drafts, evicting the oldest', () => {
    const persistence = store();
    for (let index = 0; index < 210; index += 1) {
      persistence.saveDraft('session', `s${index}`, { text: `d${index}` }, SURFACE);
      persistence.flush();
    }
    expect(persistence.consumeDraft('session', 's0', SURFACE)).toBeNull();
    expect(persistence.consumeDraft('session', 's209', SURFACE)?.text).toBe('d209');
  });

  it('treats an empty draft as a clear', () => {
    const persistence = store();
    persistence.saveDraft('session', 's1', { text: 'temp' }, SURFACE);
    persistence.saveDraft('session', 's1', { text: '' }, SURFACE);
    persistence.flush();
    expect(persistence.consumeDraft('session', 's1', SURFACE)).toBeNull();
  });

  it('persists item-scoped drafts for right-pane replies', () => {
    const persistence = store();
    persistence.saveDraft('item', 'item-9', { text: 'item reply' }, SURFACE);
    persistence.flush();
    expect(persistence.consumeDraft('item', 'item-9', SURFACE)?.text).toBe('item reply');
  });

  it('persists and rehydrates referenced large pastes alongside draft text', () => {
    const storage = memoryStorage();
    const persistence = store({ storage });
    const placeholder = '[Pasted Content 1200 chars]';
    const body = 'a'.repeat(1200);
    persistence.saveDraft('session', 's1', {
      text: `Please inspect ${placeholder}`,
      largePastes: { [placeholder]: body },
    }, SURFACE);
    persistence.flush();

    const fresh = new DraftPersistenceStore({ storage, debounceMs: 5, now: () => 1_000_000 });
    const restored = fresh.consumeDraft('session', 's1', SURFACE);
    expect(restored?.text).toBe(`Please inspect ${placeholder}`);
    expect(restored?.largePastes).toEqual({ [placeholder]: body });
  });

  it('counts largePastes toward maxPayloadBytes and rejects oversized payloads cleanly', () => {
    const storage = memoryStorage();
    const persistence = store({ storage, maxPayloadBytes: 256 });
    persistence.saveDraft('session', 's1', { text: 'previous safe draft' }, SURFACE);
    persistence.flush();

    const placeholder = '[Pasted Content 500 chars]';
    persistence.saveDraft('session', 's1', {
      text: placeholder,
      largePastes: { [placeholder]: 'x'.repeat(500) },
    }, SURFACE);
    persistence.flush();

    // Oversized paste is rejected rather than writing a broken placeholder-only draft.
    expect(persistence.consumeDraft('session', 's1', SURFACE)?.text).toBe('previous safe draft');
  });

  it('retains pending writes after a failed storage flush so the next flush succeeds', () => {
    const storage = memoryStorage();
    let shouldFail = true;
    const origSetItem = storage.setItem.bind(storage);
    storage.setItem = (k: string, v: string) => {
      if (shouldFail) throw new Error('QuotaExceededError');
      origSetItem(k, v);
    };
    const persistence = store({ storage });
    persistence.saveDraft('session', 's1', { text: 'retry me' }, SURFACE);
    persistence.flush();
    expect(storage.getItem(DRAFT_STORAGE_KEY)).toBeNull();

    shouldFail = false;
    persistence.flush();
    const persisted = JSON.parse(storage.getItem(DRAFT_STORAGE_KEY)!);
    expect(persisted.drafts[persistence.key('session', 's1', SURFACE)].text).toBe('retry me');
  });
});

describe('attachDraftFlushListeners', () => {
  it('flushes on beforeunload and visibilitychange', () => {
    const listeners = new Map<string, EventListener>();
    vi.stubGlobal('window', {
      setTimeout, clearTimeout,
      addEventListener: (type: string, listener: EventListener) => listeners.set(type, listener),
      removeEventListener: (type: string) => listeners.delete(type),
    });
    const documentStub = { addEventListener: vi.fn(), removeEventListener: vi.fn() };
    vi.stubGlobal('document', documentStub);

    const persistence = store();
    const flush = vi.spyOn(persistence, 'flush');
    const detach = attachDraftFlushListeners(persistence);

    expect(listeners.get('beforeunload')).toBeTypeOf('function');
    expect(documentStub.addEventListener).toHaveBeenCalledWith('visibilitychange', expect.any(Function));

    listeners.get('beforeunload')?.(new Event('beforeunload'));
    documentStub.addEventListener.mock.calls
      .filter(([type]) => type === 'visibilitychange')
      .forEach(([, listener]) => (listener as EventListener)(new Event('visibilitychange')));
    expect(flush).toHaveBeenCalledTimes(2);

    detach();
    expect(listeners.size).toBe(0);
    expect(documentStub.removeEventListener).toHaveBeenCalled();
  });
});
