import { describe, expect, it, vi } from 'vitest';
import type { FlowChatState, Session } from '../../../../../flow_chat/types/flow-chat';
import { createSessionsNavSelector } from './sessionsNavSelector';

function session(overrides: Partial<Session> = {}): Session {
  return {
    sessionId: 'session-1',
    dialogTurns: [],
    status: 'idle',
    config: {},
    sessionKind: 'normal',
    ...overrides,
  } as Session;
}

function state(sessions: Session[], activeSessionId: string | null = null): FlowChatState {
  return { sessions: new Map(sessions.map(item => [item.sessionId, item])), activeSessionId } as FlowChatState;
}

describe('createSessionsNavSelector', () => {
  it('notifies navigation when metadata supplies an imported source label', () => {
    const select = createSessionsNavSelector();
    const value = session();
    expect(select(state([value]))).toBe(1);
    expect(select(state([{ ...value, importedSource: 'codex' }]))).toBe(2);
  });
  it('invalidates an externally created row when metadata corrects only its owner, not its path', () => {
    const select = createSessionsNavSelector();
    const provisional = session({ workspacePath: '/shared', workspaceId: 'previous' });
    const before = select(state([provisional]));
    expect(select(state([{ ...provisional, workspaceId: 'target' }]))).toBe(before + 1);
  });

  it('reuses the revision when only non-navigation session data changes', () => {
    const select = createSessionsNavSelector();
    const first = session();

    expect(select(state([first]))).toBe(1);
    expect(select(state([{ ...first, dialogTurns: [{ id: 'turn-1' }] as Session['dialogTurns'] }]))).toBe(1);
  });

  it('increments for navigation fields and session ordering changes', () => {
    const select = createSessionsNavSelector();
    const first = session();
    const second = session({ sessionId: 'session-2' });

    expect(select(state([first, second]))).toBe(1);
    expect(select(state([{ ...first, title: 'Renamed' }, second]))).toBe(2);
    expect(select(state([{ ...first, title: 'Renamed', needsUserAttention: 'ask_user' }, second]))).toBe(3);
    expect(select(state([second, { ...first, title: 'Renamed', needsUserAttention: 'ask_user' }]))).toBe(4);
  });

  it('short-circuits in O(1) without scanning sessions when nav revision and activeSessionId are unchanged', () => {
    let navRevision = 10;
    const select = createSessionsNavSelector(() => navRevision);
    const first = session();
    const initialState = state([first], 'session-1');
    expect(select(initialState)).toBe(1);

    const streamingState = state([first], 'session-1');
    const valuesSpy = vi.spyOn(streamingState.sessions, 'values');
    expect(select(streamingState)).toBe(1);
    expect(valuesSpy).not.toHaveBeenCalled();

    // Active session switch still triggers even if navRevision did not bump.
    const switchedState = state([first], 'session-2');
    expect(select(switchedState)).toBe(2);

    // Nav revision bump scans and picks up renamed title.
    navRevision = 11;
    expect(select(state([{ ...first, title: 'Updated' }], 'session-2'))).toBe(3);
  });
});
