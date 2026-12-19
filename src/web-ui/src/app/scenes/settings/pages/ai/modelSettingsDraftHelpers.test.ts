import { describe, expect, it } from 'vitest';
import type { AIModelConfig } from '@/infrastructure/config/types';
import { DETECTED_MAX_CONTEXT_METADATA_KEY } from '@/shared/constants/modelContext';
import {
  createModelDraft,
  modelDraftHasUnsavedChanges,
  NEW_MODEL_CONTEXT_WINDOW_TOKENS,
} from './modelSettingsDraftHelpers';

function makePersistedModel(overrides: Partial<AIModelConfig> = {}): AIModelConfig {
  return {
    id: 'model-1',
    name: 'Test Provider',
    provider: 'openai',
    base_url: 'https://api.example.test/v1',
    api_key: 'sk-test',
    model_name: 'gpt-5',
    enabled: true,
    category: 'general_chat',
    capabilities: ['text_chat'],
    recommended_for: [],
    metadata: {},
    ...overrides,
  };
}

describe('modelSettingsDraftHelpers context window behavior', () => {
  it('defaults new drafts to 200K and preserves detectedMaxContext from metadata or overrides', () => {
    const fromDefault = createModelDraft('custom-model');
    expect(fromDefault.contextWindow).toBe(NEW_MODEL_CONTEXT_WINDOW_TOKENS);
    expect(fromDefault.contextWindow).toBe(200_000);
    expect(fromDefault.detectedMaxContext).toBeUndefined();

    const fromMetadata = createModelDraft(
      'gpt-5',
      makePersistedModel({
        context_window: 512_000,
        metadata: { [DETECTED_MAX_CONTEXT_METADATA_KEY]: 1_050_000 },
      }),
    );
    expect(fromMetadata.contextWindow).toBe(512_000);
    expect(fromMetadata.detectedMaxContext).toBe(1_050_000);
  });

  it('compares missing persisted context_window against 200K instead of 300K for dirty state', () => {
    const persisted = makePersistedModel({ context_window: undefined });
    const draft = createModelDraft(persisted.model_name, persisted, {
      configId: persisted.id,
      contextWindow: NEW_MODEL_CONTEXT_WINDOW_TOKENS,
    });

    expect(modelDraftHasUnsavedChanges(draft, [persisted])).toBe(false);
    expect(
      modelDraftHasUnsavedChanges({ ...draft, contextWindow: 400_000 }, [persisted]),
    ).toBe(true);
  });

  it('tracks dirty state accurately when user raises context window above 200K', () => {
    const persisted = makePersistedModel({ context_window: 512_000 });
    const draft = createModelDraft(persisted.model_name, persisted, {
      configId: persisted.id,
      contextWindow: 512_000,
    });

    expect(modelDraftHasUnsavedChanges(draft, [persisted])).toBe(false);
    expect(
      modelDraftHasUnsavedChanges({ ...draft, contextWindow: 1_000_000 }, [persisted]),
    ).toBe(true);
  });
});
