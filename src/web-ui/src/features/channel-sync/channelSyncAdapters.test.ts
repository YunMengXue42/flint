import { parse as parseYaml } from 'yaml';
import { describe, expect, it } from 'vitest';
import {
  ConfigPatchError,
  buildSyncPlan,
  generateClaudeProfileJson,
  generateCodexToml,
  generateFlintModelConfig,
  generateOmpModelsYaml,
  generateOpenCodeJson,
  maskSecret,
  redactSecrets,
  resolveTargetFilePath,
  validateGeneratedConfig,
} from './channelSyncAdapters';
import type { ChannelDraft, RemoteModelInfo } from './types';

const CHANNEL: ChannelDraft = {
  id: 'acme-gateway',
  name: 'Acme Gateway',
  protocol: 'openai-compatible',
  baseUrl: 'https://gateway.example.com/v1///',
  apiKey: 'sk-live-super-secret-key',
};

const MODELS: RemoteModelInfo[] = [
  { id: 'acme-chat', displayName: 'Acme Chat', contextWindow: 128000 },
  { id: 'acme-reason', contextWindow: 0 },
];

function expectNoSecret(content: string): void {
  expect(content).not.toContain(CHANNEL.apiKey);
  expect(content).not.toContain('ghp_');
  expect(content).not.toContain('sk-live');
}

describe('maskSecret', () => {
  it('masks short and long secrets without leaking the middle', () => {
    expect(maskSecret('')).toBe('');
    expect(maskSecret('short')).toBe('••••');
    expect(maskSecret('sk-live-super-secret-key')).toBe('sk••••ey');
  });
});

describe('redactSecrets', () => {
  it('redacts a known key plus keys owned by other providers', () => {
    const content = [
      `api_key = "${CHANNEL.apiKey}"`,
      '"apiKey": "another-provider-key"',
      'ANTHROPIC_AUTH_TOKEN: claude-token',
      'Authorization: Bearer bearer-token',
      'https://example.com/models?access_token=query-token&x=1',
      'key: sk-abcdefgh1234',
      'token: ghp_abcdefghijklmnopqrstuvwxyz',
    ].join('\n');

    const redacted = redactSecrets(content, [CHANNEL.apiKey]);

    expect(redacted).not.toContain(CHANNEL.apiKey);
    expect(redacted).not.toContain('another-provider-key');
    expect(redacted).not.toContain('claude-token');
    expect(redacted).not.toContain('bearer-token');
    expect(redacted).not.toContain('query-token');
    expect(redacted).not.toContain('sk-abcdefgh1234');
    expect(redacted).not.toContain('ghp_abcdefghijklmnopqrstuvwxyz');
    expect(redacted).toContain('x=1');
  });

  it('keeps environment references usable', () => {
    expect(redactSecrets('api_key = "${ACME_KEY}"')).toContain('${ACME_KEY}');
  });
});

describe('generateOmpModelsYaml', () => {
  it('merges into providers and preserves unrelated entries and provider extras', () => {
    const existing = [
      'providers:',
      '  other:',
      '    name: Other',
      '    apiKey: other-key',
      '  acme-gateway:',
      '    name: Old name',
      '    custom: keep-me',
      '',
    ].join('\n');

    const generated = generateOmpModelsYaml(existing, CHANNEL, MODELS);
    validateGeneratedConfig('yaml', generated.content);
    const parsed = parseYaml(generated.content) as {
      providers: Record<string, Record<string, unknown>>;
    };

    expect(parsed.providers.other).toMatchObject({ name: 'Other', apiKey: 'other-key' });
    expect(parsed.providers['acme-gateway']).toMatchObject({
      name: 'Acme Gateway',
      baseUrl: 'https://gateway.example.com/v1',
      api: 'openai-completions',
      custom: 'keep-me',
      models: [
        { id: 'acme-chat', name: 'Acme Chat', contextWindow: 128000 },
        { id: 'acme-reason' },
      ],
    });
    expect(generated.replacedProvider).toBe(true);
    expect(generated.addedModels).toBe(2);
  });

  it('reports invalid YAML instead of overwriting it', () => {
    expect(() => generateOmpModelsYaml('providers: [', CHANNEL, MODELS))
      .toThrow(ConfigPatchError);
    try {
      generateOmpModelsYaml('providers: [', CHANNEL, MODELS);
    } catch (error) {
      expect((error as ConfigPatchError).code).toBe('yaml_parse_failed');
    }
  });
});

describe('generateCodexToml', () => {
  it('replaces the provider table and preserves other tables', () => {
    const existing = [
      'model = "old-model"',
      'model_provider = "old"',
      '',
      '[other]',
      'value = 1',
      '',
      '[model_providers.acme-gateway]',
      'name = "Old"',
      'base_url = "https://old.example.com"',
      '',
    ].join('\n');

    const generated = generateCodexToml(existing, CHANNEL, MODELS);
    validateGeneratedConfig('toml', generated.content);

    expect(generated.content).toContain('model = "acme-chat"');
    expect(generated.content).toContain('model_provider = "acme-gateway"');
    expect(generated.content).toContain('[other]\nvalue = 1');
    expect(generated.content).toContain('[model_providers.acme-gateway]');
    expect(generated.content).toContain('base_url = "https://gateway.example.com/v1"');
    expect(generated.content).toContain('env_key = "FLINT_ACME_GATEWAY_API_KEY"');
    expect(generated.content).not.toContain('old.example.com');
    expect(generated.content.match(/\[model_providers\.acme-gateway\]/g)).toHaveLength(1);
    expect(generated.warnings).toContain('codex_env_key_required');
    expect(generated.replacedProvider).toBe(true);
  });

  it('flags an anthropic channel as needing an OpenAI bridge', () => {
    const generated = generateCodexToml('', { ...CHANNEL, protocol: 'anthropic-compatible' }, MODELS);
    expect(generated.warnings).toContain('protocol_needs_openai_bridge');
  });
});

describe('generateOpenCodeJson', () => {
  it('deep-merges providers and keeps unrelated settings', () => {
    const existing = JSON.stringify({
      theme: 'dark',
      provider: {
        openai: { options: { timeout: 10 } },
        'acme-gateway': { customField: true },
      },
    });

    const generated = generateOpenCodeJson(existing, CHANNEL, MODELS);
    validateGeneratedConfig('json', generated.content);
    const parsed = JSON.parse(generated.content) as Record<string, any>;

    expect(parsed.theme).toBe('dark');
    expect(parsed.provider.openai).toEqual({ options: { timeout: 10 } });
    expect(parsed.provider['acme-gateway']).toMatchObject({
      customField: true,
      name: 'Acme Gateway',
      npm: '@ai-sdk/openai-compatible',
      options: {
        baseURL: 'https://gateway.example.com/v1',
        apiKey: CHANNEL.apiKey,
      },
      models: {
        'acme-chat': { name: 'Acme Chat', limit: { context: 128000 } },
        'acme-reason': { name: 'acme-reason' },
      },
    });
  });

  it('refuses malformed existing JSON', () => {
    expect(() => generateOpenCodeJson('{ not json', CHANNEL, MODELS))
      .toThrow(/not valid JSON/);
  });
});

describe('generateClaudeProfileJson', () => {
  it('writes the isolated profile env and keeps unrelated keys', () => {
    const generated = generateClaudeProfileJson(
      JSON.stringify({ includeCoAuthoredBy: false, env: { KEEP: 'yes' } }),
      CHANNEL,
      MODELS,
    );
    const parsed = JSON.parse(generated.content) as Record<string, any>;

    expect(parsed.includeCoAuthoredBy).toBe(false);
    expect(parsed.model).toBe('acme-chat');
    expect(parsed.env).toMatchObject({
      KEEP: 'yes',
      ANTHROPIC_BASE_URL: 'https://gateway.example.com/v1',
      ANTHROPIC_AUTH_TOKEN: CHANNEL.apiKey,
      ANTHROPIC_MODEL: 'acme-chat',
      ANTHROPIC_DEFAULT_OPUS_MODEL: 'acme-chat',
    });
    expect(generated.warnings).toContain('claude_profile_uses_config_dir');
    expect(generated.warnings).toContain('protocol_needs_openai_bridge');
  });
});

describe('generateFlintModelConfig', () => {
  it('emits typed provider and model entries with 200K default and detected max metadata', () => {
    const generated = generateFlintModelConfig(CHANNEL, [
      ...MODELS,
      { id: 'acme-long', displayName: 'Acme Long', contextWindow: 1_050_000 },
    ]);
    const parsed = JSON.parse(generated.content) as Record<string, any>;

    expect(parsed.channel).toMatchObject({
      id: 'acme-gateway',
      protocol: 'openai-compatible',
      baseUrl: 'https://gateway.example.com/v1',
    });
    expect(parsed.models).toEqual([
      {
        name: 'Acme Chat',
        provider: 'openai',
        base_url: 'https://gateway.example.com/v1',
        model_name: 'acme-chat',
        context_window: 128000,
        enabled: true,
        category: 'chat',
        capabilities: ['text_chat'],
        metadata: {
          detected_max_context_window: 128000,
        },
      },
      {
        name: 'acme-reason',
        provider: 'openai',
        base_url: 'https://gateway.example.com/v1',
        model_name: 'acme-reason',
        context_window: 200000,
        enabled: true,
        category: 'chat',
        capabilities: ['text_chat'],
      },
      {
        name: 'Acme Long',
        provider: 'openai',
        base_url: 'https://gateway.example.com/v1',
        model_name: 'acme-long',
        context_window: 200000,
        enabled: true,
        category: 'chat',
        capabilities: ['text_chat'],
        metadata: {
          detected_max_context_window: 1050000,
        },
      },
    ]);
  });
});

describe('validateGeneratedConfig', () => {
  it('rejects duplicate TOML tables and malformed JSON', () => {
    expect(() => validateGeneratedConfig('toml', '[a]\nx = 1\n[a]\ny = 2')).toThrow(ConfigPatchError);
    expect(() => validateGeneratedConfig('json', '{')).toThrow(ConfigPatchError);
  });
});

describe('buildSyncPlan', () => {
  it('marks changed targets and shows a redacted preview', () => {
    const existing = JSON.stringify({ provider: { openai: { options: { timeout: 10 } } } });
    const plan = buildSyncPlan(
      CHANNEL,
      MODELS,
      ['opencode', 'claude-code'],
      [{ targetId: 'opencode', existingContent: existing }],
    );

    expect(plan.errors).toEqual([]);
    expect(plan.targets).toHaveLength(2);
    const opencode = plan.targets.find(target => target.targetId === 'opencode');
    const claude = plan.targets.find(target => target.targetId === 'claude-code');
    expect(opencode?.changed).toBe(true);
    expect(opencode?.filePath).toBe('~/.config/opencode/opencode.json');
    expect(claude?.filePath).toBe('~/.flint/acp-profiles/claude-code/acme-gateway/settings.json');
    for (const target of plan.targets) {
      expect(target.after).not.toContain(CHANNEL.apiKey);
      expect(target.diff).not.toContain(CHANNEL.apiKey);
      expectNoSecret(target.after);
    }
  });

  it('reports unchanged targets when the merged config already matches', () => {
    const generated = generateOpenCodeJson('', CHANNEL, MODELS);
    const plan = buildSyncPlan(
      CHANNEL,
      MODELS,
      ['opencode'],
      [{ targetId: 'opencode', existingContent: generated.content }],
    );

    expect(plan.errors).toEqual([]);
    expect(plan.targets[0].changed).toBe(false);
    expect(plan.targets[0].diff).toBe('');
  });

  it('reports a per-target error for malformed existing config', () => {
    const plan = buildSyncPlan(
      CHANNEL,
      MODELS,
      ['opencode', 'omp'],
      [
        { targetId: 'opencode', existingContent: '{ broken' },
        { targetId: 'omp', existingContent: 'providers: {}' },
      ],
    );

    expect(plan.targets.map(target => target.targetId)).toEqual(['omp']);
    expect(plan.errors).toEqual([
      expect.objectContaining({ targetId: 'opencode', code: 'json_parse_failed' }),
    ]);
  });

  it('rejects a plan with no selected models before reading any file', () => {
    const plan = buildSyncPlan(CHANNEL, [], ['flint'], []);
    expect(plan.targets).toEqual([]);
    expect(plan.errors).toEqual([
      expect.objectContaining({ targetId: 'flint', code: 'invalid_channel' }),
    ]);
  });
});

describe('resolveTargetFilePath', () => {
  it('returns null for the host-managed Flint target', () => {
    expect(resolveTargetFilePath('flint', CHANNEL)).toBeNull();
  });
});
