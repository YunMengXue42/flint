import { diffLines } from 'diff';
import { parseDocument } from 'yaml';

import {
  DETECTED_MAX_CONTEXT_METADATA_KEY,
  resolveDefaultModelContextWindow,
} from '@/shared/constants/modelContext';

import type {
  ChannelDraft,
  ChannelDraftErrors,
  ChannelProtocol,
  ConfigPatchErrorCode,
  ConfigWarningCode,
  RemoteModelInfo,
  SyncPlan,
  SyncTargetDefinition,
  SyncTargetFormat,
  SyncTargetId,
  SyncTargetPlan,
  SyncTargetPlanError,
  SyncTargetSnapshot,
} from './types';

const OPENAI_BASE = 'https://api.openai.com/v1';
const ANTHROPIC_BASE = 'https://api.anthropic.com';
const DEEPSEEK_BASE = 'https://api.deepseek.com/v1';
const GEMINI_BASE = 'https://generativelanguage.googleapis.com/v1beta';

export const DEFAULT_BASE_URL_BY_PROTOCOL: Record<ChannelProtocol, string> = {
  'openai-compatible': OPENAI_BASE,
  'anthropic-compatible': ANTHROPIC_BASE,
  deepseek: DEEPSEEK_BASE,
  gemini: GEMINI_BASE,
};

export const SYNC_TARGET_DEFINITIONS: readonly SyncTargetDefinition[] = [
  {
    id: 'flint',
    filePath: null,
    format: 'flint-config',
    strategy: 'flint-config',
    note: 'flint-managed',
  },
  {
    id: 'omp',
    filePath: '~/.omp/agent/models.yml',
    format: 'yaml',
    strategy: 'file-merge',
  },
  {
    id: 'codex',
    filePath: '~/.codex/config.toml',
    format: 'toml',
    strategy: 'file-merge',
    note: 'codex-env-key',
  },
  {
    id: 'opencode',
    filePath: '~/.config/opencode/opencode.json',
    format: 'json',
    strategy: 'file-merge',
  },
  {
    id: 'claude-code',
    filePath: '~/.flint/acp-profiles/claude-code/<channel>/settings.json',
    format: 'json',
    strategy: 'file-merge',
    note: 'claude-isolated',
  },
] as const;

const OMP_API_BY_PROTOCOL: Record<ChannelProtocol, string> = {
  'openai-compatible': 'openai-completions',
  'anthropic-compatible': 'anthropic-messages',
  deepseek: 'openai-completions',
  gemini: 'google-generative-ai',
};

const OPENCODE_NPM_BY_PROTOCOL: Record<ChannelProtocol, string> = {
  'openai-compatible': '@ai-sdk/openai-compatible',
  'anthropic-compatible': '@ai-sdk/anthropic',
  deepseek: '@ai-sdk/openai-compatible',
  gemini: '@ai-sdk/google',
};

const FLINT_PROVIDER_BY_PROTOCOL: Record<ChannelProtocol, string> = {
  'openai-compatible': 'openai',
  'anthropic-compatible': 'anthropic',
  deepseek: 'deepseek',
  gemini: 'gemini',
};

export interface GeneratedConfig {
  content: string;
  warnings: ConfigWarningCode[];
  addedModels: number;
  replacedProvider: boolean;
}

export class ConfigPatchError extends Error {
  readonly code: ConfigPatchErrorCode;

  constructor(code: ConfigPatchErrorCode, message: string) {
    super(message);
    this.name = 'ConfigPatchError';
    this.code = code;
  }
}

type JsonObject = Record<string, unknown>;

function isJsonObject(value: unknown): value is JsonObject {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function parseJsonObject(content: string, code: ConfigPatchErrorCode): JsonObject {
  if (!content.trim()) return {};
  let parsed: unknown;
  try {
    parsed = JSON.parse(content);
  } catch {
    throw new ConfigPatchError(code, 'Existing configuration is not valid JSON');
  }
  if (!isJsonObject(parsed)) {
    throw new ConfigPatchError(code, 'Existing configuration must be a JSON object');
  }
  return parsed;
}

function mergeJson(base: JsonObject, patch: JsonObject): JsonObject {
  const merged: JsonObject = { ...base };
  for (const [key, value] of Object.entries(patch)) {
    const current = merged[key];
    if (isJsonObject(current) && isJsonObject(value)) {
      merged[key] = mergeJson(current, value);
    } else {
      merged[key] = value;
    }
  }
  return merged;
}

function toJson(content: JsonObject): string {
  return `${JSON.stringify(content, null, 2)}\n`;
}

function escapeTomlString(value: string): string {
  return value
    .replace(/\\/g, '\\\\')
    .replace(/"/g, '\\"')
    .replace(/\r/g, '\\r')
    .replace(/\n/g, '\\n')
    .replace(/\t/g, '\\t');
}

function tomlString(value: string): string {
  return `"${escapeTomlString(value)}"`;
}

function isTomlTableHeader(line: string): boolean {
  const trimmed = line.trim();
  return trimmed.startsWith('[') && trimmed.endsWith(']');
}

function findTomlTable(
  lines: string[],
  tableName: string,
): { start: number; end: number } | null {
  const header = `[${tableName}]`;
  const start = lines.findIndex(line => line.trim() === header);
  if (start < 0) return null;
  let end = start + 1;
  while (end < lines.length && !isTomlTableHeader(lines[end])) end += 1;
  return { start, end };
}

function replaceTomlTable(lines: string[], tableName: string, block: string[]): string[] {
  const range = findTomlTable(lines, tableName);
  if (!range) {
    const next = [...lines];
    while (next.length > 0 && next[next.length - 1].trim() === '') next.pop();
    if (next.length > 0) next.push('');
    next.push(...block);
    return next;
  }
  const next = [...lines];
  next.splice(range.start, range.end - range.start, ...block);
  return next;
}

function stripTopLevelTomlKeys(lines: string[], keys: string[]): string[] {
  const keySet = new Set(keys);
  let inTable = false;
  return lines.filter(line => {
    if (isTomlTableHeader(line)) {
      inTable = true;
      return true;
    }
    if (inTable) return true;
    const match = line.match(/^\s*([A-Za-z0-9_-]+)\s*=/);
    return !match || !keySet.has(match[1]);
  });
}

function joinTomlLines(lines: string[]): string {
  const next = [...lines];
  while (next.length > 0 && next[next.length - 1].trim() === '') next.pop();
  return `${next.join('\n')}\n`;
}

function codexProviderId(channel: ChannelDraft): string {
  return channel.id.trim() || deriveProviderId(channel.name);
}

function normalizeExisting(content: string | null | undefined): string {
  return content ?? '';
}

function protocolWarnings(protocol: ChannelProtocol): ConfigWarningCode[] {
  return protocol === 'anthropic-compatible' || protocol === 'gemini'
    ? ['protocol_needs_openai_bridge']
    : [];
}

function modelContext(model: RemoteModelInfo): number | undefined {
  return typeof model.contextWindow === 'number' && model.contextWindow > 0
    ? Math.round(model.contextWindow)
    : undefined;
}

function ompModelEntry(model: RemoteModelInfo): JsonObject {
  const entry: JsonObject = { id: model.id };
  if (model.displayName?.trim()) entry.name = model.displayName.trim();
  const context = modelContext(model);
  if (context) entry.contextWindow = context;
  return entry;
}

export function generateOmpModelsYaml(
  existing: string,
  channel: ChannelDraft,
  models: RemoteModelInfo[],
): GeneratedConfig {
  const providerId = deriveProviderId(channel.name, channel.id);
  const doc = parseDocument(existing.trim() ? existing : '{}\n');
  if (doc.errors.length > 0) {
    throw new ConfigPatchError('yaml_parse_failed', 'Existing OMP configuration is not valid YAML');
  }

  const root = (doc.toJS() as unknown) ?? {};
  const existingProviders = isJsonObject(root) && isJsonObject(root.providers)
    ? root.providers
    : {};
  const existingProvider = isJsonObject(existingProviders[providerId])
    ? existingProviders[providerId] as JsonObject
    : {};

  const provider: JsonObject = {
    ...existingProvider,
    name: channel.name.trim(),
    baseUrl: normalizeBaseUrl(channel.baseUrl),
    apiKey: channel.apiKey.trim(),
    api: OMP_API_BY_PROTOCOL[channel.protocol],
    models: models.map(ompModelEntry),
  };

  doc.setIn(['providers', providerId], provider);
  return {
    content: String(doc),
    warnings: [],
    addedModels: models.length,
    replacedProvider: isJsonObject(existingProviders[providerId]),
  };
}

export function generateCodexToml(
  existing: string,
  channel: ChannelDraft,
  models: RemoteModelInfo[],
): GeneratedConfig {
  const providerId = codexProviderId(channel);
  const modelId = models[0]?.id ?? '';
  const envKey = `FLINT_${providerId.replace(/[^A-Za-z0-9]+/g, '_').toUpperCase()}_API_KEY`;
  const tableName = `model_providers.${providerId}`;

  let lines = existing.replace(/\r\n/g, '\n').replace(/\r/g, '\n').split('\n');
  lines = stripTopLevelTomlKeys(lines, ['model', 'model_provider']);

  const headerLines = [
    `model = ${tomlString(modelId)}`,
    `model_provider = ${tomlString(providerId)}`,
  ];
  const firstContent = lines.findIndex(line => line.trim() !== '');
  const insertAt = firstContent < 0 ? lines.length : firstContent;
  lines.splice(insertAt, 0, ...headerLines, '');

  const tableBlock = [
    `[${tableName}]`,
    `name = ${tomlString(channel.name.trim())}`,
    `base_url = ${tomlString(normalizeBaseUrl(channel.baseUrl))}`,
    'wire_api = "chat"',
    `env_key = ${tomlString(envKey)}`,
  ];
  lines = replaceTomlTable(lines, tableName, tableBlock);

  return {
    content: joinTomlLines(lines),
    warnings: ['codex_env_key_required', ...protocolWarnings(channel.protocol)],
    addedModels: models.length,
    replacedProvider: findTomlTable(existing.split('\n'), tableName) !== null,
  };
}

export function generateOpenCodeJson(
  existing: string,
  channel: ChannelDraft,
  models: RemoteModelInfo[],
): GeneratedConfig {
  const providerId = deriveProviderId(channel.name, channel.id);
  const root = parseJsonObject(existing, 'json_parse_failed');
  const existingProviders = isJsonObject(root.provider) ? root.provider : {};
  const existingEntry = isJsonObject(existingProviders[providerId])
    ? existingProviders[providerId] as JsonObject
    : {};

  const modelEntries: JsonObject = {};
  for (const model of models) {
    const entry: JsonObject = { name: model.displayName?.trim() || model.id };
    const context = modelContext(model);
    if (context) entry.limit = { context };
    modelEntries[model.id] = entry;
  }

  const provider: JsonObject = mergeJson(existingEntry, {
    npm: OPENCODE_NPM_BY_PROTOCOL[channel.protocol],
    name: channel.name.trim(),
    options: {
      baseURL: normalizeBaseUrl(channel.baseUrl),
      apiKey: channel.apiKey.trim(),
    },
    models: modelEntries,
  });

  const merged = mergeJson(root, {
    provider: {
      ...existingProviders,
      [providerId]: provider,
    },
  });

  return {
    content: toJson(merged),
    warnings: [],
    addedModels: models.length,
    replacedProvider: isJsonObject(existingProviders[providerId]),
  };
}

export function generateClaudeProfileJson(
  existing: string,
  channel: ChannelDraft,
  models: RemoteModelInfo[],
): GeneratedConfig {
  const root = parseJsonObject(existing, 'json_parse_failed');
  const modelId = models[0]?.id ?? '';
  const existingEnv = isJsonObject(root.env) ? root.env : {};

  const env: JsonObject = mergeJson(existingEnv, {
    ANTHROPIC_BASE_URL: normalizeBaseUrl(channel.baseUrl),
    ANTHROPIC_AUTH_TOKEN: channel.apiKey.trim(),
    ANTHROPIC_MODEL: modelId,
    ANTHROPIC_DEFAULT_OPUS_MODEL: modelId,
    ANTHROPIC_DEFAULT_SONNET_MODEL: modelId,
    ANTHROPIC_DEFAULT_HAIKU_MODEL: modelId,
  });

  const merged = mergeJson(root, { model: modelId, env });

  return {
    content: toJson(merged),
    warnings: [
      'claude_profile_uses_config_dir' as const,
      ...(channel.protocol === 'anthropic-compatible'
        ? []
        : (['protocol_needs_openai_bridge'] as const)),
    ],
    addedModels: models.length,
    replacedProvider: false,
  };
}

export function generateFlintModelConfig(
  channel: ChannelDraft,
  models: RemoteModelInfo[],
): GeneratedConfig {
  const providerId = deriveProviderId(channel.name, channel.id);
  const payload = {
    channel: {
      id: providerId,
      name: channel.name.trim(),
      protocol: channel.protocol,
      baseUrl: normalizeBaseUrl(channel.baseUrl),
      apiKey: channel.apiKey.trim(),
    },
    models: models.map(model => {
      const detectedMaxContext = modelContext(model);
      const contextWindow = resolveDefaultModelContextWindow(detectedMaxContext);
      return {
        name: model.displayName?.trim() || model.id,
        provider: FLINT_PROVIDER_BY_PROTOCOL[channel.protocol],
        base_url: normalizeBaseUrl(channel.baseUrl),
        model_name: model.id,
        context_window: contextWindow,
        enabled: true,
        category: 'chat',
        capabilities: ['text_chat'],
        ...(detectedMaxContext
          ? {
              metadata: {
                [DETECTED_MAX_CONTEXT_METADATA_KEY]: detectedMaxContext,
              },
            }
          : {}),
      };
    }),
  };

  return {
    content: toJson(payload),
    warnings: [],
    addedModels: models.length,
    replacedProvider: false,
  };
}

export function generateTargetConfig(
  targetId: SyncTargetId,
  existingContent: string | null,
  channel: ChannelDraft,
  models: RemoteModelInfo[],
): GeneratedConfig {
  const existing = normalizeExisting(existingContent);
  switch (targetId) {
    case 'flint':
      return generateFlintModelConfig(channel, models);
    case 'omp':
      return generateOmpModelsYaml(existing, channel, models);
    case 'codex':
      return generateCodexToml(existing, channel, models);
    case 'opencode':
      return generateOpenCodeJson(existing, channel, models);
    case 'claude-code':
      return generateClaudeProfileJson(existing, channel, models);
    default:
      throw new ConfigPatchError('invalid_target', `Unknown sync target: ${String(targetId)}`);
  }
}

export function validateGeneratedConfig(format: SyncTargetFormat, content: string): void {
  switch (format) {
    case 'yaml': {
      const doc = parseDocument(content);
      if (doc.errors.length > 0) {
        throw new ConfigPatchError('yaml_parse_failed', 'Generated YAML is invalid');
      }
      return;
    }
    case 'json':
    case 'flint-config': {
      try {
        JSON.parse(content);
      } catch {
        throw new ConfigPatchError('json_parse_failed', 'Generated JSON is invalid');
      }
      return;
    }
    case 'toml':
      validateToml(content);
      return;
    default:
      throw new ConfigPatchError('invalid_target', `Unknown config format: ${String(format)}`);
  }
}

function validateToml(content: string): void {
  const seenTables = new Set<string>();
  let currentTable: string | null = null;
  for (const rawLine of content.split('\n')) {
    const line = rawLine.trim();
    if (!line || line.startsWith('#')) continue;
    if (line.startsWith('[')) {
      if (!isTomlTableHeader(line)) {
        throw new ConfigPatchError('toml_parse_failed', 'Unterminated TOML table header');
      }
      if (line.startsWith('[[')) continue;
      if (seenTables.has(line)) {
        throw new ConfigPatchError('toml_parse_failed', `Duplicate TOML table ${line}`);
      }
      seenTables.add(line);
      currentTable = line;
      continue;
    }
    if (!line.includes('=')) {
      throw new ConfigPatchError(
        'toml_parse_failed',
        `TOML line outside a valid assignment${currentTable ? ` in ${currentTable}` : ''}`,
      );
    }
  }
}

export function normalizeBaseUrl(value: string): string {
  return value.trim().replace(/\/+$/, '');
}

export function isValidBaseUrl(value: string): boolean {
  const trimmed = value.trim();
  if (!trimmed) return false;
  let parsed: URL;
  try {
    parsed = new URL(trimmed);
  } catch {
    return false;
  }
  if (parsed.protocol !== 'https:' && parsed.protocol !== 'http:') return false;
  if (!parsed.hostname) return false;
  return !/\s/.test(trimmed);
}

export function deriveProviderId(name: string, explicitId?: string): string {
  const explicit = explicitId?.trim();
  if (explicit) return explicit;
  const slug = name
    .trim()
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, '-')
    .replace(/^-+|-+$/g, '');
  if (slug) return slug.slice(0, 48);
  const hash = Array.from(name.trim()).reduce(
    (total, char) => ((total << 5) - total + char.charCodeAt(0)) | 0,
    0,
  );
  return `channel-${Math.abs(hash).toString(36).slice(0, 6) || 'default'}`;
}

export function validateChannelDraft(
  draft: ChannelDraft,
  selectedTargetIds: SyncTargetId[],
  hasSelectedModel: boolean,
): ChannelDraftErrors {
  const errors: ChannelDraftErrors = {};
  if (!draft.name.trim()) errors.name = true;
  if (!draft.protocol) errors.protocol = true;
  if (!isValidBaseUrl(draft.baseUrl)) errors.baseUrl = true;
  const key = draft.apiKey.trim();
  if (!key || /\s/.test(key)) errors.apiKey = true;
  if (!hasSelectedModel) errors.models = true;
  if (selectedTargetIds.length === 0) errors.targets = true;
  return errors;
}

export function hasChannelDraftErrors(errors: ChannelDraftErrors): boolean {
  return Object.values(errors).some(Boolean);
}

export function createEmptyChannelDraft(protocol: ChannelProtocol = 'openai-compatible'): ChannelDraft {
  return {
    id: '',
    name: '',
    protocol,
    baseUrl: DEFAULT_BASE_URL_BY_PROTOCOL[protocol],
    apiKey: '',
  };
}

export function withProtocolDefaults(draft: ChannelDraft, protocol: ChannelProtocol): ChannelDraft {
  const previousDefault = DEFAULT_BASE_URL_BY_PROTOCOL[draft.protocol];
  const baseUrl = !draft.baseUrl.trim() || draft.baseUrl.trim() === previousDefault
    ? DEFAULT_BASE_URL_BY_PROTOCOL[protocol]
    : draft.baseUrl;
  return { ...draft, protocol, baseUrl };
}

export function maskSecret(secret: string): string {
  const trimmed = secret.trim();
  if (!trimmed) return '';
  if (trimmed.length <= 8) return '••••';
  return `${trimmed.slice(0, 2)}••••${trimmed.slice(-2)}`;
}

function escapeRegExp(value: string): string {
  return value.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
}

/**
 * Redacts secrets from generated and existing content before preview.
 * Existing provider keys must never reach the renderer.
 */
export function redactSecrets(content: string, knownSecrets: string[] = []): string {
  let redacted = content;
  for (const secret of knownSecrets) {
    const trimmed = secret.trim();
    if (!trimmed) continue;
    redacted = redacted.replace(new RegExp(escapeRegExp(trimmed), 'g'), maskSecret(trimmed));
  }

  redacted = redacted.replace(
    /((?:^|\n)\s*authorization\s*:\s*(?:(?:bearer|basic|token)\s+)?)\S+/gi,
    (_match, prefix: string) => `${prefix}••••`,
  );
  redacted = redacted.replace(
    /((?:"?(?:api[_-]?key|apiKey|auth[_-]?token|access[_-]?token|refresh[_-]?token|token|secret|password|authorization|experimental_bearer_token|ANTHROPIC_AUTH_TOKEN)"?\s*[:=]\s*))("[^"]*"|'[^']*'|[^\s,}#&]+)/gi,
    (match, prefix: string, value: string) => {
      const raw = value.replace(/^["']|["']$/g, '');
      if (!raw || raw.startsWith('$') || raw === '••••') return match;
      const quoted = value.startsWith('"') ? '"' : value.startsWith("'") ? "'" : '';
      return `${prefix}${quoted}${maskSecret(raw)}${quoted}`;
    },
  );
  redacted = redacted.replace(
    /([?&](?:key|api_key|token|access_token)=)[^&\s]+/gi,
    (_match, prefix: string) => `${prefix}••••`,
  );
  redacted = redacted.replace(
    /((?:Authorization:\s*Bearer|Bearer)\s+)\S+/gi,
    (_match, prefix: string) => `${prefix}••••`,
  );
  redacted = redacted.replace(/\b(sk-[A-Za-z0-9_-]{8,})\b/g, 'sk-••••');
  redacted = redacted.replace(/\b(ghp_[A-Za-z0-9]{20,})\b/g, 'ghp_••••');
  return redacted;
}

export function buildUnifiedDiff(before: string, after: string, maxLines = 160): string {
  if (before === after) return '';
  const parts = diffLines(before, after);
  const lines: string[] = [];
  for (const part of parts) {
    const prefix = part.added ? '+' : part.removed ? '-' : ' ';
    const body = part.value.replace(/\n$/, '');
    if (!body) continue;
    for (const line of body.split('\n')) {
      lines.push(`${prefix}${line}`);
      if (lines.length >= maxLines) {
        lines.push('…');
        return lines.join('\n');
      }
    }
  }
  return lines.join('\n');
}

export function buildSyncPlan(
  channel: ChannelDraft,
  models: RemoteModelInfo[],
  targetIds: SyncTargetId[],
  snapshots: SyncTargetSnapshot[],
): SyncPlan {
  const snapshotByTarget = new Map(snapshots.map(snapshot => [snapshot.targetId, snapshot]));
  const targets: SyncTargetPlan[] = [];
  const errors: SyncTargetPlanError[] = [];

  for (const targetId of targetIds) {
    const target = SYNC_TARGET_DEFINITIONS.find(candidate => candidate.id === targetId);
    if (!target) {
      errors.push({ targetId, code: 'invalid_target', message: `Unknown sync target: ${targetId}` });
      continue;
    }
    if (models.length === 0) {
      errors.push({ targetId, code: 'invalid_channel', message: 'Select at least one model' });
      continue;
    }

    const snapshot = snapshotByTarget.get(targetId);
    const existing = snapshot?.existingContent ?? null;
    try {
      const generated = generateTargetConfig(targetId, existing, channel, models);
      validateGeneratedConfig(target.format, generated.content);
      const before = redactSecrets(existing ?? '', [channel.apiKey]);
      const after = redactSecrets(generated.content, [channel.apiKey]);
      targets.push({
        targetId,
        filePath: resolveTargetFilePath(targetId, channel),
        format: target.format,
        strategy: target.strategy,
        changed: normalizeExisting(existing) !== generated.content,
        before,
        after,
        diff: buildUnifiedDiff(before, after),
        warnings: generated.warnings,
        addedModels: generated.addedModels,
        replacedProvider: generated.replacedProvider,
      });
    } catch (error) {
      const patchError = error instanceof ConfigPatchError
        ? error
        : new ConfigPatchError('invalid_target', 'Configuration patch failed');
      errors.push({
        targetId,
        code: patchError.code,
        message: patchError.message,
      });
    }
  }

  return {
    channelId: deriveProviderId(channel.name, channel.id),
    protocol: channel.protocol,
    models,
    targets,
    errors,
  };
}

export function resolveTargetFilePath(targetId: SyncTargetId, channel: ChannelDraft): string | null {
  const definition = SYNC_TARGET_DEFINITIONS.find(target => target.id === targetId);
  if (!definition || !definition.filePath) return null;
  if (targetId === 'claude-code') {
    return definition.filePath.replace('<channel>', deriveProviderId(channel.name, channel.id));
  }
  return definition.filePath;
}

export function targetUsesFile(targetId: SyncTargetId): boolean {
  const definition = SYNC_TARGET_DEFINITIONS.find(target => target.id === targetId);
  return definition?.strategy === 'file-merge';
}
