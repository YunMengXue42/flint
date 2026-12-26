import { daemonSdk } from '@/daemon-sdk';
import type { WorkspaceScopeInput } from '@/domains/stores/orchestrationStore';

export type InstallLevel = 'user' | 'project';
export type MarketBoard = 'hot' | 'featured' | 'stars' | 'relevance';

export interface SkillReceipt {
  key: string; level: InstallLevel; name: string; sourceSlot: string; sourceLabel?: string;
  isBuiltin: boolean; installationId?: string; installationSource?: string; importOrigin?: { importId: string };
}
export interface Inventory { skills: SkillReceipt[]; safeRemoval: boolean }

export interface MarketGuide {
  oneLiner?: string;
  whenToUse?: string[];
  highlights?: string[];
  quickStart?: string[];
  samplePrompt?: string;
}

export interface MarketItem {
  installId: string;
  name: string;
  source: string;
  description: string;
  marketName?: string;
  sourceId?: string;
  url?: string;
  installs?: number;
  oneLiner?: string;
  summaryZh?: string;
  author?: string;
  repo?: string;
  stars?: number;
  featured?: boolean;
  globalRank?: number;
  categoryRank?: number;
  featuredRank?: number;
  rankTier?: string;
  primaryCategory?: string;
  primaryCategoryName?: string;
  subCategoryName?: string;
  useCaseTags?: string[];
  installCmd?: string;
  boardRank?: number;
}

export interface MarketCategory {
  code: string;
  name: string;
  enName?: string;
  icon?: string;
  color?: string;
  desc?: string;
  count: number;
  featuredCount?: number;
  staticCount?: number;
}

export interface MarketHotTag {
  tag: string;
  count: number;
}

export interface MarketCategoriesResponse {
  version?: string;
  stats?: {
    total?: number;
    featured?: number;
    primaryCategories?: number;
    subCategories?: number;
    staticPages?: number;
  };
  categories: MarketCategory[];
  hotTags: MarketHotTag[];
}

export interface MarketSkillDetail {
  slug: string;
  displayName: string;
  author?: string;
  repo?: string;
  branch?: string;
  skillPath?: string;
  stars?: number;
  featured?: boolean;
  globalRank?: number;
  categoryRank?: number;
  featuredRank?: number | null;
  primaryCategory?: string;
  primaryCategoryName?: string;
  subCategoryName?: string;
  useCaseTags?: string[];
  oneLiner?: string;
  summaryZh?: string;
  summaryEn?: string;
  guide?: MarketGuide;
  installCmd?: string;
  detailUrl?: string;
  githubUrl?: string;
  relatedSkills?: Array<{
    slug: string;
    displayName: string;
    author?: string;
    stars?: number;
    categoryRank?: number;
    primaryCategoryName?: string;
    oneLiner?: string;
  }>;
}

export interface MarketCollection {
  id: string;
  name: string;
  badge?: string;
  color?: string;
  desc?: string;
  count: number;
  skills: Array<{
    slug: string;
    displayName: string;
    oneLiner?: string;
    summaryZh?: string;
    author?: string;
    repo?: string;
    stars?: number;
    featured?: boolean;
    globalRank?: number;
    categoryRank?: number;
    primaryCategory?: string;
    primaryCategoryName?: string;
    useCaseTags?: string[];
    detailUrl?: string;
    installCmd?: string;
  }>;
}

export interface MarketCollectionsResponse {
  version?: string;
  collections: MarketCollection[];
}

export interface MarketResults {
  skills: MarketItem[];
  sourceErrors: string[];
  total?: number;
  page?: number;
  hasMore?: boolean;
}
export interface SearchMarketOptions {
  signal?: AbortSignal;
  sourceId?: string;
  category?: string;
  sort?: MarketBoard;
  tag?: string;
  featured?: boolean;
  page?: number;
}

function scopeArgs(scope: WorkspaceScopeInput) {
  return {
    ...(scope.workspacePath ? { workspacePath: scope.workspacePath } : {}),
    ...(scope.workspaceId ? { workspaceId: scope.workspaceId } : {}),
  };
}
export async function readInventory(scope: WorkspaceScopeInput, signal?: AbortSignal): Promise<Inventory> {
  const res = await daemonSdk.rpc.invoke<{ skills: SkillReceipt[]; importOperationsVersion?: number } | SkillReceipt[]>(
    'get_skill_configs', { request: { ...scopeArgs(scope), includeDiagnostics: true } }, { idempotent: true, signal });
  const skills = Array.isArray(res) ? res : res?.skills;
  if (!Array.isArray(skills) || !skills.every(s => typeof s?.key === 'string')) throw new Error('安装清单无效');
  return { skills, safeRemoval: !Array.isArray(res) && (res.importOperationsVersion ?? 0) >= 3 };
}

export async function searchMarket(
  query: string,
  options?: AbortSignal | SearchMarketOptions,
): Promise<MarketResults> {
  const signal = options instanceof AbortSignal ? options : options?.signal;
  const opts: SearchMarketOptions = options instanceof AbortSignal ? {} : (options ?? {});
  const sourceId = opts.sourceId?.trim() || undefined;
  const category = opts.category?.trim();
  const tag = opts.tag?.trim();
  const sort = opts.sort;
  const featured = opts.featured;
  const page = opts.page;
  const trimmed = query.trim();

  const request: Record<string, unknown> = {
    query: trimmed,
    limit: 36,
    includeDiagnostics: true,
    ...(sourceId ? { sourceId } : {}),
    ...(category && category !== 'all' ? { category } : {}),
    ...(tag ? { tag } : {}),
    ...(sort && sort !== 'hot' ? { sort } : {}),
    ...(featured ? { featured: true } : {}),
    ...(typeof page === 'number' && page > 0 ? { page } : {}),
  };

  const results = await daemonSdk.rpc.invoke<MarketResults>(
    trimmed ? 'search_skill_market' : 'list_skill_market',
    { request },
    { idempotent: true, timeoutTier: 'heavy', signal },
  );
  if (!Array.isArray(results?.skills) || !results.skills.every(s => typeof s?.installId === 'string' && typeof s.name === 'string') ||
      !Array.isArray(results.sourceErrors) || !results.sourceErrors.every(s => typeof s === 'string')) {
    throw new Error('市场返回了无效的搜索结果');
  }
  return results;
}

export async function fetchMarketCategories(sourceId?: string, signal?: AbortSignal): Promise<MarketCategoriesResponse | null> {
  try {
    const res = await daemonSdk.rpc.invoke<MarketCategoriesResponse>(
      'get_skill_market_categories',
      { request: sourceId ? { sourceId } : {} },
      { idempotent: true, timeoutTier: 'heavy', signal },
    );
    if (!res || !Array.isArray(res.categories)) return null;
    return {
      ...res,
      hotTags: Array.isArray(res.hotTags) ? res.hotTags : [],
    };
  } catch {
    return null;
  }
}

export async function fetchMarketCollections(sourceId?: string, signal?: AbortSignal): Promise<MarketCollectionsResponse | null> {
  try {
    const res = await daemonSdk.rpc.invoke<MarketCollectionsResponse>(
      'get_skill_market_collections',
      { request: sourceId ? { sourceId } : {} },
      { idempotent: true, timeoutTier: 'heavy', signal },
    );
    if (!res || !Array.isArray(res.collections)) return null;
    return res;
  } catch {
    return null;
  }
}

const FAVORITES_STORAGE_KEY = 'flint.skillMarket.favorites.v1';

export function readFavoriteSkillItems(): MarketItem[] {
  try {
    const raw = window.localStorage?.getItem(FAVORITES_STORAGE_KEY);
    if (!raw) return [];
    const parsed = JSON.parse(raw);
    return Array.isArray(parsed)
      ? parsed.filter((x): x is MarketItem => !!x && typeof x.installId === 'string' && typeof x.name === 'string')
      : [];
  } catch {
    return [];
  }
}

export function writeFavoriteSkillItems(items: MarketItem[]): void {
  try {
    window.localStorage?.setItem(FAVORITES_STORAGE_KEY, JSON.stringify(items.slice(0, 120)));
  } catch {
    // Ignore storage quota or private-mode errors
  }
}

export async function fetchMarketDetail(installId: string, signal?: AbortSignal): Promise<MarketSkillDetail | null> {
  if (!installId.startsWith('skillhub:')) return null;
  try {
    const res = await daemonSdk.rpc.invoke<MarketSkillDetail>(
      'get_skill_market_detail',
      { request: { installId } },
      { idempotent: true, timeoutTier: 'heavy', signal },
    );
    return res && typeof res === 'object' ? res : null;
  } catch {
    return null;
  }
}

export function formatStars(n?: number): string {
  const num = Number(n ?? 0);
  if (num >= 1_000_000) return `${(num / 1_000_000).toFixed(1).replace(/\.0$/, '')}M`;
  if (num >= 1_000) return `${(num / 1_000).toFixed(1).replace(/\.0$/, '')}k`;
  return String(num);
}

export function safeMarketUrl(raw?: string): string | null {
  const trimmed = raw?.trim();
  if (!trimmed) return null;
  try {
    const parsed = new URL(trimmed);
    return parsed.protocol === 'https:' || parsed.protocol === 'http:' ? parsed.toString() : null;
  } catch {
    return null;
  }
}
export const qualifiedId = (id: string) => /^(?:skillhub|skills-sh):[^#]+#.+$/.test(id);
export function canRemove(row: SkillReceipt | undefined, safeRemoval: boolean): row is SkillReceipt {
  return !!row && safeRemoval && row.isBuiltin === false && row.sourceSlot === 'openbitfun' &&
    !!(row.installationId || row.importOrigin?.importId);
}
export async function installSkill(item: MarketItem, level: InstallLevel, scope: WorkspaceScopeInput) {
  if (!qualifiedId(item.installId)) throw new Error('缺少可验证的市场来源，不能安装');
  if (level === 'project' && !(scope.workspaceId || scope.workspacePath)) throw new Error('未选择目标项目');
  const receipt = await daemonSdk.rpc.invoke<{ package: string; level: string; installedSkills: string[] }>('download_skill_market',
    { request: { packageId: item.installId, level, ...(level === 'project' ? scopeArgs(scope) : {}) } }, { timeoutTier: 'long' });
  if (receipt?.package !== item.installId || receipt.level !== level || !Array.isArray(receipt.installedSkills) ||
      !receipt.installedSkills.length) throw new Error('未收到目标技能的安装回执，请刷新清单核实');
}
export async function removeSkill(target: SkillReceipt, scope: WorkspaceScopeInput) {
  // Do not let an old confirmation remove a replacement with the same display key.
  const latest = await readInventory(scope);
  const row = latest.skills.find(s => s.key === target.key);
  if (!canRemove(row, latest.safeRemoval) || row.level !== target.level || row.installationId !== target.installationId ||
      row.importOrigin?.importId !== target.importOrigin?.importId) throw new Error('安装来源已变化，请刷新后重新审阅');
  await daemonSdk.rpc.invoke('delete_skill', { request: { ...scopeArgs(scope), skillKey: row.key,
    ...(row.importOrigin ? { expectedImportId: row.importOrigin.importId } : {}) } }, { timeoutTier: 'heavy' });
}
