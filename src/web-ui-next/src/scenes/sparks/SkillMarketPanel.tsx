import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import {
  Bookmark,
  BookOpen,
  Check,
  Copy,
  ExternalLink,
  Flame,
  Package,
  RefreshCw,
  Search,
  Sparkles,
  Star,
  X,
} from 'lucide-react';
import type { WorkspaceScopeInput } from '@/domains/stores/orchestrationStore';
import {
  Badge,
  Button,
  Card,
  Dialog,
  DialogContent,
  DialogDescription,
  DialogTitle,
  Input,
  NativeSelect,
  Progress,
  ToggleGroup,
  ToggleGroupItem,
} from '@/ui';
import {
  fetchMarketCategories,
  fetchMarketCollections,
  fetchMarketDetail,
  formatStars,
  installSkill,
  qualifiedId,
  readFavoriteSkillItems,
  safeMarketUrl,
  searchMarket,
  writeFavoriteSkillItems,
  type InstallLevel,
  type Inventory,
  type MarketBoard,
  type MarketCategoriesResponse,
  type MarketCollection,
  type MarketItem,
  type MarketResults,
  type MarketSkillDetail,
} from './skillMarket';

interface Props {
  scope: WorkspaceScopeInput;
  inventory: Inventory | null;
  onChanged: () => Promise<void>;
}

const ALL_SOURCES = '__all__';
const ALL_CATEGORIES = 'all';
const HOT_TERMS = ['前端', 'PPT', '翻译', '爬虫', '代码审查', '数据库'];
const SEARCH_DEBOUNCE_MS = 320;

const BOARD_OPTIONS: Array<{ id: MarketBoard; label: string; icon: typeof Flame }> = [
  { id: 'hot', label: '综合热榜', icon: Flame },
  { id: 'featured', label: '官方精选', icon: Sparkles },
  { id: 'stars', label: '星标人气', icon: Star },
];

function itemSourceKey(item: MarketItem): string {
  return item.sourceId?.trim() || item.marketName?.trim() || item.source;
}

function itemSourceLabel(item: MarketItem): string {
  return item.marketName?.trim() || item.source;
}

function rankBadgeClass(rank: number): string {
  if (rank === 1) {
    return 'border-amber-500/45 bg-amber-500/15 text-amber-700 dark:border-amber-400/60 dark:bg-amber-400/15 dark:text-amber-300';
  }
  if (rank === 2) {
    return 'border-slate-400/50 bg-slate-500/10 text-slate-700 dark:border-slate-300/50 dark:bg-slate-300/15 dark:text-slate-200';
  }
  if (rank === 3) {
    return 'border-orange-500/45 bg-orange-500/15 text-orange-700 dark:border-orange-400/50 dark:bg-orange-400/15 dark:text-orange-300';
  }
  if (rank <= 10) {
    return 'border-primary/40 bg-primary/10 text-primary';
  }
  return 'border-border bg-surface-elevated text-text-muted';
}

function renderInlineCodeText(raw: string) {
  const parts = raw.split(/(`[^`]+`)/g);
  return parts.map((part, idx) =>
    part.startsWith('`') && part.endsWith('`') && part.length > 2 ? (
      <code
        key={idx}
        className="rounded bg-surface-elevated px-1 py-0.5 font-mono text-[11px] text-primary"
      >
        {part.slice(1, -1)}
      </code>
    ) : (
      <span key={idx}>{part}</span>
    ),
  );
}

function baseInstallIdOf(item: MarketItem): string | null {
  const idx = item.installId.indexOf('#');
  return idx > 0 ? item.installId.slice(0, idx + 1) : null;
}

function collectionSkillToMarketItem(
  skill: MarketCollection['skills'][number],
  skillhubPrefix: string,
  marketName: string,
  sourceId?: string,
): MarketItem {
  const baseUrl = skillhubPrefix.replace(/^skillhub:/, '').replace(/#$/, '');
  return {
    installId: `${skillhubPrefix}${skill.slug}`,
    name: skill.displayName,
    source: baseUrl,
    description: skill.oneLiner || skill.summaryZh || skill.displayName,
    oneLiner: skill.oneLiner,
    summaryZh: skill.summaryZh,
    author: skill.author,
    repo: skill.repo,
    stars: skill.stars,
    featured: skill.featured,
    globalRank: skill.globalRank,
    categoryRank: skill.categoryRank,
    primaryCategory: skill.primaryCategory,
    primaryCategoryName: skill.primaryCategoryName,
    useCaseTags: skill.useCaseTags,
    installCmd: skill.installCmd,
    url: skill.detailUrl,
    marketName,
    sourceId,
  };
}

export function SkillMarketPanel({ scope, inventory, onChanged }: Props) {
  const [query, setQuery] = useState('');
  const [submittedQuery, setSubmittedQuery] = useState('');
  const [board, setBoard] = useState<MarketBoard>('hot');
  const [featuredOnly, setFeaturedOnly] = useState(false);
  const [category, setCategory] = useState<string>(ALL_CATEGORIES);
  const [tag, setTag] = useState<string>('');
  const [favoritesOnly, setFavoritesOnly] = useState(false);
  const [favorites, setFavorites] = useState<MarketItem[]>(() => readFavoriteSkillItems());
  const [categoriesMeta, setCategoriesMeta] = useState<MarketCategoriesResponse | null>(null);
  const [collections, setCollections] = useState<MarketCollection[]>([]);
  const [activeCollection, setActiveCollection] = useState<MarketCollection | null>(null);
  const [batchInstalling, setBatchInstalling] = useState(false);
  const [results, setResults] = useState<MarketResults | null>(null);
  const [loadingMore, setLoadingMore] = useState(false);
  const [selectedSource, setSelectedSource] = useState<string>(ALL_SOURCES);
  const [searching, setSearching] = useState(false);
  const [level, setLevel] = useState<InstallLevel>('user');
  const [installing, setInstalling] = useState('');
  const [notice, setNotice] = useState('');
  const [error, setError] = useState('');
  const [uncertain, setUncertain] = useState('');
  const [activeItem, setActiveItem] = useState<MarketItem | null>(null);
  const [activeDetail, setActiveDetail] = useState<MarketSkillDetail | null>(null);
  const [detailLoading, setDetailLoading] = useState(false);
  const [detailError, setDetailError] = useState('');
  const [copiedKey, setCopiedKey] = useState('');
  const request = useRef<AbortController | null>(null);
  const detailReq = useRef<AbortController | null>(null);
  const debounceTimer = useRef<number | null>(null);
  const metaFetchInFlight = useRef(false);
  const collectionsFetchInFlight = useRef(false);
  const firstMountRef = useRef(true);
  const alive = useRef(true);

  const loadSkillhubMetadata = useCallback(
    (force = false, signal?: AbortSignal) => {
      if ((force || !categoriesMeta) && !metaFetchInFlight.current) {
        metaFetchInFlight.current = true;
        void fetchMarketCategories(undefined, signal)
          .then(meta => {
            if (meta && alive.current) setCategoriesMeta(meta);
          })
          .finally(() => {
            metaFetchInFlight.current = false;
          });
      }
      if ((force || collections.length === 0) && !collectionsFetchInFlight.current) {
        collectionsFetchInFlight.current = true;
        void fetchMarketCollections(undefined, signal)
          .then(res => {
            if (res && alive.current && Array.isArray(res.collections)) {
              setCollections(res.collections);
            }
          })
          .finally(() => {
            collectionsFetchInFlight.current = false;
          });
      }
    },
    [categoriesMeta, collections.length],
  );

  const runSearch = useCallback(
    async (
      nextQuery: string,
      opts?: {
        nextBoard?: MarketBoard;
        nextCat?: string;
        nextTag?: string;
        nextFeatured?: boolean;
        nextPage?: number;
        append?: boolean;
        retryMeta?: boolean;
      },
    ) => {
      const targetBoard = opts?.nextBoard ?? board;
      const targetCat = opts?.nextCat ?? category;
      const targetTag = opts?.nextTag ?? tag;
      const targetFeatured = opts?.nextFeatured ?? (featuredOnly || targetBoard === 'featured');
      const targetPage = opts?.nextPage ?? 0;
      const append = opts?.append === true;

      request.current?.abort();
      const controller = new AbortController();
      request.current = controller;
      if (append) setLoadingMore(true);
      else setSearching(true);
      setError('');

      const trimmed = nextQuery.trim();
      try {
        const rows = await searchMarket(nextQuery, {
          signal: controller.signal,
          category: targetCat,
          sort: targetBoard,
          tag: targetTag,
          featured: targetFeatured ? true : undefined,
          page: targetPage > 0 ? targetPage : undefined,
        });
        if (!controller.signal.aborted) {
          setSubmittedQuery(trimmed);
          setResults(prev => {
            if (!append || !prev) return rows;
            const seen = new Set(prev.skills.map(s => s.installId));
            const extra = rows.skills.filter(s => !seen.has(s.installId));
            return {
              ...rows,
              skills: [...prev.skills, ...extra],
              sourceErrors: rows.sourceErrors,
            };
          });
          if (rows.skills.some(s => s.installId.startsWith('skillhub:'))) {
            loadSkillhubMetadata(opts?.retryMeta === true, controller.signal);
          }
        }
      } catch (err) {
        if (!controller.signal.aborted) {
          if (!append) setResults(null);
          setError(String(err));
        }
      } finally {
        if (!controller.signal.aborted) {
          setSearching(false);
          setLoadingMore(false);
        }
      }
    },
    [board, category, featuredOnly, loadSkillhubMetadata, tag],
  );

  useEffect(() => {
    alive.current = true;
    void runSearch('', { nextBoard: 'hot', nextCat: ALL_CATEGORIES, nextTag: '', nextFeatured: false });
    return () => {
      alive.current = false;
      if (debounceTimer.current !== null) window.clearTimeout(debounceTimer.current);
      request.current?.abort();
      detailReq.current?.abort();
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  // Debounced live search when user types (skips initial mount)
  useEffect(() => {
    if (firstMountRef.current) {
      firstMountRef.current = false;
      return;
    }
    if (favoritesOnly) return;
    if (debounceTimer.current !== null) window.clearTimeout(debounceTimer.current);
    const trimmed = query.trim();
    if (trimmed === submittedQuery) return;
    debounceTimer.current = window.setTimeout(() => {
      void runSearch(query);
    }, SEARCH_DEBOUNCE_MS);
    return () => {
      if (debounceTimer.current !== null) window.clearTimeout(debounceTimer.current);
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [query, favoritesOnly]);

  const openDetail = useCallback(async (item: MarketItem) => {
    setActiveItem(item);
    setActiveDetail(null);
    setDetailError('');
    detailReq.current?.abort();
    if (!item.installId.startsWith('skillhub:')) {
      setDetailLoading(false);
      return;
    }
    const controller = new AbortController();
    detailReq.current = controller;
    setDetailLoading(true);
    try {
      const detail = await fetchMarketDetail(item.installId, controller.signal);
      if (!controller.signal.aborted) {
        if (detail) setActiveDetail(detail);
        else setDetailError('完整使用指南暂时无法加载，可稍后重试或点击「网页完整详情」。');
      }
    } finally {
      if (!controller.signal.aborted) {
        setDetailLoading(false);
      }
    }
  }, []);

  const closeDetail = useCallback(() => {
    detailReq.current?.abort();
    setActiveItem(null);
    setActiveDetail(null);
    setDetailError('');
    setDetailLoading(false);
  }, []);

  const copyText = useCallback((key: string, text: string) => {
    if (!text) return;
    void navigator.clipboard?.writeText(text).catch(() => undefined);
    setCopiedKey(key);
    window.setTimeout(() => {
      setCopiedKey(prev => (prev === key ? '' : prev));
    }, 1800);
  }, []);

  const toggleFavorite = useCallback((item: MarketItem) => {
    setFavorites(prev => {
      const exists = prev.some(x => x.installId === item.installId);
      const next = exists ? prev.filter(x => x.installId !== item.installId) : [item, ...prev];
      writeFavoriteSkillItems(next);
      return next;
    });
  }, []);

  const favoriteIds = useMemo(() => new Set(favorites.map(f => f.installId)), [favorites]);

  const availableSources = useMemo(() => {
    if (!results?.skills.length) return [];
    const seen = new Map<string, string>();
    for (const item of results.skills) {
      const key = itemSourceKey(item);
      if (!seen.has(key)) {
        seen.set(key, itemSourceLabel(item));
      }
    }
    return [...seen.entries()].map(([key, label]) => ({ key, label }));
  }, [results]);

  const activeSource = useMemo(() => {
    if (selectedSource === ALL_SOURCES) return ALL_SOURCES;
    return availableSources.some(src => src.key === selectedSource) ? selectedSource : ALL_SOURCES;
  }, [availableSources, selectedSource]);

  const skillhubAnchor = useMemo(
    () => results?.skills.find(s => s.installId.startsWith('skillhub:')) ?? null,
    [results],
  );

  const activeSourceIsSkillhub = useMemo(() => {
    if (activeSource === ALL_SOURCES) return true;
    const match = results?.skills.find(s => itemSourceKey(s) === activeSource);
    return !match || match.installId.startsWith('skillhub:');
  }, [activeSource, results]);

  const visibleSkills = useMemo(() => {
    if (favoritesOnly) {
      const q = query.trim().toLowerCase();
      return favorites.filter(item => {
        if (category !== ALL_CATEGORIES && item.primaryCategory && item.primaryCategory !== category) {
          return false;
        }
        if (tag && item.useCaseTags && !item.useCaseTags.includes(tag)) {
          return false;
        }
        if (!q) return true;
        return (
          item.name.toLowerCase().includes(q) ||
          (item.oneLiner ?? '').toLowerCase().includes(q) ||
          item.description.toLowerCase().includes(q) ||
          (item.author ?? '').toLowerCase().includes(q)
        );
      });
    }
    if (!results) return [];
    if (activeSource === ALL_SOURCES) return results.skills;
    return results.skills.filter(item => itemSourceKey(item) === activeSource);
  }, [activeSource, category, favorites, favoritesOnly, query, results, tag]);

  const isInstalledAt = useCallback(
    (item: MarketItem, targetLevel: InstallLevel) =>
      inventory?.skills.some(s => s.level === targetLevel && s.installationId === item.installId) ?? false,
    [inventory],
  );

  const isInstalled = (item: MarketItem) => isInstalledAt(item, level);
  const otherLevel: InstallLevel = level === 'user' ? 'project' : 'user';

  const install = async (item: MarketItem, refreshAfter = true): Promise<boolean> => {
    setInstalling(item.installId);
    setError('');
    setNotice('');
    let acknowledged = false;
    try {
      await installSkill(item, level, scope);
      if (!alive.current) return false;
      acknowledged = true;
      setNotice('安装回执已收到：' + item.name);
      if (refreshAfter) await onChanged();
      return true;
    } catch (err) {
      if (!alive.current) return false;
      if (acknowledged) setError('安装已被确认，但清单刷新失败：' + String(err));
      else if (/time.?out|timed out|超时/i.test(String(err))) {
        setUncertain(item.installId);
        setError('等待安装回执超时，后台可能仍在处理。请先刷新安装清单，不要重复提交。');
      } else setError(String(err));
      return false;
    } finally {
      if (alive.current) setInstalling('');
    }
  };

  const installCollectionMissing = async (col: MarketCollection) => {
    if (!skillhubAnchor || !inventory) return;
    const prefix = baseInstallIdOf(skillhubAnchor);
    if (!prefix) return;
    const targets = col.skills
      .map(s =>
        collectionSkillToMarketItem(
          s,
          prefix,
          itemSourceLabel(skillhubAnchor),
          skillhubAnchor.sourceId,
        ),
      )
      .filter(it => !isInstalledAt(it, level) && qualifiedId(it.installId));
    if (!targets.length) return;
    setBatchInstalling(true);
    setError('');
    let okCount = 0;
    try {
      for (const it of targets) {
        if (!alive.current) break;
        const ok = await install(it, false);
        if (!ok) break;
        okCount += 1;
      }
      if (alive.current && okCount > 0) {
        await onChanged();
        setNotice(`已完成合集「${col.name}」安装：成功 ${okCount} / ${targets.length}`);
      }
    } finally {
      if (alive.current) setBatchInstalling(false);
    }
  };

  const resetAllFilters = () => {
    setQuery('');
    setSubmittedQuery('');
    setBoard('hot');
    setFeaturedOnly(false);
    setCategory(ALL_CATEGORIES);
    setTag('');
    setFavoritesOnly(false);
    setSelectedSource(ALL_SOURCES);
    void runSearch('', { nextBoard: 'hot', nextCat: ALL_CATEGORIES, nextTag: '', nextFeatured: false });
  };

  const totalCount = categoriesMeta?.stats?.total;
  const featuredCount = categoriesMeta?.stats?.featured;
  const hasActiveFilter =
    Boolean(query.trim()) ||
    category !== ALL_CATEGORIES ||
    Boolean(tag) ||
    featuredOnly ||
    board === 'featured' ||
    favoritesOnly;
  const isSearchMode = Boolean(submittedQuery.trim());
  const showCollectionsStrip =
    !hasActiveFilter &&
    board === 'hot' &&
    activeSourceIsSkillhub &&
    collections.length > 0 &&
    Boolean(skillhubAnchor);
  const currentCategoryLabel =
    category === ALL_CATEGORIES
      ? ''
      : categoriesMeta?.categories.find(c => c.code === category)?.name ?? category;

  const openRelated = (rel: NonNullable<MarketSkillDetail['relatedSkills']>[number]) => {
    if (!activeItem) return;
    const prefix = baseInstallIdOf(activeItem);
    if (!prefix) return;
    const synthetic: MarketItem = {
      installId: `${prefix}${rel.slug}`,
      name: rel.displayName,
      source: activeItem.source,
      description: rel.oneLiner ?? '',
      oneLiner: rel.oneLiner,
      author: rel.author,
      stars: rel.stars,
      categoryRank: rel.categoryRank,
      primaryCategoryName: rel.primaryCategoryName,
      marketName: activeItem.marketName,
      sourceId: activeItem.sourceId,
    };
    void openDetail(synthetic);
  };

  const canLoadMore = !favoritesOnly && Boolean(results?.hasMore) && activeSource === ALL_SOURCES;
  const activeInstalled = activeItem ? isInstalled(activeItem) : false;
  const activeFav = activeItem ? favoriteIds.has(activeItem.installId) : false;

  return (
    <Card render={<section />} variant="outlined" className="space-y-3 p-4">
      {/* Header */}
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="flex flex-wrap items-center gap-2">
          <h2 className="text-sm font-semibold">技能市场</h2>
          {totalCount ? (
            <Badge className="text-[11px] tabular-nums">
              {totalCount.toLocaleString()} 技能 · 10 大分类
            </Badge>
          ) : null}
        </div>
        <Button
          type="button"
          size="sm"
          variant="ghost"
          disabled={searching || loadingMore || !!installing || batchInstalling}
          onClick={() => void runSearch(query, { retryMeta: true })}
          aria-label="刷新技能市场"
        >
          <RefreshCw className={`h-3.5 w-3.5 ${searching ? 'animate-spin' : ''}`} />
          刷新
        </Button>
      </div>

      {/* Row 1: Board Tabs + Favorites + Independent Featured Toggle + Sources */}
      <div className="flex flex-wrap items-center gap-2">
        <ToggleGroup
          aria-label="排行榜维度"
          value={[favoritesOnly ? '__fav__' : board]}
          className="flex-wrap"
          onValueChange={([next]) => {
            if (!next) return;
            if (next === '__fav__') {
              setFavoritesOnly(true);
              return;
            }
            const b = next as MarketBoard;
            setFavoritesOnly(false);
            setBoard(b);
            const nextFeat = b === 'featured' ? true : featuredOnly && b !== 'hot' ? featuredOnly : false;
            setFeaturedOnly(b === 'featured');
            void runSearch(query, { nextBoard: b, nextFeatured: nextFeat });
          }}
        >
          {BOARD_OPTIONS.map(opt => {
            const Icon = opt.icon;
            return (
              <ToggleGroupItem key={opt.id} value={opt.id} className="gap-1 text-xs">
                <Icon className="h-3.5 w-3.5" />
                <span>{opt.label}</span>
                {opt.id === 'featured' && featuredCount ? (
                  <span className="ml-0.5 text-[10px] opacity-70 tabular-nums">
                    {featuredCount}
                  </span>
                ) : null}
              </ToggleGroupItem>
            );
          })}
          {favorites.length > 0 && (
            <ToggleGroupItem value="__fav__" className="gap-1 text-xs">
              <Bookmark className="h-3.5 w-3.5" />
              <span>收藏</span>
              <span className="ml-0.5 text-[10px] opacity-70 tabular-nums">
                {favorites.length}
              </span>
            </ToggleGroupItem>
          )}
        </ToggleGroup>

        {isSearchMode && !favoritesOnly && board !== 'featured' && (
          <button
            type="button"
            onClick={() => {
              const nextFeat = !featuredOnly;
              setFeaturedOnly(nextFeat);
              void runSearch(query, { nextFeatured: nextFeat });
            }}
            className={`flint-focus inline-flex h-7 items-center gap-1 rounded-full border-[length:var(--flint-hairline)] px-2.5 text-xs font-medium transition-colors ${
              featuredOnly
                ? 'border-amber-500/50 bg-amber-500/15 text-amber-700 dark:border-amber-400/50 dark:text-amber-300'
                : 'border-border bg-surface-elevated text-text-muted hover:text-text'
            }`}
          >
            <Sparkles className="h-3 w-3" />
            <span>仅看精选</span>
          </button>
        )}

        {availableSources.length > 1 && !favoritesOnly && (
          <ToggleGroup
            aria-label="按市场来源筛选"
            value={[activeSource]}
            className="flex-wrap"
            onValueChange={([next]) => {
              if (next) setSelectedSource(next);
            }}
          >
            <ToggleGroupItem value={ALL_SOURCES} className="text-xs">
              全部
            </ToggleGroupItem>
            {availableSources.map(src => (
              <ToggleGroupItem key={src.key} value={src.key} className="text-xs">
                {src.label}
              </ToggleGroupItem>
            ))}
          </ToggleGroup>
        )}
      </div>

      {/* Row 2: Search + Install Scope */}
      <form
        className="flex flex-wrap items-center gap-2"
        onSubmit={e => {
          e.preventDefault();
          if (debounceTimer.current !== null) window.clearTimeout(debounceTimer.current);
          setFavoritesOnly(false);
          void runSearch(query);
        }}
      >
        <div className="relative min-w-44 flex-1">
          <Search className="pointer-events-none absolute top-1/2 left-2.5 h-3.5 w-3.5 -translate-y-1/2 text-text-muted" />
          <Input
            className="w-full pr-7 pl-8"
            aria-label="市场关键词"
            value={query}
            onChange={e => setQuery(e.target.value)}
            placeholder="搜索技能名、用途、标签或作者（如：邮件、前端、react、ppt）"
          />
          {query && (
            <button
              type="button"
              aria-label="清空搜索词"
              onClick={() => {
                if (debounceTimer.current !== null) window.clearTimeout(debounceTimer.current);
                setQuery('');
                if (!favoritesOnly) void runSearch('');
              }}
              className="absolute top-1/2 right-2 -translate-y-1/2 rounded p-0.5 text-text-muted hover:text-text"
            >
              <X className="h-3.5 w-3.5" />
            </button>
          )}
        </div>
        <NativeSelect
          className="text-xs"
          aria-label="安装位置"
          value={level}
          disabled={!!installing || batchInstalling}
          onChange={e => setLevel(e.target.value as InstallLevel)}
        >
          <option value="user">用户目录</option>
          <option value="project" disabled={!scope.workspaceId && !scope.workspacePath}>
            当前项目
          </option>
        </NativeSelect>
        <Button type="submit" size="sm" disabled={!!installing || batchInstalling}>
          {searching ? '正在搜索…' : '搜索市场'}
        </Button>
      </form>

      {/* Compact Hot Search Chips (only when query empty) */}
      {!query.trim() && !favoritesOnly && activeSourceIsSkillhub && (
        <div className="flex flex-wrap items-center gap-1.5 text-[11px]">
          <span className="text-text-muted">热搜：</span>
          {HOT_TERMS.map(term => (
            <button
              key={term}
              type="button"
              onClick={() => {
                if (debounceTimer.current !== null) window.clearTimeout(debounceTimer.current);
                setQuery(term);
                void runSearch(term);
              }}
              className="rounded-md border border-border/70 bg-surface-elevated/60 px-2 py-0.5 text-text-muted transition-colors hover:border-primary/40 hover:text-primary"
            >
              {term}
            </button>
          ))}
        </div>
      )}

      {/* Row 3: 10 Primary Categories Strip (Horizontal Scroll for Compact Height) */}
      {activeSourceIsSkillhub && categoriesMeta && categoriesMeta.categories.length > 0 && (
        <div
          aria-label="按分类筛选"
          className="flex items-center gap-1.5 overflow-x-auto pb-1"
        >
          <button
            type="button"
            onClick={() => {
              setCategory(ALL_CATEGORIES);
              if (!favoritesOnly) void runSearch(query, { nextCat: ALL_CATEGORIES });
            }}
            className={`flint-focus inline-flex h-7 shrink-0 items-center gap-1.5 rounded-full border-[length:var(--flint-hairline)] px-2.5 text-xs font-medium transition-colors ${
              category === ALL_CATEGORIES
                ? 'border-primary/60 bg-primary/15 text-primary'
                : 'border-border bg-surface-elevated text-text-muted hover:border-control-hover hover:text-text'
            }`}
          >
            <span>全部分类</span>
            {totalCount ? (
              <span className="text-[10px] opacity-70 tabular-nums">
                {totalCount.toLocaleString()}
              </span>
            ) : null}
          </button>
          {categoriesMeta.categories.map(cat => {
            const active = category === cat.code;
            return (
              <button
                key={cat.code}
                type="button"
                title={cat.desc || cat.enName || cat.name}
                onClick={() => {
                  const nextCat = active ? ALL_CATEGORIES : cat.code;
                  setCategory(nextCat);
                  if (!favoritesOnly) void runSearch(query, { nextCat });
                }}
                className={`flint-focus inline-flex h-7 shrink-0 items-center gap-1.5 rounded-full border-[length:var(--flint-hairline)] px-2.5 text-xs font-medium transition-colors ${
                  active
                    ? 'border-primary/60 bg-primary/15 text-primary'
                    : 'border-border bg-surface-elevated text-text-muted hover:border-control-hover hover:text-text'
                }`}
              >
                <span
                  aria-hidden="true"
                  className="h-2 w-2 shrink-0 rounded-full"
                  style={{ backgroundColor: cat.color || '#8ac5c0' }}
                />
                <span>{cat.name}</span>
                <span className="text-[10px] opacity-70 tabular-nums">{cat.count}</span>
              </button>
            );
          })}
        </div>
      )}

      {/* Row 4: Scene Tag Quick Filters (Single Horizontal Row) */}
      {activeSourceIsSkillhub && categoriesMeta && categoriesMeta.hotTags.length > 0 && (
        <div
          aria-label="场景标签筛选"
          className="flex items-center gap-1.5 overflow-x-auto pb-0.5"
        >
          <span className="shrink-0 text-[11px] text-text-muted">场景：</span>
          {categoriesMeta.hotTags.slice(0, 12).map(t => {
            const active = tag === t.tag;
            return (
              <button
                key={t.tag}
                type="button"
                onClick={() => {
                  const nextTag = active ? '' : t.tag;
                  setTag(nextTag);
                  if (!favoritesOnly) void runSearch(query, { nextTag });
                }}
                className={`flint-focus inline-flex h-6 shrink-0 items-center gap-1 rounded-md border-[length:var(--flint-hairline)] px-2 text-[11px] transition-colors ${
                  active
                    ? 'border-primary/60 bg-primary/15 text-primary'
                    : 'border-border/70 bg-transparent text-text-muted hover:border-control-hover hover:text-text'
                }`}
              >
                <span>{t.tag}</span>
              </button>
            );
          })}
        </div>
      )}

      {/* Active Filter Summary Bar */}
      {hasActiveFilter && (
        <div className="flex flex-wrap items-center justify-between gap-2 rounded-lg border border-border/70 bg-surface-elevated/50 px-3 py-1.5 text-[11px] text-text-muted">
          <div className="flex flex-wrap items-center gap-1.5">
            <span>当前筛选：</span>
            {favoritesOnly && <Badge className="text-[10px]">我的收藏</Badge>}
            {query.trim() && <Badge className="text-[10px]">关键词“{query.trim()}”</Badge>}
            {currentCategoryLabel && <Badge className="text-[10px]">{currentCategoryLabel}</Badge>}
            {tag && <Badge className="text-[10px]">#{tag}</Badge>}
            {(featuredOnly || board === 'featured') && (
              <Badge className="border-amber-500/40 bg-amber-500/10 text-[10px] text-amber-700 dark:text-amber-300">
                仅官方精选
              </Badge>
            )}
            {!favoritesOnly && typeof results?.total === 'number' && (
              <span className="tabular-nums">· 共 {results.total.toLocaleString()} 个匹配</span>
            )}
          </div>
          <button
            type="button"
            onClick={resetAllFilters}
            className="font-medium text-primary hover:underline"
          >
            重置筛选
          </button>
        </div>
      )}

      {/* Curated Starter Packs (Unfiltered Discovery Home Only) */}
      {showCollectionsStrip && (
        <div className="space-y-2 pt-0.5">
          <div className="flex items-center gap-1.5 text-xs font-semibold text-text-muted">
            <Package className="h-3.5 w-3.5 text-primary" />
            <span>场景装机必备包（点开可一键批量安装）</span>
          </div>
          <div className="grid grid-cols-1 gap-2 sm:grid-cols-2 lg:grid-cols-3">
            {collections.slice(0, 6).map(col => (
              <button
                key={col.id}
                type="button"
                onClick={() => setActiveCollection(col)}
                className="flint-focus group flex flex-col gap-1 rounded-xl border-[length:var(--flint-hairline)] border-border bg-surface-elevated/60 p-2.5 text-left transition-colors hover:border-primary/50"
              >
                <div className="flex w-full items-center justify-between gap-2">
                  <div className="flex min-w-0 items-center gap-1.5">
                    <span
                      aria-hidden="true"
                      className="h-2.5 w-2.5 shrink-0 rounded-full"
                      style={{ backgroundColor: col.color || '#8ac5c0' }}
                    />
                    <span className="truncate text-xs font-semibold text-text group-hover:text-primary">
                      {col.name}
                    </span>
                  </div>
                  <span className="shrink-0 font-mono text-[10px] text-text-muted tabular-nums">
                    {col.count} 项
                  </span>
                </div>
                {col.desc && (
                  <p className="line-clamp-1 text-[11px] text-text-muted">{col.desc}</p>
                )}
              </button>
            ))}
          </div>
        </div>
      )}

      {results?.sourceErrors.map((err, i) => (
        <p key={i} className="text-xs text-warning">
          {err}
        </p>
      ))}
      {error && (
        <p role="alert" className="text-xs text-danger">
          {error}
        </p>
      )}
      {uncertain && (
        <Button
          size="sm"
          onClick={() =>
            void onChanged()
              .then(() => {
                setUncertain('');
                setError('');
              })
              .catch(err => setError(String(err)))
          }
        >
          核实安装清单
        </Button>
      )}
      {(installing || batchInstalling) && (
        <div role="status" className="space-y-2 text-xs">
          <Progress value={null} aria-label="安装中" />
          <span>正在下载安装，等待daemon回执…</span>
        </div>
      )}
      {notice && (
        <p role="status" className="text-xs text-success">
          {notice}
        </p>
      )}
      {!searching && results && visibleSkills.length === 0 && (
        <div className="rounded-lg border border-dashed border-border p-4 text-center text-xs text-text-muted">
          {favoritesOnly
            ? '当前筛选下没有收藏的技能。'
            : '没有返回匹配的技能。试试切换分类/榜单、清除关键词或点上方热搜词。'}
        </div>
      )}

      {/* Ranked Skill Card Grid */}
      {visibleSkills.length > 0 && (
        <div className="grid grid-cols-1 gap-2.5 md:grid-cols-2">
          {visibleSkills.map((item, idx) => {
            const installed = isInstalled(item);
            const otherInstalled = !installed && isInstalledAt(item, otherLevel);
            const fav = favoriteIds.has(item.installId);
            const detailUrl = safeMarketUrl(item.url);
            const sourceLabel = itemSourceLabel(item);
            const displayRank = item.boardRank ?? item.categoryRank ?? item.globalRank ?? idx + 1;
            const summaryText = item.oneLiner || item.description;
            const stars = item.stars ?? item.installs ?? 0;
            return (
              <article
                key={item.installId}
                data-market-item={item.installId}
                className="flex flex-col justify-between gap-2.5 rounded-xl border-[length:var(--flint-hairline)] border-border bg-surface-elevated/60 p-3 transition-colors duration-[var(--flint-duration-fast)] hover:border-control-hover"
              >
                <div className="min-w-0 space-y-1.5">
                  <div className="flex items-start justify-between gap-2" title={item.installId}>
                    <div className="flex min-w-0 items-center gap-1.5">
                      {isSearchMode && item.globalRank ? (
                        <span className="inline-flex h-5 shrink-0 items-center rounded border border-border bg-surface px-1.5 font-mono text-[10px] font-medium text-text-muted tabular-nums">
                          全站 #{item.globalRank}
                        </span>
                      ) : (
                        <span
                          className={`inline-flex h-5 shrink-0 items-center rounded border px-1.5 font-mono text-[10px] font-semibold tabular-nums ${rankBadgeClass(displayRank)}`}
                        >
                          #{displayRank}
                        </span>
                      )}
                      <button
                        type="button"
                        onClick={() => void openDetail(item)}
                        className="truncate text-left text-sm font-semibold hover:text-primary"
                      >
                        {item.name}
                      </button>
                    </div>
                    <div className="flex shrink-0 items-center gap-1">
                      {item.featured && (
                        <Badge className="border-amber-500/40 bg-amber-500/10 text-[10px] text-amber-700 dark:border-amber-400/40 dark:text-amber-300">
                          精选
                        </Badge>
                      )}
                      {stars > 0 && (
                        <span className="inline-flex items-center rounded border border-border bg-surface px-1.5 py-0.5 font-mono text-[10px] text-text-muted tabular-nums">
                          ★ {formatStars(stars)}
                        </span>
                      )}
                      <Badge title={item.installId} className="text-[10px]">
                        {sourceLabel}
                      </Badge>
                    </div>
                  </div>

                  {(item.author || item.primaryCategoryName) && (
                    <div className="flex flex-wrap items-center gap-1.5 text-[11px] text-text-muted">
                      {item.author && <span className="font-mono">{item.author}</span>}
                      {item.author && item.primaryCategoryName && <span>·</span>}
                      {item.primaryCategoryName && (
                        <span className="text-primary">{item.primaryCategoryName}</span>
                      )}
                    </div>
                  )}

                  {summaryText ? (
                    <p className="line-clamp-2 text-xs leading-relaxed text-text-muted">
                      {summaryText}
                    </p>
                  ) : null}

                  {item.useCaseTags && item.useCaseTags.length > 0 && (
                    <div className="flex flex-wrap gap-1 pt-0.5">
                      {item.useCaseTags.slice(0, 3).map(tg => (
                        <span
                          key={tg}
                          className="rounded border border-border/70 bg-surface px-1.5 py-0.5 text-[10px] text-text-muted"
                        >
                          {tg}
                        </span>
                      ))}
                    </div>
                  )}
                </div>

                <div className="flex items-center justify-between gap-2 border-t-[length:var(--flint-hairline)] border-border/70 pt-2">
                  <div className="flex items-center gap-1">
                    <Button
                      type="button"
                      size="sm"
                      variant="ghost"
                      className="h-7 gap-1 px-2 text-xs"
                      onClick={() => void openDetail(item)}
                    >
                      <BookOpen className="h-3.5 w-3.5" />
                      使用介绍
                    </Button>
                    <button
                      type="button"
                      aria-label={fav ? `取消收藏 ${item.name}` : `收藏 ${item.name}`}
                      title={fav ? '取消收藏' : '收藏稍后安装'}
                      onClick={() => toggleFavorite(item)}
                      className={`flint-focus inline-flex h-7 w-7 items-center justify-center rounded-md border-[length:var(--flint-hairline)] transition-colors ${
                        fav
                          ? 'border-amber-500/45 bg-amber-500/15 text-amber-600 dark:text-amber-300'
                          : 'border-transparent text-text-muted hover:border-border hover:text-text'
                      }`}
                    >
                      <Bookmark className={`h-3.5 w-3.5 ${fav ? 'fill-current' : ''}`} />
                    </button>
                    {detailUrl && (
                      <a
                        href={detailUrl}
                        target="_blank"
                        rel="noopener noreferrer"
                        aria-label={`查看 ${item.name} 详情`}
                        className="flint-focus inline-flex h-7 items-center gap-1 rounded-md border-[length:var(--flint-hairline)] border-control-edge bg-surface-elevated px-2 text-label font-medium text-text-muted transition-colors duration-[var(--flint-duration-fast)] hover:border-control-hover hover:text-text"
                      >
                        <ExternalLink className="h-3.5 w-3.5 shrink-0" />
                        <span>详情</span>
                      </a>
                    )}
                  </div>
                  <div className="flex items-center gap-1.5">
                    {otherInstalled && (
                      <span className="text-[10px] text-text-muted">
                        {otherLevel === 'user' ? '用户级已装' : '项目级已装'}
                      </span>
                    )}
                    <Button
                      size="sm"
                      disabled={
                        !inventory ||
                        installed ||
                        !!installing ||
                        batchInstalling ||
                        uncertain === item.installId ||
                        !qualifiedId(item.installId)
                      }
                      onClick={() => void install(item)}
                    >
                      {installed ? '已安装' : !inventory ? '未核实安装状态' : '安装'}
                    </Button>
                  </div>
                </div>
              </article>
            );
          })}
        </div>
      )}

      {/* Load More Pagination */}
      {canLoadMore && results && (
        <div className="flex items-center justify-center pt-1">
          <Button
            type="button"
            size="sm"
            variant="secondary"
            disabled={loadingMore || searching}
            onClick={() =>
              void runSearch(query, {
                nextPage: (results.page ?? 0) + 1,
                append: true,
              })
            }
          >
            {loadingMore
              ? '正在加载更多…'
              : `加载更多（已显示 ${results.skills.length.toLocaleString()}${
                  results.total ? ` / ${results.total.toLocaleString()}` : ''
                }）`}
          </Button>
        </div>
      )}

      {/* Rich Usage Guide Modal (Design System @/ui Dialog) */}
      <Dialog open={Boolean(activeItem)} onOpenChange={open => { if (!open) closeDetail(); }}>
        <DialogContent className="max-h-[88vh] w-full max-w-2xl overflow-y-auto p-5">
          {activeItem && (
            <>
              <div className="flex items-start justify-between gap-3">
                <div className="min-w-0 space-y-1.5">
                  <div className="flex flex-wrap items-center gap-1.5">
                    {(activeDetail?.globalRank ?? activeItem.globalRank) ? (
                      <span
                        className={`inline-flex h-5 items-center rounded border px-1.5 font-mono text-[10px] font-semibold tabular-nums ${rankBadgeClass(
                          activeDetail?.globalRank ?? activeItem.globalRank ?? 999,
                        )}`}
                      >
                        全站 #{activeDetail?.globalRank ?? activeItem.globalRank}
                      </span>
                    ) : null}
                    {(activeDetail?.categoryRank ?? activeItem.categoryRank) &&
                    (activeDetail?.primaryCategoryName ?? activeItem.primaryCategoryName) ? (
                      <Badge className="text-[10px]">
                        {activeDetail?.primaryCategoryName ?? activeItem.primaryCategoryName} #
                        {activeDetail?.categoryRank ?? activeItem.categoryRank}
                      </Badge>
                    ) : null}
                    {(activeDetail?.featured ?? activeItem.featured) && (
                      <Badge className="border-amber-500/40 bg-amber-500/10 text-[10px] text-amber-700 dark:border-amber-400/40 dark:text-amber-300">
                        官方精选
                      </Badge>
                    )}
                    {(activeDetail?.stars ?? activeItem.stars ?? 0) > 0 && (
                      <Badge className="font-mono text-[10px] tabular-nums">
                        ★ {formatStars(activeDetail?.stars ?? activeItem.stars)}
                      </Badge>
                    )}
                  </div>
                  <DialogTitle className="text-lg font-bold break-words">
                    {activeDetail?.displayName ?? activeItem.name}
                  </DialogTitle>
                  <DialogDescription className="font-mono text-xs text-text-muted">
                    {activeDetail?.author ?? activeItem.author ?? itemSourceLabel(activeItem)}
                    {activeDetail?.repo || activeItem.repo
                      ? ` · ${activeDetail?.repo ?? activeItem.repo}`
                      : ''}
                  </DialogDescription>
                </div>
                <Button
                  type="button"
                  size="sm"
                  variant="ghost"
                  aria-label="关闭使用介绍"
                  onClick={closeDetail}
                >
                  <X className="h-4 w-4" />
                </Button>
              </div>

              <div className="mt-4 space-y-3 text-sm">
                {(activeDetail?.oneLiner || activeItem.oneLiner) && (
                  <p className="font-medium text-primary">
                    {activeDetail?.oneLiner || activeItem.oneLiner}
                  </p>
                )}
                <p className="text-xs leading-relaxed text-text-muted">
                  {activeDetail?.summaryZh || activeItem.summaryZh || activeItem.description}
                </p>

                {(activeDetail?.useCaseTags ?? activeItem.useCaseTags)?.length ? (
                  <div className="flex flex-wrap gap-1.5">
                    {(activeDetail?.useCaseTags ?? activeItem.useCaseTags ?? []).map(tg => (
                      <span
                        key={tg}
                        className="rounded-full border border-border bg-surface-elevated px-2 py-0.5 text-[11px] text-text-muted"
                      >
                        {tg}
                      </span>
                    ))}
                  </div>
                ) : null}

                {detailLoading && (
                  <div className="rounded-lg border border-border bg-surface-elevated/60 p-3 text-xs text-text-muted">
                    正在加载完整使用指南与示例提问词…
                  </div>
                )}

                {detailError && !detailLoading && (
                  <div className="rounded-lg border border-warning/40 bg-warning/10 p-3 text-xs text-warning">
                    {detailError}
                  </div>
                )}

                {activeDetail?.guide && (
                  <div className="space-y-2.5">
                    <div className="grid grid-cols-1 gap-2.5 sm:grid-cols-2">
                      {activeDetail.guide.whenToUse?.length ? (
                        <div className="rounded-xl border border-border bg-surface-elevated/60 p-3">
                          <h4 className="mb-1.5 text-xs font-semibold">什么时候用它</h4>
                          <ul className="list-disc space-y-1 pl-4 text-xs text-text-muted">
                            {activeDetail.guide.whenToUse.map((s, i) => (
                              <li key={i}>{s}</li>
                            ))}
                          </ul>
                        </div>
                      ) : null}
                      {activeDetail.guide.highlights?.length ? (
                        <div className="rounded-xl border border-border bg-surface-elevated/60 p-3">
                          <h4 className="mb-1.5 text-xs font-semibold">核心亮点</h4>
                          <ul className="list-disc space-y-1 pl-4 text-xs text-text-muted">
                            {activeDetail.guide.highlights.map((s, i) => (
                              <li key={i}>{renderInlineCodeText(s)}</li>
                            ))}
                          </ul>
                        </div>
                      ) : null}
                    </div>
                    {activeDetail.guide.quickStart?.length ? (
                      <div className="rounded-xl border border-border bg-surface-elevated/60 p-3">
                        <h4 className="mb-1.5 text-xs font-semibold">3 步快速上手</h4>
                        <ol className="list-decimal space-y-1 pl-4 text-xs text-text-muted">
                          {activeDetail.guide.quickStart.map((s, i) => (
                            <li key={i}>{renderInlineCodeText(s)}</li>
                          ))}
                        </ol>
                      </div>
                    ) : null}
                    {activeDetail.guide.samplePrompt && (
                      <div className="rounded-xl border border-amber-500/35 bg-amber-500/10 p-3">
                        <div className="mb-1.5 flex items-center justify-between gap-2">
                          <span className="text-[11px] font-semibold uppercase tracking-wide text-amber-700 dark:text-amber-300">
                            示例提问词（复制即用）
                          </span>
                          <Button
                            type="button"
                            size="sm"
                            variant="ghost"
                            className="h-6 gap-1 px-2 text-[11px]"
                            onClick={() =>
                              copyText('prompt', activeDetail.guide?.samplePrompt ?? '')
                            }
                          >
                            {copiedKey === 'prompt' ? (
                              <Check className="h-3 w-3 text-success" />
                            ) : (
                              <Copy className="h-3 w-3" />
                            )}
                            {copiedKey === 'prompt' ? '已复制' : '复制提问词'}
                          </Button>
                        </div>
                        <p className="text-xs leading-relaxed">{activeDetail.guide.samplePrompt}</p>
                      </div>
                    )}
                  </div>
                )}

                {(activeDetail?.installCmd || activeItem.installCmd) && (
                  <div className="rounded-xl border border-border bg-surface-elevated p-3">
                    <div className="mb-1 flex items-center justify-between gap-2">
                      <span className="text-[11px] font-semibold text-text-muted">
                        CLI 一键安装命令
                      </span>
                      <Button
                        type="button"
                        size="sm"
                        variant="ghost"
                        className="h-6 gap-1 px-2 text-[11px]"
                        onClick={() =>
                          copyText('cmd', activeDetail?.installCmd || activeItem.installCmd || '')
                        }
                      >
                        {copiedKey === 'cmd' ? (
                          <Check className="h-3 w-3 text-success" />
                        ) : (
                          <Copy className="h-3 w-3" />
                        )}
                        {copiedKey === 'cmd' ? '已复制' : '复制命令'}
                      </Button>
                    </div>
                    <code className="block overflow-x-auto font-mono text-xs text-primary">
                      {activeDetail?.installCmd || activeItem.installCmd}
                    </code>
                  </div>
                )}

                <div className="flex flex-wrap items-center justify-between gap-2 pt-2">
                  <div className="flex flex-wrap items-center gap-2">
                    <Button
                      type="button"
                      size="sm"
                      variant="secondary"
                      className="h-8 gap-1"
                      onClick={() => toggleFavorite(activeItem)}
                    >
                      <Bookmark className={`h-3.5 w-3.5 ${activeFav ? 'fill-current text-amber-500' : ''}`} />
                      {activeFav ? '已收藏' : '收藏'}
                    </Button>
                    {safeMarketUrl(activeDetail?.detailUrl || activeItem.url) && (
                      <a
                        href={safeMarketUrl(activeDetail?.detailUrl || activeItem.url) ?? undefined}
                        target="_blank"
                        rel="noopener noreferrer"
                        className="flint-focus inline-flex h-8 items-center gap-1 rounded-md border border-control-edge bg-surface-elevated px-3 text-xs font-medium text-text-muted hover:text-text"
                      >
                        <ExternalLink className="h-3.5 w-3.5" />
                        网页完整详情
                      </a>
                    )}
                    {safeMarketUrl(activeDetail?.githubUrl) && (
                      <a
                        href={safeMarketUrl(activeDetail?.githubUrl) ?? undefined}
                        target="_blank"
                        rel="noopener noreferrer"
                        className="flint-focus inline-flex h-8 items-center gap-1 rounded-md border border-control-edge bg-surface-elevated px-3 text-xs font-medium text-text-muted hover:text-text"
                      >
                        GitHub 源码 ↗
                      </a>
                    )}
                  </div>
                  <Button
                    size="sm"
                    disabled={
                      !inventory ||
                      activeInstalled ||
                      !!installing ||
                      batchInstalling ||
                      uncertain === activeItem.installId ||
                      !qualifiedId(activeItem.installId)
                    }
                    onClick={() => void install(activeItem)}
                  >
                    {activeInstalled
                      ? '已安装'
                      : !inventory
                        ? '未核实安装状态'
                        : `安装到${level === 'project' ? '当前项目' : '用户目录'}`}
                  </Button>
                </div>

                {activeDetail?.relatedSkills && activeDetail.relatedSkills.length > 0 && (
                  <div className="border-t border-border pt-3">
                    <h4 className="mb-2 text-xs font-semibold text-text-muted">同类 Top 推荐</h4>
                    <div className="grid grid-cols-1 gap-2 sm:grid-cols-2">
                      {activeDetail.relatedSkills.map(rel => (
                        <button
                          key={rel.slug}
                          type="button"
                          onClick={() => openRelated(rel)}
                          className="flex items-center justify-between gap-2 rounded-lg border border-border bg-surface-elevated/60 px-2.5 py-2 text-left text-xs transition-colors hover:border-control-hover"
                        >
                          <div className="flex min-w-0 items-center gap-1.5">
                            {rel.categoryRank ? (
                              <span
                                className={`inline-flex h-4 shrink-0 items-center rounded border px-1 font-mono text-[10px] ${rankBadgeClass(rel.categoryRank)}`}
                              >
                                #{rel.categoryRank}
                              </span>
                            ) : null}
                            <span className="truncate font-medium">{rel.displayName}</span>
                          </div>
                          {rel.stars ? (
                            <span className="shrink-0 font-mono text-[10px] text-text-muted tabular-nums">
                              ★ {formatStars(rel.stars)}
                            </span>
                          ) : null}
                        </button>
                      ))}
                    </div>
                  </div>
                )}
              </div>
            </>
          )}
        </DialogContent>
      </Dialog>

      {/* Starter Pack / Collection Preview Dialog */}
      <Dialog
        open={Boolean(activeCollection)}
        onOpenChange={open => { if (!open && !batchInstalling) setActiveCollection(null); }}
      >
        <DialogContent className="max-h-[85vh] w-full max-w-xl overflow-y-auto p-5">
          {activeCollection && skillhubAnchor && (() => {
            const prefix = baseInstallIdOf(skillhubAnchor);
            const items = prefix
              ? activeCollection.skills.map(s =>
                  collectionSkillToMarketItem(
                    s,
                    prefix,
                    itemSourceLabel(skillhubAnchor),
                    skillhubAnchor.sourceId,
                  ),
                )
              : [];
            const missingCount = items.filter(it => !isInstalledAt(it, level)).length;
            return (
              <>
                <div className="flex items-start justify-between gap-3">
                  <div className="space-y-1">
                    <div className="flex items-center gap-2">
                      <span
                        aria-hidden="true"
                        className="h-3 w-3 rounded-full"
                        style={{ backgroundColor: activeCollection.color || '#8ac5c0' }}
                      />
                      <DialogTitle className="text-base font-bold">{activeCollection.name}</DialogTitle>
                      {activeCollection.badge && (
                        <Badge className="text-[10px]">{activeCollection.badge}</Badge>
                      )}
                    </div>
                    {activeCollection.desc && (
                      <DialogDescription className="text-xs text-text-muted">
                        {activeCollection.desc}
                      </DialogDescription>
                    )}
                  </div>
                  <Button
                    type="button"
                    size="sm"
                    variant="ghost"
                    aria-label="关闭合集"
                    disabled={batchInstalling}
                    onClick={() => setActiveCollection(null)}
                  >
                    <X className="h-4 w-4" />
                  </Button>
                </div>

                <div className="mt-4 space-y-2">
                  {items.map(it => {
                    const inst = isInstalledAt(it, level);
                    return (
                      <div
                        key={it.installId}
                        className="flex items-center justify-between gap-3 rounded-xl border border-border bg-surface-elevated/60 p-2.5"
                      >
                        <div className="min-w-0 space-y-0.5">
                          <div className="flex items-center gap-1.5">
                            <button
                              type="button"
                              onClick={() => {
                                setActiveCollection(null);
                                void openDetail(it);
                              }}
                              className="truncate text-xs font-semibold hover:text-primary"
                            >
                              {it.name}
                            </button>
                            {it.stars ? (
                              <span className="shrink-0 font-mono text-[10px] text-text-muted tabular-nums">
                                ★ {formatStars(it.stars)}
                              </span>
                            ) : null}
                          </div>
                          <p className="line-clamp-1 text-[11px] text-text-muted">
                            {it.oneLiner || it.description}
                          </p>
                        </div>
                        <Button
                          size="sm"
                          disabled={!inventory || inst || !!installing || batchInstalling}
                          onClick={() => void install(it)}
                        >
                          {inst ? '已安装' : '安装'}
                        </Button>
                      </div>
                    );
                  })}
                </div>

                <div className="mt-4 flex flex-wrap items-center justify-between gap-2 border-t border-border pt-3">
                  <span className="text-[11px] text-text-muted">
                    目标位置：{level === 'project' ? '当前项目' : '用户目录'}
                  </span>
                  <Button
                    size="sm"
                    disabled={!inventory || missingCount === 0 || !!installing || batchInstalling}
                    onClick={() => void installCollectionMissing(activeCollection)}
                  >
                    {batchInstalling
                      ? '批量安装中…'
                      : missingCount === 0
                        ? '已全部安装'
                        : `一键安装未装技能 (${missingCount})`}
                  </Button>
                </div>
              </>
            );
          })()}
        </DialogContent>
      </Dialog>
    </Card>
  );
}
