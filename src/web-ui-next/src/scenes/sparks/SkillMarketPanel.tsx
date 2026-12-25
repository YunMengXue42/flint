import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { ExternalLink, RefreshCw } from 'lucide-react';
import type { WorkspaceScopeInput } from '@/domains/stores/orchestrationStore';
import { Badge, Button, Card, Input, NativeSelect, Progress, ToggleGroup, ToggleGroupItem } from '@/ui';
import {
  installSkill,
  qualifiedId,
  safeMarketUrl,
  searchMarket,
  type InstallLevel,
  type Inventory,
  type MarketItem,
  type MarketResults,
} from './skillMarket';

interface Props {
  scope: WorkspaceScopeInput; inventory: Inventory | null; onChanged: () => Promise<void>;
}

const ALL_SOURCES = '__all__';

function itemSourceKey(item: MarketItem): string {
  return item.sourceId?.trim() || item.marketName?.trim() || item.source;
}

function itemSourceLabel(item: MarketItem): string {
  return item.marketName?.trim() || item.source;
}

export function SkillMarketPanel({ scope, inventory, onChanged }: Props) {
  const [query, setQuery] = useState('');
  const [results, setResults] = useState<MarketResults | null>(null);
  const [selectedSource, setSelectedSource] = useState<string>(ALL_SOURCES);
  const [searching, setSearching] = useState(false);
  const [level, setLevel] = useState<InstallLevel>('user');
  const [installing, setInstalling] = useState('');
  const [notice, setNotice] = useState('');
  const [error, setError] = useState('');
  const [uncertain, setUncertain] = useState('');
  const request = useRef<AbortController | null>(null);
  const alive = useRef(true);

  const runSearch = useCallback(async (nextQuery: string) => {
    request.current?.abort();
    const controller = new AbortController();
    request.current = controller;
    setSearching(true);
    setError('');
    try {
      const rows = await searchMarket(nextQuery, { signal: controller.signal });
      if (!controller.signal.aborted) {
        setResults(rows);
      }
    } catch (err) {
      if (!controller.signal.aborted) {
        setResults(null);
        setError(String(err));
      }
    } finally {
      if (!controller.signal.aborted) {
        setSearching(false);
      }
    }
  }, []);

  useEffect(() => {
    alive.current = true;
    void runSearch('');
    return () => {
      alive.current = false;
      request.current?.abort();
    };
  }, [runSearch]);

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

  const visibleSkills = useMemo(() => {
    if (!results) return [];
    if (activeSource === ALL_SOURCES) return results.skills;
    return results.skills.filter(item => itemSourceKey(item) === activeSource);
  }, [activeSource, results]);

  const install = async (item: MarketItem) => {
    setInstalling(item.installId);
    setError('');
    setNotice('');
    let acknowledged = false;
    try {
      await installSkill(item, level, scope);
      if (!alive.current) return;
      acknowledged = true;
      setNotice('安装回执已收到：' + item.name);
      await onChanged();
    } catch (err) {
      if (!alive.current) return;
      if (acknowledged) setError('安装已被确认，但清单刷新失败：' + String(err));
      else if (/time.?out|timed out|超时/i.test(String(err))) {
        setUncertain(item.installId);
        setError('等待安装回执超时，后台可能仍在处理。请先刷新安装清单，不要重复提交。');
      } else setError(String(err));
    } finally {
      if (alive.current) setInstalling('');
    }
  };

  return (
    <Card render={<section />} variant="outlined" className="space-y-3 p-4">
      <div className="flex items-center justify-between gap-2">
        <h2 className="text-sm font-semibold">技能市场</h2>
        <Button
          type="button"
          size="sm"
          variant="ghost"
          disabled={searching || !!installing}
          onClick={() => void runSearch(query)}
          aria-label="刷新技能市场"
        >
          <RefreshCw className={`h-3.5 w-3.5 ${searching ? 'animate-spin' : ''}`} />
          刷新
        </Button>
      </div>
      <form
        className="flex flex-wrap items-center gap-2"
        onSubmit={e => {
          e.preventDefault();
          void runSearch(query);
        }}
      >
        <Input
          className="min-w-44 flex-1"
          aria-label="市场关键词"
          value={query}
          onChange={e => setQuery(e.target.value)}
          placeholder="搜索技能或浏览推荐"
        />
        <NativeSelect
          className="text-xs"
          aria-label="安装位置"
          value={level}
          disabled={!!installing}
          onChange={e => setLevel(e.target.value as InstallLevel)}
        >
          <option value="user">用户目录</option>
          <option value="project" disabled={!scope.workspaceId && !scope.workspacePath}>当前项目</option>
        </NativeSelect>
        <Button type="submit" size="sm" disabled={!!installing}>
          {searching ? '正在搜索…' : '搜索市场'}
        </Button>
      </form>
      {availableSources.length > 1 && (
        <ToggleGroup
          aria-label="按市场来源筛选"
          value={[activeSource]}
          className="flex-wrap"
          onValueChange={([next]) => {
            if (next) setSelectedSource(next);
          }}
        >
          <ToggleGroupItem value={ALL_SOURCES} className="text-xs">全部</ToggleGroupItem>
          {availableSources.map(src => (
            <ToggleGroupItem key={src.key} value={src.key} className="text-xs">
              {src.label}
            </ToggleGroupItem>
          ))}
        </ToggleGroup>
      )}
      {results?.sourceErrors.map((err, i) => (
        <p key={i} className="text-xs text-warning">{err}</p>
      ))}
      {error && <p role="alert" className="text-xs text-danger">{error}</p>}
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
      {installing && (
        <div role="status" className="space-y-2 text-xs">
          <Progress value={null} aria-label="安装中" />
          <span>正在下载安装，等待daemon回执…</span>
        </div>
      )}
      {notice && <p role="status" className="text-xs text-success">{notice}</p>}
      {results && visibleSkills.length === 0 && (
        <p className="text-xs text-text-muted">没有返回匹配的技能。</p>
      )}
      {visibleSkills.map(item => {
        const installed = inventory?.skills.some(s => s.level === level && s.installationId === item.installId);
        const detailUrl = safeMarketUrl(item.url);
        const sourceLabel = itemSourceLabel(item);
        return (
          <div
            key={item.installId}
            data-market-item={item.installId}
            className="flex items-start justify-between gap-3 border-t-[length:var(--flint-hairline)] border-border pt-2.5"
          >
            <div className="min-w-0 flex-1 space-y-1">
              <div className="flex flex-wrap items-center gap-2" title={item.installId}>
                <strong className="truncate text-sm">{item.name}</strong>
                <Badge title={item.installId}>{sourceLabel}</Badge>
              </div>
              {item.description ? (
                <p className="line-clamp-2 text-xs text-text-muted">{item.description}</p>
              ) : null}
            </div>
            <div className="flex shrink-0 items-center gap-2">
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
              <Button
                size="sm"
                disabled={!inventory || installed || !!installing || uncertain === item.installId || !qualifiedId(item.installId)}
                onClick={() => void install(item)}
              >
                {installed ? '已安装' : !inventory ? '未核实安装状态' : '安装'}
              </Button>
            </div>
          </div>
        );
      })}
    </Card>
  );
}
