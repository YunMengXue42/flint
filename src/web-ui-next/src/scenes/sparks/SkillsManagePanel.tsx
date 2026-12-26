import { reportOrchestrationError } from '@/domains/stores/orchestrationStore';
import { SkillMarketPanel } from './SkillMarketPanel';
import { canRemove, readInventory, removeSkill, type Inventory, type SkillReceipt } from './skillMarket';
import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { BookOpen, Info, Search } from 'lucide-react';
import type { SkillItemView } from '@/domains/stores/orchestrationStore';
import { AlertDialog, AlertDialogContent, AlertDialogDescription, AlertDialogTitle, AlertDialogCancel, AlertDialogAction, ToggleGroup, ToggleGroupItem, Card, Badge,
  Button,
  Dialog,
  DialogClose,
  DialogContent,
  DialogDescription,
  DialogTitle,
  EmptyState,
  Input,
  SlidingPill,
  Switch,
  Tabs,
  TabsList,
  TabsPanel,
  TabsTrigger,
} from '@/ui';

export interface SkillsManagePanelProps {
  skills: readonly SkillItemView[];
  workspaceId?: string | null;
  workspacePath?: string | null;
  onChanged: () => Promise<void>;
  onToggleSkill: (skillKey: string, disabled: boolean) => Promise<void>;
}

type LevelFilter = 'all' | 'user' | 'project';

export function SkillsManagePanel({ skills, onToggleSkill, workspaceId, workspacePath, onChanged }: SkillsManagePanelProps) {
  const scope = useMemo(() => ({ workspaceId, workspacePath }), [workspaceId, workspacePath]);
  const [inventory, setInventory] = useState<Inventory | null>(null);
  const [review, setReview] = useState<SkillReceipt | null>(null);
  const [error, setError] = useState('');
  const pending = useRef<AbortController | null>(null);
  const mounted = useRef(true);
  useEffect(() => { mounted.current = true; return () => { mounted.current = false; }; }, []);
  const refreshCurrentScope = async () => {
    if (mounted.current) await onChanged();
  };
  const reload = useCallback(async () => {
    pending.current?.abort();
    const ctrl = new AbortController();
    pending.current = ctrl;
    setInventory(null); setError('');
    try {
      const next = await readInventory(scope, ctrl.signal);
      if (!ctrl.signal.aborted) setInventory(next);
    } catch (err) {
      if (!ctrl.signal.aborted) { setError(String(err)); throw err; }
    }
  }, [scope]);
  useEffect(() => {
    void reload().catch(() => {});
    return () => pending.current?.abort();
  }, [skills, reload]);
  const receiptByKey = useMemo(() => new Map(inventory?.skills.map(s => [s.key, s])), [inventory]);
  const [query, setQuery] = useState('');
  const [level, setLevel] = useState<LevelFilter>('all');
  const [subTab, setSubTab] = useState<'market' | 'installed'>('market');
  const [busyKey, setBusyKey] = useState<string | null>(null);
  const [inspectKey, setInspectKey] = useState<string | null>(null);

  const filtered = useMemo(() => {
    const q = query.trim().toLowerCase();
    return skills.filter(sk => {
      if (level !== 'all' && sk.level !== level) return false;
      if (!q) return true;
      return (
        sk.name.toLowerCase().includes(q) ||
        sk.key.toLowerCase().includes(q) ||
        sk.description.toLowerCase().includes(q)
      );
    });
  }, [skills, query, level]);

  const inspected = useMemo(
    () => (inspectKey ? skills.find(s => s.key === inspectKey) ?? null : null),
    [skills, inspectKey],
  );

  const handleToggle = async (skill: SkillItemView, checked: boolean) => {
    setBusyKey(skill.key);
    try {
      await onToggleSkill(skill.key, !checked);
    } catch (error) {
      reportOrchestrationError(error);
    } finally {
      setBusyKey(null);
    }
  };

  return (
    <div data-testid="skills-manage-panel" className="space-y-4">
      <Tabs
        value={subTab}
        onValueChange={val => setSubTab(val as 'market' | 'installed')}
        className="space-y-3"
      >
        <div className="flex flex-wrap items-center justify-between gap-2">
          <TabsList aria-label="技能视图切换" className="max-w-full flex-wrap">
            <SlidingPill />
            <TabsTrigger value="market">发现市场</TabsTrigger>
            <TabsTrigger value="installed">已安装管理 ({skills.length})</TabsTrigger>
          </TabsList>
        </div>

        <TabsPanel value="market" keepMounted>
          <SkillMarketPanel scope={scope} inventory={inventory} onChanged={async () => { await refreshCurrentScope(); if (mounted.current) await reload(); }} />
        </TabsPanel>

        <TabsPanel value="installed" className="space-y-3">
          {error && !review && <p role="alert" className="text-xs text-danger">{error}</p>}
          <div className="flex flex-wrap items-center justify-between gap-2.5">
            <div className="relative min-w-0 flex-1 basis-48 max-w-sm">
              <Search className="pointer-events-none absolute left-2.5 top-2 h-4 w-4 text-text-muted" />
              <Input
                aria-label="搜索技能"
                value={query}
                onChange={e => setQuery(e.target.value)}
                placeholder="按名称或标识检索技能…"
                className="pl-8"
              />
            </div>

            <ToggleGroup aria-label="筛选技能作用域" value={[level]} className="flex-wrap"
              onValueChange={([next]) => { if (next) setLevel(next as LevelFilter); }}>
              {([
                ['all', '全部'],
                ['user', '用户级'],
                ['project', '项目级'],
              ] as const).map(([val, label]) => (
                <ToggleGroupItem key={val} value={val} className="text-xs">{label}</ToggleGroupItem>
              ))}
            </ToggleGroup>
          </div>

          {filtered.length === 0 ? (
            <EmptyState
              icon={<BookOpen className="h-6 w-6" />}
              title="未找到技能配置"
              description="没有返回匹配记录。请核对筛选条件、用户目录或项目 .flint/skills目录。"
            />
          ) : (
            <Card variant="outlined" className="divide-y divide-border overflow-hidden">
              {filtered.map(skill => {
                const receipt = receiptByKey.get(skill.key);
                return <div
                  key={skill.key}
                  data-skill-row={skill.key}
                  className="flex flex-wrap items-center justify-between gap-3 px-4 py-3"
                >
                  <div className="min-w-0 flex-1 space-y-0.5">
                    <div className="flex items-center gap-2">
                      <span className="truncate text-sm font-medium text-text">{skill.name}</span>
                      <Badge>
                        {skill.level === 'project' ? '项目级' : '用户级'}
                      </Badge>
                      {skill.disabled ? (
                        <Badge tone="warning">
                          已禁用
                        </Badge>
                      ) : null}
                    </div>
                    <p className="truncate text-xs text-text-muted">
                      {skill.description || skill.key}
                    </p>
                    {receipt?.sourceLabel && <p className="text-xs text-text-muted">来源：{receipt.sourceLabel}</p>}
                  </div>

                  <div className="flex shrink-0 items-center gap-2.5">
                    <Button
                      size="sm"
                      variant="ghost"
                      aria-label={`查看技能 ${skill.name} 详情`}
                      onClick={() => setInspectKey(skill.key)}
                    >
                      <Info className="h-3.5 w-3.5" />
                    </Button>
                    {canRemove(receipt, inventory?.safeRemoval === true) &&
                      <Button size="sm" variant="ghost" disabled={!!busyKey} onClick={() => {
                        setError(''); setReview(receipt);
                      }}>卸载</Button>}
                    <Switch
                      ariaLabel={`启用技能 ${skill.name}`}
                      checked={!skill.disabled}
                      disabled={!!busyKey}
                      onCheckedChange={checked => void handleToggle(skill, checked)}
                    />
                  </div>
                </div>;
              })}
            </Card>
          )}
        </TabsPanel>
      </Tabs>

      <AlertDialog open={!!review} busy={!!busyKey} onOpenChange={open => { if (!open && !busyKey) setReview(null); }}>
        <AlertDialogContent className="space-y-3 p-5"><AlertDialogTitle>卸载已登记的技能？</AlertDialogTitle>
          <AlertDialogDescription>{review?.name} · {review?.level} · {review?.key}</AlertDialogDescription>
          <p className="break-all text-xs">来源：{review?.installationId || review?.sourceLabel}。将删除此安装目录，不能撤销。</p>
          {error && <p role="alert">{error}</p>}
          <div className="flex justify-end gap-2">
            <AlertDialogCancel>取消</AlertDialogCancel>
            <AlertDialogAction closeOnSuccess={false} variant="danger" disabled={!review || !!busyKey} onConfirm={async () => {
              if (!review) return;
              setBusyKey(review.key); setError('');
              try { await removeSkill(review, scope); setReview(null); await refreshCurrentScope(); }
              catch (err) { setError(String(err)); } finally { setBusyKey(null); }
            }}>确认卸载</AlertDialogAction>
          </div>
        </AlertDialogContent>
      </AlertDialog>

      <Dialog open={Boolean(inspected)} onOpenChange={open => !open && setInspectKey(null)}>
        <DialogContent className="p-5 space-y-3">
          {inspected ? (
            <>
              <DialogTitle>{inspected.name}</DialogTitle>
              <DialogDescription>
                Key: {inspected.key} · 作用域 {inspected.level}
              </DialogDescription>
              <Card variant="outlined" className="space-y-2 p-3 text-xs">
                <p className="text-text">{inspected.description || '无描述信息'}</p>
                {inspected.sourcePath ? (
                  <p className="font-mono text-meta text-text-muted break-all">
                    路径：{inspected.sourcePath}
                  </p>
                ) : null}
              </Card>
              <div className="flex justify-end">
                <DialogClose render={<Button size="sm" variant="secondary">关闭</Button>} />
              </div>
            </>
          ) : null}
        </DialogContent>
      </Dialog>
    </div>
  );
}
