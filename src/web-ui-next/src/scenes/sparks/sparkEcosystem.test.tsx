import { act, type ReactNode } from 'react';
import { createRoot, type Root } from 'react-dom/client';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { daemonSdk, type HostWindowSummary } from '@/daemon-sdk';
import { SparkRuntimeGrid } from './SparkRuntimeGrid';
import { SparksScene } from './SparksScene';
import { McpTools } from './McpTools';
import { PackageImport } from './PackageImport';
import { SkillMarketPanel } from './SkillMarketPanel';
import { openSparkWindow } from './sparkWindows';
import { useSparkPip } from './useSparkPip';
import { inspectPackage } from './sparkPackages';
import { canRemove, installSkill, readInventory, removeSkill, safeMarketUrl, searchMarket, type SkillReceipt } from './skillMarket';

(globalThis as Record<string, unknown>).IS_REACT_ACT_ENVIRONMENT = true;
const file = '/fixtures/clock.spark';
const inspection = { reviewId:'rev-1', review:{archivePath:file, archiveSha256:'abc',
  manifest:{id:'clock', name:'Clock',version:'1',permissions:['net']},
  permissions:[{permission:'net',description:'Outbound network access'}], files:[{path:'index.html',bytes:12}],
  totalBytes:12, warnings:[] }};
const marketId = 'skills-sh:https://example.test#org/repo@clock';
const item = { installId:marketId, name:'Clock',description:'Time helper',source:'org/repo' };
const record: SkillReceipt = { key:'user::openbitfun::clock', name:'Clock', level:'user',sourceSlot:'openbitfun',
  isBuiltin:false, installationId:marketId };

let root: Root;
let el: HTMLDivElement;
let closed: (() => void) | undefined;
let receipt: () => Promise<Partial<HostWindowSummary>>;
let visible: boolean;
beforeEach(() => {
  el = document.createElement('div'); document.body.appendChild(el); root = createRoot(el);
  visible = true;
  receipt = async () => ({label:'spark-pip',kind:'spark-pip',visible});
  vi.stubGlobal('__FLINT_DESKTOP_HOST__',{host:'electron',dialog:{open:vi.fn().mockResolvedValue(file)},
    transport:{listen:(ev: string, fn: () => void) => { if (ev === 'spark-pip-closed') closed=fn; return () => {}; }},
    window:{openAuxiliaryWindow:() => receipt(), listOpenWindows:async () => visible ? [{label:'spark-pip',kind:'spark-pip',visible:true}] : [],
      closeWindowByLabel:async () => { visible=false; closed?.(); return true; }}});
});
afterEach(async () => {
  await act(async () => root.unmount()); el.remove();
  vi.unstubAllGlobals(); vi.restoreAllMocks(); closed=undefined;
});
const render = (ui: ReactNode) => act(async () => { root.render(ui); });
const click = (label: string) => act(async () => {
  const btn = [...document.body.querySelectorAll('button')].find(b => b.textContent?.trim() === label);
  if (!btn) throw new Error('Missing button: ' + label);
  btn.click();
});

describe('Spark permissions and native navigation', () => {
  it('inspects without installing; cancel consumes no approval; confirm sends only the reviewed grant and handle', async () => {
    const invoke = vi.spyOn(daemonSdk.rpc,'invoke').mockResolvedValue(inspection);
    const refresh = vi.fn().mockResolvedValue(undefined);
    await render(<PackageImport onChanged={refresh} />);
    await click('导入 .spark包');
    expect(document.body.textContent).toContain('Outbound network access');
    expect(invoke).toHaveBeenCalledTimes(1);
    expect(invoke.mock.calls[0]?.slice(0,2)).toEqual(['flint_spark_bundle_inspect',{request:{archivePath:file}}]);
    await click('取消');
    expect(invoke).toHaveBeenCalledTimes(1);
    await click('导入 .spark包');
    invoke.mockResolvedValueOnce({sparkId:'clock',archiveSha256:'abc'});
    await click('批准以上权限并导入');
    expect(invoke.mock.lastCall?.slice(0,2)).toEqual(['flint_spark_bundle_import',{request:{reviewId:'rev-1',approved:['net']}}]);
    expect(refresh).toHaveBeenCalledOnce();
  });
  it('opens a separate stage surface, renders source as text, and deletes only after a named confirmation', async () => {
    const calls = vi.fn(async (options:{label:string; kind:string}) => ({label:options.label,kind:options.kind,visible:false}));
    const closeWindow = vi.fn().mockResolvedValue(false);
    const listeners = new Map<string,(p: unknown) => void>();
    vi.stubGlobal('__FLINT_DESKTOP_HOST__',{host:'electron',window:{openAuxiliaryWindow:calls,closeWindowByLabel:closeWindow},
      transport:{listen:(ev:string, fn:(p:unknown)=>void) => { listeners.set(ev,fn); return () => listeners.delete(ev); }}});
    const rpc = vi.spyOn(daemonSdk.rpc,'invoke').mockImplementation(async cmd => {
      if (cmd === 'flint_spark_list') return [{id:'clock',icon:'⏱'}];
      if (cmd === 'flint_spark_get') return {id:'clock',name:'Clock',source:{html:'<iframe src="about:blank"></iframe>',css:'body {}'}};
      if (cmd === 'flint_spark_delete') return null;
      throw new Error('Unexpected '+cmd);
    });
    const refresh = vi.fn().mockResolvedValue(undefined);
    const noop = async () => {};
    await render(<SparkRuntimeGrid sparks={[{sparkId:'clock',name:'Clock',status:'idle',pinned:false,pipOpen:false,description:''}]}
      activePipSparkId={null} pipCorner="br" onStart={noop} onStop={noop} onOpenPip={noop} onClosePip={noop} onSnapPip={noop} onChanged={refresh} />);
    await click('独立窗口');
    expect(calls).toHaveBeenCalledWith(expect.objectContaining({label:'spark-window-clock',kind:'auxiliary',alwaysOnTop:false,
      url:'spark://clock.localhost/?surface=stage'}));
    expect(el.querySelector('[data-testid="active-pip-banner"]')).toBeNull();
    await click('源码 / 日志');
    expect(document.querySelector('[role="dialog"] pre')?.textContent).toContain('<iframe');
    expect(document.querySelector('[role="dialog"] iframe')).toBeNull();
    await click('运行日志');
    await act(async () => listeners.get('spark://worker-event:clock')?.({appId:'clock',event:'timer',data:{message:'timer ready'}}));
    expect(document.querySelector('[role="dialog"]')?.textContent).toContain('timer ready');
    await click('删除Spark');
    expect(rpc.mock.calls.some(([cmd])=>cmd==='flint_spark_delete')).toBe(false);
    await click('取消');
    await click('源码 / 日志'); await click('删除Spark'); await click('确认永久删除');
    expect(rpc.mock.lastCall?.slice(0,2)).toEqual(['flint_spark_delete',{request:{sparkId:'clock'}}]);
    expect(refresh).toHaveBeenCalledOnce();
  });
  it('does not send SSH workspace paths to a local runtime or marketplace', async () => {
    const rpc=vi.spyOn(daemonSdk.rpc,'invoke');
    await render(<SparksScene sessionId={null} workspaceKind="remote" workspacePath="/remote/project" />);
    expect(el.textContent).toContain('远程工作区不支持本机扩展管理');
    expect(rpc).not.toHaveBeenCalled();
  });
  it('refuses an incomplete permission review rather than approving an empty list', async () => {
    vi.spyOn(daemonSdk.rpc,'invoke').mockResolvedValue({...inspection,review:{...inspection.review,permissions:[]}});
    await expect(inspectPackage(file)).rejects.toThrow('权限审阅不完整');
  });
  it('publishes only after the native load and clears a rejected reuse, including invisible receipts', async () => {
    function WindowProbe() {
      const api = useSparkPip();
      return <><button onClick={() => void api.open('clock','Clock').catch(() => {})}>open</button>
        <output>{api.pip?.id || 'none'}</output></>;
    }
    let resolve!: (r: Partial<HostWindowSummary>) => void;
    receipt = () => new Promise(r => { resolve=r; });
    await render(<WindowProbe />); await click('open');
    expect(el.querySelector('output')?.textContent).toBe('none');
    await act(async () => resolve({label:'spark-pip',kind:'spark-pip',visible:true}));
    expect(el.querySelector('output')?.textContent).toBe('clock');
    receipt = async () => { throw new Error('did-fail-load'); };
    await click('open'); expect(el.querySelector('output')?.textContent).toBe('none');
    receipt = async () => ({label:'spark-pip',kind:'spark-pip',visible:false});
    await expect(openSparkWindow('clock','Clock','pip')).rejects.toThrow(/未确认/);
    await expect(openSparkWindow('not/an/id','Bad','window')).rejects.toThrow(/ID/);
    vi.stubGlobal('__FLINT_DESKTOP_HOST__',{host:'electron',window:{}});
    await expect(openSparkWindow('clock','Clock','pip')).rejects.toThrow(/不支持/);
  });
});

describe('marketplace receipts and per-server MCP discovery', () => {
  it('uses qualified source + scope rather than a matching display name, and reports indeterminate installation on timeout', async () => {
    const invoke = vi.spyOn(daemonSdk.rpc,'invoke');
    invoke.mockResolvedValueOnce({skills:[item],sourceErrors:['Mirror unavailable']});
    await render(<SkillMarketPanel scope={{ workspaceId:'ws' }} inventory={{safeRemoval:true,
      skills:[{...record,installationId:'skillhub:https://other.test#clock'}]}} onChanged={async () => {}} />);
    expect(invoke.mock.calls[0]?.slice(0,2)).toEqual(['list_skill_market',{request:{query:'',limit:36,includeDiagnostics:true}}]);
    expect(el.textContent).toContain('Mirror unavailable');
    let reject!: (e: Error) => void;
    invoke.mockImplementationOnce(() => new Promise((_,no) => {reject=no;}));
    await click('安装');
    const progress = el.querySelector('[role="progressbar"][aria-label="安装中"]');
    expect(progress).not.toBeNull();
    expect(progress!.hasAttribute('aria-valuenow')).toBe(false);
    expect(invoke.mock.lastCall?.slice(0,2)).toEqual(['download_skill_market',{request:{packageId:marketId,level:'user'}}]);
    await act(async () => reject(new Error('RPC timed out')));
    expect(el.textContent).toContain('后台可能仍在处理');
    expect(el.textContent).not.toContain('已安装');
    await render(<SkillMarketPanel scope={{workspaceId:'ws'}} inventory={{skills:[record],safeRemoval:true}} onChanged={async () => {}} />);
    expect(el.textContent).toContain('已安装');
  });
  it('auto-loads recommendations, filters multiple sources via pills, refreshes, and renders safe detail links', async () => {
    const kejikeItem = {
      installId: 'skillhub:https://skill.kejike.top#kejike--image',
      name: 'Kejike 生图',
      description: '高质量中英文生图技能',
      source: 'https://skill.kejike.top',
      marketName: 'Kejike Skill 库',
      sourceId: 'kejike-skill',
      url: 'https://skill.kejike.top/space/kejike/image',
    };
    const skillsShItem = {
      installId: marketId,
      name: 'Clock',
      description: 'Time helper',
      source: 'org/repo',
      marketName: 'skills.sh',
      sourceId: 'skills-sh',
      url: 'javascript:alert(1)',
    };
    const invoke = vi.spyOn(daemonSdk.rpc, 'invoke').mockImplementation(async (method) => {
      if (method === 'get_skill_market_categories') {
        return {
          stats: { total: 11718, featured: 306, primaryCategories: 10 },
          categories: [{ code: 'frontend-design', name: '前端与 UI 设计', color: '#7ef2ff', count: 1106 }],
          hotTags: [{ tag: '前端美化', count: 2215 }],
        };
      }
      if (invoke.mock.calls.filter(c => c[0] === 'list_skill_market').length <= 1) {
        return { skills: [kejikeItem, skillsShItem], sourceErrors: [] };
      }
      return { skills: [kejikeItem], sourceErrors: [] };
    });
    await render(<SkillMarketPanel scope={{ workspaceId: 'ws' }} inventory={{ safeRemoval: true, skills: [] }} onChanged={async () => {}} />);
    expect(el.textContent).toContain('Kejike 生图');
    expect(el.textContent).toContain('Clock');
    // Raw installId is tucked into title rather than cluttering card text
    expect(el.textContent).not.toContain(kejikeItem.installId);
    expect(el.querySelector(`[title="${kejikeItem.installId}"]`)).not.toBeNull();
    // Safe external detail link renders for https:// URL and is omitted for javascript: URL
    const detailLink = el.querySelector<HTMLAnchorElement>('a[aria-label="查看 Kejike 生图 详情"]');
    expect(detailLink?.getAttribute('href')).toBe('https://skill.kejike.top/space/kejike/image');
    expect(detailLink?.getAttribute('rel')).toContain('noopener');
    expect(el.querySelector('a[aria-label="查看 Clock 详情"]')).toBeNull();
    expect(safeMarketUrl('javascript:alert(1)')).toBeNull();
    expect(safeMarketUrl('https://skill.kejike.top/space/global/demo')).toBe('https://skill.kejike.top/space/global/demo');
    // Source filter pills switch cleanly between all and single source
    await click('Kejike Skill 库');
    expect(el.textContent).toContain('Kejike 生图');
    expect(el.textContent).not.toContain('Clock');
    await click('全部');
    expect(el.textContent).toContain('Clock');
    // Refresh re-fetches the marketplace
    await click('刷新');
    expect(invoke.mock.calls.filter(c => c[0] === 'list_skill_market')).toHaveLength(2);
    expect(el.textContent).toContain('Kejike 生图');
    expect(el.textContent).not.toContain('Clock');
  });
  it('supports ranking boards, primary category & scene tag filters, and opens the rich usage guide modal', async () => {
    const richSkill = {
      installId: 'skillhub:https://skill.kejike.top#affaan-m--mailtrap-email-integration',
      name: 'mailtrap-email-integration',
      description: 'Mailtrap 事务邮件集成助手',
      oneLiner: 'Mailtrap 事务邮件集成助手，覆盖沙箱测试与域名核验。',
      author: 'affaan-m',
      stars: 253169,
      featured: true,
      globalRank: 303,
      categoryRank: 30,
      primaryCategory: 'backend-arch',
      primaryCategoryName: '后端与架构',
      useCaseTags: ['后端API', 'API集成'],
      source: 'https://skill.kejike.top',
      marketName: 'Kejike Skill 库',
      sourceId: 'kejike-skill',
      url: 'https://skill.kejike.top/skill/affaan-m--mailtrap-email-integration.html',
    };
    const invoke = vi.spyOn(daemonSdk.rpc, 'invoke').mockImplementation(async (method) => {
      if (method === 'get_skill_market_categories') {
        return {
          stats: { total: 11718, featured: 306, primaryCategories: 10 },
          categories: [{ code: 'backend-arch', name: '后端与架构', color: '#5b8cff', count: 1651 }],
          hotTags: [{ tag: '后端API', count: 2175 }],
        };
      }
      if (method === 'get_skill_market_detail') {
        return {
          slug: 'affaan-m--mailtrap-email-integration',
          displayName: 'mailtrap-email-integration',
          author: 'affaan-m',
          repo: 'affaan-m/ecc',
          stars: 253169,
          featured: true,
          globalRank: 303,
          categoryRank: 30,
          primaryCategoryName: '后端与架构',
          oneLiner: 'Mailtrap 事务邮件集成助手，覆盖沙箱测试与域名核验。',
          summaryZh: '由 affaan-m 维护的 Mailtrap 专项技能。',
          installCmd: 'npx skills add affaan-m/ecc --skill mailtrap-email-integration',
          guide: {
            whenToUse: ['需要集成事务邮件发送与沙箱测试时'],
            highlights: ['覆盖域名核验与 API 鉴权'],
            quickStart: ['执行 `npx skills add affaan-m/ecc --skill mailtrap-email-integration` 安装'],
            samplePrompt: '请使用 mailtrap 技能帮我接入事务邮件发送。',
          },
          relatedSkills: [{ slug: 'openclaw--acp-router', displayName: 'acp-router', stars: 389000, categoryRank: 2 }],
        };
      }
      return { skills: [richSkill], sourceErrors: [] };
    });

    await render(<SkillMarketPanel scope={{ workspaceId: 'ws' }} inventory={{ safeRemoval: true, skills: [] }} onChanged={async () => {}} />);
    expect(el.textContent).toContain('11,718 技能 · 10 大分类');
    expect(el.textContent).toContain('后端与架构');
    expect(el.textContent).toContain('#30');

    const clickContaining = (label: string) => act(async () => {
      const btn = [...document.body.querySelectorAll('button')].find(b => b.textContent?.includes(label));
      if (!btn) throw new Error('Missing button containing: ' + label);
      btn.click();
    });

    // Switch ranking board to featured
    await clickContaining('官方精选');
    expect(invoke.mock.calls.some(c => c[0] === 'list_skill_market' && (c[1] as { request?: { featured?: boolean } })?.request?.featured === true)).toBe(true);

    // Filter by category
    await clickContaining('后端与架构');
    expect(invoke.mock.calls.some(c => c[0] === 'list_skill_market' && (c[1] as { request?: { category?: string } })?.request?.category === 'backend-arch')).toBe(true);

    // Filter by scene tag
    await clickContaining('后端API');
    expect(invoke.mock.calls.some(c => c[0] === 'list_skill_market' && (c[1] as { request?: { tag?: string } })?.request?.tag === '后端API')).toBe(true);

    // Open rich detail guide modal (Base UI Dialog portals into document.body)
    await clickContaining('使用介绍');
    expect(document.body.textContent).toContain('什么时候用它');
    expect(document.body.textContent).toContain('需要集成事务邮件发送与沙箱测试时');
    expect(document.body.textContent).toContain('示例提问词（复制即用）');
    expect(document.body.textContent).toContain('请使用 mailtrap 技能帮我接入事务邮件发送。');
    expect(document.body.textContent).toContain('同类 Top 推荐');
    expect(document.body.textContent).toContain('acp-router');
  });
  it('supports pagination load-more, starter packs dialog, and favorites persistence', async () => {
    const first = {
      installId: 'skillhub:https://skill.kejike.top#vercel-labs--find-skills',
      name: 'find-skills',
      description: '发现并安装 Agent 技能',
      source: 'https://skill.kejike.top',
      marketName: 'Kejike Skill 库',
      sourceId: 'kejike-skill',
      stars: 3300000,
      globalRank: 1,
    };
    const second = {
      installId: 'skillhub:https://skill.kejike.top#anthropics--frontend-design',
      name: 'frontend-design',
      description: '前端精工设计技能',
      source: 'https://skill.kejike.top',
      marketName: 'Kejike Skill 库',
      sourceId: 'kejike-skill',
      stars: 866800,
      globalRank: 4,
    };
    const invoke = vi.spyOn(daemonSdk.rpc, 'invoke').mockImplementation(async (method, params) => {
      if (method === 'get_skill_market_categories') {
        return {
          stats: { total: 11718, featured: 306, primaryCategories: 10 },
          categories: [{ code: 'automation-tools', name: '效率与自动化', color: '#8ac5c0', count: 1356 }],
          hotTags: [{ tag: 'AI智能体', count: 1848 }],
        };
      }
      if (method === 'get_skill_market_collections') {
        return {
          collections: [{
            id: 'starter-essentials',
            name: '新机必装 5 件套',
            badge: '入门推荐',
            color: '#7ef2ff',
            desc: '覆盖找技能与代码审查',
            count: 2,
            skills: [
              { slug: 'vercel-labs--find-skills', displayName: 'find-skills', oneLiner: '智能找技能', stars: 3300000 },
              { slug: 'anthropics--frontend-design', displayName: 'frontend-design', oneLiner: '前端设计', stars: 866800 },
            ],
          }],
        };
      }
      const req = (params as { request?: { page?: number } })?.request;
      if (req?.page === 1) {
        return { skills: [second], sourceErrors: [], total: 2, page: 1, hasMore: false };
      }
      return { skills: [first], sourceErrors: [], total: 2, page: 0, hasMore: true };
    });

    await render(<SkillMarketPanel scope={{ workspaceId: 'ws' }} inventory={{ safeRemoval: true, skills: [] }} onChanged={async () => {}} />);
    expect(el.textContent).toContain('新机必装 5 件套');
    expect(el.textContent).toContain('加载更多');

    const loadMoreBtn = [...el.querySelectorAll('button')].find(b => b.textContent?.includes('加载更多'));
    expect(loadMoreBtn).toBeDefined();
    await act(async () => { loadMoreBtn!.click(); });
    expect(invoke.mock.calls.some(c => c[0] === 'list_skill_market' && (c[1] as { request?: { page?: number } })?.request?.page === 1)).toBe(true);
    expect(el.textContent).toContain('find-skills');
    expect(el.textContent).toContain('frontend-design');

    // Toggle favorite on first card and open starter pack dialog
    const favBtn = el.querySelector<HTMLButtonElement>('button[aria-label="收藏 find-skills"]');
    expect(favBtn).not.toBeNull();
    await act(async () => { favBtn!.click(); });
    expect(el.textContent).toContain('收藏');

    const colBtn = [...el.querySelectorAll('button')].find(b => b.textContent?.includes('新机必装 5 件套'));
    expect(colBtn).toBeDefined();
    await act(async () => { colBtn!.click(); });
    expect(document.body.textContent).toContain('一键安装未装技能 (2)');
    window.localStorage?.removeItem('flint.skillMarket.favorites.v1');
  });
  it('forwards optional sourceId to list_skill_market and search_skill_market when provided', async () => {
    const invoke = vi.spyOn(daemonSdk.rpc, 'invoke').mockResolvedValue({ skills: [], sourceErrors: [] });
    await searchMarket('', { sourceId: 'kejike-skill' });
    expect(invoke.mock.calls[0]?.slice(0, 2)).toEqual([
      'list_skill_market',
      { request: { query: '', limit: 36, includeDiagnostics: true, sourceId: 'kejike-skill' } },
    ]);
    await searchMarket('生图', { sourceId: 'kejike-skill' });
    expect(invoke.mock.calls[1]?.slice(0, 2)).toEqual([
      'search_skill_market',
      { request: { query: '生图', limit: 36, includeDiagnostics: true, sourceId: 'kejike-skill' } },
    ]);
  });
  it('requires a provider-qualified package, sends the exact project scope and checks the installation receipt', async () => {
    const invoke = vi.spyOn(daemonSdk.rpc,'invoke').mockResolvedValue({package:marketId,level:'project',installedSkills:['clock']});
    const scope = {workspacePath:'/fixture',workspaceId:'ws'};
    await expect(installSkill({...item,installId:'/untrusted/path'},'project',scope)).rejects.toThrow(/来源/);
    await expect(installSkill(item,'project',{})).rejects.toThrow(/目标项目/);
    expect(invoke).not.toHaveBeenCalled();
    await installSkill(item,'project',scope);
    expect(invoke.mock.lastCall?.slice(0,2)).toEqual(['download_skill_market',{request:{level:'project',packageId:marketId,...scope}}]);
    invoke.mockResolvedValue({package:'different',level:'project',installedSkills:['clock']});
    await expect(installSkill(item,'project',scope)).rejects.toThrow(/安装回执/);
  });
  it('disables removal on old hosts, builtins and unowned files; rechecks import identity at confirmation', async () => {
    expect(canRemove(record,false)).toBe(false);
    expect(canRemove({...record,isBuiltin:true},true)).toBe(false);
    expect(canRemove({...record,installationId:undefined},true)).toBe(false);
    const invoke = vi.spyOn(daemonSdk.rpc,'invoke').mockResolvedValueOnce([record]);
    expect((await readInventory({})).safeRemoval).toBe(false);
    const imported = {...record,installationId:undefined, importOrigin:{importId:'import-A'}};
    invoke.mockResolvedValueOnce({importOperationsVersion:3,skills:[{...imported,importOrigin:{importId:'import-B'}}]});
    await expect(removeSkill(imported,{})).rejects.toThrow(/来源已变化/);
    expect(invoke.mock.calls.some(([cmd]) => cmd === 'delete_skill')).toBe(false);
    invoke.mockResolvedValueOnce({importOperationsVersion:3,skills:[imported]}).mockResolvedValueOnce('deleted');
    await removeSkill(imported,{workspaceId:'ws'});
    expect(invoke.mock.lastCall?.slice(0,2)).toEqual(['delete_skill',{request:{skillKey:imported.key,expectedImportId:'import-A',workspaceId:'ws'}}]);
  });
  it('requests live tools for the selected connected server, labels cached tools and ignores replaced reads', async () => {
    let resolve!: (value: unknown) => void;
    const invoke = vi.spyOn(daemonSdk.rpc,'invoke').mockImplementationOnce(() => new Promise(r => {resolve=r;}));
    await render(<McpTools id="first" connected />);
    expect(invoke.mock.calls[0]?.[1]).toEqual({request:{serverId:'first',refresh:true}});
    invoke.mockResolvedValueOnce([{serverId:'second',name:'docs-list'}]);
    await render(<McpTools id="second" connected={false} />);
    await act(async () => resolve([{serverId:'first',name:'stale-tool'}]));
    expect(el.textContent).toContain('离线缓存');
    expect(el.textContent).toContain('docs-list'); expect(el.textContent).not.toContain('stale-tool');
  });
});
