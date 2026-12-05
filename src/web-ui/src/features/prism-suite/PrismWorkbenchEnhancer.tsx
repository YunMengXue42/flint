import React, { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { ChevronDown, ChevronUp, ChevronsDownUp, ListTree, Search } from 'lucide-react';
import { usePrismSuite } from './usePrismSuite';
import './PrismWorkbenchEnhancer.scss';

export interface PrismWorkbenchEnhancerProps {
  paneRef: React.RefObject<HTMLElement>;
  active?: boolean;
}

interface OutlineTurn {
  index: number;
  text: string;
  element: HTMLElement;
}

const MIN_CODE_FOLD_LINES = 48;
const USER_TURN_SELECTOR = [
  '[data-openbitfun-component="user-message"]',
  '.openbitfun-user-message',
  '.fc-user-message',
].join(', ');

function isEditableTarget(target: EventTarget | null): boolean {
  if (!(target instanceof HTMLElement)) return false;
  const tag = target.tagName.toUpperCase();
  if (tag === 'INPUT' || tag === 'TEXTAREA' || tag === 'SELECT') return true;
  if (target.isContentEditable || target.getAttribute('contenteditable') === 'true') return true;
  return Boolean(target.closest('[contenteditable="true"], input, textarea, select, [role="textbox"]'));
}

function pulseSonar(target: HTMLElement): void {
  target.removeAttribute('data-prism-sonar');
  // Force reflow so rapid jumps re-trigger the pulse cleanly.
  void target.offsetWidth;
  target.setAttribute('data-prism-sonar', 'active');
  window.setTimeout(() => {
    target.removeAttribute('data-prism-sonar');
  }, 780);
}

function countPreLines(pre: HTMLElement): number {
  const text = pre.textContent ?? '';
  if (text.length < MIN_CODE_FOLD_LINES) return 0;
  let lines = 1;
  for (let i = 0; i < text.length; i += 1) {
    if (text.charCodeAt(i) === 10) lines += 1;
  }
  return lines;
}

const UNENHANCED_PRE_SELECTOR = 'pre:not([data-prism-code-enhanced="true"])';

function isIgnoredMutationTarget(node: Node | null): boolean {
  const el = node instanceof HTMLElement ? node : node?.parentElement ?? null;
  if (!el) return true;
  return Boolean(
    el.closest(
      '.prism-workbench-outline, [data-prism-injected="true"], [data-openbitfun-component="chat-composer"], .prism-mascot-host',
    ),
  );
}

function nodeAffectsUserTurns(node: Node): boolean {
  if (!(node instanceof HTMLElement)) return false;
  return node.matches(USER_TURN_SELECTOR) || Boolean(node.querySelector(USER_TURN_SELECTOR));
}

function collectCandidatePresFromNode(node: Node, out: Set<HTMLElement>): void {
  if (!(node instanceof HTMLElement)) return;
  if (node.tagName === 'PRE') {
    if (node.dataset.prismCodeEnhanced !== 'true' && !node.closest('.prism-workbench-outline')) {
      out.add(node);
    }
    return;
  }
  const nested = node.querySelectorAll<HTMLElement>(UNENHANCED_PRE_SELECTOR);
  for (let i = 0; i < nested.length; i += 1) {
    const pre = nested[i];
    if (!pre.closest('.prism-workbench-outline')) {
      out.add(pre);
    }
  }
}

function classifyMutations(
  records: MutationRecord[],
  pendingPres: Set<HTMLElement>,
): { turnsDirty: boolean; hasWork: boolean } {
  let turnsDirty = false;
  const initialPreCount = pendingPres.size;

  for (const record of records) {
    if (isIgnoredMutationTarget(record.target)) continue;

    const targetEl = record.target instanceof HTMLElement
      ? record.target
      : record.target.parentElement;

    if (targetEl) {
      const enclosingPre = targetEl.closest<HTMLElement>(UNENHANCED_PRE_SELECTOR);
      if (enclosingPre && !enclosingPre.closest('.prism-workbench-outline')) {
        pendingPres.add(enclosingPre);
      }
      if (!turnsDirty && targetEl.closest(USER_TURN_SELECTOR)) {
        turnsDirty = true;
      }
    }

    for (let i = 0; i < record.addedNodes.length; i += 1) {
      const added = record.addedNodes[i];
      if (added.nodeType !== Node.ELEMENT_NODE) continue;
      collectCandidatePresFromNode(added, pendingPres);
      if (!turnsDirty && nodeAffectsUserTurns(added)) {
        turnsDirty = true;
      }
    }

    if (!turnsDirty) {
      for (let i = 0; i < record.removedNodes.length; i += 1) {
        const removed = record.removedNodes[i];
        if (removed.nodeType !== Node.ELEMENT_NODE) continue;
        if (nodeAffectsUserTurns(removed)) {
          turnsDirty = true;
          break;
        }
      }
    }
  }

  return {
    turnsDirty,
    hasWork: turnsDirty || pendingPres.size > initialPreCount,
  };
}

function turnsEqual(prev: OutlineTurn[], next: OutlineTurn[]): boolean {
  if (prev.length !== next.length) return false;
  for (let i = 0; i < prev.length; i += 1) {
    if (prev[i].element !== next[i].element || prev[i].text !== next[i].text) {
      return false;
    }
  }
  return true;
}

/**
 * Ch15 Workbench Deep-Surface Enhancer:
 *  - Sticky long-codebar + one-click fold/expand (>= 48 lines)
 *  - Floating prompt outline drawer with keyword search + sonar pulse jump
 *  - Alt+ArrowUp / Alt+ArrowDown turn navigation
 *  - One-click fold expanded tool/thinking steps
 *
 * Strictly bound to Prism Optical themes; completely tears down DOM annotations when inactive.
 */
export const PrismWorkbenchEnhancer: React.FC<PrismWorkbenchEnhancerProps> = ({
  paneRef,
  active = true,
}) => {
  const { workbenchEnhancerActive } = usePrismSuite();
  const enabled = workbenchEnhancerActive && active;

  const [turns, setTurns] = useState<OutlineTurn[]>([]);
  const [outlineOpen, setOutlineOpen] = useState(false);
  const [query, setQuery] = useState('');
  const [activeTurnIdx, setActiveTurnIdx] = useState<number>(-1);
  const [foldFeedback, setFoldFeedback] = useState<string | null>(null);
  const closeTimerRef = useRef<number | null>(null);

  const collectTurns = useCallback((): OutlineTurn[] => {
    const pane = paneRef.current;
    if (!pane) return [];
    const nodes = pane.querySelectorAll<HTMLElement>(USER_TURN_SELECTOR);
    const unique: HTMLElement[] = [];
    // querySelectorAll returns elements in document preorder, so any nested
    // match is always a descendant of the most recently kept ancestor.
    for (let i = 0; i < nodes.length; i += 1) {
      const node = nodes[i];
      const last = unique[unique.length - 1];
      if (last && last.contains(node)) continue;
      unique.push(node);
    }
    return unique
      .map((element, index) => {
        // Use textContent instead of innerText to avoid forcing synchronous layout/reflow.
        const raw = (element.textContent || '').replace(/\s+/g, ' ').trim();
        return {
          index,
          text: raw.slice(0, 120) || `第 ${index + 1} 轮提问`,
          element,
        };
      })
      .filter(item => item.text.length > 0);
  }, [paneRef]);

  // Enhance long code blocks (>= 48 lines) with a clean fold/expand pill and sticky header.
  const enhanceLongCodeBlocks = useCallback((candidates?: Iterable<HTMLElement>) => {
    const pane = paneRef.current;
    if (!pane) return;
    const pres = candidates ?? pane.querySelectorAll<HTMLElement>(UNENHANCED_PRE_SELECTOR);
    for (const pre of pres) {
      if (!pre.isConnected || pre.dataset.prismCodeEnhanced === 'true') continue;
      if (pre.closest('.prism-workbench-outline')) continue;
      const lines = countPreLines(pre);
      if (lines < MIN_CODE_FOLD_LINES) continue;

      pre.dataset.prismCodeEnhanced = 'true';
      pre.dataset.prismCodeLines = String(lines);
      pre.classList.add('prism-ch15-long-pre');

      const bar = document.createElement('div');
      bar.className = 'prism-ch15-code-bar';
      bar.setAttribute('data-prism-injected', 'true');

      const meta = document.createElement('span');
      meta.className = 'prism-ch15-code-bar__meta';
      meta.textContent = `${lines} 行代码`;

      const btn = document.createElement('button');
      btn.type = 'button';
      btn.className = 'prism-ch15-code-bar__btn';
      btn.textContent = `折叠 (${lines} 行)`;
      btn.addEventListener('click', event => {
        event.stopPropagation();
        const folded = pre.classList.toggle('is-prism-folded');
        btn.textContent = folded ? `展开 (${lines} 行)` : `折叠 (${lines} 行)`;
      });

      bar.appendChild(meta);
      bar.appendChild(btn);
      pre.insertBefore(bar, pre.firstChild);
    }
  }, [paneRef]);

  // Clean up all injected DOM bars on teardown or theme switch.
  const cleanupCodeBlocks = useCallback(() => {
    const pane = paneRef.current;
    if (!pane) return;
    pane.querySelectorAll('[data-prism-injected="true"]').forEach(el => el.remove());
    pane.querySelectorAll<HTMLElement>('[data-prism-code-enhanced="true"]').forEach(pre => {
      delete pre.dataset.prismCodeEnhanced;
      delete pre.dataset.prismCodeLines;
      pre.classList.remove('prism-ch15-long-pre', 'is-prism-folded');
    });
  }, [paneRef]);

  const jumpToTurn = useCallback((targetIndex: number, listOverride?: OutlineTurn[]) => {
    const list = listOverride ?? collectTurns();
    if (list.length === 0) return;
    const clamped = Math.max(0, Math.min(list.length - 1, targetIndex));
    const target = list[clamped];
    if (!target) return;
    setActiveTurnIdx(clamped);
    target.element.scrollIntoView({ behavior: 'smooth', block: 'start' });
    pulseSonar(target.element);
  }, [collectTurns]);

  const jumpRelative = useCallback((delta: -1 | 1) => {
    const list = collectTurns();
    if (list.length === 0) return;
    setTurns(list);
    let current = activeTurnIdx;
    if (current < 0 || current >= list.length) {
      const paneRect = paneRef.current?.getBoundingClientRect();
      const topThreshold = (paneRect?.top ?? 0) + 120;
      current = list.findIndex(item => item.element.getBoundingClientRect().top >= topThreshold - 40);
      if (current < 0) current = list.length - 1;
    }
    const next = Math.max(0, Math.min(list.length - 1, current + delta));
    jumpToTurn(next, list);
  }, [activeTurnIdx, collectTurns, jumpToTurn, paneRef]);

  const foldExpandedSteps = useCallback(() => {
    const pane = paneRef.current;
    if (!pane) return;
    let foldedCount = 0;

    // 1. Fold native <details open>
    pane.querySelectorAll<HTMLDetailsElement>('details[open]').forEach(details => {
      if (details.closest('.prism-workbench-outline')) return;
      details.open = false;
      foldedCount += 1;
    });

    // 2. Fold expanded tool / thinking toggle buttons inside the conversation list
    const toggles = Array.from(
      pane.querySelectorAll<HTMLButtonElement>(
        '[data-openbitfun-component="flow-chat-tool-card"] button[aria-expanded="true"], [data-openbitfun-component="thinking-card"] button[aria-expanded="true"]',
      ),
    );
    for (const btn of toggles) {
      btn.click();
      foldedCount += 1;
    }

    // 3. Also fold any long code blocks currently expanded
    pane.querySelectorAll<HTMLElement>('.prism-ch15-long-pre:not(.is-prism-folded)').forEach(pre => {
      pre.classList.add('is-prism-folded');
      const btn = pre.querySelector<HTMLButtonElement>('.prism-ch15-code-bar__btn');
      const lines = Number(pre.dataset.prismCodeLines) || countPreLines(pre);
      if (btn) btn.textContent = `展开 (${lines} 行)`;
      foldedCount += 1;
    });

    setFoldFeedback(foldedCount > 0 ? `已收起 ${foldedCount} 项` : '已是最简');
    window.setTimeout(() => setFoldFeedback(null), 1800);
  }, [paneRef]);

  const jumpRelativeRef = useRef(jumpRelative);
  jumpRelativeRef.current = jumpRelative;

  useEffect(() => {
    if (!enabled) {
      cleanupCodeBlocks();
      setTurns(prev => (prev.length === 0 ? prev : []));
      setOutlineOpen(false);
      return undefined;
    }

    const pane = paneRef.current;
    if (!pane) return undefined;

    let timer: number | null = null;
    let pendingTurnsDirty = false;
    const pendingPres = new Set<HTMLElement>();

    const flushPending = () => {
      if (pendingPres.size > 0) {
        const batch = Array.from(pendingPres);
        pendingPres.clear();
        enhanceLongCodeBlocks(batch);
      }
      if (pendingTurnsDirty) {
        pendingTurnsDirty = false;
        const nextTurns = collectTurns();
        setTurns(prev => (turnsEqual(prev, nextTurns) ? prev : nextTurns));
      }
    };

    const scheduleSync = (records: MutationRecord[]) => {
      const { turnsDirty, hasWork } = classifyMutations(records, pendingPres);
      if (turnsDirty) pendingTurnsDirty = true;
      if (!hasWork) return;
      if (timer !== null) window.clearTimeout(timer);
      timer = window.setTimeout(() => {
        timer = null;
        flushPending();
      }, 600);
    };

    // Initial full sync on activation.
    enhanceLongCodeBlocks();
    const initialTurns = collectTurns();
    setTurns(prev => (turnsEqual(prev, initialTurns) ? prev : initialTurns));

    const observer = new MutationObserver(scheduleSync);
    observer.observe(pane, { childList: true, subtree: true });

    const onKeyDown = (event: KeyboardEvent) => {
      if (!event.altKey || event.ctrlKey || event.metaKey || event.shiftKey) return;
      if (isEditableTarget(event.target)) return;
      if (event.key === 'ArrowUp') {
        event.preventDefault();
        jumpRelativeRef.current(-1);
      } else if (event.key === 'ArrowDown') {
        event.preventDefault();
        jumpRelativeRef.current(1);
      }
    };
    window.addEventListener('keydown', onKeyDown);

    return () => {
      observer.disconnect();
      window.removeEventListener('keydown', onKeyDown);
      if (timer !== null) window.clearTimeout(timer);
      pendingPres.clear();
      if (closeTimerRef.current !== null) {
        window.clearTimeout(closeTimerRef.current);
        closeTimerRef.current = null;
      }
      cleanupCodeBlocks();
    };
  }, [cleanupCodeBlocks, collectTurns, enabled, enhanceLongCodeBlocks, paneRef]);

  const filteredTurns = useMemo(() => {
    const q = query.trim().toLowerCase();
    if (!q) return turns;
    return turns.filter(item => item.text.toLowerCase().includes(q));
  }, [query, turns]);

  const openOutline = () => {
    if (closeTimerRef.current !== null) {
      window.clearTimeout(closeTimerRef.current);
      closeTimerRef.current = null;
    }
    setTurns(collectTurns());
    setOutlineOpen(true);
  };

  const scheduleCloseOutline = () => {
    if (closeTimerRef.current !== null) window.clearTimeout(closeTimerRef.current);
    closeTimerRef.current = window.setTimeout(() => {
      setOutlineOpen(false);
    }, 240);
  };

  if (!enabled || turns.length === 0) return null;

  return (
    <div
      className="prism-workbench-outline"
      data-testid="prism-workbench-enhancer"
      onMouseEnter={openOutline}
      onMouseLeave={scheduleCloseOutline}
    >
      <div className="prism-workbench-outline__rail">
        <button
          type="button"
          className="prism-workbench-outline__rail-btn"
          title="上一轮提问 (Alt+↑)"
          aria-label="上一轮提问"
          onClick={() => jumpRelative(-1)}
        >
          <ChevronUp size={13} />
        </button>
        <button
          type="button"
          className={`prism-workbench-outline__rail-trigger${outlineOpen ? ' is-open' : ''}`}
          title={`提问目录 (${turns.length} 轮)`}
          aria-label="提问目录"
          aria-expanded={outlineOpen}
          onClick={() => (outlineOpen ? setOutlineOpen(false) : openOutline())}
        >
          <ListTree size={13} />
          <span>{turns.length}</span>
        </button>
        <button
          type="button"
          className="prism-workbench-outline__rail-btn"
          title="下一轮提问 (Alt+↓)"
          aria-label="下一轮提问"
          onClick={() => jumpRelative(1)}
        >
          <ChevronDown size={13} />
        </button>
      </div>

      {outlineOpen && (
        <div className="prism-workbench-outline__popover" role="region" aria-label="提问导航大纲">
          <div className="prism-workbench-outline__header">
            <span className="prism-workbench-outline__title">
              提问导航 · {turns.length} 轮
            </span>
            <button
              type="button"
              className="prism-workbench-outline__fold-btn"
              onClick={foldExpandedSteps}
              title="一键收起已展开的工具步骤与长代码块"
            >
              <ChevronsDownUp size={12} />
              <span>{foldFeedback ?? '收起步骤'}</span>
            </button>
          </div>

          <div className="prism-workbench-outline__search">
            <Search size={12} aria-hidden="true" />
            <input
              type="text"
              value={query}
              placeholder="过滤本会话提问..."
              onChange={e => setQuery(e.target.value)}
            />
          </div>

          <div className="prism-workbench-outline__list">
            {filteredTurns.length === 0 ? (
              <div className="prism-workbench-outline__empty">无匹配提问</div>
            ) : (
              filteredTurns.map(turn => (
                <button
                  key={turn.index}
                  type="button"
                  className={`prism-workbench-outline__item${turn.index === activeTurnIdx ? ' is-active' : ''}`}
                  onClick={() => jumpToTurn(turn.index, turns)}
                >
                  <span className="prism-workbench-outline__idx">
                    {String(turn.index + 1).padStart(2, '0')}
                  </span>
                  <span className="prism-workbench-outline__text">{turn.text}</span>
                </button>
              ))
            )}
          </div>
          <div className="prism-workbench-outline__footer">
            快捷键 Alt + ↑ / ↓ 快速切换轮次
          </div>
        </div>
      )}
    </div>
  );
};
