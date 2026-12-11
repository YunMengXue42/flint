import { useCallback, useEffect, useRef } from 'react';
import { hasOverlayLayers } from '@openbitfun/ui';
import { useShortcut } from '@/infrastructure/hooks/useShortcut';
import { shortcutManager } from '@/infrastructure/services/ShortcutManager';
import { isImeOwnedKeyboardEvent } from '@/shared/utils/ime';
import { GLOBAL_SEARCH_SHORTCUT } from './globalSearchShortcut';
import { useGlobalSearchStore } from './globalSearchStore';

const INACTIVE_SURFACE = '[inert], [hidden], [aria-hidden="true"]';
const MODAL_SURFACE = 'dialog[open], [aria-modal="true"], [role="alertdialog"]';

function hasBlockingModalSurface(): boolean {
  if (typeof document === 'undefined') return false;
  return Array.from(document.querySelectorAll(MODAL_SURFACE))
    .some(surface => !surface.closest(INACTIVE_SURFACE));
}

/**
 * Lightweight pre-mount shortcut bridge for Global Search.
 *
 * Keeps the heavy federated search providers and ~1.25 MB capability catalog
 * out of the initial startup chunk until the user first opens search via
 * Ctrl+K / Alt+F or the sidebar search button. Once `GlobalSearchRoot` mounts,
 * it takes over shortcut ownership and this trigger unmounts.
 */
export function GlobalSearchShortcutTrigger(): null {
  const openSearch = useGlobalSearchStore((state) => state.openSearch);
  const composingTarget = useRef<EventTarget | null>(null);

  const canOpen = useCallback((event: KeyboardEvent) => {
    const composing = composingTarget.current !== null && composingTarget.current === event.target;
    if (event.defaultPrevented || event.repeat || isImeOwnedKeyboardEvent(event, composing)) {
      return false;
    }
    if (
      event.target instanceof Element
      && event.target.closest('[data-shortcut-scope="editor"], [data-shortcut-scope="terminal"], .monaco-editor, .xterm')
    ) {
      return false;
    }
    if (hasOverlayLayers()) return false;
    return !hasBlockingModalSurface();
  }, []);

  useShortcut(
    GLOBAL_SEARCH_SHORTCUT.id,
    GLOBAL_SEARCH_SHORTCUT.config,
    () => openSearch(),
    { priority: 20, description: GLOBAL_SEARCH_SHORTCUT.descriptionKey, when: canOpen },
  );

  useEffect(() => {
    const startComposition = (event: CompositionEvent) => { composingTarget.current = event.target; };
    const endComposition = () => { composingTarget.current = null; };
    const handleSecondaryShortcut = (event: KeyboardEvent) => {
      if (
        !event.altKey || event.ctrlKey || event.metaKey || event.shiftKey
        || event.key.toLowerCase() !== 'f'
        || !shortcutManager.isShortcutEnabled()
        || !canOpen(event)
      ) {
        return;
      }
      event.preventDefault();
      event.stopPropagation();
      openSearch();
    };
    document.addEventListener('compositionstart', startComposition, true);
    document.addEventListener('compositionend', endComposition, true);
    document.addEventListener('focusout', endComposition, true);
    document.addEventListener('keydown', handleSecondaryShortcut);
    return () => {
      document.removeEventListener('compositionstart', startComposition, true);
      document.removeEventListener('compositionend', endComposition, true);
      document.removeEventListener('focusout', endComposition, true);
      document.removeEventListener('keydown', handleSecondaryShortcut);
    };
  }, [canOpen, openSearch]);

  return null;
}
