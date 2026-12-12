/// <reference types="vitest/importMeta" />
// @vitest-environment jsdom
/** Optimized viewer/editor for `.plan.md` files (frontmatter + markdown body). */

import { OverflowText, Button, Icon, IconButton, Input, Tooltip } from '@openbitfun/ui';
import React, { useState, useEffect, useCallback, useMemo, useRef } from 'react';
import { Loader2, AlertCircle, FileText } from 'lucide-react';
import yaml from 'yaml';
import { MEditor } from '../meditor';
import type { EditorInstance } from '../meditor';
import { createLogger } from '@/shared/utils/logger';
import { LoadingState } from '@openbitfun/ui';
import { useI18n } from '@/infrastructure/i18n';
import { confirmDialogChoice } from '@/infrastructure/confirm-dialog';
import { workspaceAPI } from '@/infrastructure/api/service-api/WorkspaceAPI';
import { fileSystemService } from '@/tools/file-system/services/FileSystemService';
import { getActiveSurfaceScope } from '@/infrastructure/peer-device/deviceSurface';
import { planBuildStateService, type PlanBuildStatus } from '@/shared/services/PlanBuildStateService';
import { planBuildPrompt } from '@/shared/plan/planBuildPrompt';
import { globalEventBus } from '@/infrastructure/event-bus';
import { basenamePath, dirnameAbsolutePath } from '@/shared/utils/pathUtils';
import { useOptionalCurrentWorkspace } from '@/infrastructure/contexts/WorkspaceContext';
import { useEditorDocument } from '../services/EditorDocument';
import { useContentResourceStore } from '@/app/workbench/contentResourceStore';
import { useAgentCanvasStore, useGitCanvasStore, useBottomTerminalCanvasStore } from '@/app/components/panels/content-canvas/stores';
import { canvasTabDocumentId } from '@/app/components/panels/content-canvas/types/tab';
import './PlanViewer.scss';

const log = createLogger('PlanViewer');

// Styles used by markdown rendering (math).
import 'katex/dist/katex.min.css';

interface PlanTodo {
  id: string;
  content: string;
  status?: string;
}

interface PlanData {
  name: string;
  overview: string;
  todos: PlanTodo[];
}

type YamlEditorPlacement = 'none' | 'inline' | 'trailing';

export interface PlanViewerProps {
  /** File path */
  filePath: string;
  /** Workspace identity that owns the plan file. */
  workspaceId?: string;
  /** Workspace path */
  workspacePath?: string;
  /** File name */
  fileName?: string;
  /** Jump to specified line number */
  jumpToLine?: number;
  /** Jump to specified column number */
  jumpToColumn?: number;
}

type PlanFields = { body: string; yaml: string };
const serialized = ({ body, yaml }: PlanFields) => yaml ? `---\n${yaml}\n---\n\n${body}` : body;
const sameFields = (a: PlanFields, b: PlanFields) => a.body === b.body && a.yaml === b.yaml;

function splitPlan(content: string): PlanFields {
  const match = /^---\r?\n([\s\S]*?)\r?\n---(?:\r?\n)*/.exec(content);
  return match ? { yaml: match[1], body: content.slice(match[0].length).trim() } : { yaml: '', body: content };
}

function metadata(rawYaml: string): PlanData | null {
  if (!rawYaml) return null;
  const { name = '', overview = '', todos = [] } = yaml.parse(rawYaml) ?? {};
  return { name, overview, todos };
}

/** One instance per document. Capture bytes synchronously, serialize writes,
 * and acknowledge only the revision that actually reached its owning host. */
class PlanBuffer {
  draft: PlanFields = { yaml: '', body: '' };
  saved = this.draft;
  revision = 0;
  dirty = false;
  pending = 0;
  private tail: Promise<unknown> = Promise.resolve();

  load(draft: PlanFields) {
    this.revision++;
    this.draft = this.saved = draft;
    this.dirty = false;
  }

  edit(draft: PlanFields, inputChanged = false) {
    if (!inputChanged && sameFields(this.draft, draft)) return;
    this.revision++;
    this.draft = draft;
    this.dirty = this.pending > 0 || !sameFields(this.saved, draft);
  }

  save(current: () => boolean, write: (content: string) => Promise<void>, acknowledge: () => void): Promise<boolean> {
    if (!current()) return Promise.resolve(false);
    if (!this.dirty && !this.pending) return Promise.resolve(true);
    const { draft, revision } = this;
    this.pending++;
    const result = this.tail.then(async () => {
      if (!current()) return false;
      await write(serialized(draft));
      if (!current()) return false;
      this.saved = draft; // disk baseline, not an acknowledgement of newer edits
      if (this.revision !== revision) {
        this.dirty = true;
        return false;
      }
      this.dirty = false;
      acknowledge();
      return true;
    }).finally(() => { this.pending--; });
    this.tail = result.catch(() => {}); // a failed write must not poison the retry queue
    return result;
  }
}

type PlanDocument = NonNullable<ReturnType<typeof useEditorDocument>>;
const retainedPlans = new WeakMap<PlanDocument, { identity: string; buffer: PlanBuffer }>();

// Both workbench and canvas close guards consult the tab's dirty flag. Publish
// to the owning document ID, never to the currently selected tab or a bare path.
function publishPlanDirty(doc: PlanDocument, dirty: boolean) {
  const resources = useContentResourceStore.getState();
  for (const resource of Object.values(resources.resources)) {
    if (resource.documentId === doc.id && resource.isDirty !== dirty) resources.update(resource.id, { isDirty: dirty });
  }
  for (const store of [useAgentCanvasStore, useGitCanvasStore, useBottomTerminalCanvasStore]) {
    const state = store.getState();
    for (const group of ['primary', 'secondary', 'tertiary'] as const) {
      for (const tab of state[`${group}Group`].tabs) {
        if (canvasTabDocumentId(tab) !== doc.id || tab.isDirty === dirty) continue;
        state.setTabDirty(tab.id, group, dirty);
        if (dirty && tab.state === 'preview') state.promoteTab(tab.id, group);
      }
    }
  }
}

type TodoRow = { key: string; todo: PlanTodo; value: string; added?: boolean };
type TodoPanel = { placement: 'inline' | 'trailing'; originalYaml: string; rows: TodoRow[] };

const PlanViewer: React.FC<PlanViewerProps> = props => {
  const doc = useEditorDocument();
  const { workspace } = useOptionalCurrentWorkspace();
  const surface = getActiveSurfaceScope();
  const origin = doc?.scope;
  const ownerId = origin?.workspaceId ?? props.workspaceId;
  const ownerPath = origin?.workspacePath ?? props.workspacePath;
  // Never combine tab A's ID with the active tab B's connection or root.
  const matching = (ownerId ? workspace?.id === ownerId : !ownerPath || workspace?.rootPath === ownerPath)
    ? workspace : undefined;
  const workspaceId = ownerId ?? (!origin ? matching?.id : undefined);
  const workspacePath = ownerPath ?? (!origin ? matching?.rootPath : undefined) ?? '';
  const connectionId = origin ? origin.remoteConnectionId : matching?.connectionId;
  const conflict = !!(origin?.workspaceId && props.workspaceId && origin.workspaceId !== props.workspaceId)
    || (origin !== undefined && origin.surfaceId !== surface.surfaceId)
    || (workspaceId !== undefined && !workspaceId.trim())
    || (matching?.workspaceKind === 'remote' && !connectionId && !workspaceId);
  const identity = surface.key(doc?.id, workspaceId, workspaceId ? undefined : workspacePath, connectionId, props.filePath);
  return <PlanEditor key={JSON.stringify([identity, surface.epoch, conflict])} {...props}
    workspaceId={workspaceId} workspacePath={workspacePath} connectionId={connectionId}
    identity={identity} doc={doc} surface={surface} conflict={conflict}
    watchLocal={!!matching && matching.workspaceKind !== 'remote' && !connectionId && !conflict} />;
};

const PlanEditor: React.FC<PlanViewerProps & {
  identity: string; doc: PlanDocument | null; connectionId?: string;
  surface: ReturnType<typeof getActiveSurfaceScope>; conflict: boolean; watchLocal: boolean;
}> = ({ filePath, fileName, workspaceId: effectiveWorkspaceId, workspacePath: effectiveWorkspacePath = '',
  connectionId: effectiveRemoteConnectionId, identity, doc, surface, conflict, watchLocal }) => {
  const { t } = useI18n('tools');
  const planFileRef = useMemo(() => ({
    planFilePath: filePath, workspaceId: effectiveWorkspaceId, workspacePath: effectiveWorkspacePath,
    remoteConnectionId: effectiveRemoteConnectionId,
  }), [effectiveRemoteConnectionId, effectiveWorkspaceId, effectiveWorkspacePath, filePath]);
  const assertOwner = useCallback(() => {
    surface.assertCurrent('access plan document');
    if (conflict) throw new Error('Conflicting plan document owner');
  }, [conflict, surface]);
  const readPlanContent = useCallback(async () => {
    assertOwner();
    return effectiveWorkspaceId
      ? workspaceAPI.readWorkspaceFile(effectiveWorkspaceId, filePath, undefined, effectiveRemoteConnectionId)
      : workspaceAPI.readFileContent(filePath, undefined, effectiveRemoteConnectionId, effectiveWorkspacePath);
  }, [assertOwner, effectiveRemoteConnectionId, effectiveWorkspaceId, effectiveWorkspacePath, filePath]);
  const writePlanContent = useCallback(async (content: string) => {
    assertOwner();
    return effectiveWorkspaceId
      ? workspaceAPI.writeWorkspaceFile(effectiveWorkspaceId, filePath, content, effectiveRemoteConnectionId)
      : workspaceAPI.writeFileContent(effectiveWorkspacePath, filePath, content, effectiveRemoteConnectionId);
  }, [assertOwner, effectiveRemoteConnectionId, effectiveWorkspaceId, effectiveWorkspacePath, filePath]);

  const [buffer] = useState(() => {
    const retained = doc && retainedPlans.get(doc);
    return retained && retained.identity === identity ? retained.buffer : new PlanBuffer();
  });
  const [view, setView] = useState({ draft: buffer.draft, dirty: buffer.dirty });
  const { body: planContent, yaml: yamlContent } = view.draft;
  const hasUnsavedChanges = view.dirty;
  const [loading, setLoading] = useState(!buffer.dirty);
  const [error, setError] = useState<string | null>(null);
  const [saveError, setSaveError] = useState<string | null>(null);
  const [planData, setPlanData] = useState<PlanData | null>(() => {
    try { return metadata(buffer.saved.yaml); } catch { return null; }
  });
  const [buildStatus, setBuildStatus] = useState<PlanBuildStatus>(() =>
    filePath ? planBuildStateService.getBuildStatus(planFileRef) : 'build');
  const [yamlEditorPlacement, setYamlEditorPlacement] = useState<YamlEditorPlacement>('none');
  const [isTodosExpanded, setIsTodosExpanded] = useState(false);
  const [todoPanel, setTodoPanel] = useState<TodoPanel | null>(null);
  const isEditingYaml = yamlEditorPlacement !== 'none';
  const editorRef = useRef<EditorInstance>(null);
  const yamlEditorRef = useRef<EditorInstance>(null);
  const active = useRef(false);
  const readSequence = useRef(0);
  const lastPublished = useRef<boolean | undefined>(undefined);
  const externalDiskChangedRef = useRef(false);

  React.useLayoutEffect(() => {
    active.current = true;
    if (doc) retainedPlans.set(doc, { identity, buffer });
    return () => { active.current = false; readSequence.current++; };
  }, [doc, identity, buffer]);
  const current = useCallback(() => active.current && surface.isCurrent()
    && (!doc || retainedPlans.get(doc)?.buffer === buffer), [surface, doc, buffer]);
  const publish = useCallback(() => {
    setView({ draft: buffer.draft, dirty: buffer.dirty });
    if (doc) {
      doc.capture(serialized(buffer.draft), buffer.dirty, serialized(buffer.saved));
      if (lastPublished.current !== buffer.dirty) publishPlanDirty(doc, buffer.dirty);
      lastPublished.current = buffer.dirty;
    }
  }, [buffer, doc]);

  const basePath = useMemo(() => {
    if (!filePath) return undefined;
    const normalizedPath = filePath.replace(/\\/g, '/');
    const lastSlashIndex = normalizedPath.lastIndexOf('/');
    if (lastSlashIndex >= 0) {
      return normalizedPath.substring(0, lastSlashIndex);
    }
    return undefined;
  }, [filePath]);

  const displayFileName = useMemo(() => {
    if (fileName) return fileName;
    return basenamePath(filePath);
  }, [filePath, fileName]);

  const hasTodos = !!(planData?.todos && planData.todos.length > 0);

  const loadFileContent = useCallback(async (fromWatcher = false) => {
    if (!filePath || buffer.dirty || buffer.pending) {
      if (fromWatcher && buffer.dirty) {
        externalDiskChangedRef.current = true;
      }
      if (current()) setLoading(false);
      return;
    }
    const sequence = ++readSequence.current;
    const revision = buffer.revision;
    const stillCurrent = () => current() && readSequence.current === sequence;
    setError(null);
    try {
      const content = await readPlanContent();
      // A watcher (including one triggered by our own write) must not
      // overwrite a draft edited while its read was outstanding.
      if (!stillCurrent() || buffer.revision !== revision || buffer.dirty || buffer.pending) return;
      const fields = splitPlan(content);
      setPlanData(metadata(fields.yaml));
      buffer.load(fields);
      externalDiskChangedRef.current = false;
      setSaveError(null);
      publish();
    } catch (err) {
      if (!stillCurrent() || buffer.revision !== revision) return;
      log.error('Failed to load file', err);
      const msg = String(err);
      setError(t(msg.includes('No such file') || msg.includes('does not exist')
        ? 'editor.common.fileNotFound' : /permission/i.test(msg) ? 'editor.common.permissionDenied' : 'editor.common.loadFailed'));
    } finally {
      if (stillCurrent()) setLoading(false);
    }
  }, [buffer, current, filePath, publish, readPlanContent, t]);

  useEffect(() => {
    loadFileContent();
  }, [loadFileContent]);

  useEffect(() => {
    if (!filePath || !watchLocal) return;

    const normalizedPlanPath = filePath.replace(/\\/g, '/');
    const dirPath = dirnameAbsolutePath(filePath);

    if (!dirPath) {
      return;
    }

    let debounceTimer: ReturnType<typeof setTimeout> | null = null;

    const unwatch = fileSystemService.watchFileChanges(dirPath, (event) => {
      const eventPath = event.path.replace(/\\/g, '/');
      if (eventPath !== normalizedPlanPath) return;
      if (event.type !== 'modified') return;

      if (debounceTimer) {
        clearTimeout(debounceTimer);
      }
      debounceTimer = setTimeout(() => {
        void loadFileContent(true);
      }, 300);
    });

    return () => {
      unwatch();
      if (debounceTimer) {
        clearTimeout(debounceTimer);
      }
    };
  }, [filePath, loadFileContent, watchLocal]);

  // Subscribe to shared build state service for cross-component sync.
  useEffect(() => {
    if (!filePath) return;

    setBuildStatus(planBuildStateService.getBuildStatus(planFileRef));
    const unsubscribe = planBuildStateService.subscribe(planFileRef, setBuildStatus);

    return unsubscribe;
  }, [filePath, planFileRef]);

  const remainingTodos = useMemo(() => {
    if (!planData?.todos) return 0;
    return planData.todos.filter(t => t.status !== 'completed').length;
  }, [planData]);

  const changeDraft = useCallback((patch: Partial<PlanFields>, inputChanged = false) => {
    buffer.edit({ ...buffer.draft, ...patch }, inputChanged);
    publish();
  }, [buffer, publish]);
  const handleContentChange = useCallback((body: string) => changeDraft({ body }), [changeDraft]);
  const handleYamlChange = useCallback((yaml: string) => changeDraft({ yaml }), [changeDraft]);

  const saveFileContent = useCallback(async () => {
    try {
      if (!current()) return false;
      if (!buffer.dirty && !buffer.pending) { setTodoPanel(null); return true; }
      if (externalDiskChangedRef.current && filePath) {
        const diskContent = await readPlanContent();
        if (!current()) return false;
        if (diskContent !== serialized(buffer.saved)) {
          const choice = await confirmDialogChoice({
            title: t('editor.codeEditor.saveConflictTitle'),
            message: t('editor.codeEditor.saveConflictDetail'),
            type: 'warning',
            confirmText: t('editor.codeEditor.overwriteSave'),
            secondaryText: t('editor.codeEditor.reloadFromDisk'),
            confirmDanger: true,
          });
          if (!current()) return false;
          if (choice === 'cancel') return false;
          if (choice === 'secondary') {
            const fields = splitPlan(diskContent);
            setPlanData(metadata(fields.yaml));
            buffer.load(fields);
            externalDiskChangedRef.current = false;
            setSaveError(null);
            setTodoPanel(null);
            publish();
            return true;
          }
        }
        externalDiskChangedRef.current = false;
      }
      const acknowledged = await buffer.save(current, writePlanContent, () => {
        editorRef.current?.markSaved?.();
        yamlEditorRef.current?.markSaved?.();
        externalDiskChangedRef.current = false;
        setSaveError(null);
        setTodoPanel(null);
        try { setPlanData(metadata(buffer.draft.yaml)); }
        catch (err) { log.warn('YAML parse failed', err); }
        publish();
      });
      if (current()) globalEventBus.emit('file-tree:refresh');
      return acknowledged;
    } catch (err) {
      if (current()) {
        log.error('Failed to save file', err);
        setSaveError(t('editor.common.saveFailedWithMessage', { message: err instanceof Error ? err.message : String(err) }));
      }
      throw err;
    }
  }, [buffer, current, filePath, publish, readPlanContent, t, writePlanContent]);

  React.useLayoutEffect(() => doc?.registerSaveParticipant('plan-viewer', async () => {
    if (!await saveFileContent()) throw new Error('Plan document changed during save');
  }), [doc, saveFileContent]);

  const handleSave = useCallback(() => {
    const pending = saveFileContent();
    // DOM shortcuts/buttons do not await handlers. The UI reports the failure;
    // an awaiting caller still receives the original rejection.
    void pending.catch(() => {});
    return pending;
  }, [saveFileContent]);

  // Todo edits stage YAML in the same revisioned buffer as raw YAML and body
  // edits. Parse the live draft YAML so unsaved YAML edits are never overwritten
  // by stale saved `planData`.
  const startTodoEdit = (placement: 'inline' | 'trailing') => {
    if (todoPanel) return;
    let livePlanData = planData;
    try {
      livePlanData = metadata(buffer.draft.yaml) ?? planData;
    } catch {
      // Fall back to last valid metadata if draft YAML is temporarily invalid.
    }
    if (!livePlanData) return;
    setTodoPanel({ placement, originalYaml: buffer.draft.yaml,
      rows: livePlanData.todos.map((todo, index) => ({ key: todo.id || String(index), todo, value: todo.content })) });
  };
  const changeTodoRows = (rows: TodoRow[]) => {
    if (!todoPanel) return;
    try {
      const parsed = yaml.parse(buffer.draft.yaml) || {};
      parsed.todos = rows.filter(row => !row.added || row.value.trim()).map(({ todo, value }) => ({
        ...todo, content: value.trim() || todo.content,
      }));
      changeDraft({ yaml: yaml.stringify(parsed).trimEnd() }, true);
      setTodoPanel({ ...todoPanel, rows });
    } catch (err) {
      setSaveError(t('editor.common.saveFailedWithMessage', { message: String(err) }));
    }
  };
  const cancelTodoEdit = () => {
    if (todoPanel) changeDraft({ yaml: todoPanel.originalYaml });
    setTodoPanel(null);
  };
  const openYamlEditor = (placement: 'inline' | 'trailing') => {
    setTodoPanel(null);
    if (placement === 'inline') setIsTodosExpanded(true);
    setYamlEditorPlacement(placement);
  };
  const closeYamlEditor = () => setYamlEditorPlacement('none');

  const renderSharedTodoPanel = (placement: 'inline' | 'trailing') => {
    const isInline = placement === 'inline';
    const isYamlEditingInPanel = yamlEditorPlacement === placement;
    const isPanelEditing = todoPanel?.placement === placement;
    const rows = isPanelEditing ? todoPanel.rows : (planData?.todos ?? []).map((todo, index) =>
      ({ key: todo.id || String(index), todo, value: todo.content }));
    const addTodo = () => {
      const key = `new-${crypto.randomUUID()}`;
      changeTodoRows([...rows, { key, todo: { id: key, content: '', status: 'pending' }, value: '', added: true }]);
    };

    const panelClassName = placement === 'trailing'
      ? `plan-viewer-todos plan-viewer-todos--trailing ${isEditingYaml ? 'plan-viewer-todos--yaml-editing' : ''}`
      : `plan-viewer-todos ${isTodosExpanded ? 'plan-viewer-todos--expanded' : ''} ${isEditingYaml ? 'plan-viewer-todos--yaml-editing' : ''}`;
    const toolbarClassName = `${placement === 'trailing' ? 'trailing-todo-toolbar' : 'todo-inline-toolbar'} ${isEditingYaml ? 'todo-toolbar--yaml' : ''}`;

    return (
      <div
        className={panelClassName}
        data-openbitfun-component="plan-viewer"
        data-openbitfun-part="editorPanel"
        data-openbitfun-state={isInline && isTodosExpanded ? 'expanded' : undefined}
      >
        <div className={toolbarClassName}>
          {isYamlEditingInPanel ? (
            <Tooltip content={t('editor.planViewer.toggleYamlEditOff')}>
              <IconButton
                type="button"
                size="sm"
                onClick={closeYamlEditor}
                aria-label={t('editor.planViewer.toggleYamlEditOff')}
                icon={<Icon name="xmark" size="lg" />}
              />
            </Tooltip>
          ) : isPanelEditing ? (
            <>
              <Tooltip content={t('editor.common.add')}>
                <IconButton
                  type="button"
                  size="sm"
                  onClick={addTodo}
                  aria-label={t('editor.common.add')}
                  icon={<Icon name="plus" size="lg" />}
                />
              </Tooltip>
              <Tooltip content={t('editor.common.save')}>
                <IconButton
                  type="button"
                  size="sm"
                  variant="primary"
                  onClick={handleSave}
                  aria-label={t('editor.common.save')}
                  icon={<Icon name="check-line" size="lg" />}
                />
              </Tooltip>
              <Tooltip content={t('editor.common.cancel')}>
                <IconButton
                  type="button"
                  size="sm"
                  onClick={cancelTodoEdit}
                  aria-label={t('editor.common.cancel')}
                  icon={<Icon name="xmark" size="lg" />}
                />
              </Tooltip>
            </>
          ) : (
            <>
              <Tooltip content={t('editor.planViewer.toggleYamlEditOn')}>
                <IconButton
                  type="button"
                  size="sm"
                  onClick={() => openYamlEditor(placement)}
                  aria-label={t('editor.planViewer.toggleYamlEditOn')}
                  icon={<FileText />}
                />
              </Tooltip>
              <Tooltip content={t('editor.common.edit')}>
                <IconButton
                  type="button"
                  size="sm"
                  onClick={() => startTodoEdit(placement)}
                  disabled={todoPanel !== null}
                  aria-label={t('editor.common.edit')}
                  icon={<Icon name="edit" size="lg" />}
                />
              </Tooltip>
            </>
          )}
        </div>

        {isYamlEditingInPanel ? (
          <div className="yaml-editor-section" data-openbitfun-component="plan-viewer" data-openbitfun-part="editor">
            <div className="yaml-editor-content">
              <MEditor
                ref={yamlEditorRef}
                value={yamlContent}
                onChange={handleYamlChange}
                onSave={handleSave}
                mode="edit"
                height="200px"
                width="100%"
                placeholder={t('editor.planViewer.yamlPlaceholder')}
                readonly={false}
                toolbar={false}
                autofocus={true}
              />
            </div>
          </div>
        ) : (
          <div className="todos-list" data-openbitfun-component="plan-viewer" data-openbitfun-part="todos">
            {rows.map(({ key, todo, value }) => (
              <div
                key={key}
                className={`todo-item status-${todo.status || 'pending'}`}
                data-openbitfun-component="plan-viewer"
                data-openbitfun-part="todo"
              >
                {getTodoIcon(todo.status)}
                {isPanelEditing ? (
                  <>
                    <Input
                      className="todo-content-input-field"
                      value={value}
                      onValueChange={text => changeTodoRows(rows.map(row => row.key === key ? { ...row, value: text } : row))}
                    />
                    <Tooltip content={t('editor.common.delete')}>
                      <IconButton
                        type="button"
                        size="sm"
                        tone="danger"
                        onClick={() => changeTodoRows(rows.filter(row => row.key !== key))}
                        aria-label={t('editor.common.delete')}
                        icon={<Icon name="delete" size="lg" />}
                      />
                    </Tooltip>
                  </>
                ) : (
                  <span className="todo-content">{todo.content}</span>
                )}
              </div>
            ))}
          </div>
        )}
      </div>
    );
  };

  // Build button click handler
  const handleBuild = useCallback(async () => {
    if (!filePath || buildStatus !== 'build' || !planData || hasUnsavedChanges) return;

    const scope = getActiveSurfaceScope();
    try {
      const { flowChatManager } = await import('@/flow_chat/services/FlowChatManager');
      scope.assertCurrent('build plan');
      const session = flowChatManager.getCurrentSession();
      const sessionId = session?.sessionId;
      if (!sessionId) {
        throw new Error('No active session');
      }
      // Register build in shared service (notifies all PlanDisplay and PlanViewer subscribers).
      const turnId = planBuildStateService.startBuild({
        sessionId,
        planFilePath: filePath,
        turnId: session?.draft?.turnId,
        workspaceId: effectiveWorkspaceId,
        workspacePath: effectiveWorkspacePath,
        remoteConnectionId: effectiveRemoteConnectionId,
      });
      if (!turnId) return;

      const message = planBuildPrompt(filePath);

      const displayMessage = t('editor.planViewer.buildPlanTitle', { name: planData.name });
      await flowChatManager.sendMessage(
        message,
        sessionId,
        displayMessage,
        undefined,
        undefined,
        { turnId },
      );
    } catch (err) {
      if (!scope.isCurrent()) return;
      log.error('Build failed', err);
      planBuildStateService.cancelBuild(planFileRef);
    }
  }, [filePath, planFileRef, buildStatus, effectiveRemoteConnectionId, effectiveWorkspaceId, effectiveWorkspacePath, hasUnsavedChanges, planData, t]);

  // Get todo status icon
  function getTodoIcon(status?: string) {
    switch (status) {
      case 'completed':
        return <Icon name="check-line" size="sm" className="todo-icon todo-icon--completed" />;
      case 'in_progress':
        return <Icon name="arrow-right" size="sm" className="todo-icon todo-icon--in-progress" />;
      case 'cancelled':
        return <Icon name="xmark" size="sm" className="todo-icon todo-icon--cancelled" />;
      case 'pending':
      default:
        return <Icon name="unselected" size="sm" className="todo-icon todo-icon--pending" />;
    }
  }

  // Render loading state
  if (loading) {
    return (
      <div className="openbitfun-plan-viewer openbitfun-plan-viewer--loading" data-openbitfun-component="plan-viewer" data-openbitfun-part="loading" data-openbitfun-state="loading">
        <LoadingState size="md">{t('editor.planViewer.loadingPlan')}</LoadingState>
      </div>
    );
  }

  // Render error state
  if (error) {
    return (
      <div className="openbitfun-plan-viewer openbitfun-plan-viewer--error" data-openbitfun-component="plan-viewer" data-openbitfun-part="error" data-openbitfun-state="error">
        <div className="error-content">
          <AlertCircle className="error-icon" />
          <p>{error}</p>
          <Button variant="outline" size="sm" onClick={loadFileContent}>
            {t('editor.common.retry')}
          </Button>
        </div>
      </div>
    );
  }

  return (
    <div
      className="openbitfun-plan-viewer"
      data-openbitfun-component="plan-viewer"
      data-openbitfun-part="root"
      data-openbitfun-state={hasTodos && isTodosExpanded ? 'expanded' : undefined}
    >
      {saveError && <div role="alert">{saveError}{' '}
        <Button size="sm" variant="outline" onClick={handleSave}>{t('editor.common.retry')}</Button>
      </div>}
      <div data-overflow-trigger
        className={`plan-viewer-header ${hasTodos ? 'plan-viewer-header--collapsible' : ''}`}
        data-openbitfun-component="plan-viewer"
        data-openbitfun-part="header"
        onClick={() => {
          if (hasTodos && !isEditingYaml) {
            setIsTodosExpanded(!isTodosExpanded);
          }
        }}
      >
        <div className="header-left" data-openbitfun-component="plan-viewer" data-openbitfun-part="headerMain">
          {hasTodos && (
            <span
              className={`header-expand-indicator ${isTodosExpanded ? 'header-expand-indicator--expanded' : ''} ${isEditingYaml ? 'header-expand-indicator--disabled' : ''}`}
            >
              <Icon name="chevron-down" size="sm" />
            </span>
          )}
          <FileText size={16} className="file-icon" />
          <OverflowText className="file-name">{displayFileName}</OverflowText>
          {hasUnsavedChanges && <span className="unsaved-indicator">{t('editor.planViewer.unsaved')}</span>}
        </div>
        <div className="header-right" onClick={(e) => e.stopPropagation()} data-openbitfun-component="plan-viewer" data-openbitfun-part="headerActions">
          {planData && (
            <>
              {hasTodos && <span className="todos-count">{t('editor.planViewer.remainingTodos', { count: remainingTodos })}</span>}

              <Button
                type="button"
                variant="primary"
                size="sm"
                leadingIcon={
                  buildStatus === 'building'
                    ? <Loader2 size={14} className="animate-spin" />
                    : buildStatus === 'built'
                      ? <Icon name="check-circle" size="sm" />
                      : undefined
                }
                onClick={handleBuild}
                disabled={buildStatus !== 'build' || hasUnsavedChanges}
              >
                {buildStatus === 'building'
                  ? t('editor.planViewer.building')
                  : buildStatus === 'built'
                    ? t('editor.planViewer.built')
                    : t('editor.planViewer.build')}
              </Button>
            </>
          )}
        </div>
      </div>

      {hasTodos && (yamlEditorPlacement === 'inline' || isTodosExpanded) && renderSharedTodoPanel('inline')}

      <div className="plan-viewer-content" data-openbitfun-component="plan-viewer" data-openbitfun-part="content">
        <div className="plan-markdown" data-openbitfun-component="plan-viewer" data-openbitfun-part="markdown">
          <MEditor
            ref={editorRef}
            value={planContent}
            onChange={handleContentChange}
            onSave={handleSave}
            mode="ir"
            height="auto"
            width="100%"
            placeholder={t('editor.planViewer.contentPlaceholder')}
            readonly={false}
            toolbar={false}
            filePath={filePath}
            basePath={basePath}
          />
        </div>
        {hasTodos && yamlEditorPlacement !== 'inline' && renderSharedTodoPanel('trailing')}
      </div>
    </div>
  );
};

export default PlanViewer;

/** In-source regressions for the document snapshot and its close participant. */
if (import.meta.env.DEV && import.meta.vitest) {
  const { it, expect, vi } = import.meta.vitest;
  const gate = () => {
    let resolve!: () => void;
    const promise = new Promise<void>(done => { resolve = done; });
    return { resolve, promise };
  };

  it('keeps body and YAML edits dirty when an older write finishes, including edit/undo', async () => {
    const io = gate(), acknowledged = vi.fn();
    const buffer = new PlanBuffer();
    buffer.load({ body: 'disk', yaml: 'name: demo' });
    buffer.edit({ ...buffer.draft, body: 'first' });
    const write = vi.fn(() => io.promise);
    const saving = buffer.save(() => true, write, acknowledged);
    await Promise.resolve();
    buffer.edit({ body: 'disk', yaml: 'name: next' });
    buffer.edit({ body: 'first', yaml: 'name: demo' });
    io.resolve();
    expect(await saving).toBe(false);
    expect(buffer.dirty).toBe(true);
    expect(acknowledged).not.toHaveBeenCalled();
    expect(write).toHaveBeenCalledWith('---\nname: demo\n---\n\nfirst');
  });

  it('serializes a second save behind the first and acknowledges only the latest revision', async () => {
    const io = gate(), acknowledged = vi.fn();
    const write = vi.fn<(content: string) => Promise<void>>().mockReturnValueOnce(io.promise).mockResolvedValue(undefined);
    const buffer = new PlanBuffer();
    buffer.edit({ body: 'A', yaml: '' });
    const first = buffer.save(() => true, write, acknowledged);
    buffer.edit({ body: 'B', yaml: '' });
    const second = buffer.save(() => true, write, acknowledged);
    await Promise.resolve();
    expect(write.mock.calls).toEqual([['A']]);
    io.resolve();
    expect(await Promise.all([first, second])).toEqual([false, true]);
    expect(write.mock.calls).toEqual([['A'], ['B']]);
    expect(acknowledged).toHaveBeenCalledTimes(1);
    expect(buffer.dirty).toBe(false);
  });

  it('cannot acknowledge a different document at the same path after a host switch', async () => {
    const first = new PlanBuffer(), next = new PlanBuffer(), io = gate(), acknowledged = vi.fn();
    let active = first;
    first.edit({ yaml: '', body: 'on host A' });
    const saving = first.save(() => active === first, () => io.promise, acknowledged);
    await Promise.resolve();
    active = next;
    next.edit({ yaml: '', body: 'on host B' });
    io.resolve();
    expect(await saving).toBe(false);
    expect([first.dirty, next.dirty]).toEqual([true, true]);
    expect(acknowledged).not.toHaveBeenCalled();
  });

  it('rejects a failed write to its caller without clearing dirty and permits retry', async () => {
    const buffer = new PlanBuffer(), acknowledged = vi.fn(), error = new Error('test write failed');
    buffer.edit({ yaml: '', body: 'retry me' });
    await expect(buffer.save(() => true, async () => { throw error; }, acknowledged)).rejects.toBe(error);
    expect(buffer.dirty).toBe(true);
    expect(acknowledged).not.toHaveBeenCalled();
    await expect(buffer.save(() => true, async () => {}, acknowledged)).resolves.toBe(true);
    expect(buffer.dirty).toBe(false);
  });
  it('reports an IO failure in the editor and rejects save-on-close without losing the newer buffer', async () => {
    const { createRoot } = await import('react-dom/client');
    const { EditorDocument, EditorDocumentContext } = await import('../services/EditorDocument');
    const container = document.createElement('div');
    document.body.appendChild(container);
    const root = createRoot(container);
    const scope = { surfaceId: getActiveSurfaceScope().surfaceId, workspaceId: 'plan-test', remoteConnectionId: 'ssh-test' };
    const doc = new EditorDocument('plan-save-fixture', scope);
    const resource = useContentResourceStore.getState().open(
      { type: 'plan-viewer', title: 'Plan', data: { filePath: '/same.plan.md' } }, scope, 'plan-save-fixture', false, doc.id);
    const dirty = () => useContentResourceStore.getState().resources[resource].isDirty;
    const io = gate(), error = new Error('offline fixture');
    const read = vi.spyOn(workspaceAPI, 'readWorkspaceFile').mockResolvedValue('body');
    const write = vi.spyOn(workspaceAPI, 'writeWorkspaceFile').mockReturnValueOnce(io.promise)
      .mockRejectedValueOnce(error).mockResolvedValue(undefined);
    vi.stubGlobal('IS_REACT_ACT_ENVIRONMENT', true);
    try {
      await React.act(async () => root.render(<EditorDocumentContext.Provider value={doc}>
        <PlanViewer filePath="/same.plan.md" workspaceId={scope.workspaceId} />
      </EditorDocumentContext.Provider>));
      const edit = (text: string) => {
        const node = container.querySelector('.ProseMirror') as (HTMLElement & { editor: import('@tiptap/core').Editor }) | null;
        expect(node).not.toBeNull();
        node!.editor.commands.insertContent(text);
      };
      await React.act(async () => edit('first'));
      expect(dirty()).toBe(true);
      const close = doc.saveAll().catch(err => err as Error);
      await vi.waitFor(() => expect(write).toHaveBeenCalledOnce());
      expect(write.mock.calls[0]).toEqual([scope.workspaceId, '/same.plan.md', expect.stringContaining('first'), 'ssh-test']);
      await React.act(async () => { edit('later'); io.resolve(); await close; });
      expect(await close).toBeInstanceOf(Error);
      expect(dirty()).toBe(true);
      await React.act(async () => { await expect(doc.saveAll()).rejects.toBe(error); });
      expect(container.querySelector('[role="alert"]')).not.toBeNull();
      expect(container.querySelector('.unsaved-indicator')).not.toBeNull();
      expect(doc.snapshot?.content).toContain('later');
      expect(dirty()).toBe(true);
      await React.act(async () => { await doc.saveAll(); });
      expect(container.querySelector('[role="alert"]')).toBeNull();
      expect(dirty()).toBe(false);
    } finally {
      React.act(() => root.unmount());
      useContentResourceStore.getState().remove(resource);
      read.mockRestore();
      write.mockRestore();
      vi.unstubAllGlobals();
      container.remove();
    }
  });
}
