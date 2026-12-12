//! Loopback HTTP MCP Orchestration Server (`flint-orchestration`) for `flint-daemon`.
//!
//! Zero-Tauri equivalent of `src/apps/desktop/src/api/flint_api/mcp.rs`:
//! - Binds a single loopback HTTP listener (`127.0.0.1:0`) serving `/mcp` over
//!   Streamable HTTP framing, Bearer-authenticated via HMAC-signed per-workspace
//!   tokens (`authenticate_loopback_token` / `register_loopback_base`).
//! - Lazily constructs per-workspace [`McpServer`] + [`FlintOrchestrationTools`]
//!   instances wired to `FlintNativeStore` (Items v3 SQLite ledger, Memory 2.0,
//!   Super-Agent L2 Chief coordinator, detached background jobs), `WorkspaceStore`,
//!   `SessionStore`, `ConfigStore`, `DaemonEventBus`, and optional `DaemonRouter`
//!   dispatch (for workers, sessions, and fingerprint browser).
//! - Exposes [`DaemonMcpOrchestrationServer::call_tool`] and
//!   [`DaemonMcpOrchestrationServer::build_in_process_orchestration_tools`] so
//!   `DaemonKernelManager` (built-in kernel) can also invoke all orchestration
//!   tools in-process via [`flint_harness::McpToolInvoker`].
//! - Registers real `flint_mcp_server_status` and `flint_mcp_build_injection`
//!   daemon JSON-RPC commands via [`register_mcp_orchestration_commands`].

use std::collections::{HashMap, HashSet, VecDeque};
use std::future::Future;
use std::net::SocketAddr;
use std::path::{Component, Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex, RwLock as StdRwLock, Weak};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use axum::extract::State as AxumState;
use axum::http::{header, HeaderMap, StatusCode};
use axum::routing::post;
use axum::Router;
use chrono::Utc;
use flint_harness::{McpToolDescriptor, McpToolInvoker};
use flint_items::{
    CloseItem, CreateItem, FlintItem, ItemEvent, ItemKey as StoreItemKey, ItemStatus, ItemStore,
    UpdateItem, ITEM_UPDATED,
};
use flint_memory2::mcp_tools::{normalize_tool_arguments, TOOL_MEMORY_REMEMBER, TOOL_MEMORY_SEARCH};
use flint_memory2::{MemoryRoots, VaultSecretStore};
use flint_super_agent::{
    AssistantSessionSummary, ListAssistantSessionsRequest, ListAssistantSessionsResponse,
};
use openbitfun_core::flint_mcp_orchestration::{
    authenticate_loopback_token, build_injection, generate_session_token,
    loopback_server_for_workspace, register_loopback_base, AcpHarness, AcpInjection,
    BackgroundJobBackend, BoardPostRequest, BoardPostResponse, FingerprintBrowserBackend,
    FlintMcpTransport, FlintOrchestrationTools, InjectionRequest, ItemAddRequest, ItemCloseRequest,
    ItemCommentRequest, ItemDetailView, ItemEventView, ItemKey, ItemListFilter, ItemSetRequest,
    ItemSummary, ItemView, McpServer, McpToolDefinition, McpToolError, Memory2McpBackend,
    NewChatRequest, NewChatResponse, OrchestrationBackend, StreamableHttpFraming,
    SuperAgentMcpBackend, ToolProvider, WorkerListFilter, WorkerReadRequest, WorkerReadResponse,
    WorkerSendRequest, WorkerStartRequest, WorkerStopRequest, WorkerView, SERVER_NAME,
};
use openbitfun_core::flint_orchestration::WorkerStatus;
use openbitfun_core::util::process_manager::create_tokio_command;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::fs::OpenOptions;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWriteExt, BufReader};
use tokio::process::Command;
use tokio::sync::{watch, Mutex as TokioMutex};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::config::{atomic_write_json, unwrap_request, ConfigStore, FlintStorageRoots};
use crate::extensions::owned_process::{spawn_tokio, TreeGuard};
use crate::flint_native::FlintNativeStore;
use crate::sessions::{SessionKind, SessionScope, SessionStatus, SessionStore};
use crate::workspace::{WorkspaceInfoDto, WorkspaceStore};
use crate::{DaemonEventBus, DaemonRouter};

/// Host event emitted when a detached background job starts, updates, or finishes.
pub const BG_JOB_UPDATED_EVENT: &str = "flint://bg-job-updated";
/// Host event emitted when a worker record is created or updated in fallback mode.
pub const WORKER_UPDATED_EVENT: &str = "flint://worker-updated";

const MAX_BG_JOB_TAIL_LINES: usize = 120;
const DEFAULT_BG_JOB_TAIL_LINES: usize = 80;
const MAX_BG_JOB_LINE_CHARS: usize = 4_000;
const BG_JOB_PIPE_CHUNK_BYTES: usize = 16 * 1024;
// A chatty detached command must not fill the host volume. Beyond the raw
// prefix retain the existing bounded line previews, not the omitted bytes.
const BG_JOB_RAW_LOG_LIMIT: usize = 64 * 1024 * 1024;
const BG_JOB_LOG_LIMIT_NOTICE: &[u8] =
    b"\n[Flint: raw job log size limit reached; intervening output omitted. Final tail follows at exit.]\n";
const BG_JOB_PIPE_DRAIN_TIMEOUT: Duration = Duration::from_secs(2);
const BG_JOB_LIVE_EMIT_THROTTLE: Duration = Duration::from_millis(500);
const BG_JOB_WAKEUP_TAIL_LINES: usize = 25;
const BG_JOB_WAKEUP_ORIGIN: &str = "flint_bg_job";

/// Canonical local workspace root used as the isolation key for MCP tokens,
/// item queries, and worker operations. Remote, relative, or traversal paths
/// are never canonicalized into local roots.
fn canonical_workspace_root(path: &Path) -> Option<PathBuf> {
    if !path.is_absolute() {
        return None;
    }
    if path
        .components()
        .any(|component| component == Component::ParentDir)
    {
        return None;
    }
    dunce::canonicalize(path).ok()
}

fn path_is_within(path: &Path, base: &Path) -> bool {
    let norm_path = dunce::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    let norm_base = dunce::canonicalize(base).unwrap_or_else(|_| base.to_path_buf());
    norm_path == norm_base || norm_path.starts_with(&norm_base)
}

fn block_on_daemon<F, T>(future: F) -> Result<T, McpToolError>
where
    F: Future<Output = T> + Send + 'static,
    T: Send + 'static,
{
    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        match handle.runtime_flavor() {
            tokio::runtime::RuntimeFlavor::MultiThread => {
                Ok(tokio::task::block_in_place(|| handle.block_on(future)))
            }
            _ => std::thread::spawn(move || {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .map_err(|err| McpToolError::internal(format!("tokio runtime: {err}")))?;
                Ok(rt.block_on(future))
            })
            .join()
            .map_err(|_| McpToolError::internal("daemon MCP worker thread panicked"))?,
        }
    } else {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|err| McpToolError::internal(format!("tokio runtime: {err}")))?;
        Ok(rt.block_on(future))
    }
}

fn parse_worker_status(raw: &str) -> WorkerStatus {
    match raw.trim().to_ascii_lowercase().as_str() {
        "starting" => WorkerStatus::Starting,
        "working" | "running" => WorkerStatus::Working,
        "waiting" => WorkerStatus::Waiting,
        "completed" | "done" => WorkerStatus::Completed,
        "failed" | "error" => WorkerStatus::Failed,
        "interrupted" => WorkerStatus::Interrupted,
        "stopped" | "cancelled" => WorkerStatus::Stopped,
        _ => WorkerStatus::Starting,
    }
}

fn map_item_key(key: ItemKey) -> StoreItemKey {
    match key {
        ItemKey::Id(id) => StoreItemKey::Id(id),
        ItemKey::Number(number) => StoreItemKey::Number(number),
    }
}

fn map_item_view(item: FlintItem) -> ItemView {
    ItemView {
        id: item.id,
        number: item.number,
        version: item.version,
        title: item.title,
        description: item.description,
        done_means: item.done_means,
        status: item.status.to_string(),
        waiting_note: item.waiting_note,
        workspace_path: item.workspace_path,
        session_id: item.session_id,
        last_event_id: item.last_event_id,
        updated_at: item.updated_at,
    }
}

fn map_item_summary(item: FlintItem) -> ItemSummary {
    ItemSummary {
        id: item.id,
        number: item.number,
        version: item.version,
        title: item.title,
        status: item.status.to_string(),
        updated_at: item.updated_at,
    }
}

fn map_item_event(event: ItemEvent) -> ItemEventView {
    ItemEventView {
        id: event.id,
        seq: event.seq,
        kind: event.kind,
        author: event.author,
        body: event.body,
        metadata: event.metadata,
        created_at: event.created_at,
    }
}

fn map_store_error(error: anyhow::Error, expected_version: Option<i64>) -> McpToolError {
    let text = error.to_string();
    if text.contains("version_conflict") {
        let expected = expected_version.unwrap_or(0);
        return McpToolError::version_conflict(expected, expected.saturating_add(1));
    }
    if text.contains("Item not found") {
        return McpToolError::not_found(text);
    }
    McpToolError::internal(text)
}

fn truncate_chars(text: &str, max_chars: usize) -> String {
    if text.chars().count() <= max_chars {
        return text.to_string();
    }
    text.chars().take(max_chars).collect()
}

fn sanitize_id_component(raw: &str) -> String {
    let cleaned: String = raw
        .trim()
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_') {
                ch
            } else {
                '_'
            }
        })
        .collect();
    if cleaned.is_empty() {
        format!("job_{}", Uuid::new_v4().simple())
    } else {
        cleaned
    }
}

fn is_assistant_workspace_path(workspaces: &WorkspaceStore, path: &Path, info: Option<&WorkspaceInfoDto>) -> bool {
    if info.is_some_and(|ws| ws.workspace_kind.eq_ignore_ascii_case("assistant")) {
        return true;
    }
    if path_is_within(path, workspaces.personal_assistant_root()) {
        return true;
    }
    flint_host_paths::try_resolve_host_paths()
        .map(|pm| pm.is_local_assistant_workspace_path(&path.to_string_lossy()))
        .unwrap_or(false)
}

async fn resolve_assistant_workspace_info(
    workspaces: &WorkspaceStore,
    assistant_id: &str,
) -> Option<WorkspaceInfoDto> {
    let trimmed = assistant_id.trim();
    if trimmed.is_empty() {
        return None;
    }
    workspaces
        .get_assistant_workspaces()
        .await
        .into_iter()
        .find(|ws| {
            ws.id == trimmed
                || ws.assistant_id.as_deref() == Some(trimmed)
                || ws.name.trim() == trimmed
                || ws.name.trim().eq_ignore_ascii_case(trimmed)
                || (trimmed == "assistant-default" && ws.assistant_id.is_none())
        })
}

/// Validates and resolves `raw` against the workspace scope bound to one MCP
/// server instance (mirroring `src/apps/desktop/src/api/flint_api/mcp.rs`).
async fn scoped_workspace_root(
    workspaces: &WorkspaceStore,
    bound_root: &Path,
    project_workspace_id: Option<&str>,
    is_assistant_workspace: bool,
    raw: &str,
) -> Result<PathBuf, McpToolError> {
    let requested = canonical_workspace_root(Path::new(raw))
        .filter(|path| path.is_dir())
        .ok_or_else(|| {
            McpToolError::forbidden(format!("workspace {raw} is not an accessible local path"))
        })?;
    if requested == bound_root {
        return Ok(requested);
    }

    if let Some(info) = workspaces.find_workspace_by_path(raw).await {
        if info.workspace_kind.eq_ignore_ascii_case("remote") {
            return Err(McpToolError::forbidden(
                "Flint orchestration is unsupported for remote workspaces",
            ));
        }
        if is_assistant_workspace {
            return Ok(PathBuf::from(info.root_path));
        }
        let owner_id = workspaces
            .resolve_project_storage_info(&info.id)
            .await
            .map(|proj| proj.id)
            .unwrap_or_else(|| info.id.clone());
        if project_workspace_id != Some(owner_id.as_str()) {
            return Err(McpToolError::forbidden(format!(
                "workspace {raw} is outside this MCP server's workspace"
            )));
        }
        return Ok(PathBuf::from(info.root_path));
    }

    if is_assistant_workspace {
        return Ok(requested);
    }

    Err(McpToolError::forbidden(format!(
        "workspace {raw} is not a registered local workspace"
    )))
}

// ============================================================================
// Runtime Adapter
// ============================================================================

#[derive(Debug, Clone)]
struct LocalWorkerRecord {
    id: String,
    item_id: Option<String>,
    title: String,
    status: WorkerStatus,
    session_id: Option<String>,
    worktree_path: Option<String>,
    branch: Option<String>,
    engine: String,
    model: Option<String>,
    last_report: Option<String>,
    started_at: String,
    updated_at: String,
    cargo_exclusive: bool,
}

impl LocalWorkerRecord {
    fn into_view(self) -> WorkerView {
        WorkerView {
            id: self.id,
            title: self.title,
            status: self.status,
            item_id: self.item_id,
            engine: self.engine,
            model: self.model,
            worktree_path: self.worktree_path,
            branch: self.branch,
            session_id: self.session_id,
            last_report: self.last_report,
            started_at: self.started_at,
            updated_at: self.updated_at,
            cargo_exclusive: self.cargo_exclusive,
        }
    }

    fn from_json(value: &Value) -> Option<Self> {
        let id = value.get("id").and_then(Value::as_str)?.to_string();
        let title = value
            .get("title")
            .and_then(Value::as_str)
            .unwrap_or("Worker")
            .to_string();
        let status = value
            .get("status")
            .and_then(Value::as_str)
            .map(parse_worker_status)
            .unwrap_or(WorkerStatus::Starting);
        let engine = value
            .get("engine")
            .and_then(Value::as_str)
            .unwrap_or("Standard")
            .to_string();
        Some(Self {
            id,
            item_id: value
                .get("itemId")
                .or_else(|| value.get("item_id"))
                .and_then(Value::as_str)
                .map(ToOwned::to_owned),
            title,
            status,
            session_id: value
                .get("sessionId")
                .or_else(|| value.get("session_id"))
                .and_then(Value::as_str)
                .map(ToOwned::to_owned),
            worktree_path: value
                .get("worktreePath")
                .or_else(|| value.get("worktree_path"))
                .and_then(Value::as_str)
                .map(ToOwned::to_owned),
            branch: value
                .get("branch")
                .and_then(Value::as_str)
                .map(ToOwned::to_owned),
            engine,
            model: value
                .get("model")
                .and_then(Value::as_str)
                .map(ToOwned::to_owned),
            last_report: value
                .get("lastReport")
                .or_else(|| value.get("last_report"))
                .and_then(Value::as_str)
                .map(ToOwned::to_owned),
            started_at: value
                .get("startedAt")
                .or_else(|| value.get("started_at"))
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
            updated_at: value
                .get("updatedAt")
                .or_else(|| value.get("updated_at"))
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
            cargo_exclusive: value
                .get("cargoExclusive")
                .or_else(|| value.get("cargo_exclusive"))
                .and_then(Value::as_bool)
                .unwrap_or(false),
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum BackgroundJobStatus {
    Running,
    Completed,
    Failed,
    Cancelled,
}

impl BackgroundJobStatus {
    fn is_active(self) -> bool {
        matches!(self, Self::Running)
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DaemonBackgroundJobView {
    id: String,
    session_id: String,
    workspace_path: String,
    title: String,
    command: String,
    cwd: String,
    status: BackgroundJobStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    exit_code: Option<i32>,
    started_at: String,
    updated_at: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    finished_at: Option<String>,
    log_path: String,
    #[serde(default)]
    log_truncated: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_output_line: Option<String>,
    line_count: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    on_complete_prompt: Option<String>,
    wake_on_complete: bool,
    dismissed: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DaemonBackgroundJobDetail {
    #[serde(flatten)]
    job: DaemonBackgroundJobView,
    tail_lines: Vec<String>,
}

struct LiveBackgroundJob {
    view: DaemonBackgroundJobView,
    tail: VecDeque<String>,
    started_instant: Instant,
    cancel_token: CancellationToken,
    finished: watch::Receiver<bool>,
}

impl LiveBackgroundJob {
    fn append_line(&mut self, clean: String) {
        self.view.line_count = self.view.line_count.saturating_add(1);
        let clean_trimmed = clean.trim();
        if !clean_trimmed.is_empty() {
            self.view.last_output_line = Some(truncate_chars(clean_trimmed, 240));
        }
        if self.tail.len() >= MAX_BG_JOB_TAIL_LINES {
            self.tail.pop_front();
        }
        self.tail.push_back(clean);
    }

    fn tail_slice(&self, max_lines: usize) -> Vec<String> {
        let len = self.tail.len();
        let start = len.saturating_sub(max_lines);
        self.tail.iter().skip(start).cloned().collect()
    }
}

#[derive(Default)]
struct LiveBackgroundJobs {
    closing: bool,
    by_id: HashMap<String, Arc<TokioMutex<LiveBackgroundJob>>>,
}

async fn cancel_live_bg_job(
    live: Arc<TokioMutex<LiveBackgroundJob>>,
) -> Result<DaemonBackgroundJobView, String> {
    let mut finished = {
        let job = live.lock().await;
        if job.view.status.is_active() {
            job.cancel_token.cancel();
        }
        job.finished.clone()
    };
    // Only the monitor owns/signals the tree and publishes its final state.
    // Never hold either mutex while waiting for that state.
    finished
        .wait_for(|done| *done)
        .await
        .map_err(|_| "Background job monitor stopped before finalizing".to_string())?;
    let view = live.lock().await.view.clone();
    Ok(view)
}

/// Shared runtime handles injected into every workspace MCP backend.
#[derive(Clone)]
pub struct DaemonMcpRuntimeAdapter {
    pub roots: FlintStorageRoots,
    pub flint_native: Arc<FlintNativeStore>,
    pub workspaces: Arc<WorkspaceStore>,
    pub sessions: Arc<SessionStore>,
    pub config: Arc<ConfigStore>,
    events: Arc<StdRwLock<Option<DaemonEventBus>>>,
    router: Arc<StdRwLock<Option<Weak<DaemonRouter>>>>,
    runtime_handle: Arc<StdRwLock<Option<tokio::runtime::Handle>>>,
    live_bg_jobs: Arc<TokioMutex<LiveBackgroundJobs>>,
    fallback_workers: Arc<StdMutex<Vec<LocalWorkerRecord>>>,
}

impl DaemonMcpRuntimeAdapter {
    pub fn new(
        roots: FlintStorageRoots,
        flint_native: Arc<FlintNativeStore>,
        workspaces: Arc<WorkspaceStore>,
        sessions: Arc<SessionStore>,
        config: Arc<ConfigStore>,
        events: Option<DaemonEventBus>,
    ) -> Self {
        Self {
            roots,
            flint_native,
            workspaces,
            sessions,
            config,
            events: Arc::new(StdRwLock::new(events)),
            router: Arc::new(StdRwLock::new(None)),
            runtime_handle: Arc::new(StdRwLock::new(None)),
            live_bg_jobs: Arc::new(TokioMutex::new(LiveBackgroundJobs::default())),
            fallback_workers: Arc::new(StdMutex::new(Vec::new())),
        }
    }

    pub fn attach_event_bus(&self, events: DaemonEventBus) {
        if let Ok(mut guard) = self.events.write() {
            *guard = Some(events);
        }
    }

    /// Attaches a weak handle to the live `DaemonRouter` so MCP tools can
    /// delegate to registered daemon commands (`flint_worker_*`,
    /// `create_session`, `fingerprint_browser_*`) without creating an `Arc` cycle.
    pub fn attach_router(&self, router: &Arc<DaemonRouter>) {
        if let Ok(mut guard) = self.router.write() {
            *guard = Some(Arc::downgrade(router));
        }
    }

    fn set_runtime_handle(&self, handle: tokio::runtime::Handle) {
        if let Ok(mut guard) = self.runtime_handle.write() {
            *guard = Some(handle);
        }
    }

    fn runtime_handle(&self) -> Option<tokio::runtime::Handle> {
        self.runtime_handle
            .read()
            .ok()
            .and_then(|guard| guard.clone())
            .or_else(|| tokio::runtime::Handle::try_current().ok())
    }

    fn event_bus(&self) -> DaemonEventBus {
        self.events
            .read()
            .ok()
            .and_then(|guard| guard.clone())
            .unwrap_or_else(|| DaemonEventBus::new(32))
    }

    pub fn emit_event(&self, event: &str, payload: Value) {
        if let Some(bus) = self.events.read().ok().and_then(|guard| guard.clone()) {
            bus.emit(event.to_string(), payload);
        }
    }

    fn upgrade_router(&self) -> Option<Arc<DaemonRouter>> {
        self.router
            .read()
            .ok()
            .and_then(|guard| guard.as_ref().and_then(Weak::upgrade))
    }

    /// Dispatches a daemon JSON-RPC command when a live [`DaemonRouter`] is attached.
    /// Returns `Ok(None)` if no router is attached or if the command is not registered.
    async fn try_dispatch_command(
        &self,
        method: &str,
        params: Value,
    ) -> Result<Option<Value>, String> {
        let Some(router) = self.upgrade_router() else {
            return Ok(None);
        };
        let frame = router.dispatch(method, params, self.event_bus()).await;
        if let Some(error) = frame.error {
            if error.code == crate::ERR_METHOD_NOT_FOUND {
                return Ok(None);
            }
            return Err(error.message);
        }
        Ok(Some(frame.result.unwrap_or(Value::Null)))
    }
}

// ============================================================================
// OrchestrationBackend (worker_*, item_*, new_chat, board_post)
// ============================================================================

struct DaemonOrchestrationBackend {
    adapter: DaemonMcpRuntimeAdapter,
    workspace_root: PathBuf,
    project_workspace_id: Option<String>,
    is_assistant_workspace: bool,
    assistant_owner_ids: Vec<String>,
    owned_worker_ids: Arc<StdMutex<HashSet<String>>>,
    board_locks: StdMutex<HashMap<String, String>>,
}

impl DaemonOrchestrationBackend {
    fn new(
        adapter: DaemonMcpRuntimeAdapter,
        workspace_root: PathBuf,
        project_workspace_id: Option<String>,
        is_assistant_workspace: bool,
        assistant_owner_ids: Vec<String>,
    ) -> Self {
        Self {
            adapter,
            workspace_root,
            project_workspace_id,
            is_assistant_workspace,
            assistant_owner_ids,
            owned_worker_ids: Arc::new(StdMutex::new(HashSet::new())),
            board_locks: StdMutex::new(HashMap::new()),
        }
    }

    fn item_store(&self) -> ItemStore {
        self.adapter
            .flint_native
            .items_store()
            .clone()
            .for_workspace(self.workspace_root.clone())
    }

    async fn fetch_all_workers(adapter: &DaemonMcpRuntimeAdapter) -> Result<Vec<LocalWorkerRecord>, McpToolError> {
        if let Some(val) = adapter
            .try_dispatch_command("flint_worker_list", json!({}))
            .await
            .map_err(McpToolError::internal)?
        {
            let arr = val.as_array().cloned().unwrap_or_default();
            return Ok(arr
                .iter()
                .filter_map(LocalWorkerRecord::from_json)
                .collect());
        }
        let guard = adapter
            .fallback_workers
            .lock()
            .map_err(|_| McpToolError::internal("worker registry lock poisoned"))?;
        Ok(guard.clone())
    }

    async fn worker_in_scope(
        adapter: &DaemonMcpRuntimeAdapter,
        bound_root: &Path,
        project_workspace_id: Option<&str>,
        assistant_owner_ids: &[String],
        owned_worker_ids: &Arc<StdMutex<HashSet<String>>>,
        worker: &LocalWorkerRecord,
    ) -> bool {
        if owned_worker_ids
            .lock()
            .ok()
            .is_some_and(|ids| ids.contains(&worker.id))
        {
            return true;
        }
        if worker.id.starts_with("wrk_") && !assistant_owner_ids.is_empty() {
            let store = adapter.flint_native.super_agent_store().clone();
            let worker_id = worker.id.clone();
            let owner_ids = assistant_owner_ids.to_vec();
            let owned = tokio::task::spawn_blocking(move || {
                store
                    .get_worker(&worker_id)
                    .ok()
                    .flatten()
                    .is_some_and(|record| owner_ids.iter().any(|id| id == &record.lead_assistant_id))
            })
            .await
            .unwrap_or(false);
            if owned {
                return true;
            }
        }
        let Some(path) = worker
            .worktree_path
            .as_deref()
            .map(str::trim)
            .filter(|p| !p.is_empty())
        else {
            return false;
        };
        scoped_workspace_root(&adapter.workspaces, bound_root, project_workspace_id, false, path)
            .await
            .is_ok()
    }

    async fn scoped_worker(
        adapter: &DaemonMcpRuntimeAdapter,
        bound_root: &Path,
        project_workspace_id: Option<&str>,
        assistant_owner_ids: &[String],
        owned_worker_ids: &Arc<StdMutex<HashSet<String>>>,
        worker_id: &str,
    ) -> Result<LocalWorkerRecord, McpToolError> {
        let worker = Self::fetch_all_workers(adapter)
            .await?
            .into_iter()
            .find(|w| w.id == worker_id)
            .ok_or_else(|| McpToolError::not_found(format!("Worker not found: {worker_id}")))?;
        if !Self::worker_in_scope(
            adapter,
            bound_root,
            project_workspace_id,
            assistant_owner_ids,
            owned_worker_ids,
            &worker,
        )
        .await
        {
            return Err(McpToolError::forbidden(format!(
                "Worker {worker_id} belongs to another workspace"
            )));
        }
        Ok(worker)
    }
}

impl OrchestrationBackend for DaemonOrchestrationBackend {
    fn worker_start(&self, request: WorkerStartRequest) -> Result<WorkerView, McpToolError> {
        let adapter = self.adapter.clone();
        let bound_root = self.workspace_root.clone();
        let project_workspace_id = self.project_workspace_id.clone();
        let is_assistant_workspace = self.is_assistant_workspace;
        let owned_worker_ids = Arc::clone(&self.owned_worker_ids);

        let requested_root = request.worktree_path.or(request.workspace_root);
        let prompt = (!request.prompt.trim().is_empty()).then_some(request.prompt.clone());
        let title = if request.title.trim().is_empty() {
            request.prompt.clone()
        } else {
            request.title
        };
        let item_id = request.item_id;
        let branch = request.branch.or(request.base_ref);
        let engine = request.engine;
        let model = request.model;
        let isolate = request.isolate;
        let cargo_exclusive = request.cargo_exclusive;

        let worker = block_on_daemon(async move {
            let root = match requested_root.as_deref() {
                Some(raw) => {
                    scoped_workspace_root(
                        &adapter.workspaces,
                        &bound_root,
                        project_workspace_id.as_deref(),
                        is_assistant_workspace,
                        raw,
                    )
                    .await?
                }
                None => bound_root,
            };
            let root_str = root.to_string_lossy().into_owned();

            if let Some(val) = adapter
                .try_dispatch_command(
                    "flint_worker_dispatch",
                    json!({
                        "request": {
                            "title": title,
                            "prompt": prompt,
                            "itemId": item_id,
                            "worktreePath": root_str,
                            "branch": branch,
                            "engine": engine,
                            "isolate": isolate,
                        }
                    }),
                )
                .await
                .map_err(McpToolError::internal)?
            {
                let mut record = LocalWorkerRecord::from_json(&val).ok_or_else(|| {
                    McpToolError::internal("flint_worker_dispatch returned malformed worker view")
                })?;
                record.model = model;
                record.cargo_exclusive = cargo_exclusive;
                return Ok(record);
            }

            let now = Utc::now().to_rfc3339();
            let record = LocalWorkerRecord {
                id: format!("wrk_{}", Uuid::new_v4().simple()),
                item_id,
                title,
                status: WorkerStatus::Starting,
                session_id: None,
                worktree_path: Some(root_str),
                branch,
                engine: engine.unwrap_or_else(|| "Standard".to_string()),
                model,
                last_report: prompt,
                started_at: now.clone(),
                updated_at: now,
                cargo_exclusive,
            };
            {
                let mut guard = adapter
                    .fallback_workers
                    .lock()
                    .map_err(|_| McpToolError::internal("worker registry lock poisoned"))?;
                guard.push(record.clone());
            }
            adapter.emit_event(
                WORKER_UPDATED_EVENT,
                serde_json::to_value(record.clone().into_view()).unwrap_or(Value::Null),
            );
            Ok(record)
        })??;

        if let Ok(mut owned) = owned_worker_ids.lock() {
            owned.insert(worker.id.clone());
        }
        Ok(worker.into_view())
    }

    fn worker_send(&self, request: WorkerSendRequest) -> Result<WorkerView, McpToolError> {
        let adapter = self.adapter.clone();
        let worker_id = request.worker_id.clone();
        let content = request.content;
        let bound_root = self.workspace_root.clone();
        let project_workspace_id = self.project_workspace_id.clone();
        let assistant_owner_ids = self.assistant_owner_ids.clone();
        let owned_worker_ids = Arc::clone(&self.owned_worker_ids);

        let worker = block_on_daemon(async move {
            Self::scoped_worker(
                &adapter,
                &bound_root,
                project_workspace_id.as_deref(),
                &assistant_owner_ids,
                &owned_worker_ids,
                &worker_id,
            )
            .await?;

            if let Some(val) = adapter
                .try_dispatch_command(
                    "flint_worker_steer",
                    json!({
                        "request": {
                            "workerId": worker_id,
                            "content": content,
                        }
                    }),
                )
                .await
                .map_err(McpToolError::internal)?
            {
                let accepted = val.as_bool().unwrap_or(false);
                if !accepted {
                    return Err(McpToolError::not_found(format!(
                        "Worker not found or not running: {worker_id}"
                    )));
                }
                return Self::scoped_worker(
                    &adapter,
                    &bound_root,
                    project_workspace_id.as_deref(),
                    &assistant_owner_ids,
                    &owned_worker_ids,
                    &worker_id,
                )
                .await;
            }

            let mut updated: Option<LocalWorkerRecord> = None;
            {
                let mut guard = adapter
                    .fallback_workers
                    .lock()
                    .map_err(|_| McpToolError::internal("worker registry lock poisoned"))?;
                for worker in guard.iter_mut() {
                    if worker.id == worker_id {
                        if worker.status.is_terminal() {
                            return Err(McpToolError::not_found(format!(
                                "Worker not found or not running: {worker_id}"
                            )));
                        }
                        worker.status = WorkerStatus::Working;
                        worker.last_report = Some(content.clone());
                        worker.updated_at = Utc::now().to_rfc3339();
                        updated = Some(worker.clone());
                        break;
                    }
                }
            }
            let record = updated.ok_or_else(|| {
                McpToolError::not_found(format!("Worker not found: {worker_id}"))
            })?;
            adapter.emit_event(
                WORKER_UPDATED_EVENT,
                serde_json::to_value(record.clone().into_view()).unwrap_or(Value::Null),
            );
            Ok(record)
        })??;

        Ok(worker.into_view())
    }

    fn worker_list(&self, filter: WorkerListFilter) -> Result<Vec<WorkerView>, McpToolError> {
        let adapter = self.adapter.clone();
        let bound_root = self.workspace_root.clone();
        let project_workspace_id = self.project_workspace_id.clone();
        let assistant_owner_ids = self.assistant_owner_ids.clone();
        let owned_worker_ids = Arc::clone(&self.owned_worker_ids);

        let workers = block_on_daemon(async move {
            let mut scoped = Vec::new();
            for worker in Self::fetch_all_workers(&adapter).await? {
                if !filter.all && worker.status.is_terminal() {
                    continue;
                }
                if let Some(status) = filter.status.as_deref() {
                    if worker.status.as_str() != status {
                        continue;
                    }
                }
                if let Some(item_id) = filter.item_id.as_deref() {
                    if worker.item_id.as_deref() != Some(item_id) {
                        continue;
                    }
                }
                if Self::worker_in_scope(
                    &adapter,
                    &bound_root,
                    project_workspace_id.as_deref(),
                    &assistant_owner_ids,
                    &owned_worker_ids,
                    &worker,
                )
                .await
                {
                    scoped.push(worker);
                }
            }
            Ok::<_, McpToolError>(scoped)
        })??;

        Ok(workers.into_iter().map(LocalWorkerRecord::into_view).collect())
    }

    fn worker_read(&self, request: WorkerReadRequest) -> Result<WorkerReadResponse, McpToolError> {
        let adapter = self.adapter.clone();
        let worker_id = request.worker_id.clone();
        let bound_root = self.workspace_root.clone();
        let project_workspace_id = self.project_workspace_id.clone();
        let assistant_owner_ids = self.assistant_owner_ids.clone();
        let owned_worker_ids = Arc::clone(&self.owned_worker_ids);

        let worker = block_on_daemon(async move {
            Self::scoped_worker(
                &adapter,
                &bound_root,
                project_workspace_id.as_deref(),
                &assistant_owner_ids,
                &owned_worker_ids,
                &worker_id,
            )
            .await
        })??;

        let raw_transcript = worker.last_report.clone().unwrap_or_default();
        let (transcript, transcript_truncated) = match request.tail {
            Some(tail) if tail > 0 => {
                let lines: Vec<&str> = raw_transcript.lines().collect();
                if lines.len() > tail {
                    (lines[lines.len() - tail..].join("\n"), true)
                } else {
                    (raw_transcript, false)
                }
            }
            _ => (raw_transcript, false),
        };
        Ok(WorkerReadResponse {
            worker: worker.into_view(),
            transcript,
            transcript_truncated,
        })
    }

    fn worker_stop(&self, request: WorkerStopRequest) -> Result<WorkerView, McpToolError> {
        let adapter = self.adapter.clone();
        let worker_id = request.worker_id.clone();
        let reason = request.reason;
        let bound_root = self.workspace_root.clone();
        let project_workspace_id = self.project_workspace_id.clone();
        let assistant_owner_ids = self.assistant_owner_ids.clone();
        let owned_worker_ids = Arc::clone(&self.owned_worker_ids);

        let worker = block_on_daemon(async move {
            Self::scoped_worker(
                &adapter,
                &bound_root,
                project_workspace_id.as_deref(),
                &assistant_owner_ids,
                &owned_worker_ids,
                &worker_id,
            )
            .await?;

            if let Some(val) = adapter
                .try_dispatch_command(
                    "flint_worker_stop",
                    json!({
                        "request": {
                            "workerId": worker_id,
                            "reason": reason,
                        }
                    }),
                )
                .await
                .map_err(McpToolError::internal)?
            {
                let stopped = val.as_bool().unwrap_or(false);
                if !stopped {
                    return Err(McpToolError::not_found(format!(
                        "Worker not found or already terminal: {worker_id}"
                    )));
                }
                return Self::scoped_worker(
                    &adapter,
                    &bound_root,
                    project_workspace_id.as_deref(),
                    &assistant_owner_ids,
                    &owned_worker_ids,
                    &worker_id,
                )
                .await;
            }

            let mut updated: Option<LocalWorkerRecord> = None;
            {
                let mut guard = adapter
                    .fallback_workers
                    .lock()
                    .map_err(|_| McpToolError::internal("worker registry lock poisoned"))?;
                for worker in guard.iter_mut() {
                    if worker.id == worker_id {
                        if worker.status.is_terminal() {
                            return Err(McpToolError::not_found(format!(
                                "Worker not found or already terminal: {worker_id}"
                            )));
                        }
                        worker.status = WorkerStatus::Stopped;
                        if let Some(note) = reason.as_deref().filter(|s| !s.trim().is_empty()) {
                            worker.last_report = Some(note.to_string());
                        }
                        worker.updated_at = Utc::now().to_rfc3339();
                        updated = Some(worker.clone());
                        break;
                    }
                }
            }
            let record = updated.ok_or_else(|| {
                McpToolError::not_found(format!("Worker not found: {worker_id}"))
            })?;
            adapter.emit_event(
                WORKER_UPDATED_EVENT,
                serde_json::to_value(record.clone().into_view()).unwrap_or(Value::Null),
            );
            Ok(record)
        })??;

        Ok(worker.into_view())
    }

    fn item_add(&self, request: ItemAddRequest) -> Result<ItemView, McpToolError> {
        let store = self.item_store();
        let detail = store
            .create(
                CreateItem {
                    title: request.title,
                    description: request.description,
                    done_means: request.done_means,
                    workspace_path: request.workspace_path,
                    session_id: request.session_id,
                    ..Default::default()
                },
                "agent",
            )
            .map_err(|error| map_store_error(error, None))?;
        self.adapter.emit_event(
            ITEM_UPDATED,
            serde_json::to_value(&detail.item).unwrap_or(Value::Null),
        );
        Ok(map_item_view(detail.item))
    }

    fn item_show(&self, key: ItemKey) -> Result<ItemDetailView, McpToolError> {
        let store = self.item_store();
        let detail = store
            .get(&map_item_key(key))
            .map_err(|error| map_store_error(error, None))?;
        Ok(ItemDetailView {
            item: map_item_view(detail.item),
            events: detail.events.into_iter().map(map_item_event).collect(),
        })
    }

    fn item_list(&self, filter: ItemListFilter) -> Result<Vec<ItemSummary>, McpToolError> {
        let store = self.item_store();
        let items = store
            .list(filter.all)
            .map_err(|error| map_store_error(error, None))?;
        let mut summaries: Vec<ItemSummary> = items
            .into_iter()
            .filter(|item| match filter.status.as_deref() {
                Some(status) => item.status.to_string() == status,
                None => true,
            })
            .map(map_item_summary)
            .collect();
        if let Some(limit) = filter.limit {
            summaries.truncate(limit as usize);
        }
        Ok(summaries)
    }

    fn item_comment(&self, request: ItemCommentRequest) -> Result<ItemEventView, McpToolError> {
        let store = self.item_store();
        let key = map_item_key(request.key.resolve()?);
        let author = request.author.as_deref().unwrap_or("agent");
        let event = store
            .comment(
                &key,
                author,
                &request.text,
                None,
                request.request_id.as_deref(),
                &[],
            )
            .map_err(|error| map_store_error(error, None))?;
        if let Ok(detail) = store.get(&key) {
            self.adapter.emit_event(
                ITEM_UPDATED,
                serde_json::to_value(&detail.item).unwrap_or(Value::Null),
            );
        }
        Ok(map_item_event(event))
    }

    fn item_set(&self, request: ItemSetRequest) -> Result<ItemView, McpToolError> {
        let store = self.item_store();
        let key = map_item_key(request.key.resolve()?);
        let status = request
            .status
            .as_deref()
            .map(|value| {
                value
                    .parse::<ItemStatus>()
                    .map_err(|error| McpToolError::invalid_params(error.to_string()))
            })
            .transpose()?;
        let expected = request.expected_version;
        let detail = store
            .update(
                &key,
                UpdateItem {
                    expected_version: Some(expected),
                    title: request.title,
                    description: request.description,
                    done_means: request.done_means,
                    status,
                    waiting_note: request.waiting_note,
                    comment: request.comment,
                    ..Default::default()
                },
                "agent",
            )
            .map_err(|error| map_store_error(error, Some(expected)))?;
        self.adapter.emit_event(
            ITEM_UPDATED,
            serde_json::to_value(&detail.item).unwrap_or(Value::Null),
        );
        Ok(map_item_view(detail.item))
    }

    fn item_done(&self, request: ItemCloseRequest) -> Result<ItemView, McpToolError> {
        let store = self.item_store();
        let key = map_item_key(request.key.resolve()?);
        let expected = request.expected_version;
        let detail = store
            .close(
                &key,
                CloseItem {
                    status: ItemStatus::Done,
                    expected_version: Some(expected),
                    reason: request.reason,
                },
                "agent",
            )
            .map_err(|error| map_store_error(error, Some(expected)))?;
        self.adapter.emit_event(
            ITEM_UPDATED,
            serde_json::to_value(&detail.item).unwrap_or(Value::Null),
        );
        Ok(map_item_view(detail.item))
    }

    fn item_cancel(&self, request: ItemCloseRequest) -> Result<ItemView, McpToolError> {
        let store = self.item_store();
        let key = map_item_key(request.key.resolve()?);
        let expected = request.expected_version;
        let detail = store
            .close(
                &key,
                CloseItem {
                    status: ItemStatus::Cancelled,
                    expected_version: Some(expected),
                    reason: request.reason,
                },
                "agent",
            )
            .map_err(|error| map_store_error(error, Some(expected)))?;
        self.adapter.emit_event(
            ITEM_UPDATED,
            serde_json::to_value(&detail.item).unwrap_or(Value::Null),
        );
        Ok(map_item_view(detail.item))
    }

    fn new_chat(&self, request: NewChatRequest) -> Result<NewChatResponse, McpToolError> {
        let adapter = self.adapter.clone();
        let bound_root = self.workspace_root.clone();
        let project_workspace_id = self.project_workspace_id.clone();
        let is_assistant_workspace = self.is_assistant_workspace;
        let requested_root = request.workspace_root;
        let title = request
            .title
            .unwrap_or_else(|| "Flint Handoff Chat".to_string());
        let agent_type = request.agent_id.unwrap_or_else(|| "Standard".to_string());
        let handoff = request.handoff;

        let session_id = block_on_daemon(async move {
            let resolved_root = match requested_root.as_deref().map(str::trim) {
                Some(raw) if !raw.is_empty() => {
                    scoped_workspace_root(
                        &adapter.workspaces,
                        &bound_root,
                        project_workspace_id.as_deref(),
                        is_assistant_workspace,
                        raw,
                    )
                    .await?
                }
                _ => bound_root,
            };
            let workspace_path = resolved_root.to_string_lossy().into_owned();
            let workspace_id = adapter
                .workspaces
                .find_workspace_by_path(&workspace_path)
                .await
                .map(|ws| ws.id);

            if let Some(created) = adapter
                .try_dispatch_command(
                    "create_session",
                    json!({
                        "request": {
                            "sessionName": title,
                            "agentType": agent_type,
                            "workspacePath": workspace_path,
                            "workspaceId": workspace_id,
                        }
                    }),
                )
                .await
                .map_err(McpToolError::internal)?
            {
                if let Some(sid) = created
                    .get("sessionId")
                    .or_else(|| created.get("session_id"))
                    .and_then(Value::as_str)
                    .filter(|s| !s.trim().is_empty())
                {
                    return Ok::<String, McpToolError>(sid.to_string());
                }
            }

            let sid = format!("sess_{}", Uuid::new_v4().simple());
            adapter.emit_event(
                "agentic://session-created",
                json!({
                    "sessionId": sid,
                    "sessionName": title,
                    "agentType": agent_type,
                    "workspacePath": workspace_path,
                    "workspaceId": workspace_id,
                }),
            );
            Ok(sid)
        })??;

        Ok(NewChatResponse {
            session_id,
            handoff_path: None,
            summary: handoff,
        })
    }

    fn board_post(&self, request: BoardPostRequest) -> Result<BoardPostResponse, McpToolError> {
        let mut lock_acquired = false;
        if let Some(lock) = request.lock {
            let mut locks = self
                .board_locks
                .lock()
                .map_err(|_| McpToolError::internal("board lock poisoned"))?;
            if let Some(existing) = locks.get(&lock.resource) {
                if existing != &lock.owner {
                    return Err(McpToolError::forbidden(format!(
                        "resource {} is locked by {}",
                        lock.resource, existing
                    )));
                }
            }
            locks.insert(lock.resource, lock.owner);
            lock_acquired = true;
        }
        Ok(BoardPostResponse {
            post_id: format!("post_{}", Uuid::new_v4().simple()),
            board_id: request.board_id,
            element: request.element,
            round: request.round,
            target_element: request.target_element,
            lock_acquired,
        })
    }
}

// ============================================================================
// BackgroundJobBackend (job_start, job_status, job_list, job_cancel)
// ============================================================================

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StartJobRequest {
    session_id: String,
    #[serde(default, alias = "workspace_path")]
    workspace_path: String,
    title: String,
    command: String,
    #[serde(default)]
    cwd: Option<String>,
    #[serde(default, alias = "on_complete_prompt")]
    on_complete_prompt: Option<String>,
    #[serde(default = "default_wake_on_complete", alias = "wake_on_complete")]
    wake_on_complete: bool,
}

fn default_wake_on_complete() -> bool {
    true
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ListJobsRequest {
    #[serde(default, alias = "session_id")]
    session_id: Option<String>,
    #[serde(default, alias = "workspace_path")]
    workspace_path: Option<String>,
    #[serde(default, alias = "include_dismissed")]
    include_dismissed: bool,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ReadJobRequest {
    #[serde(alias = "job_id")]
    job_id: String,
    #[serde(default, alias = "tail_lines")]
    tail_lines: Option<usize>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct JobTargetRequest {
    #[serde(alias = "job_id")]
    job_id: String,
}

struct DaemonBackgroundJobBackend {
    adapter: DaemonMcpRuntimeAdapter,
    workspace_root: PathBuf,
}

fn persist_bg_job_view(jobs_dir: &Path, view: &DaemonBackgroundJobView) {
    let meta_path = jobs_dir.join(format!("{}.json", sanitize_id_component(&view.id)));
    if let Ok(val) = serde_json::to_value(view) {
        let _ = atomic_write_json(&meta_path, &val);
    }
}

// A preview retains only enough bytes for MAX_BG_JOB_LINE_CHARS Unicode
// scalars. On Windows, native tools and PowerShell 5.1 parse-time errors emit
// the OEM/ANSI code page (e.g. GBK/CP936) before UTF-8 init runs; decode those
// cleanly instead of emitting replacement characters.
const BG_JOB_PREFIX_BYTES: usize = 4 * MAX_BG_JOB_LINE_CHARS;

#[cfg(windows)]
fn decode_windows_code_page(bytes: &[u8], code_page: u32, strict: bool) -> Option<String> {
    if bytes.is_empty() || bytes.len() > i32::MAX as usize {
        return None;
    }
    #[link(name = "kernel32")]
    extern "system" {
        fn MultiByteToWideChar(
            code_page: u32,
            dw_flags: u32,
            lp_multi_byte_str: *const u8,
            cb_multi_byte: i32,
            lp_wide_char_str: *mut u16,
            cch_wide_char: i32,
        ) -> i32;
    }
    const MB_ERR_INVALID_CHARS: u32 = 0x0000_0008;
    let flags = if strict { MB_ERR_INVALID_CHARS } else { 0 };
    let src_len = bytes.len() as i32;
    // SAFETY: `bytes` is a valid slice of `src_len` bytes; passing null output with 0 length
    // queries the required UTF-16 buffer size without writing memory.
    let wide_len = unsafe {
        MultiByteToWideChar(
            code_page,
            flags,
            bytes.as_ptr(),
            src_len,
            std::ptr::null_mut(),
            0,
        )
    };
    if wide_len <= 0 {
        return None;
    }
    let mut wide = vec![0u16; wide_len as usize];
    // SAFETY: `wide` is allocated with exactly `wide_len` `u16` elements as returned above.
    let written = unsafe {
        MultiByteToWideChar(
            code_page,
            flags,
            bytes.as_ptr(),
            src_len,
            wide.as_mut_ptr(),
            wide_len,
        )
    };
    if written <= 0 {
        return None;
    }
    wide.truncate(written as usize);
    Some(String::from_utf16_lossy(&wide))
}

fn decode_bg_job_bytes(bytes: &[u8]) -> std::borrow::Cow<'_, str> {
    if let Ok(valid) = std::str::from_utf8(bytes) {
        return std::borrow::Cow::Borrowed(valid);
    }
    #[cfg(windows)]
    {
        const CP_ACP: u32 = 0;
        const CP_OEMCP: u32 = 1;
        if let Some(decoded) = decode_windows_code_page(bytes, CP_OEMCP, true)
            .or_else(|| decode_windows_code_page(bytes, CP_ACP, true))
            .or_else(|| decode_windows_code_page(bytes, CP_OEMCP, false))
            .or_else(|| decode_windows_code_page(bytes, CP_ACP, false))
        {
            return std::borrow::Cow::Owned(decoded);
        }
    }
    String::from_utf8_lossy(bytes)
}

fn bg_job_line_preview(bytes: &[u8]) -> String {
    let text = decode_bg_job_bytes(bytes);
    strip_ansi_codes(&truncate_chars(text.trim_end_matches('\r'), MAX_BG_JOB_LINE_CHARS))
}

fn read_tail_lines_from_file(path: &Path, max_lines: usize) -> Vec<String> {
    use std::io::{Read, Seek, SeekFrom};

    // Historical logs and new raw logs can contain arbitrarily long lines.
    // Scan backwards for delimiters, then read only the selected prefixes.
    let read = || -> std::io::Result<Vec<String>> {
        let mut file = std::fs::File::open(path)?;
        let size = file.seek(SeekFrom::End(0))?;
        let limit = max_lines.min(MAX_BG_JOB_TAIL_LINES);
        if size == 0 || limit == 0 {
            return Ok(Vec::new());
        }
        let mut ranges = Vec::with_capacity(limit);
        let mut buf = vec![0; BG_JOB_PIPE_CHUNK_BYTES];
        let mut pos = size;
        let mut end = size;
        'scan: while pos != 0 {
            let n = pos.min(buf.len() as u64) as usize;
            pos -= n as u64;
            file.seek(SeekFrom::Start(pos))?;
            file.read_exact(&mut buf[..n])?;
            for (i, &b) in buf[..n].iter().enumerate().rev() {
                if b == b'\n' {
                    let newline = pos + i as u64;
                    if newline + 1 < size {
                        ranges.push((newline + 1, end));
                        if ranges.len() == limit {
                            break 'scan;
                        }
                    }
                    end = newline;
                }
            }
        }
        if ranges.len() < limit {
            ranges.push((0, end));
        }
        let mut lines = Vec::with_capacity(ranges.len());
        buf.resize(BG_JOB_PREFIX_BYTES, 0);
        for (start, end) in ranges.into_iter().rev() {
            let n = (end - start).min(buf.len() as u64) as usize;
            file.seek(SeekFrom::Start(start))?;
            file.read_exact(&mut buf[..n])?;
            lines.push(bg_job_line_preview(&buf[..n]));
        }
        Ok(lines)
    };
    read().unwrap_or_default()
}

fn strip_ansi_codes(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut chars = input.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '\x1b' {
            if matches!(chars.peek(), Some('[')) {
                chars.next();
                for c in chars.by_ref() {
                    if ('@'..='~').contains(&c) {
                        break;
                    }
                }
            }
            continue;
        }
        out.push(ch);
    }
    out
}

fn format_bg_elapsed(elapsed: Duration) -> String {
    let secs = elapsed.as_secs();
    let hours = secs / 3600;
    let mins = (secs % 3600) / 60;
    let rem = secs % 60;
    if hours > 0 {
        format!("{hours}h {mins:02}m {rem:02}s")
    } else if mins > 0 {
        format!("{mins}m {rem:02}s")
    } else {
        format!("{rem}s")
    }
}

fn build_bg_wakeup_display_summary(job: &DaemonBackgroundJobView, elapsed: Duration) -> String {
    let duration = format_bg_elapsed(elapsed);
    match job.status {
        BackgroundJobStatus::Completed => {
            format!("后台任务已完成：{}（{}）", job.title, duration)
        }
        BackgroundJobStatus::Failed => {
            let exit = job
                .exit_code
                .map(|c| format!("exit {c}"))
                .unwrap_or_else(|| "失败".to_string());
            format!("后台任务执行失败：{}（{}，{}）", job.title, exit, duration)
        }
        BackgroundJobStatus::Cancelled => format!("后台任务已停止：{}", job.title),
        BackgroundJobStatus::Running => format!("后台任务更新：{}", job.title),
    }
}

fn build_bg_wakeup_prompt(
    job: &DaemonBackgroundJobView,
    tail_lines: &[String],
    elapsed: Duration,
) -> String {
    let header = match job.status {
        BackgroundJobStatus::Completed => "[Flint Background Job Completed]",
        BackgroundJobStatus::Failed => "[Flint Background Job Failed]",
        BackgroundJobStatus::Cancelled => "[Flint Background Job Cancelled]",
        BackgroundJobStatus::Running => "[Flint Background Job Update]",
    };
    let exit_str = job
        .exit_code
        .map(|code| code.to_string())
        .unwrap_or_else(|| "unknown".to_string());
    let mut out = format!(
        "{header}\n\
         Title: {title}\n\
         Job ID: {id}\n\
         Status: {status} (exit code: {exit_str}, duration: {duration})\n\
         Log file: {log_path}\n",
        title = job.title,
        id = job.id,
        status = job.status.as_str(),
        duration = format_bg_elapsed(elapsed),
        log_path = job.log_path,
    );
    if !tail_lines.is_empty() {
        out.push_str("\nRecent output (tail):\n```\n");
        for line in tail_lines {
            out.push_str(line);
            out.push('\n');
        }
        out.push_str("```\n");
    }
    if let Some(prompt) = job
        .on_complete_prompt
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        out.push_str("\nFollow-up instruction:\n");
        out.push_str(prompt);
        out.push('\n');
    }
    out.push_str(
        "\nHandle this background job completion naturally for the user (report the outcome concisely, and carry out the follow-up instruction if any). Do not echo the bracketed header verbatim.",
    );
    out
}

fn build_shell_command(command: &str, cwd: &Path) -> Command {
    #[cfg(windows)]
    let mut cmd = {
        let mut c = create_tokio_command("powershell.exe");
        let utf8_wrapped = format!(
            "$OutputEncoding = [Console]::OutputEncoding = [System.Text.UTF8Encoding]::new($false); {command}"
        );
        c.args(["-NoProfile", "-NonInteractive", "-Command", &utf8_wrapped]);
        c
    };
    #[cfg(not(windows))]
    let mut cmd = {
        let mut c = create_tokio_command("sh");
        c.args(["-lc", command]);
        c
    };
    cmd.current_dir(cwd)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    cmd
}

// Batch complete lines when available. For an unterminated line, return a
// bounded piece instead of growing a String until LF. Keep the partial piece
// on self: selecting the other pipe must not lose bytes already consumed.
struct BgJobPipe<R> {
    reader: BufReader<R>,
    partial: Vec<u8>,
    closed: bool,
}

impl<R: AsyncRead + Unpin> BgJobPipe<R> {
    fn new(pipe: R) -> Self {
        Self {
            reader: BufReader::new(pipe),
            partial: Vec::new(),
            closed: false,
        }
    }

    async fn next_chunk(&mut self) -> Vec<u8> {
        loop {
            let available = match self.reader.fill_buf().await {
                Ok([]) => break,
                Ok(bytes) => bytes,
                Err(error) => {
                    log::warn!("Background job pipe read failed: {error}");
                    break;
                }
            };
            let room = BG_JOB_PIPE_CHUNK_BYTES - self.partial.len();
            let available = &available[..available.len().min(room)];
            let n = available
                .iter()
                .rposition(|&b| b == b'\n')
                .map_or(available.len(), |i| i + 1);
            self.partial.extend_from_slice(&available[..n]);
            self.reader.consume(n);
            if self.partial.ends_with(b"\n") || self.partial.len() == BG_JOB_PIPE_CHUNK_BYTES {
                return std::mem::take(&mut self.partial);
            }
        }
        self.closed = true;
        std::mem::take(&mut self.partial)
    }
}

#[derive(Default)]
struct BgJobLinePrefix(Vec<u8>);

impl BgJobLinePrefix {
    fn consume(&mut self, bytes: &[u8], eof: bool, mut emit: impl FnMut(String)) {
        for piece in bytes.split_inclusive(|&b| b == b'\n') {
            let line = piece.strip_suffix(b"\n");
            let part = line.unwrap_or(piece);
            let n = part.len().min(BG_JOB_PREFIX_BYTES - self.0.len());
            self.0.extend_from_slice(&part[..n]);
            if line.is_some() {
                emit(bg_job_line_preview(&self.0));
                self.0.clear();
            }
        }
        if eof && !self.0.is_empty() {
            emit(bg_job_line_preview(&self.0));
            self.0.clear();
        }
    }
}

struct BgJobLog {
    file: tokio::fs::File,
    remaining: usize,
    truncated: bool,
}

impl BgJobLog {
    async fn record(&mut self, chunk: &[u8]) -> std::io::Result<()> {
        let n = self.remaining.min(chunk.len());
        if n != 0 {
            self.file.write_all(&chunk[..n]).await?;
            self.remaining -= n;
        }
        if n < chunk.len() && !self.truncated {
            self.truncated = true;
            self.file.write_all(BG_JOB_LOG_LIMIT_NOTICE).await?;
        }
        Ok(())
    }

    async fn finish(mut self, tail: &[String]) -> std::io::Result<()> {
        if self.truncated {
            for line in tail {
                self.file.write_all(line.as_bytes()).await?;
                self.file.write_all(b"\n").await?;
            }
        }
        self.file.flush().await
    }
}

async fn drain_bg_job_output(
    stdout: impl AsyncRead + Unpin,
    stderr: impl AsyncRead + Unpin,
    log_file: tokio::fs::File,
    live: &TokioMutex<LiveBackgroundJob>,
    adapter: &DaemonMcpRuntimeAdapter,
    jobs_dir: &Path,
) {
    let mut stdout = BgJobPipe::new(stdout);
    let mut stderr = BgJobPipe::new(stderr);
    let mut prefixes = [BgJobLinePrefix::default(), BgJobLinePrefix::default()];
    let mut log = Some(BgJobLog {
        file: log_file,
        remaining: BG_JOB_RAW_LOG_LIMIT,
        truncated: false,
    });
    let mut last_emit = Instant::now() - BG_JOB_LIVE_EMIT_THROTTLE;
    // No producer queue: the two pipes backpressure on the log sink. Partial
    // lines are independent even when long records interleave in the raw log.
    while !stdout.closed || !stderr.closed {
        let (stream, bytes) = tokio::select! {
            bytes = stdout.next_chunk(), if !stdout.closed => (0, bytes),
            bytes = stderr.next_chunk(), if !stderr.closed => (1, bytes),
        };
        if let Some(file) = &mut log {
            let decoded = decode_bg_job_bytes(&bytes);
            if let Err(error) = file.record(decoded.as_bytes()).await {
                log::warn!("Background job log write failed: {error}");
                log = None; // Keep draining even if the disk fills up.
            }
        }
        let snapshot = {
            let mut guard = live.lock().await;
            let before = guard.view.line_count;
            guard.view.log_truncated |= log.as_ref().is_none_or(|f| f.truncated);
            let eof = if stream == 0 {
                stdout.closed
            } else {
                stderr.closed
            };
            prefixes[stream].consume(&bytes, eof, |line| guard.append_line(line));
            let changed = guard.view.line_count != before;
            if changed {
                guard.view.updated_at = Utc::now().to_rfc3339();
            }
            if changed && last_emit.elapsed() >= BG_JOB_LIVE_EMIT_THROTTLE {
                last_emit = Instant::now();
                Some(guard.view.clone())
            } else {
                None
            }
        };
        if let Some(snapshot) = snapshot {
            persist_bg_job_view(jobs_dir, &snapshot);
            adapter.emit_event(
                BG_JOB_UPDATED_EVENT,
                serde_json::to_value(&snapshot).unwrap_or(Value::Null),
            );
        }
    }
    if let Some(file) = log {
        let tail = if file.truncated {
            live.lock().await.tail_slice(MAX_BG_JOB_TAIL_LINES)
        } else {
            Vec::new()
        };
        if let Err(error) = file.finish(&tail).await {
            log::warn!("Background job log flush failed: {error}");
        }
    }
}

async fn supervise_bg_job(
    mut child: tokio::process::Child,
    mut tree: TreeGuard,
    cancel: &CancellationToken,
    drain: impl Future<Output = ()>,
) -> std::io::Result<Option<std::process::ExitStatus>> {
    let wait = async move {
        let exit = tokio::select! {
            biased;
            _ = cancel.cancelled() => None,
            result = child.wait() => Some(result),
        };
        // The shell exiting successfully does not mean its children exited.
        // Close the Job / kill the owned group before waiting for inherited
        // pipes. The monitor never looks up a process tree by a saved PID.
        let cleanup = tree.terminate();
        if !matches!(&exit, Some(Ok(_))) {
            let _ = child.start_kill();
            child.wait().await?;
        }
        cleanup?;
        exit.transpose()
    };
    tokio::pin!(wait, drain);
    tokio::select! {
        biased;
        result = &mut wait => {
            // An unrelated/escaped writer can keep a pipe open. Dropping this
            // scoped future closes both readers; there are no detached tasks.
            if tokio::time::timeout(BG_JOB_PIPE_DRAIN_TIMEOUT, drain).await.is_err() {
                log::warn!("Background job pipe drain timed out after tree cleanup");
            }
            result
        }
        () = &mut drain => wait.await, // EOF on both streams need not mean exit.
    }
}

impl BackgroundJobBackend for DaemonBackgroundJobBackend {
    fn job_start(&self, arguments: Value) -> Result<Value, McpToolError> {
        let mut request: StartJobRequest = serde_json::from_value(arguments)
            .map_err(|error| McpToolError::invalid_params(error.to_string()))?;
        if request.session_id.trim().is_empty() {
            return Err(McpToolError::invalid_params("sessionId must not be empty"));
        }
        if request.title.trim().is_empty() {
            return Err(McpToolError::invalid_params("title must not be empty"));
        }
        if request.command.trim().is_empty() {
            return Err(McpToolError::invalid_params("command must not be empty"));
        }
        if request.workspace_path.trim().is_empty() {
            request.workspace_path = self.workspace_root.to_string_lossy().into_owned();
        }
        let cwd_path = request
            .cwd
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| self.workspace_root.clone());
        if !cwd_path.is_dir() {
            return Err(McpToolError::invalid_params(format!(
                "cwd does not exist or is not a directory: {}",
                cwd_path.display()
            )));
        }

        let adapter = self.adapter.clone();
        let jobs_dir = adapter.flint_native.bg_jobs_dir().to_path_buf();
        let job_id = format!("job_{}", &Uuid::new_v4().simple().to_string()[..12]);
        let log_path = jobs_dir.join(format!("{job_id}.log"));
        let now = Utc::now().to_rfc3339();
        let view = DaemonBackgroundJobView {
            id: job_id.clone(),
            session_id: request.session_id.trim().to_string(),
            workspace_path: request.workspace_path,
            title: request.title.trim().to_string(),
            command: request.command,
            cwd: cwd_path.to_string_lossy().into_owned(),
            status: BackgroundJobStatus::Running,
            exit_code: None,
            started_at: now.clone(),
            updated_at: now,
            finished_at: None,
            log_path: log_path.to_string_lossy().into_owned(),
            log_truncated: false,
            last_output_line: None,
            line_count: 0,
            on_complete_prompt: request.on_complete_prompt,
            wake_on_complete: request.wake_on_complete,
            dismissed: false,
        };

        // The synchronous MCP bridge can create a short-lived runtime. Bind
        // both the process IO registration and its monitor to the daemon.
        let handle = adapter
            .runtime_handle()
            .ok_or_else(|| McpToolError::internal("No runtime for background job supervision"))?;
        let result_view = block_on_daemon(async move {
            tokio::fs::create_dir_all(&jobs_dir)
                .await
                .map_err(|err| McpToolError::internal(format!("create bg_jobs dir: {err}")))?;
            // Admission and publication share the shutdown lock: a racing
            // start is either rejected before spawn or included in shutdown.
            let mut jobs = adapter.live_bg_jobs.lock().await;
            if jobs.closing {
                return Err(McpToolError::internal(
                    "Background job supervisor is shutting down",
                ));
            }
            let log_file = OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(&log_path)
                .await
                .map_err(|err| McpToolError::internal(format!("create job log: {err}")))?;
            // owned_process is the daemon's streaming process-tree facade:
            // a private pgid, or suspended spawn + kill-on-close Job + resume.
            let spawned = {
                let _runtime = handle.enter();
                spawn_tokio(&mut build_shell_command(&view.command, &cwd_path))
            };
            let (mut child, tree) = match spawned {
                Ok(owned) => owned,
                Err(error) => {
                    drop(jobs);
                    drop(log_file);
                    let _ = tokio::fs::remove_file(&log_path).await;
                    return Err(McpToolError::internal(format!(
                        "spawn managed background job: {error}"
                    )));
                }
            };
            let stdout = child.stdout.take().expect("piped background job stdout");
            let stderr = child.stderr.take().expect("piped background job stderr");
            let cancel_token = CancellationToken::new();
            let (finished_tx, finished) = watch::channel(false);
            let live = Arc::new(TokioMutex::new(LiveBackgroundJob {
                view: view.clone(),
                tail: VecDeque::with_capacity(MAX_BG_JOB_TAIL_LINES),
                started_instant: Instant::now(),
                cancel_token: cancel_token.clone(),
                finished,
            }));
            jobs.by_id.insert(job_id.clone(), Arc::clone(&live));
            drop(jobs);
            persist_bg_job_view(&jobs_dir, &view);
            adapter.emit_event(
                BG_JOB_UPDATED_EVENT,
                serde_json::to_value(&view).unwrap_or(Value::Null),
            );

            handle.spawn({
                let adapter = adapter.clone();
                let jobs_dir = jobs_dir.clone();
                async move {
                    let output = drain_bg_job_output(stdout, stderr, log_file, &live, &adapter, &jobs_dir);
                    let exit = supervise_bg_job(child, tree, &cancel_token, output).await;

                    let (final_view, tail_for_wakeup, elapsed, should_wake) = {
                        let mut guard = live.lock().await;
                        let finished = Utc::now().to_rfc3339();
                        let (final_status, exit_code) = match exit {
                            Err(error) => {
                                log::warn!("Background job {job_id} supervision failed: {error}");
                                (BackgroundJobStatus::Failed, None)
                            }
                            // A cancel arriving during the final drain must not
                            // rewrite an already observed shell exit code.
                            Ok(None) => (BackgroundJobStatus::Cancelled, None),
                            Ok(Some(exit)) if exit.success() => (BackgroundJobStatus::Completed, exit.code()),
                            Ok(Some(exit)) => (BackgroundJobStatus::Failed, exit.code()),
                        };
                        guard.view.status = final_status;
                        guard.view.exit_code = exit_code;
                        guard.view.updated_at = finished.clone();
                        guard.view.finished_at = Some(finished);
                        let should_wake = !cancel_token.is_cancelled()
                            && final_status != BackgroundJobStatus::Cancelled
                            && guard.view.wake_on_complete
                            && !guard.view.session_id.is_empty();
                        (
                            guard.view.clone(),
                            guard.tail_slice(BG_JOB_WAKEUP_TAIL_LINES),
                            guard.started_instant.elapsed(),
                            should_wake,
                        )
                    };
                    persist_bg_job_view(&jobs_dir, &final_view);
                    adapter.emit_event(
                        BG_JOB_UPDATED_EVENT,
                        serde_json::to_value(&final_view).unwrap_or(Value::Null),
                    );
                    adapter.live_bg_jobs.lock().await.by_id.remove(&job_id);
                    let _ = finished_tx.send(true);

                    if should_wake {
                        let wakeup_prompt =
                            build_bg_wakeup_prompt(&final_view, &tail_for_wakeup, elapsed);
                        let display_summary =
                            build_bg_wakeup_display_summary(&final_view, elapsed);
                        let mut params = json!({
                            "sessionId": final_view.session_id,
                            "content": wakeup_prompt,
                            "mode": "queue",
                            "origin": BG_JOB_WAKEUP_ORIGIN,
                            "composerDraft": {
                                "value": display_summary,
                                "contexts": [],
                                "pendingLargePastes": {},
                            },
                        });
                        if !final_view.workspace_path.trim().is_empty() {
                            params["workspacePath"] = json!(final_view.workspace_path);
                        }
                        if let Err(error) = adapter
                            .try_dispatch_command("flint_turn_enqueue_or_steer", params)
                            .await
                        {
                            log::warn!(
                                "Daemon background job {} wakeup delivery failed for session {}: {}",
                                final_view.id,
                                final_view.session_id,
                                error
                            );
                        }
                    }
                }
            });

            Ok::<DaemonBackgroundJobView, McpToolError>(view)
        })??;

        serde_json::to_value(&result_view)
            .map_err(|error| McpToolError::internal(error.to_string()))
    }

    fn job_status(&self, arguments: Value) -> Result<Value, McpToolError> {
        let request: ReadJobRequest = serde_json::from_value(arguments)
            .map_err(|error| McpToolError::invalid_params(error.to_string()))?;
        let tail_limit = request
            .tail_lines
            .unwrap_or(DEFAULT_BG_JOB_TAIL_LINES)
            .clamp(1, MAX_BG_JOB_TAIL_LINES);
        let adapter = self.adapter.clone();
        let job_id = request.job_id.trim().to_string();
        if job_id.is_empty() {
            return Err(McpToolError::invalid_params("jobId must not be empty"));
        }

        let detail = block_on_daemon(async move {
            if let Some(live) = adapter.live_bg_jobs.lock().await.by_id.get(&job_id).cloned() {
                let guard = live.lock().await;
                return Ok(DaemonBackgroundJobDetail {
                    job: guard.view.clone(),
                    tail_lines: guard.tail_slice(tail_limit),
                });
            }

            let jobs_dir = adapter.flint_native.bg_jobs_dir().to_path_buf();
            let meta_path = jobs_dir.join(format!("{}.json", sanitize_id_component(&job_id)));
            let raw = std::fs::read_to_string(&meta_path)
                .map_err(|_| McpToolError::not_found(format!("Background job not found: {job_id}")))?;
            let job: DaemonBackgroundJobView = serde_json::from_str(&raw)
                .map_err(|err| McpToolError::internal(format!("Invalid job metadata: {err}")))?;
            let tail_lines = read_tail_lines_from_file(Path::new(&job.log_path), tail_limit);
            Ok(DaemonBackgroundJobDetail { job, tail_lines })
        })??;

        serde_json::to_value(&detail).map_err(|error| McpToolError::internal(error.to_string()))
    }

    fn job_list(&self, arguments: Value) -> Result<Value, McpToolError> {
        let mut request: ListJobsRequest = serde_json::from_value(arguments)
            .map_err(|error| McpToolError::invalid_params(error.to_string()))?;
        if request.session_id.is_none() && request.workspace_path.is_none() {
            request.workspace_path = Some(self.workspace_root.to_string_lossy().into_owned());
        }
        let adapter = self.adapter.clone();
        let jobs_dir = adapter.flint_native.bg_jobs_dir().to_path_buf();

        let list = block_on_daemon(async move {
            let mut by_id: HashMap<String, DaemonBackgroundJobView> = HashMap::new();
            if let Ok(entries) = std::fs::read_dir(&jobs_dir) {
                for entry in entries.flatten() {
                    let path = entry.path();
                    if path.extension().and_then(|e| e.to_str()) != Some("json") {
                        continue;
                    }
                    if let Ok(raw) = std::fs::read_to_string(&path) {
                        if let Ok(job) = serde_json::from_str::<DaemonBackgroundJobView>(&raw) {
                            by_id.insert(job.id.clone(), job);
                        }
                    }
                }
            }
            let live_entries: Vec<Arc<TokioMutex<LiveBackgroundJob>>> =
                adapter.live_bg_jobs.lock().await.by_id.values().cloned().collect();
            for live in live_entries {
                let guard = live.lock().await;
                by_id.insert(guard.view.id.clone(), guard.view.clone());
            }

            let mut jobs: Vec<DaemonBackgroundJobView> = by_id
                .into_values()
                .filter(|job| request.include_dismissed || !job.dismissed)
                .filter(|job| match request.session_id.as_deref() {
                    Some(sid) => job.session_id == sid,
                    None => true,
                })
                .filter(|job| match request.workspace_path.as_deref() {
                    Some(ws) => job.workspace_path == ws,
                    None => true,
                })
                .collect();
            jobs.sort_by(|a, b| b.started_at.cmp(&a.started_at).then_with(|| a.id.cmp(&b.id)));
            jobs
        })?;

        serde_json::to_value(&list).map_err(|error| McpToolError::internal(error.to_string()))
    }

    fn job_cancel(&self, arguments: Value) -> Result<Value, McpToolError> {
        let request: JobTargetRequest = serde_json::from_value(arguments)
            .map_err(|error| McpToolError::invalid_params(error.to_string()))?;
        let job_id = request.job_id.trim().to_string();
        if job_id.is_empty() {
            return Err(McpToolError::invalid_params("jobId must not be empty"));
        }
        let adapter = self.adapter.clone();
        let jobs_dir = adapter.flint_native.bg_jobs_dir().to_path_buf();

        let view = block_on_daemon(async move {
            let live = adapter.live_bg_jobs.lock().await.by_id.get(&job_id).cloned();
            if let Some(live) = live {
                return cancel_live_bg_job(live).await.map_err(McpToolError::internal);
            }

            let meta_path = jobs_dir.join(format!("{}.json", sanitize_id_component(&job_id)));
            let raw = std::fs::read_to_string(&meta_path)
                .map_err(|_| McpToolError::not_found(format!("Background job not found: {job_id}")))?;
            let mut job: DaemonBackgroundJobView = serde_json::from_str(&raw)
                .map_err(|err| McpToolError::internal(format!("Invalid job metadata: {err}")))?;
            if !job.status.is_active() {
                return Ok(job);
            }
            let now = Utc::now().to_rfc3339();
            job.status = BackgroundJobStatus::Cancelled;
            job.updated_at = now.clone();
            if job.finished_at.is_none() {
                job.finished_at = Some(now);
            }
            persist_bg_job_view(&jobs_dir, &job);
            adapter.emit_event(
                BG_JOB_UPDATED_EVENT,
                serde_json::to_value(&job).unwrap_or(Value::Null),
            );
            Ok(job)
        })??;

        serde_json::to_value(&view).map_err(|error| McpToolError::internal(error.to_string()))
    }
}

// ============================================================================
// FingerprintBrowserBackend (fingerprint_browser_*)
// ============================================================================

struct DaemonFingerprintBrowserBackend {
    adapter: DaemonMcpRuntimeAdapter,
}

impl FingerprintBrowserBackend for DaemonFingerprintBrowserBackend {
    fn fingerprint_browser_status(&self, _arguments: Value) -> Result<Value, McpToolError> {
        let adapter = self.adapter.clone();
        block_on_daemon(async move {
            adapter
                .try_dispatch_command("fingerprint_browser_get_status", json!({}))
                .await
                .map_err(McpToolError::internal)?
                .ok_or_else(|| {
                    McpToolError::unavailable("Fingerprint browser runtime is not attached")
                })
        })?
    }

    fn fingerprint_browser_list_profiles(&self, _arguments: Value) -> Result<Value, McpToolError> {
        let status = self.fingerprint_browser_status(Value::Null)?;
        Ok(json!({
            "defaultProfileId": status.get("defaultProfileId").cloned().unwrap_or(Value::Null),
            "installed": status.get("installed").cloned().unwrap_or(Value::Bool(false)),
            "profiles": status.get("profiles").cloned().unwrap_or_else(|| Value::Array(Vec::new())),
            "runningInstances": status.get("runningInstances").cloned().unwrap_or_else(|| Value::Array(Vec::new())),
        }))
    }

    fn fingerprint_browser_launch(&self, arguments: Value) -> Result<Value, McpToolError> {
        let adapter = self.adapter.clone();
        block_on_daemon(async move {
            adapter
                .try_dispatch_command(
                    "fingerprint_browser_launch_profile",
                    json!({ "request": arguments }),
                )
                .await
                .map_err(McpToolError::internal)?
                .ok_or_else(|| {
                    McpToolError::unavailable("Fingerprint browser runtime is not attached")
                })
        })?
    }

    fn fingerprint_browser_stop(&self, arguments: Value) -> Result<Value, McpToolError> {
        let profile_id = arguments
            .get("profileId")
            .or_else(|| arguments.get("profile_id"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| McpToolError::invalid_params("profileId is required"))?
            .to_string();
        let adapter = self.adapter.clone();
        let profile_id_for_call = profile_id.clone();
        let stopped = block_on_daemon(async move {
            let val = adapter
                .try_dispatch_command(
                    "fingerprint_browser_stop_profile",
                    json!({ "request": { "profileId": profile_id_for_call } }),
                )
                .await
                .map_err(McpToolError::internal)?
                .ok_or_else(|| {
                    McpToolError::unavailable("Fingerprint browser runtime is not attached")
                })?;
            Ok::<bool, McpToolError>(val.as_bool().unwrap_or(false))
        })??;
        Ok(json!({
            "profileId": profile_id,
            "stopped": stopped,
        }))
    }
}

// ============================================================================
// Workspace Server Builder + Loopback HTTP Host
// ============================================================================

#[derive(Clone)]
struct WorkspaceMcpEntry {
    provider: Arc<dyn ToolProvider>,
    server: Arc<McpServer>,
}

/// Wire status payload returned by `flint_mcp_server_status` (superset of
/// Tauri's `FlintMcpServerStatus` + Electron/daemon diagnostics).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DaemonMcpServerStatus {
    pub running: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub port: Option<u16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bound_address: Option<String>,
    pub tool_count: usize,
    pub memory_tools_enabled: bool,
    pub super_agent_tools_enabled: bool,
    pub background_job_tools_enabled: bool,
    pub fingerprint_browser_tools_enabled: bool,
}

/// Request payload for `flint_mcp_build_injection`.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BuildMcpInjectionRequest {
    pub harness: String,
    #[serde(alias = "workspace_root")]
    pub workspace_root: String,
    #[serde(default, alias = "prefer_http")]
    pub prefer_http: bool,
}

fn parse_acp_harness(raw: &str) -> Result<AcpHarness, String> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "flint" | "dsh" | "builtin" => Ok(AcpHarness::Flint),
        "antigravity" | "agy" => Ok(AcpHarness::Antigravity),
        "claude" | "claude-code" | "claude_code" => Ok(AcpHarness::ClaudeCode),
        "omp" | "oh-my-pi" | "oh_my_pi" => Ok(AcpHarness::Omp),
        "codex" => Ok(AcpHarness::Codex),
        "opencode" | "open-code" | "open_code" => Ok(AcpHarness::Opencode),
        other => serde_json::from_value::<AcpHarness>(Value::String(other.to_string()))
            .map_err(|_| format!("Unsupported ACP harness: '{raw}'")),
    }
}

/// Zero-Tauri loopback HTTP MCP server host (`127.0.0.1:0`, `/mcp`) owned by `flint-daemon`.
pub struct DaemonMcpOrchestrationServer {
    secret: [u8; 32],
    adapter: DaemonMcpRuntimeAdapter,
    started: AtomicBool,
    endpoint: StdMutex<Option<String>>,
    bound_addr: StdMutex<Option<SocketAddr>>,
    shutdown_token: StdMutex<Option<CancellationToken>>,
    server_task: TokioMutex<Option<JoinHandle<()>>>,
    servers: StdMutex<HashMap<String, WorkspaceMcpEntry>>,
    cached_tool_count: StdMutex<Option<usize>>,
}

impl DaemonMcpOrchestrationServer {
    pub fn new(
        roots: FlintStorageRoots,
        flint_native: Arc<FlintNativeStore>,
        workspaces: Arc<WorkspaceStore>,
        sessions: Arc<SessionStore>,
        config: Arc<ConfigStore>,
    ) -> Self {
        Self::from_adapter(DaemonMcpRuntimeAdapter::new(
            roots,
            flint_native,
            workspaces,
            sessions,
            config,
            None,
        ))
    }

    pub fn from_adapter(adapter: DaemonMcpRuntimeAdapter) -> Self {
        let mut secret = [0u8; 32];
        secret[..16].copy_from_slice(Uuid::new_v4().as_bytes());
        secret[16..].copy_from_slice(Uuid::new_v4().as_bytes());
        Self {
            secret,
            adapter,
            started: AtomicBool::new(false),
            endpoint: StdMutex::new(None),
            bound_addr: StdMutex::new(None),
            shutdown_token: StdMutex::new(None),
            server_task: TokioMutex::new(None),
            servers: StdMutex::new(HashMap::new()),
            cached_tool_count: StdMutex::new(None),
        }
    }

    pub fn adapter(&self) -> &DaemonMcpRuntimeAdapter {
        &self.adapter
    }

    pub fn attach_event_bus(&self, events: DaemonEventBus) {
        self.adapter.attach_event_bus(events);
    }

    pub fn attach_router(&self, router: &Arc<DaemonRouter>) {
        self.adapter.attach_router(router);
    }

    pub fn is_running(&self) -> bool {
        self.started.load(Ordering::SeqCst) && self.endpoint().is_some()
    }

    pub fn endpoint(&self) -> Option<String> {
        self.endpoint.lock().ok().and_then(|guard| guard.clone())
    }

    pub fn bound_addr(&self) -> Option<SocketAddr> {
        self.bound_addr.lock().ok().and_then(|guard| *guard)
    }

    fn compute_tool_count(&self) -> usize {
        if let Some(count) = self.cached_tool_count.lock().ok().and_then(|g| *g) {
            return count;
        }
        let default_root = self.adapter.roots.user_root.clone();
        let entry = self.build_workspace_entry_sync(
            default_root.to_string_lossy().into_owned(),
            default_root,
            None,
            false,
            Vec::new(),
        );
        let count = entry.provider.list_tools().len();
        if let Ok(mut guard) = self.cached_tool_count.lock() {
            *guard = Some(count);
        }
        count
    }

    pub fn status(&self) -> DaemonMcpServerStatus {
        let endpoint = self.endpoint();
        let addr = self.bound_addr();
        DaemonMcpServerStatus {
            running: endpoint.is_some(),
            endpoint: endpoint.clone(),
            url: endpoint,
            port: addr.map(|a| a.port()),
            bound_address: addr.map(|a| a.to_string()),
            tool_count: self.compute_tool_count(),
            memory_tools_enabled: true,
            super_agent_tools_enabled: true,
            background_job_tools_enabled: true,
            fingerprint_browser_tools_enabled: true,
        }
    }

    fn build_workspace_entry_sync(
        &self,
        workspace_key: String,
        workspace_root_path: PathBuf,
        project_workspace_id: Option<String>,
        is_assistant_workspace: bool,
        assistant_owner_ids: Vec<String>,
    ) -> WorkspaceMcpEntry {
        let bound_workspace_root = canonical_workspace_root(Path::new(&workspace_key))
            .unwrap_or_else(|| workspace_root_path.clone());
        let backend = DaemonOrchestrationBackend::new(
            self.adapter.clone(),
            bound_workspace_root.clone(),
            project_workspace_id,
            is_assistant_workspace,
            assistant_owner_ids,
        );

        let mut memory_roots = MemoryRoots::new(self.adapter.roots.memory_home_dir())
            .with_credential_dir(self.adapter.roots.memory_credentials_dir());
        if is_assistant_workspace {
            memory_roots = memory_roots.with_assistant(workspace_root_path.clone());
        } else {
            let private_root = workspace_root_path
                .join(flint_host_paths::hidden_data_directory())
                .join("memory");
            memory_roots = memory_roots.with_project(private_root, workspace_root_path.clone());
        }
        let memory = Arc::new(
            Memory2McpBackend::from_roots(memory_roots).with_secrets(Arc::new(
                VaultSecretStore::new(self.adapter.roots.memory_credentials_dir()),
            )),
        );

        let flint_native_for_coord = Arc::clone(&self.adapter.flint_native);
        let workspaces_for_resolver = Arc::clone(&self.adapter.workspaces);
        let workspaces_for_dispatch = Arc::clone(&self.adapter.workspaces);
        let adapter_for_sessions = self.adapter.clone();
        let adapter_for_stop = self.adapter.clone();
        let adapter_for_events = self.adapter.clone();

        let super_agent = Arc::new(
            SuperAgentMcpBackend::from_host(Arc::new(move || {
                Ok(flint_native_for_coord.coordinator())
            }))
            .with_assistant_workspace_resolver(Arc::new(move |assistant_id| {
                let workspaces = Arc::clone(&workspaces_for_resolver);
                let id = assistant_id.to_string();
                block_on_daemon(async move {
                    resolve_assistant_workspace_info(&workspaces, &id)
                        .await
                        .map(|ws| PathBuf::from(ws.root_path))
                })
                .ok()
                .flatten()
            }))
            .with_assistant_session_lister(Arc::new(
                move |request: ListAssistantSessionsRequest| {
                    let adapter = adapter_for_sessions.clone();
                    block_on_daemon(async move {
                        let assistant_id = request.assistant_id.trim().to_string();
                        if assistant_id.is_empty() {
                            return Err("assistantId must not be empty".to_string());
                        }
                        let Some(assistant_ws) =
                            resolve_assistant_workspace_info(&adapter.workspaces, &assistant_id)
                                .await
                        else {
                            return Ok(ListAssistantSessionsResponse {
                                assistant_id,
                                workspace_id: String::new(),
                                sessions: Vec::new(),
                            });
                        };
                        let scope = SessionScope {
                            workspace_id: Some(assistant_ws.id.clone()),
                            workspace_path: Some(assistant_ws.root_path.clone()),
                            ..Default::default()
                        };
                        let mut metas = adapter.sessions.list_sessions_for_scope(scope).await?;
                        let query_lower = request
                            .query
                            .as_deref()
                            .map(str::trim)
                            .filter(|q| !q.is_empty())
                            .map(str::to_lowercase);
                        let limit = request.limit.unwrap_or(50).clamp(1, 200);
                        metas.sort_by(|a, b| b.last_active_at.cmp(&a.last_active_at));
                        let sessions: Vec<AssistantSessionSummary> = metas
                            .into_iter()
                            .filter(|m| {
                                m.session_kind == SessionKind::Standard
                                    && (request.include_archived
                                        || m.status != SessionStatus::Archived)
                            })
                            .filter(|m| {
                                if let Some(ref q) = query_lower {
                                    m.session_name.to_lowercase().contains(q)
                                        || m.session_id.to_lowercase().contains(q)
                                } else {
                                    true
                                }
                            })
                            .take(limit)
                            .map(|m| AssistantSessionSummary {
                                session_id: m.session_id,
                                title: m.session_name,
                                assistant_id: assistant_id.clone(),
                                workspace_id: assistant_ws.id.clone(),
                                agent_type: m.agent_type,
                                model_name: m.model_name,
                                status: match m.status {
                                    SessionStatus::Active => "active".to_string(),
                                    SessionStatus::Archived => "archived".to_string(),
                                    SessionStatus::Completed => "completed".to_string(),
                                },
                                turn_count: m.turn_count,
                                message_count: m.message_count,
                                last_active_at: m.last_active_at,
                                last_turn_status: m
                                    .last_turn
                                    .map(|lt| format!("{:?}", lt.status).to_lowercase()),
                            })
                            .collect();
                        Ok(ListAssistantSessionsResponse {
                            assistant_id,
                            workspace_id: assistant_ws.id,
                            sessions,
                        })
                    })
                    .map_err(|err| err.message)?
                },
            ))
            .with_dispatch_request_normalizer(Arc::new(move |mut request| {
                let workspaces = Arc::clone(&workspaces_for_dispatch);
                block_on_daemon(async move {
                    let caller_tier = request
                        .caller_tier
                        .unwrap_or(flint_super_agent::AgentTier::Assistant);
                    request.lead_assistant_id = crate::flint_native::resolve_lead_assistant_for_dispatch(
                        &workspaces,
                        &request.lead_assistant_id,
                        caller_tier,
                    )
                    .await?;
                    request.workspace_path = crate::flint_native::resolve_project_workspace_path(
                        &workspaces,
                        request.workspace_path.take(),
                        request.project_workspace_id.as_deref(),
                    )
                    .await;
                    Ok(request)
                })
                .map_err(|err| err.message)?
            }))
            .with_worker_stop_hook(Arc::new(move |worker_ids| {
                let adapter = adapter_for_stop.clone();
                if let Some(handle) = adapter.runtime_handle() {
                    handle.spawn(async move {
                        for id in worker_ids {
                            if let Err(err) = adapter
                                .try_dispatch_command(
                                    "flint_worker_stop",
                                    json!({ "request": { "workerId": id } }),
                                )
                                .await
                            {
                                log::warn!(
                                    "Super-Agent MCP failed to stop cancelled worker runtime {id}: {err}"
                                );
                            }
                        }
                    });
                }
            }))
            .with_state_changed_hook(Arc::new(move |event, payload| {
                adapter_for_events.emit_event(event, payload);
            })),
        );

        let background_jobs = Arc::new(DaemonBackgroundJobBackend {
            adapter: self.adapter.clone(),
            workspace_root: bound_workspace_root,
        });
        let fingerprint_browser = Arc::new(DaemonFingerprintBrowserBackend {
            adapter: self.adapter.clone(),
        });

        let provider: Arc<dyn ToolProvider> = Arc::new(
            FlintOrchestrationTools::new(backend)
                .with_memory(memory)
                .with_super_agent(super_agent)
                .with_background_jobs(background_jobs)
                .with_fingerprint_browser(fingerprint_browser)
                .with_default_workspace_root(workspace_key.clone()),
        );
        let server = Arc::new(
            McpServer::new(Arc::clone(&provider), generate_session_token())
                .with_workspace_root(workspace_key),
        );

        WorkspaceMcpEntry { provider, server }
    }

    async fn workspace_entry(&self, workspace: String) -> WorkspaceMcpEntry {
        if let Some(existing) = self
            .servers
            .lock()
            .ok()
            .and_then(|servers| servers.get(&workspace).cloned())
        {
            return existing;
        }

        let workspace_info = self
            .adapter
            .workspaces
            .find_workspace_by_path(&workspace)
            .await;
        let project_workspace_id = match workspace_info.as_ref() {
            Some(info) => self
                .adapter
                .workspaces
                .resolve_project_storage_info(&info.id)
                .await
                .map(|proj| proj.id)
                .or_else(|| Some(info.id.clone())),
            None => None,
        };
        let is_assistant_workspace = is_assistant_workspace_path(
            &self.adapter.workspaces,
            Path::new(&workspace),
            workspace_info.as_ref(),
        );
        let mut assistant_owner_ids = Vec::new();
        if is_assistant_workspace {
            if let Some(id) = workspace_info
                .as_ref()
                .and_then(|info| info.assistant_id.as_deref())
                .map(str::trim)
                .filter(|id| !id.is_empty())
            {
                assistant_owner_ids.push(id.to_owned());
            }
            if let Some(ws_id) = workspace_info
                .as_ref()
                .map(|info| info.id.trim())
                .filter(|id| !id.is_empty() && !assistant_owner_ids.iter().any(|seen| seen == id))
            {
                assistant_owner_ids.push(ws_id.to_owned());
            }
        }
        let workspace_root_path = workspace_info
            .as_ref()
            .map(|info| PathBuf::from(&info.root_path))
            .unwrap_or_else(|| PathBuf::from(&workspace));

        let entry = self.build_workspace_entry_sync(
            workspace.clone(),
            workspace_root_path,
            project_workspace_id,
            is_assistant_workspace,
            assistant_owner_ids,
        );
        if let Ok(mut guard) = self.cached_tool_count.lock() {
            *guard = Some(entry.provider.list_tools().len());
        }
        if let Ok(mut servers) = self.servers.lock() {
            servers.insert(workspace, entry.clone());
        }
        entry
    }

    async fn resolve_default_workspace_key(&self, workspace_root: Option<&Path>) -> String {
        if let Some(path) = workspace_root {
            if let Some(canonical) = canonical_workspace_root(path) {
                return canonical.to_string_lossy().into_owned();
            }
            return path.to_string_lossy().into_owned();
        }
        if let Some(active) = self.adapter.workspaces.get_active().await {
            if let Some(canonical) = canonical_workspace_root(Path::new(&active.root_path)) {
                return canonical.to_string_lossy().into_owned();
            }
            return active.root_path;
        }
        if let Some(first) = self.adapter.workspaces.get_opened().await.into_iter().next() {
            if let Some(canonical) = canonical_workspace_root(Path::new(&first.root_path)) {
                return canonical.to_string_lossy().into_owned();
            }
            return first.root_path;
        }
        self.adapter.roots.user_root.to_string_lossy().into_owned()
    }

    /// Binds `127.0.0.1:0`, registers the loopback endpoint + HMAC secret with
    /// `openbitfun_core::flint_mcp_orchestration::register_loopback_base`, and
    /// spawns the Axum HTTP server task. Idempotent if already running.
    pub async fn start(self: &Arc<Self>) -> Result<String, String> {
        // Publish the listener/token and reopen job admission as one lifecycle
        // operation with respect to shutdown, including while bind is pending.
        let mut server_task = self.server_task.lock().await;
        if self
            .started
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            if let Some(url) = self.endpoint() {
                return Ok(url);
            }
            return Err("Flint Orchestration MCP loopback server is already starting".to_string());
        }

        let addr: SocketAddr = ([127, 0, 0, 1], 0).into();
        let listener = match tokio::net::TcpListener::bind(addr).await {
            Ok(listener) => listener,
            Err(error) => {
                self.started.store(false, Ordering::SeqCst);
                return Err(format!("Flint Orchestration MCP loopback bind failed: {error}"));
            }
        };
        let bound = match listener.local_addr() {
            Ok(bound) => bound,
            Err(error) => {
                self.started.store(false, Ordering::SeqCst);
                return Err(format!(
                    "Flint Orchestration MCP local_addr failed: {error}"
                ));
            }
        };

        self.adapter.live_bg_jobs.lock().await.closing = false;
        let url = format!("http://127.0.0.1:{}/mcp", bound.port());
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            self.adapter.set_runtime_handle(handle);
        }
        if let Ok(mut guard) = self.endpoint.lock() {
            *guard = Some(url.clone());
        }
        if let Ok(mut guard) = self.bound_addr.lock() {
            *guard = Some(bound);
        }
        let token = CancellationToken::new();
        if let Ok(mut guard) = self.shutdown_token.lock() {
            *guard = Some(token.clone());
        }

        // Publish to `openbitfun_core::flint_mcp_orchestration` so `openbitfun-acp`
        // and `acp_bridge`'s `workspace_http_mcp_resolver` receive live credentials.
        register_loopback_base(url.clone(), self.secret);
        let _ = self.compute_tool_count();
        log::info!("Flint Daemon Orchestration MCP loopback server listening on {url}");

        let router = Router::new()
            .route(
                "/mcp",
                post(handle_mcp_http_post)
                    .get(handle_mcp_http_get)
                    .delete(handle_mcp_http_delete),
            )
            .with_state(Arc::clone(self));

        let shutdown_signal = token.clone();
        let handle = tokio::spawn(async move {
            let serve = axum::serve(listener, router).with_graceful_shutdown(async move {
                shutdown_signal.cancelled().await;
            });
            if let Err(error) = serve.await {
                log::warn!("Flint Daemon Orchestration MCP loopback server stopped: {error}");
            }
        });
        *server_task = Some(handle);
        Ok(url)
    }

    /// Fire-and-forget startup helper suitable for `DaemonRouter::on_startup`.
    pub fn start_background(self: &Arc<Self>) {
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            log::warn!(
                "Flint Daemon Orchestration MCP loopback server skipped start_background: no active Tokio runtime"
            );
            return;
        };
        let server = Arc::clone(self);
        handle.spawn(async move {
            if let Err(error) = server.start().await {
                log::warn!("Flint Daemon Orchestration MCP loopback server failed to start: {error}");
            }
        });
    }

    /// Stops admission and waits for live monitors to clean up their trees,
    /// drain inherited pipes and publish terminal metadata.
    pub async fn shutdown(&self) {
        let mut server_task = self.server_task.lock().await;
        if let Some(token) = self.shutdown_token.lock().ok().and_then(|mut g| g.take()) {
            token.cancel();
        }
        let live_jobs = {
            let mut jobs = self.adapter.live_bg_jobs.lock().await;
            jobs.closing = true;
            jobs.by_id.values().cloned().collect::<Vec<_>>()
        };
        for result in
            futures_util::future::join_all(live_jobs.into_iter().map(cancel_live_bg_job)).await
        {
            if let Err(error) = result {
                log::warn!("Background job shutdown failed: {error}");
            }
        }
        if let Some(handle) = server_task.take() {
            let _ = handle.await;
        }
        if let Ok(mut guard) = self.endpoint.lock() {
            *guard = None;
        }
        if let Ok(mut guard) = self.bound_addr.lock() {
            *guard = None;
        }
        if let Ok(mut servers) = self.servers.lock() {
            servers.clear();
        }
        self.started.store(false, Ordering::SeqCst);
    }

    /// Lists every orchestration tool definition for `workspace_root` (or the active workspace).
    pub async fn list_tools(&self, workspace_root: Option<&Path>) -> Vec<McpToolDefinition> {
        let key = self.resolve_default_workspace_key(workspace_root).await;
        let entry = self.workspace_entry(key).await;
        entry.provider.list_tools()
    }

    /// Invokes an orchestration tool in-process (for `DaemonKernelManager` / built-in kernel).
    pub async fn call_tool(
        &self,
        tool_name: &str,
        args: Value,
        workspace_root: Option<&Path>,
    ) -> Result<Value, String> {
        let key = self.resolve_default_workspace_key(workspace_root).await;
        let entry = self.workspace_entry(key).await;
        let provider = Arc::clone(&entry.provider);
        let name = tool_name.to_string();
        let mut arguments = if args.is_null() { json!({}) } else { args };
        normalize_tool_arguments(tool_name, &mut arguments);
        tokio::task::spawn_blocking(move || provider.call_tool(&name, &arguments))
            .await
            .map_err(|err| format!("In-process MCP tool task failed: {err}"))?
            .map(|res| res.value)
            .map_err(|err| err.to_string())
    }

    /// Builds an in-process [`flint_harness::McpToolInvoker`] bound to
    /// `workspace_root` so `DaemonKernelManager` can mount all orchestration
    /// tools as deferred native `KernelTool`s via `McpExtension`.
    pub fn build_in_process_orchestration_tools(
        self: &Arc<Self>,
        workspace_root: Option<PathBuf>,
    ) -> Arc<dyn McpToolInvoker> {
        Arc::new(InProcessOrchestrationMcpInvoker {
            server: Arc::clone(self),
            workspace_root,
        })
    }

    /// Builds a validated ACP harness MCP injection config using the live
    /// loopback endpoint and a workspace-scoped Bearer token.
    pub fn build_injection_for_request(
        &self,
        request: BuildMcpInjectionRequest,
    ) -> Result<AcpInjection, String> {
        if self.endpoint().is_none() {
            return Err("Flint Orchestration MCP server is not running".to_string());
        }
        let harness = parse_acp_harness(&request.harness)?;
        let endpoint = loopback_server_for_workspace(&request.workspace_root)
            .ok_or_else(|| "workspace is not a local workspace".to_string())?;
        let mut injection = InjectionRequest::new(harness, request.workspace_root);
        injection.token = Some(endpoint.token);
        if request.prefer_http {
            injection.transport = Some(FlintMcpTransport::Http);
            injection.http_url = Some(endpoint.url);
        }
        build_injection(injection).map_err(|error| error.to_string())
    }
}

/// In-process [`flint_harness::McpToolInvoker`] exposing every `flint-orchestration`
/// tool (`worker_*`, `item_*`, `new_chat`, `board_post`, `memory_*`, `super_agent_*`,
/// `job_*`, `fingerprint_browser_*`) directly to `flint-kernel` sessions.
pub struct InProcessOrchestrationMcpInvoker {
    server: Arc<DaemonMcpOrchestrationServer>,
    workspace_root: Option<PathBuf>,
}

#[async_trait]
impl McpToolInvoker for InProcessOrchestrationMcpInvoker {
    async fn list_tools(&self) -> Vec<McpToolDescriptor> {
        self.server
            .list_tools(self.workspace_root.as_deref())
            .await
            .into_iter()
            .map(|def| McpToolDescriptor {
                server_name: SERVER_NAME.to_string(),
                tool_name: def.name,
                description: def.description,
                input_schema: def.input_schema,
            })
            .collect()
    }

    async fn call_tool(
        &self,
        _server_name: &str,
        tool_name: &str,
        arguments: Value,
    ) -> Result<Value, String> {
        self.server
            .call_tool(tool_name, arguments, self.workspace_root.as_deref())
            .await
    }
}

// ============================================================================
// Axum Loopback HTTP Handlers
// ============================================================================

fn extract_authorized_workspace(headers: &HeaderMap) -> Option<String> {
    headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .and_then(authenticate_loopback_token)
}

/// Keep the advertised schemas canonical. Other tools and unparseable
/// payloads go through the original JSON-RPC framing unchanged.
fn normalize_memory_call_payload(body: String) -> String {
    let Ok(mut request) = serde_json::from_str::<Value>(body.trim()) else {
        return body;
    };
    if request["method"] != "tools/call" {
        return body;
    }
    let name = match request["params"]["name"].as_str() {
        Some(TOOL_MEMORY_SEARCH) => TOOL_MEMORY_SEARCH,
        Some(TOOL_MEMORY_REMEMBER) => TOOL_MEMORY_REMEMBER,
        _ => return body,
    };
    let Some(arguments) = request.pointer_mut("/params/arguments") else {
        return body;
    };
    normalize_tool_arguments(name, arguments);
    request.to_string()
}

async fn handle_mcp_http_post(
    AxumState(server_host): AxumState<Arc<DaemonMcpOrchestrationServer>>,
    headers: HeaderMap,
    body: String,
) -> (StatusCode, [(header::HeaderName, &'static str); 1], String) {
    let json_ct = [(header::CONTENT_TYPE, "application/json")];
    let Some(workspace) = extract_authorized_workspace(&headers) else {
        return (
            StatusCode::UNAUTHORIZED,
            json_ct,
            "{\"error\":\"unauthorized\"}".to_string(),
        );
    };
    let entry = server_host.workspace_entry(workspace).await;
    let mcp_server = Arc::clone(&entry.server);
    let response = tokio::task::spawn_blocking(move || {
        let body = normalize_memory_call_payload(body);
        StreamableHttpFraming::handle_request(&mcp_server, &body)
    })
    .await
    .ok()
    .flatten();
    match response {
        Some(payload) => (StatusCode::OK, json_ct, payload),
        None => (StatusCode::ACCEPTED, json_ct, String::new()),
    }
}

async fn handle_mcp_http_get(
    headers: HeaderMap,
) -> (StatusCode, [(header::HeaderName, &'static str); 1], String) {
    let json_ct = [(header::CONTENT_TYPE, "application/json")];
    if extract_authorized_workspace(&headers).is_none() {
        return (
            StatusCode::UNAUTHORIZED,
            json_ct,
            "{\"error\":\"unauthorized\"}".to_string(),
        );
    }
    (
        StatusCode::METHOD_NOT_ALLOWED,
        json_ct,
        "{\"error\":\"SSE stream is not offered; use POST /mcp\"}".to_string(),
    )
}

async fn handle_mcp_http_delete(
    headers: HeaderMap,
) -> (StatusCode, [(header::HeaderName, &'static str); 1], String) {
    let json_ct = [(header::CONTENT_TYPE, "application/json")];
    if extract_authorized_workspace(&headers).is_none() {
        return (
            StatusCode::UNAUTHORIZED,
            json_ct,
            "{\"error\":\"unauthorized\"}".to_string(),
        );
    }
    (StatusCode::NO_CONTENT, json_ct, String::new())
}

// ============================================================================
// Daemon JSON-RPC Command Registration
// ============================================================================

/// Registers real `flint_mcp_server_status` and `flint_mcp_build_injection`
/// commands backed by [`DaemonMcpOrchestrationServer`].
pub fn register_mcp_orchestration_commands(
    router: &mut DaemonRouter,
    server: Arc<DaemonMcpOrchestrationServer>,
) {
    {
        let server = Arc::clone(&server);
        router.register("flint_mcp_server_status", move |_params, _events| {
            let server = Arc::clone(&server);
            async move {
                serde_json::to_value(server.status())
                    .map_err(|err| format!("Failed to serialize MCP server status: {err}"))
            }
        });
    }

    {
        let server = Arc::clone(&server);
        router.register("flint_mcp_build_injection", move |params, _events| {
            let server = Arc::clone(&server);
            async move {
                let req = unwrap_request(&params);
                let parsed: BuildMcpInjectionRequest = serde_json::from_value(req.clone())
                    .map_err(|err| format!("Invalid flint_mcp_build_injection params: {err}"))?;
                let injection = server.build_injection_for_request(parsed)?;
                serde_json::to_value(injection)
                    .map_err(|err| format!("Failed to serialize MCP injection: {err}"))
            }
        });
    }

    // Live-aware detached background job RPCs (override static disk-only fallbacks
    // in `flint_native.rs` so the UI receives live tailLines, real process-tree
    // cancellation, and live `flint://bg-job-updated` pushes).
    {
        let adapter = server.adapter.clone();
        router.register("flint_bg_job_list", move |params, _events| {
            let adapter = adapter.clone();
            async move {
                let req = unwrap_request(&params);
                let session_filter = req
                    .get("sessionId")
                    .or_else(|| req.get("session_id"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string);
                let workspace_filter = req
                    .get("workspacePath")
                    .or_else(|| req.get("workspace_path"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string);
                let include_dismissed = req
                    .get("includeDismissed")
                    .or_else(|| req.get("include_dismissed"))
                    .and_then(Value::as_bool)
                    .unwrap_or(false);

                let jobs_dir = adapter.flint_native.bg_jobs_dir().to_path_buf();
                let mut by_id = tokio::task::spawn_blocking(move || {
                    let mut map: HashMap<String, DaemonBackgroundJobView> = HashMap::new();
                    if let Ok(entries) = std::fs::read_dir(&jobs_dir) {
                        for entry in entries.flatten() {
                            let path = entry.path();
                            if path.extension().and_then(|e| e.to_str()) != Some("json") {
                                continue;
                            }
                            if let Ok(raw) = std::fs::read_to_string(&path) {
                                if let Ok(job) =
                                    serde_json::from_str::<DaemonBackgroundJobView>(&raw)
                                {
                                    map.insert(job.id.clone(), job);
                                }
                            }
                        }
                    }
                    map
                })
                .await
                .map_err(|err| format!("bg job list task failed: {err}"))?;

                let live_entries: Vec<Arc<TokioMutex<LiveBackgroundJob>>> =
                    adapter.live_bg_jobs.lock().await.by_id.values().cloned().collect();
                for live in live_entries {
                    let guard = live.lock().await;
                    by_id.insert(guard.view.id.clone(), guard.view.clone());
                }

                let mut jobs: Vec<DaemonBackgroundJobView> = by_id
                    .into_values()
                    .filter(|job| include_dismissed || !job.dismissed)
                    .filter(|job| match session_filter.as_deref() {
                        Some(sid) => job.session_id == sid,
                        None => true,
                    })
                    .filter(|job| match workspace_filter.as_deref() {
                        Some(ws) => job.workspace_path.eq_ignore_ascii_case(ws),
                        None => true,
                    })
                    .collect();
                jobs.sort_by(|a, b| {
                    b.status
                        .is_active()
                        .cmp(&a.status.is_active())
                        .then_with(|| b.started_at.cmp(&a.started_at))
                        .then_with(|| a.id.cmp(&b.id))
                });
                serde_json::to_value(&jobs)
                    .map_err(|err| format!("Failed to serialize bg job list: {err}"))
            }
        });
    }

    {
        let adapter = server.adapter.clone();
        router.register("flint_bg_job_read", move |params, _events| {
            let adapter = adapter.clone();
            async move {
                let req = unwrap_request(&params);
                let job_id = req
                    .get("jobId")
                    .or_else(|| req.get("job_id"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| "Missing 'jobId' parameter".to_string())?
                    .to_string();
                let tail_limit = req
                    .get("tailLines")
                    .or_else(|| req.get("tail_lines"))
                    .and_then(Value::as_u64)
                    .map(|n| n as usize)
                    .unwrap_or(DEFAULT_BG_JOB_TAIL_LINES)
                    .clamp(1, MAX_BG_JOB_TAIL_LINES);

                if let Some(live) = adapter.live_bg_jobs.lock().await.by_id.get(&job_id).cloned() {
                    let guard = live.lock().await;
                    let detail = DaemonBackgroundJobDetail {
                        job: guard.view.clone(),
                        tail_lines: guard.tail_slice(tail_limit),
                    };
                    return serde_json::to_value(&detail)
                        .map_err(|err| format!("Failed to serialize live bg job detail: {err}"));
                }

                let jobs_dir = adapter.flint_native.bg_jobs_dir().to_path_buf();
                let meta_path = jobs_dir.join(format!("{}.json", sanitize_id_component(&job_id)));
                tokio::task::spawn_blocking(move || -> Result<Value, String> {
                    if !meta_path.is_file() {
                        return Ok(Value::Null);
                    }
                    let raw = std::fs::read_to_string(&meta_path)
                        .map_err(|err| format!("Failed to read job '{job_id}': {err}"))?;
                    let job: DaemonBackgroundJobView = serde_json::from_str(&raw)
                        .map_err(|err| format!("Invalid job JSON for '{job_id}': {err}"))?;
                    let tail_lines =
                        read_tail_lines_from_file(Path::new(&job.log_path), tail_limit);
                    let detail = DaemonBackgroundJobDetail { job, tail_lines };
                    serde_json::to_value(&detail)
                        .map_err(|err| format!("Failed to serialize bg job detail: {err}"))
                })
                .await
                .map_err(|err| format!("bg job read task failed: {err}"))?
            }
        });
    }

    {
        let adapter = server.adapter.clone();
        router.register("flint_bg_job_cancel", move |params, events| {
            let adapter = adapter.clone();
            async move {
                let req = unwrap_request(&params);
                let Some(job_id) = req
                    .get("jobId")
                    .or_else(|| req.get("job_id"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
                else {
                    return Ok(Value::Null);
                };
                let jobs_dir = adapter.flint_native.bg_jobs_dir().to_path_buf();
                let live = adapter.live_bg_jobs.lock().await.by_id.get(&job_id).cloned();
                if let Some(live) = live {
                    let updated = cancel_live_bg_job(live).await?;
                    return serde_json::to_value(updated).map_err(|err| err.to_string());
                }

                let meta_path = jobs_dir.join(format!("{}.json", sanitize_id_component(&job_id)));
                let updated = tokio::task::spawn_blocking(move || -> Option<DaemonBackgroundJobView> {
                    if !meta_path.is_file() {
                        return None;
                    }
                    let raw = std::fs::read_to_string(&meta_path).ok()?;
                    let mut job: DaemonBackgroundJobView = serde_json::from_str(&raw).ok()?;
                    if !job.status.is_active() {
                        return Some(job);
                    }
                    let now = Utc::now().to_rfc3339();
                    job.status = BackgroundJobStatus::Cancelled;
                    job.updated_at = now.clone();
                    if job.finished_at.is_none() {
                        job.finished_at = Some(now);
                    }
                    persist_bg_job_view(&jobs_dir, &job);
                    Some(job)
                })
                .await
                .map_err(|err| format!("bg job cancel task failed: {err}"))?;
                match updated {
                    Some(job) => {
                        let val = serde_json::to_value(&job).unwrap_or(Value::Null);
                        events.emit(BG_JOB_UPDATED_EVENT, val.clone());
                        Ok(val)
                    }
                    None => Ok(Value::Null),
                }
            }
        });
    }

    {
        let adapter = server.adapter.clone();
        router.register("flint_bg_job_dismiss", move |params, events| {
            let adapter = adapter.clone();
            async move {
                let req = unwrap_request(&params);
                let Some(job_id) = req
                    .get("jobId")
                    .or_else(|| req.get("job_id"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
                else {
                    return Ok(Value::Null);
                };
                let jobs_dir = adapter.flint_native.bg_jobs_dir().to_path_buf();
                if let Some(live) = adapter.live_bg_jobs.lock().await.by_id.get(&job_id).cloned() {
                    let updated = {
                        let mut guard = live.lock().await;
                        guard.view.dismissed = true;
                        guard.view.updated_at = Utc::now().to_rfc3339();
                        guard.view.clone()
                    };
                    persist_bg_job_view(&jobs_dir, &updated);
                    let val = serde_json::to_value(&updated).unwrap_or(Value::Null);
                    events.emit(BG_JOB_UPDATED_EVENT, val.clone());
                    return Ok(val);
                }

                let meta_path = jobs_dir.join(format!("{}.json", sanitize_id_component(&job_id)));
                let updated = tokio::task::spawn_blocking(move || -> Option<DaemonBackgroundJobView> {
                    if !meta_path.is_file() {
                        return None;
                    }
                    let raw = std::fs::read_to_string(&meta_path).ok()?;
                    let mut job: DaemonBackgroundJobView = serde_json::from_str(&raw).ok()?;
                    job.dismissed = true;
                    job.updated_at = Utc::now().to_rfc3339();
                    persist_bg_job_view(&jobs_dir, &job);
                    Some(job)
                })
                .await
                .map_err(|err| format!("bg job dismiss task failed: {err}"))?;
                match updated {
                    Some(job) => {
                        let val = serde_json::to_value(&job).unwrap_or(Value::Null);
                        events.emit(BG_JOB_UPDATED_EVENT, val.clone());
                        Ok(val)
                    }
                    None => Ok(Value::Null),
                }
            }
        });
    }
}

// ============================================================================
// Unit Tests
// ============================================================================

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::sync::LazyLock;

    /// Serializes tests that publish into the process-global
    /// `openbitfun_core::flint_mcp_orchestration::register_loopback_base` slot.
    pub(crate) static LOOPBACK_TEST_LOCK: LazyLock<TokioMutex<()>> =
        LazyLock::new(|| TokioMutex::new(()));

    struct TestHarness {
        root_dir: PathBuf,
        workspace_dir: PathBuf,
        server: Arc<DaemonMcpOrchestrationServer>,
        events: DaemonEventBus,
    }

    impl TestHarness {
        async fn new(prefix: &str) -> Self {
            let root_dir = std::env::temp_dir().join(format!("{prefix}-{}", Uuid::new_v4()));
            let workspace_dir = root_dir.join("workspace");
            std::fs::create_dir_all(&workspace_dir).expect("create workspace dir");

            let roots = FlintStorageRoots::from_test_root(root_dir.clone());
            let config = Arc::new(ConfigStore::new(roots.user_root.join("config.json")));
            let workspaces = Arc::new(WorkspaceStore::with_roots(roots.clone()));
            let _ = workspaces
                .open_path(&workspace_dir.to_string_lossy())
                .await
                .expect("register test workspace");
            let sessions = Arc::new(SessionStore::with_roots(
                roots.clone(),
                Some(Arc::clone(&workspaces)),
            ));
            let flint_native = Arc::new(FlintNativeStore::with_roots(roots.clone()));
            let events = DaemonEventBus::new(64);
            let server = Arc::new(DaemonMcpOrchestrationServer::new(
                roots,
                flint_native,
                workspaces,
                sessions,
                config,
            ));
            server.attach_event_bus(events.clone());

            Self {
                root_dir,
                workspace_dir,
                server,
                events,
            }
        }
    }

    impl Drop for TestHarness {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.root_dir);
        }
    }

    fn bg_job_backend(harness: &TestHarness) -> DaemonBackgroundJobBackend {
        DaemonBackgroundJobBackend {
            adapter: harness.server.adapter().clone(),
            workspace_root: harness.workspace_dir.clone(),
        }
    }

    fn bg_job_request(command: &str) -> Value {
        json!({
            "sessionId": "bg-job-test",
            "title": "Background job fixture",
            "command": command,
            "wakeOnComplete": false
        })
    }

    // Wait for publication/removal, not just the shell's exit. The subsequent
    // status query exercises the same on-disk path as a reconnected client.
    async fn finished_bg_job(
        backend: &DaemonBackgroundJobBackend,
        id: &str,
    ) -> DaemonBackgroundJobDetail {
        let live = backend
            .adapter
            .live_bg_jobs
            .lock()
            .await
            .by_id
            .get(id)
            .cloned();
        if let Some(live) = live {
            let mut done = live.lock().await.finished.clone();
            tokio::time::timeout(Duration::from_secs(15), done.wait_for(|done| *done))
                .await
                .expect("background job did not finish")
                .expect("background job monitor disappeared");
        }
        serde_json::from_value(backend.job_status(json!({"jobId": id})).unwrap()).unwrap()
    }

    #[tokio::test]
    async fn bg_job_unterminated_stream_yields_bounded_chunks_before_eof() {
        let (mut writer, reader) = tokio::io::duplex(2 * BG_JOB_PIPE_CHUNK_BYTES + 1);
        writer
            .write_all(&vec![0xff; 2 * BG_JOB_PIPE_CHUNK_BYTES + 1])
            .await
            .unwrap();
        let mut pipe = BgJobPipe::new(reader);
        let mut prefix = BgJobLinePrefix::default();
        for _ in 0..2 {
            let bytes = tokio::time::timeout(Duration::from_secs(2), pipe.next_chunk())
                .await
                .expect("reader waited for LF or EOF");
            assert_eq!(bytes.len(), BG_JOB_PIPE_CHUNK_BYTES);
            prefix.consume(&bytes, false, |_| panic!("not a complete line"));
            assert!(prefix.0.len() <= BG_JOB_PREFIX_BYTES);
        }
        drop(writer);
        let rest = pipe.next_chunk().await;
        assert_eq!(rest, [0xff]);
        assert!(pipe.closed);
        let mut lines = Vec::new();
        prefix.consume(&rest, true, |line| lines.push(line));
        assert_eq!(lines, vec!["\u{fffd}".repeat(MAX_BG_JOB_LINE_CHARS)]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn bg_job_drains_both_full_binary_pipes_and_counts_unterminated_line() {
        let harness = TestHarness::new("bg-job-binary").await;
        let backend = bg_job_backend(&harness);
        let mut stdout = vec![0xff; 64 * BG_JOB_PIPE_CHUNK_BYTES + 3];
        stdout.push(b'\n');
        for _ in 0..=MAX_BG_JOB_TAIL_LINES {
            stdout.extend_from_slice(b"stdout-ok\r\n");
        }
        let stderr = [0xfe, 0].repeat(32 * BG_JOB_PIPE_CHUNK_BYTES + 1);
        std::fs::write(harness.workspace_dir.join("out.bin"), &stdout).unwrap();
        std::fs::write(harness.workspace_dir.join("err.bin"), &stderr).unwrap();

        // Fill stderr (without LF) while stdout is open, then fill stdout
        // while stderr is still open. A sequential pipe reader deadlocks.
        #[cfg(unix)]
        let command = "cat err.bin >&2 && cat out.bin";
        #[cfg(windows)]
        let command = r#"$ErrorActionPreference = 'Stop';
            $f = [IO.File]::OpenRead((Resolve-Path err.bin).Path);
            $f.CopyTo([Console]::OpenStandardError()); $f.Dispose();
            $f = [IO.File]::OpenRead((Resolve-Path out.bin).Path);
            $f.CopyTo([Console]::OpenStandardOutput()); $f.Dispose()"#;
        let started = backend.job_start(bg_job_request(command)).unwrap();
        let detail = finished_bg_job(&backend, started["id"].as_str().unwrap()).await;
        assert_eq!(detail.job.status, BackgroundJobStatus::Completed);
        assert_eq!(detail.job.exit_code, Some(0));
        assert_eq!(detail.job.line_count, MAX_BG_JOB_TAIL_LINES + 3);
        assert_eq!(detail.tail_lines.len(), DEFAULT_BG_JOB_TAIL_LINES);
        assert!(detail.tail_lines.iter().any(|line| line == "stdout-ok"));
        assert!(detail
            .tail_lines
            .iter()
            .all(|s| s.chars().count() <= MAX_BG_JOB_LINE_CHARS));

        // Inter-stream ordering is unspecified; each stream's bytes, including
        // invalid UTF-8, NULs and the unterminated record, must be lossless.
        let raw = std::fs::read(detail.job.log_path).unwrap();
        let (actual_stderr, actual_stdout): (Vec<_>, Vec<_>) =
            raw.into_iter().partition(|&b| matches!(b, 0xfe | 0));
        assert_eq!(actual_stdout.len(), stdout.len());
        assert_eq!(actual_stderr.len(), stderr.len());
        assert!(actual_stdout == stdout);
        assert!(actual_stderr == stderr);
    }

    #[tokio::test]
    async fn bg_job_raw_log_caps_disk_and_preserves_the_final_tail() {
        let h = TestHarness::new("bg-log-limit").await;
        let path = h.workspace_dir.join("bounded.log");
        let mut log = BgJobLog {
            file: tokio::fs::File::create(&path).await.unwrap(),
            remaining: 5,
            truncated: false,
        };
        log.record(b"ABCD").await.unwrap();
        log.record(b"E").await.unwrap();
        assert!(!log.truncated);
        let chunk = vec![b'x'; BG_JOB_PIPE_CHUNK_BYTES];
        for _ in 0..16 {
            log.record(&chunk).await.unwrap();
        }
        assert!(log.truncated);
        log.finish(&["actual last line".into()]).await.unwrap();
        assert_eq!(std::fs::read(&path).unwrap(),
            [b"ABCDE".as_slice(), BG_JOB_LOG_LIMIT_NOTICE, b"actual last line\n"].concat());
        assert_eq!(read_tail_lines_from_file(&path, 1), ["actual last line"]);
    }

    #[tokio::test]
    async fn bg_job_offline_tail_caps_large_lines_and_survives_invalid_utf8() {
        let harness = TestHarness::new("bg-job-historical-tail").await;
        let path = harness.workspace_dir.join("old.log");
        let mut bytes = b"old\r\n\n".to_vec();
        bytes.extend_from_slice("界".repeat(10 * BG_JOB_PIPE_CHUNK_BYTES).as_bytes());
        bytes.extend_from_slice(b"\r\nbad:\xff\0");
        std::fs::write(&path, bytes).unwrap();
        assert_eq!(
            read_tail_lines_from_file(&path, 3),
            vec![
                String::new(),
                "界".repeat(MAX_BG_JOB_LINE_CHARS),
                "bad:\u{fffd}\0".to_string()
            ]
        );

        // One line spans many backward-scan windows and has no LF at all.
        std::fs::write(&path, vec![0xff; 32 * BG_JOB_PIPE_CHUNK_BYTES]).unwrap();
        assert_eq!(
            read_tail_lines_from_file(&path, 1),
            vec!["\u{fffd}".repeat(MAX_BG_JOB_LINE_CHARS)]
        );
    }

    // This leaf keeps the job's output handles open. Its private socket is a
    // liveness witness independent of PID reuse, zombie reaping and log EOF.
    #[test]
    #[ignore = "spawned inside an owned process tree"]
    fn bg_job_leaf_fixture() {
        let Ok(port) = std::env::var("FLINT_TEST_BG_JOB_LEAF_PORT") else {
            return;
        };
        let mut socket =
            std::net::TcpStream::connect(("127.0.0.1", port.parse::<u16>().unwrap())).unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(120)))
            .unwrap();
        let _ = std::io::Read::read(&mut socket, &mut [0u8; 1]);
    }

    enum TreeTestEnd {
        Cancel,
        ParentExit,
        Shutdown,
    }

    async fn check_bg_job_tree(end: TreeTestEnd) {
        use tokio::io::AsyncReadExt;

        let harness = TestHarness::new("bg-job-tree").await;
        let backend = bg_job_backend(&harness);
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let port = listener.local_addr().unwrap().port();
        let exe = std::env::current_exe().unwrap();
        let exe = exe.to_str().unwrap();
        let test = "mcp_orchestration::tests::bg_job_leaf_fixture";
        #[cfg(unix)]
        let command = format!(
            "FLINT_TEST_BG_JOB_LEAF_PORT={port} '{}' --ignored --exact {test} --nocapture & \
             while [ ! -f exit-parent ]; do sleep 0.1; done; exit 23",
            exe.replace('\'', "'\\''")
        );
        #[cfg(windows)]
        let command = format!(
            "$ErrorActionPreference = 'Stop'; $env:FLINT_TEST_BG_JOB_LEAF_PORT = '{port}'; \
             Start-Process -FilePath '{}' -ArgumentList '--ignored --exact {test} --nocapture' -NoNewWindow; \
             while (!(Test-Path -LiteralPath exit-parent)) {{ Start-Sleep -Milliseconds 100 }}; exit 23",
            exe.replace('\'', "''")
        );

        let started = backend.job_start(bg_job_request(&command)).unwrap();
        let id = started["id"].as_str().unwrap();
        let (mut leaf, _) = tokio::time::timeout(Duration::from_secs(30), listener.accept())
            .await
            .expect("descendant never connected")
            .unwrap();
        let (status, code) = match end {
            TreeTestEnd::Cancel => {
                let cancel_backend = bg_job_backend(&harness);
                let target = json!({"jobId": id});
                let reply = tokio::time::timeout(
                    Duration::from_secs(15),
                    tokio::task::spawn_blocking(move || cancel_backend.job_cancel(target)),
                )
                .await
                .expect("cancel hung on inherited pipes")
                .unwrap()
                .unwrap();
                assert_eq!(reply["status"], "cancelled");
                (BackgroundJobStatus::Cancelled, None)
            }
            TreeTestEnd::ParentExit => {
                // Release only the shell. The leaf is still blocked on our socket.
                std::fs::write(harness.workspace_dir.join("exit-parent"), b"go").unwrap();
                (BackgroundJobStatus::Failed, Some(23))
            }
            TreeTestEnd::Shutdown => {
                tokio::time::timeout(Duration::from_secs(15), harness.server.shutdown())
                    .await
                    .expect("shutdown hung on inherited pipes");
                assert!(backend.job_start(bg_job_request(&command)).is_err());
                (BackgroundJobStatus::Cancelled, None)
            }
        };
        let detail = finished_bg_job(&backend, id).await;
        assert_eq!((detail.job.status, detail.job.exit_code), (status, code));
        assert!(detail.job.finished_at.is_some());

        let read = tokio::time::timeout(Duration::from_secs(5), leaf.read(&mut [0u8; 1]))
            .await
            .expect("descendant survived tree cleanup");
        match read {
            Ok(n) => assert_eq!(n, 0, "unexpected data from descendant"),
            Err(e) => assert!(
                matches!(
                    e.kind(),
                    std::io::ErrorKind::ConnectionReset | std::io::ErrorKind::ConnectionAborted
                ),
                "{e}"
            ),
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn bg_job_cancel_terminates_live_descendant() {
        check_bg_job_tree(TreeTestEnd::Cancel).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn bg_job_parent_exit_preserves_code_and_terminates_descendant() {
        check_bg_job_tree(TreeTestEnd::ParentExit).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn bg_job_shutdown_terminates_descendant_and_rejects_late_start() {
        check_bg_job_tree(TreeTestEnd::Shutdown).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn loopback_server_starts_authenticates_serves_mcp_and_shuts_down() {
        let _guard = LOOPBACK_TEST_LOCK.lock().await;
        let harness = TestHarness::new("flint-daemon-mcp-http").await;

        let url = harness.server.start().await.expect("start loopback server");
        assert!(url.starts_with("http://127.0.0.1:"));
        assert!(url.ends_with("/mcp"));
        assert!(harness.server.is_running());

        // `register_loopback_base` must resolve the active URL + workspace token.
        let ws_str = harness.workspace_dir.to_string_lossy().into_owned();
        let active = loopback_server_for_workspace(&ws_str)
            .expect("loopback endpoint should resolve for local workspace");
        assert_eq!(active.url, url);
        assert!(active.token.starts_with("flint1."));

        openbitfun_core::service::remote_connect::ensure_rustls_crypto_provider();
        let client = reqwest::Client::builder()
            .no_proxy()
            .build()
            .expect("build loopback reqwest client");

        // 1. Missing Authorization header -> 401
        let unauth = client
            .post(&url)
            .header("Content-Type", "application/json")
            .body(json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {} }).to_string())
            .send()
            .await
            .expect("send unauthenticated request");
        assert_eq!(unauth.status(), reqwest::StatusCode::UNAUTHORIZED);

        // 2. Tampered Bearer token -> 401
        let bad_token = client
            .post(&url)
            .header("Content-Type", "application/json")
            .header("Authorization", "Bearer flint1.deadbeef.0000")
            .body(json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {} }).to_string())
            .send()
            .await
            .expect("send bad-token request");
        assert_eq!(bad_token.status(), reqwest::StatusCode::UNAUTHORIZED);

        // 3. Authorized `initialize` -> 200 OK
        let init_resp = client
            .post(&url)
            .header("Content-Type", "application/json")
            .header("Authorization", format!("Bearer {}", active.token))
            .body(
                json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "initialize",
                    "params": { "protocolVersion": "2025-11-25" }
                })
                .to_string(),
            )
            .send()
            .await
            .expect("send initialize");
        assert_eq!(init_resp.status(), reqwest::StatusCode::OK);
        let init_json: Value = init_resp.json().await.expect("parse initialize json");
        assert_eq!(init_json["result"]["serverInfo"]["name"], SERVER_NAME);

        // 4. Notification (`notifications/initialized`) -> 202 Accepted
        let notif_resp = client
            .post(&url)
            .header("Content-Type", "application/json")
            .header("Authorization", format!("Bearer {}", active.token))
            .body(json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }).to_string())
            .send()
            .await
            .expect("send initialized notification");
        assert_eq!(notif_resp.status(), reqwest::StatusCode::ACCEPTED);

        // 5. Authorized `tools/list` -> returns orchestration, memory, super-agent, job, and browser tools
        let list_resp = client
            .post(&url)
            .header("Content-Type", "application/json")
            .header("Authorization", format!("Bearer {}", active.token))
            .body(json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {} }).to_string())
            .send()
            .await
            .expect("send tools/list");
        assert_eq!(list_resp.status(), reqwest::StatusCode::OK);
        let list_json: Value = list_resp.json().await.expect("parse tools/list json");
        let tool_names: HashSet<String> = list_json["result"]["tools"]
            .as_array()
            .expect("tools array")
            .iter()
            .filter_map(|t| t.get("name").and_then(Value::as_str).map(ToOwned::to_owned))
            .collect();
        for expected in [
            "worker_start",
            "item_add",
            "item_list",
            "new_chat",
            "board_post",
            "memory_search",
            "memory_remember",
            "super_agent_overview",
            "super_agent_dispatch",
            "job_start",
            "job_status",
            "fingerprint_browser_status",
        ] {
            assert!(
                tool_names.contains(expected),
                "expected MCP tool '{expected}' in tools/list: {tool_names:?}"
            );
        }

        // 6. Authorized `tools/call` for `item_add` -> persists to isolated ItemStore
        let add_resp = client
            .post(&url)
            .header("Content-Type", "application/json")
            .header("Authorization", format!("Bearer {}", active.token))
            .body(
                json!({
                    "jsonrpc": "2.0",
                    "id": 3,
                    "method": "tools/call",
                    "params": {
                        "name": "item_add",
                        "arguments": {
                            "title": "Verify daemon MCP item creation",
                            "doneMeans": "Item appears in item_list"
                        }
                    }
                })
                .to_string(),
            )
            .send()
            .await
            .expect("send item_add");
        assert_eq!(add_resp.status(), reqwest::StatusCode::OK);
        let add_json: Value = add_resp.json().await.expect("parse item_add json");
        assert_eq!(add_json["result"]["isError"], Value::Bool(false));
        let item_text = add_json["result"]["content"][0]["text"]
            .as_str()
            .expect("item_add text block");
        assert!(item_text.contains("Verify daemon MCP item creation"));

        // The wire schema stays canonical. Aliases must reach its validator
        // as text/limit; unrelated keys and invalid values must still fail.
        let remember = list_json["result"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .find(|tool| tool["name"] == "memory_remember")
            .unwrap();
        let schema = &remember["inputSchema"];
        assert_eq!(schema["required"], json!(["text"]));
        assert_eq!(schema["additionalProperties"], false);
        assert!(schema["properties"].get("content").is_none());

        for (name, arguments, rejected_key) in [
            (
                "memory_remember",
                json!({"content": "Loopback requests use workspace tokens."}),
                None,
            ),
            (
                "memory_search",
                json!({"query": "loopback", "topK": 1}),
                None,
            ),
            (
                "memory_search",
                json!({"query": "loopback", "top_k": "bad"}),
                Some("limit"),
            ),
            (
                "memory_remember",
                json!({"body": "Do not save.", "extra": true}),
                Some("extra"),
            ),
        ] {
            let response = client
                .post(&url)
                .bearer_auth(&active.token)
                .json(&json!({
                    "jsonrpc": "2.0", "id": 4, "method": "tools/call",
                    "params": {"name": name, "arguments": arguments}
                }))
                .send()
                .await
                .expect("send memory tool call");
            assert_eq!(response.status(), reqwest::StatusCode::OK);
            let reply: Value = response.json().await.expect("parse memory tool response");
            if let Some(key) = rejected_key {
                assert_eq!(reply["error"]["code"], -32602, "{reply}");
                assert_eq!(reply["error"]["data"]["tool"], name, "{reply}");
                assert!(
                    reply["error"]["message"].as_str().unwrap().contains(key),
                    "{reply}"
                );
            } else {
                assert_eq!(reply["result"]["isError"], false, "{reply}");
            }
        }

        // 7. Graceful shutdown stops the listener cleanly
        harness.server.shutdown().await;
        assert!(!harness.server.is_running());
        assert!(harness.server.endpoint().is_none());
        let after_shutdown = client
            .post(&url)
            .header("Authorization", format!("Bearer {}", active.token))
            .body("{}")
            .send()
            .await;
        assert!(
            after_shutdown.is_err(),
            "loopback server should refuse connections after shutdown"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn rpc_commands_report_live_status_and_build_injection() {
        let _guard = LOOPBACK_TEST_LOCK.lock().await;
        let harness = TestHarness::new("flint-daemon-mcp-rpc").await;

        let mut router = DaemonRouter::new();
        register_mcp_orchestration_commands(&mut router, Arc::clone(&harness.server));
        let router = Arc::new(router);
        harness.server.attach_router(&router);

        // Before start -> running == false and build_injection errors
        let before = router
            .dispatch("flint_mcp_server_status", json!({}), harness.events.clone())
            .await;
        assert!(before.error.is_none());
        assert_eq!(before.result.as_ref().unwrap()["running"], Value::Bool(false));

        let ws_str = harness.workspace_dir.to_string_lossy().into_owned();
        let inj_before = router
            .dispatch(
                "flint_mcp_build_injection",
                json!({
                    "request": {
                        "harness": "claude-code",
                        "workspaceRoot": ws_str,
                        "preferHttp": true
                    }
                }),
                harness.events.clone(),
            )
            .await;
        assert!(inj_before.error.is_some());

        // Start server -> status reports running=true, port, boundAddress, toolCount
        let url = harness.server.start().await.expect("start server");
        let after = router
            .dispatch("flint_mcp_server_status", json!({}), harness.events.clone())
            .await;
        assert!(after.error.is_none());
        let status = after.result.unwrap();
        assert_eq!(status["running"], Value::Bool(true));
        assert_eq!(status["url"], Value::String(url.clone()));
        assert_eq!(status["endpoint"], Value::String(url.clone()));
        assert!(status["port"].as_u64().unwrap_or(0) > 0);
        assert!(status["boundAddress"].as_str().unwrap_or("").starts_with("127.0.0.1:"));
        assert!(status["toolCount"].as_u64().unwrap_or(0) >= 20);
        assert_eq!(status["memoryToolsEnabled"], Value::Bool(true));
        assert_eq!(status["superAgentToolsEnabled"], Value::Bool(true));

        // Build HTTP injection -> returns valid AcpInjection with bearer token & loopback URL
        let inj_after = router
            .dispatch(
                "flint_mcp_build_injection",
                json!({
                    "request": {
                        "harness": "claude-code",
                        "workspaceRoot": ws_str,
                        "preferHttp": true
                    }
                }),
                harness.events.clone(),
            )
            .await;
        assert!(inj_after.error.is_none(), "unexpected error: {:?}", inj_after.error);
        let inj = inj_after.result.unwrap();
        assert_eq!(inj["serverName"], Value::String(SERVER_NAME.to_string()));
        assert_eq!(inj["transport"], Value::String("http".to_string()));
        assert_eq!(inj["env"]["FLINT_MCP_URL"], Value::String(url));
        assert!(inj["env"]["FLINT_MCP_TOKEN"]
            .as_str()
            .unwrap_or("")
            .starts_with("flint1."));

        harness.server.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn in_process_orchestration_tools_invoker_executes_tools() {
        let _guard = LOOPBACK_TEST_LOCK.lock().await;
        let harness = TestHarness::new("flint-daemon-mcp-inproc").await;

        let invoker = harness
            .server
            .build_in_process_orchestration_tools(Some(harness.workspace_dir.clone()));
        let tools = invoker.list_tools().await;
        assert!(tools.iter().any(|t| t.tool_name == "super_agent_overview"));
        assert!(tools.iter().any(|t| t.tool_name == "memory_remember"));
        assert!(tools.iter().any(|t| t.tool_name == "item_add"));

        // Invoke `item_add` + `super_agent_overview` + `memory_remember` in-process
        let added = invoker
            .call_tool(
                SERVER_NAME,
                "item_add",
                json!({ "title": "In-process tool item", "doneMeans": "Saved in SQLite" }),
            )
            .await
            .expect("item_add in-process");
        assert_eq!(added["title"], "In-process tool item");

        let overview = harness
            .server
            .call_tool(
                "super_agent_overview",
                json!({}),
                Some(&harness.workspace_dir),
            )
            .await
            .expect("super_agent_overview in-process");
        assert!(overview.is_object());

        let remembered = invoker
            .call_tool(
                SERVER_NAME,
                "memory_remember",
                json!({ "text": "Daemon loopback MCP works in-process", "scope": "global" }),
            )
            .await
            .expect("memory_remember in-process");
        assert!(!remembered["id"].as_str().unwrap_or("").is_empty());

        let text = "Loopback clients authenticate with workspace tokens.";
        let alias_record = invoker
            .call_tool(
                SERVER_NAME,
                "memory_remember",
                json!({"fact": text, "scope": "global"}),
            )
            .await
            .expect("remember via fact alias");
        assert_eq!(alias_record["text"], text);

        for (arguments, expected_count) in [
            (json!({"query": "loopback", "limit": 2, "top_k": 1}), 2),
            (json!({"query": "loopback", "top_k": 1}), 1),
        ] {
            let found = invoker
                .call_tool(SERVER_NAME, "memory_search", arguments)
                .await
                .expect("search via limit alias");
            assert_eq!(found["records"].as_array().unwrap().len(), expected_count);
        }
    }
}
