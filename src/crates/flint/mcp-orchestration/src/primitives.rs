//! Flint orchestration primitives exposed through the local MCP server.
//!
//! The 5+1 primitive families are:
//!
//! 1. `worker_*` — background agent workers (start/send/list/read/stop) with
//!    worktree isolation, engine/model selection and single-cargo slot awareness.
//! 2. `item_*` — Items v3 mail-ledger records with optimistic version checks.
//! 3. `new_chat` — hand off the current context into a fresh session.
//! 4. `board_post` — reserved M14+ heterogeneous element swarm board.
//! 5. `memory_*` — Memory 2.0 hooks so every ACP engine shares one server.
//! 6. (5+1) The composite: one MCP tool surface backed by a single
//!    [`OrchestrationBackend`] implementation.
//!
//! Everything is trait-backed so the desktop host, the CLI fallback, and unit
//! tests all drive the same argument/response contract.

use std::sync::Arc;

use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

use super::protocol::{
    error_code, schema, McpToolCallResult, McpToolDefinition, McpToolError, ToolProvider,
};
use crate::orchestration::WorkerStatus;

/// Adversarial review may bounce between elements at most this many times.
pub const MAX_ADVERSARIAL_ROUNDS: u32 = 2;
/// Upper bound for a board post body, to keep the ledger readable.
pub const MAX_BOARD_BODY_CHARS: usize = 8_000;
/// Default number of transcript lines returned by `worker_read`.
pub const DEFAULT_READ_TAIL: usize = 80;

fn now() -> String {
    chrono::Utc::now().to_rfc3339()
}

fn new_id(prefix: &str) -> String {
    format!("{prefix}_{}", uuid::Uuid::new_v4().simple())
}

fn to_value<T: Serialize>(value: &T) -> Result<Value, McpToolError> {
    serde_json::to_value(value)
        .map_err(|error| McpToolError::internal(format!("Unable to encode response: {error}")))
}

fn parse_args<T: serde::de::DeserializeOwned>(arguments: &Value) -> Result<T, McpToolError> {
    serde_json::from_value(arguments.clone())
        .map_err(|error| McpToolError::invalid_params(format!("Invalid arguments: {error}")))
}

// ---------------------------------------------------------------------------
// Worker primitives
// ---------------------------------------------------------------------------

/// How a follow-up reaches an existing worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum WorkerSendMode {
    /// Inject before the worker's next turn (interrupt-style steering).
    #[default]
    Steer,
    /// Queue after the current turn completes.
    FollowUp,
    /// Wake a waiting/stopped worker with a new turn.
    Resume,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkerView {
    pub id: String,
    pub title: String,
    pub status: WorkerStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub item_id: Option<String>,
    pub engine: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_report: Option<String>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub started_at: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub updated_at: String,
    /// Whether this worker holds (or requested) the single-cargo build slot.
    #[serde(default)]
    pub cargo_exclusive: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkerStartRequest {
    #[serde(default)]
    pub title: String,
    pub prompt: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub item_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub engine: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    /// Create a dedicated git worktree for the worker.
    #[serde(default)]
    pub isolate: bool,
    /// Reuse an existing worktree instead of creating one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_ref: Option<String>,
    /// Workspace the worker may read; required when `isolate` is false.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_root: Option<String>,
    /// Claim the single-cargo build slot for this worker.
    #[serde(default)]
    pub cargo_exclusive: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkerSendRequest {
    pub worker_id: String,
    pub content: String,
    #[serde(default)]
    pub mode: WorkerSendMode,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkerListFilter {
    /// snake_case worker status (`starting`, `working`, ...); `all` includes
    /// terminal workers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub item_id: Option<String>,
    #[serde(default)]
    pub all: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkerReadRequest {
    pub worker_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tail: Option<usize>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkerReadResponse {
    pub worker: WorkerView,
    pub transcript: String,
    pub transcript_truncated: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkerStopRequest {
    pub worker_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

// ---------------------------------------------------------------------------
// Item primitives (Items v3 mail ledger, optimistic version check)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ItemView {
    pub id: String,
    pub number: i64,
    pub version: i64,
    pub title: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub done_means: String,
    pub status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waiting_note: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_event_id: Option<String>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub updated_at: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ItemSummary {
    pub id: String,
    pub number: i64,
    pub version: i64,
    pub title: String,
    pub status: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub updated_at: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ItemEventView {
    pub id: String,
    pub seq: i64,
    pub kind: String,
    pub author: String,
    pub body: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<Value>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub created_at: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ItemDetailView {
    pub item: ItemView,
    #[serde(default)]
    pub events: Vec<ItemEventView>,
}

/// UUID or human-readable number identifies the same record.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ItemKeyRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub number: Option<i64>,
}

impl ItemKeyRequest {
    /// Resolve to one key, preferring the UUID when both are supplied.
    pub fn resolve(self) -> Result<ItemKey, McpToolError> {
        match (self.id, self.number) {
            (Some(id), _) if !id.trim().is_empty() => Ok(ItemKey::Id(id)),
            (_, Some(number)) => Ok(ItemKey::Number(number)),
            _ => Err(McpToolError::invalid_params(
                "Provide either id (UUID) or number",
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ItemKey {
    Id(String),
    Number(i64),
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ItemAddRequest {
    pub title: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub done_means: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ItemListFilter {
    /// Include done/cancelled items.
    #[serde(default)]
    pub all: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ItemCommentRequest {
    #[serde(flatten)]
    pub key: ItemKeyRequest,
    pub text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub author: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    /// Idempotency key: replaying the same request returns the same event.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ItemSetRequest {
    #[serde(flatten)]
    pub key: ItemKeyRequest,
    pub expected_version: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub done_means: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waiting_note: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ItemCloseRequest {
    #[serde(flatten)]
    pub key: ItemKeyRequest,
    pub expected_version: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

// ---------------------------------------------------------------------------
// New chat primitive
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NewChatRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_root: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from_session_id: Option<String>,
    /// Compact handoff snapshot. When omitted the backend summarizes the
    /// source session itself.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handoff: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NewChatResponse {
    pub session_id: String,
    /// Where the handoff snapshot was written, relative to the workspace.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handoff_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
}

// ---------------------------------------------------------------------------
// Board primitive (reserved for M14+ heterogeneous element swarm)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BoardBudget {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wall_clock_secs: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BoardLock {
    /// Element-scoped lock name, e.g. `file:src/lib.rs`.
    pub resource: String,
    pub owner: String,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BoardPostRequest {
    pub board_id: String,
    /// Element chip that posts, e.g. `architect` or `rust-impl`.
    pub element: String,
    pub body: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub author: Option<String>,
    /// `@element` addressed by this post; a bare element name is accepted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_element: Option<String>,
    /// Adversarial review bounce counter, capped at [`MAX_ADVERSARIAL_ROUNDS`].
    #[serde(default)]
    pub round: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub budget: Option<BoardBudget>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lock: Option<BoardLock>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BoardPostResponse {
    pub post_id: String,
    pub board_id: String,
    pub element: String,
    pub round: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_element: Option<String>,
    pub lock_acquired: bool,
}

/// Normalize an `@element` target; rejects empty or self-addressed targets.
fn normalize_target(element: &str, target: Option<String>) -> Result<Option<String>, McpToolError> {
    let Some(target) = target else {
        return Ok(None);
    };
    let target = target.trim().trim_start_matches('@');
    if target.is_empty() {
        return Err(McpToolError::invalid_params(
            "targetElement must name an element after '@'",
        ));
    }
    if target.eq_ignore_ascii_case(element.trim()) {
        return Err(McpToolError::invalid_params(
            "targetElement must differ from the posting element",
        ));
    }
    Ok(Some(target.to_string()))
}

// ---------------------------------------------------------------------------
// Memory 2.0 hooks
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MemorySearchRequest {
    pub query: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MemoryRecord {
    pub id: String,
    pub text: String,
    #[serde(default)]
    pub score: f32,
    #[serde(default)]
    pub tags: Vec<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MemoryRememberRequest {
    pub text: String,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MemoryForgetRequest {
    pub id: String,
}

/// Memory 2.0 backend slot. Present only when the build enables Memory 2.0;
/// the tools disappear from `tools/list` when this is `None`.
pub trait MemoryBackend: Send + Sync {
    fn memory_search(
        &self,
        request: MemorySearchRequest,
    ) -> Result<Vec<MemoryRecord>, McpToolError>;
    fn memory_remember(&self, request: MemoryRememberRequest)
        -> Result<MemoryRecord, McpToolError>;
    fn memory_forget(&self, request: MemoryForgetRequest) -> Result<bool, McpToolError>;
}

/// 3-tier Super-Agent orchestration and Chief memory backend slot.
/// Exposed uniformly over MCP to every harness (Antigravity, Claude Code, Codex,
/// Oh My Pi, OpenCode, and built-in Flint), so any assistant engine can dispatch
/// cross-harness workers and query/distill Chief memory.
pub trait SuperAgentBackend: Send + Sync {
    fn super_agent_overview(&self, mission_id: Option<&str>) -> Result<Value, McpToolError>;
    fn super_agent_dispatch(&self, arguments: Value) -> Result<Value, McpToolError>;
    fn super_agent_reinforce(&self, arguments: Value) -> Result<Value, McpToolError>;
    fn super_agent_handoff(&self, arguments: Value) -> Result<Value, McpToolError>;
    fn super_agent_chief_search(&self, arguments: Value) -> Result<Value, McpToolError>;
    fn super_agent_distill_cooldown(&self, arguments: Value) -> Result<Value, McpToolError>;
    fn super_agent_patrol(&self) -> Result<Value, McpToolError>;
    fn super_agent_dismiss_alert(&self, arguments: Value) -> Result<Value, McpToolError>;
    fn super_agent_cancel_mission(&self, arguments: Value) -> Result<Value, McpToolError>;
    fn super_agent_propose_workflow(&self, _arguments: Value) -> Result<Value, McpToolError> {
        Err(not_available("super_agent_propose_workflow"))
    }
    fn super_agent_list_sessions(&self, _arguments: Value) -> Result<Value, McpToolError> {
        Err(not_available("super_agent_list_sessions"))
    }
}

/// Optional host-managed detached background job adapter (`job_*`).
///
/// Jobs run independently of any dialog turn and wake their owning session via
/// the host turn queue on completion so the conversation stays unblocked.
pub trait BackgroundJobBackend: Send + Sync {
    fn job_start(&self, arguments: Value) -> Result<Value, McpToolError>;
    fn job_status(&self, arguments: Value) -> Result<Value, McpToolError>;
    fn job_list(&self, arguments: Value) -> Result<Value, McpToolError>;
    fn job_cancel(&self, arguments: Value) -> Result<Value, McpToolError>;
}

/// Optional host-managed fingerprint Chromium kernel & multi-profile CDP adapter
/// (`fingerprint_browser_*`).
pub trait FingerprintBrowserBackend: Send + Sync {
    fn fingerprint_browser_status(&self, arguments: Value) -> Result<Value, McpToolError>;
    fn fingerprint_browser_list_profiles(&self, arguments: Value) -> Result<Value, McpToolError>;
    fn fingerprint_browser_launch(&self, arguments: Value) -> Result<Value, McpToolError>;
    fn fingerprint_browser_stop(&self, arguments: Value) -> Result<Value, McpToolError>;
}

// ---------------------------------------------------------------------------
// Backend contract
// ---------------------------------------------------------------------------

/// Storage/runtime adapter behind every primitive. Implementations own
/// persistence; this layer owns argument validation, error codes and the
/// single shared MCP surface.
pub trait OrchestrationBackend: Send + Sync {
    fn worker_start(&self, request: WorkerStartRequest) -> Result<WorkerView, McpToolError>;
    fn worker_send(&self, request: WorkerSendRequest) -> Result<WorkerView, McpToolError>;
    fn worker_list(&self, filter: WorkerListFilter) -> Result<Vec<WorkerView>, McpToolError>;
    fn worker_read(&self, request: WorkerReadRequest) -> Result<WorkerReadResponse, McpToolError>;
    fn worker_stop(&self, request: WorkerStopRequest) -> Result<WorkerView, McpToolError>;

    fn item_add(&self, request: ItemAddRequest) -> Result<ItemView, McpToolError>;
    fn item_show(&self, key: ItemKey) -> Result<ItemDetailView, McpToolError>;
    fn item_list(&self, filter: ItemListFilter) -> Result<Vec<ItemSummary>, McpToolError>;
    fn item_comment(&self, request: ItemCommentRequest) -> Result<ItemEventView, McpToolError>;
    fn item_set(&self, request: ItemSetRequest) -> Result<ItemView, McpToolError>;
    fn item_done(&self, request: ItemCloseRequest) -> Result<ItemView, McpToolError>;
    fn item_cancel(&self, request: ItemCloseRequest) -> Result<ItemView, McpToolError>;

    fn new_chat(&self, request: NewChatRequest) -> Result<NewChatResponse, McpToolError>;
    fn board_post(&self, request: BoardPostRequest) -> Result<BoardPostResponse, McpToolError>;
}

// ---------------------------------------------------------------------------
// Tool surface
// ---------------------------------------------------------------------------

/// `ToolProvider` over one [`OrchestrationBackend`] plus optional memory and
/// Super-Agent slots.
pub struct FlintOrchestrationTools<B: OrchestrationBackend> {
    backend: B,
    memory: Option<Arc<dyn MemoryBackend>>,
    super_agent: Option<Arc<dyn SuperAgentBackend>>,
    background_jobs: Option<Arc<dyn BackgroundJobBackend>>,
    fingerprint_browser: Option<Arc<dyn FingerprintBrowserBackend>>,
    default_workspace_root: Option<String>,
}

impl<B: OrchestrationBackend> FlintOrchestrationTools<B> {
    pub fn new(backend: B) -> Self {
        Self {
            backend,
            memory: None,
            super_agent: None,
            background_jobs: None,
            fingerprint_browser: None,
            default_workspace_root: None,
        }
    }

    pub fn with_memory(mut self, memory: Arc<dyn MemoryBackend>) -> Self {
        self.memory = Some(memory);
        self
    }

    pub fn with_super_agent(mut self, super_agent: Arc<dyn SuperAgentBackend>) -> Self {
        self.super_agent = Some(super_agent);
        self
    }

    pub fn with_background_jobs(mut self, background_jobs: Arc<dyn BackgroundJobBackend>) -> Self {
        self.background_jobs = Some(background_jobs);
        self
    }

    pub fn with_fingerprint_browser(
        mut self,
        fingerprint_browser: Arc<dyn FingerprintBrowserBackend>,
    ) -> Self {
        self.fingerprint_browser = Some(fingerprint_browser);
        self
    }

    pub fn with_default_workspace_root(mut self, workspace_root: impl Into<String>) -> Self {
        self.default_workspace_root = Some(workspace_root.into());
        self
    }

    pub fn backend(&self) -> &B {
        &self.backend
    }

    fn apply_workspace_default(&self, request: &mut WorkerStartRequest) {
        if request.workspace_root.is_none() {
            request.workspace_root = self.default_workspace_root.clone();
        }
    }

    fn call_worker_start(&self, arguments: &Value) -> Result<McpToolCallResult, McpToolError> {
        let mut request: WorkerStartRequest = parse_args(arguments)?;
        if request.prompt.trim().is_empty() {
            return Err(McpToolError::invalid_params("prompt must not be empty"));
        }
        if request.title.trim().is_empty() {
            request.title = request
                .prompt
                .lines()
                .next()
                .unwrap_or("Worker")
                .to_string();
        }
        if request.isolate && request.worktree_path.is_some() {
            return Err(McpToolError::invalid_params(
                "isolate=true creates a worktree; omit worktreePath",
            ));
        }
        self.apply_workspace_default(&mut request);
        if !request.isolate && request.worktree_path.is_none() && request.workspace_root.is_none() {
            return Err(McpToolError::invalid_params(
                "workspaceRoot is required when no worktree is created",
            ));
        }
        let view = self.backend.worker_start(request)?;
        Ok(McpToolCallResult::write(to_value(&view)?))
    }

    fn call_worker_send(&self, arguments: &Value) -> Result<McpToolCallResult, McpToolError> {
        let request: WorkerSendRequest = parse_args(arguments)?;
        if request.worker_id.trim().is_empty() {
            return Err(McpToolError::invalid_params("workerId must not be empty"));
        }
        if request.content.trim().is_empty() {
            return Err(McpToolError::invalid_params("content must not be empty"));
        }
        let view = self.backend.worker_send(request)?;
        Ok(McpToolCallResult::write(to_value(&view)?))
    }

    fn call_worker_list(&self, arguments: &Value) -> Result<McpToolCallResult, McpToolError> {
        let filter: WorkerListFilter = parse_args(arguments)?;
        let workers = self.backend.worker_list(filter)?;
        Ok(McpToolCallResult::read(to_value(
            &json!({ "workers": workers }),
        )?))
    }

    fn call_worker_read(&self, arguments: &Value) -> Result<McpToolCallResult, McpToolError> {
        let request: WorkerReadRequest = parse_args(arguments)?;
        if request.worker_id.trim().is_empty() {
            return Err(McpToolError::invalid_params("workerId must not be empty"));
        }
        let response = self.backend.worker_read(request)?;
        Ok(McpToolCallResult::read(to_value(&response)?))
    }

    fn call_worker_stop(&self, arguments: &Value) -> Result<McpToolCallResult, McpToolError> {
        let request: WorkerStopRequest = parse_args(arguments)?;
        if request.worker_id.trim().is_empty() {
            return Err(McpToolError::invalid_params("workerId must not be empty"));
        }
        let view = self.backend.worker_stop(request)?;
        Ok(McpToolCallResult::write(to_value(&view)?))
    }

    fn call_item_add(&self, arguments: &Value) -> Result<McpToolCallResult, McpToolError> {
        let request: ItemAddRequest = parse_args(arguments)?;
        if request.title.trim().is_empty() {
            return Err(McpToolError::invalid_params("title must not be empty"));
        }
        let item = self.backend.item_add(request)?;
        Ok(McpToolCallResult::write(to_value(&item)?))
    }

    fn call_item_show(&self, arguments: &Value) -> Result<McpToolCallResult, McpToolError> {
        let key: ItemKeyRequest = parse_args(arguments)?;
        let detail = self.backend.item_show(key.resolve()?)?;
        Ok(McpToolCallResult::read(to_value(&detail)?))
    }

    fn call_item_list(&self, arguments: &Value) -> Result<McpToolCallResult, McpToolError> {
        let filter: ItemListFilter = parse_args(arguments)?;
        let items = self.backend.item_list(filter)?;
        Ok(McpToolCallResult::read(to_value(
            &json!({ "items": items }),
        )?))
    }

    fn call_item_comment(&self, arguments: &Value) -> Result<McpToolCallResult, McpToolError> {
        let request: ItemCommentRequest = parse_args(arguments)?;
        if request.text.trim().is_empty() {
            return Err(McpToolError::invalid_params("text must not be empty"));
        }
        // Reject an unusable key here so every backend sees the same contract.
        request.key.clone().resolve()?;
        let event = self.backend.item_comment(request)?;
        Ok(McpToolCallResult::write(to_value(&event)?))
    }

    fn call_item_set(&self, arguments: &Value) -> Result<McpToolCallResult, McpToolError> {
        let request: ItemSetRequest = parse_args(arguments)?;
        if request.expected_version < 1 {
            return Err(McpToolError::invalid_params(
                "expectedVersion must be the version read from item_show",
            ));
        }
        let item = self.backend.item_set(request)?;
        Ok(McpToolCallResult::write(to_value(&item)?))
    }

    fn call_item_close(
        &self,
        arguments: &Value,
        done: bool,
    ) -> Result<McpToolCallResult, McpToolError> {
        let request: ItemCloseRequest = parse_args(arguments)?;
        if request.expected_version < 1 {
            return Err(McpToolError::invalid_params(
                "expectedVersion must be the version read from item_show",
            ));
        }
        let item = if done {
            self.backend.item_done(request)?
        } else {
            self.backend.item_cancel(request)?
        };
        Ok(McpToolCallResult::write(to_value(&item)?))
    }

    fn call_new_chat(&self, arguments: &Value) -> Result<McpToolCallResult, McpToolError> {
        let mut request: NewChatRequest = parse_args(arguments)?;
        if request.workspace_root.is_none() {
            request.workspace_root = self.default_workspace_root.clone();
        }
        let response = self.backend.new_chat(request)?;
        Ok(McpToolCallResult::write(to_value(&response)?))
    }

    fn call_board_post(&self, arguments: &Value) -> Result<McpToolCallResult, McpToolError> {
        let mut request: BoardPostRequest = parse_args(arguments)?;
        if request.board_id.trim().is_empty() {
            return Err(McpToolError::invalid_params("boardId must not be empty"));
        }
        if request.element.trim().is_empty() {
            return Err(McpToolError::invalid_params("element must not be empty"));
        }
        if request.body.trim().is_empty() {
            return Err(McpToolError::invalid_params("body must not be empty"));
        }
        if request.body.chars().count() > MAX_BOARD_BODY_CHARS {
            return Err(McpToolError::budget_exceeded(format!(
                "Board post body exceeds {MAX_BOARD_BODY_CHARS} characters"
            )));
        }
        if request.round > MAX_ADVERSARIAL_ROUNDS {
            return Err(McpToolError::budget_exceeded(format!(
                "Adversarial review permits at most {MAX_ADVERSARIAL_ROUNDS} bounces; got {}",
                request.round
            ))
            .with_data(json!({
                "maxRounds": MAX_ADVERSARIAL_ROUNDS,
                "requestedRound": request.round,
            })));
        }
        request.target_element = normalize_target(&request.element, request.target_element)?;
        let response = self.backend.board_post(request)?;
        Ok(McpToolCallResult::write(to_value(&response)?))
    }

    fn call_memory(
        &self,
        name: &str,
        arguments: &Value,
    ) -> Result<McpToolCallResult, McpToolError> {
        let memory = self
            .memory
            .as_ref()
            .ok_or_else(|| McpToolError::unavailable("Memory 2.0 is not enabled"))?;
        match name {
            "memory_search" => {
                let request: MemorySearchRequest = parse_args(arguments)?;
                if request.query.trim().is_empty() {
                    return Err(McpToolError::invalid_params("query must not be empty"));
                }
                let records = memory.memory_search(request)?;
                Ok(McpToolCallResult::read(to_value(
                    &json!({ "records": records }),
                )?))
            }
            "memory_remember" => {
                let request: MemoryRememberRequest = parse_args(arguments)?;
                if request.text.trim().is_empty() {
                    return Err(McpToolError::invalid_params("text must not be empty"));
                }
                let record = memory.memory_remember(request)?;
                Ok(McpToolCallResult::write(to_value(&record)?))
            }
            "memory_forget" => {
                let request: MemoryForgetRequest = parse_args(arguments)?;
                if request.id.trim().is_empty() {
                    return Err(McpToolError::invalid_params("id must not be empty"));
                }
                let forgotten = memory.memory_forget(request)?;
                Ok(McpToolCallResult::write(to_value(
                    &json!({ "forgotten": forgotten }),
                )?))
            }
            other => Err(McpToolError::not_found(format!(
                "Unknown memory tool: {other}"
            ))),
        }
    }

    fn call_super_agent(
        &self,
        name: &str,
        arguments: &Value,
    ) -> Result<McpToolCallResult, McpToolError> {
        let sa = self
            .super_agent
            .as_ref()
            .ok_or_else(|| McpToolError::unavailable("Flint Super-Agent is not enabled"))?;
        match name {
            "super_agent_overview" => Ok(McpToolCallResult::read(
                sa.super_agent_overview(arguments.get("missionId").and_then(Value::as_str))?,
            )),
            "super_agent_dispatch" => {
                let mut args = arguments.clone();
                if let Some(obj) = args.as_object_mut() {
                    if obj.get("callerTier").and_then(Value::as_str) != Some("chief")
                        && !obj.contains_key("workspacePath")
                        && !obj.contains_key("projectWorkspaceId")
                    {
                        if let Some(ws) = &self.default_workspace_root {
                            obj.insert("workspacePath".into(), json!(ws));
                        }
                    }
                }
                Ok(McpToolCallResult::write(sa.super_agent_dispatch(args)?))
            }
            "super_agent_reinforce" => Ok(McpToolCallResult::write(
                sa.super_agent_reinforce(arguments.clone())?,
            )),
            "super_agent_handoff" => Ok(McpToolCallResult::write(
                sa.super_agent_handoff(arguments.clone())?,
            )),
            "super_agent_chief_search" => Ok(McpToolCallResult::read(
                sa.super_agent_chief_search(arguments.clone())?,
            )),
            "super_agent_distill_cooldown" => Ok(McpToolCallResult::write(
                sa.super_agent_distill_cooldown(arguments.clone())?,
            )),
            "super_agent_patrol" => Ok(McpToolCallResult::read(sa.super_agent_patrol()?)),
            "super_agent_dismiss_alert" => Ok(McpToolCallResult::write(
                sa.super_agent_dismiss_alert(arguments.clone())?,
            )),
            "super_agent_cancel_mission" => Ok(McpToolCallResult::write(
                sa.super_agent_cancel_mission(arguments.clone())?,
            )),
            "super_agent_propose_workflow" => Ok(McpToolCallResult::write(
                sa.super_agent_propose_workflow(arguments.clone())?,
            )),
            "super_agent_list_sessions" => Ok(McpToolCallResult::read(
                sa.super_agent_list_sessions(arguments.clone())?,
            )),
            other => Err(McpToolError::not_found(format!(
                "Unknown super_agent tool: {other}"
            ))),
        }
    }

    fn call_background_job(
        &self,
        name: &str,
        arguments: &Value,
    ) -> Result<McpToolCallResult, McpToolError> {
        let jobs = self
            .background_jobs
            .as_ref()
            .ok_or_else(|| McpToolError::unavailable("Flint background jobs are not enabled"))?;
        match name {
            "job_start" => {
                let mut args = arguments.clone();
                if let Some(obj) = args.as_object_mut() {
                    if !obj.contains_key("workspacePath") {
                        if let Some(ws) = &self.default_workspace_root {
                            obj.insert("workspacePath".into(), json!(ws));
                        }
                    }
                }
                Ok(McpToolCallResult::write(jobs.job_start(args)?))
            }
            "job_status" => Ok(McpToolCallResult::read(jobs.job_status(arguments.clone())?)),
            "job_list" => Ok(McpToolCallResult::read(jobs.job_list(arguments.clone())?)),
            "job_cancel" => Ok(McpToolCallResult::write(
                jobs.job_cancel(arguments.clone())?,
            )),
            other => Err(McpToolError::not_found(format!(
                "Unknown background job tool: {other}"
            ))),
        }
    }

    fn call_fingerprint_browser(
        &self,
        name: &str,
        arguments: &Value,
    ) -> Result<McpToolCallResult, McpToolError> {
        let fb = self.fingerprint_browser.as_ref().ok_or_else(|| {
            McpToolError::unavailable("Flint fingerprint browser is not enabled on this host")
        })?;
        match name {
            "fingerprint_browser_status" => Ok(McpToolCallResult::read(
                fb.fingerprint_browser_status(arguments.clone())?,
            )),
            "fingerprint_browser_list_profiles" => Ok(McpToolCallResult::read(
                fb.fingerprint_browser_list_profiles(arguments.clone())?,
            )),
            "fingerprint_browser_launch" => Ok(McpToolCallResult::write(
                fb.fingerprint_browser_launch(arguments.clone())?,
            )),
            "fingerprint_browser_stop" => Ok(McpToolCallResult::write(
                fb.fingerprint_browser_stop(arguments.clone())?,
            )),
            other => Err(McpToolError::not_found(format!(
                "Unknown fingerprint browser tool: {other}"
            ))),
        }
    }
}

fn props(entries: Vec<(&'static str, Value)>) -> Vec<(&'static str, Value)> {
    entries
}

fn item_key_schema() -> Value {
    json!({
        "type": "object",
        "properties": {
            "id": { "type": "string" },
            "number": { "type": "integer", "minimum": 1 }
        },
        "required": [],
        "additionalProperties": false
    })
}

impl<B: OrchestrationBackend> ToolProvider for FlintOrchestrationTools<B> {
    fn list_tools(&self) -> Vec<McpToolDefinition> {
        let mut tools = vec![
            McpToolDefinition::new(
                "worker_start",
                "Start an isolated background worker. Isolated workers get their own git \
                 worktree; cargoExclusive claims the single-cargo build slot.",
                super::protocol::object_schema(
                    props(vec![
                        ("title", schema::string()),
                        ("prompt", schema::non_empty_string()),
                        ("itemId", schema::string()),
                        ("engine", schema::string()),
                        ("model", schema::string()),
                        ("isolate", schema::boolean()),
                        ("worktreePath", schema::string()),
                        ("branch", schema::string()),
                        ("baseRef", schema::string()),
                        ("workspaceRoot", schema::string()),
                        ("cargoExclusive", schema::boolean()),
                    ]),
                    &["prompt"],
                ),
            ),
            McpToolDefinition::new(
                "worker_send",
                "Send a steer, follow-up, or resume message to a running worker.",
                super::protocol::object_schema(
                    props(vec![
                        ("workerId", schema::non_empty_string()),
                        ("content", schema::non_empty_string()),
                        (
                            "mode",
                            json!({
                                "type": "string",
                                "enum": ["steer", "follow_up", "resume"]
                            }),
                        ),
                    ]),
                    &["workerId", "content"],
                ),
            ),
            McpToolDefinition::new(
                "worker_list",
                "List background workers and their current status.",
                super::protocol::object_schema(
                    props(vec![
                        ("status", schema::string()),
                        ("itemId", schema::string()),
                        ("all", schema::boolean()),
                    ]),
                    &[],
                ),
            ),
            McpToolDefinition::new(
                "worker_read",
                "Read a worker's status and recent transcript lines.",
                super::protocol::object_schema(
                    props(vec![
                        ("workerId", schema::non_empty_string()),
                        ("tail", schema::integer(1)),
                    ]),
                    &["workerId"],
                ),
            ),
            McpToolDefinition::new(
                "worker_stop",
                "Stop a background worker and preserve its report.",
                super::protocol::object_schema(
                    props(vec![
                        ("workerId", schema::non_empty_string()),
                        ("reason", schema::string()),
                    ]),
                    &["workerId"],
                ),
            ),
            McpToolDefinition::new(
                "item_add",
                "Create a durable Flint item (work record) with a done-means definition.",
                super::protocol::object_schema(
                    props(vec![
                        ("title", schema::non_empty_string()),
                        ("description", schema::string()),
                        ("doneMeans", schema::string()),
                        ("workspacePath", schema::string()),
                        ("sessionId", schema::string()),
                    ]),
                    &["title"],
                ),
            ),
            McpToolDefinition::new(
                "item_show",
                "Show one item with its full event ledger.",
                item_key_schema(),
            ),
            McpToolDefinition::new(
                "item_list",
                "List active items; all=true includes done and cancelled items.",
                super::protocol::object_schema(
                    props(vec![
                        ("all", schema::boolean()),
                        ("status", schema::string()),
                        ("limit", schema::integer(1)),
                    ]),
                    &[],
                ),
            ),
            McpToolDefinition::new(
                "item_comment",
                "Append a mail-ledger comment to an item. requestId makes the append idempotent.",
                {
                    let mut schema = item_key_schema();
                    if let Some(properties) =
                        schema.get_mut("properties").and_then(Value::as_object_mut)
                    {
                        properties.insert("text".into(), schema::non_empty_string());
                        properties.insert("author".into(), schema::string());
                        properties.insert("sessionId".into(), schema::string());
                        properties.insert("requestId".into(), schema::string());
                    }
                    if let Some(required) = schema.get_mut("required").and_then(Value::as_array_mut)
                    {
                        required.push(json!("text"));
                    }
                    schema
                },
            ),
            McpToolDefinition::new(
                "item_set",
                "Update an item using the version read from item_show (optimistic check).",
                super::protocol::object_schema(
                    props(vec![
                        ("id", schema::string()),
                        ("number", schema::integer(1)),
                        ("expectedVersion", schema::integer(1)),
                        ("title", schema::string()),
                        ("description", schema::string()),
                        ("doneMeans", schema::string()),
                        ("status", schema::string()),
                        ("waitingNote", schema::string()),
                        ("comment", schema::string()),
                    ]),
                    &["expectedVersion"],
                ),
            ),
            McpToolDefinition::new(
                "item_done",
                "Mark an item done with the expected version.",
                {
                    let mut schema = item_key_schema();
                    if let Some(properties) =
                        schema.get_mut("properties").and_then(Value::as_object_mut)
                    {
                        properties.insert("expectedVersion".into(), schema::integer(1));
                        properties.insert("reason".into(), schema::string());
                    }
                    if let Some(required) = schema.get_mut("required").and_then(Value::as_array_mut)
                    {
                        required.push(json!("expectedVersion"));
                    }
                    schema
                },
            ),
            McpToolDefinition::new(
                "item_cancel",
                "Cancel an item with the expected version.",
                {
                    let mut schema = item_key_schema();
                    if let Some(properties) =
                        schema.get_mut("properties").and_then(Value::as_object_mut)
                    {
                        properties.insert("expectedVersion".into(), schema::integer(1));
                        properties.insert("reason".into(), schema::string());
                    }
                    if let Some(required) = schema.get_mut("required").and_then(Value::as_array_mut)
                    {
                        required.push(json!("expectedVersion"));
                    }
                    schema
                },
            ),
            McpToolDefinition::new(
                "new_chat",
                "Write a handoff snapshot and start a fresh session in the same workspace.",
                super::protocol::object_schema(
                    props(vec![
                        ("workspaceRoot", schema::string()),
                        ("fromSessionId", schema::string()),
                        ("handoff", schema::string()),
                        ("title", schema::string()),
                        ("agentId", schema::string()),
                    ]),
                    &[],
                ),
            ),
            McpToolDefinition::new(
                "board_post",
                "Post to the heterogeneous element board (M14+). Adversarial review is \
                 capped at two bounces per thread.",
                super::protocol::object_schema(
                    props(vec![
                        ("boardId", schema::non_empty_string()),
                        ("element", schema::non_empty_string()),
                        ("body", schema::non_empty_string()),
                        ("author", schema::string()),
                        ("targetElement", schema::string()),
                        ("round", schema::integer(0)),
                        (
                            "budget",
                            json!({
                                "type": "object",
                                "properties": {
                                    "tokens": { "type": "integer", "minimum": 1 },
                                    "wallClockSecs": { "type": "integer", "minimum": 1 }
                                },
                                "additionalProperties": false
                            }),
                        ),
                        (
                            "lock",
                            json!({
                                "type": "object",
                                "properties": {
                                    "resource": { "type": "string", "minLength": 1 },
                                    "owner": { "type": "string", "minLength": 1 }
                                },
                                "required": ["resource", "owner"],
                                "additionalProperties": false
                            }),
                        ),
                    ]),
                    &["boardId", "element", "body"],
                ),
            ),
        ];

        if self.memory.is_some() {
            tools.push(McpToolDefinition::new(
                "memory_search",
                "Search Memory 2.0 records relevant to the task.",
                super::protocol::object_schema(
                    props(vec![
                        ("query", schema::non_empty_string()),
                        ("limit", schema::integer(1)),
                        ("scope", schema::string()),
                    ]),
                    &["query"],
                ),
            ));
            tools.push(McpToolDefinition::new(
                "memory_remember",
                "Persist a durable fact for later sessions.",
                super::protocol::object_schema(
                    props(vec![
                        ("text", schema::non_empty_string()),
                        ("tags", schema::array_of(schema::string())),
                        ("scope", schema::string()),
                    ]),
                    &["text"],
                ),
            ));
            tools.push(McpToolDefinition::new(
                "memory_forget",
                "Forget one Memory 2.0 record by id.",
                super::protocol::object_schema(
                    props(vec![("id", schema::non_empty_string())]),
                    &["id"],
                ),
            ));
        }

        if self.super_agent.is_some() {
            tools.push(McpToolDefinition::new(
                "super_agent_overview",
                "Inspect the global Super-Agent state: Chief config, L1 assistant capability profiles, \
                 all open runs, recent terminal runs, pending approvals and alerts. Pass missionId for unabridged run records of one mission.",
                super::protocol::object_schema(props(vec![("missionId", schema::non_empty_string())]), &[]),
            ));
            tools.push(McpToolDefinition::new(
                "super_agent_list_sessions",
                "List an L1 assistant's existing historical chat sessions (newest first, optionally filtered by keyword query) \
                 so Chief can inspect prior work and pass targetSessionId to super_agent_dispatch / super_agent_propose_workflow \
                 to continue directly inside an existing window instead of opening a cold new window.",
                super::protocol::object_schema(
                    props(vec![
                        ("assistantId", schema::non_empty_string()),
                        ("query", schema::string()),
                        ("limit", schema::integer(1)),
                        ("includeArchived", schema::boolean()),
                    ]),
                    &["assistantId"],
                ),
            ));
            tools.push(McpToolDefinition::new(
                "super_agent_dispatch",
                "Dispatch a Solo or Squad mission, or delegate a task to another Flint assistant. \
                 Pass callerTier='chief' to open or continue a real receiving turn in the target assistant (visible in its sidebar & active worker bar; works with or without a registered project workspace, and optional workspacePath passes target directory context). \
                 To avoid opening a cold new window when the assistant already has a relevant history thread, call super_agent_list_sessions first and pass targetSessionId (or sessionPolicy='auto' to auto-match, 'reuse' to require reuse, 'new' to force a new window). \
                 Pass dependsOnMissionIds (and optional workflowId) to chain cross-assistant missions: downstream missions stay queued/planned and auto-launch once every upstream mission completes (or auto-cancel if an upstream mission fails or is cancelled). \
                 leadAssistantId may be an assistant workspace ID, assistantId, or display name (e.g. 'Researcher', 'Coder'). \
                 Optional modelId overrides the target assistant's model (e.g. 'gpt-6.2-astra-2' or 'provider-a/glm-5.3-flash'). \
                 Optional reasoningEffort sets thinking intensity (e.g. 'none', 'minimal', 'low', 'medium', 'high', 'xhigh', 'max', 'auto'). \
                 Optional serviceTier sets provider speed/service tier (e.g. 'priority', 'ultra_fast', 'fast', 'flex', 'default', 'auto') and fastMode (boolean) toggles ACP fast-mode / kernel priority tier. \
                 Optional presetId selects a Flint kernel harness preset (e.g. 'standard', 'freehand', 'code', 'verify', 'research', 'creator'). \
                 Only L0 worktree write workers (callerTier='assistant' with coder/frontend/verifier) require a Git repository workspacePath.",
                super::protocol::object_schema(
                    props(vec![
                        (
                            "callerTier",
                            json!({ "type": "string", "enum": ["chief", "assistant"] }),
                        ),
                        ("leadAssistantId", schema::non_empty_string()),
                        ("title", schema::non_empty_string()),
                        ("summary", schema::string()),
                        (
                            "kind",
                            json!({ "type": "string", "enum": ["solo", "squad"] }),
                        ),
                        ("workflowId", schema::string()),
                        ("dependsOnMissionIds", schema::array_of(schema::string())),
                        ("itemId", schema::string()),
                        ("workspacePath", schema::string()),
                        ("projectWorkspaceId", schema::string()),
                        ("templateIds", schema::array_of(schema::string())),
                        ("allowedPaths", schema::array_of(schema::string())),
                        ("forbiddenPaths", schema::array_of(schema::string())),
                        ("doneMeans", schema::string()),
                        ("modelId", schema::string()),
                        ("reasoningEffort", schema::string()),
                        ("serviceTier", schema::string()),
                        ("fastMode", schema::boolean()),
                        ("presetId", schema::string()),
                        ("targetSessionId", schema::string()),
                        (
                            "sessionPolicy",
                            json!({ "type": "string", "enum": ["auto", "reuse", "new"] }),
                        ),
                    ]),
                    &["leadAssistantId", "title"],
                ),
            ));
            tools.push(McpToolDefinition::new(
                "super_agent_reinforce",
                "Dynamically pull an extra stateless L0 subagent template into an active squad mission.",
                super::protocol::object_schema(
                    props(vec![
                        ("missionId", schema::non_empty_string()),
                        ("templateId", schema::non_empty_string()),
                        ("title", schema::string()),
                        ("doneMeans", schema::string()),
                    ]),
                    &["missionId", "templateId"],
                ),
            ));
            tools.push(McpToolDefinition::new(
                "super_agent_handoff",
                "Record a completed or failed L0 worker handoff: compresses findings into L1 isolated memory, \
                 rolls up Track 1 timeline + profile stats, queues unified L2 approval, and unlocks DAG dependents.",
                super::protocol::object_schema(
                    props(vec![
                        ("workerId", schema::non_empty_string()),
                        ("summary", schema::non_empty_string()),
                        (
                            "outcome",
                            json!({ "type": "string", "enum": ["succeeded", "failed", "rejected"] }),
                        ),
                        ("filesChanged", schema::array_of(schema::string())),
                        ("diffStats", schema::string()),
                        ("pitfalls", schema::array_of(schema::string())),
                        ("suggestCrossAssistant", schema::string()),
                    ]),
                    &["workerId", "summary"],
                ),
            ));
            tools.push(McpToolDefinition::new(
                "super_agent_chief_search",
                "Search the L2 Chief's global timeline and active decisions (uses FTS5 when vector switch is OFF, \
                 or Hybrid RRF when vector switch is ON).",
                super::protocol::object_schema(
                    props(vec![
                        ("query", schema::non_empty_string()),
                        ("includeSuperseded", schema::boolean()),
                        ("limit", schema::integer(1)),
                    ]),
                    &["query"],
                ),
            ));
            tools.push(McpToolDefinition::new(
                "super_agent_distill_cooldown",
                "Run Track 2 1v1 session cooldown distillation from an L1 assistant into L2 Chief timeline. \
                 Empty signals record a NO-OP watermark without adding noise; supports superseding stale decisions.",
                super::protocol::object_schema(
                    props(vec![
                        ("assistantId", schema::non_empty_string()),
                        ("sessionId", schema::non_empty_string()),
                        ("watermarkSeq", schema::integer(0)),
                        ("signals", json!({ "type": "array", "items": { "type": "object" } })),
                    ]),
                    &["assistantId", "sessionId", "watermarkSeq"],
                ),
            ));
            tools.push(McpToolDefinition::new(
                "super_agent_patrol",
                "Run L2 Chief's side-effect-free proactive patrol for cross-assistant write overlap, \
                 stalled workers, and bundled approvals, while auto-closing settled stale alerts.",
                super::protocol::object_schema(props(vec![]), &[]),
            ));
            tools.push(McpToolDefinition::new(
                "super_agent_dismiss_alert",
                "Dismiss or snooze one active proactive Chief alert by alertId, or batch-clear active \
                 alerts with dismissAll=true (optionally filtered by kind). If a dismissed conflict alert \
                 no longer has active concurrency, its conflict thread is resolved automatically.",
                super::protocol::object_schema(
                    props(vec![
                        ("alertId", schema::non_empty_string()),
                        ("dismissAll", schema::boolean()),
                        (
                            "kind",
                            json!({
                                "type": "string",
                                "enum": [
                                    "cross_assistant_conflict",
                                    "stalled_worker",
                                    "batch_ready_for_approval",
                                    "interrupted_recovery",
                                    "cross_domain_suggestion"
                                ]
                            }),
                        ),
                        ("snoozeSecs", schema::integer(60)),
                    ]),
                    &[],
                ),
            ));
            tools.push(McpToolDefinition::new(
                "super_agent_cancel_mission",
                "Cancel and archive a planned, running, or interrupted Super-Agent mission by missionId \
                 (cascading queued downstream dependents and stopping live runtimes), or batch-clear all \
                 interrupted historical missions with clearInterrupted=true without disturbing unrelated \
                 running tasks.",
                super::protocol::object_schema(
                    props(vec![
                        ("missionId", schema::non_empty_string()),
                        ("reason", schema::string()),
                        ("clearInterrupted", schema::boolean()),
                    ]),
                    &[],
                ),
            ));
            tools.push(McpToolDefinition::new(
                "super_agent_propose_workflow",
                "Push an editable multi-step workflow blueprint draft onto the Super Agent Mission Canvas \
                 for the user to inspect, adjust (reassign assistants, edit prompts/dependencies), and launch. \
                 Use when the user asks to plan before running or when a complex fork/join/relay plan benefits \
                 from visual review first.",
                super::protocol::object_schema(
                    props(vec![
                        ("id", schema::string()),
                        ("title", schema::non_empty_string()),
                        ("summary", schema::string()),
                        ("workspacePath", schema::string()),
                        ("projectWorkspaceId", schema::string()),
                        (
                            "steps",
                            json!({
                                "type": "array",
                                "minItems": 1,
                                "items": {
                                    "type": "object",
                                    "properties": {
                                        "id": { "type": "string", "minLength": 1 },
                                        "title": { "type": "string", "minLength": 1 },
                                        "summary": { "type": "string" },
                                        "leadAssistantId": { "type": "string", "minLength": 1 },
                                        "dependsOnStepIds": {
                                            "type": "array",
                                            "items": { "type": "string" }
                                        },
                                        "doneMeans": { "type": "string" },
                                        "readonly": { "type": "boolean" },
                                        "workspacePath": { "type": "string" },
                                        "modelId": { "type": "string" },
                                        "reasoningEffort": { "type": "string" },
                                        "serviceTier": { "type": "string" },
                                        "fastMode": { "type": "boolean" },
                                        "presetId": { "type": "string" },
                                        "targetSessionId": { "type": "string" },
                                        "sessionPolicy": {
                                            "type": "string",
                                            "enum": ["auto", "reuse", "new"]
                                        }
                                    },
                                    "required": ["id", "title", "leadAssistantId"],
                                    "additionalProperties": false
                                }
                            }),
                        ),
                    ]),
                    &["title", "steps"],
                ),
            ));
        }

        if self.background_jobs.is_some() {
            tools.push(McpToolDefinition::new(
                "job_start",
                "Start a detached host-managed background command bound to a Flint session so long \
                 builds, tests, or remote scripts run without blocking chat. On Windows, `command` \
                 executes in Windows PowerShell 5.1 (`powershell.exe -NoProfile -NonInteractive \
                 -Command ...`), so use PowerShell syntax (do not pass raw Bash syntax like \
                 `for ...; do` or `&&` unless explicitly wrapped in `bash -lc`). Returns immediately \
                 with jobId; end your turn so the user can keep chatting freely. Flint automatically \
                 wakes the session on completion when wakeOnComplete is true (default).",
                super::protocol::object_schema(
                    props(vec![
                        ("sessionId", schema::non_empty_string()),
                        ("title", schema::non_empty_string()),
                        ("command", schema::non_empty_string()),
                        ("cwd", schema::string()),
                        ("workspacePath", schema::string()),
                        ("onCompletePrompt", schema::string()),
                        ("wakeOnComplete", schema::boolean()),
                    ]),
                    &["sessionId", "title", "command"],
                ),
            ));
            tools.push(McpToolDefinition::new(
                "job_status",
                "Read live status, exit code, log path, and recent output lines of a detached \
                 background job without interrupting it.",
                super::protocol::object_schema(
                    props(vec![
                        ("jobId", schema::non_empty_string()),
                        ("tailLines", schema::integer(1)),
                    ]),
                    &["jobId"],
                ),
            ));
            tools.push(McpToolDefinition::new(
                "job_list",
                "List detached background jobs for a session or workspace.",
                super::protocol::object_schema(
                    props(vec![
                        ("sessionId", schema::string()),
                        ("includeDismissed", schema::boolean()),
                    ]),
                    &[],
                ),
            ));
            tools.push(McpToolDefinition::new(
                "job_cancel",
                "Terminate a running detached background job and its process tree. Only call \
                 when the user explicitly asks to stop that job.",
                super::protocol::object_schema(
                    props(vec![("jobId", schema::non_empty_string())]),
                    &["jobId"],
                ),
            ));
        }

        if self.fingerprint_browser.is_some() {
            tools.push(McpToolDefinition::new(
                "fingerprint_browser_status",
                "Inspect Flint's managed open-source fingerprint Chromium kernel status, \
                 Slipwing integration state, and currently running isolated browser profiles.",
                super::protocol::object_schema(props(vec![]), &[]),
            ));
            tools.push(McpToolDefinition::new(
                "fingerprint_browser_list_profiles",
                "List isolated fingerprint browser profiles (id, name, seed, platform, brand, \
                 proxy, and running CDP status) so an agent can select an isolated identity.",
                super::protocol::object_schema(props(vec![]), &[]),
            ));
            tools.push(McpToolDefinition::new(
                "fingerprint_browser_launch",
                "Launch an isolated fingerprint Chromium profile in CDP automation mode (returns \
                 cdpUrl and wsEndpoint for Slipwing workflow_connect(cdp=...) or Playwright) or \
                 headed login mode so the user can sign in once with the exact same fingerprint.",
                super::protocol::object_schema(
                    props(vec![
                        ("profileId", schema::string()),
                        ("mode", json!({ "type": "string", "enum": ["cdp", "login"] })),
                        ("headed", schema::boolean()),
                        ("url", schema::string()),
                    ]),
                    &[],
                ),
            ));
            tools.push(McpToolDefinition::new(
                "fingerprint_browser_stop",
                "Stop a running managed fingerprint browser profile instance by profileId.",
                super::protocol::object_schema(
                    props(vec![("profileId", schema::non_empty_string())]),
                    &["profileId"],
                ),
            ));
        }

        tools
    }

    fn call_tool(&self, name: &str, arguments: &Value) -> Result<McpToolCallResult, McpToolError> {
        // Validate on the tool surface itself, not only in `McpServer`, so the
        // CLI fallback rejects the same malformed arguments as MCP clients.
        if let Some(definition) = self.list_tools().into_iter().find(|tool| tool.name == name) {
            super::protocol::validate_against_schema(&definition.input_schema, arguments).map_err(
                |detail| {
                    McpToolError::invalid_params(format!("Invalid arguments for {name}: {detail}"))
                        .with_data(json!({ "tool": name }))
                },
            )?;
        }
        match name {
            "worker_start" => self.call_worker_start(arguments),
            "worker_send" => self.call_worker_send(arguments),
            "worker_list" => self.call_worker_list(arguments),
            "worker_read" => self.call_worker_read(arguments),
            "worker_stop" => self.call_worker_stop(arguments),
            "item_add" => self.call_item_add(arguments),
            "item_show" => self.call_item_show(arguments),
            "item_list" => self.call_item_list(arguments),
            "item_comment" => self.call_item_comment(arguments),
            "item_set" => self.call_item_set(arguments),
            "item_done" => self.call_item_close(arguments, true),
            "item_cancel" => self.call_item_close(arguments, false),
            "new_chat" => self.call_new_chat(arguments),
            "board_post" => self.call_board_post(arguments),
            "memory_search" | "memory_remember" | "memory_forget" => {
                self.call_memory(name, arguments)
            }
            "super_agent_overview"
            | "super_agent_dispatch"
            | "super_agent_reinforce"
            | "super_agent_handoff"
            | "super_agent_chief_search"
            | "super_agent_distill_cooldown"
            | "super_agent_patrol"
            | "super_agent_dismiss_alert"
            | "super_agent_cancel_mission"
            | "super_agent_propose_workflow"
            | "super_agent_list_sessions" => self.call_super_agent(name, arguments),
            "job_start" | "job_status" | "job_list" | "job_cancel" => {
                self.call_background_job(name, arguments)
            }
            "fingerprint_browser_status"
            | "fingerprint_browser_list_profiles"
            | "fingerprint_browser_launch"
            | "fingerprint_browser_stop" => self.call_fingerprint_browser(name, arguments),
            other => Err(McpToolError::not_found(format!("Unknown tool: {other}"))),
        }
    }
}

/// Generate a per-session item request id for idempotent comment retries.
pub fn comment_request_id() -> String {
    new_id("req")
}

/// Timestamp helper shared by fake and production backends.
pub fn timestamp_now() -> String {
    now()
}

/// Error used by backends that do not implement an optional family yet.
pub fn not_available(feature: &str) -> McpToolError {
    McpToolError::new(
        error_code::UNAVAILABLE,
        format!("{feature} is not available in this build"),
    )
}

/// Empty argument object, used by tools with no parameters.
pub fn empty_arguments() -> Value {
    Value::Object(Map::new())
}
