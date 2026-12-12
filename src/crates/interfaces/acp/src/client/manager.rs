pub(super) mod activity;
mod replay;
mod retirement;
use retirement::StopReason as RetireReason;
use std::collections::HashMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::process::Stdio;
use std::sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    Arc,
};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use agent_client_protocol::schema::{
    AgentCapabilities, AuthenticateRequest, CancelNotification, ClientCapabilities,
    CloseSessionRequest, ContentBlock, CreateElicitationRequest, CreateElicitationResponse,
    ElicitationAcceptAction, ElicitationAction, ElicitationScope, EnvVariable, ErrorCode,
    HttpHeader, Implementation, InitializeRequest, LoadSessionResponse, McpServer, McpServerHttp,
    McpServerStdio, NewSessionRequest, NewSessionResponse, PermissionOption, PermissionOptionKind,
    ProtocolVersion, RequestPermissionOutcome, RequestPermissionRequest, RequestPermissionResponse,
    ResumeSessionRequest, ResumeSessionResponse, SelectedPermissionOutcome, SessionConfigOption,
    SessionConfigOptionValue, SessionModelState, SetSessionConfigOptionRequest,
    SetSessionModelRequest, StopReason, ToolCallContent, ToolKind,
};
use agent_client_protocol::{
    ActiveSession, Agent, ByteStreams, Client, ConnectionTo, Error, SessionMessage,
};
use dashmap::mapref::entry::Entry;
use dashmap::DashMap;
use futures::io::{AsyncRead as FuturesAsyncRead, AsyncWrite as FuturesAsyncWrite};
use futures::FutureExt;
use log::{debug, info, warn};
#[cfg(feature = "legacy-tool-registry")]
use openbitfun_agent_tools::ACP_TOOL_PREFIX;
#[cfg(feature = "legacy-tool-registry")]
use openbitfun_core::agentic::tools::registry::get_global_tool_registry;
use openbitfun_core::infrastructure::events::{emit_global_event, BackendEvent};
use openbitfun_core::infrastructure::PathManager;
use openbitfun_core::service::config::ConfigService;
use openbitfun_core::service::remote_ssh::workspace_state::get_remote_workspace_manager;
use openbitfun_core::util::elapsed_ms_u64;
use openbitfun_core::util::errors::{OpenBitFunError, OpenBitFunResult};
use openbitfun_core_types::errors::AiProviderError;
use openbitfun_core_types::SessionExecutionTarget;
use openbitfun_events::ToolEventData;
use openbitfun_services_core::process_tree::ProcessTreeChild;
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::sync::{oneshot, watch, Mutex, OwnedMutexGuard, RwLock};
use tokio_util::compat::{TokioAsyncReadCompatExt, TokioAsyncWriteCompatExt};

use super::antigravity::{self, question, AntigravityCapabilities};
use super::antigravity_auth::{AntigravityAuth, LaunchAccount};
use super::builtin_clients::{
    builtin_acp_client_preset, builtin_client_ids, default_config_for_builtin_client,
    migrate_legacy_builtin_client_configs,
};
use super::config::{
    AcpClientConfig, AcpClientConfigFile, AcpClientInfo, AcpClientPermissionMode,
    AcpClientRequirementProbe, AcpClientStatus, AcpRequirementProbeItem,
    RemoteAcpClientRequirementSnapshot,
};
use super::dsh_profile::{ensure_bundled_profile, ensure_bundled_profile_remote};
use super::execution::{AcpExecutionSnapshot, AcpExecutions};
use super::freehand;
use super::prompt::{AcpCancelHandle, AcpPrompt, PromptError, Steering};
use super::remote_capability_store::RemoteAcpCapabilityStore;
use super::remote_session::{preferred_resume_strategies, AcpRemoteSessionStrategy};
use super::remote_shell::{remote_user_shell_command, render_remote_env_assignments, shell_escape};
use super::requirements::{
    acp_requirement_spec, apply_command_environment, install_npm_cli_package,
    install_remote_npm_cli_package, predownload_npm_adapter, probe_configured_executable,
    probe_npm_adapter, probe_remote_executable, probe_remote_npx_adapter,
    resolve_configured_command,
};
use super::session_options::{
    model_config_id, session_options_from_state, AcpAvailableCommand, AcpSessionContextUsage,
    AcpSessionOptions,
};
pub use super::session_persistence::CreateAcpFlowSessionRecordResponse;
use super::session_persistence::{AcpFlowSessionBinding, AcpSessionPersistence};
use super::snapshot_bridge::AcpTurnSnapshotTracker;
use super::stream::{
    acp_dispatch_to_stream_events_with_tracker, AcpClientStreamEvent, AcpStreamRoundTracker,
    AcpToolCallTracker,
};
use super::tool::AcpAgentTool;
use super::transport::{handle_transport_closed, AcpTransport};

const CONFIG_PATH: &str = "acp_clients";
const CLIENT_STARTUP_TIMEOUT_SECS: u64 = 60;
const CLIENT_STARTUP_TIMEOUT: Duration = Duration::from_secs(CLIENT_STARTUP_TIMEOUT_SECS);
// A full history can span multiple idle timeouts while the agent is still sending updates.
const SESSION_LOAD_TIMEOUT: Duration = Duration::from_secs(10 * 60);
const PERMISSION_TIMEOUT: Duration = Duration::from_secs(600);
const SESSION_CLOSE_TIMEOUT: Duration = Duration::from_secs(5);
const SESSION_RPC_TIMEOUT: Duration = Duration::from_secs(25);
const SESSION_METADATA_DRAIN_QUIET_WINDOW: Duration = Duration::from_millis(250);
const SESSION_METADATA_DRAIN_MAX_DURATION: Duration = Duration::from_secs(2);
const TURN_COMPLETION_DRAIN_QUIET_WINDOW: Duration = Duration::from_millis(250);
const TURN_COMPLETION_DRAIN_MAX_DURATION: Duration = Duration::from_secs(2);
// Antigravity occasionally answers `session/new` without models when its own
// model fetch times out; a fresh creation usually reports them, so retry.
const ANTIGRAVITY_MODEL_RETRY_LIMIT: u32 = 2;
const ANTIGRAVITY_MODEL_RETRY_BACKOFF: Duration = Duration::from_secs(1);
// Retire idle per-session ACP agent processes so switching across chats does not
// accumulate unbounded resident worker trees (e.g. multiple agy.exe pairs).
const IDLE_SESSION_CONNECTION_TTL: Duration = Duration::from_secs(10 * 60);
const IDLE_SESSION_REAPER_INTERVAL: Duration = Duration::from_secs(60);
const MAX_RESIDENT_SESSION_CONNECTIONS: usize = 3;

fn now_epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

type AcpOutgoingStream = Pin<Box<dyn FuturesAsyncWrite + Send>>;
type AcpIncomingStream = Pin<Box<dyn FuturesAsyncRead + Send>>;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubmitAcpPermissionResponseRequest {
    pub permission_id: String,
    pub approve: bool,
    #[serde(default)]
    pub option_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AcpClientPermissionResponse {
    pub permission_id: String,
    pub resolved: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SetAcpSessionModelRequest {
    pub client_id: String,
    pub session_id: String,
    /// Workspace identity; authoritative when present.
    #[serde(default)]
    pub workspace_id: Option<String>,
    #[serde(default)]
    pub workspace_path: Option<String>,
    #[serde(default)]
    pub remote_connection_id: Option<String>,
    #[serde(default)]
    pub remote_ssh_host: Option<String>,
    #[serde(default)]
    pub expected_model_id: Option<String>,
    pub model_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SetAcpSessionConfigOptionRequest {
    pub client_id: String,
    pub session_id: String,
    /// Workspace identity; authoritative when present.
    #[serde(default)]
    pub workspace_id: Option<String>,
    #[serde(default)]
    pub workspace_path: Option<String>,
    #[serde(default)]
    pub remote_connection_id: Option<String>,
    #[serde(default)]
    pub remote_ssh_host: Option<String>,
    /// Reject a delayed reasoning write if the agent has since changed models.
    #[serde(default)]
    pub expected_model_id: Option<String>,
    pub config_id: String,
    pub value: AcpSessionConfigValue,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(
    tag = "type",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
pub enum AcpSessionConfigValue {
    Select { value: String },
    Boolean { value: bool },
}

impl AcpSessionConfigValue {
    fn into_protocol_value(self) -> SessionConfigOptionValue {
        match self {
            Self::Select { value } => SessionConfigOptionValue::value_id(value),
            Self::Boolean { value } => SessionConfigOptionValue::boolean(value),
        }
    }
}

pub(super) fn is_reasoning_config_id(id: &str) -> bool {
    matches!(id.to_ascii_lowercase().replace(['-', '_'], "").as_str(), "thoughtlevel" | "reasoningeffort" | "thinking")
}

/// Per-session overrides applied when launching an ACP harness client
/// (e.g. from an Assistant workspace's `harness_profile_dir` and `harness_model_id`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AcpSessionLaunchOverrides {
    pub profile_dir: Option<String>,
    pub model_id: Option<String>,
    pub reasoning_preset: Option<String>,
    pub fast_mode: Option<bool>,
}

impl AcpSessionLaunchOverrides {
    pub fn normalized(self) -> Self {
        Self {
            profile_dir: self
                .profile_dir
                .as_deref()
                .map(str::trim)
                .filter(|v| !v.is_empty())
                .map(ToOwned::to_owned),
            model_id: self
                .model_id
                .as_deref()
                .map(str::trim)
                .filter(|v| !v.is_empty())
                .map(ToOwned::to_owned),
            reasoning_preset: self
                .reasoning_preset
                .as_deref()
                .map(str::trim)
                .filter(|v| !v.is_empty())
                .map(ToOwned::to_owned),
            fast_mode: self.fast_mode,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.profile_dir.is_none()
            && self.model_id.is_none()
            && self.reasoning_preset.is_none()
            && self.fast_mode.is_none()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AcpExtraStdioMcpServer {
    pub name: String,
    pub command: PathBuf,
    pub args: Vec<String>,
    pub env: Vec<(String, String)>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AcpExtraHttpMcpServer {
    pub name: String,
    pub url: String,
    pub headers: Vec<(String, String)>,
}

pub type WorkspaceHttpMcpResolver = Arc<dyn Fn(&Path) -> Vec<AcpExtraHttpMcpServer> + Send + Sync>;

pub struct AcpClientService {
    executions: AcpExecutions,
    turn_writes: DashMap<String, Arc<Mutex<()>>>,
    required_restores: DashMap<String, String>,
    config_service: Arc<ConfigService>,
    antigravity_auth: Arc<AntigravityAuth>,
    session_persistence: AcpSessionPersistence,
    remote_capability_store: RemoteAcpCapabilityStore,
    clients: Arc<DashMap<String, Arc<AcpClientConnection>>>,
    pending_permissions: DashMap<String, PendingPermission>,
    session_permission_modes: DashMap<String, AcpClientPermissionMode>,
    openbitfun_session_permission_modes: DashMap<String, AcpClientPermissionMode>,
    openbitfun_to_remote_session_id: DashMap<String, String>,
    session_launch_overrides: DashMap<String, AcpSessionLaunchOverrides>,
    session_model_fallback_allowed: DashMap<String, ()>,
    session_antigravity_account_ids: DashMap<String, String>,
    extra_mcp_servers: RwLock<Vec<AcpExtraStdioMcpServer>>,
    workspace_http_mcp_resolver: RwLock<Option<WorkspaceHttpMcpResolver>>,
    model_catalog_cache_path: PathBuf,
    freehand_sessions_root: PathBuf,
    idle_reap_gate: Mutex<()>,
    idle_reaper_shutdown: std::sync::Mutex<Option<oneshot::Sender<()>>>,
}

impl Drop for AcpClientService {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.idle_reaper_shutdown.lock() {
            if let Some(tx) = guard.take() {
                let _ = tx.send(());
            }
        }
    }
}

struct PendingPermission {
    sender: oneshot::Sender<RequestPermissionResponse>,
    options: Vec<PermissionOption>,
}

struct AcpClientConnection {
    activity: Arc<activity::ConnectionActivity>,
    diagnostics: Arc<retirement::Instance>,
    detached_after_stop: AtomicBool,
    last_used_epoch_ms: AtomicU64,
    id: String,
    client_id: String,
    config: AcpClientConfig,
    status: Arc<RwLock<AcpClientStatus>>,
    connection: RwLock<Option<ConnectionTo<Agent>>>,
    startup_timeout: Duration,
    agent_capabilities: RwLock<Option<AgentCapabilities>>,
    extension_steering: std::sync::OnceLock<bool>,
    antigravity: bool,
    antigravity_account_id: std::sync::OnceLock<String>,
    antigravity_capabilities: std::sync::OnceLock<AntigravityCapabilities>,
    questions: DashMap<String, question::QuestionRoute>,
    remote_connection_id: Option<String>,
    sessions: DashMap<String, AcpSessionHandle>,
    cancel_handles: DashMap<String, AcpCancelHandle>,
    shutdown_tx: Mutex<Option<oneshot::Sender<()>>>,
    child: Mutex<Option<ProcessTreeChild>>,
}

struct AcpRemoteSession {
    activity_scope: Option<activity::Attachment>,
    metadata: watch::Sender<Option<AcpSessionOptions>>,
    active: Option<ActiveSession<'static, Agent>>,
    bound_cwd: Option<PathBuf>,
    models: Option<SessionModelState>,
    config_options: Vec<SessionConfigOption>,
    context_usage: Option<AcpSessionContextUsage>,
    available_commands: Vec<AcpAvailableCommand>,
    antigravity_capabilities: Option<AntigravityCapabilities>,
    antigravity_skills: Option<Vec<String>>,
    is_omp: bool,
    is_antigravity: bool,
    thought_ack_pending: bool,
    stop_requested: watch::Sender<()>,
}

#[derive(Clone)]
struct ResolvedClientSession {
    client: Arc<AcpClientConnection>,
    cwd: PathBuf,
    session_key: String,
    session: AcpSessionHandle,
}

struct StartClientConfig {
    remote_connection_id: Option<String>,
    config: AcpClientConfig,
    auth_account: Option<LaunchAccount>,
    resolved_account_id: Option<String>,
}

/// Ensures any claimed startup connection (and its spawned child process / RPC task)
/// is immediately retired if startup returns an error or is cancelled/dropped mid-flight.
struct StartupCleanupGuard {
    service: Arc<AcpClientService>,
    connection: Arc<AcpClientConnection>,
    connect_task: Option<tokio::task::AbortHandle>,
    armed: bool,
}

impl StartupCleanupGuard {
    fn new(service: Arc<AcpClientService>, connection: Arc<AcpClientConnection>) -> Self {
        Self {
            service,
            connection,
            connect_task: None,
            armed: true,
        }
    }

    fn attach_connect_task(&mut self, handle: tokio::task::AbortHandle) {
        self.connect_task = Some(handle);
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for StartupCleanupGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        if let Some(handle) = self.connect_task.take() {
            handle.abort();
        }
        self.connection
            .detached_after_stop
            .store(true, Ordering::Release);
        self.service
            .clients
            .remove_if(&self.connection.id, |_, current| {
                Arc::ptr_eq(current, &self.connection)
            });
        let service = self.service.clone();
        let connection = self.connection.clone();
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                service
                    .stop_connection_instance(&connection, RetireReason::StartupCancelled)
                    .await;
            });
        }
    }
}

impl AcpRemoteSession {
    fn new(metadata: watch::Sender<Option<AcpSessionOptions>>) -> Self {
        Self {
            metadata,
            active: None,
            bound_cwd: None,
            activity_scope: None,
            stop_requested: watch::channel(()).0,
            models: None,
            config_options: Vec::new(),
            context_usage: None,
            available_commands: Vec::new(),
            antigravity_capabilities: None,
            antigravity_skills: None,
            is_omp: false,
            is_antigravity: false,
            thought_ack_pending: false,
        }
    }
}

// The protocol receiver has exactly one owner at a time. Metadata observers
// never take that receiver from a running prompt. An uninitialized observer
// waits for either its first published snapshot or the initialization lock.
#[derive(Clone)]
struct AcpSessionHandle {
    protocol: Arc<Mutex<AcpRemoteSession>>,
    metadata: watch::Receiver<Option<AcpSessionOptions>>,
    released: Arc<AtomicBool>,
}

enum AcpMetadataRead {
    Snapshot(AcpSessionOptions),
    Protocol(OwnedMutexGuard<AcpRemoteSession>),
}

impl AcpSessionHandle {
    fn new() -> Self {
        let (sender, metadata) = watch::channel(None);
        Self {
            protocol: Arc::new(Mutex::new(AcpRemoteSession::new(sender))),
            metadata,
            released: Arc::new(AtomicBool::new(false)),
        }
    }

    async fn metadata_or_lock(&self) -> AcpMetadataRead {
        if let Ok(session) = self.protocol.clone().try_lock_owned() {
            return AcpMetadataRead::Protocol(session);
        }
        let mut metadata = self.metadata.clone();
        loop {
            if let Some(snapshot) = metadata.borrow_and_update().clone() {
                return AcpMetadataRead::Snapshot(snapshot);
            }
            tokio::select! {
                session = self.protocol.clone().lock_owned() => return AcpMetadataRead::Protocol(session),
                changed = metadata.changed() => {
                    // The sender is retained by this handle's protocol state.
                    changed.expect("ACP session owns its metadata sender");
                }
            }
        }
    }
}

impl AcpRemoteSession {
    fn detach(&mut self) {
        self.active = None;
        self.bound_cwd = None;
        self.activity_scope = None;
    }

    fn model_options(&self) -> AcpSessionOptions {
        // Antigravity and OMP publish their model and effort IDs as config options.
        let models = self.models.as_ref().filter(|_| {
            !(self.is_antigravity || self.is_omp) || model_config_id(&self.config_options).is_none()
        });
        let mut options = session_options_from_state(models, &self.config_options, self.context_usage.as_ref());
        if self.is_omp {
            super::omp::normalize_options(&mut options);
        }
        options
    }

    fn metadata_snapshot(&self) -> AcpSessionOptions {
        let mut options = self.model_options();
        options.available_commands = Some(self.available_commands.clone());
        options.antigravity_capabilities = self.antigravity_capabilities;
        if self.antigravity_capabilities.is_some() {
            options.antigravity_skill_roots = Some(antigravity::skill_roots().map(str::to_owned));
            options
                .antigravity_skills
                .clone_from(&self.antigravity_skills);
        }
        options.selection_unconfirmed = self.thought_ack_pending;
        options.agent_disconnected = self.active.is_none();
        options
    }

    fn publish_metadata(&self) -> AcpSessionOptions {
        let options = self.metadata_snapshot();
        self.metadata.send_replace(Some(options.clone()));
        options
    }

    fn require_current_model(&self, expected: Option<&str>) -> OpenBitFunResult<()> {
        if expected.is_some_and(|id| self.model_options().current_model_id.as_deref() != Some(id)) {
            return Err(OpenBitFunError::validation("ACP model changed before applying session option"));
        }
        Ok(())
    }

    async fn apply_initial_thought(&mut self, preset: &str) -> OpenBitFunResult<()> {
        let options = self.model_options();
        let control = options.config_options.iter().find(|opt| {
            is_thought_control(opt) && advertises_value(opt, preset)
        }).ok_or_else(|| OpenBitFunError::validation(format!("ACP model does not advertise reasoning value '{preset}'")))?;
        let id = &control.id;
        let active = self.active.as_ref().ok_or_else(|| OpenBitFunError::service("ACP session was not initialized"))?;
        let response = tokio::time::timeout(SESSION_RPC_TIMEOUT, active.connection().send_request(
            SetSessionConfigOptionRequest::new(active.session_id().to_string(), id.clone(),
                SessionConfigOptionValue::value_id(preset.to_owned()))).block_task())
            .await.map_err(|_| OpenBitFunError::Timeout("ACP initial thought level timed out".into()))?
            .map_err(protocol_error)?;
        self.accept_config_response(response.config_options, Some((id, preset))).await
    }

    /// An unsuccessful setter is not a new source of truth for observers, the
    /// next prompt, or launch preferences hydrated after a restart.
    async fn accept_config_response(
        &mut self,
        config: Vec<SessionConfigOption>,
        thought: Option<(&str, &str)>,
    ) -> OpenBitFunResult<()> {
        if let Some((id, preset)) = thought {
            let ack = session_options_from_state(None, &config, None);
            require_thought_ack(&ack, id, preset)?;
            let before = self.model_options().current_model_id;
            if ack.current_model_id.as_ref().is_some_and(|model| Some(model) != before.as_ref())
                || (model_config_id(&self.config_options).is_some() && ack.current_model_id != before)
            {
                return Err(OpenBitFunError::validation("ACP model changed during reasoning update"));
            }
            self.config_options = config;
            // A notification can arrive before the RPC reply is processed. Re-check the
            // resulting raw state; OMP projects "default" for display, not confirmation.
            drain_pending_session_metadata_updates(self, false).await?;
            self.require_current_model(before.as_deref())?;
            let raw = session_options_from_state(None, &self.config_options, None);
            require_thought_ack(&raw, id, preset)?;
        } else {
            self.config_options = config;
        }
        Ok(())
    }

    fn check_advertised_model(&self, model_id: &str) -> OpenBitFunResult<()> {
        let strict_catalog = self.is_antigravity || self.is_omp;
        let options = strict_catalog.then(|| self.model_options());
        if options.as_ref().is_some_and(|options| {
            !options.available_models.is_empty()
                && !options
                    .available_models
                    .iter()
                    .any(|model| model.id == model_id)
        }) {
            let label = if self.is_omp { "OMP" } else { "Antigravity" };
            return Err(OpenBitFunError::validation(format!(
                "{label} does not advertise model ID '{model_id}' for this session"
            )));
        }
        Ok(())
    }

    async fn apply_model(&mut self, model_id: &str) -> OpenBitFunResult<()> {
        self.check_advertised_model(model_id)?;
        let strict_catalog = self.is_antigravity || self.is_omp;
        let options = strict_catalog.then(|| self.model_options());
        let active = self
            .active
            .as_ref()
            .ok_or_else(|| OpenBitFunError::service("ACP session was not initialized"))?;
        let session_id = active.session_id().to_string();
        let connection = active.connection();
        let mut legacy_error = None;
        if let Some(models) = self.models.as_mut().filter(|_| {
            options
                .as_ref()
                .is_none_or(|options| options.model_config_id.is_none())
        }) {
            match tokio::time::timeout(
                SESSION_RPC_TIMEOUT,
                connection
                    .send_request(SetSessionModelRequest::new(
                        session_id.clone(),
                        model_id.to_owned(),
                    ))
                    .block_task(),
            )
            .await
            .map_err(|_| {
                OpenBitFunError::Timeout(format!(
                    "ACP session/set_model timed out after {}s",
                    SESSION_RPC_TIMEOUT.as_secs()
                ))
            })
            .and_then(|res| res.map_err(protocol_error))
            {
                Ok(_) => {
                    models.current_model_id = model_id.to_owned().into();
                    return Ok(());
                }
                Err(error) => legacy_error = Some(error),
            }
        }
        if let Some(config_id) = model_config_id(&self.config_options) {
            let response = tokio::time::timeout(
                SESSION_RPC_TIMEOUT,
                connection
                    .send_request(SetSessionConfigOptionRequest::new(
                        session_id,
                        config_id,
                        SessionConfigOptionValue::value_id(model_id.to_owned()),
                    ))
                    .block_task(),
            )
            .await
            .map_err(|_| {
                OpenBitFunError::Timeout(format!(
                    "ACP session/set_config_option timed out after {}s",
                    SESSION_RPC_TIMEOUT.as_secs()
                ))
            })?
            .map_err(protocol_error)?;
            {
                let confirmed = session_options_from_state(None, &response.config_options, None);
                if confirmed.current_model_id.as_deref() != Some(model_id) {
                    let label = if self.is_omp { "OMP" } else if self.is_antigravity { "Antigravity" } else { "ACP agent" };
                    return Err(OpenBitFunError::service(format!(
                        "{label} did not confirm model '{model_id}' (reported: {:?})",
                        confirmed.current_model_id
                    )));
                }
            }
            self.config_options = response.config_options;
            return Ok(());
        }
        Err(legacy_error.unwrap_or_else(|| {
            OpenBitFunError::NotFound("ACP session does not expose selectable models".to_string())
        }))
    }
}

impl AcpClientService {
    pub fn new(
        config_service: Arc<ConfigService>,
        path_manager: Arc<PathManager>,
    ) -> OpenBitFunResult<Arc<Self>> {
        let service = Arc::new(Self {
            executions: AcpExecutions::default(),
            turn_writes: DashMap::new(),
            required_restores: DashMap::new(),
            config_service,
            antigravity_auth: Arc::new(AntigravityAuth::new(&path_manager.user_data_dir())),
            session_persistence: AcpSessionPersistence::new(path_manager.clone())?,
            remote_capability_store: RemoteAcpCapabilityStore::new(
                path_manager
                    .user_data_dir()
                    .join("ssh_acp_capabilities.json"),
            ),
            clients: Arc::default(),
            pending_permissions: DashMap::new(),
            session_permission_modes: DashMap::new(),
            openbitfun_session_permission_modes: DashMap::new(),
            openbitfun_to_remote_session_id: DashMap::new(),
            session_launch_overrides: DashMap::new(),
            session_model_fallback_allowed: DashMap::new(),
            session_antigravity_account_ids: DashMap::new(),
            extra_mcp_servers: RwLock::new(Vec::new()),
            workspace_http_mcp_resolver: RwLock::new(None),
            model_catalog_cache_path: path_manager
                .user_data_dir()
                .join("acp_model_catalog_cache.json"),
            freehand_sessions_root: path_manager
                .user_data_dir()
                .join("freehand")
                .join("sessions"),
            idle_reap_gate: Mutex::new(()),
            idle_reaper_shutdown: std::sync::Mutex::new(None),
        });
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let (shutdown_tx, mut shutdown_rx) = oneshot::channel();
            if let Ok(mut guard) = service.idle_reaper_shutdown.lock() {
                *guard = Some(shutdown_tx);
            }
            let weak = Arc::downgrade(&service);
            handle.spawn(async move {
                let mut interval = tokio::time::interval(IDLE_SESSION_REAPER_INTERVAL);
                interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                interval.tick().await;
                loop {
                    tokio::select! {
                        _ = &mut shutdown_rx => break,
                        _ = interval.tick() => {}
                    }
                    let Some(service) = weak.upgrade() else {
                        break;
                    };
                    service
                        .reap_idle_session_connections(
                            None,
                            MAX_RESIDENT_SESSION_CONNECTIONS,
                            IDLE_SESSION_CONNECTION_TTL,
                        )
                        .await;
                }
            });
        }
        Ok(service)
    }

    pub async fn set_extra_stdio_mcp_servers(&self, servers: Vec<AcpExtraStdioMcpServer>) {
        *self.extra_mcp_servers.write().await = servers;
    }

    pub async fn set_workspace_http_mcp_resolver(&self, resolver: WorkspaceHttpMcpResolver) {
        *self.workspace_http_mcp_resolver.write().await = Some(resolver);
    }

    pub async fn antigravity_auth(
        &self,
    ) -> Result<(&Arc<AntigravityAuth>, AcpClientConfig), String> {
        let config = self
            .load_config_file()
            .await
            .map_err(|error| error.to_string())?;
        let config = resolve_config_for_client(&config, antigravity::ID, None)
            .ok_or_else(|| "antigravity.cli_missing".to_owned())?;
        Ok((&self.antigravity_auth, config))
    }

    pub fn configure_execution_journal(
        &self,
        journal: Arc<dyn super::execution::AcpProjectionJournal>,
    ) -> Result<(), String> {
        self.executions.configure_journal(journal)
    }

    /// Serializes history writes of one session. Lock order is the session
    /// protocol lock, then this gate, then the execution table; nothing holding
    /// this gate waits for the protocol lock.
    fn turn_gate(&self, session: &str) -> Arc<Mutex<()>> {
        self.turn_writes
            .entry(session.to_owned())
            .or_default()
            .clone()
    }

    pub async fn session_has_prior_turns(
        &self,
        session_storage_path: &Path,
        openbitfun_session_id: &str,
    ) -> bool {
        self.session_persistence
            .manager
            .load_session_metadata(session_storage_path, openbitfun_session_id)
            .await
            .ok()
            .flatten()
            .is_some_and(|meta| meta.turn_count > 0 || meta.message_count > 0)
    }

    pub async fn build_pending_history_seed_context(
        &self,
        session_storage_path: &Path,
        openbitfun_session_id: &str,
    ) -> OpenBitFunResult<Option<String>> {
        self.session_persistence
            .build_pending_history_seed_context(session_storage_path, openbitfun_session_id)
            .await
    }

    pub async fn mark_seed_history_context_pending(
        &self,
        session_storage_path: &Path,
        openbitfun_session_id: &str,
    ) -> OpenBitFunResult<()> {
        self.session_persistence
            .mark_seed_history_context_pending(session_storage_path, openbitfun_session_id)
            .await
    }

    pub async fn clear_seed_history_context_pending(
        &self,
        session_storage_path: &Path,
        openbitfun_session_id: &str,
    ) -> OpenBitFunResult<()> {
        self.session_persistence
            .clear_seed_history_context_pending(session_storage_path, openbitfun_session_id)
            .await
    }

    pub fn was_prompt_submitted(&self, session: &str) -> bool {
        self.executions.was_prompt_submitted(session)
    }

    pub async fn admit_dialog_turn(
        &self,
        session: &str,
        turn: &str,
        client: &str,
        input: &str,
        original_input: &str,
        metadata: Option<serde_json::Value>,
        storage: Option<&Path>,
    ) -> Result<Option<serde_json::Value>, String> {
        let gate = self.turn_gate(session);
        let _write = gate.lock().await;
        if self
            .executions
            .already_admitted(session, turn, client, input, original_input)?
        {
            if let Some(path) = storage {
                self.checkpoint_completed_turn(path, session)
                    .await
                    .map_err(|e| e.to_string())?;
            }
            return Ok(None);
        }
        let journal = self.executions.journal()?;
        let transcript = if let Some(path) = storage {
            self.recover_dialog_turn(path, session, &*journal)
                .await
                .map_err(|e| e.to_string())?;
            if self.executions.is_running(session) {
                return self
                    .executions
                    .admit(session, turn, client, input, original_input, None);
            }
            let Some(data) = self
                .session_persistence
                .prepare_dialog_turn(path, session, turn, client, input, original_input, metadata)
                .await
                .map_err(|e| e.to_string())?
            else {
                return Ok(None);
            };
            Some(data)
        } else {
            None
        };
        self.executions
            .admit(session, turn, client, input, original_input, transcript)
    }

    pub async fn finish_dialog_turn(
        &self,
        session: &str,
        storage: Option<&Path>,
        name: &str,
        payload: &mut serde_json::Value,
    ) -> OpenBitFunResult<()> {
        let gate = self.turn_gate(session);
        let _write = gate.lock().await;
        self.executions
            .record(name, payload)
            .map_err(OpenBitFunError::service)?;
        if let Some(path) = storage {
            if let Err(error) = self.checkpoint_completed_turn(path, session).await {
                // The journal owns the observed outcome until the history write can be retried.
                // Publish that outcome with the storage error so a view can settle the turn.
                log::error!("Failed to save ACP turn history: session_id={session} error={error}");
                self.executions.finish_turn(session, false);
                payload["acpHistorySaveError"] = error.to_string().into();
            }
        } else {
            self.executions.finish_turn(session, true);
        }
        Ok(())
    }

    pub async fn recover_stored_dialog_turn(
        &self,
        path: &Path,
        session: &str,
    ) -> OpenBitFunResult<()> {
        let gate = self.turn_gate(session);
        let _write = gate.lock().await;
        let journal = self
            .executions
            .journal()
            .map_err(OpenBitFunError::service)?;
        self.recover_dialog_turn(path, session, &*journal).await
    }

    // The caller holds the session write gate. No protocol I/O takes place here.
    async fn checkpoint_completed_turn(
        &self,
        path: &Path,
        session: &str,
    ) -> OpenBitFunResult<bool> {
        let Some((mut data, pending)) = self.executions.completed_transcript(session) else {
            return Ok(false);
        };
        if pending {
            self.session_persistence
                .place_pending_turn(path, &mut data)
                .await?;
        } else {
            self.session_persistence
                .commit_dialog_turn(path, &data)
                .await?;
        }
        self.executions.finish_turn(session, true);
        Ok(true)
    }

    async fn recover_dialog_turn(
        &self,
        path: &Path,
        session: &str,
        journal: &dyn super::execution::AcpProjectionJournal,
    ) -> OpenBitFunResult<()> {
        use openbitfun_core::service::session::TurnStatus;
        if self.checkpoint_completed_turn(path, session).await? {
            return Ok(());
        }
        if self.executions.is_running(session) {
            return Ok(());
        }
        let store = &self.session_persistence.manager;
        let Some(record) = store.load_session_metadata(path, session).await? else {
            return Ok(());
        };
        if let Some(pending) = record
            .custom_metadata
            .as_ref()
            .and_then(|v| v.get(super::session_persistence::PENDING_TURN_KEY))
        {
            let mut data: openbitfun_core::service::session::DialogTurnData =
                serde_json::from_value(pending.clone())?;
            // The original agent cannot have received this prompt: its storage
            // position and receipt are committed before session/prompt is issued.
            let terminal = journal
                .pending_checkpoint(session)
                .into_iter()
                .rev()
                .find(|event| {
                    event.turn_id() == Some(&data.turn_id)
                        && matches!(
                            event,
                            openbitfun_events::AgenticEvent::DialogTurnFailed { .. }
                                | openbitfun_events::AgenticEvent::DialogTurnCancelled { .. }
                        )
                })
                .unwrap_or_else(|| openbitfun_events::AgenticEvent::DialogTurnFailed {
                    session_id: session.into(),
                    turn_id: data.turn_id.clone(),
                    error: "Session recovery was interrupted before the ACP prompt was sent."
                        .into(),
                    error_category: None,
                    error_detail: None,
                });
            super::transcript::apply_event(&mut data, &terminal, super::transcript::now_ms());
            self.session_persistence
                .place_pending_turn(path, &mut data)
                .await?;
            journal.checkpoint_saved(session);
            return Ok(());
        }
        let first = record
            .custom_metadata
            .as_ref()
            .and_then(|v| v.get("acpRuntimeFromTurn"))
            .and_then(serde_json::Value::as_u64);
        let Some(last) = record.last_turn else {
            return Ok(());
        };
        let owned = first.is_some_and(|from| last.turn_index as u64 >= from);
        // A completed legacy turn is already durable. Its admission path will
        // recognize the existing turn and avoid creating another record.
        if !owned && last.status != TurnStatus::InProgress {
            return Ok(());
        }
        if last.status != TurnStatus::InProgress {
            // A previous host may have exited between the history commit and the journal acknowledgement.
            if !self.executions.has_session(session) {
                journal.checkpoint_saved(session);
            }
            return Ok(());
        }
        let Some(mut data) = store
            .load_dialog_turn(path, session, last.turn_index)
            .await?
        else {
            return Ok(());
        };
        let time = super::transcript::now_ms();
        let events = journal.pending_checkpoint(session);
        if !owned
            && data.model_rounds.is_empty()
            && !events
                .iter()
                .any(|event| event.turn_id() == Some(last.turn_id.as_str()))
        {
            // Legacy hosts persisted the optimistic input before sending it.
            // Keep that record reusable when no output has been observed.
            return Ok(());
        }
        if owned {
            for event in events
                .iter()
                .filter(|e| e.turn_id() == Some(last.turn_id.as_str()))
            {
                super::transcript::apply_event(&mut data, event, time);
            }
        } else if !events.is_empty() {
            // Older views checkpointed a prefix of the same journal. Replay
            // onto an empty transcript first so that prefix is never doubled.
            let mut replayed = data.clone();
            replayed.model_rounds.clear();
            for event in events
                .iter()
                .filter(|e| e.turn_id() == Some(last.turn_id.as_str()))
            {
                super::transcript::apply_event(&mut replayed, event, time);
            }
            let mut merged = data.clone();
            if replay::merge_rounds(&mut merged, &replayed.model_rounds) {
                data = merged;
            }
            if let Some(terminal) = events.iter().rev().find(|e| {
                e.turn_id() == Some(last.turn_id.as_str())
                    && matches!(
                        e,
                        openbitfun_events::AgenticEvent::DialogTurnCompleted { .. }
                            | openbitfun_events::AgenticEvent::DialogTurnCancelled { .. }
                            | openbitfun_events::AgenticEvent::DialogTurnFailed { .. }
                    )
            }) {
                super::transcript::apply_event(&mut data, terminal, time);
            }
        }
        if data.status == TurnStatus::InProgress {
            super::transcript::mark_interrupted_by_restart(&mut data, time);
        }
        self.session_persistence
            .commit_dialog_turn(path, &data)
            .await?;
        journal.checkpoint_saved(session);
        Ok(())
    }

    pub fn record_dialog_event(
        &self,
        name: &str,
        payload: &mut serde_json::Value,
    ) -> Result<(), String> {
        self.executions.record(name, payload)
    }

    /// Try a short, synchronous maintenance commit without racing admission,
    /// recovery or checkpoint of the same turn. Do not call protocol APIs
    /// inside `commit`. Contention means defer, not cancel or wait.
    pub fn while_history_turn_inactive<T>(
        &self,
        session: &str,
        turn: &str,
        commit: impl FnOnce() -> T,
    ) -> Option<T> {
        let slot = self.turn_writes.try_entry(session.to_owned())?;
        let _gate = match &slot {
            dashmap::mapref::entry::Entry::Occupied(entry) => Some(entry.get().try_lock().ok()?),
            // Reserve the vacant slot without retaining a gate for every cold read.
            dashmap::mapref::entry::Entry::Vacant(_) => None,
        };
        (!self.executions.owns_history_turn(session, turn)).then(commit)
    }

    pub fn execution_snapshot(&self, session: &str) -> Option<AcpExecutionSnapshot> {
        self.executions.snapshot(session)
    }

    pub fn register_session_launch_overrides(
        &self,
        openbitfun_session_id: &str,
        overrides: AcpSessionLaunchOverrides,
    ) {
        let normalized = overrides.normalized();
        if normalized.is_empty() {
            return;
        }
        self.session_launch_overrides
            .insert(openbitfun_session_id.to_string(), normalized);
    }

    /// Seeds launch overrides from workspace defaults without overwriting an
    /// explicit session-scoped selection (such as a model chosen on an ACP draft).
    pub fn register_session_launch_overrides_default(
        &self,
        openbitfun_session_id: &str,
        defaults: AcpSessionLaunchOverrides,
    ) {
        let defaults = defaults.normalized();
        if defaults.is_empty() {
            return;
        }
        self.session_launch_overrides
            .entry(openbitfun_session_id.to_string())
            .and_modify(|existing| {
                if existing.profile_dir.is_none() {
                    existing.profile_dir = defaults.profile_dir.clone();
                }
                if existing.model_id.is_none() {
                    existing.model_id = defaults.model_id.clone();
                }
                if existing.reasoning_preset.is_none() && existing.model_id == defaults.model_id {
                    existing.reasoning_preset = defaults.reasoning_preset.clone();
                }
                if existing.fast_mode.is_none() {
                    existing.fast_mode = defaults.fast_mode;
                }
            })
            .or_insert(defaults);
    }

    fn update_session_launch_preferences(
        &self,
        openbitfun_session_id: &str,
        model_id: Option<String>,
        reasoning_preset: Option<String>,
    ) {
        let model_id = model_id
            .as_deref()
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .map(ToOwned::to_owned);
        let reasoning_preset = reasoning_preset
            .as_deref()
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .map(ToOwned::to_owned);
        if model_id.is_none() && reasoning_preset.is_none() {
            return;
        }
        self.session_launch_overrides
            .entry(openbitfun_session_id.to_string())
            .and_modify(|existing| {
                if let Some(model) = &model_id {
                    existing.model_id = Some(model.clone());
                    existing.reasoning_preset.clone_from(&reasoning_preset);
                }
                if let Some(preset) = &reasoning_preset {
                    existing.reasoning_preset = Some(preset.clone());
                }
            })
            .or_insert_with(|| AcpSessionLaunchOverrides {
                profile_dir: None,
                model_id,
                reasoning_preset,
                fast_mode: None,
            });
    }

    fn has_custom_profile_dir(&self, openbitfun_session_id: &str) -> bool {
        self.session_launch_overrides
            .get(openbitfun_session_id)
            .and_then(|entry| entry.profile_dir.clone())
            .is_some_and(|dir| !dir.trim().is_empty())
    }

    /// Retire all idle local Antigravity connections running under a different
    /// account after the user switches the active Antigravity account. Sessions
    /// actively streaming a turn are left untouched and will rebind cleanly
    /// before their next turn.
    pub async fn handle_antigravity_account_switched(&self, target_account_id: &str) -> Vec<String> {
        let target_account_id = target_account_id.trim();
        if target_account_id.is_empty() {
            return Vec::new();
        }
        self.session_antigravity_account_ids.clear();

        let candidates = self
            .clients
            .iter()
            .filter(|entry| {
                let client = entry.value();
                client.antigravity
                    && client.remote_connection_id.is_none()
                    && client
                        .antigravity_account_id
                        .get()
                        .map(String::as_str)
                        .is_some_and(|running| running != target_account_id)
            })
            .map(|entry| entry.value().clone())
            .collect::<Vec<_>>();

        let mut retired_sessions = Vec::new();
        for client in candidates {
            let Some(session_id) =
                openbitfun_session_id_from_connection_id(&client.id, &client.client_id)
                    .map(ToOwned::to_owned)
            else {
                continue;
            };
            if self.has_custom_profile_dir(&session_id) {
                continue;
            }
            if self.executions.is_running(&session_id) {
                info!(
                    "Deferring Antigravity hot-switch for active streaming session: {}",
                    client.diagnostics
                );
                continue;
            }
            let (live_model, live_thought) = snapshot_live_session_model_and_thought(&client);
            self.session_model_fallback_allowed
                .insert(session_id.clone(), ());
            self.update_session_launch_preferences(&session_id, live_model, live_thought);
            client.detached_after_stop.store(true, Ordering::Release);
            self.stop_connection_instance(&client, RetireReason::AccountSwitch)
                .await;
            self.openbitfun_to_remote_session_id.remove(&session_id);
            self.forget_session_recovery(&session_id);
            retired_sessions.push(session_id);
        }
        retired_sessions
    }

    /// Ensure a local Antigravity session matches the currently selected global
    /// Antigravity account. When the account has changed since the session last
    /// ran, retires any stale connection, preserves the chosen model/thought
    /// level, detaches the old account's remote session ID, and marks prior
    /// history seeding pending so the next prompt continues seamlessly.
    pub async fn prepare_antigravity_account_switch_if_needed(
        &self,
        client_id: &str,
        openbitfun_session_id: &str,
        remote_connection_id: Option<&str>,
        session_storage_path: Option<&Path>,
    ) -> OpenBitFunResult<bool> {
        let is_remote = remote_connection_id
            .map(str::trim)
            .is_some_and(|value| !value.is_empty());
        if is_remote || client_id != antigravity::ID {
            return Ok(false);
        }

        let gate = self.turn_gate(openbitfun_session_id);
        let _write = gate.lock().await;

        if self.executions.is_running(openbitfun_session_id)
            || self.has_custom_profile_dir(openbitfun_session_id)
        {
            return Ok(false);
        }

        let Ok(config_file) = self.load_config_file().await else {
            return Ok(false);
        };
        let Some(config) = resolve_config_for_client(&config_file, client_id, None) else {
            return Ok(false);
        };
        let Ok(active_account_id) = self.antigravity_auth.active_account_id(&config).await else {
            return Ok(false);
        };

        let record = match session_storage_path {
            Some(path) => self
                .session_persistence
                .manager
                .load_session_metadata(path, openbitfun_session_id)
                .await?,
            None => None,
        };
        let custom = record.as_ref().and_then(|meta| meta.custom_metadata.as_ref());
        if let Some(custom) = custom {
            let (profile_dir, _, _, _) = super::session_persistence::read_launch_overrides(custom);
            if profile_dir.is_some() {
                return Ok(false);
            }
        }

        let mut switched = false;
        let mut live_model = None;
        let mut live_thought = None;
        let connection_id = session_client_connection_id(client_id, openbitfun_session_id);
        if let Some(existing) = self.clients.get(&connection_id).map(|entry| entry.clone()) {
            if existing.antigravity
                && existing.remote_connection_id.is_none()
                && existing
                    .antigravity_account_id
                    .get()
                    .map(String::as_str)
                    .is_some_and(|running| running != active_account_id)
            {
                let (model, thought) = snapshot_live_session_model_and_thought(&existing);
                live_model = model;
                live_thought = thought;
                existing.detached_after_stop.store(true, Ordering::Release);
                self.stop_connection_instance(&existing, RetireReason::AccountSwitch)
                    .await;
                self.openbitfun_to_remote_session_id
                    .remove(openbitfun_session_id);
                self.forget_session_recovery(openbitfun_session_id);
                switched = true;
            }
        }

        if let Some(storage_path) = session_storage_path {
            let saved_account_id = custom.and_then(|value| {
                super::session_persistence::read_launch_overrides(value).3
            });
            let persisted_remote_id = custom
                .map(super::session_persistence::read_remote_binding)
                .and_then(|(id, _)| id);
            let legacy_remote_belongs_to_other_account = match (
                saved_account_id.as_deref(),
                persisted_remote_id.as_deref(),
            ) {
                (None, Some(remote_id)) => {
                    self.antigravity_auth
                        .remote_session_belongs_to_other_account(
                            &config,
                            &active_account_id,
                            remote_id,
                        )
                        .await
                }
                _ => false,
            };
            let persisted_mismatch = saved_account_id
                .as_deref()
                .is_some_and(|saved| saved != active_account_id)
                || legacy_remote_belongs_to_other_account;

            if switched || persisted_mismatch {
                let saved_model = custom
                    .and_then(|value| {
                        openbitfun_core::service::session::acp_model_id_from_custom_metadata(Some(
                            value,
                        ))
                    })
                    .or_else(|| {
                        record
                            .as_ref()
                            .map(|meta| meta.model_name.trim())
                            .filter(|name| !name.is_empty() && *name != "primary")
                            .map(ToOwned::to_owned)
                    });
                let saved_thought =
                    custom.and_then(super::session_persistence::read_thought_level_from_custom_metadata);
                let preserved_model = live_model.or(saved_model);
                let preserved_thought = live_thought.or(saved_thought);
                let has_prior_turns = record
                    .as_ref()
                    .is_some_and(|meta| meta.turn_count > 0 || meta.message_count > 0);

                self.session_model_fallback_allowed
                    .insert(openbitfun_session_id.to_string(), ());
                self.update_session_launch_preferences(
                    openbitfun_session_id,
                    preserved_model.clone(),
                    preserved_thought.clone(),
                );
                self.session_persistence
                    .prepare_account_rebind(
                        storage_path,
                        openbitfun_session_id,
                        &active_account_id,
                        preserved_model.as_deref(),
                        preserved_thought.as_deref(),
                        has_prior_turns,
                    )
                    .await?;
                self.openbitfun_to_remote_session_id
                    .remove(openbitfun_session_id);
                self.forget_session_recovery(openbitfun_session_id);
                info!(
                    "Rebound Antigravity ACP session to active account: session_id={}, previous_account_id={:?}, active_account_id={}, seed_history={}",
                    openbitfun_session_id, saved_account_id, active_account_id, has_prior_turns
                );
                switched = true;
            }
        } else if switched {
            self.session_model_fallback_allowed
                .insert(openbitfun_session_id.to_string(), ());
            self.update_session_launch_preferences(openbitfun_session_id, live_model, live_thought);
        }

        self.session_antigravity_account_ids
            .insert(openbitfun_session_id.to_string(), active_account_id);
        Ok(switched)
    }

    /// Synchronizes an OpenBitFun session's permission mode into runtime ACP
    /// `RequestPermission` handling (both for active remote sessions and future
    /// attaches/restarts).
    pub fn set_session_permission_mode(
        &self,
        openbitfun_session_id: &str,
        mode: Option<AcpClientPermissionMode>,
    ) {
        let sid = openbitfun_session_id.trim();
        if sid.is_empty() {
            return;
        }
        match mode {
            Some(permission_mode) => {
                self.openbitfun_session_permission_modes
                    .insert(sid.to_string(), permission_mode);
                if let Some(remote_id) = self.openbitfun_to_remote_session_id.get(sid) {
                    self.session_permission_modes
                        .insert(remote_id.value().clone(), permission_mode);
                }
            }
            None => {
                self.openbitfun_session_permission_modes.remove(sid);
                if let Some(remote_id) = self.openbitfun_to_remote_session_id.get(sid) {
                    self.session_permission_modes.remove(remote_id.value());
                }
            }
        }
    }

    /// `workspace_id` is the persisted identity of the owning workspace;
    /// `workspace_path` is its execution root recorded as an IO projection.
    pub async fn create_flow_session_record(
        &self,
        session_storage_path: &Path,
        workspace_id: &str,
        workspace_path: &str,
        client_id: &str,
        session_name: Option<String>,
    ) -> OpenBitFunResult<CreateAcpFlowSessionRecordResponse> {
        self.create_flow_session_record_with_overrides(
            session_storage_path,
            workspace_id,
            workspace_path,
            client_id,
            None,
            session_name,
            None,
        )
        .await
    }

    /// Creates an ACP flow session record and persists optional harness launch
    /// overrides (`profile_dir`, `model_id`) for restart-safe recovery.
    pub async fn create_flow_session_record_with_overrides(
        &self,
        session_storage_path: &Path,
        workspace_id: &str,
        workspace_path: &str,
        client_id: &str,
        reserved_session_id: Option<&str>,
        session_name: Option<String>,
        overrides: Option<AcpSessionLaunchOverrides>,
    ) -> OpenBitFunResult<CreateAcpFlowSessionRecordResponse> {
        self.create_bound_flow_session_record(
            session_storage_path,
            workspace_id,
            workspace_path,
            client_id,
            reserved_session_id,
            session_name,
            overrides,
            AcpFlowSessionBinding::default(),
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn create_bound_flow_session_record(
        &self,
        session_storage_path: &Path,
        workspace_id: &str,
        workspace_path: &str,
        client_id: &str,
        reserved_session_id: Option<&str>,
        session_name: Option<String>,
        overrides: Option<AcpSessionLaunchOverrides>,
        binding: AcpFlowSessionBinding,
    ) -> OpenBitFunResult<CreateAcpFlowSessionRecordResponse> {
        let started_at = Instant::now();
        let overrides = overrides.map(AcpSessionLaunchOverrides::normalized);
        let result = self
            .session_persistence
            .create_flow_session_record(
                session_storage_path,
                workspace_id,
                workspace_path,
                client_id,
                reserved_session_id,
                session_name,
                overrides
                    .as_ref()
                    .and_then(|value| value.profile_dir.as_deref()),
                overrides
                    .as_ref()
                    .and_then(|value| value.model_id.as_deref()),
                overrides.as_ref().and_then(|value| value.reasoning_preset.as_deref()),
                binding,
            )
            .await;
        if let (Ok(record), Some(overrides)) = (&result, overrides) {
            self.register_session_launch_overrides(&record.session_id, overrides);
        }
        debug!(
            "ACP startup phase completed: client_id={} phase=persist_session duration_ms={} succeeded={}",
            client_id, elapsed_ms_u64(started_at), result.is_ok()
        );
        result
    }

    pub async fn load_flow_session_execution_target(
        &self,
        session_storage_path: &Path,
        session_id: &str,
    ) -> OpenBitFunResult<Option<SessionExecutionTarget>> {
        Ok(self
            .session_persistence
            .manager
            .load_session_metadata(session_storage_path, session_id)
            .await?
            .and_then(|metadata| metadata.execution_target))
    }

    pub async fn load_flow_session_workspace_path(
        &self,
        session_storage_path: &Path,
        session_id: &str,
    ) -> OpenBitFunResult<Option<String>> {
        Ok(self
            .session_persistence
            .manager
            .load_session_metadata(session_storage_path, session_id)
            .await?
            .and_then(|metadata| {
                metadata
                    .workspace_path
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(ToOwned::to_owned)
            }))
    }

    pub async fn initialize_all(self: &Arc<Self>) -> OpenBitFunResult<()> {
        let configs = self.load_configs().await?;
        self.register_configured_tools(&configs).await;

        let connections = self
            .clients
            .iter()
            .map(|entry| entry.value().clone())
            .collect::<Vec<_>>();
        for connection in connections {
            if !configs
                .get(&connection.client_id)
                .is_some_and(|config| config.enabled)
            {
                self.stop_connection_instance(&connection, RetireReason::ConfigDisabled)
                    .await;
            }
        }

        Ok(())
    }

    pub async fn list_clients(self: &Arc<Self>) -> OpenBitFunResult<Vec<AcpClientInfo>> {
        let mut configs = self.load_configs().await?;
        for id in builtin_client_ids() {
            if !configs.contains_key(id) {
                if let Some(config) = default_config_for_builtin_client(id) {
                    configs.insert(id.to_owned(), config);
                }
            }
        }
        let mut infos = Vec::with_capacity(configs.len());
        for (id, config) in configs {
            let clients = self
                .clients
                .iter()
                .filter(|entry| entry.value().client_id == id)
                .map(|entry| entry.value().clone())
                .collect::<Vec<_>>();
            let mut statuses = Vec::with_capacity(clients.len());
            let mut session_count = 0usize;
            for client in &clients {
                statuses.push(*client.status.read().await);
                session_count += client.sessions.len();
            }
            let status = aggregate_client_status(&statuses);
            infos.push(AcpClientInfo {
                tool_name: AcpAgentTool::tool_name_for(&id),
                name: config.name.clone().unwrap_or_else(|| id.clone()),
                command: config.command.clone(),
                args: config.args.clone(),
                enabled: config.enabled,
                readonly: config.readonly,
                subagent: config.subagent.clone(),
                permission_mode: config.permission_mode,
                id,
                status,
                session_count,
            });
        }
        infos.sort_by(|a, b| a.id.cmp(&b.id));
        Ok(infos)
    }

    /// Catalog of the desktop executing the assistant, without creating a session.
    pub async fn list_client_models(
        &self,
        client_id: &str,
    ) -> OpenBitFunResult<Vec<super::AcpSessionModelOption>> {
        let config_file = self.load_config_file().await?;
        let config = resolve_config_for_client(&config_file, client_id, None).ok_or_else(|| {
            OpenBitFunError::NotFound(format!("ACP client not found: {client_id}"))
        })?;
        if client_id == freehand::ID && config.enabled {
            return freehand::list_freehand_models(&self.config_service).await;
        }
        if client_id == "omp" && config.enabled {
            return super::model_catalog::list_omp_models(&config).await;
        }

        let active_account_id = if client_id == antigravity::ID {
            self.antigravity_auth.active_account_id(&config).await.ok()
        } else {
            None
        };
        let cache_key = client_model_catalog_cache_key(client_id, active_account_id.as_deref());

        // The Antigravity catalog belongs to the live session/login, so it is
        // learned from published sessions below and served from that cache.
        let mut models = std::collections::BTreeMap::new();
        for client in self.clients.iter() {
            if client.client_id != client_id || client.remote_connection_id.is_some() {
                continue;
            }
            if client_id == antigravity::ID {
                if let Some(target_account) = active_account_id.as_deref() {
                    if client
                        .antigravity_account_id
                        .get()
                        .is_some_and(|running| running != target_account)
                    {
                        continue;
                    }
                }
            }
            for session in &client.sessions {
                if let Some(options) = session.metadata.borrow().as_ref() {
                    for model in &options.available_models {
                        models
                            .entry(model.id.clone())
                            .or_insert_with(|| model.clone());
                    }
                }
            }
        }
        let live: Vec<super::AcpSessionModelOption> = models.into_values().collect();
        if !live.is_empty() {
            self.save_cached_client_models(&cache_key, &live);
            return Ok(live);
        }

        let cached = self.load_cached_client_models(&cache_key);
        if !cached.is_empty() {
            return Ok(cached);
        }

        Ok(Vec::new())
    }

    fn load_cached_client_models(&self, client_id: &str) -> Vec<super::AcpSessionModelOption> {
        let Ok(raw) = std::fs::read_to_string(&self.model_catalog_cache_path) else {
            return Vec::new();
        };
        let Ok(map) =
            serde_json::from_str::<HashMap<String, Vec<super::AcpSessionModelOption>>>(&raw)
        else {
            return Vec::new();
        };
        map.get(client_id).cloned().unwrap_or_default()
    }

    fn save_cached_client_models(&self, client_id: &str, models: &[super::AcpSessionModelOption]) {
        if models.is_empty() {
            return;
        }
        let mut map: HashMap<String, Vec<super::AcpSessionModelOption>> =
            std::fs::read_to_string(&self.model_catalog_cache_path)
                .ok()
                .and_then(|raw| serde_json::from_str(&raw).ok())
                .unwrap_or_default();
        map.insert(client_id.to_string(), models.to_vec());
        if let Some(parent) = self.model_catalog_cache_path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        if let Ok(serialized) = serde_json::to_string_pretty(&map) {
            let _ = std::fs::write(&self.model_catalog_cache_path, serialized);
        }
    }
}

impl AcpClientService {
    pub async fn probe_client_requirements(
        self: &Arc<Self>,
        remote_connection_id: Option<&str>,
        force_refresh: bool,
    ) -> OpenBitFunResult<Vec<AcpClientRequirementProbe>> {
        if let Some(remote_connection_id) = remote_connection_id
            .map(str::trim)
            .filter(|value| !value.is_empty())
        {
            return if force_refresh {
                self.refresh_remote_client_requirements(remote_connection_id)
                    .await
            } else {
                Ok(self
                    .remote_capability_store
                    .get(remote_connection_id)
                    .await
                    .map(|snapshot| snapshot.probes)
                    .unwrap_or_default())
            };
        }

        let configs = self.load_configs().await?;
        let mut ids = configs.keys().cloned().collect::<Vec<_>>();
        for id in builtin_client_ids() {
            if !ids.iter().any(|candidate| candidate == id) {
                ids.push(id.to_string());
            }
        }
        ids.sort();

        let mut probes = Vec::with_capacity(ids.len());
        for id in ids {
            if id == freehand::ID {
                probes.push(freehand::requirement_probe());
                continue;
            }
            let spec = acp_requirement_spec(&id, configs.get(&id));
            let env = configs.get(&id).map(|config| &config.env);
            let tool = probe_configured_executable(spec.tool_command, env, spec.antigravity).await;
            let adapter = match spec.adapter {
                Some(adapter) => Some(probe_npm_adapter(adapter.package, adapter.bin).await),
                None => None,
            };
            let mut runnable = tool.installed
                && adapter
                    .as_ref()
                    .map(|adapter| adapter.installed)
                    .unwrap_or(true);
            let mut notes = Vec::new();
            if !tool.installed {
                notes.push(format!("{} is not available on PATH", spec.tool_command));
            }
            if let Some(adapter) = adapter.as_ref() {
                if !adapter.installed {
                    notes.push(format!(
                        "{} is not installed in npm global or offline cache",
                        adapter.name
                    ));
                }
            }

            let antigravity_capabilities =
                antigravity_probe_capabilities(spec.antigravity, &tool, &mut runnable, &mut notes);

            debug!(
                "ACP requirement probe: id={} tool_installed={} adapter_installed={} runnable={} notes={:?}",
                id,
                tool.installed,
                adapter.as_ref().map(|adapter| adapter.installed).unwrap_or(true),
                runnable,
                notes
            );

            probes.push(AcpClientRequirementProbe {
                id,
                tool,
                adapter,
                runnable,
                notes,
                antigravity_capabilities,
            });
        }

        Ok(probes)
    }

    pub async fn refresh_remote_client_requirements(
        &self,
        remote_connection_id: &str,
    ) -> OpenBitFunResult<Vec<AcpClientRequirementProbe>> {
        let probes = self
            .probe_remote_client_requirements(remote_connection_id)
            .await?;
        self.remote_capability_store
            .set(RemoteAcpClientRequirementSnapshot {
                connection_id: remote_connection_id.to_string(),
                last_probed_at: current_unix_timestamp_ms(),
                probes: probes.clone(),
            })
            .await?;
        Ok(probes)
    }

    async fn probe_remote_client_requirements(
        &self,
        remote_connection_id: &str,
    ) -> OpenBitFunResult<Vec<AcpClientRequirementProbe>> {
        let remote_manager = get_remote_workspace_manager().ok_or_else(|| {
            OpenBitFunError::service("Remote workspace manager is not initialized".to_string())
        })?;
        let ssh_manager = remote_manager.get_ssh_manager().await.ok_or_else(|| {
            OpenBitFunError::service("SSH manager is not available for remote ACP".to_string())
        })?;

        let config_file = self.load_config_file().await?;
        let mut ids = config_file.acp_clients.keys().cloned().collect::<Vec<_>>();
        for id in builtin_client_ids() {
            if !ids.iter().any(|candidate| candidate == id) {
                ids.push(id.to_string());
            }
        }
        ids.sort();

        let mut probes = Vec::with_capacity(ids.len());
        for id in ids {
            let config = resolve_config_for_client(&config_file, &id, Some(remote_connection_id));
            let spec = acp_requirement_spec(&id, config.as_ref());
            let tool = probe_remote_executable(
                &ssh_manager,
                remote_connection_id,
                spec.tool_command,
                config.as_ref().map(|config| &config.env),
                spec.antigravity,
            )
            .await;
            let adapter = match spec.adapter {
                Some(adapter) => Some(
                    probe_remote_npx_adapter(
                        &ssh_manager,
                        remote_connection_id,
                        adapter.package,
                        config.as_ref().map(|config| &config.env),
                    )
                    .await,
                ),
                None => None,
            };
            let mut runnable = tool.installed
                && adapter
                    .as_ref()
                    .map(|adapter| adapter.installed)
                    .unwrap_or(true);
            let mut notes = Vec::new();
            if !tool.installed {
                notes.push(format!(
                    "{} is not available on remote PATH",
                    spec.tool_command
                ));
            }
            if let Some(adapter) = adapter.as_ref() {
                if !adapter.installed {
                    notes.push("npx is not available on remote PATH".to_string());
                }
            }

            let antigravity_capabilities =
                antigravity_probe_capabilities(spec.antigravity, &tool, &mut runnable, &mut notes);

            debug!(
                "Remote ACP requirement probe: id={} tool_installed={} adapter_installed={} runnable={} notes={:?}",
                id,
                tool.installed,
                adapter.as_ref().map(|adapter| adapter.installed).unwrap_or(true),
                runnable,
                notes
            );

            probes.push(AcpClientRequirementProbe {
                id,
                tool,
                adapter,
                runnable,
                notes,
                antigravity_capabilities,
            });
        }

        Ok(probes)
    }

    pub async fn predownload_client_adapter(
        self: &Arc<Self>,
        client_id: &str,
    ) -> OpenBitFunResult<()> {
        let configs = self.load_configs().await?;
        let spec = acp_requirement_spec(client_id, configs.get(client_id));
        let adapter = spec.adapter.ok_or_else(|| {
            OpenBitFunError::config(format!(
                "ACP client '{}' does not use a downloadable adapter",
                client_id
            ))
        })?;

        predownload_npm_adapter(adapter.package, adapter.bin).await
    }

    pub async fn install_client_cli(
        self: &Arc<Self>,
        client_id: &str,
        remote_connection_id: Option<&str>,
    ) -> OpenBitFunResult<()> {
        let remote_connection_id = remote_connection_id
            .map(str::trim)
            .filter(|value| !value.is_empty());
        let config_file = self.load_config_file().await?;
        let config = resolve_config_for_client(&config_file, client_id, remote_connection_id);
        let spec = acp_requirement_spec(client_id, config.as_ref());
        let package = spec.install_package.ok_or_else(|| {
            OpenBitFunError::config(format!(
                "ACP client '{}' does not have a known CLI installer",
                client_id
            ))
        })?;

        if let Some(remote_connection_id) = remote_connection_id {
            let remote_manager = get_remote_workspace_manager().ok_or_else(|| {
                OpenBitFunError::service("Remote workspace manager is not initialized".to_string())
            })?;
            let ssh_manager = remote_manager.get_ssh_manager().await.ok_or_else(|| {
                OpenBitFunError::service("SSH manager is not available for remote ACP".to_string())
            })?;
            install_remote_npm_cli_package(&ssh_manager, remote_connection_id, package).await
        } else {
            install_npm_cli_package(package).await
        }
    }

    pub async fn start_client_for_session(
        self: &Arc<Self>,
        client_id: &str,
        openbitfun_session_id: &str,
        workspace_path: Option<&str>,
        remote_connection_id: Option<&str>,
    ) -> OpenBitFunResult<()> {
        self.start_client_for_session_with_overrides(
            client_id,
            openbitfun_session_id,
            workspace_path,
            remote_connection_id,
            None,
        )
        .await
    }

    pub async fn start_client_for_session_with_overrides(
        self: &Arc<Self>,
        client_id: &str,
        openbitfun_session_id: &str,
        workspace_path: Option<&str>,
        remote_connection_id: Option<&str>,
        overrides: Option<AcpSessionLaunchOverrides>,
    ) -> OpenBitFunResult<()> {
        if let Some(overrides) = overrides {
            self.register_session_launch_overrides(openbitfun_session_id, overrides);
        }
        let session_overrides = self
            .session_launch_overrides
            .get(openbitfun_session_id)
            .map(|entry| entry.clone());
        let preferred_account_id = self
            .session_antigravity_account_ids
            .get(openbitfun_session_id)
            .map(|entry| entry.clone());
        let connection_id = session_client_connection_id(client_id, openbitfun_session_id);
        self.start_client_connection(
            &connection_id,
            client_id,
            workspace_path,
            remote_connection_id,
            session_overrides.as_ref(),
            preferred_account_id.as_deref(),
        )
        .await
    }

    async fn start_client_connection(
        self: &Arc<Self>,
        connection_id: &str,
        client_id: &str,
        workspace_path: Option<&str>,
        remote_connection_id: Option<&str>,
        launch_overrides: Option<&AcpSessionLaunchOverrides>,
        preferred_antigravity_account_id: Option<&str>,
    ) -> OpenBitFunResult<()> {
        let started_at = Instant::now();
        let (connection, remote_connection_id, auth_account) = loop {
            if let Some(existing) = self.clients.get(connection_id).map(|entry| entry.clone()) {
                let status = *existing.status.read().await;
                match status {
                    AcpClientStatus::Running => {
                        existing.touch();
                        return Ok(());
                    }
                    AcpClientStatus::Starting => {
                        return wait_for_client_connection(existing, connection_id).await;
                    }
                    AcpClientStatus::Configured
                    | AcpClientStatus::Stopped
                    | AcpClientStatus::Failed => {
                        self.clients
                            .remove_if(connection_id, |_, current| Arc::ptr_eq(current, &existing));
                    }
                }
            }

            let StartClientConfig {
                remote_connection_id,
                config,
                auth_account,
                resolved_account_id,
            } = self
                .resolve_start_client_config(
                    client_id,
                    workspace_path,
                    remote_connection_id,
                    launch_overrides,
                    preferred_antigravity_account_id,
                )
                .await?;
            let candidate = Arc::new(AcpClientConnection::new(
                connection_id.to_string(),
                client_id.to_string(),
                config,
                remote_connection_id.clone(),
            ));
            if let Some(account_id) = resolved_account_id {
                let _ = candidate.antigravity_account_id.set(account_id);
            }

            match claim_client_start(&self.clients, connection_id, candidate) {
                ClientStartClaim::Owned(connection) => {
                    break (connection, remote_connection_id, auth_account);
                }
                ClientStartClaim::Existing(existing) => {
                    let status = *existing.status.read().await;
                    match status {
                        AcpClientStatus::Running => {
                            existing.touch();
                            return Ok(());
                        }
                        AcpClientStatus::Starting => {
                            return wait_for_client_connection(existing, connection_id).await;
                        }
                        AcpClientStatus::Configured
                        | AcpClientStatus::Stopped
                        | AcpClientStatus::Failed => {
                            self.clients.remove_if(connection_id, |_, current| {
                                Arc::ptr_eq(current, &existing)
                            });
                        }
                    }
                }
            }
        };

        let mut startup_guard = StartupCleanupGuard::new(self.clone(), connection.clone());

        let transport_started_at = Instant::now();
        let transport_result = self
            .open_transport_for_connection(&connection, workspace_path, auth_account.as_ref())
            .await;
        let authenticate_adc = auth_account.as_ref().is_some_and(LaunchAccount::uses_adc);
        drop(auth_account);
        debug!(
            "ACP startup phase completed: client_id={} connection_id={} phase=transport remote={} duration_ms={} succeeded={}",
            client_id, connection_id, remote_connection_id.is_some(),
            elapsed_ms_u64(transport_started_at), transport_result.is_ok()
        );
        let (transport, child, stderr_tail) = match transport_result {
            Ok(result) => result,
            Err(error) => {
                connection
                    .detached_after_stop
                    .store(true, Ordering::Release);
                self.stop_connection_instance(&connection, RetireReason::StartupFailed)
                    .await;
                startup_guard.disarm();
                return Err(error);
            }
        };
        let transport = AcpTransport::new(transport).with_activity(connection.activity.clone());
        let service = self.clone();
        let connection_for_task = connection.clone();
        let (cx_tx, cx_rx) = oneshot::channel();
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        {
            let status = connection.status.read().await;
            *connection.child.lock().await = child;
            if *status != AcpClientStatus::Starting {
                drop(status);
                self.stop_connection_instance(&connection, RetireReason::StartupCancelled)
                    .await;
                startup_guard.disarm();
                return Err(OpenBitFunError::cancelled(
                    "ACP connection was stopped during startup",
                ));
            }
            *connection.shutdown_tx.lock().await = Some(shutdown_tx);
        }
        let is_antigravity = connection.antigravity;
        let startup_timeout = connection.startup_timeout;

        let exit_service = self.clone();
        let connect_task = tokio::spawn(async move {
            let result = Client
                .builder()
                .name("openbitfun-acp-client")
                .on_receive_notification(
                    handle_transport_closed,
                    agent_client_protocol::on_receive_notification!(),
                )
                .on_receive_request(
                    {
                        let service = service.clone();
                        let connection = connection_for_task.clone();
                        async move |request: RequestPermissionRequest, responder, cx| {
                            let service = service.clone();
                            let connection = connection.clone();
                            cx.spawn(async move {
                                responder.respond_with_result(
                                    service
                                        .handle_permission_request(request, &connection)
                                        .await,
                                )
                            })?;
                            Ok(())
                        }
                    },
                    agent_client_protocol::on_receive_request!(),
                )
                .on_receive_request(
                    {
                        let connection = connection_for_task.clone();
                        async move |request: question::Elicit, responder, cx| {
                            let connection = connection.clone();
                            cx.spawn(async move {
                                responder.respond_with_result(
                                    handle_elicitation(request.0, &connection)
                                        .await
                                        .map(question::ElicitReply),
                                )
                            })?;
                            Ok(())
                        }
                    },
                    agent_client_protocol::on_receive_request!(),
                )
                .connect_with(transport, async move |cx| {
                    let init = InitializeRequest::new(ProtocolVersion::V1)
                        .client_capabilities(if is_antigravity {
                            antigravity::client_capabilities()
                        } else {
                            ClientCapabilities::new()
                        })
                        .client_info(Implementation::new(
                            "openbitfun-desktop",
                            env!("CARGO_PKG_VERSION"),
                        ));
                    let initialize_response = cx.send_request(init).block_task().await?;
                    let _ = cx_tx.send((cx, initialize_response));
                    let _ = shutdown_rx.await;
                    Ok(())
                })
                .await;

            let reason = if result.is_err() {
                RetireReason::TransportError
            } else {
                RetireReason::TransportClosed
            };
            exit_service
                .stop_connection_instance(&connection_for_task, reason)
                .await;
        });
        startup_guard.attach_connect_task(connect_task.abort_handle());

        let initialize_started_at = Instant::now();
        let initialized = tokio::time::timeout(startup_timeout, cx_rx).await;
        debug!(
            "ACP startup phase completed: client_id={} connection_id={} phase=initialize duration_ms={} succeeded={}",
            client_id, connection_id, elapsed_ms_u64(initialize_started_at), matches!(&initialized, Ok(Ok(_)))
        );
        let (cx, initialize_response) = match initialized {
            Ok(Ok(result)) => result,
            Ok(Err(_)) => {
                connect_task.abort();
                connection
                    .detached_after_stop
                    .store(true, Ordering::Release);
                self.stop_connection_instance(&connection, RetireReason::StartupFailed)
                    .await;
                startup_guard.disarm();
                // The agent is gone; whatever it managed to say on the way out
                // is all anyone has to go on, so put it in front of the user
                // rather than only in the log.
                return Err(OpenBitFunError::service(startup_exit_error_message(
                    client_id,
                    &stderr_tail.drained_detail().await,
                )));
            }
            Err(_) => {
                warn!(
                    "ACP client startup timed out during initialize: {} timeout_secs={}",
                    connection.diagnostics,
                    startup_timeout.as_secs()
                );
                connect_task.abort();
                connection
                    .detached_after_stop
                    .store(true, Ordering::Release);
                self.stop_connection_instance(&connection, RetireReason::StartupTimeout)
                    .await;
                startup_guard.disarm();
                return Err(OpenBitFunError::service(startup_timeout_error_message(
                    client_id,
                    "initialize",
                    startup_timeout,
                )));
            }
        };
        if connection.antigravity {
            match antigravity::handshake(&initialize_response) {
                Ok(capabilities) => {
                    let _ = connection.antigravity_capabilities.set(capabilities);
                }
                Err(error) => {
                    connect_task.abort();
                    connection
                        .detached_after_stop
                        .store(true, Ordering::Release);
                    self.stop_connection_instance(&connection, RetireReason::StartupFailed)
                        .await;
                    startup_guard.disarm();
                    return Err(OpenBitFunError::config(error));
                }
            }
        }
        if authenticate_adc {
            const METHOD: &str = "agent-platform";
            if !initialize_response
                .auth_methods
                .iter()
                .any(|method| method.id().0.as_ref() == METHOD)
            {
                connect_task.abort();
                connection
                    .detached_after_stop
                    .store(true, Ordering::Release);
                self.stop_connection_instance(&connection, RetireReason::StartupFailed)
                    .await;
                startup_guard.disarm();
                return Err(OpenBitFunError::config("Antigravity does not support Agent Platform authentication. Upgrade agy or select another account."));
            }
            let request = cx
                .send_request(AuthenticateRequest::new(METHOD))
                .block_task();
            if !matches!(
                tokio::time::timeout(startup_timeout, request).await,
                Ok(Ok(_))
            ) {
                connect_task.abort();
                connection
                    .detached_after_stop
                    .store(true, Ordering::Release);
                self.stop_connection_instance(&connection, RetireReason::StartupFailed)
                    .await;
                startup_guard.disarm();
                return Err(OpenBitFunError::config("Antigravity could not authenticate using Application Default Credentials. Check the credentials, Google Cloud project and location, or select another account."));
            }
        }
        let _ = connection.extension_steering.set(
            initialize_response
                .meta
                .as_ref()
                .and_then(|meta| meta.get("steering"))
                .and_then(|steering| steering["supported"].as_bool())
                == Some(true),
        );
        {
            let mut status = connection.status.write().await;
            if *status != AcpClientStatus::Starting {
                drop(status);
                return Err(OpenBitFunError::service(startup_exit_error_message(
                    client_id,
                    &stderr_tail.drained_detail().await,
                )));
            }
            *connection.connection.write().await = Some(cx);
            *connection.agent_capabilities.write().await =
                Some(initialize_response.agent_capabilities);
            connection.touch();
            *status = AcpClientStatus::Running;
        }
        startup_guard.disarm();
        info!(
            "ACP client started: id={} remote_connection_id={} duration_ms={}",
            client_id,
            remote_connection_id.as_deref().unwrap_or(""),
            elapsed_ms_u64(started_at)
        );
        if openbitfun_session_id_from_connection_id(connection_id, client_id).is_some() {
            self.reap_idle_session_connections(
                Some(connection_id),
                MAX_RESIDENT_SESSION_CONNECTIONS,
                IDLE_SESSION_CONNECTION_TTL,
            )
            .await;
        }
        Ok(())
    }

    pub async fn stop_client(self: &Arc<Self>, client_id: &str) -> OpenBitFunResult<()> {
        let connections = self
            .clients
            .iter()
            .filter(|entry| entry.value().client_id == client_id)
            .map(|entry| entry.value().clone())
            .collect::<Vec<_>>();
        for connection in connections {
            self.stop_connection_instance(&connection, RetireReason::Shutdown)
                .await;
        }
        Ok(())
    }

    async fn stop_connection_instance(
        &self,
        client: &Arc<AcpClientConnection>,
        reason: RetireReason,
    ) -> bool {
        // Serialize stop owners (including EOF) and keep a replacement with the
        // same logical key out of this instance's cleanup.
        let mut status = client.status.clone().write_owned().await;
        let mut child_slot = client.child.lock().await;
        let mut shutdown = client.shutdown_tx.lock().await;
        let session_id = openbitfun_session_id_from_connection_id(&client.id, &client.client_id);
        let idle = reason.idle_snapshot();
        if let Some(last) = idle {
            let Some(sid) = session_id else { return false };
            if *status != AcpClientStatus::Running
                || client.last_used_epoch_ms() != last
                || self.has_foreground_work(client, sid)
                || !self
                    .clients
                    .get(&client.id)
                    .is_some_and(|current| Arc::ptr_eq(&current, client))
            {
                return false;
            }
        }
        let active_tasks = match client.activity.claim_stop(idle.is_some()) {
            Some(count) => count,
            // A child can arrive just after explicit shutdown of a still-starting
            // slot. Always clean that exact owned handle, even on a sealed slot.
            None if idle.is_none() && (child_slot.is_some() || shutdown.is_some()) => 0,
            None => {
                if !reason.transport_ended() && idle.is_none() {
                    self.clients
                        .remove_if(&client.id, |_, current| Arc::ptr_eq(current, client));
                }
                return false;
            }
        };
        if idle.is_some() {
            client.detached_after_stop.store(true, Ordering::Release);
            let (model, thought) = snapshot_live_session_model_and_thought(client);
            self.update_session_launch_preferences(session_id.unwrap(), model, thought);
        }
        let instance = client.diagnostics.to_string();
        let last_used = client.last_used_epoch_ms();
        let pool_size = self.clients.len();
        let mut child = child_slot.take();
        drop(child_slot);
        let pre_exit = child.as_mut().and_then(|c| c.try_wait().ok().flatten());
        info!(
            "ACP connection stopping: {} reason={} last_used_epoch_ms={} pool_size={} active_tasks={} pre_exit_status={:?}",
            instance, reason.name(), last_used, pool_size, active_tasks, pre_exit
        );
        if let Some(tx) = shutdown.take() {
            let _ = tx.send(());
        }
        drop(shutdown);
        // Once stop has committed, dropping a reaper/startup/cancel future may
        // not interrupt the tree wait, leave a sealed Running slot, or lose the
        // exit diagnostic. Keep the status gate until cleanup/unregister finishes.
        let clients = self.clients.clone();
        let stopping = client.clone();
        let cleanup = tokio::spawn(async move {
            let client = stopping;
            let exit = if let Some(child) = child {
                retirement::terminate(child).await
            } else {
                retirement::Exit {
                    outcome: if client.remote_connection_id.is_some() {
                        "ssh_transport_closed"
                    } else if client.client_id == freehand::ID {
                        "in_process_transport_closed"
                    } else {
                        "no_local_child"
                    },
                    status: None,
                    tree_cleanup: None,
                    error: None,
                }
            };
            *client.connection.write().await = None;
            *client.agent_capabilities.write().await = None;
            for session in client.sessions.iter() {
                session.released.store(true, Ordering::Release);
            }
            client.sessions.clear();
            client.cancel_handles.clear();
            *status = if matches!(
                reason,
                RetireReason::TransportError | RetireReason::StartupFailed
            ) {
                AcpClientStatus::Failed
            } else {
                AcpClientStatus::Stopped
            };
            if !reason.transport_ended() {
                clients.remove_if(&client.id, |_, current| Arc::ptr_eq(current, &client));
            }
            let level = if reason.transport_ended() || exit.error.is_some() {
                log::Level::Warn
            } else {
                log::Level::Info
            };
            log::log!(level,
                "ACP connection stopped: {} reason={} outcome={} tree_cleanup={:?} exit_status={:?} exit_code={:?} cleanup_error={:?}",
                instance, reason.name(), exit.outcome, exit.tree_cleanup, exit.status, exit.status.and_then(|s| s.code()), exit.error
            );
        });
        if let Err(err) = cleanup.await {
            warn!(
                "ACP connection cleanup interrupted: {} reason={} cancelled={}",
                client.diagnostics,
                reason.name(),
                err.is_cancelled()
            );
            return false;
        }
        true
    }

    /// Immediately retire a session-owned ACP connection (killing its subprocess tree and
    /// removing it from the registry) while preserving its live model/thought preferences
    /// so subsequent turns start cleanly on a fresh process.
    async fn retire_session_owned_connection(
        &self,
        client: &Arc<AcpClientConnection>,
        reason: RetireReason,
    ) -> bool {
        let Some(session_id) =
            openbitfun_session_id_from_connection_id(&client.id, &client.client_id)
        else {
            return false;
        };
        let (live_model, live_thought) = snapshot_live_session_model_and_thought(client);
        self.update_session_launch_preferences(session_id, live_model, live_thought);
        client.detached_after_stop.store(true, Ordering::Release);
        self.stop_connection_instance(client, reason).await
    }

    fn connection_has_locked_session(client: &AcpClientConnection) -> bool {
        client
            .sessions
            .iter()
            .any(|entry| entry.value().protocol.try_lock().is_err())
    }

    async fn can_retire_idle_session_connection(
        &self,
        client: &AcpClientConnection,
        session_id: &str,
        protect_connection_id: Option<&str>,
    ) -> bool {
        if protect_connection_id == Some(client.id.as_str()) {
            return false;
        }
        if !matches!(*client.status.read().await, AcpClientStatus::Running) {
            return false;
        }
        !self.has_foreground_work(client, session_id) && client.activity.active_count() == 0
    }

    fn has_foreground_work(&self, client: &AcpClientConnection, session_id: &str) -> bool {
        self.executions.is_running(session_id)
            || self.executions.is_cancelling(session_id)
            || !client.questions.is_empty()
            || Self::connection_has_locked_session(client)
    }

    /// Retire idle per-session ACP connections that have exceeded `idle_ttl`, and
    /// enforce an LRU cap (`max_resident`) over remaining idle per-session connections.
    /// Active streaming sessions and in-flight RPCs are never evicted.
    pub(crate) async fn reap_idle_session_connections(
        &self,
        protect_connection_id: Option<&str>,
        max_resident: usize,
        idle_ttl: Duration,
    ) -> Vec<String> {
        let _scan = self.idle_reap_gate.lock().await;
        let now_ms = now_epoch_ms();
        let ttl_ms = idle_ttl.as_millis() as u64;
        let snapshot = self
            .clients
            .iter()
            .filter_map(|entry| {
                let client = entry.value().clone();
                let session_id =
                    openbitfun_session_id_from_connection_id(&client.id, &client.client_id)?
                        .to_string();
                Some((session_id, client))
            })
            .collect::<Vec<_>>();

        let mut total_live_sessions = 0usize;
        let mut expired: Vec<(String, Arc<AcpClientConnection>, RetireReason)> = Vec::new();
        let mut fresh_idle: Vec<(u64, String, Arc<AcpClientConnection>)> = Vec::new();

        for (session_id, client) in snapshot {
            let status = *client.status.read().await;
            if matches!(status, AcpClientStatus::Running | AcpClientStatus::Starting) {
                total_live_sessions += 1;
            }
            if !self
                .can_retire_idle_session_connection(&client, &session_id, protect_connection_id)
                .await
            {
                continue;
            }
            let last_used = client.last_used_epoch_ms();
            if ttl_ms > 0 && now_ms.saturating_sub(last_used) >= ttl_ms {
                expired.push((session_id, client, RetireReason::IdleTtl(last_used)));
            } else {
                fresh_idle.push((last_used, session_id, client));
            }
        }

        let mut to_retire = expired;
        let remaining_after_ttl = total_live_sessions.saturating_sub(to_retire.len());
        if remaining_after_ttl > max_resident {
            let excess = remaining_after_ttl - max_resident;
            fresh_idle.sort_by_key(|(last_used, _, _)| *last_used);
            for (last_used, session_id, client) in fresh_idle.into_iter().take(excess) {
                to_retire.push((session_id, client, RetireReason::LruCap(last_used)));
            }
        }

        let mut retired = Vec::new();
        for (session_id, client, reason) in to_retire {
            if self.stop_connection_instance(&client, reason).await {
                retired.push(session_id);
            }
        }
        retired
    }

    pub async fn release_openbitfun_session(self: &Arc<Self>, openbitfun_session_id: &str) -> bool {
        // Session setup holds the protocol lock and may hand it straight to the
        // prompt. Retire its pending send before waiting for that lock.
        self.executions.cancel_pending(openbitfun_session_id, None);
        let session_key_prefix = format!("{}:", openbitfun_session_id);
        let clients = self
            .clients
            .iter()
            .map(|entry| entry.value().clone())
            .collect::<Vec<_>>();
        let mut released = false;
        let mut idle_clients = Vec::new();

        for client in clients {
            let session_keys = client
                .sessions
                .iter()
                .filter(|entry| entry.key().starts_with(&session_key_prefix))
                .map(|entry| entry.key().clone())
                .collect::<Vec<_>>();
            if session_keys.is_empty() {
                continue;
            }

            released = true;
            let supports_close = client
                .agent_capabilities
                .read()
                .await
                .as_ref()
                .and_then(|capabilities| capabilities.session_capabilities.close.as_ref())
                .is_some();

            for session_key in session_keys {
                let active_session_id =
                    if let Some((_, session)) = client.sessions.remove(&session_key) {
                        session.released.store(true, Ordering::Release);
                        let mut session = session.protocol.lock().await;
                        let session_id = session
                            .active
                            .as_ref()
                            .map(|active| active.session_id().to_string());
                        session.detach();
                        session_id
                    } else {
                        None
                    };
                let cancel_handle = client
                    .cancel_handles
                    .remove(&session_key)
                    .map(|(_, handle)| handle);
                let remote_session_id = cancel_handle
                    .as_ref()
                    .map(|handle| handle.session_id.clone())
                    .or(active_session_id);

                let Some(remote_session_id) = remote_session_id else {
                    continue;
                };

                self.session_permission_modes.remove(&remote_session_id);
                let connection = cancel_handle
                    .as_ref()
                    .map(|handle| handle.connection.clone());
                close_or_cancel_remote_session(
                    &client,
                    connection,
                    &remote_session_id,
                    supports_close,
                )
                .await;
            }

            if client.id != client.client_id
                && client.sessions.is_empty()
                && client.cancel_handles.is_empty()
            {
                idle_clients.push(client);
            }
        }

        for client in idle_clients {
            self.stop_connection_instance(&client, RetireReason::SessionReleased)
                .await;
        }

        self.executions.release(openbitfun_session_id);
        self.turn_writes.remove(openbitfun_session_id);
        released
    }

    pub async fn delete_flow_session_record(
        &self,
        session_storage_path: &Path,
        openbitfun_session_id: &str,
    ) -> OpenBitFunResult<()> {
        self.session_persistence
            .delete_flow_session_record(session_storage_path, openbitfun_session_id)
            .await?;
        self.forget_session_recovery(openbitfun_session_id);
        Ok(())
    }

    pub fn forget_session_recovery(&self, openbitfun_session_id: &str) {
        let prefix = format!("{openbitfun_session_id}:");
        self.required_restores
            .retain(|key, _| !key.starts_with(&prefix));
    }

    pub async fn load_json_config(&self) -> OpenBitFunResult<String> {
        let config = parse_config_value(self.load_config_value().await?)?;
        serde_json::to_string_pretty(&config).map_err(|error| {
            OpenBitFunError::config(format!("Failed to render ACP config: {}", error))
        })
    }

    pub async fn save_json_config(self: &Arc<Self>, json_config: &str) -> OpenBitFunResult<()> {
        let value: serde_json::Value = serde_json::from_str(json_config).map_err(|error| {
            OpenBitFunError::config(format!("Invalid ACP client JSON config: {}", error))
        })?;
        let config = parse_config_value(value)?;
        let canonical_value = serde_json::to_value(config).map_err(|error| {
            OpenBitFunError::config(format!("Failed to render ACP config: {}", error))
        })?;
        self.config_service
            .set_config(CONFIG_PATH, canonical_value)
            .await?;
        self.remote_capability_store.clear().await?;
        self.initialize_all().await
    }

    pub async fn submit_permission_response(
        &self,
        request: SubmitAcpPermissionResponseRequest,
    ) -> OpenBitFunResult<AcpClientPermissionResponse> {
        let Some((_, pending)) = self.pending_permissions.remove(&request.permission_id) else {
            return Err(OpenBitFunError::NotFound(format!(
                "ACP permission request not found: {}",
                request.permission_id
            )));
        };

        let option_id = request
            .option_id
            .unwrap_or_else(|| select_permission_option_id(&pending.options, request.approve));
        let response = RequestPermissionResponse::new(RequestPermissionOutcome::Selected(
            SelectedPermissionOutcome::new(option_id),
        ));
        let _ = pending.sender.send(response);
        Ok(AcpClientPermissionResponse {
            permission_id: request.permission_id,
            resolved: true,
        })
    }

    async fn check_option_owner(&self, storage: Option<&Path>, sid: &str, client_id: &str, require_record: bool) -> OpenBitFunResult<()> {
        let Some(path) = storage else { return Ok(()); };
        let Some(record) = self.session_persistence.manager.load_session_metadata(path, sid).await? else {
            return if require_record { Err(OpenBitFunError::validation("ACP session not found in the selected workspace")) } else { Ok(()) };
        };
        let owner = openbitfun_core::service::session::acp_agent_type_from_custom_metadata(record.custom_metadata.as_ref())
            .unwrap_or(record.agent_type);
        if owner.strip_prefix("acp:") != Some(client_id) {
            return Err(OpenBitFunError::validation("ACP session engine changed before applying session options"));
        }
        Ok(())
    }

    /// Observing a view never spawns an agent or waits for its protocol lock.
    pub async fn observe_session_options(
        &self,
        client_id: &str,
        session_id: &str,
        cwd: Option<&str>,
        storage: Option<&Path>,
    ) -> OpenBitFunResult<AcpSessionOptions> {
        self.check_option_owner(storage, session_id, client_id, false).await?;
        let connection_id = session_client_connection_id(client_id, session_id);
        let directory = cwd
            .map(PathBuf::from)
            .or_else(|| std::env::current_dir().ok());
        let live_snapshot = directory.and_then(|directory| {
            let client = self.clients.get(&connection_id)?;
            let handle = client
                .sessions
                .get(&build_session_key(session_id, client_id, &directory))?;
            let options = handle.metadata.borrow().clone()?;
            let check_account = client.antigravity
                && client.remote_connection_id.is_none()
                && !self.has_custom_profile_dir(session_id);
            let running_account_id = client.antigravity_account_id.get().cloned();
            Some((options, check_account, running_account_id))
        });
        if let Some((mut options, check_account, running_account_id)) = live_snapshot {
            if check_account {
                if let Ok(config_file) = self.load_config_file().await {
                    if let Some(config) = resolve_config_for_client(&config_file, client_id, None) {
                        if let Ok(active_id) =
                            self.antigravity_auth.active_account_id(&config).await
                        {
                            if running_account_id
                                .as_deref()
                                .is_some_and(|running| running != active_id)
                            {
                                options.agent_disconnected = true;
                            }
                        }
                    }
                }
            }
            return Ok(options);
        }
        let mut options = match storage {
            Some(path) => {
                self.session_persistence
                    .saved_options(path, session_id)
                    .await?
            }
            None => AcpSessionOptions::before_first_snapshot(),
        };
        if client_id == "omp" {
            super::omp::normalize_options(&mut options);
        }
        options.agent_disconnected = true;
        options.available_commands.get_or_insert_with(Vec::new);
        Ok(options)
    }

    pub async fn get_session_options(
        self: &Arc<Self>,
        client_id: &str,
        workspace_path: Option<String>,
        remote_connection_id: Option<String>,
        session_storage_path: Option<PathBuf>,
        openbitfun_session_id: String,
    ) -> OpenBitFunResult<AcpSessionOptions> {
        let started_at = Instant::now();
        self.check_option_owner(session_storage_path.as_deref(), &openbitfun_session_id, client_id, false).await?;
        let _ = self
            .prepare_antigravity_account_switch_if_needed(
                client_id,
                &openbitfun_session_id,
                remote_connection_id.as_deref(),
                session_storage_path.as_deref(),
            )
            .await?;
        self.hydrate_session_launch_state(
            client_id,
            &openbitfun_session_id,
            remote_connection_id.as_deref(),
            session_storage_path.as_deref(),
        )
        .await;
        let (resolved, mut session) = loop {
            let resolved = self
                .resolve_or_create_client_session(
                    client_id,
                    workspace_path.clone(),
                    remote_connection_id.as_deref(),
                    &openbitfun_session_id,
                )
                .await?;
            let metadata = resolved.session.metadata_or_lock().await;
            if resolved.client.detached_after_stop.load(Ordering::Acquire) {
                continue;
            }
            match metadata {
                AcpMetadataRead::Snapshot(options) => return Ok(options),
                AcpMetadataRead::Protocol(session) => break (resolved, session),
            }
        };
        self.ensure_remote_session(
            &resolved.client,
            &resolved.session_key,
            &resolved.cwd,
            &openbitfun_session_id,
            session_storage_path.as_deref(),
            &mut session,
        )
        .await?;
        let updated = drain_pending_session_metadata_updates(&mut session, false).await?;
        let options = session.publish_metadata();
        if updated {
            if let Some(path) = session_storage_path.as_deref() {
                self.session_persistence
                    .save_options(path, &openbitfun_session_id, &options)
                    .await?;
            }
        }
        debug!(
            "ACP session metadata loaded: client_id={} session_id={} duration_ms={}",
            client_id,
            openbitfun_session_id,
            elapsed_ms_u64(started_at)
        );
        Ok(options)
    }

    pub async fn get_session_commands(
        self: &Arc<Self>,
        client_id: &str,
        workspace_path: Option<String>,
        remote_connection_id: Option<String>,
        session_storage_path: Option<PathBuf>,
        openbitfun_session_id: String,
    ) -> OpenBitFunResult<Vec<AcpAvailableCommand>> {
        let options = self
            .get_session_options(
                client_id,
                workspace_path,
                remote_connection_id,
                session_storage_path,
                openbitfun_session_id,
            )
            .await?;
        Ok(options.available_commands.unwrap_or_default())
    }

    async fn begin_selection(&self, session: &mut AcpRemoteSession, path: Option<&Path>, id: &str) -> OpenBitFunResult<()> {
        if let Some(path) = path {
            self.session_persistence.begin_selection(path, id).await?;
        }
        session.thought_ack_pending = true;
        Ok(())
    }

    async fn commit_selection(&self, session: &mut AcpRemoteSession, path: Option<&Path>, id: &str) -> OpenBitFunResult<AcpSessionOptions> {
        if session.active.is_none() {
            return Err(OpenBitFunError::service("ACP session disconnected during selection"));
        }
        let mut options = session.metadata_snapshot();
        options.selection_unconfirmed = false;
        if let Some(path) = path {
            self.session_persistence.store_options(path, id, &options, true).await?;
        }
        self.update_session_launch_preferences(id, options.current_model_id.clone(), confirmed_thought(&options));
        session.thought_ack_pending = false;
        session.metadata.send_replace(Some(options.clone()));
        Ok(options)
    }

    pub async fn set_session_model(
        self: &Arc<Self>,
        request: SetAcpSessionModelRequest,
        session_storage_path: Option<PathBuf>,
    ) -> OpenBitFunResult<AcpSessionOptions> {
        self.check_option_owner(session_storage_path.as_deref(), &request.session_id, &request.client_id, true).await?;
        let _ = self
            .prepare_antigravity_account_switch_if_needed(
                &request.client_id,
                &request.session_id,
                request.remote_connection_id.as_deref(),
                session_storage_path.as_deref(),
            )
            .await?;
        self.hydrate_session_launch_state(
            &request.client_id,
            &request.session_id,
            request.remote_connection_id.as_deref(),
            session_storage_path.as_deref(),
        )
        .await;
        let mut resolved = self
            .resolve_or_create_client_session(
                &request.client_id,
                request.workspace_path,
                request.remote_connection_id.as_deref(),
                &request.session_id,
            )
            .await?;

        let mut session = self
            .lock_current_session(
                &mut resolved,
                &request.session_id,
                request.remote_connection_id.as_deref(),
            )
            .await?;
        self.ensure_remote_session(
            &resolved.client,
            &resolved.session_key,
            &resolved.cwd,
            &request.session_id,
            session_storage_path.as_deref(),
            &mut session,
        )
        .await?;
        drain_pending_session_metadata_updates(&mut session, false).await?;
        session.require_current_model(request.expected_model_id.as_deref())?;
        session.check_advertised_model(&request.model_id)?;
        self.begin_selection(&mut session, session_storage_path.as_deref(), &request.session_id).await?;
        session.apply_model(&request.model_id).await?;
        drain_pending_session_metadata_updates(&mut session, false).await?;
        if session.model_options().current_model_id.as_deref() != Some(&request.model_id) {
            return Err(OpenBitFunError::validation("ACP did not confirm selected model"));
        }
        self.commit_selection(&mut session, session_storage_path.as_deref(), &request.session_id).await
    }

    pub async fn set_session_config_option(
        self: &Arc<Self>,
        request: SetAcpSessionConfigOptionRequest,
        session_storage_path: Option<PathBuf>,
    ) -> OpenBitFunResult<AcpSessionOptions> {
        self.check_option_owner(session_storage_path.as_deref(), &request.session_id, &request.client_id, true).await?;
        let _ = self
            .prepare_antigravity_account_switch_if_needed(
                &request.client_id,
                &request.session_id,
                request.remote_connection_id.as_deref(),
                session_storage_path.as_deref(),
            )
            .await?;
        self.hydrate_session_launch_state(
            &request.client_id,
            &request.session_id,
            request.remote_connection_id.as_deref(),
            session_storage_path.as_deref(),
        )
        .await;
        let mut resolved = self
            .resolve_or_create_client_session(
                &request.client_id,
                request.workspace_path,
                request.remote_connection_id.as_deref(),
                &request.session_id,
            )
            .await?;

        let mut session = self
            .lock_current_session(
                &mut resolved,
                &request.session_id,
                request.remote_connection_id.as_deref(),
            )
            .await?;
        self.ensure_remote_session(
            &resolved.client,
            &resolved.session_key,
            &resolved.cwd,
            &request.session_id,
            session_storage_path.as_deref(),
            &mut session,
        )
        .await?;
        drain_pending_session_metadata_updates(&mut session, false).await?;
        let active = session
            .active
            .as_ref()
            .ok_or_else(|| OpenBitFunError::service("ACP session was not initialized"))?;
        let remote_session_id = active.session_id().to_string();
        let connection = active.connection();

        let Some(option) = session
            .config_options
            .iter()
            .find(|option| option.id.to_string() == request.config_id)
        else {
            return Err(OpenBitFunError::NotFound(format!(
                "ACP session config option not found: {}",
                request.config_id
            )));
        };
        let current = session.model_options();
        session.require_current_model(request.expected_model_id.as_deref())?;
        let value = request.value;
        let is_thought_option = option.category.as_ref().is_some_and(|category| {
            matches!(
                category,
                agent_client_protocol::schema::SessionConfigOptionCategory::ThoughtLevel
            )
        }) || (option.category.is_none() && is_reasoning_config_id(&request.config_id))
            || (session.is_omp && request.config_id == super::omp::THINKING);
        let is_mode_option = option.category.as_ref().is_some_and(|category| {
            matches!(
                category,
                agent_client_protocol::schema::SessionConfigOptionCategory::Mode
            )
        }) || request.config_id.eq_ignore_ascii_case("mode");
        let requested_select_value = match &value {
            AcpSessionConfigValue::Select { value } => Some(value.clone()),
            _ => None,
        };

        if is_thought_option {
            if let Some(preset) = requested_select_value.as_deref() {
                if !current.config_options.iter().any(|opt| opt.id == request.config_id && advertises_value(opt, preset)) {
                    return Err(OpenBitFunError::validation(format!("ACP model does not advertise reasoning value '{preset}'")));
                }
            }
        }
        let thought = requested_select_value.as_deref().filter(|_| is_thought_option)
            .map(|preset| (request.config_id.as_str(), preset));
        if thought.is_some() {
            // A timeout or mismatched reply leaves the remote selection unknown.
            // Only a confirmed selection may unblock a new prompt.
            self.begin_selection(&mut session, session_storage_path.as_deref(), &request.session_id).await?;
        } else if is_thought_option {
            return Err(OpenBitFunError::validation("Expected an advertised reasoning value"));
        }
        let response = tokio::time::timeout(
            SESSION_RPC_TIMEOUT,
            connection
                .send_request(SetSessionConfigOptionRequest::new(
                    remote_session_id.clone(),
                    request.config_id.clone(),
                    value.into_protocol_value(),
                ))
                .block_task(),
        )
        .await
        .map_err(|_| {
            OpenBitFunError::Timeout(format!(
                "ACP session/set_config_option timed out after {}s",
                SESSION_RPC_TIMEOUT.as_secs()
            ))
        })?
        .map_err(protocol_error)?;
        session.accept_config_response(response.config_options, thought).await?;
        if antigravity::is_client(&resolved.client.id, Some(&resolved.client.config.command))
            && is_mode_option
        {
            let mode = match requested_select_value.as_deref() {
                Some("auto") => AcpClientPermissionMode::AllowOnce,
                _ => resolved.client.config.permission_mode,
            };
            self.session_permission_modes
                .insert(remote_session_id, mode);
        }
        if thought.is_some() {
            return self.commit_selection(&mut session, session_storage_path.as_deref(), &request.session_id).await;
        }
        let options = session.publish_metadata();
        if let Some(path) = session_storage_path.as_deref() {
            self.session_persistence
                .save_options(path, &request.session_id, &options)
                .await?;
        }
        Ok(options)
    }

    async fn prepare_prompt_session(
        self: &Arc<Self>,
        resolved: &mut ResolvedClientSession,
        session_id: &str,
        remote_connection: Option<&str>,
        storage: Option<&Path>,
        timeout_seconds: Option<u64>,
    ) -> OpenBitFunResult<(
        OwnedMutexGuard<AcpRemoteSession>,
        watch::Receiver<()>,
        Option<tokio::time::Instant>,
    )> {
        let prepare = async {
            let mut session = self
                .lock_current_session(resolved, session_id, remote_connection)
                .await?;
            let stop = session.stop_requested.subscribe();
            if resolved.session.released.load(Ordering::Acquire) {
                return Err(OpenBitFunError::cancelled(
                    "ACP prompt was released during session setup",
                ));
            }
            self.ensure_remote_session(
                &resolved.client,
                &resolved.session_key,
                &resolved.cwd,
                session_id,
                storage,
                &mut session,
            )
            .await?;
            if session.thought_ack_pending {
                return Err(OpenBitFunError::service("ACP reasoning is unconfirmed; select a model or reasoning value before sending"));
            }
            session.publish_metadata();
            Ok::<_, OpenBitFunError>((session, stop))
        };
        // A setup timeout has no execution side effects. Once submitted, only
        // the prompt owner can expire its deadline and retire the connection.
        if let Some(seconds) = timeout_seconds.filter(|seconds| *seconds > 0) {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(seconds);
            let (session, stop) = match tokio::time::timeout_at(deadline, prepare).await {
                Ok(result) => result?,
                Err(_) => {
                    self.retire_session_owned_connection(
                        &resolved.client,
                        RetireReason::StartupTimeout,
                    )
                    .await;
                    return Err(OpenBitFunError::tool(format!(
                        "ACP session setup timed out after {seconds}s"
                    )));
                }
            };
            Ok((session, stop, Some(deadline)))
        } else {
            let (session, stop) = prepare.await?;
            Ok((session, stop, None))
        }
    }

    pub async fn prompt_agent(
        self: &Arc<Self>,
        client_id: &str,
        prompt: String,
        workspace_path: Option<String>,
        remote_connection_id: Option<String>,
        openbitfun_session_id: String,
        session_storage_path: Option<PathBuf>,
        timeout_seconds: Option<u64>,
    ) -> OpenBitFunResult<String> {
        let _ = self
            .prepare_antigravity_account_switch_if_needed(
                client_id,
                &openbitfun_session_id,
                remote_connection_id.as_deref(),
                session_storage_path.as_deref(),
            )
            .await?;
        self.hydrate_session_launch_state(
            client_id,
            &openbitfun_session_id,
            remote_connection_id.as_deref(),
            session_storage_path.as_deref(),
        )
        .await;
        let mut resolved = self
            .resolve_or_create_client_session(
                client_id,
                workspace_path,
                remote_connection_id.as_deref(),
                &openbitfun_session_id,
            )
            .await?;

        let mut unconfirmed = None;
        let mut prompt_cancelled = false;
        let run = async {
            let (mut session, stop_requested, deadline) = self
                .prepare_prompt_session(
                    &mut resolved,
                    &openbitfun_session_id,
                    remote_connection_id.as_deref(),
                    session_storage_path.as_deref(),
                    timeout_seconds,
                )
                .await?;
            if stop_requested.has_changed().unwrap_or(false) {
                return Err(OpenBitFunError::cancelled(
                    "ACP prompt cancelled before submission",
                ));
            }
            let active = session
                .active
                .as_ref()
                .ok_or_else(|| OpenBitFunError::service("ACP session was not initialized"))?;
            let remote_session_id = active.session_id().to_string();
            let mut prompt =
                AcpPrompt::start(active, vec![prompt.into()], None, deadline, stop_requested);
            let result = read_turn_to_string(&mut session, &mut prompt).await;
            if matches!(result, Err(OpenBitFunError::OutcomeUnknown(_))) {
                unconfirmed = Some((session, remote_session_id));
            } else if matches!(result, Err(OpenBitFunError::Cancelled(_))) {
                prompt_cancelled = true;
            }
            result
        };

        let result = run.await;
        if let Some((_session_guard, remote_id)) = unconfirmed {
            self.detach_unconfirmed_prompt(
                &resolved,
                &openbitfun_session_id,
                session_storage_path.as_deref(),
                &remote_id,
            )
            .await?;
        } else if prompt_cancelled {
            self.retire_session_owned_connection(&resolved.client, RetireReason::PromptCancelled)
                .await;
        }
        result
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn prompt_agent_stream<F>(
        self: &Arc<Self>,
        client_id: &str,
        prompt: Vec<ContentBlock>,
        workspace_id: Option<String>,
        workspace_path: Option<String>,
        remote_connection_id: Option<String>,
        openbitfun_session_id: String,
        admitted_turn: Option<&str>,
        session_storage_path: Option<PathBuf>,
        timeout_seconds: Option<u64>,
        mut on_event: F,
    ) -> OpenBitFunResult<()>
    where
        F: FnMut(AcpClientStreamEvent) -> OpenBitFunResult<()> + Send,
    {
        if self.executions.is_cancelling(&openbitfun_session_id) {
            return on_event(AcpClientStreamEvent::Cancelled);
        }
        // Starting the agent and its handshake can take a minute, and so can the
        // session setup below. Both run on their own tasks so a stop settles this
        // turn at once; released handles fence detached setup from reattaching.
        let mut cancel = match admitted_turn {
            Some(turn) => {
                let Some(receiver) = self
                    .executions
                    .pending_cancellation(&openbitfun_session_id, turn)
                else {
                    return on_event(AcpClientStreamEvent::Cancelled);
                };
                Some(receiver)
            }
            None => None,
        };
        let admission_required = admitted_turn.is_some();
        let snapshot_workspace_id = if remote_connection_id.is_none() {
            workspace_id
        } else {
            None
        };
        let snapshot_workspace_root = workspace_path.as_deref().map(PathBuf::from);
        let mut resolving = tokio::spawn({
            let service = self.clone();
            let client_id = client_id.to_owned();
            let session_id = openbitfun_session_id.clone();
            let remote_connection = remote_connection_id.clone();
            let storage = session_storage_path.clone();
            async move {
                if !admission_required {
                    let _ = service
                        .prepare_antigravity_account_switch_if_needed(
                            &client_id,
                            &session_id,
                            remote_connection.as_deref(),
                            storage.as_deref(),
                        )
                        .await?;
                }
                service
                    .hydrate_session_launch_state(
                        &client_id,
                        &session_id,
                        remote_connection.as_deref(),
                        storage.as_deref(),
                    )
                    .await;
                let result = service
                    .resolve_or_create_client_session(
                        &client_id,
                        workspace_path,
                        remote_connection.as_deref(),
                        &session_id,
                    )
                    .await;
                if let Ok(resolved) = &result {
                    if admission_required && !service.executions.has_session(&session_id) {
                        resolved.client.sessions.remove(&resolved.session_key);
                        return Err(OpenBitFunError::cancelled(
                            "ACP prompt was released during session setup",
                        ));
                    }
                }
                result
            }
        });
        let resolved = tokio::select! {
            joined = &mut resolving => joined.map_err(|error| {
                OpenBitFunError::service(format!("ACP client startup task failed: {error}"))
            })?,
            () = stopped(&mut cancel) => {
                resolving.abort();
                return on_event(AcpClientStreamEvent::Cancelled);
            }
        };
        if self.executions.is_cancelling(&openbitfun_session_id) {
            return on_event(AcpClientStreamEvent::Cancelled);
        }
        let mut resolved = resolved?;

        let mut unconfirmed = None;
        let mut prompt_cancelled = false;
        let run = async {
            // Setup can wait behind another restore or replay a long history. It
            // runs on its own task so a stop settles this turn immediately. The
            // session handle remains fenced while release retires the restore.
            let mut setup = tokio::spawn({
                let service = self.clone();
                let mut working = resolved.clone();
                let session_id = openbitfun_session_id.clone();
                let remote_connection = remote_connection_id.clone();
                let storage = session_storage_path.clone();
                async move {
                    if (admission_required && !service.executions.has_session(&session_id))
                        || working.session.released.load(Ordering::Acquire)
                    {
                        return (
                            working,
                            Err(OpenBitFunError::cancelled(
                                "ACP prompt was released during session setup",
                            )),
                        );
                    }
                    let prepared = service
                        .prepare_prompt_session(
                            &mut working,
                            &session_id,
                            remote_connection.as_deref(),
                            storage.as_deref(),
                            timeout_seconds,
                        )
                        .await;
                    (working, prepared)
                }
            });
            let (rebound, prepared) = tokio::select! {
                joined = &mut setup => joined.map_err(|error| {
                    OpenBitFunError::service(format!("ACP session setup task failed: {error}"))
                })?,
                () = stopped(&mut cancel) => {
                    if resolved.client.child.lock().await.is_some() {
                        setup.abort();
                        self.retire_session_owned_connection(&resolved.client, RetireReason::SetupCancelled)
                            .await;
                    }
                    return on_event(AcpClientStreamEvent::Cancelled);
                }
            };
            resolved = rebound;
            if self.executions.is_cancelling(&openbitfun_session_id) {
                return on_event(AcpClientStreamEvent::Cancelled);
            }
            let (mut session, stop_requested, deadline) = prepared?;
            if let (Some(path), Some(mut data)) = (
                session_storage_path.as_deref(),
                self.executions.pending_turn(&openbitfun_session_id),
            ) {
                let gate = self.turn_gate(&openbitfun_session_id);
                let _write = gate.lock().await;
                self.session_persistence
                    .place_pending_turn(path, &mut data)
                    .await?;
                self.executions
                    .placed_pending_turn(&openbitfun_session_id, data.turn_index);
            }
            if stop_requested.has_changed().unwrap_or(false) {
                return on_event(AcpClientStreamEvent::Cancelled);
            }
            let mut prompt = prompt;
            if let Some(storage) = session_storage_path.as_deref() {
                if let Ok(Some(history_seed)) = self
                    .session_persistence
                    .build_pending_history_seed_context(storage, &openbitfun_session_id)
                    .await
                {
                    prompt.insert(0, ContentBlock::from(history_seed));
                    if let Err(error) = self
                        .session_persistence
                        .clear_seed_history_context_pending(storage, &openbitfun_session_id)
                        .await
                    {
                        warn!(
                            "Failed to clear pending ACP history seed flag during prompt: session_id={openbitfun_session_id} error={error}"
                        );
                    }
                }
            }
            let is_compact = matches!(prompt.as_slice(), [ContentBlock::Text(text)] if super::omp::is_compact(&text.text));
            // OMP ships /compact as a built-in. On cold attach its command
            // notification is asynchronous; verify the command receipt instead.
            if is_compact && !session.is_omp {
                drain_pending_session_metadata_updates(&mut session, false).await?;
                if !session
                    .available_commands
                    .iter()
                    .any(|command| command.name == "compact")
                {
                    return Err(OpenBitFunError::NotImplemented(format!(
                        "ACP agent '{client_id}' does not advertise /compact"
                    )));
                }
            }
            let mut compaction =
                (is_compact && session.is_omp).then(super::omp::CompactionReport::default);
            let active = session
                .active
                .as_ref()
                .ok_or_else(|| OpenBitFunError::service("ACP session was not initialized"))?;
            let remote_session_id = active.session_id().to_string();
            let question_client = resolved.client.clone();
            let questions = admitted_turn
                .filter(|_| question_client.antigravity)
                .map(|turn_id| {
                    question::ActiveQuestions::attach(
                        &question_client.questions,
                        remote_session_id.clone(),
                        &openbitfun_session_id,
                        turn_id,
                        stop_requested.clone(),
                    )
                });
            let (_question_route, mut question_events) = match questions {
                Some((route, events)) => (Some(route), Some(events)),
                None => (None, None),
            };
            let Some(mut prompt) = self.executions.submit_prompt(
                &openbitfun_session_id,
                admitted_turn,
                |message_id| AcpPrompt::start(active, prompt, message_id, deadline, stop_requested),
            ) else {
                return on_event(AcpClientStreamEvent::Cancelled);
            };
            let mut round_tracker = AcpStreamRoundTracker::new();
            let mut tool_call_tracker = AcpToolCallTracker::for_client(resolved.client.antigravity);
            let mut snapshot_tracker = AcpTurnSnapshotTracker::new(
                snapshot_workspace_id,
                snapshot_workspace_root,
                openbitfun_session_id.clone(),
                self.executions.current_turn_index(&openbitfun_session_id),
            );
            let mut antigravity_missing_model_error = false;
            let mut final_round = AcpFinalRound::default();
            let mut received_any_message = false;
            let first_activity_warn_at = tokio::time::Instant::now() + Duration::from_secs(45);
            let mut first_activity_warned = false;

            loop {
                let message = {
                    let active = session.active.as_mut().ok_or_else(|| {
                        OpenBitFunError::service("ACP session was not initialized")
                    })?;
                    tokio::select! {
                        biased;
                        Some(event) = async {
                            match question_events.as_mut() {
                                Some(events) => events.recv().await,
                                None => std::future::pending().await,
                            }
                        } => {
                            received_any_message = true;
                            match event {
                                question::QuestionEvent::Open { identity, params, ready } => {
                                    for event in [
                                        ToolEventData::Started { identity: identity.clone(), params: params.clone(), timeout_seconds: None },
                                        ToolEventData::ConfirmationNeeded { identity, params, timeout_at: None },
                                    ] {
                                        for event in round_tracker.apply(AcpClientStreamEvent::ToolEvent(event)) {
                                            final_round.observe(&event);
                                            on_event(event)?;
                                        }
                                    }
                                    let _ = ready.send(());
                                }
                                question::QuestionEvent::Settled(event) => {
                                    let event = AcpClientStreamEvent::ToolEvent(event);
                                    final_round.observe(&event);
                                    on_event(event)?;
                                }
                            }
                            continue;
                        }
                        () = async {
                            if received_any_message || first_activity_warned {
                                std::future::pending::<()>().await;
                            } else {
                                tokio::time::sleep_until(first_activity_warn_at).await;
                            }
                        } => {
                            first_activity_warned = true;
                            warn!(
                                "ACP prompt has received no events after 45s: client_id={}, session_id={}, remote_session_id={}",
                                resolved.client.client_id, openbitfun_session_id, remote_session_id
                            );
                            continue;
                        }
                        message = prompt.read_update(active) => message.map_err(|error| {
                            provider_prompt_error(error, &resolved.client.client_id)
                        }),
                    }
                };
                received_any_message = true;
                let message = match message {
                    Err(error @ OpenBitFunError::OutcomeUnknown(_)) => {
                        unconfirmed = Some((session, remote_session_id));
                        return Err(error);
                    }
                    result => result?,
                };

                match message {
                    SessionMessage::SessionMessage(dispatch) => {
                        let events = acp_dispatch_to_stream_events_with_tracker(
                            dispatch,
                            &mut tool_call_tracker,
                        )
                        .await?;
                        update_session_from_events(&mut session, &events);
                        if events.iter().any(|e| {
                            matches!(
                                e,
                                AcpClientStreamEvent::ConfigOptionsUpdated(_)
                                    | AcpClientStreamEvent::AvailableCommandsUpdated(_)
                            )
                        }) {
                            if let Some(path) = session_storage_path.as_deref() {
                                if let Err(error) = self
                                    .session_persistence
                                    .save_options(
                                        path,
                                        &openbitfun_session_id,
                                        &session.publish_metadata(),
                                    )
                                    .await
                                {
                                    warn!("Failed to persist ACP session options: session_id={openbitfun_session_id}, error={error}");
                                }
                            }
                        }
                        for mut event in events {
                            snapshot_tracker.observe_event(&mut event).await;
                            if resolved.client.antigravity {
                                if let AcpClientStreamEvent::AgentText(text) = &event {
                                    if text.contains("plan model not specified") {
                                        antigravity_missing_model_error = true;
                                    }
                                }
                            }
                            if let Some(report) = compaction.as_mut() {
                                report.observe(&event);
                            }
                            for event in round_tracker.apply(event) {
                                final_round.observe(&event);
                                on_event(event)?;
                            }
                        }
                    }
                    SessionMessage::StopReason(stop_reason) => {
                        self.executions.settle_prompt(&openbitfun_session_id);
                        drain_pending_turn_updates(
                            &mut session,
                            &mut tool_call_tracker,
                            &mut round_tracker,
                            &mut snapshot_tracker,
                            &mut |event| {
                                if resolved.client.antigravity {
                                    if let AcpClientStreamEvent::AgentText(text) = &event {
                                        if text.contains("plan model not specified") {
                                            antigravity_missing_model_error = true;
                                        }
                                    }
                                }
                                if let Some(report) = compaction.as_mut() {
                                    report.observe(&event);
                                }
                                final_round.observe(&event);
                                on_event(event)
                            },
                        )
                        .await?;
                        let mut compaction_error = None;
                        if !matches!(stop_reason, StopReason::Cancelled) {
                            if let Some(report) = compaction {
                                match report.tokens() {
                                    Ok(Some((before, after))) => {
                                        if let Some(usage) = session.context_usage.as_mut() {
                                            usage.used = after;
                                            on_event(AcpClientStreamEvent::ContextUsageUpdated(
                                                usage.clone(),
                                            ))?;
                                        }
                                        if after >= before {
                                            compaction_error = Some(OpenBitFunError::service(format!(
                                                "OMP compaction did not reduce context ({before} -> {after} tokens)"
                                            )));
                                        }
                                    }
                                    Ok(None) => (),
                                    Err(error) => compaction_error = Some(error),
                                }
                            }
                        }
                        let options = session.publish_metadata();
                        if let Some(path) = session_storage_path.as_deref() {
                            if let Err(error) = self
                                .session_persistence
                                .save_options(path, &openbitfun_session_id, &options)
                                .await
                            {
                                warn!("Failed to persist final ACP session options: session_id={openbitfun_session_id}, error={error}");
                            }
                        }
                        if let Some(error) = compaction_error {
                            return Err(error);
                        }
                        if antigravity_missing_model_error
                            && !matches!(stop_reason, StopReason::Cancelled)
                        {
                            warn!(
                                "Detaching Antigravity ACP session '{}' after missing plan model error",
                                openbitfun_session_id
                            );
                            session.detach();
                            resolved.client.cancel_handles.remove(&resolved.session_key);
                            self.openbitfun_to_remote_session_id
                                .remove(&openbitfun_session_id);
                            self.session_permission_modes.remove(&remote_session_id);
                            session.publish_metadata();
                            return Err(OpenBitFunError::service(
                                "Antigravity failed to start this turn because no plan model was configured by the agent. Retry the connection.",
                            ));
                        }
                        if let Some(error) = final_round.terminal_error(
                            &stop_reason,
                            resolved.client.antigravity,
                        ) {
                            // No detach, restore, or prompt replay. Previously published tool
                            // results belong to this turn; the next prompt is the user's choice.
                            return Err(error);
                        }
                        let event = if matches!(stop_reason, StopReason::Cancelled) {
                            prompt_cancelled = true;
                            AcpClientStreamEvent::Cancelled
                        } else {
                            AcpClientStreamEvent::Completed
                        };
                        on_event(event)?;
                        break;
                    }
                    _ => {}
                }
            }
            Ok(())
        };

        let result = run.await;
        resolved.client.touch();
        if result.is_err() {
            self.executions.settle_prompt(&openbitfun_session_id);
        }
        if let Some((_session_guard, remote_id)) = unconfirmed {
            self.detach_unconfirmed_prompt(
                &resolved,
                &openbitfun_session_id,
                session_storage_path.as_deref(),
                &remote_id,
            )
            .await?;
        } else if prompt_cancelled {
            self.retire_session_owned_connection(&resolved.client, RetireReason::PromptCancelled)
                .await;
        }
        result
    }

    async fn detach_unconfirmed_prompt(
        &self,
        resolved: &ResolvedClientSession,
        openbitfun_session_id: &str,
        session_storage_path: Option<&Path>,
        remote_session_id: &str,
    ) -> OpenBitFunResult<()> {
        self.required_restores
            .insert(resolved.session_key.clone(), remote_session_id.to_string());
        let saved = if let Some(path) = session_storage_path {
            self.session_persistence
                .require_restore(path, openbitfun_session_id, remote_session_id)
                .await
        } else {
            Ok(())
        };
        self.session_permission_modes.remove(remote_session_id);
        resolved
            .client
            .detached_after_stop
            .store(true, Ordering::Release);
        self.stop_connection_instance(&resolved.client, RetireReason::UnconfirmedPrompt)
            .await;
        saved.map_err(|error| {
            warn!("Failed to persist required ACP session restore: session_id={openbitfun_session_id} error={error}");
            OpenBitFunError::OutcomeUnknown(format!(
                "The ACP agent did not confirm the stop. Recovery information could not be saved for the next app start. Check the previous work before retrying in this session: {error}"
            ))
        })
    }

    /// A false receipt means no steering was delivered; the caller may queue a follow-up.
    pub async fn steer_agent_session(
        &self,
        client_id: &str,
        session: &str,
        workspace: &Path,
        text: &str,
    ) -> OpenBitFunResult<bool> {
        let connection_id = session_client_connection_id(client_id, session);
        let Some(client) = self
            .clients
            .get(&connection_id)
            .map(|entry| entry.value().clone())
        else {
            return Ok(false);
        };
        let protocol = if client.extension_steering.get().copied().unwrap_or(false) {
            Steering::Extension
        } else if client
            .antigravity_capabilities
            .get()
            .is_some_and(|c| c.prompt_steering)
        {
            Steering::Prompt
        } else {
            return Ok(false);
        };
        let session_key = build_session_key(session, client_id, workspace);
        let Some(handle) = client
            .cancel_handles
            .get(&session_key)
            .map(|entry| entry.value().clone())
        else {
            return Ok(false);
        };
        protocol
            .send(&self.executions, session, &handle, text)
            .await
    }

    pub async fn cancel_agent_session(
        self: &Arc<Self>,
        client_id: &str,
        workspace_path: Option<String>,
        openbitfun_session_id: String,
        expected_turn_id: Option<&str>,
    ) -> OpenBitFunResult<()> {
        if self
            .executions
            .cancel_pending(&openbitfun_session_id, expected_turn_id)
        {
            return Ok(());
        }
        let connection_id = session_client_connection_id(client_id, &openbitfun_session_id);
        let client = self
            .clients
            .get(&connection_id)
            .map(|entry| entry.clone())
            .ok_or_else(|| {
                OpenBitFunError::service(format!("ACP client is not running: {}", client_id))
            })?;
        client.touch();

        let cwd = workspace_path
            .map(PathBuf::from)
            .or_else(|| std::env::current_dir().ok())
            .ok_or_else(|| OpenBitFunError::validation("Workspace path is required".to_string()))?;
        let session_key = build_session_key(&openbitfun_session_id, client_id, &cwd);
        let handle = client.cancel_handles.get(&session_key).ok_or_else(|| {
            OpenBitFunError::NotFound(format!(
                "ACP session is not active for client '{}' in workspace '{}'",
                client_id,
                cwd.display()
            ))
        })?;

        self.executions
            .cancel(&openbitfun_session_id, expected_turn_id, || {
                handle.cancel().map_err(|error| error.to_string())
            })
            .map_err(OpenBitFunError::service)
    }

    pub async fn cancel_openbitfun_session(
        self: &Arc<Self>,
        openbitfun_session_id: &str,
    ) -> OpenBitFunResult<bool> {
        if self.executions.cancel_pending(openbitfun_session_id, None) {
            return Ok(true);
        }
        if self.executions.has_session(openbitfun_session_id)
            && !self.executions.is_running(openbitfun_session_id)
        {
            return Ok(false);
        }
        let session_key_prefix = format!("{}:", openbitfun_session_id);
        for client in self.clients.iter().map(|entry| entry.value().clone()) {
            let handle = client
                .cancel_handles
                .iter()
                .find(|entry| entry.key().starts_with(&session_key_prefix))
                .map(|entry| entry.value().clone());

            if let Some(handle) = handle {
                return self
                    .executions
                    .cancel(openbitfun_session_id, None, || {
                        handle.cancel().map_err(|error| error.to_string())
                    })
                    .map(|()| true)
                    .map_err(OpenBitFunError::service);
            }
        }

        Ok(false)
    }

    async fn hydrate_session_launch_state(
        &self,
        client_id: &str,
        openbitfun_session_id: &str,
        remote_connection_id: Option<&str>,
        session_storage_path: Option<&Path>,
    ) {
        let Some(storage_path) = session_storage_path else {
            return;
        };
        let connection_id = session_client_connection_id(client_id, openbitfun_session_id);
        if self.clients.contains_key(&connection_id) {
            return;
        }
        let Ok(Some(record)) = self
            .session_persistence
            .manager
            .load_session_metadata(storage_path, openbitfun_session_id)
            .await
        else {
            return;
        };
        let Some(custom) = record.custom_metadata.as_ref() else {
            return;
        };
        let (profile_dir, model_id, reasoning_preset, _saved_account_id) =
            super::session_persistence::read_launch_overrides(custom);
        let overrides = AcpSessionLaunchOverrides {
            profile_dir,
            model_id,
            reasoning_preset,
            fast_mode: None,
        };
        if !overrides.is_empty() {
            if record.turn_count > 0
                || record.message_count > 0
                || super::session_persistence::read_seed_history_context_pending(custom)
            {
                self.session_model_fallback_allowed
                    .insert(openbitfun_session_id.to_string(), ());
            }
            // The saved session selection wins over assistant/workspace launch defaults.
            self.update_session_launch_preferences(openbitfun_session_id, overrides.model_id.clone(), overrides.reasoning_preset.clone());
            self.register_session_launch_overrides_default(openbitfun_session_id, overrides);
        }
        let _ = remote_connection_id;
    }

    async fn build_session_mcp_servers(
        &self,
        client: &AcpClientConnection,
        cwd: &Path,
    ) -> Vec<McpServer> {
        if client.remote_connection_id.is_some() {
            return Vec::new();
        }
        let extra = self.extra_mcp_servers.read().await;
        let mut servers: Vec<McpServer> = extra
            .iter()
            .map(|s| {
                let mut stdio = McpServerStdio::new(s.name.clone(), s.command.clone());
                if !s.args.is_empty() {
                    stdio = stdio.args(s.args.clone());
                }
                if !s.env.is_empty() {
                    stdio = stdio.env(
                        s.env
                            .iter()
                            .map(|(k, v)| EnvVariable::new(k.clone(), v.clone()))
                            .collect(),
                    );
                }
                McpServer::Stdio(stdio)
            })
            .collect();
        drop(extra);
        if let Some(resolver) = self.workspace_http_mcp_resolver.read().await.as_ref() {
            for s in resolver(cwd) {
                let mut http = McpServerHttp::new(s.name, s.url);
                if !s.headers.is_empty() {
                    http = http.headers(
                        s.headers
                            .into_iter()
                            .map(|(k, v)| HttpHeader::new(k, v))
                            .collect(),
                    );
                }
                servers.push(McpServer::Http(http));
            }
        }
        servers
    }

    async fn resolve_client_session(
        self: &Arc<Self>,
        client_id: &str,
        workspace_path: Option<String>,
        remote_connection_id: Option<&str>,
        openbitfun_session_id: &str,
    ) -> OpenBitFunResult<(Arc<AcpClientConnection>, PathBuf, String)> {
        let connection_id = session_client_connection_id(client_id, openbitfun_session_id);
        let session_overrides = self
            .session_launch_overrides
            .get(openbitfun_session_id)
            .map(|entry| entry.clone());
        let preferred_account_id = self
            .session_antigravity_account_ids
            .get(openbitfun_session_id)
            .map(|entry| entry.clone());
        self.start_client_connection(
            &connection_id,
            client_id,
            workspace_path.as_deref(),
            remote_connection_id,
            session_overrides.as_ref(),
            preferred_account_id.as_deref(),
        )
        .await?;
        let client = self
            .clients
            .get(&connection_id)
            .map(|entry| entry.clone())
            .ok_or_else(|| {
                OpenBitFunError::service(format!("ACP client is not running: {}", client_id))
            })?;
        client.touch();

        let cwd = workspace_path
            .map(PathBuf::from)
            .or_else(|| std::env::current_dir().ok())
            .ok_or_else(|| OpenBitFunError::validation("Workspace path is required".to_string()))?;
        let session_key = build_session_key(openbitfun_session_id, client_id, &cwd);
        Ok((client, cwd, session_key))
    }

    async fn resolve_or_create_client_session(
        self: &Arc<Self>,
        client_id: &str,
        workspace_path: Option<String>,
        remote_connection_id: Option<&str>,
        openbitfun_session_id: &str,
    ) -> OpenBitFunResult<ResolvedClientSession> {
        let (client, cwd, session_key) = self
            .resolve_client_session(
                client_id,
                workspace_path,
                remote_connection_id,
                openbitfun_session_id,
            )
            .await?;
        let session = client
            .sessions
            .entry(session_key.clone())
            .or_insert_with(AcpSessionHandle::new)
            .clone();
        Ok(ResolvedClientSession {
            client,
            cwd,
            session_key,
            session,
        })
    }

    // A prompt or metadata request can already be waiting behind the turn
    // that retired this connection. Rebind before submitting any ACP request.
    async fn lock_current_session(
        self: &Arc<Self>,
        resolved: &mut ResolvedClientSession,
        openbitfun_session_id: &str,
        remote_connection_id: Option<&str>,
    ) -> OpenBitFunResult<OwnedMutexGuard<AcpRemoteSession>> {
        loop {
            let session = resolved.session.protocol.clone().lock_owned().await;
            // Pair prompt/RPC admission with the idle-stop status gate. A new
            // protocol owner either vetoes its final check or sees the detach
            // before submitting anything to the old transport.
            {
                let _admission = resolved.client.status.read().await;
                if !resolved.client.detached_after_stop.load(Ordering::Acquire) {
                    return Ok(session);
                }
            }
            drop(session);
            *resolved = self
                .resolve_or_create_client_session(
                    &resolved.client.client_id,
                    Some(resolved.cwd.to_string_lossy().into_owned()),
                    remote_connection_id,
                    openbitfun_session_id,
                )
                .await?;
        }
    }

    async fn ensure_remote_session(
        self: &Arc<Self>,
        client: &Arc<AcpClientConnection>,
        session_key: &str,
        cwd: &Path,
        openbitfun_session_id: &str,
        session_storage_path: Option<&Path>,
        session: &mut AcpRemoteSession,
    ) -> OpenBitFunResult<()> {
        if session.active.is_some() {
            let cwd_changed = session
                .bound_cwd
                .as_deref()
                .is_some_and(|bound| !cwd_paths_equivalent(bound, cwd));
            if !cwd_changed {
                return Ok(());
            }
            // Detach the previous ActiveSession before re-attaching on a new cwd so
            // its DynamicHandlerRegistration is unregistered on the connection first
            // and cannot steal session/update notifications from the replacement.
            session.detach();
            client.cancel_handles.remove(session_key);
        }
        let cx = client.connection().await?;
        let recovery_id = self.required_restores.get(session_key).map(|id| id.clone());
        let record = match session_storage_path {
            Some(path) => {
                self.session_persistence
                    .manager
                    .load_session_metadata(path, openbitfun_session_id)
                    .await?
            }
            None => None,
        };
        session.thought_ack_pending |= record.as_ref().and_then(|m| m.custom_metadata.as_ref())
            .and_then(|custom| custom.get(super::session_persistence::SELECTION_UNCONFIRMED))
            .and_then(serde_json::Value::as_bool).unwrap_or(false);
        let (saved_id, saved_required) = record
            .as_ref()
            .and_then(|m| m.custom_metadata.as_ref())
            .map(super::session_persistence::read_remote_binding)
            .unwrap_or_default();
        if !self
            .session_launch_overrides
            .contains_key(openbitfun_session_id)
        {
            if let Some((profile_dir, model_id, reasoning_preset, _account_id)) = record
                .as_ref()
                .and_then(|m| m.custom_metadata.as_ref())
                .map(super::session_persistence::read_launch_overrides)
            {
                self.register_session_launch_overrides(
                    openbitfun_session_id,
                    AcpSessionLaunchOverrides {
                        profile_dir,
                        model_id,
                        reasoning_preset,
                        fast_mode: None,
                    },
                );
            }
        }
        let require_restore = recovery_id.is_some() || saved_required;
        let persisted_remote_session_id = recovery_id.or(saved_id);
        let has_prior_turns = record
            .as_ref()
            .is_some_and(|meta| meta.turn_count > 0 || meta.message_count > 0);
        let has_persisted_seed_pending = record
            .as_ref()
            .and_then(|meta| meta.custom_metadata.as_ref())
            .is_some_and(super::session_persistence::read_seed_history_context_pending);
        if has_prior_turns || has_persisted_seed_pending {
            self.session_model_fallback_allowed
                .insert(openbitfun_session_id.to_string(), ());
        }
        let has_history_gap = record
            .as_ref()
            .is_some_and(AcpSessionPersistence::has_history_gap);
        // A replay that already failed to repair this gap would fail again until
        // the local history changes, so only a metadata read is needed.
        let repair_history = has_history_gap
            && !record
                .as_ref()
                .is_some_and(AcpSessionPersistence::repair_already_attempted);
        if (has_history_gap || require_restore) && persisted_remote_session_id.is_none() {
            return Err(OpenBitFunError::session("The saved ACP conversation has no original agent session ID. Its local history is available, but the agent cannot reattach to it."));
        }
        let capabilities = client.agent_capabilities.read().await;
        let mut strategies = preferred_resume_strategies(
            capabilities.as_ref(),
            persisted_remote_session_id.as_deref(),
            require_restore,
        );
        if repair_history && capabilities.as_ref().is_some_and(|caps| caps.load_session) {
            strategies.retain(|step| *step != AcpRemoteSessionStrategy::Load);
            strategies.insert(0, AcpRemoteSessionStrategy::Load);
        }
        drop(capabilities);
        let mut strategies = strategies.into_iter().peekable();
        let mut last_resume_error = None;
        let mut retried_strategy = None;
        let mut recovered_from_missing_remote = false;
        let mut antigravity_model_retries = 0u32;

        loop {
            let strategy = match retried_strategy.take() {
                Some(strategy) => strategy,
                None => match strategies.next() {
                    Some(strategy) => strategy,
                    None => break,
                },
            };
            // ACP v1 delivers the entire transcript before answering session/load.
            // Register the actual session receiver before sending that request.
            let mut existing = if strategy != AcpRemoteSessionStrategy::New {
                persisted_remote_session_id
                    .as_ref()
                    .map(|id| cx.attach_session(NewSessionResponse::new(id.to_owned()), Vec::new()))
                    .transpose()
                    .map_err(protocol_error)?
            } else {
                None
            };
            let mut replay = None;
            let response = match strategy {
                AcpRemoteSessionStrategy::Load | AcpRemoteSessionStrategy::Resume => {
                    let Some(remote_id) = persisted_remote_session_id.as_deref() else {
                        continue;
                    };
                    if strategy == AcpRemoteSessionStrategy::Load {
                        let mcp_servers = self.build_session_mcp_servers(client, cwd).await;
                        let receiver = existing.as_mut().expect("saved session receiver");
                        self.run_startup_step(
                            client,
                            strategy.startup_phase_name(),
                            SESSION_LOAD_TIMEOUT,
                            replay::load(
                                self,
                                client,
                                &cx,
                                remote_id,
                                cwd,
                                mcp_servers,
                                receiver,
                                openbitfun_session_id,
                                repair_history,
                            ),
                        )
                        .await
                        .map(|(response, history)| {
                            replay = Some(history);
                            new_session_response_from_load(remote_id, response)
                        })
                    } else {
                        let mcp_servers = self.build_session_mcp_servers(client, cwd).await;
                        let mut req = ResumeSessionRequest::new(remote_id.to_owned(), cwd);
                        if !mcp_servers.is_empty() {
                            req = req.mcp_servers(mcp_servers);
                        }
                        self.run_startup_step(
                            client,
                            strategy.startup_phase_name(),
                            client.startup_timeout,
                            cx.send_request(req).block_task(),
                        )
                        .await
                        .map(|response| new_session_response_from_resume(remote_id, response))
                    }
                }
                AcpRemoteSessionStrategy::New => {
                    let mut req = NewSessionRequest::new(cwd);
                    let servers = self.build_session_mcp_servers(client, cwd).await;
                    if !servers.is_empty() {
                        req = req.mcp_servers(servers);
                    }
                    self.run_startup_step(
                        client,
                        strategy.startup_phase_name(),
                        client.startup_timeout,
                        cx.send_request(req).block_task(),
                    )
                    .await
                }
            };
            let response = match response {
                Ok(response) => response,
                Err(error) => {
                    let message_lower = error.message.to_lowercase();
                    let data_lower = error
                        .data
                        .as_ref()
                        .map(|value| value.to_string().to_lowercase())
                        .unwrap_or_default();
                    if client.antigravity && message_lower.contains("already being loaded") {
                        return Err(protocol_error(error));
                    }
                    let is_resource_not_found = matches!(error.code, ErrorCode::ResourceNotFound)
                        || message_lower.contains("session not found")
                        || data_lower.contains("session not found");
                    let resume_suggests_load = strategy == AcpRemoteSessionStrategy::Resume
                        && (matches!(error.code, ErrorCode::InternalError)
                            || message_lower.contains("session/load")
                            || message_lower.contains("failed to read session")
                            || data_lower.contains("session/load")
                            || data_lower.contains("failed to read session"));
                    let can_try_another_method = matches!(
                        error.code,
                        ErrorCode::MethodNotFound | ErrorCode::ResourceNotFound
                    ) || resume_suggests_load;
                    let error = protocol_error(error);
                    if require_restore && (!can_try_another_method || strategies.peek().is_none()) {
                        last_resume_error = Some(error.to_string());
                        break;
                    }
                    if strategies.peek().is_none() {
                        if strategy != AcpRemoteSessionStrategy::New
                            && is_resource_not_found
                            && !has_history_gap
                            && !recovered_from_missing_remote
                        {
                            warn!(
                                "ACP remote session was not found on agent; recovering into a fresh remote session: client_id={}, openbitfun_session_id={}, missing_remote_session_id={:?}, error={}",
                                client.id, openbitfun_session_id, persisted_remote_session_id, error
                            );
                            if let Some(model_id) =
                                openbitfun_core::service::session::acp_model_id_from_custom_metadata(
                                    record.as_ref().and_then(|m| m.custom_metadata.as_ref()),
                                )
                            {
                                self.register_session_launch_overrides_default(
                                    openbitfun_session_id,
                                    AcpSessionLaunchOverrides {
                                        profile_dir: None,
                                        model_id: Some(model_id),
                                        reasoning_preset: None,
                                        fast_mode: None,
                                    },
                                );
                            }
                            self.session_model_fallback_allowed
                                .insert(openbitfun_session_id.to_string(), ());
                            recovered_from_missing_remote = true;
                            last_resume_error = Some(error.to_string());
                            retried_strategy = Some(AcpRemoteSessionStrategy::New);
                            continue;
                        }
                        if strategy == AcpRemoteSessionStrategy::New
                            && persisted_remote_session_id.is_none()
                            && session.active.is_none()
                        {
                            self.retire_session_owned_connection(
                                client,
                                RetireReason::SessionInitFailed,
                            )
                            .await;
                        }
                        return Err(error);
                    }
                    if !can_try_another_method {
                        if strategy == AcpRemoteSessionStrategy::New
                            && persisted_remote_session_id.is_none()
                            && session.active.is_none()
                        {
                            self.retire_session_owned_connection(
                                client,
                                RetireReason::SessionInitFailed,
                            )
                            .await;
                        }
                        return Err(error);
                    }
                    warn!(
                        "ACP session {} failed, falling back: client_id={}, remote_session_id={:?}, error={}",
                        strategy.as_str(), client.id, persisted_remote_session_id, error
                    );
                    last_resume_error = Some(error.to_string());
                    continue;
                }
            };

            if let Err(error) = self
                .attach_remote_session(
                    client,
                    session_key,
                    openbitfun_session_id,
                    session_storage_path,
                    session,
                    response,
                    existing,
                    cwd,
                    replay,
                    strategy,
                    last_resume_error.clone(),
                    require_restore,
                    recovered_from_missing_remote && has_prior_turns,
                )
                .await
            {
                let no_reported_models = {
                    let options = session.model_options();
                    options.available_models.is_empty()
                        && options
                            .current_model_id
                            .as_ref()
                            .is_none_or(|id| id.trim().is_empty())
                };
                let retryable = (client.antigravity || client.client_id == "omp")
                    && strategy == AcpRemoteSessionStrategy::New
                    && (persisted_remote_session_id.is_none() || recovered_from_missing_remote)
                    && no_reported_models
                    && antigravity_model_retries < ANTIGRAVITY_MODEL_RETRY_LIMIT;
                if !retryable {
                    if strategy == AcpRemoteSessionStrategy::New
                        && persisted_remote_session_id.is_none()
                        && session.active.is_none()
                    {
                        self.retire_session_owned_connection(
                            client,
                            RetireReason::SessionInitFailed,
                        )
                        .await;
                    }
                    return Err(error);
                }
                antigravity_model_retries += 1;
                warn!(
                    "Antigravity started a session without models, retrying creation ({antigravity_model_retries}/{ANTIGRAVITY_MODEL_RETRY_LIMIT}): client_id={}",
                    client.client_id
                );
                retried_strategy = Some(strategy);
                tokio::time::sleep(ANTIGRAVITY_MODEL_RETRY_BACKOFF).await;
                continue;
            }
            if require_restore {
                self.required_restores.remove(session_key);
            }
            return Ok(());
        }

        if let Some(error) = last_resume_error {
            return Err(OpenBitFunError::session(format!(
                "Could not restore the original ACP session. Retry this chat to load its history, or start a new chat to continue separately. Reason: {error}"
            )));
        }
        let reason = if require_restore {
            "The previous ACP turn has an unknown outcome, and this agent does not support loading its saved session."
        } else {
            "This ACP agent does not support resuming or loading a saved session."
        };
        Err(OpenBitFunError::session(format!(
            "{reason} Your local history is available here. Start a new chat to continue with this agent."
        )))
    }

    async fn run_startup_step<T, F>(
        self: &Arc<Self>,
        client: &Arc<AcpClientConnection>,
        phase: &'static str,
        timeout: Duration,
        future: F,
    ) -> Result<T, Error>
    where
        F: Future<Output = Result<T, Error>>,
    {
        let started_at = Instant::now();
        let result = tokio::time::timeout(timeout, future).await;
        debug!(
            "ACP startup phase completed: client_id={} connection_id={} phase={} duration_ms={} succeeded={}",
            client.client_id, client.id, phase, elapsed_ms_u64(started_at), matches!(&result, Ok(Ok(_)))
        );
        match result {
            Ok(result) => result,
            Err(_) => Err(self
                .retire_timed_out_connection(client, phase, timeout)
                .await),
        }
    }

    async fn retire_timed_out_connection(
        &self,
        client: &Arc<AcpClientConnection>,
        phase: &str,
        timeout: Duration,
    ) -> Error {
        warn!(
            "ACP client startup timed out: {} phase={} timeout_secs={}",
            client.diagnostics,
            phase,
            timeout.as_secs()
        );
        client.detached_after_stop.store(true, Ordering::Release);
        self.stop_connection_instance(client, RetireReason::StartupTimeout)
            .await;
        agent_client_protocol::util::internal_error(startup_timeout_error_message(
            &client.client_id,
            phase,
            timeout,
        ))
    }

    #[allow(clippy::too_many_arguments)]
    async fn attach_remote_session(
        &self,
        client: &Arc<AcpClientConnection>,
        session_key: &str,
        openbitfun_session_id: &str,
        session_storage_path: Option<&Path>,
        session: &mut AcpRemoteSession,
        response: NewSessionResponse,
        existing: Option<ActiveSession<'static, Agent>>,
        cwd: &Path,
        replay: Option<replay::History>,
        strategy: AcpRemoteSessionStrategy,
        last_resume_error: Option<String>,
        require_restore: bool,
        seed_history_context_pending: bool,
    ) -> OpenBitFunResult<()> {
        session.is_omp = client.client_id == "omp";
        session.is_antigravity = client.antigravity;
        let models = response.models.clone();
        let config_options = response.config_options.clone();
        let active = match existing {
            Some(active) => active,
            None => client
                .connection()
                .await?
                .attach_session(response, Vec::new())
                .map_err(protocol_error)?,
        };
        let metadata = if let Some(mut history) = replay {
            let metadata = std::mem::take(&mut history.metadata);
            if let Some(path) = session_storage_path {
                // Writers of this session's history take the same gate.
                let gate = self.turn_gate(openbitfun_session_id);
                let _write = gate.lock().await;
                history
                    .reconcile(&self.session_persistence, path, openbitfun_session_id)
                    .await?;
            }
            metadata
        } else {
            Vec::new()
        };
        let remote_session_id = active.session_id().to_string();
        if client.connection.read().await.is_some() {
            let effective_permission_mode = self
                .openbitfun_session_permission_modes
                .get(openbitfun_session_id)
                .map(|entry| *entry.value())
                .unwrap_or(client.config.permission_mode);
            self.openbitfun_to_remote_session_id
                .insert(openbitfun_session_id.to_string(), remote_session_id.clone());
            self.session_permission_modes
                .insert(remote_session_id.clone(), effective_permission_mode);
            client.cancel_handles.insert(
                session_key.to_string(),
                AcpCancelHandle::new(&active, session.stop_requested.clone()),
            );
            if client.antigravity
                && client
                    .config
                    .args
                    .iter()
                    .any(|arg| arg == "--process-per-session")
            {
                client.diagnostics.observe_worker();
            }
            session.activity_scope = Some(client.activity.attach(&remote_session_id));
            session.active = Some(active);
            session.bound_cwd = Some(cwd.to_path_buf());
            session.antigravity_capabilities = client.antigravity_capabilities.get().copied();
        }
        if client.antigravity {
            session.config_options = config_options.unwrap_or_default();
            session.models = models;
            update_session_from_events(session, &metadata);
            session.antigravity_skills = discover_antigravity_skills(client, cwd).await;
        } else {
            update_session_from_events(session, &metadata);
            session.models = models;
            if let Some(options) = config_options {
                session.config_options = options;
            }
        }
        drain_pending_session_metadata_updates(session, true).await?;

        let mut model_error = None;
        let mut model_fell_back = false;
        let mut reasoning_fell_back = false;
        let mut fallback_persisted_model = None;
        let allow_model_fallback =
            self.session_model_fallback_allowed.contains_key(openbitfun_session_id);
        if strategy == AcpRemoteSessionStrategy::New {
            let preferred_reasoning = self
                .session_launch_overrides
                .get(openbitfun_session_id)
                .and_then(|entry| entry.reasoning_preset.clone());
            let preferred_model = self
                .session_launch_overrides
                .get(openbitfun_session_id)
                .and_then(|entry| entry.model_id.clone())
                .or_else(|| {
                    client
                        .config
                        .default_model
                        .as_deref()
                        .map(str::trim)
                        .filter(|value| !value.is_empty())
                        .map(ToOwned::to_owned)
                });
            if let Some(model_id) = preferred_model {
                let target_model_id = resolve_compatible_advertised_model(
                    &session.model_options(),
                    &model_id,
                    preferred_reasoning.as_deref(),
                );
                if target_model_id != model_id {
                    if let Some(mut entry) = self.session_launch_overrides.get_mut(openbitfun_session_id) {
                        entry.model_id = Some(target_model_id.clone());
                    }
                    fallback_persisted_model = Some(target_model_id.clone());
                }
                match session.apply_model(&target_model_id).await {
                    Ok(()) => {
                        model_error = match drain_pending_session_metadata_updates(session, false).await {
                            Ok(_) => session.require_current_model(Some(&target_model_id)).err(),
                            Err(error) => Some(error),
                        };
                    }
                    Err(error) => {
                        let current_options = session.model_options();
                        let has_advertised_models = !current_options.available_models.is_empty()
                            || current_options
                                .current_model_id
                                .as_ref()
                                .is_some_and(|id| !id.trim().is_empty());
                        if allow_model_fallback && has_advertised_models {
                            warn!(
                                "Preserved ACP model '{target_model_id}' is not supported by active session/account '{openbitfun_session_id}'; falling back to default model {:?}: {error}",
                                current_options.current_model_id
                            );
                            if let Some(mut entry) = self.session_launch_overrides.get_mut(openbitfun_session_id) {
                                entry.model_id.clone_from(&current_options.current_model_id);
                            }
                            fallback_persisted_model = current_options.current_model_id.clone();
                            model_fell_back = true;
                        } else {
                            warn!("Failed to apply default/override model '{target_model_id}' for ACP session '{openbitfun_session_id}': {error}");
                            model_error = Some(error);
                        }
                    }
                }
            }
        }
        if client.antigravity || client.client_id == "omp" {
            let options = session.model_options();
            if options.available_models.is_empty()
                && !options
                    .current_model_id
                    .as_ref()
                    .is_some_and(|id| !id.trim().is_empty())
            {
                let label = if client.client_id == "omp" {
                    "OMP"
                } else {
                    "Antigravity"
                };
                session.detach();
                client.cancel_handles.remove(session_key);
                self.openbitfun_to_remote_session_id
                    .remove(openbitfun_session_id);
                self.session_permission_modes.remove(&remote_session_id);
                session.publish_metadata();
                return Err(model_error.unwrap_or_else(|| {
                    OpenBitFunError::service(format!(
                        "{label} did not report a model for this session. Retry the connection."
                    ))
                }));
            }
        }
        if strategy == AcpRemoteSessionStrategy::New {
            let overrides = self.session_launch_overrides.get(openbitfun_session_id).map(|o| o.clone());
            let error = match overrides {
                Some(o) if o.model_id.is_some() && model_error.is_some() => model_error,
                Some(o) if o.reasoning_preset.is_some() => {
                    let preset = o.reasoning_preset.as_deref().unwrap();
                    match session.apply_initial_thought(preset).await {
                        Ok(()) => None,
                        Err(err) if allow_model_fallback => {
                            warn!(
                                "Preserved ACP reasoning preset '{preset}' is not supported by active model in session '{openbitfun_session_id}'; clearing preset: {err}"
                            );
                            if let Some(mut entry) = self.session_launch_overrides.get_mut(openbitfun_session_id) {
                                entry.reasoning_preset = None;
                            }
                            reasoning_fell_back = true;
                            None
                        }
                        Err(err) => Some(err),
                    }
                }
                _ => None,
            };
            // A failed explicit draft setting must not fall through into a paid
            // prompt with the engine default, now or on the next setup attempt.
            if let Some(error) = error {
                session.active = None;
                client.cancel_handles.remove(session_key);
                self.openbitfun_to_remote_session_id.remove(openbitfun_session_id);
                self.session_permission_modes.remove(&remote_session_id);
                session.publish_metadata();
                return Err(error);
            }
        }
        if let Some(session_storage_path) = session_storage_path {
            if let Err(error) = self
                .session_persistence
                .update_remote_session_state(
                    session_storage_path,
                    openbitfun_session_id,
                    &remote_session_id,
                    strategy.as_str(),
                    last_resume_error,
                    client.antigravity_account_id.get().map(String::as_str),
                    seed_history_context_pending.then_some(true),
                    require_restore,
                )
                .await
            {
                session.detach();
                client.cancel_handles.remove(session_key);
                self.openbitfun_to_remote_session_id
                    .remove(openbitfun_session_id);
                self.session_permission_modes.remove(&remote_session_id);
                session.publish_metadata();
                return Err(error);
            }
        }
        if strategy == AcpRemoteSessionStrategy::New {
            let preferred_fast_mode = self.session_launch_overrides
                .get(openbitfun_session_id).and_then(|entry| entry.fast_mode);
            if let Some(fast_enabled) = preferred_fast_mode {
                let fast_target = session.config_options.iter().find_map(|opt| {
                    let id = opt.id.to_string();
                    let is_fast = id.eq_ignore_ascii_case("fast-mode")
                        || id.eq_ignore_ascii_case("fast_mode")
                        || id.eq_ignore_ascii_case("service_tier");
                    if !is_fast {
                        return None;
                    }
                    let val = match &opt.kind {
                        agent_client_protocol::schema::SessionConfigKind::Boolean(_) => {
                            Some(SessionConfigOptionValue::boolean(fast_enabled))
                        }
                        agent_client_protocol::schema::SessionConfigKind::Select(select) => {
                            let preferred: &[&str] = if fast_enabled {
                                &["on", "priority", "fast", "true"]
                            } else {
                                &["off", "default", "standard", "false"]
                            };
                            let matched = match &select.options {
                                agent_client_protocol::schema::SessionConfigSelectOptions::Ungrouped(items) => {
                                    preferred.iter().find_map(|cand| {
                                        items
                                            .iter()
                                            .find(|item| item.value.to_string().eq_ignore_ascii_case(cand))
                                            .map(|item| item.value.to_string())
                                    })
                                }
                                agent_client_protocol::schema::SessionConfigSelectOptions::Grouped(groups) => {
                                    preferred.iter().find_map(|cand| {
                                        groups
                                            .iter()
                                            .flat_map(|g| g.options.iter())
                                            .find(|item| item.value.to_string().eq_ignore_ascii_case(cand))
                                            .map(|item| item.value.to_string())
                                    })
                                }
                                _ => None,
                            };
                            matched.map(SessionConfigOptionValue::value_id)
                        }
                        _ => None,
                    }?;
                    Some((id, val))
                });
                if let (Some((config_id, value)), Some(active)) =
                    (fast_target, session.active.as_ref())
                {
                    let connection = active.connection();
                    let remote_sid = active.session_id().to_string();
                    match tokio::time::timeout(
                        SESSION_RPC_TIMEOUT,
                        connection
                            .send_request(SetSessionConfigOptionRequest::new(
                                remote_sid,
                                config_id.clone(),
                                value,
                            ))
                            .block_task(),
                    )
                    .await
                    .map_err(|_| {
                        OpenBitFunError::Timeout(format!(
                            "ACP initial fast-mode timed out after {}s",
                            SESSION_RPC_TIMEOUT.as_secs()
                        ))
                    })
                    .and_then(|res| res.map_err(protocol_error))
                    {
                        Ok(response) => {
                            session.config_options = response.config_options;
                        }
                        Err(error) => {
                            warn!("Failed to apply initial fast-mode ({fast_enabled}) on '{config_id}' for session '{openbitfun_session_id}': {error}");
                        }
                    }
                }
            }
        }
        let options = session.publish_metadata();
        if client.remote_connection_id.is_none() && !options.available_models.is_empty() {
            let cache_key = client_model_catalog_cache_key(
                &client.client_id,
                client.antigravity_account_id.get().map(String::as_str),
            );
            self.save_cached_client_models(&cache_key, &options.available_models);
        }
        if let Some(path) = session_storage_path {
            if model_fell_back || reasoning_fell_back || fallback_persisted_model.is_some() {
                let _ = self
                    .session_persistence
                    .update_fallback_launch_selection(
                        path,
                        openbitfun_session_id,
                        fallback_persisted_model.as_deref(),
                        reasoning_fell_back,
                    )
                    .await;
            }
            self.session_persistence
                .save_options(path, openbitfun_session_id, &options)
                .await?;
        }
        Ok(())
    }

    async fn load_configs(&self) -> OpenBitFunResult<HashMap<String, AcpClientConfig>> {
        Ok(self.load_config_file().await?.acp_clients)
    }

    async fn load_config_file(&self) -> OpenBitFunResult<AcpClientConfigFile> {
        parse_config_value(self.load_config_value().await?)
    }

    async fn load_config_value(&self) -> OpenBitFunResult<serde_json::Value> {
        Ok(self
            .config_service
            .get_config::<serde_json::Value>(Some(CONFIG_PATH))
            .await
            .unwrap_or_else(|_| json!({ "acpClients": {} })))
    }

    async fn register_configured_tools(
        self: &Arc<Self>,
        #[cfg_attr(not(feature = "legacy-tool-registry"), allow(unused_variables))]
        configs: &HashMap<String, AcpClientConfig>,
    ) {
        #[cfg(feature = "legacy-tool-registry")]
        {
            let registry = get_global_tool_registry();
            let mut registry = registry.write().await;
            registry.unregister_tools_by_prefix(ACP_TOOL_PREFIX);

            let tools = configs
                .iter()
                .filter(|(_, config)| config.enabled && config.subagent.enabled)
                .map(|(id, config)| {
                    Arc::new(AcpAgentTool::new(id.clone(), config.clone(), self.clone()))
                        as Arc<dyn openbitfun_core::agentic::tools::framework::Tool>
                })
                .collect::<Vec<_>>();

            for tool in tools {
                debug!("Registering ACP client tool: name={}", tool.name());
                registry.register_tool(tool);
            }
        }
    }

    async fn handle_permission_request(
        self: Arc<Self>,
        request: RequestPermissionRequest,
        connection: &AcpClientConnection,
    ) -> Result<RequestPermissionResponse, Error> {
        let session_id = request.session_id.to_string();
        // Question choices are not tool approvals; classify before consulting policy.
        let permission_mode = if connection.antigravity {
            match antigravity::permission_request(&request) {
                Some(question) => {
                    return handle_interaction(question?, connection, &session_id).await;
                }
                None => self
                    .session_permission_modes
                    .get(&session_id)
                    .map(|entry| *entry.value())
                    .unwrap_or(connection.config.permission_mode),
            }
        } else {
            self.permission_mode_for_session(&session_id, connection.config.permission_mode)
        };

        match permission_mode {
            AcpClientPermissionMode::AllowOnce => {
                return Ok(select_permission_by_kind(
                    &request,
                    PermissionOptionKind::AllowOnce,
                    true,
                ));
            }
            AcpClientPermissionMode::RejectOnce => {
                return Ok(select_permission_by_kind(
                    &request,
                    PermissionOptionKind::RejectOnce,
                    false,
                ));
            }
            AcpClientPermissionMode::ReadOnly => {
                return Ok(if is_readonly_permission_request_allowed(&request) {
                    select_permission_by_kind(&request, PermissionOptionKind::AllowOnce, true)
                } else {
                    select_permission_by_kind(&request, PermissionOptionKind::RejectOnce, false)
                });
            }
            AcpClientPermissionMode::Ask => {}
        }

        let permission_id = format!("acp_permission_{}", uuid::Uuid::new_v4());
        let (tx, rx) = oneshot::channel();
        self.pending_permissions.insert(
            permission_id.clone(),
            PendingPermission {
                sender: tx,
                options: request.options.clone(),
            },
        );

        let options = if connection.antigravity {
            serde_json::Value::Array(
                request
                    .options
                    .iter()
                    .map(antigravity::permission_option)
                    .collect(),
            )
        } else {
            json!(request.options)
        };
        let payload = json!({
            "permissionId": permission_id,
            "sessionId": session_id,
            "toolCall": request.tool_call,
            "options": options,
        });

        if let Err(error) = emit_global_event(BackendEvent::Custom {
            event_name: "backend-event-acppermissionrequest".to_string(),
            payload,
        })
        .await
        {
            warn!("Failed to emit ACP permission request: {}", error);
        }

        match tokio::time::timeout(PERMISSION_TIMEOUT, rx).await {
            Ok(Ok(response)) => Ok(response),
            Ok(Err(_)) => Ok(RequestPermissionResponse::new(
                RequestPermissionOutcome::Cancelled,
            )),
            Err(_) => {
                self.pending_permissions.remove(&permission_id);
                Ok(RequestPermissionResponse::new(
                    RequestPermissionOutcome::Cancelled,
                ))
            }
        }
    }

    fn permission_mode_for_session(
        &self,
        session_id: &str,
        fallback: AcpClientPermissionMode,
    ) -> AcpClientPermissionMode {
        self.session_permission_modes
            .get(session_id)
            .map(|entry| *entry.value())
            .unwrap_or(fallback)
    }

    async fn start_local_transport(
        &self,
        connection: &AcpClientConnection,
        workspace_path: Option<&str>,
        auth_account: Option<&LaunchAccount>,
    ) -> OpenBitFunResult<(
        ByteStreams<AcpOutgoingStream, AcpIncomingStream>,
        ProcessTreeChild,
        StderrTail,
    )> {
        let client_id = connection.client_id.as_str();
        let config = &connection.config;
        // An agent whose runtime OpenBitFun ships (dsh) needs it in place before the
        // command runs, because the command's only job is to boot it.
        if let Some(profile) = builtin_acp_client_preset(client_id).and_then(|p| p.bundled_profile)
        {
            ensure_bundled_profile(profile).await?;
        }

        let program = resolve_configured_command(&config.command, &config.env);
        let mut command = openbitfun_core::util::process_manager::create_tokio_command(&program);
        let is_antigravity = antigravity::is_client(client_id, Some(&config.command));
        if is_antigravity {
            command.args(antigravity::launch_args(config).map_err(OpenBitFunError::config)?);
            if let Some(cwd) = workspace_path.filter(|cwd| !cwd.is_empty()) {
                command.current_dir(cwd);
            }
        } else {
            command.args(&config.args);
        }
        command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            // Inheriting sent this to a terminal that a packaged app does not
            // have, so a local agent that died at startup was as silent as a
            // remote one. Read it instead: it goes to the log, and its tail
            // goes into the error the user is shown.
            .stderr(Stdio::piped());
        apply_command_environment(&mut command, Some(&config.env));
        if is_antigravity {
            antigravity::isolate_environment(&mut command, Some(&config.env));
            if let Some(account) = auth_account {
                account.apply(&mut command);
            }
        }
        // Auto-inject the local Flint Orchestration MCP loopback endpoint into
        // spawned local ACP engines (OMP, Antigravity, Claude Code, Codex, OpenCode).
        if let Some(harness) = openbitfun_core::flint_mcp_orchestration::harness_for_acp_client(
            client_id,
            Some(&config.command),
        ) {
            let scoped_root = workspace_path
                .map(str::trim)
                .filter(|path| !path.is_empty() && std::path::Path::new(path).is_absolute())
                .map(str::to_string)
                .or_else(|| {
                    std::env::current_dir()
                        .ok()
                        .map(|path| path.to_string_lossy().into_owned())
                });
            // Only the endpoint minted for this workspace is handed over; a
            // token from another workspace must never reach this child.
            let endpoint = scoped_root
                .as_deref()
                .and_then(openbitfun_core::flint_mcp_orchestration::loopback_server_for_workspace);
            if let (Some(root), Some(loopback)) = (scoped_root, endpoint) {
                let request =
                    openbitfun_core::flint_mcp_orchestration::InjectionRequest::new(harness, root)
                        .with_transport(
                            openbitfun_core::flint_mcp_orchestration::FlintMcpTransport::Http,
                        )
                        .with_http_url(loopback.url)
                        .with_token(loopback.token);
                if let Ok(injection) =
                    openbitfun_core::flint_mcp_orchestration::build_injection(request)
                {
                    for (key, value) in &injection.env {
                        command.env(key, value);
                    }
                }
            }
        }
        let mut child = ProcessTreeChild::spawn(&mut command).await.map_err(|error| {
            OpenBitFunError::service(format!(
                "Failed to spawn ACP client '{}': {}",
                client_id, error
            ))
        })?;

        connection.diagnostics.capture_front_pid(&child);
        let stdout = match child.take_stdout() {
            Some(stdout) => stdout,
            None => {
                *connection.child.lock().await = Some(child);
                return Err(OpenBitFunError::service(format!(
                    "ACP client '{}' stdout is unavailable",
                    client_id
                )));
            }
        };
        let stdin = match child.take_stdin() {
            Some(stdin) => stdin,
            None => {
                *connection.child.lock().await = Some(child);
                return Err(OpenBitFunError::service(format!(
                    "ACP client '{}' stdin is unavailable",
                    client_id
                )));
            }
        };

        let stderr_tail = match child.take_stderr() {
            Some(stderr) => spawn_stderr_reader(client_id, stderr),
            None => StderrTail::default(),
        };

        Ok((
            ByteStreams::new(Box::pin(stdin.compat_write()), Box::pin(stdout.compat())),
            child,
            stderr_tail,
        ))
    }

    async fn open_transport_for_connection(
        &self,
        connection: &AcpClientConnection,
        workspace_path: Option<&str>,
        auth_account: Option<&LaunchAccount>,
    ) -> OpenBitFunResult<(
        ByteStreams<AcpOutgoingStream, AcpIncomingStream>,
        Option<ProcessTreeChild>,
        StderrTail,
    )> {
        let client_id = connection.client_id.as_str();
        match connection.remote_connection_id.as_deref() {
            Some(remote_connection_id) => self
                .start_remote_transport(connection, workspace_path, remote_connection_id)
                .await
                .map(|(transport, stderr_tail)| (transport, None, stderr_tail)),
            None if client_id == freehand::ID => Ok((
                freehand::open_in_process_transport(
                    self.config_service.clone(),
                    self.freehand_sessions_root.clone(),
                ),
                None,
                StderrTail::default(),
            )),
            None => self
                .start_local_transport(connection, workspace_path, auth_account)
                .await
                .map(|(transport, child, stderr_tail)| (transport, Some(child), stderr_tail)),
        }
    }

    async fn start_remote_transport(
        &self,
        connection: &AcpClientConnection,
        workspace_path: Option<&str>,
        remote_connection_id: &str,
    ) -> OpenBitFunResult<(
        ByteStreams<AcpOutgoingStream, AcpIncomingStream>,
        StderrTail,
    )> {
        let client_id = connection.client_id.as_str();
        let config = &connection.config;
        let command = render_remote_client_command(
            config,
            workspace_path,
            antigravity::is_client(client_id, Some(&config.command)),
        )?;
        let remote_manager = get_remote_workspace_manager().ok_or_else(|| {
            OpenBitFunError::service("Remote workspace manager is not initialized".to_string())
        })?;
        let ssh_manager = remote_manager.get_ssh_manager().await.ok_or_else(|| {
            OpenBitFunError::service("SSH manager is not available for remote ACP".to_string())
        })?;
        // Same reason as `start_local_transport`: the command below only boots
        // the runtime OpenBitFun ships, so it has to be on that host first.
        if let Some(profile) = builtin_acp_client_preset(client_id).and_then(|p| p.bundled_profile)
        {
            ensure_bundled_profile_remote(
                profile,
                config.command.trim(),
                &config.env,
                &ssh_manager,
                remote_connection_id,
            )
            .await?;
        }
        let transport = ssh_manager
            .open_workspace_stdio(remote_connection_id, &command)
            .await
            .map_err(|error| {
                OpenBitFunError::service(format!(
                    "Failed to start remote ACP client '{}': {}",
                    client_id, error
                ))
            })?;
        let (writer, reader, stderr, _control, completion) = transport.into_parts();
        // Whatever the remote agent says on its way out is the only explanation
        // a user gets when it dies at startup; sinking it leaves nothing behind
        // but an unexplained broken pipe.
        let stderr_tail = spawn_stderr_reader(client_id, stderr);
        // An agent that dies mid-session leaves the same broken pipe behind as
        // one that never started, so record which it was.
        let instance = connection.diagnostics.clone();
        tokio::spawn(async move {
            let exit = completion.wait().await;
            log::info!(
                "ACP remote process exited: {instance} exit_code={:?}",
                exit.exit_code
            );
        });
        Ok((
            ByteStreams::new(Box::pin(writer.compat_write()), Box::pin(reader.compat())),
            stderr_tail,
        ))
    }

    async fn resolve_start_client_config(
        &self,
        client_id: &str,
        workspace_path: Option<&str>,
        remote_connection_id: Option<&str>,
        launch_overrides: Option<&AcpSessionLaunchOverrides>,
        preferred_antigravity_account_id: Option<&str>,
    ) -> OpenBitFunResult<StartClientConfig> {
        let remote_connection_id = remote_connection_id
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(ToOwned::to_owned);
        let is_remote = remote_connection_id.is_some();
        let config_file = self.load_config_file().await?;
        let mut config =
            resolve_config_for_client(&config_file, client_id, remote_connection_id.as_deref())
                .ok_or_else(|| {
                    OpenBitFunError::NotFound(format!("ACP client not found: {}", client_id))
                })?;

        if let Some(overrides) = launch_overrides {
            apply_session_launch_overrides(client_id, &mut config, overrides);
        }

        if config.command.trim().is_empty() {
            return Err(OpenBitFunError::config(format!(
                "ACP client command is empty: {}",
                client_id
            )));
        }
        if !config.enabled {
            return Err(OpenBitFunError::config(format!(
                "ACP client is disabled: {}",
                client_id
            )));
        }

        if is_remote {
            ensure_remote_client_supported(client_id, workspace_path)?;
        }
        let (auth_account, resolved_account_id) = if !is_remote
            && client_id == antigravity::ID
            && !launch_overrides
                .and_then(|overrides| overrides.profile_dir.as_deref())
                .is_some_and(|path| !path.trim().is_empty())
        {
            self.antigravity_auth
                .launch_account_for_id(&config, preferred_antigravity_account_id)
                .await
                .map_err(OpenBitFunError::config)?
        } else {
            (None, None)
        };
        if let Some(home) = auth_account.as_ref().and_then(LaunchAccount::home) {
            config.gemini_dir = Some(home.to_string_lossy().into_owned());
        }

        Ok(StartClientConfig {
            remote_connection_id,
            config,
            auth_account,
            resolved_account_id,
        })
    }
}

pub(crate) fn apply_session_launch_overrides(
    client_id: &str,
    config: &mut AcpClientConfig,
    overrides: &AcpSessionLaunchOverrides,
) {
    if let Some(profile_dir) = overrides
        .profile_dir
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        if antigravity::is_client(client_id, Some(&config.command)) {
            config.gemini_dir = Some(profile_dir.to_string());
        } else {
            config.env.insert(
                "FLINT_HARNESS_PROFILE_DIR".to_string(),
                profile_dir.to_string(),
            );
        }
    }
}

fn resolve_config_for_client(
    config_file: &AcpClientConfigFile,
    client_id: &str,
    _remote_connection_id: Option<&str>,
) -> Option<AcpClientConfig> {
    config_file
        .acp_clients
        .get(client_id)
        .cloned()
        .or_else(|| default_config_for_builtin_client(client_id))
}

fn ensure_remote_client_supported(
    _client_id: &str,
    workspace_path: Option<&str>,
) -> OpenBitFunResult<()> {
    if workspace_path
        .map(str::trim)
        .is_none_or(|workspace_path| workspace_path.is_empty())
    {
        return Err(OpenBitFunError::validation(
            "Workspace path is required for remote ACP sessions".to_string(),
        ));
    }

    Ok(())
}

fn render_remote_client_command(
    config: &AcpClientConfig,
    workspace_path: Option<&str>,
    antigravity: bool,
) -> OpenBitFunResult<String> {
    let command = config.command.trim();
    if command.is_empty() {
        return Err(OpenBitFunError::config(
            "ACP client command is empty".to_string(),
        ));
    }

    let mut command_parts = Vec::new();
    command_parts.push(shell_escape(command));
    if antigravity {
        command_parts.extend(
            antigravity::launch_args(config)
                .map_err(OpenBitFunError::config)?
                .map(shell_escape),
        );
    } else {
        command_parts.extend(config.args.iter().map(|arg| shell_escape(arg)));
    }

    let command = if antigravity {
        format!(
            "exec {}{}",
            antigravity::remote_environment(Some(&config.env)),
            command_parts.join(" ")
        )
    } else {
        let mut parts = Vec::new();
        parts.push("exec".to_string());
        let env_assignments = render_remote_env_assignments(&config.env);
        if !env_assignments.is_empty() {
            parts.push("env".to_string());
            parts.extend(env_assignments);
        }
        parts.extend(command_parts);

        parts.join(" ")
    };
    let workspace_path = workspace_path.map(str::trim).unwrap_or_default();
    let body = if workspace_path.is_empty() {
        command
    } else {
        format!("cd {} && {}", shell_escape(workspace_path), command)
    };
    Ok(remote_user_shell_command(&body))
}

fn current_unix_timestamp_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0)
}

impl AcpClientConnection {
    fn new(
        id: String,
        client_id: String,
        config: AcpClientConfig,
        remote_connection_id: Option<String>,
    ) -> Self {
        let antigravity = antigravity::is_client(&client_id, Some(&config.command));
        let is_omp = client_id == "omp";
        Self {
            activity: Arc::new(activity::ConnectionActivity::new(antigravity)),
            diagnostics: Arc::new(retirement::Instance::new(
                openbitfun_session_id_from_connection_id(&id, &client_id),
            )),
            detached_after_stop: AtomicBool::new(false),
            last_used_epoch_ms: AtomicU64::new(now_epoch_ms()),
            id,
            client_id,
            config,
            status: Arc::new(RwLock::new(AcpClientStatus::Starting)),
            connection: RwLock::new(None),
            antigravity,
            antigravity_account_id: Default::default(),
            antigravity_capabilities: Default::default(),
            questions: DashMap::new(),
            startup_timeout: startup_timeout((antigravity || is_omp) && remote_connection_id.is_none()),
            remote_connection_id,
            agent_capabilities: RwLock::new(None),
            extension_steering: Default::default(),
            sessions: DashMap::new(),
            cancel_handles: DashMap::new(),
            shutdown_tx: Mutex::new(None),
            child: Mutex::new(None),
        }
    }

    async fn connection(&self) -> OpenBitFunResult<ConnectionTo<Agent>> {
        self.connection.read().await.clone().ok_or_else(|| {
            OpenBitFunError::service(format!("ACP client is not connected: {}", self.id))
        })
    }

    fn touch(&self) {
        self.last_used_epoch_ms
            .store(now_epoch_ms(), Ordering::Release);
    }

    fn last_used_epoch_ms(&self) -> u64 {
        self.last_used_epoch_ms.load(Ordering::Acquire)
    }
}

fn startup_timeout(antigravity: bool) -> Duration {
    if antigravity {
        antigravity::timeout(cfg!(windows), CLIENT_STARTUP_TIMEOUT)
    } else {
        CLIENT_STARTUP_TIMEOUT
    }
}

async fn discover_antigravity_skills(
    client: &AcpClientConnection,
    cwd: &Path,
) -> Option<Vec<String>> {
    let gemini_dir = client.config.gemini_dir.as_deref();
    let Some(connection_id) = client.remote_connection_id.as_deref() else {
        return Some(antigravity::discover_local_skills(cwd, gemini_dir).await);
    };
    let manager = get_remote_workspace_manager()?.get_ssh_manager().await?;
    let command = antigravity::remote_skills_command(cwd.to_str()?, gemini_dir);
    let response = manager
        .execute_command_with_options(
            connection_id,
            &command,
            openbitfun_core::service::remote_ssh::SSHCommandOptions {
                timeout_ms: Some(5_000),
                ..Default::default()
            },
        )
        .await;
    match response {
        Ok(result) if result.exit_code == 0 && !result.timed_out && !result.interrupted => {
            Some(antigravity::parse_remote_skills(&result.stdout))
        }
        _ => {
            debug!("Antigravity skill discovery did not complete on connection {connection_id}");
            None
        }
    }
}

fn antigravity_probe_capabilities(
    antigravity: bool,
    tool: &AcpRequirementProbeItem,
    runnable: &mut bool,
    notes: &mut Vec<String>,
) -> Option<AntigravityCapabilities> {
    if !antigravity || !*runnable {
        return None;
    }
    let result = tool.version.as_deref()
        .ok_or_else(|| "Could not verify Antigravity's version; run `agy --version` and install agy 1.5.5 or newer.".to_string())
        .and_then(antigravity::version_capabilities);
    match result {
        Ok(capabilities) => Some(capabilities),
        Err(error) => {
            *runnable = false;
            notes.push(error);
            None
        }
    }
}

async fn handle_interaction(
    question: question::Question,
    connection: &AcpClientConnection,
    session_id: &str,
) -> Result<RequestPermissionResponse, Error> {
    let answer = question::ask(
        &connection.questions,
        session_id,
        question,
        PERMISSION_TIMEOUT,
    )
    .await?;
    let outcome = match answer.and_then(|mut answers| answers.remove("selection")) {
        Some(agent_client_protocol::schema::ElicitationContentValue::String(option_id)) => {
            RequestPermissionOutcome::Selected(SelectedPermissionOutcome::new(option_id))
        }
        _ => RequestPermissionOutcome::Cancelled,
    };
    Ok(RequestPermissionResponse::new(outcome))
}

async fn handle_elicitation(
    request: CreateElicitationRequest,
    connection: &AcpClientConnection,
) -> Result<CreateElicitationResponse, Error> {
    if !connection.antigravity {
        return Err(Error::method_not_found());
    }
    let ElicitationScope::Session(scope) = request.scope() else {
        return Err(Error::invalid_params()
            .data("Antigravity elicitation must belong to an active session"));
    };
    let answer = question::ask(
        &connection.questions,
        &scope.session_id.0,
        question::Question::form(&request)?,
        PERMISSION_TIMEOUT,
    )
    .await?;
    Ok(CreateElicitationResponse::new(match answer {
        Some(content) => ElicitationAction::Accept(ElicitationAcceptAction::new().content(content)),
        None => ElicitationAction::Cancel,
    }))
}

enum ClientStartClaim {
    Owned(Arc<AcpClientConnection>),
    Existing(Arc<AcpClientConnection>),
}

fn claim_client_start(
    clients: &DashMap<String, Arc<AcpClientConnection>>,
    connection_id: &str,
    candidate: Arc<AcpClientConnection>,
) -> ClientStartClaim {
    match clients.entry(connection_id.to_string()) {
        Entry::Vacant(entry) => {
            entry.insert(candidate.clone());
            ClientStartClaim::Owned(candidate)
        }
        Entry::Occupied(entry) => ClientStartClaim::Existing(entry.get().clone()),
    }
}

async fn wait_for_client_connection(
    client: Arc<AcpClientConnection>,
    connection_id: &str,
) -> OpenBitFunResult<()> {
    let started_at = Instant::now();
    loop {
        if client.connection.read().await.is_some() {
            return Ok(());
        }

        let status = *client.status.read().await;
        if matches!(status, AcpClientStatus::Failed | AcpClientStatus::Stopped) {
            return Err(OpenBitFunError::service(format!(
                "ACP client '{}' is not running",
                connection_id
            )));
        }

        if started_at.elapsed() >= client.startup_timeout {
            return Err(OpenBitFunError::service(startup_timeout_error_message(
                &client.client_id,
                "initialize",
                client.startup_timeout,
            )));
        }

        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

/// Resolves once the accepted turn is stopped or released before its prompt was
/// sent. A released execution drops its sender, which is the same end for this turn.
async fn stopped(cancel: &mut Option<watch::Receiver<bool>>) {
    match cancel.as_mut() {
        Some(cancel) => {
            let _ = cancel.wait_for(|stopped| *stopped).await;
        }
        None => std::future::pending::<()>().await,
    }
}

fn parse_config_value(value: serde_json::Value) -> OpenBitFunResult<AcpClientConfigFile> {
    let mut config = if value.get("acpClients").is_some() {
        serde_json::from_value(value).map_err(|error| {
            OpenBitFunError::config(format!("Invalid ACP client config: {}", error))
        })
    } else if value.is_object() {
        serde_json::from_value(json!({ "acpClients": value })).map_err(|error| {
            OpenBitFunError::config(format!("Invalid ACP client config map: {}", error))
        })
    } else {
        Err(OpenBitFunError::config(
            "ACP client config must be an object".to_string(),
        ))
    }?;
    migrate_legacy_builtin_client_configs(&mut config);
    Ok(config)
}

fn normalize_cwd_for_compare(path: &Path) -> String {
    let trimmed = path.to_string_lossy().trim().to_string();
    #[cfg(target_os = "windows")]
    {
        let mut s = trimmed.replace('/', "\\");
        if let Some(rest) = s.strip_prefix(r"\\?\") {
            s = rest.to_string();
        }
        while s.len() > 3 && s.ends_with('\\') {
            s.pop();
        }
        s.to_ascii_lowercase()
    }
    #[cfg(not(target_os = "windows"))]
    {
        let mut s = trimmed;
        while s.len() > 1 && s.ends_with('/') {
            s.pop();
        }
        s
    }
}

fn cwd_paths_equivalent(a: &Path, b: &Path) -> bool {
    normalize_cwd_for_compare(a) == normalize_cwd_for_compare(b)
}

/// Key a per-session ACP handle by `(openbitfun_session_id, client_id)` rather than
/// raw `cwd`. Each live connection is already owned by one `(client_id, session_id)`;
/// keying by `cwd` allowed two `ActiveSession`s for the same `remote_session_id` to
/// coexist on one connection (e.g. UI `get_acp_session_options` with the assistant
/// workspace vs delegated `prompt_agent_stream` with the project repo), causing the
/// stale `ActiveSessionHandler` to silently swallow all `session/update` events.
fn build_session_key(openbitfun_session_id: &str, client_id: &str, _cwd: &Path) -> String {
    format!("{}:{}", openbitfun_session_id, client_id)
}

fn session_client_connection_id(client_id: &str, openbitfun_session_id: &str) -> String {
    format!("{}::session::{}", client_id, openbitfun_session_id)
}

fn openbitfun_session_id_from_connection_id<'a>(
    connection_id: &'a str,
    client_id: &str,
) -> Option<&'a str> {
    let rest = connection_id.strip_prefix(client_id)?;
    let session_id = rest.strip_prefix("::session::")?;
    (!session_id.trim().is_empty()).then_some(session_id)
}

fn is_thought_control(opt: &super::session_options::AcpSessionConfigOption) -> bool {
    opt.category.as_deref() == Some("thought_level")
        || (opt.category.is_none() && is_reasoning_config_id(&opt.id))
}

fn advertises_value(opt: &super::session_options::AcpSessionConfigOption, value: &str) -> bool {
    matches!(&opt.kind, super::session_options::AcpSessionConfigKind::Select { options, .. }
        if options.iter().any(|o| o.value == value))
}

fn require_thought_ack(options: &AcpSessionOptions, id: &str, value: &str) -> OpenBitFunResult<()> {
    if options.config_options.iter().any(|opt| opt.id == id && is_thought_control(opt) && advertises_value(opt, value)
        && matches!(&opt.kind, super::session_options::AcpSessionConfigKind::Select { current_value, .. } if current_value == value)) {
        Ok(())
    } else {
        Err(OpenBitFunError::service(format!("ACP did not confirm reasoning value '{value}' on '{id}'")))
    }
}

pub(super) fn confirmed_thought(options: &AcpSessionOptions) -> Option<String> {
    options.config_options.iter().filter(|opt| is_thought_control(opt)).find_map(|opt| {
        if let super::session_options::AcpSessionConfigKind::Select { current_value, .. } = &opt.kind {
            return advertises_value(opt, current_value).then(|| current_value.clone());
        }
        None
    })
}

fn client_model_catalog_cache_key(client_id: &str, account_id: Option<&str>) -> String {
    if client_id == antigravity::ID {
        if let Some(account_id) = account_id.map(str::trim).filter(|id| !id.is_empty()) {
            return format!("{client_id}:{account_id}");
        }
    }
    client_id.to_string()
}

fn resolve_compatible_advertised_model(
    options: &AcpSessionOptions,
    requested_model_id: &str,
    preferred_reasoning: Option<&str>,
) -> String {
    let trimmed = requested_model_id.trim();
    if trimmed.is_empty() || options.available_models.is_empty() {
        return trimmed.to_string();
    }
    if options.available_models.iter().any(|model| model.id == trimmed) {
        return trimmed.to_string();
    }
    if let Some(preset) = preferred_reasoning
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        let candidate = format!("{trimmed}-{}", preset.to_ascii_lowercase());
        if let Some(found) = options
            .available_models
            .iter()
            .find(|model| model.id == candidate)
        {
            return found.id.clone();
        }
    }
    let prefix = format!("{trimmed}-");
    for suffix in ["high", "medium", "xhigh", "low"] {
        let candidate = format!("{prefix}{suffix}");
        if let Some(found) = options
            .available_models
            .iter()
            .find(|model| model.id == candidate)
        {
            return found.id.clone();
        }
    }
    if let Some(found) = options
        .available_models
        .iter()
        .find(|model| model.id.starts_with(&prefix))
    {
        return found.id.clone();
    }
    trimmed.to_string()
}

fn snapshot_live_session_model_and_thought(
    client: &AcpClientConnection,
) -> (Option<String>, Option<String>) {
    for entry in client.sessions.iter() {
        let Some(options) = entry.value().metadata.borrow().clone() else {
            continue;
        };
        if options.selection_unconfirmed {
            continue;
        }
        let model_id = options
            .current_model_id
            .as_deref()
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .map(ToOwned::to_owned);
        let thought_level = confirmed_thought(&options);
        if model_id.is_some() || thought_level.is_some() {
            return (model_id, thought_level);
        }
    }
    (None, None)
}

fn aggregate_client_status(statuses: &[AcpClientStatus]) -> AcpClientStatus {
    if statuses.is_empty() {
        return AcpClientStatus::Configured;
    }
    if statuses
        .iter()
        .any(|status| matches!(status, AcpClientStatus::Running))
    {
        return AcpClientStatus::Running;
    }
    if statuses
        .iter()
        .any(|status| matches!(status, AcpClientStatus::Starting))
    {
        return AcpClientStatus::Starting;
    }
    if statuses
        .iter()
        .any(|status| matches!(status, AcpClientStatus::Failed))
    {
        return AcpClientStatus::Failed;
    }
    AcpClientStatus::Stopped
}

async fn close_or_cancel_remote_session(
    client: &AcpClientConnection,
    connection: Option<ConnectionTo<Agent>>,
    remote_session_id: &str,
    supports_close: bool,
) {
    let connection = match connection {
        Some(connection) => connection,
        None => match client.connection().await {
            Ok(connection) => connection,
            Err(_) => {
                warn!(
                    "Failed to release disconnected ACP session: {}",
                    client.diagnostics
                );
                return;
            }
        },
    };

    if supports_close {
        let close = connection
            .send_request(CloseSessionRequest::new(remote_session_id.to_string()))
            .block_task();
        match tokio::time::timeout(SESSION_CLOSE_TIMEOUT, close).await {
            Ok(Ok(_)) => {
                debug!("ACP remote session closed: {}", client.diagnostics);
            }
            Ok(Err(error)) => {
                warn!(
                    "Failed to close ACP remote session: {} error_code={:?}",
                    client.diagnostics, error.code
                );
            }
            Err(_) => {
                warn!(
                    "Timed out closing ACP remote session: {} timeout_ms={}",
                    client.diagnostics,
                    SESSION_CLOSE_TIMEOUT.as_millis()
                );
            }
        }
    } else if let Err(error) =
        connection.send_notification(CancelNotification::new(remote_session_id.to_string()))
    {
        warn!(
            "Failed to cancel ACP remote session during release: {} error_code={:?}",
            client.diagnostics, error.code
        );
    }
}

fn new_session_response_from_load(
    remote_session_id: &str,
    response: LoadSessionResponse,
) -> NewSessionResponse {
    NewSessionResponse::new(remote_session_id.to_string())
        .modes(response.modes)
        .models(response.models)
        .config_options(response.config_options)
        .meta(response.meta)
}

fn new_session_response_from_resume(
    remote_session_id: &str,
    response: ResumeSessionResponse,
) -> NewSessionResponse {
    NewSessionResponse::new(remote_session_id.to_string())
        .modes(response.modes)
        .models(response.models)
        .config_options(response.config_options)
        .meta(response.meta)
}

async fn drain_pending_turn_updates<F>(
    session: &mut AcpRemoteSession,
    tool_call_tracker: &mut AcpToolCallTracker,
    round_tracker: &mut AcpStreamRoundTracker,
    snapshot_tracker: &mut AcpTurnSnapshotTracker,
    on_event: &mut F,
) -> OpenBitFunResult<()>
where
    F: FnMut(AcpClientStreamEvent) -> OpenBitFunResult<()> + Send,
{
    let started_at = Instant::now();
    let mut drained_count = 0usize;
    while started_at.elapsed() < TURN_COMPLETION_DRAIN_MAX_DURATION {
        let update = {
            let Some(active) = session.active.as_mut() else {
                return Ok(());
            };
            tokio::time::timeout(TURN_COMPLETION_DRAIN_QUIET_WINDOW, active.read_update()).await
        };

        match update {
            Ok(Ok(SessionMessage::SessionMessage(dispatch))) => {
                let events =
                    acp_dispatch_to_stream_events_with_tracker(dispatch, tool_call_tracker).await?;
                update_session_from_events(session, &events);
                for mut event in events {
                    snapshot_tracker.observe_event(&mut event).await;
                    for event in round_tracker.apply(event) {
                        on_event(event)?;
                    }
                }
                drained_count += 1;
            }
            Ok(Ok(SessionMessage::StopReason(_))) => {
                drained_count += 1;
            }
            Ok(Ok(_)) => {
                drained_count += 1;
            }
            Ok(Err(error)) => return Err(protocol_error(error)),
            Err(_) => break,
        }
    }

    if drained_count > 0 {
        debug!(
            "Drained ACP turn updates after stop reason: count={}",
            drained_count
        );
    }

    Ok(())
}

async fn read_turn_to_string(
    session: &mut AcpRemoteSession,
    prompt: &mut AcpPrompt,
) -> OpenBitFunResult<String> {
    let mut output = String::new();
    let mut tool_call_tracker = AcpToolCallTracker::new();
    loop {
        let message = {
            let active = session
                .active
                .as_mut()
                .ok_or_else(|| OpenBitFunError::service("ACP session was not initialized"))?;
            prompt.read_update(active).await?
        };

        match message {
            SessionMessage::SessionMessage(dispatch) => {
                let events =
                    acp_dispatch_to_stream_events_with_tracker(dispatch, &mut tool_call_tracker)
                        .await?;
                update_session_from_events(session, &events);
                append_agent_text(&mut output, events);
            }
            SessionMessage::StopReason(reason) => {
                drain_pending_turn_text(session, &mut tool_call_tracker, &mut output).await?;
                if reason == StopReason::Cancelled {
                    return Err(OpenBitFunError::cancelled("ACP prompt cancelled"));
                }
                break;
            }
            _ => {}
        }
    }
    Ok(output)
}

async fn drain_pending_turn_text(
    session: &mut AcpRemoteSession,
    tool_call_tracker: &mut AcpToolCallTracker,
    output: &mut String,
) -> OpenBitFunResult<()> {
    let started_at = Instant::now();
    let mut drained_count = 0usize;
    while started_at.elapsed() < TURN_COMPLETION_DRAIN_MAX_DURATION {
        let update = {
            let Some(active) = session.active.as_mut() else {
                return Ok(());
            };
            tokio::time::timeout(TURN_COMPLETION_DRAIN_QUIET_WINDOW, active.read_update()).await
        };

        match update {
            Ok(Ok(SessionMessage::SessionMessage(dispatch))) => {
                let events =
                    acp_dispatch_to_stream_events_with_tracker(dispatch, tool_call_tracker).await?;
                update_session_from_events(session, &events);
                append_agent_text(output, events);
                drained_count += 1;
            }
            Ok(Ok(SessionMessage::StopReason(_))) => {
                drained_count += 1;
            }
            Ok(Ok(_)) => {
                drained_count += 1;
            }
            Ok(Err(error)) => return Err(protocol_error(error)),
            Err(_) => break,
        }
    }

    if drained_count > 0 {
        debug!(
            "Drained ACP text updates after stop reason: count={}",
            drained_count
        );
    }

    Ok(())
}

fn append_agent_text(output: &mut String, events: Vec<AcpClientStreamEvent>) {
    for event in events {
        if let AcpClientStreamEvent::AgentText(text) = event {
            output.push_str(&text);
        }
    }
}

async fn drain_pending_session_metadata_updates(
    session: &mut AcpRemoteSession,
    initial: bool,
) -> OpenBitFunResult<bool> {
    let started_at = Instant::now();
    let mut drained_count = 0usize;
    let mut tool_call_tracker = AcpToolCallTracker::new();

    while started_at.elapsed() < SESSION_METADATA_DRAIN_MAX_DURATION {
        let update = {
            let Some(active) = session.active.as_mut() else {
                break;
            };
            if initial {
                tokio::time::timeout(SESSION_METADATA_DRAIN_QUIET_WINDOW, active.read_update())
                    .await
                    .ok()
            } else {
                active.read_update().now_or_never()
            }
        };

        match update {
            Some(Ok(SessionMessage::SessionMessage(dispatch))) => {
                let events =
                    acp_dispatch_to_stream_events_with_tracker(dispatch, &mut tool_call_tracker)
                        .await?;
                update_session_from_events(session, &events);
                drained_count += 1;
            }
            Some(Ok(SessionMessage::StopReason(_))) => {
                drained_count += 1;
            }
            Some(Ok(_)) => {
                drained_count += 1;
            }
            Some(Err(_)) => {
                // A successful setup already supplied the metadata. A closed receiver
                // makes that snapshot offline and future prompts must reattach.
                session.detach();
                break;
            }
            None => break,
        }
    }

    if drained_count > 0 {
        debug!(
            "Drained ACP session metadata updates: count={}",
            drained_count
        );
    }

    Ok(drained_count > 0)
}

fn update_session_from_events(session: &mut AcpRemoteSession, events: &[AcpClientStreamEvent]) {
    update_session_context_usage(session, events);
    update_session_available_commands(session, events);
    update_session_config_options(session, events);
    if events.iter().any(|event| {
        matches!(
            event,
            AcpClientStreamEvent::ContextUsageUpdated(_)
                | AcpClientStreamEvent::AvailableCommandsUpdated(_)
                | AcpClientStreamEvent::ConfigOptionsUpdated(_)
        )
    }) {
        session.publish_metadata();
    }
}

fn update_session_context_usage(session: &mut AcpRemoteSession, events: &[AcpClientStreamEvent]) {
    let Some(usage) = events.iter().rev().find_map(|event| match event {
        AcpClientStreamEvent::ContextUsageUpdated(usage) => Some(usage.clone()),
        _ => None,
    }) else {
        return;
    };

    session.context_usage = Some(usage);
}

fn update_session_available_commands(
    session: &mut AcpRemoteSession,
    events: &[AcpClientStreamEvent],
) {
    let Some(commands) = events.iter().rev().find_map(|event| match event {
        AcpClientStreamEvent::AvailableCommandsUpdated(commands) => Some(commands.clone()),
        _ => None,
    }) else {
        return;
    };

    session.available_commands = commands;
}

fn update_session_config_options(session: &mut AcpRemoteSession, events: &[AcpClientStreamEvent]) {
    let Some(options) = events.iter().rev().find_map(|event| match event {
        AcpClientStreamEvent::ConfigOptionsUpdated(options) => Some(options.clone()),
        _ => None,
    }) else {
        return;
    };

    session.config_options = options;
}

pub(super) fn protocol_error(error: impl std::fmt::Display) -> OpenBitFunError {
    OpenBitFunError::service(format!("ACP protocol error: {}", error))
}

/// The last lines an agent wrote to stderr, kept so a startup failure can say
/// why it failed rather than only that it did.
///
/// An agent that dies before answering `initialize` leaves nothing behind but a
/// closed pipe. Its stderr is the whole account of what went wrong — a missing
/// runtime, a Node too old for it, a config it refused — and a log file is not
/// where the user is looking when the dialog says the session did not start.
#[derive(Clone)]
struct StderrTail {
    lines: Arc<std::sync::Mutex<std::collections::VecDeque<String>>>,
    /// Turns true once the reader reaches EOF.
    drained: tokio::sync::watch::Receiver<bool>,
}

impl Default for StderrTail {
    fn default() -> Self {
        // Nothing will ever be written to this one, so it starts drained: the
        // wait below sees a value that already satisfies it and returns at once.
        let (_sender, drained) = tokio::sync::watch::channel(true);
        Self {
            lines: Arc::default(),
            drained,
        }
    }
}

/// How many lines to keep, and how many of those to put in an error message.
/// A stack trace is worth keeping whole in the log and worth quoting only in
/// part in a dialog.
const STDERR_TAIL_LINES: usize = 20;
const STDERR_DETAIL_LINES: usize = 8;
/// How long to let stderr finish arriving after the agent's pipes close.
const STDERR_DRAIN_GRACE: Duration = Duration::from_millis(500);

// Never log a prefix of an unexamined line: it might end in the
// middle of URL userinfo, before the '@' that identifies it as a credential.
const STDERR_LINE_BYTES: usize = 4096;
const OMITTED_STDERR: &str = "[oversized stderr line omitted]";
const REDACTED_STDERR: &str = "[credential-bearing diagnostic redacted]";

fn safe_stderr_line(line: &str) -> &str {
    if line.len() > STDERR_LINE_BYTES {
        return OMITTED_STDERR;
    }
    let lower = line.to_ascii_lowercase();
    let sensitive_assignment = lower.match_indices([':', '=']).any(|(i, _)| {
        let key = lower[..i]
            .trim_end_matches(|c: char| c.is_whitespace() || matches!(c, '"' | '\'' | '\u{5c}'));
        [
            "authorization",
            "apikey",
            "api_key",
            "api-key",
            "token",
            "secret",
            "password",
            "passwd",
        ]
        .iter()
        .any(|name| key.ends_with(name))
    });
    if sensitive_assignment
        || lower
            .split_whitespace()
            .any(|word| matches!(word.trim_matches(['\'', '"', ':']), "bearer" | "basic"))
        || lower
            .split_once("://")
            .is_some_and(|(_, rest)| rest.contains('@'))
        || [
            "sk-",
            "sk_",
            "ghp_",
            "gho_",
            "ghs_",
            "ghu_",
            "ghr_",
            "github_pat_",
            "glpat-",
            "xoxb-",
            "xoxp-",
            "aiza",
            "akia",
            "asia",
        ]
        .iter()
        .any(|prefix| lower.match_indices(prefix).any(|(i, _)| {
            (i == 0 || !matches!(lower.as_bytes()[i - 1], b'a'..=b'z' | b'0'..=b'9' | b'_'))
                && lower.as_bytes().get(i + prefix.len()).is_some_and(u8::is_ascii_alphanumeric)
        }))
    {
        REDACTED_STDERR
    } else {
        line
    }
}

impl StderrTail {
    fn record(&self, client_id: &str, raw: &str) {
        let line = safe_stderr_line(raw);
        if line.trim().is_empty() { return; }
        warn!("ACP client stderr: id={client_id} {line}");
        let Ok(mut lines) = self.lines.lock() else {
            return;
        };
        if lines.len() == STDERR_TAIL_LINES {
            lines.pop_front();
        }
        lines.push_back(line.to_string());
    }

    /// Wait for the reader to reach EOF, then quote the tail.
    ///
    /// The pipe closing is what tells the connect task the agent is gone, and
    /// the last lines it wrote can still be in flight when that happens — a
    /// stack trace quoted without its final line is the one line that mattered.
    async fn drained_detail(&self) -> String {
        let mut drained = self.drained.clone();
        let _ =
            tokio::time::timeout(STDERR_DRAIN_GRACE, drained.wait_for(|drained| *drained)).await;
        self.detail()
    }

    fn detail(&self) -> String {
        let Ok(lines) = self.lines.lock() else {
            return String::new();
        };
        let start = lines.len().saturating_sub(STDERR_DETAIL_LINES);
        lines
            .iter()
            .skip(start)
            .cloned()
            .collect::<Vec<_>>()
            .join("\n")
    }
}

/// Drain an agent's stderr into the log, keeping the tail for the error message.
fn spawn_stderr_reader<R>(client_id: &str, stderr: R) -> StderrTail
where
    R: tokio::io::AsyncRead + Unpin + Send + 'static,
{
    let (drained_tx, drained_rx) = tokio::sync::watch::channel(false);
    let tail = StderrTail {
        lines: Arc::default(),
        drained: drained_rx,
    };
    let client_id = client_id.to_string();
    let sink = tail.clone();
    tokio::spawn(async move {
        use tokio::io::AsyncBufReadExt;

        let mut reader = tokio::io::BufReader::new(stderr);
        let mut line = Vec::new();
        let mut oversized = false;
        while let Ok(bytes) = reader.fill_buf().await {
            let eof = bytes.is_empty();
            let newline = bytes.iter().position(|&byte| byte == b'\n');
            let n = newline.unwrap_or(bytes.len());
            if !oversized && line.len() + n <= STDERR_LINE_BYTES {
                line.extend_from_slice(&bytes[..n]);
            } else {
                oversized = true;
            }
            reader.consume(n + usize::from(newline.is_some()));
            if newline.is_some() || eof {
                let decoded = String::from_utf8_lossy(&line);
                sink.record(&client_id, if oversized { OMITTED_STDERR } else { decoded.trim_end() });
                line.clear();
                oversized = false;
            }
            if eof {
                break;
            }
        }
        let _ = drained_tx.send(true);
    });
    tail
}

fn startup_exit_error_message(client_id: &str, stderr_detail: &str) -> String {
    let base = format!("ACP client '{client_id}' exited before initialization completed");
    if stderr_detail.trim().is_empty() {
        return base;
    }
    let detail = stderr_detail.lines().map(safe_stderr_line).collect::<Vec<_>>().join("\n");
    format!("{base}. It said:\n{detail}")
}

const STARTUP_TIMEOUT_ERROR_PREFIX: &str = "ACP startup timed out:";

fn startup_timeout_error_message(client_id: &str, phase: &str, timeout: Duration) -> String {
    format!(
        "{} client '{}' exceeded {}s during {} and was terminated. Please try again after the client is ready.",
        STARTUP_TIMEOUT_ERROR_PREFIX,
        client_id,
        timeout.as_secs(),
        phase
    )
}

fn select_permission_by_kind(
    request: &RequestPermissionRequest,
    preferred: PermissionOptionKind,
    approve: bool,
) -> RequestPermissionResponse {
    // Never silently escalate AllowOnce -> AllowAlways, and never fall back to an
    // unrelated option (e.g. Allow*) when rejecting. If no safe matching option exists,
    // return Cancelled so the user's permission boundary is strictly respected.
    let allowed_fallback: Option<PermissionOptionKind> = if approve {
        match preferred {
            PermissionOptionKind::AllowAlways => Some(PermissionOptionKind::AllowOnce),
            PermissionOptionKind::AllowOnce => None,
            _ => None,
        }
    } else {
        match preferred {
            PermissionOptionKind::RejectAlways => Some(PermissionOptionKind::RejectOnce),
            PermissionOptionKind::RejectOnce => Some(PermissionOptionKind::RejectAlways),
            _ => None,
        }
    };
    let matched = request
        .options
        .iter()
        .find(|option| option.kind == preferred)
        .or_else(|| {
            allowed_fallback.and_then(|kind| {
                request.options.iter().find(|option| option.kind == kind)
            })
        })
        .map(|option| option.option_id.to_string());
    match matched {
        Some(option_id) => RequestPermissionResponse::new(RequestPermissionOutcome::Selected(
            SelectedPermissionOutcome::new(option_id),
        )),
        None => RequestPermissionResponse::new(RequestPermissionOutcome::Cancelled),
    }
}

/// Detects standalone fatal provider / quota / authentication error banners returned as plain
/// assistant text when an ACP agent exits with `StopReason::EndTurn` (e.g. Antigravity's
/// `"⚠ Individual quota reached..."`). Mirrors `flint_super_agent::detect_terminal_provider_error`.
fn detect_fatal_acp_turn_error(text: &str) -> Option<&'static str> {
    let trimmed = text.trim();
    if trimmed.is_empty() || trimmed.chars().count() > 500 {
        return None;
    }
    if trimmed.lines().filter(|l| !l.trim().is_empty()).count() > 4 {
        return None;
    }

    let lower = trimmed.to_ascii_lowercase();
    let mut has_error_prefix = false;
    let mut body = lower.as_str();
    loop {
        let before = body;
        body = body.trim_start();
        for prefix in [
            "⚠️",
            "⚠",
            "❌",
            "error:",
            "fatal:",
            "api error:",
            "provider error:",
            "[error]",
            "warning:",
        ] {
            if let Some(rest) = body.strip_prefix(prefix) {
                has_error_prefix = true;
                body = rest;
                break;
            }
        }
        if body == before {
            break;
        }
    }
    let body = body.trim();
    if body.is_empty() {
        return None;
    }

    const QUOTA_PREFIXES: &[&str] = &[
        "individual quota reached",
        "quota reached",
        "quota exceeded",
        "insufficient_quota",
        "insufficient quota",
        "you have exceeded your current quota",
        "you've exceeded your current quota",
        "you have exceeded your usage limit",
        "you've hit your limit",
        "you have hit your limit",
        "usage limit reached",
        "daily limit reached",
        "weekly limit reached",
        "rate limit exceeded",
        "rate_limit_exceeded",
        "too many requests",
        "out of quota",
        "credits exhausted",
        "your credit balance is too low",
        "credit balance is too low",
        "no credit or quota left",
    ];
    const QUOTA_SUBSTRINGS: &[&str] = &[
        "individual quota reached",
        "quota reached",
        "quota exceeded",
        "insufficient_quota",
        "insufficient quota",
        "exceeded your current quota",
        "exceeded your usage limit",
        "usage limit reached",
        "daily limit reached",
        "weekly limit reached",
        "rate limit exceeded",
        "rate_limit_exceeded",
        "hit your limit",
        "out of quota",
        "credits exhausted",
        "credit balance is too low",
        "no credit or quota left",
    ];
    if QUOTA_PREFIXES.iter().any(|p| body.starts_with(p))
        || (has_error_prefix && QUOTA_SUBSTRINGS.iter().any(|s| body.contains(s)))
    {
        return Some("provider_quota_reached");
    }

    const AUTH_OR_PROVIDER_PREFIXES: &[&str] = &[
        "authentication failed",
        "invalid api key",
        "invalid_api_key",
        "account suspended",
        "account disabled",
        "not authenticated",
        "not logged in",
        "please sign in",
        "please log in",
        "login required",
        "subscription required",
        "plan model not specified",
        "http 401",
        "http 402",
        "http 403",
        "http 429",
    ];
    const AUTH_OR_PROVIDER_SUBSTRINGS: &[&str] = &[
        "authentication failed",
        "invalid api key",
        "invalid_api_key",
        "account suspended",
        "account disabled",
        "not authenticated",
        "login required",
        "plan model not specified",
    ];
    if AUTH_OR_PROVIDER_PREFIXES.iter().any(|p| body.starts_with(p))
        || (has_error_prefix && AUTH_OR_PROVIDER_SUBSTRINGS.iter().any(|s| body.contains(s)))
    {
        return Some("provider_error_banner");
    }

    None
}

/// A JSON-RPC prompt rejection is authoritative; don't stringify its data or
/// substitute a banner seen in earlier output. Negative RPC codes are not HTTP statuses.
fn provider_prompt_error(error: PromptError, client_id: &str) -> OpenBitFunError {
    let PromptError::Protocol(rpc) = error else {
        return error.into();
    };
    let data = rpc.data.as_ref();
    let facts = data
        .and_then(|d| {
            ["providerError", "errorDetail", "error"]
                .iter()
                .find_map(|key| d.get(key).filter(|v| v.is_object()))
        })
        .or(data);
    // A normalized provider error already carries stronger facts than any
    // message heuristic (including delivery/retry constraints).
    if let Some(mut provider) = facts.and_then(|v| AiProviderError::deserialize(v).ok()) {
        provider.provider = Some(format!("acp:{client_id}"));
        return OpenBitFunError::AIProvider(provider);
    }
    let field = |key: &str| facts.and_then(|value| value.get(key));
    let code = ["providerCode", "status", "code"]
        .iter()
        .find_map(|key| field(key)?.as_str());
    let status = ["httpStatus", "status", "code"]
        .iter()
        .find_map(|key| field(key)?.as_i64().filter(|n| (400..=599).contains(n)))
        .or_else(|| match rpc.code {
            ErrorCode::Other(n @ 400..=599) => Some(i64::from(n)),
            _ if client_id == antigravity::ID && code == Some("NOT_FOUND") => Some(404),
            _ => None,
        });
    if status.is_none() && field("providerCode").and_then(|v| v.as_str()).is_none() {
        return protocol_error(rpc);
    }
    let message = field("providerMessage")
        .or_else(|| field("message"))
        .and_then(|v| v.as_str())
        .unwrap_or(&rpc.message);
    OpenBitFunError::AIProvider(AiProviderError::from_parts(
        message.to_owned(),
        Some(format!("acp:{client_id}")),
        code.map(str::to_owned),
        status.map(|n| n as u16),
    ))
}

const AGY_NOT_FOUND: &str = "NOT_FOUND (code 404): Requested entity was not found.";

#[derive(Default)]
struct AcpFinalRound {
    text: String,
    has_tools: bool,
    truncated: bool,
}

impl AcpFinalRound {
    fn observe(&mut self, event: &AcpClientStreamEvent) {
        match event {
            AcpClientStreamEvent::ModelRoundStarted { .. } => *self = Self::default(),
            AcpClientStreamEvent::ToolEvent(_) => self.has_tools = true,
            AcpClientStreamEvent::AgentText(chunk) if !self.truncated => {
                if chunk.len() <= 1024 - self.text.len() {
                    self.text.push_str(chunk);
                } else {
                    // A bounded prefix cannot prove the banner was the entire answer.
                    self.truncated = true;
                }
            }
            _ => {}
        }
    }

    fn terminal_error(&self, stop: &StopReason, antigravity: bool) -> Option<OpenBitFunError> {
        if self.has_tools || self.truncated || *stop == StopReason::Cancelled {
            return None;
        }
        let text = self.text.trim();
        let body = text
            .strip_prefix("⚠️")
            .or_else(|| text.strip_prefix('⚠'))
            .unwrap_or(text);
        if antigravity && *stop == StopReason::EndTurn && body.trim_start() == AGY_NOT_FOUND {
            return Some(OpenBitFunError::AIProvider(AiProviderError::from_parts(
                text.to_owned(),
                Some("acp:antigravity".into()),
                Some("NOT_FOUND".into()),
                Some(404),
            )));
        }
        detect_fatal_acp_turn_error(text).map(|_| OpenBitFunError::service(text))
    }
}

fn extract_permission_shell_command(request: &RequestPermissionRequest) -> Option<String> {
    if let Some(raw_input) = request.tool_call.fields.raw_input.as_ref() {
        for key in ["command", "cmd", "commandLine", "CommandLine"] {
            if let Some(val) = raw_input
                .get(key)
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                return Some(val.to_string());
            }
        }
    }
    if let Some(content) = request.tool_call.fields.content.as_ref() {
        for item in content {
            if let ToolCallContent::Content(block) = item {
                if let ContentBlock::Text(text) = &block.content {
                    if let Some(cmd) = text.text.trim().strip_prefix("$ ") {
                        let cmd = cmd.trim();
                        if !cmd.is_empty() {
                            return Some(cmd.to_string());
                        }
                    }
                }
            }
        }
    }
    None
}

fn is_readonly_permission_request_allowed(request: &RequestPermissionRequest) -> bool {
    match request.tool_call.fields.kind {
        Some(ToolKind::Read | ToolKind::Search | ToolKind::Fetch | ToolKind::Think) => {
            return true;
        }
        Some(ToolKind::Edit | ToolKind::Delete | ToolKind::Move) => {
            return false;
        }
        Some(ToolKind::Execute) => {
            return extract_permission_shell_command(request).is_some_and(|cmd| {
                matches!(
                    flint_freehand::shell::classify_command_safety(&cmd),
                    flint_freehand::shell::CommandSafety::SafeReadOnly
                )
            });
        }
        _ => {}
    }

    if let Some(cmd) = extract_permission_shell_command(request) {
        return matches!(
            flint_freehand::shell::classify_command_safety(&cmd),
            flint_freehand::shell::CommandSafety::SafeReadOnly
        );
    }

    let title = request
        .tool_call
        .fields
        .title
        .as_deref()
        .map(|s| s.trim().to_ascii_lowercase())
        .unwrap_or_default();
    matches!(
        title.as_str(),
        "read_file"
            | "read_files"
            | "view_file"
            | "list_dir"
            | "find_by_name"
            | "grep_search"
            | "memory_search"
            | "item_list"
            | "item_show"
            | "worker_list"
            | "worker_read"
            | "job_list"
            | "job_status"
            | "super_agent_overview"
            | "super_agent_list_sessions"
            | "super_agent_chief_search"
            | "super_agent_handoff"
            | "super_agent_patrol"
    )
}

fn select_permission_option_id(options: &[PermissionOption], approve: bool) -> String {
    let preferred_kinds = if approve {
        [
            PermissionOptionKind::AllowOnce,
            PermissionOptionKind::AllowAlways,
        ]
    } else {
        [
            PermissionOptionKind::RejectOnce,
            PermissionOptionKind::RejectAlways,
        ]
    };

    options
        .iter()
        .find(|option| preferred_kinds.contains(&option.kind))
        .map(|option| option.option_id.to_string())
        .unwrap_or_else(|| {
            if approve {
                "allow_once".to_string()
            } else {
                "reject_once".to_string()
            }
        })
}

#[cfg(test)]
mod recovery_tests;
#[cfg(test)]
mod retirement_tests;

#[cfg(test)]
mod tests {
    use super::*;

    pub(super) fn test_client_connection(id: &str) -> Arc<AcpClientConnection> {
        Arc::new(AcpClientConnection::new(
            id.to_string(),
            "opencode".to_string(),
            AcpClientConfig {
                name: Some("OpenCode".to_string()),
                command: "opencode".to_string(),
                args: Vec::new(),
                env: HashMap::new(),
                gemini_dir: None,
                default_model: None,
                enabled: true,
                readonly: false,
                subagent: Default::default(),
                permission_mode: AcpClientPermissionMode::Ask,
            },
            None,
        ))
    }

    pub(super) fn test_antigravity_client_connection(id: &str) -> Arc<AcpClientConnection> {
        Arc::new(AcpClientConnection::new(
            id.to_string(),
            antigravity::ID.to_string(),
            AcpClientConfig {
                name: Some("Antigravity".to_string()),
                command: "agy".to_string(),
                args: vec!["acp".to_string()],
                env: HashMap::new(),
                gemini_dir: None,
                default_model: None,
                enabled: true,
                readonly: false,
                subagent: Default::default(),
                permission_mode: AcpClientPermissionMode::Ask,
            },
            None,
        ))
    }

    async fn cached_metadata(handle: &AcpSessionHandle) -> AcpSessionOptions {
        match tokio::time::timeout(Duration::from_secs(1), handle.metadata_or_lock())
            .await
            .expect("metadata must not wait for the running prompt")
        {
            AcpMetadataRead::Snapshot(options) => options,
            AcpMetadataRead::Protocol(_) => panic!("the prompt still owns the protocol"),
        }
    }

    #[tokio::test]
    async fn metadata_reads_do_not_acquire_the_running_protocol_receiver() {
        let handle = AcpSessionHandle::new();
        let mut protocol = handle.protocol.lock().await;
        protocol.models = Some(SessionModelState::new(
            "model-a",
            vec![agent_client_protocol::schema::ModelInfo::new(
                "model-a", "Model A",
            )],
        ));
        protocol.publish_metadata();
        let snapshot = cached_metadata(&handle).await;
        assert_eq!(snapshot.current_model_id.as_deref(), Some("model-a"));
        assert_eq!(snapshot.available_commands, Some(vec![]));
        assert!(handle.protocol.try_lock().is_err());
    }

    #[tokio::test]
    async fn metadata_cold_read_wakes_on_publication_before_prompt_releases_its_lock() {
        let handle = AcpSessionHandle::new();
        let protocol = handle.protocol.lock().await;
        let mut read = Box::pin(handle.metadata_or_lock());
        assert!(tokio::time::timeout(Duration::from_millis(10), &mut read)
            .await
            .is_err());
        protocol.publish_metadata();
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(1), read)
                .await
                .unwrap(),
            AcpMetadataRead::Snapshot(_)
        ));
        assert!(handle.protocol.try_lock().is_err());
    }

    #[tokio::test]
    async fn metadata_stream_updates_publish_commands_config_and_usage_together() {
        let handle = AcpSessionHandle::new();
        let mut protocol = handle.protocol.lock().await;
        protocol.publish_metadata();
        update_session_from_events(
            &mut protocol,
            &[
                AcpClientStreamEvent::AvailableCommandsUpdated(vec![AcpAvailableCommand {
                    name: "inspect".into(),
                    description: "Inspect a path".into(),
                    input_hint: None,
                }]),
                AcpClientStreamEvent::ConfigOptionsUpdated(vec![SessionConfigOption::boolean(
                    "web-search",
                    "Web search",
                    true,
                )]),
                AcpClientStreamEvent::ContextUsageUpdated(AcpSessionContextUsage {
                    used: 19,
                    size: 1000,
                    cost: None,
                }),
            ],
        );
        let snapshot = cached_metadata(&handle).await;
        assert_eq!(snapshot.available_commands.unwrap()[0].name, "inspect");
        assert_eq!(snapshot.config_options[0].id, "web-search");
        assert_eq!(snapshot.context_usage.unwrap().used, 19);
        update_session_from_events(
            &mut protocol,
            &[AcpClientStreamEvent::AvailableCommandsUpdated(vec![])],
        );
        assert_eq!(
            cached_metadata(&handle).await.available_commands,
            Some(vec![])
        );
    }

    #[tokio::test]
    async fn metadata_idle_reads_can_drain_and_recreated_sessions_have_no_old_snapshot() {
        let old = AcpSessionHandle::new();
        old.protocol.lock().await.publish_metadata();
        assert!(matches!(
            old.metadata_or_lock().await,
            AcpMetadataRead::Protocol(_)
        ));
        let recreated = AcpSessionHandle::new();
        let initializing = recreated.protocol.lock().await;
        assert!(
            tokio::time::timeout(Duration::from_millis(10), recreated.metadata_or_lock())
                .await
                .is_err()
        );
        drop(initializing); // failed/cancelled initialization must release its waiter
        assert!(matches!(
            recreated.metadata_or_lock().await,
            AcpMetadataRead::Protocol(_)
        ));
    }

    #[test]
    fn claims_only_one_client_start_for_a_connection() {
        let clients = DashMap::new();
        let first = test_client_connection("opencode::session::s1");
        let second = test_client_connection("opencode::session::s1");

        let ClientStartClaim::Owned(owned) =
            claim_client_start(&clients, "opencode::session::s1", first.clone())
        else {
            panic!("first claimant should own startup");
        };
        let ClientStartClaim::Existing(existing) =
            claim_client_start(&clients, "opencode::session::s1", second)
        else {
            panic!("second claimant should reuse startup");
        };

        assert!(Arc::ptr_eq(&owned, &first));
        assert!(Arc::ptr_eq(&existing, &first));
        assert_eq!(clients.len(), 1);
    }

    #[test]
    fn selects_actual_permission_option_id_for_approval() {
        let options = vec![
            PermissionOption::new("deny", "Deny", PermissionOptionKind::RejectOnce),
            PermissionOption::new("yes-once", "Allow", PermissionOptionKind::AllowOnce),
        ];

        assert_eq!(select_permission_option_id(&options, true), "yes-once");
    }

    #[test]
    fn selects_actual_permission_option_id_for_rejection() {
        let options = vec![
            PermissionOption::new("allow-always", "Allow", PermissionOptionKind::AllowAlways),
            PermissionOption::new("no-once", "Reject", PermissionOptionKind::RejectOnce),
        ];

        assert_eq!(select_permission_option_id(&options, false), "no-once");
    }

    #[test]
    fn formats_startup_timeout_error_message() {
        assert_eq!(
            startup_timeout_error_message("codex", "initialize", CLIENT_STARTUP_TIMEOUT),
            "ACP startup timed out: client 'codex' exceeded 60s during initialize and was terminated. Please try again after the client is ready."
        );
    }

    #[test]
    fn a_startup_failure_quotes_what_the_agent_said() {
        // Verbatim from a remote host whose Node was too old for the harness.
        // Without these lines the message is "it exited", which is the one
        // thing the user already knows.
        let said = "SyntaxError: The requested module 'node:util' does not provide an export named 'parseEnv'\nNode.js v18.19.1";
        assert_eq!(
            startup_exit_error_message("dsh", said),
            format!("ACP client 'dsh' exited before initialization completed. It said:\n{said}")
        );

        // An agent that died silently gets the plain sentence, not a dangling
        // colon over an empty quote.
        assert_eq!(
            startup_exit_error_message("dsh", "   "),
            "ACP client 'dsh' exited before initialization completed"
        );
    }

    #[tokio::test]
    async fn stderr_credentials_never_reach_startup_detail() {
        assert_eq!(safe_stderr_line("task-runner: disk-full"), "task-runner: disk-full");
        let (mut writer, reader) = tokio::io::duplex(64);
        let tail = spawn_stderr_reader("fixture", reader);
        let lines = [
            "Authorization: Bearer fixture-sensitive-A",
            "Authorization: Basic fixture-sensitive-B",
            "https://fixture-sensitive-C:pw@example.invalid/",
            r#"{"api_key":"fixture-sensitive-D","accessToken":"fixture-sensitive-E"}"#,
            "secret='fixture-sensitive F' password=fixture-sensitive-G",
            "failed: ghp_fixture-sensitive-H",
        ];
        for line in lines {
            assert_eq!(safe_stderr_line(line), REDACTED_STDERR);
            tokio::io::AsyncWriteExt::write_all(&mut writer, format!("{line}\n").as_bytes())
                .await
                .unwrap();
        }
        let long = format!(
            "https://fixture-sensitive-{}@example.invalid\nmissing runtime",
            "界".repeat(STDERR_LINE_BYTES)
        );
        tokio::io::AsyncWriteExt::write_all(&mut writer, long.as_bytes())
            .await
            .unwrap();
        drop(writer);
        let detail = tail.drained_detail().await;
        let error = startup_exit_error_message("fixture", &detail);
        assert!(!error.contains("fixture-sensitive"));
        assert_eq!(error.matches(REDACTED_STDERR).count(), lines.len());
        assert!(error.contains(OMITTED_STDERR));
        assert!(error.ends_with("missing runtime"));
        assert!(detail.lines().all(|line| line.len() <= STDERR_LINE_BYTES));
    }

    #[tokio::test]
    async fn the_stderr_tail_keeps_the_last_lines_and_waits_for_eof() {
        let (mut writer, reader) = tokio::io::duplex(1024);
        let tail = spawn_stderr_reader("dsh", reader);

        let mut written = String::new();
        for line in 0..STDERR_TAIL_LINES + 4 {
            written.push_str(&format!("line {line}\n"));
        }
        tokio::io::AsyncWriteExt::write_all(&mut writer, written.as_bytes())
            .await
            .unwrap();
        drop(writer);

        // The wait is what makes this deterministic: the reader is still
        // draining when a dead agent's pipes close.
        let detail = tail.drained_detail().await;
        let lines = detail.lines().collect::<Vec<_>>();
        assert_eq!(lines.len(), STDERR_DETAIL_LINES);
        assert_eq!(
            lines.last().copied(),
            Some(format!("line {}", STDERR_TAIL_LINES + 3).as_str())
        );
    }

    #[test]
    fn maps_session_config_values_to_acp_protocol_values() {
        let select = AcpSessionConfigValue::Select {
            value: "on".to_string(),
        }
        .into_protocol_value();
        assert_eq!(
            select.as_value_id().map(ToString::to_string).as_deref(),
            Some("on")
        );

        let boolean = AcpSessionConfigValue::Boolean { value: true }.into_protocol_value();
        assert_eq!(boolean.as_bool(), Some(true));
    }

    #[test]
    fn assistant_harness_profile_dir_wires_antigravity_gemini_dir_launch_args() {
        let mut config = default_config_for_builtin_client("antigravity")
            .expect("antigravity builtin preset should exist");
        let overrides = AcpSessionLaunchOverrides {
            profile_dir: Some("  /profiles/ashi-gemini  ".to_string()),
            model_id: Some("gemini-3.1-pro".to_string()),
            reasoning_preset: None,
            fast_mode: None,
        }
        .normalized();

        apply_session_launch_overrides("antigravity", &mut config, &overrides);
        assert_eq!(config.gemini_dir.as_deref(), Some("/profiles/ashi-gemini"));

        let args = antigravity::launch_args(&config)
            .expect("antigravity launch args should validate")
            .collect::<Vec<_>>();
        assert_eq!(
            args,
            vec![
                "acp",
                "--process-per-session",
                "--gemini-dir",
                "/profiles/ashi-gemini"
            ]
        );
    }

    #[test]
    fn resolve_config_for_client_falls_back_to_builtin_preset_locally() {
        let empty_file = AcpClientConfigFile::default();
        let resolved = resolve_config_for_client(&empty_file, "antigravity", None)
            .expect("local antigravity assistant should resolve builtin preset");
        assert_eq!(resolved.command, "agy");
        assert_eq!(resolved.args, vec!["acp", "--process-per-session"]);
    }

    #[test]
    fn renders_remote_client_command_from_config() {
        let config = AcpClientConfig {
            name: Some("Custom".to_string()),
            command: "custom-acp".to_string(),
            args: vec!["--stdio".to_string(), "with space".to_string()],
            env: HashMap::from([
                ("PATH".to_string(), "/remote/bin:/usr/bin".to_string()),
                ("INVALID-NAME".to_string(), "ignored".to_string()),
            ]),
            gemini_dir: None,
            default_model: None,
            enabled: true,
            readonly: false,
            subagent: Default::default(),
            permission_mode: AcpClientPermissionMode::Ask,
        };

        let command =
            render_remote_client_command(&config, Some("/srv/my repo"), false).expect("command");
        assert!(command.starts_with("bash -lc "));
        assert!(command.contains(".nvm/nvm.sh"));
        assert!(command.contains(
            "cd '\\''/srv/my repo'\\'' && exec env PATH=/remote/bin:/usr/bin custom-acp --stdio '\\''with space'\\''"
        ));
    }

    #[test]
    fn resolves_remote_client_config_from_global_config() {
        let config_file = AcpClientConfigFile {
            acp_clients: HashMap::from([(
                "codex".to_string(),
                AcpClientConfig {
                    name: Some("Codex".to_string()),
                    command: "npx".to_string(),
                    args: vec![
                        "--yes".to_string(),
                        "@agentclientprotocol/codex-acp@latest".to_string(),
                    ],
                    env: HashMap::from([("BASE".to_string(), "1".to_string())]),
                    gemini_dir: None,
                    default_model: None,
                    enabled: true,
                    readonly: false,
                    subagent: Default::default(),
                    permission_mode: AcpClientPermissionMode::Ask,
                },
            )]),
        };

        let resolved = resolve_config_for_client(&config_file, "codex", Some("huawei-server"))
            .expect("config");

        assert_eq!(resolved.command, "npx");
        assert_eq!(
            resolved.args,
            vec!["--yes", "@agentclientprotocol/codex-acp@latest"]
        );
        assert_eq!(resolved.env.get("BASE").map(String::as_str), Some("1"));
        assert!(resolved.enabled);
    }

    #[test]
    fn resolves_builtin_dsh_config_for_remote_workspace() {
        let resolved =
            resolve_config_for_client(&AcpClientConfigFile::default(), "dsh", Some("remote-host"))
                .expect("built-in DSH config");

        assert_eq!(resolved.command, "dsh");
        // A remote workspace resolves the same launch as a local one, and both
        // transports materialize the profile first, so the command finds it
        // there either way.
        assert_eq!(resolved.args, vec!["--profile", "openbitfun-acp"]);
        assert!(resolved.enabled);
    }

    #[tokio::test]
    async fn antigravity_uses_advertised_effort_ids_and_checks_acknowledgement() {
        use crate::client::prompt::tests::Harness;

        fn model_config(current: &str) -> serde_json::Value {
            json!({
                "id": "plan_model",
                "name": "Model",
                "category": "model",
                "type": "select",
                "currentValue": current,
                "options": [
                    { "value": "gemini-4-neon-high", "name": "Gemini 4 Neon (High)" },
                    { "value": "provider-xhigh-id", "name": "Gemini 4 Neon (XHigh)" }
                ]
            })
        }

        let mut harness = Harness::new().await;
        let (sender, _) = watch::channel(None);
        let mut session = AcpRemoteSession::new(sender);
        session.active = Some(
            harness
                .active
                .connection()
                .attach_session(NewSessionResponse::new("antigravity-test"), Vec::new())
                .unwrap(),
        );
        session.is_antigravity = true;
        session.models = Some(SessionModelState::new(
            "legacy",
            vec![agent_client_protocol::schema::ModelInfo::new(
                "legacy", "Legacy",
            )],
        ));
        session.config_options =
            vec![serde_json::from_value(model_config("gemini-4-neon-high")).unwrap()];
        assert_eq!(
            session.model_options().current_model_id.as_deref(),
            Some("gemini-4-neon-high")
        );
        let error = session
            .apply_model("gemini-4-neon-medium")
            .await
            .unwrap_err();
        assert!(error.to_string().contains("does not advertise model ID"));

        for confirmed in ["gemini-4-neon-high", "provider-xhigh-id"] {
            let (result, ()) = tokio::join!(session.apply_model("provider-xhigh-id"), async {
                let req = harness.request().await;
                assert_eq!(req["method"], "session/set_config_option");
                assert_eq!(req["params"]["configId"], "plan_model");
                assert_eq!(req["params"]["value"], "provider-xhigh-id");
                harness
                    .send(json!({
                        "jsonrpc": "2.0", "id": req["id"],
                        "result": { "configOptions": [model_config(confirmed)] }
                    }))
                    .await;
            });
            assert_eq!(result.is_ok(), confirmed == "provider-xhigh-id");
            assert_eq!(
                session.model_options().current_model_id.as_deref(),
                Some(confirmed)
            );
        }
    }

    #[tokio::test]
    async fn reap_idle_session_connections_enforces_ttl_lru_and_preserves_preferences() {
        use openbitfun_core::service::config::ConfigManagerSettings;
        use super::super::session_options::{AcpSessionConfigKind, AcpSessionConfigOption};

        let temp = tempfile::tempdir().unwrap();
        let path_manager = Arc::new(PathManager::with_user_root_for_tests(
            temp.path().join("user"),
        ));
        let config_service = Arc::new(
            ConfigService::with_settings(ConfigManagerSettings {
                path_manager: Some(path_manager.clone()),
                ..Default::default()
            })
            .await
            .unwrap(),
        );
        let service = AcpClientService::new(config_service, path_manager).unwrap();

        let make_running = |session_id: &str, age_ms: u64| {
            let conn_id = session_client_connection_id("antigravity", session_id);
            let conn = Arc::new(AcpClientConnection::new(
                conn_id.clone(),
                "antigravity".to_string(),
                default_config_for_builtin_client("antigravity").unwrap(),
                None,
            ));
            conn.last_used_epoch_ms
                .store(now_epoch_ms().saturating_sub(age_ms), Ordering::Release);
            (conn_id, conn)
        };

        // s1 expired by TTL, s2/s3/s4/s5 fresh but exceed max_resident=2, s5 protected.
        let (id1, c1) = make_running("s1", 20 * 60 * 1000);
        let (id2, c2) = make_running("s2", 4 * 60 * 1000);
        let (id3, c3) = make_running("s3", 3 * 60 * 1000);
        let (id4, c4) = make_running("s4", 1 * 60 * 1000);
        let (id5, c5) = make_running("s5", 5 * 60 * 1000);

        // Give s2 live model & thought preferences so we verify they are snapshotted on retire.
        let handle2 = AcpSessionHandle::new();
        {
            let guard = handle2.protocol.lock().await;
            guard.metadata.send_replace(Some(AcpSessionOptions {
                current_model_id: Some("gemini-4-neon-high".to_string()),
                config_options: vec![AcpSessionConfigOption {
                    id: "thought_level".to_string(),
                    name: "Thought".to_string(),
                    description: None,
                    category: Some("thought_level".to_string()),
                    kind: AcpSessionConfigKind::Select {
                        current_value: "high".to_string(),
                        options: vec![super::super::session_options::AcpSessionConfigSelectOption {
                            value: "high".into(), name: "High".into(), description: None,
                        }],
                    },
                }],
                ..AcpSessionOptions::default()
            }));
        }
        c2.sessions.insert("s2:antigravity:/tmp".to_string(), handle2);

        // Lock s3's protocol mutex to simulate an in-flight RPC; reaper must skip it.
        let handle3 = AcpSessionHandle::new();
        let _in_flight_guard = handle3.protocol.clone().lock_owned().await;
        c3.sessions.insert("s3:antigravity:/tmp".to_string(), handle3);

        for (id, conn) in [
            (id1.clone(), c1.clone()),
            (id2.clone(), c2.clone()),
            (id3.clone(), c3.clone()),
            (id4.clone(), c4.clone()),
            (id5.clone(), c5.clone()),
        ] {
            *conn.status.write().await = AcpClientStatus::Running;
            service.clients.insert(id, conn);
        }

        let retired = service
            .reap_idle_session_connections(Some(&id5), 2, Duration::from_secs(10 * 60))
            .await;

        // s1 (TTL) and s2 (oldest evictable LRU) and s4 (next evictable LRU, since s3 is locked and s5 is protected)
        // Wait: 5 total - 1 TTL (s1) = 4 remaining > max_resident(2) => need to evict 2 from fresh_idle [s2, s4]
        assert!(retired.contains(&"s1".to_string()));
        assert!(retired.contains(&"s2".to_string()));
        assert!(retired.contains(&"s4".to_string()));
        assert!(!retired.contains(&"s3".to_string()), "locked in-flight session must not be evicted");
        assert!(!retired.contains(&"s5".to_string()), "protected session must not be evicted");

        assert!(service.clients.contains_key(&id3));
        assert!(service.clients.contains_key(&id5));
        assert!(!service.clients.contains_key(&id1));
        assert!(!service.clients.contains_key(&id2));
        assert!(c2.detached_after_stop.load(Ordering::Acquire));

        let saved_overrides = service.session_launch_overrides.get("s2").unwrap();
        assert_eq!(
            saved_overrides.model_id.as_deref(),
            Some("gemini-4-neon-high")
        );
        assert_eq!(saved_overrides.reasoning_preset.as_deref(), Some("high"));
    }

    #[tokio::test]
    async fn startup_cleanup_guard_retires_connection_and_aborts_connect_task_on_drop() {
        use openbitfun_core::service::config::ConfigManagerSettings;

        let temp = tempfile::tempdir().unwrap();
        let path_manager = Arc::new(PathManager::with_user_root_for_tests(
            temp.path().join("user"),
        ));
        let config_service = Arc::new(
            ConfigService::with_settings(ConfigManagerSettings {
                path_manager: Some(path_manager.clone()),
                ..Default::default()
            })
            .await
            .unwrap(),
        );
        let service = AcpClientService::new(config_service, path_manager).unwrap();
        let conn_id = session_client_connection_id("opencode", "startup-abort-session");
        let conn = test_client_connection(&conn_id);
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        *conn.shutdown_tx.lock().await = Some(shutdown_tx);
        *conn.status.write().await = AcpClientStatus::Starting;
        service.clients.insert(conn_id.clone(), conn.clone());

        let connect_task = tokio::spawn(std::future::pending::<()>());
        let mut guard = StartupCleanupGuard::new(service.clone(), conn.clone());
        guard.attach_connect_task(connect_task.abort_handle());

        // Dropping the armed guard simulates startup cancellation / mid-init abort.
        drop(guard);

        assert!(
            !service.clients.contains_key(&conn_id),
            "aborted startup connection must be removed from registry immediately"
        );
        assert!(conn.detached_after_stop.load(Ordering::Acquire));
        assert!(
            tokio::time::timeout(Duration::from_secs(2), shutdown_rx)
                .await
                .is_ok(),
            "shutdown signal must be delivered on startup cleanup"
        );
        assert!(
            tokio::time::timeout(Duration::from_secs(2), connect_task)
                .await
                .expect("connect_task should finish")
                .expect_err("connect_task must be aborted")
                .is_cancelled()
        );
        assert_eq!(*conn.status.read().await, AcpClientStatus::Stopped);
    }

    #[test]
    fn readonly_permission_mode_allows_readonly_and_flint_mcp_but_blocks_mutations() {
        use agent_client_protocol::schema::{
            SessionId, ToolCallUpdate, ToolCallUpdateFields,
        };

        let make_req = |kind: Option<ToolKind>, title: &str, raw_input: Option<serde_json::Value>| {
            let mut fields = ToolCallUpdateFields::new().title(title.to_string());
            if let Some(k) = kind {
                fields = fields.kind(k);
            }
            if let Some(ri) = raw_input {
                fields = fields.raw_input(ri);
            }
            RequestPermissionRequest::new(
                SessionId::new("fh_test"),
                ToolCallUpdate::new("call_1", fields),
                vec![
                    PermissionOption::new("allow_once", "Allow once", PermissionOptionKind::AllowOnce),
                    PermissionOption::new("reject_once", "Reject once", PermissionOptionKind::RejectOnce),
                ],
            )
        };

        assert!(is_readonly_permission_request_allowed(&make_req(
            Some(ToolKind::Read),
            "read_file",
            None
        )));
        assert!(is_readonly_permission_request_allowed(&make_req(
            Some(ToolKind::Search),
            "grep",
            None
        )));
        assert!(!is_readonly_permission_request_allowed(&make_req(
            Some(ToolKind::Edit),
            "edit_file",
            None
        )));
        assert!(!is_readonly_permission_request_allowed(&make_req(
            Some(ToolKind::Delete),
            "delete_file",
            None
        )));
        assert!(is_readonly_permission_request_allowed(&make_req(
            Some(ToolKind::Execute),
            "Check shell",
            Some(json!({ "command": "echo ok" }))
        )));
        assert!(is_readonly_permission_request_allowed(&make_req(
            Some(ToolKind::Execute),
            "List directory",
            Some(json!({ "command": "ls -la 2>/dev/null" }))
        )));
        assert!(is_readonly_permission_request_allowed(&make_req(
            Some(ToolKind::Execute),
            "Inspect MCP tools",
            Some(json!({ "command": "flint-mcp tools flint-orchestration" }))
        )));
        assert!(is_readonly_permission_request_allowed(&make_req(
            Some(ToolKind::Execute),
            "Query memory",
            Some(json!({ "command": "flint-mcp call flint-orchestration memory_search '{\"query\":\"测试;a|b\"}'" }))
        )));
        assert!(!is_readonly_permission_request_allowed(&make_req(
            Some(ToolKind::Execute),
            "Write file",
            Some(json!({ "command": "echo hi > out.txt" }))
        )));
        assert!(!is_readonly_permission_request_allowed(&make_req(
            Some(ToolKind::Execute),
            "Delete build",
            Some(json!({ "command": "rm -rf target" }))
        )));
        assert!(!is_readonly_permission_request_allowed(&make_req(
            Some(ToolKind::Execute),
            "Mutating MCP call",
            Some(json!({ "command": "flint-mcp call flint-orchestration worker_start '{\"prompt\":\"edit\"}'" }))
        )));
    }

    #[test]
    fn antigravity_404_only_matches_the_complete_final_answer() {
        let banner = format!("⚠ {AGY_NOT_FOUND}");
        let mut round = AcpFinalRound::default();
        round.observe(&AcpClientStreamEvent::AgentText(banner.clone()));
        let detail = round
            .terminal_error(&StopReason::EndTurn, true)
            .unwrap()
            .error_detail();
        assert_eq!(detail.provider.as_deref(), Some("acp:antigravity"));
        assert_eq!(detail.http_status, Some(404));
        assert_eq!(detail.provider_code.as_deref(), Some("NOT_FOUND"));
        assert_eq!(detail.retryable, Some(false));
        assert!(round.terminal_error(&StopReason::EndTurn, false).is_none());
        assert!(round.terminal_error(&StopReason::Cancelled, true).is_none());
        round.has_tools = true;
        assert!(round.terminal_error(&StopReason::EndTurn, true).is_none());

        for report in [
            format!(
                "Diagnosis:
{banner}"
            ),
            format!("> {banner}"),
            format!(
                "{banner}
This was the earlier failure."
            ),
            format!("{banner}{}more text", " ".repeat(1024)),
        ] {
            let mut round = AcpFinalRound::default();
            round.observe(&AcpClientStreamEvent::AgentText(report));
            assert!(round.terminal_error(&StopReason::EndTurn, true).is_none());
        }
    }

    #[test]
    fn structured_acp_prompt_error_prefers_provider_facts_to_message_text() {
        let rpc = Error::new(-32603, "wrapper reported a quota error").data(json!({
            "error": {"code": 404, "status": "NOT_FOUND", "message": "Requested entity was not found."}
        }));
        let detail =
            provider_prompt_error(PromptError::Protocol(rpc), "antigravity").error_detail();
        assert_eq!(detail.http_status, Some(404));
        assert_eq!(detail.provider_code.as_deref(), Some("NOT_FOUND"));
        assert_eq!(detail.provider.as_deref(), Some("acp:antigravity"));
        let normalized = Error::new(-32603, "wrapper").data(json!({
            "providerError": { "message": "opaque", "category": "network", "deliveryUncertain": true }
        }));
        let detail =
            provider_prompt_error(PromptError::Protocol(normalized), "antigravity").error_detail();
        assert_eq!(detail.retryable, Some(false));
        assert_eq!(
            detail.recovery_constraint.as_deref(),
            Some("model_delivery_uncertain")
        );
        // ACP's own ResourceNotFound is not an upstream HTTP 404.
        let rpc = Error::new(-32002, "session not found");
        assert!(matches!(
            provider_prompt_error(PromptError::Protocol(rpc), "antigravity"),
            OpenBitFunError::Service(_)
        ));
    }

    #[tokio::test]
    async fn antigravity_tool_results_survive_a_terminal_404_and_explicit_continuation() {
        use crate::client::prompt::tests::Harness;
        use openbitfun_core::service::config::ConfigManagerSettings;

        let root = tempfile::tempdir().unwrap();
        let paths = Arc::new(PathManager::with_user_root_for_tests(
            root.path().join("user"),
        ));
        let config = ConfigService::with_settings(ConfigManagerSettings {
            path_manager: Some(paths.clone()),
            ..Default::default()
        })
        .await
        .unwrap();
        let service = AcpClientService::new(Arc::new(config), paths).unwrap();
        let mut agent = Harness::new().await;
        let id = session_client_connection_id("antigravity", "chat");
        let client = Arc::new(AcpClientConnection::new(
            id.clone(),
            "antigravity".into(),
            default_config_for_builtin_client("antigravity").unwrap(),
            None,
        ));
        let cx = agent.active.connection();
        let session = AcpSessionHandle::new();
        session.protocol.lock().await.active = Some(
            cx.attach_session(NewSessionResponse::new("agy-fixture"), vec![])
                .unwrap(),
        );
        client.sessions.insert(
            build_session_key("chat", "antigravity", root.path()),
            session,
        );
        *client.connection.write().await = Some(cx);
        *client.status.write().await = AcpClientStatus::Running;
        service.clients.insert(id, client);

        let mut trace = Vec::new();
        let (result, ()) = tokio::join!(
            service.prompt_agent_stream(
                "antigravity",
                vec!["do work".into()],
                None,
                Some(root.path().display().to_string()),
                Some("offline-fixture".into()),
                "chat".into(),
                None,
                None,
                Some(5),
                |event| {
                    trace.push(event);
                    Ok(())
                },
            ),
            async {
                let req = agent.request().await;
                assert_eq!(req["method"], "session/prompt");
                for index in 0..3 {
                    agent
                        .send(json!({"jsonrpc":"2.0","method":"session/update","params":{
                            "sessionId":"agy-fixture","update":{"sessionUpdate":"tool_call_update",
                            "toolCallId": format!("call-{index}"), "status":"completed",
                            "rawOutput":{"receipt":index}}
                        }}))
                        .await;
                }
                for chunk in [
                    "⚠ NOT_FOUND (code 404): ",
                    "Requested entity was not found.",
                ] {
                    agent.send(json!({"jsonrpc":"2.0","method":"session/update","params":{
                        "sessionId":"agy-fixture","update":{"sessionUpdate":"agent_message_chunk",
                        "content":{"type":"text","text":chunk}}
                    }})).await;
                }
                agent
                    .send(
                        json!({"jsonrpc":"2.0","id":req["id"],"result":{"stopReason":"end_turn"}}),
                    )
                    .await;
            }
        );
        assert_eq!(result.unwrap_err().error_detail().http_status, Some(404));
        assert!(!trace
            .iter()
            .any(|e| matches!(e, AcpClientStreamEvent::Completed)));
        let receipts: Vec<_> = trace
            .iter()
            .filter_map(|event| match event {
                AcpClientStreamEvent::ToolEvent(ToolEventData::Completed {
                    identity,
                    result,
                    ..
                }) => Some((identity.tool_id.clone(), result["receipt"].clone())),
                _ => None,
            })
            .collect();
        assert_eq!(
            receipts,
            (0..3)
                .map(|i| (format!("call-{i}"), json!(i)))
                .collect::<Vec<_>>()
        );

        let (result, params) = tokio::join!(
            service.prompt_agent_stream(
                "antigravity",
                vec!["continue".into()],
                None,
                Some(root.path().display().to_string()),
                Some("offline-fixture".into()),
                "chat".into(),
                None,
                None,
                Some(5),
                |_| Ok(()),
            ),
            agent.finish_with_text("done", "end_turn")
        );
        result.unwrap();
        assert_eq!(params["sessionId"], "agy-fixture");
        assert_eq!(params["prompt"], json!([{"type":"text","text":"continue"}]));
    }

    #[test]
    fn observe_acp_round_tracks_final_round_quota_banner_only() {
        let mut round = AcpFinalRound::default();
        round.observe(&AcpClientStreamEvent::AgentText(
            "⚠ Individual quota reached. Please upgrade your subscription to increase your limits.".into(),
        ));
        assert!(round.terminal_error(&StopReason::EndTurn, true).is_some());
        assert_eq!(
            detect_fatal_acp_turn_error(
                "## Audit Summary\nFound 'Individual quota reached' in history_seed.rs."
            ),
            None
        );
    }

    #[tokio::test]
    async fn prompt_after_different_cwd_attach_detaches_stale_handler_and_receives_updates() {
        use crate::client::prompt::tests::Harness;
        use agent_client_protocol::schema::{
            AgentCapabilities, SessionCapabilities, SessionResumeCapabilities,
        };
        use openbitfun_core::service::config::ConfigManagerSettings;

        let root = tempfile::tempdir().unwrap();
        let assistant_dir = root.path().join("assistant-ws");
        let project_dir = root.path().join("project-repo");
        std::fs::create_dir_all(&assistant_dir).unwrap();
        std::fs::create_dir_all(&project_dir).unwrap();

        let paths = Arc::new(PathManager::with_user_root_for_tests(
            root.path().join("user"),
        ));
        let config = ConfigService::with_settings(ConfigManagerSettings {
            path_manager: Some(paths.clone()),
            ..Default::default()
        })
        .await
        .unwrap();
        let service = AcpClientService::new(Arc::new(config), paths).unwrap();
        let mut agent = Harness::new().await;
        let id = session_client_connection_id("omp", "dlg-reused");
        let client = Arc::new(AcpClientConnection::new(
            id.clone(),
            "omp".into(),
            default_config_for_builtin_client("omp").unwrap(),
            None,
        ));
        let cx = agent.active.connection();

        // Simulate `get_acp_session_options` attaching the remote session under `assistant_dir`.
        let session = AcpSessionHandle::new();
        {
            let mut guard = session.protocol.lock().await;
            guard.active = Some(
                cx.attach_session(NewSessionResponse::new("remote-reused-1"), vec![])
                    .unwrap(),
            );
            guard.bound_cwd = Some(assistant_dir.clone());
        }
        client.sessions.insert(
            build_session_key("dlg-reused", "omp", &assistant_dir),
            session,
        );
        // Same canonical key across cwds prevents duplicate ActiveSessionHandlers on one connection.
        assert_eq!(
            build_session_key("dlg-reused", "omp", &assistant_dir),
            build_session_key("dlg-reused", "omp", &project_dir),
        );

        *client.connection.write().await = Some(cx);
        *client.agent_capabilities.write().await = Some(
            AgentCapabilities::new().session_capabilities(
                SessionCapabilities::new().resume(SessionResumeCapabilities::new()),
            ),
        );
        *client.status.write().await = AcpClientStatus::Running;
        service.clients.insert(id, client);

        // Now send a delegated prompt for the same session under `project_dir`.
        // The old ActiveSession bound to `assistant_dir` must be detached first so
        // `session/update` notifications are delivered to this prompt stream instead of
        // being swallowed by the stale handler.
        let mut chunks = Vec::new();
        let (result, ()) = tokio::join!(
            service.prompt_agent_stream(
                "omp",
                vec!["continue in project".into()],
                None,
                Some(project_dir.display().to_string()),
                Some("offline-fixture".into()),
                "dlg-reused".into(),
                None,
                None,
                Some(5),
                |event| {
                    if let AcpClientStreamEvent::AgentText(text) = event {
                        chunks.push(text);
                    }
                    Ok(())
                },
            ),
            async {
                let new_req = agent.request().await;
                assert_eq!(new_req["method"], "session/new");
                assert_eq!(new_req["params"]["cwd"], project_dir.display().to_string());
                agent
                    .send(json!({
                        "jsonrpc": "2.0",
                        "id": new_req["id"],
                        "result": {
                            "sessionId": "remote-reused-1",
                            "models": {
                                "currentModelId": "test-model",
                                "availableModels": [{"modelId": "test-model", "name": "Test"}]
                            }
                        }
                    }))
                    .await;

                let prompt_req = agent.request().await;
                assert_eq!(prompt_req["method"], "session/prompt");
                assert_eq!(prompt_req["params"]["sessionId"], "remote-reused-1");
                agent
                    .send(json!({
                        "jsonrpc": "2.0",
                        "method": "session/update",
                        "params": {
                            "sessionId": "remote-reused-1",
                            "update": {
                                "sessionUpdate": "agent_message_chunk",
                                "content": {"type": "text", "text": "stream-delivered-ok"}
                            }
                        }
                    }))
                    .await;
                agent
                    .send(json!({
                        "jsonrpc": "2.0",
                        "id": prompt_req["id"],
                        "result": {"stopReason": "end_turn"}
                    }))
                    .await;
            }
        );
        result.unwrap();
        assert_eq!(chunks, vec!["stream-delivered-ok".to_string()]);
    }
}
