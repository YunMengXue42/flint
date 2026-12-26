//! Extensions pack for `flint-daemon`: Skills, MCP Servers, Custom Agents,
//! Subagents, Modes/Agent Profiles, Instruction Sources, and External Hooks.
//!
//! Zero Tauri / legacy core dependencies — uses only local disk persistence,
//! [`ConfigStore`], and the daemon event bus.
//!
//! Wire contracts mirror:
//! - `src/apps/desktop/src/api/skill_api.rs` & `ConfigAPI.ts`
//! - `src/apps/desktop/src/api/mcp_api.rs` & `MCPAPI.ts`
//! - `src/apps/desktop/src/api/custom_agent_api.rs` & `CustomAgentAPI.ts`
//! - `src/apps/desktop/src/api/subagent_api.rs` & `SubagentAPI.ts`
//! - `src/web-ui/src/infrastructure/api/service-api/InstructionSourcesAPI.ts`
//! - `src/web-ui/src/infrastructure/api/service-api/ExternalHooksAPI.ts`
//! - `src/web-ui/src/infrastructure/api/service-api/AgentAPI.ts`

use crate::config::{atomic_write_json, resolve_flint_data_dir, unwrap_request, ConfigStore};
use crate::{DaemonEventBus, DaemonRouter};
use async_trait::async_trait;
use chrono::Utc;
use flint_kernel::{
    KernelTool, PermissionIntent, ToolCtx, ToolError, ToolExposure, ToolOutput, ToolUpdateSink,
};
use futures_util::StreamExt;
use openbitfun_core::util::process_manager::create_tokio_command;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::sync::{oneshot, Mutex, Semaphore};
use tokio::task::{JoinHandle, JoinSet};
use uuid::Uuid;

/// Tree ownership for daemon-launched extensions and isolated browser instances.
/// The core process facade exposes whole-command output but not its streaming
/// ProcessTreeChild. Keep the same ownership boundary here for std and Tokio
/// children: a private process group on Unix, a kill-on-close Job on Windows.
/// There is deliberately no constructor from a PID, executable name or CDP URL.
pub(crate) mod owned_process {
    use std::{io, process};

    pub(crate) struct TreeGuard {
        #[cfg(unix)]
        pgid: Option<i32>,
        #[cfg(windows)]
        job: Option<std::os::windows::io::OwnedHandle>,
    }

    impl TreeGuard {
        #[cfg(windows)]
        pub(crate) fn has_live_processes(&self) -> io::Result<bool> {
            Ok(windows_job::active_processes(self)? > 0)
        }

        pub(crate) fn terminate(&mut self) -> io::Result<()> {
            #[cfg(unix)]
            if let Some(id) = self.pgid {
                unsafe extern "C" {
                    fn kill(pid: i32, sig: i32) -> i32;
                }
                // SAFETY: the positive ID is the group leader we spawned with
                // process_group(0); a negative pid signals only that group.
                if unsafe { kill(-id, 9) } == -1 {
                    let err = io::Error::last_os_error();
                    if err.raw_os_error() != Some(3) {
                        return Err(err);
                    } // ESRCH
                }
                self.pgid = None;
            }
            #[cfg(windows)]
            drop(self.job.take());
            Ok(())
        }
    }

    impl Drop for TreeGuard {
        fn drop(&mut self) {
            if let Err(error) = self.terminate() {
                log::warn!("Failed to terminate an owned process group: {error}");
            }
        }
    }

    pub(crate) fn spawn_std(cmd: &mut process::Command) -> io::Result<(process::Child, TreeGuard)> {
        #[cfg(unix)]
        {
            use std::os::unix::process::CommandExt;
            let child = cmd.process_group(0).spawn()?;
            let tree = TreeGuard {
                pgid: Some(child.id() as i32),
            };
            Ok((child, tree))
        }
        #[cfg(windows)]
        {
            use std::os::windows::{io::AsRawHandle, process::CommandExt};
            let tree = windows_job::create()?;
            let mut child = cmd.creation_flags(windows_job::FLAGS).spawn()?;
            if let Err(err) = windows_job::attach(&tree, child.as_raw_handle()) {
                let _ = child.kill();
                let _ = child.wait();
                return Err(err);
            }
            Ok((child, tree))
        }
    }

    pub(crate) fn spawn_tokio(
        cmd: &mut tokio::process::Command,
    ) -> io::Result<(tokio::process::Child, TreeGuard)> {
        cmd.kill_on_drop(true);
        #[cfg(unix)]
        {
            let child = cmd.process_group(0).spawn()?;
            let id = child
                .id()
                .ok_or_else(|| io::Error::other("missing managed child PID"))?;
            Ok((
                child,
                TreeGuard {
                    pgid: Some(id as i32),
                },
            ))
        }
        #[cfg(windows)]
        {
            let tree = windows_job::create()?;
            let mut child = cmd.creation_flags(windows_job::FLAGS).spawn()?;
            if let Err(err) = child
                .raw_handle()
                .ok_or_else(|| io::Error::other("missing managed child handle"))
                .and_then(|handle| windows_job::attach(&tree, handle))
            {
                let _ = child.start_kill();
                return Err(err);
            }
            Ok((child, tree))
        }
    }

    #[cfg(windows)]
    mod windows_job {
        use super::{io, TreeGuard};
        use std::ffi::c_void;
        use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle, RawHandle};

        // The child must not be able to start a wrapper's descendants before
        // assignment. Fail closed on hosts which disallow nested Jobs.
        pub(super) const FLAGS: u32 = 0x0800_0000 | 0x0000_0004; // NO_WINDOW | SUSPENDED

        #[repr(C)]
        #[derive(Default)]
        struct BasicLimits {
            process_time: i64,
            job_time: i64,
            flags: u32,
            min_working_set: usize,
            max_working_set: usize,
            active_process_limit: u32,
            affinity: usize,
            priority: u32,
            scheduling: u32,
        }

        #[repr(C)]
        #[derive(Default)]
        struct ExtendedLimits {
            basic: BasicLimits,
            io_counters: [u64; 6],
            memory_limits_and_peaks: [usize; 4],
        }

        #[repr(C)]
        #[derive(Default)]
        struct BasicAccounting {
            total_user_time: i64,
            total_kernel_time: i64,
            this_period_total_user_time: i64,
            this_period_total_kernel_time: i64,
            total_page_fault_count: u32,
            total_processes: u32,
            active_processes: u32,
            total_terminated_processes: u32,
        }

        #[link(name = "kernel32")]
        unsafe extern "system" {
            fn CreateJobObjectW(attrs: *const c_void, name: *const u16) -> RawHandle;
            fn SetInformationJobObject(
                job: RawHandle,
                class: i32,
                info: *const ExtendedLimits,
                size: u32,
            ) -> i32;
            fn QueryInformationJobObject(
                job: RawHandle,
                class: i32,
                info: *mut c_void,
                size: u32,
                return_length: *mut u32,
            ) -> i32;
            fn AssignProcessToJobObject(job: RawHandle, process: RawHandle) -> i32;
        }
        #[link(name = "ntdll")]
        unsafe extern "system" {
            fn NtResumeProcess(process: RawHandle) -> i32;
        }

        pub(super) fn create() -> io::Result<TreeGuard> {
            // SAFETY: no name, no inherited/borrowed security attributes.
            let raw = unsafe { CreateJobObjectW(std::ptr::null(), std::ptr::null()) };
            if raw.is_null() {
                return Err(io::Error::last_os_error());
            }
            // SAFETY: the new job handle is transferred exactly once.
            let job = unsafe { OwnedHandle::from_raw_handle(raw) };
            let mut limits = ExtendedLimits::default();
            // JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE (0x2000) reaps all in-tree
            // descendants when the Job closes. JOB_OBJECT_LIMIT_BREAKAWAY_OK
            // (0x0800, NOT SILENT_BREAKAWAY_OK) permits descendants that
            // explicitly pass CREATE_BREAKAWAY_FROM_JOB to opt out, while
            // ordinary inherited children/grandchildren remain bound to the Job.
            const JOB_OBJECT_LIMIT_BREAKAWAY_OK: u32 = 0x0800;
            const JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE: u32 = 0x2000;
            limits.basic.flags =
                JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE | JOB_OBJECT_LIMIT_BREAKAWAY_OK;
            // SAFETY: class 9 uses the repr(C) JOBOBJECT_EXTENDED_LIMIT_INFORMATION layout.
            if unsafe {
                SetInformationJobObject(raw, 9, &limits, std::mem::size_of_val(&limits) as u32)
            } == 0
            {
                return Err(io::Error::last_os_error());
            }
            Ok(TreeGuard { job: Some(job) })
        }

        pub(super) fn attach(tree: &TreeGuard, process: RawHandle) -> io::Result<()> {
            let job = tree.job.as_ref().expect("new job").as_raw_handle();
            // SAFETY: process is borrowed from the newly created suspended child, job remains owned.
            if unsafe { AssignProcessToJobObject(job, process) } == 0 {
                return Err(io::Error::last_os_error());
            }
            // SAFETY: resume only our own child after successful assignment.
            let status = unsafe { NtResumeProcess(process) };
            if status < 0 {
                return Err(io::Error::other(format!(
                    "Cannot resume managed child ({status:#x})"
                )));
            }
            Ok(())
        }

        pub(super) fn active_processes(tree: &TreeGuard) -> io::Result<u32> {
            let Some(job) = tree.job.as_ref() else {
                return Ok(0);
            };
            let mut accounting = BasicAccounting::default();
            let mut written: u32 = 0;
            // SAFETY: class 1 uses the repr(C) JOBOBJECT_BASIC_ACCOUNTING_INFORMATION layout.
            let ok = unsafe {
                QueryInformationJobObject(
                    job.as_raw_handle(),
                    1,
                    (&mut accounting as *mut BasicAccounting).cast::<c_void>(),
                    std::mem::size_of_val(&accounting) as u32,
                    &mut written,
                )
            };
            if ok == 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(accounting.active_processes)
        }
    }
}

// ─── Event Names ─────────────────────────────────────────────────────────────

pub const EVENT_MCP_STATUS_CHANGED: &str = "mcp://status-changed";
pub const EVENT_MCP_SERVERS_CHANGED: &str = "mcp://servers-changed";
pub const EVENT_MCP_INTERACTION_REQUEST: &str = "backend-event-mcpinteractionrequest";
pub const EVENT_SKILLS_CHANGED: &str = "extensions://skills-changed";
pub const EVENT_AGENTS_CHANGED: &str = "extensions://agents-changed";
pub const EVENT_HOOKS_CHANGED: &str = "extensions://hooks-changed";

// ─── Built-in Tool & Agent Constants ─────────────────────────────────────────

const BUILTIN_TOOL_NAMES: &[&str] = &[
    "Read",
    "ReadFiles",
    "Edit",
    "Write",
    "Delete",
    "LS",
    "Ls",
    "FileStats",
    "Glob",
    "Grep",
    "ExecCommand",
    "Bash",
    "AskUserQuestion",
    "TodoWrite",
    "WebFetch",
];

const READONLY_BUILTIN_TOOL_NAMES: &[&str] = &[
    "Read",
    "ReadFiles",
    "LS",
    "Ls",
    "FileStats",
    "Glob",
    "Grep",
    "WebFetch",
    "AskUserQuestion",
];

const DEFAULT_CUSTOM_MODE_TOOLS: &[&str] = &[
    "Read",
    "Glob",
    "Grep",
    "Write",
    "Edit",
    "Delete",
    "ExecCommand",
    "WriteStdin",
    "ExecControl",
    "AgentSpawn",
    "AgentFork",
    "AgentSendInput",
    "AgentControl",
    "AgentList",
    "AgentWait",
    "ListModels",
    "Skill",
    "WebSearch",
    "WebFetch",
    "get_goal",
    "create_goal",
    "update_goal",
];

const DEFAULT_CUSTOM_SUBAGENT_TOOLS: &[&str] = &["LS", "Read", "Glob", "Grep"];

const VALID_USER_CONTEXT_SECTIONS: &[&str] = &[
    "workspace_context",
    "workspace_instructions",
    "project_layout",
];

// ─── Store ───────────────────────────────────────────────────────────────────

/// Thread-safe local-disk store backing all extension RPC commands (Skills,
/// MCP Servers, Custom Agents, Subagents, Instruction Sources, External Hooks).
pub struct ExtensionsStore {
    base_dir: PathBuf,
    user_home: Option<PathBuf>,
    config_store: Arc<ConfigStore>,
    auto_install_builtin_skills: bool,
    mcp_runtime: Mutex<McpRuntimeState>,
    interaction_broker: McpInteractionBroker,
    mcp_io_lock: Mutex<()>,
    hooks_state: Mutex<ExternalHooksState>,
    hooks_io_lock: Mutex<()>,
}

impl ExtensionsStore {
    /// Creates an isolated store rooted at `base_dir` (ideal for hermetic tests).
    /// User-home scanning defaults to `<base_dir>/home` so tests never read
    /// host machine files unintentionally.
    pub fn new(base_dir: PathBuf, config_store: Arc<ConfigStore>) -> Self {
        let user_home = Some(base_dir.join("home"));
        Self::with_user_home(base_dir, user_home, config_store)
    }

    /// Creates a store with an explicit optional user home directory for
    /// user-level instruction and external hook discovery.
    pub fn with_user_home(
        base_dir: PathBuf,
        user_home: Option<PathBuf>,
        config_store: Arc<ConfigStore>,
    ) -> Self {
        let hooks_path = base_dir.join("extensions").join("external_hooks.json");
        let hooks_state = load_external_hooks_state(&hooks_path);
        Self {
            base_dir,
            user_home,
            config_store,
            auto_install_builtin_skills: false,
            mcp_runtime: Mutex::new(McpRuntimeState::default()),
            interaction_broker: McpInteractionBroker::new(),
            mcp_io_lock: Mutex::new(()),
            hooks_state: Mutex::new(hooks_state),
            hooks_io_lock: Mutex::new(()),
        }
    }

    /// Enables or disables idempotent installation of embedded built-in skills
    /// into `<base_dir>/skills/.system` before scanning skills.
    pub fn with_builtin_skills(mut self, enabled: bool) -> Self {
        self.auto_install_builtin_skills = enabled;
        self
    }

    /// Idempotently installs embedded built-in skills into `<base_dir>/skills/.system`.
    pub async fn ensure_builtin_skills_installed(&self) {
        let user_skills_dir = self.user_skills_dir();
        if let Err(error) =
            openbitfun_core::service::skills::builtin::ensure_builtin_skills_installed_at(
                &user_skills_dir,
            )
            .await
        {
            log::warn!(
                "[flint-daemon] Failed to synchronize built-in skills at {}: {}",
                user_skills_dir.display(),
                error
            );
        }
    }

    pub fn interaction_broker(&self) -> &McpInteractionBroker {
        &self.interaction_broker
    }

    /// Creates a production store resolved from `FLINT_DATA_DIR` / OS defaults
    /// and the current OS user home directory.
    pub fn from_env(config_store: Arc<ConfigStore>) -> Self {
        let base_dir = resolve_flint_data_dir();
        let user_home = resolve_os_home_dir();
        Self::with_user_home(base_dir, user_home, config_store).with_builtin_skills(true)
    }

    pub fn base_dir(&self) -> &Path {
        &self.base_dir
    }

    pub fn user_skills_dir(&self) -> PathBuf {
        self.base_dir.join("skills")
    }

    pub fn user_agents_dir(&self) -> PathBuf {
        self.base_dir.join("agents")
    }

    pub fn mcp_config_path(&self) -> PathBuf {
        self.base_dir.join("config").join("mcp.json")
    }

    pub fn hooks_store_path(&self) -> PathBuf {
        self.base_dir.join("extensions").join("external_hooks.json")
    }

    pub fn flint_user_hooks_file(&self) -> PathBuf {
        self.base_dir.join("config").join("hooks.json")
    }

    fn legacy_flint_user_hooks_file(&self) -> PathBuf {
        self.base_dir.join("hooks.json")
    }

    fn resolve_flint_user_hooks_file_for_read(&self) -> PathBuf {
        let primary = self.flint_user_hooks_file();
        if primary.is_file() {
            return primary;
        }
        let legacy = self.legacy_flint_user_hooks_file();
        if legacy.is_file() {
            legacy
        } else {
            primary
        }
    }

    fn workspaces_catalog_path(&self) -> PathBuf {
        self.base_dir.join("data").join("workspace_data.json")
    }

    fn legacy_workspaces_catalog_path(&self) -> PathBuf {
        self.base_dir.join("workspaces.json")
    }

    fn resolve_workspace_root(
        &self,
        workspace_id: Option<&str>,
        workspace_path: Option<&str>,
    ) -> Result<Option<PathBuf>, String> {
        if let Some(raw_path) = workspace_path.map(str::trim).filter(|s| !s.is_empty()) {
            return Ok(Some(PathBuf::from(raw_path)));
        }

        let Some(raw_id) = workspace_id.map(str::trim).filter(|s| !s.is_empty()) else {
            return Ok(None);
        };

        // Look up in persisted workspace catalog (`data/workspace_data.json` first,
        // falling back to legacy `workspaces.json`).
        for catalog_path in [
            self.workspaces_catalog_path(),
            self.legacy_workspaces_catalog_path(),
        ] {
            if let Some(root) = fs::read_to_string(&catalog_path)
                .ok()
                .and_then(|content| serde_json::from_str::<Value>(&content).ok())
                .and_then(|catalog| {
                    catalog
                        .get("workspaces")
                        .and_then(|w| w.get(raw_id))
                        .and_then(|entry| entry.get("rootPath").or_else(|| entry.get("root_path")))
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                        .map(PathBuf::from)
                })
            {
                return Ok(Some(root));
            }
        }

        // Fall back to treating workspaceId as a direct local directory path if it exists.
        let candidate = PathBuf::from(raw_id);
        if candidate.is_dir() {
            return Ok(Some(candidate));
        }

        Err(format!("Unknown workspace reference: '{raw_id}'"))
    }

    async fn scan_skills_async(
        self: &Arc<Self>,
        workspace_root: Option<PathBuf>,
    ) -> Result<(Vec<SkillInfo>, Vec<SkillScanDiagnostic>), String> {
        if self.auto_install_builtin_skills {
            self.ensure_builtin_skills_installed().await;
        }
        let store = Arc::clone(self);
        tokio::task::spawn_blocking(move || scan_skills(&store, workspace_root.as_deref()))
            .await
            .map_err(|e| format!("Skill scan task failed: {e}"))
    }

    async fn load_project_skill_policy_async(
        workspace_root: PathBuf,
    ) -> Result<ProjectSkillPolicyDoc, String> {
        tokio::task::spawn_blocking(move || load_project_skill_policy(&workspace_root))
            .await
            .map_err(|e| format!("Load project skill policy task failed: {e}"))
    }

    async fn save_project_skill_policy_async(
        workspace_root: PathBuf,
        doc: ProjectSkillPolicyDoc,
    ) -> Result<(), String> {
        tokio::task::spawn_blocking(move || save_project_skill_policy(&workspace_root, &doc))
            .await
            .map_err(|e| format!("Save project skill policy task failed: {e}"))?
    }

    async fn load_mcp_config_async(&self) -> Result<Value, String> {
        let config_doc = self
            .config_store
            .get_path(Some("mcp_servers"))
            .await
            .ok()
            .filter(|doc| {
                doc.as_object()
                    .and_then(|m| m.get("mcpServers"))
                    .is_some_and(Value::is_object)
            });
        if let Some(doc) = config_doc.as_ref() {
            let has_entries = doc
                .as_object()
                .and_then(|m| m.get("mcpServers"))
                .and_then(Value::as_object)
                .is_some_and(|servers| !servers.is_empty());
            if has_entries {
                return Ok(doc.clone());
            }
        }
        let path = self.mcp_config_path();
        tokio::task::spawn_blocking(move || {
            if !path.exists() {
                if let Some(doc) = config_doc {
                    return doc;
                }
            }
            load_mcp_config_document(&path)
        })
        .await
        .map_err(|e| format!("Load MCP config task failed: {e}"))
    }

    async fn save_mcp_config_async(&self, doc: Value) -> Result<(), String> {
        validate_mcp_document(&doc)?;
        let _io_guard = self.mcp_io_lock.lock().await;
        // Keep Tauri `config/app.json` `"mcp_servers"` and `config/mcp.json` in sync.
        // Use a silent event bus here so MCP mutations keep emitting only their dedicated `mcp://*` events.
        let silent_events = DaemonEventBus::new(1);
        self.config_store
            .set_path("mcp_servers", doc.clone(), &silent_events)
            .await?;
        let path = self.mcp_config_path();
        tokio::task::spawn_blocking(move || save_mcp_config_document(&path, &doc))
            .await
            .map_err(|e| format!("Save MCP config task failed: {e}"))?
    }

    async fn scan_custom_agents_async(
        self: &Arc<Self>,
        workspace_root: Option<PathBuf>,
    ) -> Result<Vec<CustomAgentDetail>, String> {
        let store = Arc::clone(self);
        tokio::task::spawn_blocking(move || scan_custom_agents(&store, workspace_root.as_deref()))
            .await
            .map_err(|e| format!("Custom agent scan task failed: {e}"))
    }

    async fn all_existing_agent_ids_async(
        self: &Arc<Self>,
        workspace_root: Option<PathBuf>,
    ) -> Result<HashSet<String>, String> {
        let store = Arc::clone(self);
        tokio::task::spawn_blocking(move || {
            all_existing_agent_ids(&store, workspace_root.as_deref())
        })
        .await
        .map_err(|e| format!("Agent ID scan task failed: {e}"))
    }

    async fn scan_instruction_sources_async(
        self: &Arc<Self>,
        workspace_root: Option<PathBuf>,
    ) -> Result<InstructionSourceCatalog, String> {
        let store = Arc::clone(self);
        tokio::task::spawn_blocking(move || {
            scan_instruction_sources(&store, workspace_root.as_deref())
        })
        .await
        .map_err(|e| format!("Instruction source scan task failed: {e}"))
    }

    async fn discover_external_hooks_async(
        self: &Arc<Self>,
        workspace_root: Option<PathBuf>,
    ) -> Result<DiscoveredHookScan, String> {
        let store = Arc::clone(self);
        tokio::task::spawn_blocking(move || {
            discover_external_hooks(&store, workspace_root.as_deref())
        })
        .await
        .map_err(|e| format!("External hooks discovery task failed: {e}"))
    }

    async fn save_external_hooks_state_async(
        &self,
        snapshot: ExternalHooksState,
    ) -> Result<(), String> {
        let _io_guard = self.hooks_io_lock.lock().await;
        let path = self.hooks_store_path();
        tokio::task::spawn_blocking(move || save_external_hooks_state(&path, &snapshot))
            .await
            .map_err(|e| format!("Save external hooks state task failed: {e}"))?
    }
}

// ─── Shared Helpers ──────────────────────────────────────────────────────────

fn resolve_os_home_dir() -> Option<PathBuf> {
    std::env::var_os("USERPROFILE")
        .or_else(|| std::env::var_os("HOME"))
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
}

fn strip_windows_verbatim_prefix(path: PathBuf) -> String {
    let raw = path.to_string_lossy().into_owned();
    #[cfg(target_os = "windows")]
    {
        if let Some(rest) = raw.strip_prefix(r"\\?\UNC\") {
            return format!(r"\\{rest}");
        }
        if let Some(rest) = raw.strip_prefix(r"\\?\") {
            return rest.to_string();
        }
    }
    raw
}

fn display_path(path: &Path) -> String {
    match fs::canonicalize(path) {
        Ok(canonical) => strip_windows_verbatim_prefix(canonical),
        Err(_) => strip_windows_verbatim_prefix(path.to_path_buf()),
    }
}

fn canonical_key(path: &Path) -> String {
    let resolved = display_path(path);
    #[cfg(target_os = "windows")]
    {
        resolved.replace('/', "\\").to_ascii_lowercase()
    }
    #[cfg(not(target_os = "windows"))]
    {
        resolved
    }
}

fn fnv1a_64_hex(bytes: &[u8]) -> String {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    format!("{hash:016x}")
}

fn canonical_json_string(value: &Value) -> String {
    fn sort_value(v: &Value) -> Value {
        match v {
            Value::Object(map) => {
                let mut sorted = BTreeMap::new();
                for (k, val) in map {
                    sorted.insert(k.clone(), sort_value(val));
                }
                let mut out = Map::new();
                for (k, val) in sorted {
                    out.insert(k, val);
                }
                Value::Object(out)
            }
            Value::Array(items) => Value::Array(items.iter().map(sort_value).collect()),
            other => other.clone(),
        }
    }
    serde_json::to_string(&sort_value(value)).unwrap_or_default()
}

fn param_str<'a>(req: &'a Value, camel: &str, snake: &str) -> Option<&'a str> {
    req.get(camel)
        .or_else(|| req.get(snake))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

fn param_str_raw<'a>(req: &'a Value, camel: &str, snake: &str) -> Option<&'a str> {
    req.get(camel)
        .or_else(|| req.get(snake))
        .and_then(Value::as_str)
}

fn param_bool(req: &Value, camel: &str, snake: &str) -> Option<bool> {
    req.get(camel)
        .or_else(|| req.get(snake))
        .and_then(Value::as_bool)
}

fn param_string_vec(req: &Value, camel: &str, snake: &str) -> Option<Vec<String>> {
    let arr = req
        .get(camel)
        .or_else(|| req.get(snake))
        .and_then(Value::as_array)?;
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        if let Some(s) = item.as_str() {
            out.push(s.to_string());
        }
    }
    Some(out)
}

fn workspace_params(req: &Value) -> (Option<&str>, Option<&str>) {
    (
        param_str(req, "workspaceId", "workspace_id"),
        param_str(req, "workspacePath", "workspace_path"),
    )
}

fn count_and_hash_dir(root: &Path) -> Result<(usize, String), String> {
    let mut files = Vec::new();
    collect_files_sorted(root, root, &mut files)?;
    files.sort_by(|a, b| a.0.cmp(&b.0));

    let mut hash_input = Vec::new();
    for (rel, full) in &files {
        hash_input.extend_from_slice(rel.as_bytes());
        hash_input.push(0);
        if let Ok(bytes) = fs::read(full) {
            hash_input.extend_from_slice(&bytes);
        }
        hash_input.push(0xff);
    }
    Ok((files.len(), fnv1a_64_hex(&hash_input)))
}

fn collect_files_sorted(
    root: &Path,
    dir: &Path,
    out: &mut Vec<(String, PathBuf)>,
) -> Result<(), String> {
    let entries = fs::read_dir(dir)
        .map_err(|e| format!("Failed to read directory '{}': {e}", dir.display()))?;
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            collect_files_sorted(root, &path, out)?;
        } else if path.is_file() {
            let rel = path
                .strip_prefix(root)
                .unwrap_or(&path)
                .to_string_lossy()
                .replace('\\', "/");
            out.push((rel, path));
        }
    }
    Ok(())
}

// ─── Minimal YAML Frontmatter Parser ─────────────────────────────────────────

#[derive(Debug, Default)]
struct FrontMatter {
    scalars: HashMap<String, String>,
    lists: HashMap<String, Vec<String>>,
    body: String,
}

fn unquote_yaml_scalar(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.len() >= 2
        && ((trimmed.starts_with('"') && trimmed.ends_with('"'))
            || (trimmed.starts_with('\'') && trimmed.ends_with('\'')))
    {
        let inner = &trimmed[1..trimmed.len() - 1];
        if trimmed.starts_with('"') {
            return inner
                .replace("\\n", "\n")
                .replace("\\\"", "\"")
                .replace("\\\\", "\\");
        }
        return inner.replace("''", "'");
    }
    trimmed.to_string()
}

fn parse_yaml_bool(raw: &str) -> Option<bool> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "true" | "yes" | "on" | "1" => Some(true),
        "false" | "no" | "off" | "0" => Some(false),
        _ => None,
    }
}

fn parse_front_matter(content: &str) -> Result<FrontMatter, String> {
    let normalized = content.strip_prefix('\u{feff}').unwrap_or(content);
    let lines: Vec<&str> = normalized.lines().collect();
    if lines.first().map(|l| l.trim()) != Some("---") {
        return Err("Missing YAML frontmatter opening '---'".to_string());
    }

    let Some(end_idx) = lines.iter().skip(1).position(|l| l.trim() == "---") else {
        return Err("Missing YAML frontmatter closing '---'".to_string());
    };
    let closing_line = end_idx + 1;
    let fm_lines = &lines[1..closing_line];
    let body = lines[closing_line + 1..].join("\n").trim().to_string();

    let mut fm = FrontMatter {
        scalars: HashMap::new(),
        lists: HashMap::new(),
        body,
    };

    let mut i = 0;
    while i < fm_lines.len() {
        let line = fm_lines[i];
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            i += 1;
            continue;
        }
        let Some((key_raw, val_raw)) = line.split_once(':') else {
            i += 1;
            continue;
        };
        let key = key_raw.trim().to_string();
        let val = val_raw.trim();

        if val == "|" || val == ">" || val == "|-" || val == ">-" {
            let folded = val.starts_with('>');
            let mut block_lines = Vec::new();
            i += 1;
            while i < fm_lines.len() {
                let next = fm_lines[i];
                if next.starts_with(' ') || next.starts_with('\t') || next.trim().is_empty() {
                    block_lines.push(next.trim());
                    i += 1;
                } else {
                    break;
                }
            }
            let joined = if folded {
                block_lines
                    .into_iter()
                    .filter(|s| !s.is_empty())
                    .collect::<Vec<_>>()
                    .join(" ")
            } else {
                block_lines.join("\n").trim().to_string()
            };
            fm.scalars.insert(key, joined);
            continue;
        }

        if val.starts_with('[') && val.ends_with(']') {
            let inner = &val[1..val.len() - 1];
            let items: Vec<String> = inner
                .split(',')
                .map(unquote_yaml_scalar)
                .filter(|s| !s.is_empty())
                .collect();
            fm.lists.insert(key, items);
            i += 1;
            continue;
        }

        if val.is_empty() {
            let mut items = Vec::new();
            let mut j = i + 1;
            while j < fm_lines.len() {
                let next = fm_lines[j];
                let next_trimmed = next.trim();
                if next_trimmed.is_empty() {
                    j += 1;
                    continue;
                }
                if let Some(rest) = next_trimmed.strip_prefix("- ") {
                    let item = unquote_yaml_scalar(rest);
                    if !item.is_empty() {
                        items.push(item);
                    }
                    j += 1;
                } else if next.starts_with(' ') || next.starts_with('\t') {
                    j += 1;
                } else {
                    break;
                }
            }
            if !items.is_empty() {
                fm.lists.insert(key, items);
                i = j;
                continue;
            }
            fm.scalars.insert(key, String::new());
            i += 1;
            continue;
        }

        fm.scalars.insert(key, unquote_yaml_scalar(val));
        i += 1;
    }

    Ok(fm)
}

fn yaml_quote(value: &str) -> String {
    let escaped = value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n");
    format!("\"{escaped}\"")
}

// ─── Skills DTOs & Implementation ────────────────────────────────────────────

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SkillLocation {
    User,
    Project,
}

impl SkillLocation {
    fn as_str(self) -> &'static str {
        match self {
            Self::User => "user",
            Self::Project => "project",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SkillImportOrigin {
    pub schema_version: u32,
    pub import_id: String,
    pub source_key: String,
    pub source_path: String,
    pub source_id: String,
    pub source_label: String,
    pub source_slot: String,
    pub fingerprint: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SkillInfo {
    pub key: String,
    pub name: String,
    pub description: String,
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entry_file: Option<String>,
    pub level: SkillLocation,
    pub source_slot: String,
    #[serde(default)]
    pub source_id: String,
    #[serde(default)]
    pub source_label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub installation_source: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub installation_id: Option<String>,
    // Only discovery supplies this direct child of a native root. Never derive
    // a deletion target from the canonicalized display path or from an RPC key.
    #[serde(skip)]
    managed_dir: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub import_origin: Option<SkillImportOrigin>,
    pub dir_name: String,
    #[serde(default)]
    pub is_builtin: bool,
    #[serde(default)]
    pub group_key: Option<String>,
    #[serde(default)]
    pub is_shadowed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shadowed_by_key: Option<String>,
    #[serde(default = "default_true")]
    pub allow_user_invocation: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub argument_hint: Option<String>,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ModeSkillStateReason {
    ProjectDefaultEnabled,
    DisabledByProjectOverride,
    CustomUserDefaultEnabled,
    BuiltinPolicyEnabled,
    BuiltinPolicyDisabled,
    EnabledByUserOverride,
    DisabledByUserOverride,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModeSkillInfo {
    #[serde(flatten)]
    pub skill: SkillInfo,
    pub default_enabled: bool,
    pub globally_enabled: bool,
    pub effective_enabled: bool,
    pub disabled_by_mode: bool,
    pub selected_for_runtime: bool,
    pub state_reason: ModeSkillStateReason,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct SkillScanDiagnostic {
    pub path: String,
    pub source_id: String,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unsupported_field: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub compatibility_notice: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SkillImportPreview {
    pub fingerprint: String,
    pub file_count: usize,
    pub name: String,
    pub description: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SkillValidationResult {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub import_preview: Option<SkillImportPreview>,
    pub valid: bool,
    pub name: Option<String>,
    pub description: Option<String>,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GlobalSkillSettingsResponse {
    pub globally_disabled_user_skill_keys: Vec<String>,
    pub globally_disabled_project_skill_keys: Vec<String>,
    pub direct_skill_management_version: u32,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ProjectSkillPolicyDoc {
    #[serde(default)]
    globally_disabled_skills: Vec<String>,
    #[serde(default)]
    mode_disabled_skills: HashMap<String, Vec<String>>,
}

struct SkillScanRoot {
    dir: PathBuf,
    level: SkillLocation,
    source_slot: &'static str,
    source_id: &'static str,
    source_label: &'static str,
    is_builtin: bool,
}

pub(crate) fn parse_skill_markdown(
    content: &str,
) -> Result<(String, String, bool, Option<String>), String> {
    let fm = parse_front_matter(content)?;
    let name = fm
        .scalars
        .get("name")
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "Missing required field 'name' in SKILL.md".to_string())?;
    let description = fm
        .scalars
        .get("description")
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "Missing required field 'description' in SKILL.md".to_string())?;
    let allow_user_invocation = fm
        .scalars
        .get("user-invocable")
        .or_else(|| fm.scalars.get("allow_user_invocation"))
        .or_else(|| fm.scalars.get("allowUserInvocation"))
        .and_then(|v| parse_yaml_bool(v))
        .unwrap_or(true);
    let argument_hint = fm
        .scalars
        .get("argument-hint")
        .or_else(|| fm.scalars.get("argumentHint"))
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    Ok((name, description, allow_user_invocation, argument_hint))
}

fn skill_scan_roots(store: &ExtensionsStore, workspace_root: Option<&Path>) -> Vec<SkillScanRoot> {
    let mut roots = Vec::new();
    if let Some(ws) = workspace_root {
        roots.push(SkillScanRoot {
            dir: ws.join(".flint").join("skills"),
            level: SkillLocation::Project,
            source_slot: "openbitfun",
            source_id: "openbitfun",
            source_label: "Flint",
            is_builtin: false,
        });
        roots.push(SkillScanRoot {
            dir: ws.join(".openbitfun").join("skills"),
            level: SkillLocation::Project,
            source_slot: "openbitfun",
            source_id: "openbitfun",
            source_label: "OpenBitFun",
            is_builtin: false,
        });
        roots.push(SkillScanRoot {
            dir: ws.join(".claude").join("skills"),
            level: SkillLocation::Project,
            source_slot: "claude",
            source_id: "claude-code",
            source_label: "Claude Code",
            is_builtin: false,
        });
        roots.push(SkillScanRoot {
            dir: ws.join(".codex").join("skills"),
            level: SkillLocation::Project,
            source_slot: "codex",
            source_id: "codex",
            source_label: "Codex",
            is_builtin: false,
        });
        roots.push(SkillScanRoot {
            dir: ws.join(".cursor").join("skills"),
            level: SkillLocation::Project,
            source_slot: "cursor",
            source_id: "cursor",
            source_label: "Cursor",
            is_builtin: false,
        });
        roots.push(SkillScanRoot {
            dir: ws.join(".opencode").join("skills"),
            level: SkillLocation::Project,
            source_slot: "opencode",
            source_id: "opencode",
            source_label: "OpenCode",
            is_builtin: false,
        });
        roots.push(SkillScanRoot {
            dir: ws.join(".agents").join("skills"),
            level: SkillLocation::Project,
            source_slot: "agents",
            source_id: "agent-skills",
            source_label: "Agent Skills",
            is_builtin: false,
        });
        roots.push(SkillScanRoot {
            dir: ws.join(".dsh").join("skills"),
            level: SkillLocation::Project,
            source_slot: "dsh",
            source_id: "deepseek-harness",
            source_label: "DeepSeek Harness",
            is_builtin: false,
        });
        roots.push(SkillScanRoot {
            dir: ws.join(".pi").join("skills"),
            level: SkillLocation::Project,
            source_slot: "pi",
            source_id: "pi",
            source_label: "PI",
            is_builtin: false,
        });
    }

    // Native user-installed skills take precedence over external discovery.
    roots.push(SkillScanRoot {
        dir: store.user_skills_dir(),
        level: SkillLocation::User,
        source_slot: "openbitfun",
        source_id: "openbitfun",
        source_label: "Flint",
        is_builtin: false,
    });

    if let Some(home) = store.user_home.as_ref() {
        roots.push(SkillScanRoot {
            dir: home.join(".claude").join("skills"),
            level: SkillLocation::User,
            source_slot: "home.claude",
            source_id: "claude-code",
            source_label: "Claude Code",
            is_builtin: false,
        });
        roots.push(SkillScanRoot {
            dir: home.join(".codex").join("skills"),
            level: SkillLocation::User,
            source_slot: "home.codex",
            source_id: "codex",
            source_label: "Codex",
            is_builtin: false,
        });
        roots.push(SkillScanRoot {
            dir: home.join(".cursor").join("skills"),
            level: SkillLocation::User,
            source_slot: "home.cursor",
            source_id: "cursor",
            source_label: "Cursor",
            is_builtin: false,
        });
        roots.push(SkillScanRoot {
            dir: home.join(".agents").join("skills"),
            level: SkillLocation::User,
            source_slot: "home.agents",
            source_id: "agent-skills",
            source_label: "Agent Skills",
            is_builtin: false,
        });
        roots.push(SkillScanRoot {
            dir: home.join(".dsh").join("skills"),
            level: SkillLocation::User,
            source_slot: "home.dsh",
            source_id: "deepseek-harness",
            source_label: "DeepSeek Harness",
            is_builtin: false,
        });
        roots.push(SkillScanRoot {
            dir: home.join(".pi").join("agent").join("skills"),
            level: SkillLocation::User,
            source_slot: "home.pi",
            source_id: "pi",
            source_label: "PI",
            is_builtin: false,
        });
    }

    // Bundled system skills under `<user_skills_dir>/.system`.
    roots.push(SkillScanRoot {
        dir: store.user_skills_dir().join(".system"),
        level: SkillLocation::User,
        source_slot: "openbitfun-system",
        source_id: "openbitfun",
        source_label: "Flint",
        is_builtin: true,
    });

    if let Some(home) = store.user_home.as_ref() {
        roots.push(SkillScanRoot {
            dir: home.join(".opencode").join("skills"),
            level: SkillLocation::User,
            source_slot: "home.opencode",
            source_id: "opencode",
            source_label: "OpenCode",
            is_builtin: false,
        });
    }

    roots
}

fn plain_skill_dir(path: &Path) -> bool {
    fs::symlink_metadata(path).is_ok_and(|meta| {
        #[cfg(windows)]
        {
            use std::os::windows::fs::MetadataExt;
            if meta.file_attributes() & 0x400 != 0 {
                return false; // Includes junctions and other reparse points.
            }
        }
        meta.is_dir() && !meta.file_type().is_symlink()
    })
}

fn safe_native_skill_dir(path: &Path) -> bool {
    path.is_absolute()
        && !path
            .components()
            .any(|c| c == std::path::Component::ParentDir)
        && path.ancestors().all(plain_skill_dir)
}

fn read_skill_import(dir: &Path) -> Option<SkillImportOrigin> {
    // A malformed or linked daemon record isn't a reason to fall back to a
    // second, possibly stale identity from an older desktop installation.
    for name in [".flint-import.json", ".openbitfun-import.json"] {
        let path = dir.join(name);
        match fs::symlink_metadata(&path) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(_) => return None,
            Ok(_) => {}
        }
        let raw = crate::skill_market_bridge::read_regular_text(&path, 16 * 1024).ok()?;
        let origin: SkillImportOrigin = serde_json::from_str(&raw).ok()?;
        return (origin.schema_version == 1
            && !origin.import_id.trim().is_empty()
            && !origin.source_key.trim().is_empty()
            && !origin.source_path.trim().is_empty()
            && !origin.source_id.trim().is_empty()
            && !origin.fingerprint.trim().is_empty())
        .then_some(origin);
    }
    None
}

#[derive(Debug, PartialEq, Eq)]
enum NativeSkillRecord {
    Install(Option<String>), // Local installs need not have a marketplace ID.
    Import(SkillImportOrigin),
}

fn native_skill_record(dir: &Path, level: SkillLocation) -> Option<NativeSkillRecord> {
    if let Some(receipt) = crate::skill_market_bridge::read_install_receipt(dir, level.as_str()) {
        return Some(NativeSkillRecord::Install(receipt.installation_id));
    }
    for name in [
        ".flint-skill-install.json",
        crate::skill_market_bridge::SKILLHUB_ORIGIN_FILE,
    ] {
        if !matches!(fs::symlink_metadata(dir.join(name)), Err(e) if e.kind() == std::io::ErrorKind::NotFound)
        {
            return None; // Don't downgrade an invalid install record to an import.
        }
    }
    read_skill_import(dir).map(NativeSkillRecord::Import)
}

fn scan_skills(
    store: &ExtensionsStore,
    workspace_root: Option<&Path>,
) -> (Vec<SkillInfo>, Vec<SkillScanDiagnostic>) {
    let roots = skill_scan_roots(store, workspace_root);
    let mut skills = Vec::new();
    let mut diagnostics = Vec::new();
    let mut seen_paths = HashSet::new();
    let mut seen_keys = HashSet::new();

    for root in roots {
        let native = !root.is_builtin && root.source_slot == "openbitfun";
        // Anchor at the selected workspace/data directory, not at a caller's
        // display path. System aliases above this boundary (e.g. macOS /var)
        // are fine; a linked base, .flint, skills, or skill itself is not.
        let scan_dir = if native || root.is_builtin {
            let base = match root.level {
                SkillLocation::User => store.base_dir(),
                SkillLocation::Project => workspace_root.expect("project root requires workspace"),
            };
            if !base.is_absolute()
                || base
                    .components()
                    .any(|c| c == std::path::Component::ParentDir)
                || !plain_skill_dir(base)
            {
                continue;
            }
            let (Ok(anchor), Ok(relative)) = (fs::canonicalize(base), root.dir.strip_prefix(base))
            else {
                continue;
            };
            let dir = anchor.join(relative);
            if !safe_native_skill_dir(&dir) {
                continue;
            }
            dir
        } else {
            root.dir.clone()
        };
        let Ok(entries) = fs::read_dir(scan_dir) else {
            continue;
        };
        let mut child_dirs: Vec<PathBuf> = entries
            .flatten()
            .map(|e| e.path())
            .filter(|p| p.is_dir())
            .collect();
        child_dirs.sort();

        for skill_dir in child_dirs {
            if (native || root.is_builtin) && !plain_skill_dir(&skill_dir) {
                continue;
            }
            let skill_md = skill_dir.join("SKILL.md");
            if !skill_md.is_file() {
                continue;
            }
            let canon = canonical_key(&skill_dir);
            if !seen_paths.insert(canon) {
                continue;
            }
            let Some(dir_name) = skill_dir
                .file_name()
                .and_then(|n| n.to_str())
                .filter(|s| !s.trim().is_empty())
            else {
                continue;
            };

            // Reserved native subdirectories (notably .system and stages)
            // are never individual, removable Skills.
            if native && dir_name.starts_with('.') {
                continue;
            }
            let level_prefix = root.level.as_str();
            let key = format!("{level_prefix}::{}::{dir_name}", root.source_slot);
            if !seen_keys.insert(key.clone()) {
                continue;
            }

            let content =
                match crate::skill_market_bridge::read_regular_text(&skill_md, 1024 * 1024) {
                    Ok(c) => c,
                    Err(err) => {
                        diagnostics.push(SkillScanDiagnostic {
                            path: display_path(&skill_md),
                            source_id: root.source_id.to_string(),
                            message: format!("Failed to read SKILL.md: {err}"),
                            unsupported_field: None,
                            compatibility_notice: false,
                        });
                        continue;
                    }
                };

            match parse_skill_markdown(&content) {
                Ok((name, description, allow_user_invocation, argument_hint)) => {
                    let record = native
                        .then(|| native_skill_record(&skill_dir, root.level))
                        .flatten();
                    let managed_dir = record.as_ref().map(|_| skill_dir.clone());
                    let (installation_id, import_origin) = match record {
                        Some(NativeSkillRecord::Install(id)) => (id, None),
                        Some(NativeSkillRecord::Import(origin)) => (None, Some(origin)),
                        None => (None, None),
                    };
                    let installation_source = installation_id.as_deref().and_then(|id| {
                        let source = crate::skill_market_bridge::legacy_installation_source(id)?;
                        // Old clients reconstruct skills.sh coordinates from source + name.
                        // A renamed manifest must not claim a different package.
                        (!id.starts_with("skills-sh:")
                            || id.rsplit_once('@').is_some_and(|(_, slug)| slug == name))
                        .then_some(source)
                    });
                    skills.push(SkillInfo {
                        key,
                        name,
                        description,
                        path: display_path(&skill_dir),
                        entry_file: Some("SKILL.md".to_string()),
                        level: root.level,
                        source_slot: root.source_slot.to_string(),
                        source_id: root.source_id.to_string(),
                        source_label: root.source_label.to_string(),
                        installation_source,
                        installation_id,
                        managed_dir,
                        import_origin,
                        dir_name: dir_name.to_string(),
                        is_builtin: root.is_builtin,
                        group_key: None,
                        is_shadowed: false,
                        shadowed_by_key: None,
                        allow_user_invocation,
                        argument_hint,
                    });
                }
                Err(message) => {
                    diagnostics.push(SkillScanDiagnostic {
                        path: display_path(&skill_md),
                        source_id: root.source_id.to_string(),
                        message,
                        unsupported_field: None,
                        compatibility_notice: false,
                    });
                }
            }
        }
    }

    // Mark shadowed skills when duplicate names appear across scopes/slots.
    let mut winners: HashMap<String, String> = HashMap::new();
    for skill in &mut skills {
        let lower = skill.name.to_ascii_lowercase();
        if let Some(winner_key) = winners.get(&lower) {
            skill.is_shadowed = true;
            skill.shadowed_by_key = Some(winner_key.clone());
        } else {
            winners.insert(lower, skill.key.clone());
        }
    }

    (skills, diagnostics)
}

fn project_skill_policy_path(workspace_root: &Path) -> PathBuf {
    workspace_root.join(".flint").join("skill_policies.json")
}

fn load_project_skill_policy(workspace_root: &Path) -> ProjectSkillPolicyDoc {
    let path = project_skill_policy_path(workspace_root);
    fs::read_to_string(&path)
        .ok()
        .and_then(|raw| serde_json::from_str::<ProjectSkillPolicyDoc>(&raw).ok())
        .unwrap_or_default()
}

fn save_project_skill_policy(
    workspace_root: &Path,
    doc: &ProjectSkillPolicyDoc,
) -> Result<(), String> {
    let path = project_skill_policy_path(workspace_root);
    let value = serde_json::to_value(doc)
        .map_err(|e| format!("Failed to serialize project skill policies: {e}"))?;
    atomic_write_json(&path, &value)
}

async fn load_globally_disabled_user_skills(config: &ConfigStore) -> Vec<String> {
    config
        .get_path(Some("skills.globally_disabled_user"))
        .await
        .ok()
        .and_then(|v| serde_json::from_value::<Vec<String>>(v).ok())
        .unwrap_or_default()
}

async fn save_globally_disabled_user_skills(
    config: &ConfigStore,
    keys: Vec<String>,
    events: &DaemonEventBus,
) -> Result<(), String> {
    let val = serde_json::to_value(normalize_unique_list(keys))
        .map_err(|e| format!("Failed to serialize disabled skills: {e}"))?;
    config
        .set_path("skills.globally_disabled_user", val, events)
        .await
}

fn normalize_unique_list(items: Vec<String>) -> Vec<String> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for item in items {
        let trimmed = item.trim();
        if trimmed.is_empty() {
            continue;
        }
        let owned = trimmed.to_string();
        if seen.insert(owned.clone()) {
            out.push(owned);
        }
    }
    out
}

async fn load_mode_user_skill_overrides(
    config: &ConfigStore,
    mode_id: &str,
) -> (HashSet<String>, HashSet<String>) {
    let disabled_path = format!("ai.agent_profiles.{mode_id}.disabled_user_skills");
    let enabled_path = format!("ai.agent_profiles.{mode_id}.enabled_user_skills");
    let disabled = config
        .get_path(Some(&disabled_path))
        .await
        .ok()
        .and_then(|v| serde_json::from_value::<Vec<String>>(v).ok())
        .unwrap_or_default()
        .into_iter()
        .collect();
    let enabled = config
        .get_path(Some(&enabled_path))
        .await
        .ok()
        .and_then(|v| serde_json::from_value::<Vec<String>>(v).ok())
        .unwrap_or_default()
        .into_iter()
        .collect();
    (disabled, enabled)
}

async fn build_mode_skills(
    store: &ExtensionsStore,
    mode_id: &str,
    skills: &[SkillInfo],
    workspace_root: Option<&Path>,
) -> Vec<ModeSkillInfo> {
    let global_disabled_user: HashSet<String> =
        load_globally_disabled_user_skills(&store.config_store)
            .await
            .into_iter()
            .collect();
    let project_policy = workspace_root
        .map(load_project_skill_policy)
        .unwrap_or_default();
    let global_disabled_project: HashSet<String> = project_policy
        .globally_disabled_skills
        .into_iter()
        .collect();
    let mode_disabled_project: HashSet<String> = project_policy
        .mode_disabled_skills
        .get(mode_id)
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .collect();
    let (mode_disabled_user, mode_enabled_user) =
        load_mode_user_skill_overrides(&store.config_store, mode_id).await;

    let mut out = Vec::with_capacity(skills.len());
    let mut selected_names = HashSet::new();

    for skill in skills {
        let default_enabled = true;
        let globally_enabled = match skill.level {
            SkillLocation::User => !global_disabled_user.contains(&skill.key),
            SkillLocation::Project => !global_disabled_project.contains(&skill.key),
        };
        let (effective_enabled, state_reason) = match skill.level {
            SkillLocation::Project => {
                if !globally_enabled || mode_disabled_project.contains(&skill.key) {
                    (false, ModeSkillStateReason::DisabledByProjectOverride)
                } else {
                    (true, ModeSkillStateReason::ProjectDefaultEnabled)
                }
            }
            SkillLocation::User => {
                if !globally_enabled || mode_disabled_user.contains(&skill.key) {
                    (false, ModeSkillStateReason::DisabledByUserOverride)
                } else if mode_enabled_user.contains(&skill.key) {
                    (true, ModeSkillStateReason::EnabledByUserOverride)
                } else {
                    (true, ModeSkillStateReason::CustomUserDefaultEnabled)
                }
            }
        };

        let selected_for_runtime =
            effective_enabled && selected_names.insert(skill.name.to_ascii_lowercase());

        out.push(ModeSkillInfo {
            skill: skill.clone(),
            default_enabled,
            globally_enabled,
            effective_enabled,
            disabled_by_mode: !effective_enabled,
            selected_for_runtime,
            state_reason,
        });
    }

    out
}

fn validate_skill_directory(path: &str) -> SkillValidationResult {
    let skill_path = Path::new(path);
    if !skill_path.exists() {
        return SkillValidationResult {
            import_preview: None,
            valid: false,
            name: None,
            description: None,
            error: Some("Path does not exist".to_string()),
        };
    }
    if !skill_path.is_dir() {
        return SkillValidationResult {
            import_preview: None,
            valid: false,
            name: None,
            description: None,
            error: Some("Path is not a directory".to_string()),
        };
    }
    let skill_md = skill_path.join("SKILL.md");
    if !skill_md.is_file() {
        return SkillValidationResult {
            import_preview: None,
            valid: false,
            name: None,
            description: None,
            error: Some("Directory is missing SKILL.md file".to_string()),
        };
    }
    let content = match fs::read_to_string(&skill_md) {
        Ok(c) => c,
        Err(e) => {
            return SkillValidationResult {
                import_preview: None,
                valid: false,
                name: None,
                description: None,
                error: Some(format!("Failed to read SKILL.md: {e}")),
            };
        }
    };
    match parse_skill_markdown(&content) {
        Ok((name, description, _, _)) => SkillValidationResult {
            import_preview: None,
            valid: true,
            name: Some(name),
            description: Some(description),
            error: None,
        },
        Err(error) => SkillValidationResult {
            import_preview: None,
            valid: false,
            name: None,
            description: None,
            error: Some(error),
        },
    }
}

const STALE_SKILL_IMPORT: &str =
    "skill_import_stale: External Skill source changed; refresh before importing";

fn stage_added_skill(
    base: &Path,
    level: SkillLocation,
    dir_name: &str,
    source: &Path,
    reviewed: Option<SkillInfo>,
    expected: Option<&str>,
) -> Result<(String, PathBuf), String> {
    if !base.is_absolute()
        || base
            .components()
            .any(|c| c == std::path::Component::ParentDir)
    {
        return Err("Invalid Skill installation base".into());
    }
    if level == SkillLocation::User {
        fs::create_dir_all(base).map_err(|e| e.to_string())?;
    }
    if !plain_skill_dir(base) {
        return Err("Unsafe Skill installation base".into());
    }
    let mut root = fs::canonicalize(base).map_err(|e| e.to_string())?;
    let parts: &[&str] = match level {
        SkillLocation::Project => &[".flint", "skills"],
        SkillLocation::User => &["skills"],
    };
    for part in parts {
        root.push(part);
        if root.starts_with(source) {
            return Err("Skill source overlaps installation directory".into());
        }
        match fs::create_dir(&root) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists && plain_skill_dir(&root) => {}
            Err(e) => {
                return Err(format!(
                    "Cannot create Skill directory {}: {e}",
                    root.display()
                ))
            }
        }
    }
    let _guard = crate::skill_market_bridge::lock_skill_target(&root, level.as_str(), dir_name)?;
    let target = root.join(dir_name);
    if target.try_exists().map_err(|e| e.to_string())? {
        return Err(format!(
            "Skill '{dir_name}' already exists in {} level directory",
            level.as_str()
        ));
    }
    let stage = root.join(format!(".flint-add-{}", Uuid::new_v4()));
    #[cfg_attr(not(unix), allow(unused_mut))]
    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
    builder
        .create(&stage)
        .map_err(|e| format!("Cannot reserve Skill stage: {e}"))?;
    let result = (|| {
        crate::skill_market_bridge::copy_skill_tree(source, &stage)?;
        let manifest =
            crate::skill_market_bridge::read_regular_text(&stage.join("SKILL.md"), 1024 * 1024)?;
        let (name, _, _, _) = parse_skill_markdown(&manifest)?;
        if let Some(info) = reviewed {
            let (_, fingerprint) = count_and_hash_dir(&stage)?;
            if expected.is_some_and(|fp| fp != fingerprint) {
                return Err(STALE_SKILL_IMPORT.into());
            }
            let origin = SkillImportOrigin {
                schema_version: 1,
                import_id: Uuid::new_v4().to_string(),
                source_key: info.key,
                source_path: info.path,
                source_id: info.source_id,
                source_label: info.source_label,
                source_slot: info.source_slot,
                fingerprint,
            };
            let marker = serde_json::to_value(origin).map_err(|e| e.to_string())?;
            atomic_write_json(&stage.join(".flint-import.json"), &marker)?;
        } else {
            crate::skill_market_bridge::write_install_receipt(
                &stage,
                dir_name,
                level.as_str(),
                None,
            )?;
        }
        crate::skill_market_bridge::publish_new_skill(&stage, &target)
            .map_err(|e| format!("Cannot publish Skill '{dir_name}': {e}"))?;
        Ok((name, target))
    })();
    if result.is_err() {
        if let Err(e) = fs::remove_dir_all(&stage) {
            log::warn!("Cannot remove Skill stage {}: {e}", stage.display());
        }
    }
    result
}

fn remove_recorded_skill(
    skill: &SkillInfo,
    expected_import_id: Option<&str>,
) -> Result<(), String> {
    let dir = skill.managed_dir.as_deref().ok_or(
        "Only Skills with a Flint install or import record in a native skills directory can be removed",
    )?;
    if !safe_native_skill_dir(dir) {
        return Err("Skill directory changed; refresh before removing".into());
    }
    let root = dir.parent().ok_or("Invalid Skill root")?;
    let _guard =
        crate::skill_market_bridge::lock_skill_target(root, skill.level.as_str(), &skill.dir_name)?;
    let changed = "Skill ownership changed; refresh before removing";
    let record = native_skill_record(dir, skill.level).ok_or(changed)?;
    match &record {
        NativeSkillRecord::Import(origin) if Some(origin) == skill.import_origin.as_ref() => {
            if expected_import_id.is_some_and(|expected| expected != origin.import_id) {
                return Err("Skill import identity does not match expectedImportId".into());
            }
        }
        NativeSkillRecord::Install(id)
            if id == &skill.installation_id
                && skill.import_origin.is_none()
                && expected_import_id.is_none() => {}
        _ => return Err(changed.into()),
    }

    // Take the checked entry out of the public install slot before recursively
    // removing anything. An update/reinstall into that slot must survive, and
    // a manual copy swapped in since the check must never be recursively deleted.
    let stage = root.join(format!(".flint-remove-{}", Uuid::new_v4()));
    fs::create_dir(&stage).map_err(|e| format!("Cannot reserve Skill removal directory: {e}"))?;
    let claimed = stage.join(dir.file_name().ok_or("Invalid Skill directory")?);
    let result = (|| {
        fs::rename(dir, &claimed).map_err(|e| format!("Cannot move Skill for removal: {e}"))?;
        let removal = if safe_native_skill_dir(&claimed)
            && native_skill_record(&claimed, skill.level).as_ref() == Some(&record)
        {
            fs::remove_dir_all(&claimed).map_err(|e| format!("Failed to delete skill folder: {e}"))
        } else {
            Err(changed.to_string())
        };
        if let Err(error) = removal {
            if !safe_native_skill_dir(&stage)
                || !matches!(fs::symlink_metadata(dir), Err(e) if e.kind() == std::io::ErrorKind::NotFound)
                || fs::rename(&claimed, dir).is_err()
            {
                return Err(format!(
                    "{error}; inspect {} before retrying",
                    claimed.display()
                ));
            }
            return Err(error);
        }
        Ok(())
    })();
    // Never recursively clean this wrapper: it may hold a preserved copy.
    let _ = fs::remove_dir(&stage);
    result
}

// ─── MCP DTOs & Implementation ───────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct McpServerInfo {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub import_origin: Option<Value>,
    pub id: String,
    pub name: String,
    pub status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status_message: Option<String>,
    pub server_type: String,
    pub transport: String,
    pub enabled: bool,
    pub auto_start: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth_configured: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth_source: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub oauth_enabled: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub xaa_enabled: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub command: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub command_available: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub command_source: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub command_resolved_path: Option<String>,
    pub start_supported: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_disabled_reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct McpToolInfo {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default)]
    pub input_schema: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub server_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ui_resource_uri: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct McpResourceInfo {
    pub uri: String,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mime_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blob: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct McpPromptInfo {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub arguments: Option<Vec<Value>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub template: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct McpRemoteOAuthSessionSnapshot {
    pub server_id: String,
    pub status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub authorization_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub redirect_uri: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct McpToolInfoSnapshot {
    pub qualified_name: String,
    pub server_id: String,
    pub server_name: String,
    pub tool_name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default)]
    pub input_schema: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ui_resource_uri: Option<String>,
}

const MCP_PROTOCOL_VERSION: &str = "2024-11-05";
const MCP_DEFAULT_STARTUP_TIMEOUT_MS: u64 = 15_000;
const MCP_DEFAULT_CATALOG_TIMEOUT_MS: u64 = 15_000;
const MCP_DEFAULT_EXECUTION_TIMEOUT_MS: u64 = 30_000;
const MCP_DEFAULT_INTERACTION_TIMEOUT_MS: u64 = 300_000;
const MCP_MAX_CATALOG_PAGES: usize = 10;
const MCP_INIT_CONCURRENCY: usize = 4;
const MCP_STDERR_MAX_LINES: usize = 40;
const MCP_STDERR_MAX_LINE_CHARS: usize = 512;

fn sanitize_mcp_identifier(raw: &str) -> String {
    raw.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' || c == '-' {
                c
            } else {
                '_'
            }
        })
        .collect()
}

fn qualify_mcp_tool_name(server_id: &str, tool_name: &str) -> String {
    format!(
        "mcp__{}__{}",
        sanitize_mcp_identifier(server_id),
        sanitize_mcp_identifier(tool_name)
    )
}

#[derive(Debug, Clone)]
struct JsonRpcWireError {
    code: i64,
    message: String,
    data: Option<Value>,
}

impl JsonRpcWireError {
    fn transport(message: impl Into<String>) -> Self {
        Self {
            code: -32000,
            message: message.into(),
            data: None,
        }
    }

    fn is_method_not_found(&self) -> bool {
        self.code == -32601
    }
}

impl std::fmt::Display for JsonRpcWireError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if let Some(data) = &self.data {
            write!(
                f,
                "JSON-RPC error {}: {} ({})",
                self.code, self.message, data
            )
        } else {
            write!(f, "JSON-RPC error {}: {}", self.code, self.message)
        }
    }
}

fn extract_jsonrpc_id(val: &Value) -> Option<u64> {
    val.get("id").and_then(|id| {
        id.as_u64()
            .or_else(|| id.as_str().and_then(|s| s.parse::<u64>().ok()))
    })
}

fn parse_jsonrpc_response_payload(val: &Value) -> Option<(u64, Result<Value, JsonRpcWireError>)> {
    let id = extract_jsonrpc_id(val)?;
    if let Some(err_obj) = val.get("error").filter(|v| !v.is_null()) {
        let code = err_obj
            .get("code")
            .and_then(Value::as_i64)
            .unwrap_or(-32000);
        let message = err_obj
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("Unknown JSON-RPC error")
            .to_string();
        let data = err_obj.get("data").cloned();
        return Some((
            id,
            Err(JsonRpcWireError {
                code,
                message,
                data,
            }),
        ));
    }
    if val.get("result").is_some() {
        let result = val.get("result").cloned().unwrap_or(Value::Null);
        return Some((id, Ok(result)));
    }
    None
}

fn push_bounded_stderr_line(buf: &std::sync::Mutex<VecDeque<String>>, line: &str) {
    let truncated: String = line.chars().take(MCP_STDERR_MAX_LINE_CHARS).collect();
    if let Ok(mut q) = buf.lock() {
        if q.len() >= MCP_STDERR_MAX_LINES {
            q.pop_front();
        }
        q.push_back(truncated);
    }
}

fn format_stderr_tail(buf: &std::sync::Mutex<VecDeque<String>>) -> String {
    let Ok(q) = buf.lock() else {
        return String::new();
    };
    let joined = q.iter().cloned().collect::<Vec<_>>().join("\n");
    let trimmed = joined.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    let tail: String = trimmed
        .chars()
        .rev()
        .take(1500)
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect();
    format!("; stderr:\n{tail}")
}

type PendingWaiterMap =
    std::sync::Mutex<HashMap<u64, oneshot::Sender<Result<Value, JsonRpcWireError>>>>;

/// Snapshot of a pending server-initiated MCP interaction request awaiting user decision.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingMcpInteractionSnapshot {
    pub interaction_id: String,
    pub server_id: String,
    pub server_name: String,
    pub method: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub params: Option<Value>,
    pub created_at_ms: u64,
}

struct PendingMcpInteractionWaiter {
    metadata: PendingMcpInteractionSnapshot,
    sender: oneshot::Sender<Value>,
}

struct PendingInteractionCleanupGuard {
    pending: Arc<std::sync::Mutex<HashMap<String, PendingMcpInteractionWaiter>>>,
    interaction_id: String,
}

impl Drop for PendingInteractionCleanupGuard {
    fn drop(&mut self) {
        if let Ok(mut map) = self.pending.lock() {
            map.remove(&self.interaction_id);
        }
    }
}

/// Live oneshot broker for server-initiated MCP interaction requests
/// (`elicitation/create`, `sampling/createMessage`, etc.).
#[derive(Clone)]
pub struct McpInteractionBroker {
    pending: Arc<std::sync::Mutex<HashMap<String, PendingMcpInteractionWaiter>>>,
    default_timeout: Duration,
}

impl Default for McpInteractionBroker {
    fn default() -> Self {
        Self::new()
    }
}

impl McpInteractionBroker {
    pub fn new() -> Self {
        Self::with_timeout(Duration::from_millis(MCP_DEFAULT_INTERACTION_TIMEOUT_MS))
    }

    pub fn with_timeout(default_timeout: Duration) -> Self {
        Self {
            pending: Arc::new(std::sync::Mutex::new(HashMap::new())),
            default_timeout,
        }
    }

    pub fn pending_count(&self) -> usize {
        self.pending.lock().map(|m| m.len()).unwrap_or(0)
    }

    pub fn list_pending(&self, server_id: Option<&str>) -> Vec<PendingMcpInteractionSnapshot> {
        let filter = server_id.map(str::trim).filter(|s| !s.is_empty());
        let mut items: Vec<PendingMcpInteractionSnapshot> = self
            .pending
            .lock()
            .map(|map| {
                map.values()
                    .filter(|w| filter.is_none_or(|sid| w.metadata.server_id == sid))
                    .map(|w| w.metadata.clone())
                    .collect()
            })
            .unwrap_or_default();
        items.sort_by_key(|m| m.created_at_ms);
        items
    }

    /// Registers a pending interaction waiter and returns its metadata snapshot + oneshot receiver.
    pub fn register(
        &self,
        server_id: &str,
        server_name: &str,
        method: &str,
        params: Option<Value>,
    ) -> (PendingMcpInteractionSnapshot, oneshot::Receiver<Value>) {
        let interaction_id = format!("mcp_interaction_{}", Uuid::new_v4());
        let created_at_ms = Utc::now().timestamp_millis().max(0) as u64;
        let metadata = PendingMcpInteractionSnapshot {
            interaction_id: interaction_id.clone(),
            server_id: server_id.to_string(),
            server_name: server_name.to_string(),
            method: method.to_string(),
            params,
            created_at_ms,
        };
        let (tx, rx) = oneshot::channel();
        if let Ok(mut map) = self.pending.lock() {
            map.insert(
                interaction_id,
                PendingMcpInteractionWaiter {
                    metadata: metadata.clone(),
                    sender: tx,
                },
            );
        }
        (metadata, rx)
    }

    /// Emits `backend-event-mcpinteractionrequest`, awaits user resolution (or timeout /
    /// disconnect / shutdown cancellation), and translates the decision into a JSON-RPC outcome.
    async fn request(
        &self,
        server_id: &str,
        server_name: &str,
        method: &str,
        params: Option<Value>,
        events: &DaemonEventBus,
        timeout_override: Option<Duration>,
    ) -> Result<Value, JsonRpcWireError> {
        let (snapshot, rx) = self.register(server_id, server_name, method, params.clone());
        let _cleanup = PendingInteractionCleanupGuard {
            pending: Arc::clone(&self.pending),
            interaction_id: snapshot.interaction_id.clone(),
        };

        let event_payload = serde_json::json!({
            "interactionId": snapshot.interaction_id,
            "serverId": snapshot.server_id,
            "serverName": snapshot.server_name,
            "method": snapshot.method,
            "params": params,
        });
        events.emit(EVENT_MCP_INTERACTION_REQUEST, event_payload);

        let timeout = timeout_override.unwrap_or(self.default_timeout);
        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(decision)) => Self::decode_decision(decision, method),
            Ok(Err(_)) => Err(JsonRpcWireError {
                code: -32603,
                message: format!("MCP interaction channel closed before response: {method}"),
                data: None,
            }),
            Err(_) => Err(JsonRpcWireError {
                code: -32000,
                message: format!(
                    "MCP interaction '{method}' timed out after {}ms",
                    timeout.as_millis()
                ),
                data: None,
            }),
        }
    }

    fn decode_decision(decision: Value, method: &str) -> Result<Value, JsonRpcWireError> {
        let approve = decision
            .get("approve")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        if approve {
            let result = decision
                .get("result")
                .filter(|v| !v.is_null())
                .cloned()
                .unwrap_or_else(|| serde_json::json!({}));
            return Ok(result);
        }
        let err_obj = decision.get("error");
        let code = err_obj
            .and_then(|e| e.get("code"))
            .and_then(Value::as_i64)
            .unwrap_or(-32600);
        let message = err_obj
            .and_then(|e| e.get("message"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned)
            .unwrap_or_else(|| format!("User rejected MCP interaction request: {method}"));
        let data = err_obj.and_then(|e| e.get("data")).cloned();
        Err(JsonRpcWireError {
            code,
            message,
            data,
        })
    }

    /// Resolves a pending interaction waiter immediately with the user's approval or rejection.
    pub fn submit_response(
        &self,
        interaction_id: &str,
        approve: bool,
        result: Option<Value>,
        error: Option<Value>,
    ) -> Result<(), String> {
        let waiter = self
            .pending
            .lock()
            .map_err(|_| "MCP interaction broker lock poisoned".to_string())?
            .remove(interaction_id);
        let Some(waiter) = waiter else {
            return Err(format!("MCP interaction not found: {interaction_id}"));
        };

        let decision = if approve {
            serde_json::json!({
                "approve": true,
                "result": result.filter(|v| !v.is_null()).unwrap_or_else(|| serde_json::json!({})),
            })
        } else {
            let err_obj = error.as_ref().and_then(Value::as_object);
            let code = err_obj
                .and_then(|o| o.get("code"))
                .and_then(Value::as_i64)
                .unwrap_or(-32600);
            let message = err_obj
                .and_then(|o| o.get("message"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("User rejected MCP interaction request")
                .to_string();
            let mut err_map = Map::new();
            err_map.insert("code".to_string(), Value::from(code));
            err_map.insert("message".to_string(), Value::String(message));
            if let Some(data) = err_obj.and_then(|o| o.get("data")).cloned() {
                if !data.is_null() {
                    err_map.insert("data".to_string(), data);
                }
            }
            serde_json::json!({
                "approve": false,
                "error": Value::Object(err_map),
            })
        };

        waiter
            .sender
            .send(decision)
            .map_err(|_| format!("MCP interaction already expired or closed: {interaction_id}"))
    }

    pub fn cancel_interaction(&self, interaction_id: &str, reason: Option<&str>) -> bool {
        let waiter = self
            .pending
            .lock()
            .ok()
            .and_then(|mut map| map.remove(interaction_id));
        let Some(waiter) = waiter else {
            return false;
        };
        let msg = reason
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("MCP interaction cancelled");
        let _ = waiter.sender.send(serde_json::json!({
            "approve": false,
            "error": {
                "code": -32603,
                "message": msg,
            }
        }));
        true
    }

    pub fn cancel_for_server(&self, server_id: &str, reason: &str) -> usize {
        let drained: Vec<PendingMcpInteractionWaiter> = {
            let Ok(mut map) = self.pending.lock() else {
                return 0;
            };
            let keys: Vec<String> = map
                .iter()
                .filter(|(_, w)| w.metadata.server_id == server_id)
                .map(|(k, _)| k.clone())
                .collect();
            keys.into_iter().filter_map(|k| map.remove(&k)).collect()
        };
        let count = drained.len();
        for waiter in drained {
            let _ = waiter.sender.send(serde_json::json!({
                "approve": false,
                "error": {
                    "code": -32603,
                    "message": reason,
                }
            }));
        }
        count
    }

    pub fn cancel_all(&self, reason: &str) -> usize {
        let drained: Vec<PendingMcpInteractionWaiter> = {
            let Ok(mut map) = self.pending.lock() else {
                return 0;
            };
            map.drain().map(|(_, w)| w).collect()
        };
        let count = drained.len();
        for waiter in drained {
            let _ = waiter.sender.send(serde_json::json!({
                "approve": false,
                "error": {
                    "code": -32603,
                    "message": reason,
                }
            }));
        }
        count
    }
}

#[derive(Clone)]
struct McpServerRequestContext {
    server_id: String,
    server_name: String,
    broker: McpInteractionBroker,
    events: DaemonEventBus,
    base_dir: PathBuf,
}

fn build_mcp_roots_list_result(base_dir: &Path) -> Value {
    let mut candidate_roots: Vec<PathBuf> = Vec::new();
    for catalog_path in [
        base_dir.join("data").join("workspace_data.json"),
        base_dir.join("workspaces.json"),
    ] {
        let Ok(raw) = fs::read_to_string(&catalog_path) else {
            continue;
        };
        let Ok(catalog) = serde_json::from_str::<Value>(&raw) else {
            continue;
        };
        if let Some(workspaces) = catalog.get("workspaces").and_then(Value::as_object) {
            for entry in workspaces.values() {
                if let Some(root_str) = entry
                    .get("rootPath")
                    .or_else(|| entry.get("root_path"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    let path = PathBuf::from(root_str);
                    if path.is_dir() {
                        candidate_roots.push(path);
                    }
                }
            }
        }
        if !candidate_roots.is_empty() {
            break;
        }
    }

    let mut seen_uris = HashSet::new();
    let mut roots = Vec::new();
    for root in candidate_roots {
        let Ok(uri) = url::Url::from_directory_path(&root) else {
            continue;
        };
        let uri_str = uri.to_string();
        if !seen_uris.insert(uri_str.clone()) {
            continue;
        }
        let name = root
            .file_name()
            .and_then(|v| v.to_str())
            .filter(|v| !v.is_empty())
            .unwrap_or("Flint Workspace")
            .to_string();
        roots.push(serde_json::json!({
            "uri": uri_str,
            "name": name,
        }));
    }
    serde_json::json!({ "roots": roots })
}

fn format_jsonrpc_wire_reply(req_id: Value, outcome: Result<Value, JsonRpcWireError>) -> Value {
    match outcome {
        Ok(result) => serde_json::json!({
            "jsonrpc": "2.0",
            "id": req_id,
            "result": result,
        }),
        Err(err) => {
            let mut err_obj = Map::new();
            err_obj.insert("code".to_string(), Value::from(err.code));
            err_obj.insert("message".to_string(), Value::String(err.message));
            if let Some(data) = err.data {
                if !data.is_null() {
                    err_obj.insert("data".to_string(), data);
                }
            }
            serde_json::json!({
                "jsonrpc": "2.0",
                "id": req_id,
                "error": Value::Object(err_obj),
            })
        }
    }
}

async fn handle_mcp_server_request(
    ctx: Option<&McpServerRequestContext>,
    req_id: Value,
    method: String,
    params: Option<Value>,
) -> Value {
    match method.as_str() {
        "ping" => serde_json::json!({
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {},
        }),
        "roots/list" => {
            let result = match ctx {
                Some(ctx) => build_mcp_roots_list_result(&ctx.base_dir),
                None => serde_json::json!({ "roots": [] }),
            };
            serde_json::json!({
                "jsonrpc": "2.0",
                "id": req_id,
                "result": result,
            })
        }
        "elicitation/create" | "sampling/createMessage" => {
            if let Some(ctx) = ctx {
                let outcome = ctx
                    .broker
                    .request(
                        &ctx.server_id,
                        &ctx.server_name,
                        &method,
                        params,
                        &ctx.events,
                        None,
                    )
                    .await;
                format_jsonrpc_wire_reply(req_id, outcome)
            } else {
                serde_json::json!({
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "error": {
                        "code": -32601,
                        "message": format!("Method not found: {method}"),
                    }
                })
            }
        }
        _ => serde_json::json!({
            "jsonrpc": "2.0",
            "id": req_id,
            "error": {
                "code": -32601,
                "message": format!("Method not found: {method}"),
            }
        }),
    }
}

type McpStdioWriter = Mutex<Box<dyn AsyncWrite + Unpin + Send>>;

struct McpStdioProcess {
    // On cancellation or client Drop, terminate the tree before releasing the leader.
    tree: owned_process::TreeGuard,
    child: tokio::process::Child,
}

impl McpStdioProcess {
    async fn terminate(mut self) {
        if let Err(error) = self.tree.terminate() {
            log::warn!("Failed to terminate MCP stdio process tree: {error}");
            let _ = self.child.start_kill();
        }
        let _ = tokio::time::timeout(Duration::from_millis(500), self.child.wait()).await;
    }
}

struct McpStdioHandles {
    writer: Arc<McpStdioWriter>,
    process: Option<McpStdioProcess>,
}

// Take the connection's handles once, independently of any blocked stdin write.
struct McpStdioIo(std::sync::Mutex<Option<McpStdioHandles>>);

impl McpStdioIo {
    fn writer(&self) -> Option<Arc<McpStdioWriter>> {
        self.0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .map(|io| Arc::clone(&io.writer))
    }

    fn take(&self) -> Option<McpStdioHandles> {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).take()
    }
}

struct StdioJsonRpcClient {
    next_id: AtomicU64,
    pending: Arc<PendingWaiterMap>,
    io: Arc<McpStdioIo>,
    alive: Arc<AtomicBool>,
    stderr_tail: Arc<std::sync::Mutex<VecDeque<String>>>,
    request_ctx: Option<McpServerRequestContext>,
    reader_task: Mutex<Option<JoinHandle<()>>>,
    stderr_task: Mutex<Option<JoinHandle<()>>>,
}

impl StdioJsonRpcClient {
    #[cfg(test)]
    fn from_io<R, W>(
        reader: R,
        writer: W,
        process: Option<McpStdioProcess>,
        stderr_task: Option<JoinHandle<()>>,
        stderr_tail: Arc<std::sync::Mutex<VecDeque<String>>>,
    ) -> Self
    where
        R: tokio::io::AsyncRead + Unpin + Send + 'static,
        W: AsyncWrite + Unpin + Send + 'static,
    {
        Self::from_io_with_context(reader, writer, process, stderr_task, stderr_tail, None)
    }

    fn from_io_with_context<R, W>(
        reader: R,
        writer: W,
        process: Option<McpStdioProcess>,
        stderr_task: Option<JoinHandle<()>>,
        stderr_tail: Arc<std::sync::Mutex<VecDeque<String>>>,
        request_ctx: Option<McpServerRequestContext>,
    ) -> Self
    where
        R: tokio::io::AsyncRead + Unpin + Send + 'static,
        W: AsyncWrite + Unpin + Send + 'static,
    {
        let pending: Arc<PendingWaiterMap> = Arc::new(std::sync::Mutex::new(HashMap::new()));
        let handles = McpStdioHandles {
            writer: Arc::new(Mutex::new(Box::new(writer))),
            process,
        };
        let io = Arc::new(McpStdioIo(std::sync::Mutex::new(Some(handles))));
        let alive = Arc::new(AtomicBool::new(true));

        let reader_pending = Arc::clone(&pending);
        let reader_io = Arc::clone(&io);
        let reader_alive = Arc::clone(&alive);
        let reader_stderr = Arc::clone(&stderr_tail);
        let reader_ctx = request_ctx.clone();

        let reader_task = tokio::spawn(async move {
            let mut lines = BufReader::new(reader).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                let trimmed = line.trim();
                if trimmed.is_empty() {
                    continue;
                }
                let Ok(val) = serde_json::from_str::<Value>(trimmed) else {
                    push_bounded_stderr_line(&reader_stderr, trimmed);
                    continue;
                };
                let items = match val {
                    Value::Array(arr) => arr,
                    other => vec![other],
                };
                for item in items {
                    if let Some((id, outcome)) = parse_jsonrpc_response_payload(&item) {
                        let tx = reader_pending
                            .lock()
                            .ok()
                            .and_then(|mut map| map.remove(&id));
                        if let Some(tx) = tx {
                            let _ = tx.send(outcome);
                        }
                    } else if let (Some(req_id), Some(method)) = (
                        item.get("id").cloned(),
                        item.get("method").and_then(Value::as_str),
                    ) {
                        if !req_id.is_null() {
                            let method_owned = method.to_string();
                            let params = item.get("params").cloned();
                            let reply_io = Arc::clone(&reader_io);
                            let reply_alive = Arc::clone(&reader_alive);
                            let reply_ctx = reader_ctx.clone();
                            tokio::spawn(async move {
                                let reply = handle_mcp_server_request(
                                    reply_ctx.as_ref(),
                                    req_id,
                                    method_owned,
                                    params,
                                )
                                .await;
                                if !reply_alive.load(Ordering::SeqCst) {
                                    return;
                                }
                                if let Ok(mut encoded) = serde_json::to_string(&reply) {
                                    encoded.push('\n');
                                    if let Some(writer) = reply_io.writer() {
                                        let mut w = writer.lock().await;
                                        let _ = w.write_all(encoded.as_bytes()).await;
                                        let _ = w.flush().await;
                                    }
                                }
                            });
                        }
                    }
                }
            }

            reader_alive.store(false, Ordering::SeqCst);
            if let Some(ctx) = reader_ctx.as_ref() {
                ctx.broker
                    .cancel_for_server(&ctx.server_id, "MCP stdio connection closed");
            }
            if let Ok(mut map) = reader_pending.lock() {
                let tail = format_stderr_tail(&reader_stderr);
                for (_, tx) in map.drain() {
                    let _ = tx.send(Err(JsonRpcWireError::transport(format!(
                        "MCP stdio connection closed{tail}"
                    ))));
                }
            }
            // The runtime can retain this dead connection until a restart or stop.
            if let Some(process) = reader_io.take().and_then(|io| io.process) {
                process.terminate().await;
            }
        });

        Self {
            next_id: AtomicU64::new(1),
            pending,
            io,
            alive,
            stderr_tail,
            request_ctx,
            reader_task: Mutex::new(Some(reader_task)),
            stderr_task: Mutex::new(stderr_task),
        }
    }

    async fn spawn(
        command: &str,
        args: &[String],
        env: &HashMap<String, String>,
        cwd: Option<&str>,
        inherit_parent_env: bool,
        request_ctx: Option<McpServerRequestContext>,
    ) -> Result<Self, String> {
        let mut cmd = create_tokio_command(command);
        cmd.args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        if !inherit_parent_env {
            cmd.env_clear();
        }
        if !env.is_empty() {
            cmd.envs(env);
        }
        if let Some(dir) = cwd.map(str::trim).filter(|s| !s.is_empty()) {
            cmd.current_dir(dir);
        }

        let (mut child, tree) = owned_process::spawn_tokio(&mut cmd)
            .map_err(|e| format!("Failed to spawn MCP server '{command}': {e}"))?;
        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| "MCP child process missing stdin pipe".to_string())?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| "MCP child process missing stdout pipe".to_string())?;
        let stderr = child.stderr.take();

        let stderr_tail = Arc::new(std::sync::Mutex::new(VecDeque::with_capacity(
            MCP_STDERR_MAX_LINES,
        )));
        let stderr_task = stderr.map(|err_stream| {
            let tail_ref = Arc::clone(&stderr_tail);
            tokio::spawn(async move {
                let mut lines = BufReader::new(err_stream).lines();
                while let Ok(Some(line)) = lines.next_line().await {
                    push_bounded_stderr_line(&tail_ref, &line);
                }
            })
        });

        Ok(Self::from_io_with_context(
            stdout,
            stdin,
            Some(McpStdioProcess { tree, child }),
            stderr_task,
            stderr_tail,
            request_ctx,
        ))
    }

    async fn write_message(&self, msg: &Value) -> Result<(), JsonRpcWireError> {
        if !self.alive.load(Ordering::SeqCst) {
            return Err(JsonRpcWireError::transport(format!(
                "MCP stdio process is not running{}",
                format_stderr_tail(&self.stderr_tail)
            )));
        }
        let mut line = serde_json::to_string(msg)
            .map_err(|e| JsonRpcWireError::transport(format!("JSON encode failed: {e}")))?;
        line.push('\n');
        let Some(writer) = self.io.writer() else {
            return Err(JsonRpcWireError::transport("MCP stdio writer is closed"));
        };
        let mut writer = writer.lock().await;
        if let Err(e) = writer.write_all(line.as_bytes()).await {
            self.alive.store(false, Ordering::SeqCst);
            return Err(JsonRpcWireError::transport(format!(
                "Failed writing to MCP stdio stdin: {e}{}",
                format_stderr_tail(&self.stderr_tail)
            )));
        }
        if let Err(e) = writer.flush().await {
            self.alive.store(false, Ordering::SeqCst);
            return Err(JsonRpcWireError::transport(format!(
                "Failed flushing MCP stdio stdin: {e}{}",
                format_stderr_tail(&self.stderr_tail)
            )));
        }
        Ok(())
    }

    async fn request(
        &self,
        method: &str,
        params: Option<Value>,
        timeout: Duration,
    ) -> Result<Value, JsonRpcWireError> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        {
            let mut map = self
                .pending
                .lock()
                .map_err(|_| JsonRpcWireError::transport("Pending waiter lock poisoned"))?;
            map.insert(id, tx);
        }

        let mut msg = serde_json::json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method
        });
        if let Some(p) = params {
            msg["params"] = p;
        }

        if let Err(err) = self.write_message(&msg).await {
            if let Ok(mut map) = self.pending.lock() {
                map.remove(&id);
            }
            return Err(err);
        }

        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(res)) => res,
            Ok(Err(_)) => Err(JsonRpcWireError::transport(format!(
                "MCP server exited before answering '{method}'{}",
                format_stderr_tail(&self.stderr_tail)
            ))),
            Err(_) => {
                if let Ok(mut map) = self.pending.lock() {
                    map.remove(&id);
                }
                Err(JsonRpcWireError::transport(format!(
                    "MCP stdio request '{method}' timed out after {}ms{}",
                    timeout.as_millis(),
                    format_stderr_tail(&self.stderr_tail)
                )))
            }
        }
    }

    async fn notify(&self, method: &str, params: Option<Value>) -> Result<(), String> {
        let mut msg = serde_json::json!({
            "jsonrpc": "2.0",
            "method": method
        });
        if let Some(p) = params {
            msg["params"] = p;
        }
        self.write_message(&msg).await.map_err(|e| e.to_string())
    }

    fn is_alive(&self) -> bool {
        self.alive.load(Ordering::SeqCst)
    }

    async fn close(&self) {
        self.alive.store(false, Ordering::SeqCst);
        if let Some(ctx) = self.request_ctx.as_ref() {
            ctx.broker
                .cancel_for_server(&ctx.server_id, "MCP stdio connection stopped");
        }
        if let Some(io) = self.io.take() {
            // Give an idle server its stdin-EOF grace period. If a write is
            // in flight, kill immediately instead of waiting for the pipe.
            let stdin_closed = Arc::try_unwrap(io.writer).is_ok();
            if let Some(process) = io.process {
                if stdin_closed {
                    if let Some(reader) = self.reader_task.lock().await.as_mut() {
                        let _ = tokio::time::timeout(Duration::from_millis(500), reader).await;
                    }
                }
                // Even if the wrapper closed stdout, its descendants may still run.
                process.terminate().await;
            }
        }
        if let Some(h) = self.reader_task.lock().await.take() {
            h.abort();
        }
        if let Some(h) = self.stderr_task.lock().await.take() {
            h.abort();
        }
        if let Ok(mut map) = self.pending.lock() {
            for (_, tx) in map.drain() {
                let _ = tx.send(Err(JsonRpcWireError::transport(
                    "MCP stdio connection stopped",
                )));
            }
        }
    }
}

impl Drop for StdioJsonRpcClient {
    fn drop(&mut self) {
        self.alive.store(false, Ordering::SeqCst);
        drop(self.io.take());
        if let Some(ctx) = self.request_ctx.as_ref() {
            ctx.broker
                .cancel_for_server(&ctx.server_id, "MCP stdio connection dropped");
        }
        if let Ok(mut guard) = self.reader_task.try_lock() {
            if let Some(h) = guard.take() {
                h.abort();
            }
        }
        if let Ok(mut guard) = self.stderr_task.try_lock() {
            if let Some(h) = guard.take() {
                h.abort();
            }
        }
        if let Ok(mut map) = self.pending.lock() {
            for (_, tx) in map.drain() {
                let _ = tx.send(Err(JsonRpcWireError::transport(
                    "MCP stdio connection dropped",
                )));
            }
        }
    }
}

fn is_loopback_url(raw: &str) -> bool {
    let Ok(parsed) = url::Url::parse(raw) else {
        return false;
    };
    let Some(host) = parsed.host_str() else {
        return false;
    };
    let clean = host
        .trim_matches(|c| c == '[' || c == ']')
        .to_ascii_lowercase();
    clean == "localhost" || clean == "::1" || clean.starts_with("127.")
}

struct HttpMcpClient {
    url: String,
    headers: Vec<(String, String)>,
    client: reqwest::Client,
    session_id: Mutex<Option<String>>,
    protocol_version: Mutex<Option<String>>,
    next_id: AtomicU64,
    alive: AtomicBool,
    request_ctx: Option<McpServerRequestContext>,
}

impl HttpMcpClient {
    fn new(
        url: &str,
        headers: Vec<(String, String)>,
        request_ctx: Option<McpServerRequestContext>,
    ) -> Result<Self, String> {
        let trimmed = url.trim();
        if trimmed.is_empty() {
            return Err("Remote MCP server URL cannot be empty".to_string());
        }
        flint_host_paths::ensure_ring_crypto_provider();
        let mut builder = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(15))
            .user_agent(format!("flint-daemon/{}", env!("CARGO_PKG_VERSION")));
        if is_loopback_url(trimmed) {
            builder = builder.no_proxy();
        }
        let client = builder
            .build()
            .map_err(|e| format!("Failed to construct HTTP client for MCP server: {e}"))?;
        Ok(Self {
            url: trimmed.to_string(),
            headers,
            client,
            session_id: Mutex::new(None),
            protocol_version: Mutex::new(None),
            next_id: AtomicU64::new(1),
            alive: AtomicBool::new(true),
            request_ctx,
        })
    }

    async fn set_protocol_version(&self, version: String) {
        *self.protocol_version.lock().await = Some(version);
    }

    async fn build_post(&self, payload: &Value) -> reqwest::RequestBuilder {
        let mut req = self
            .client
            .post(&self.url)
            .header("Content-Type", "application/json")
            .header("Accept", "application/json, text/event-stream");
        for (k, v) in &self.headers {
            let key = k.trim();
            if !key.is_empty() {
                req = req.header(key, v.as_str());
            }
        }
        if let Some(sid) = self.session_id.lock().await.as_ref() {
            req = req.header("Mcp-Session-Id", sid.as_str());
        }
        if let Some(pv) = self.protocol_version.lock().await.as_ref() {
            req = req.header("MCP-Protocol-Version", pv.as_str());
        }
        req.json(payload)
    }

    fn find_matching_response(
        raw_json: &str,
        wanted_id: u64,
    ) -> Option<Result<Value, JsonRpcWireError>> {
        let val = serde_json::from_str::<Value>(raw_json).ok()?;
        let items = match val {
            Value::Array(arr) => arr,
            other => vec![other],
        };
        for item in items {
            if let Some((id, outcome)) = parse_jsonrpc_response_payload(&item) {
                if id == wanted_id {
                    return Some(outcome);
                }
            }
        }
        None
    }

    fn parse_sse_text_for_id(
        body: &str,
        wanted_id: u64,
    ) -> Option<Result<Value, JsonRpcWireError>> {
        let mut data_buf: Vec<String> = Vec::new();
        for raw_line in body.lines() {
            let line = raw_line.trim_end_matches('\r');
            if let Some(rest) = line.strip_prefix("data:") {
                let piece = rest.strip_prefix(' ').unwrap_or(rest);
                data_buf.push(piece.to_string());
            } else if line.is_empty() && !data_buf.is_empty() {
                let joined = data_buf.join("\n");
                data_buf.clear();
                if let Some(found) = Self::find_matching_response(&joined, wanted_id) {
                    return Some(found);
                }
            }
        }
        if !data_buf.is_empty() {
            let joined = data_buf.join("\n");
            if let Some(found) = Self::find_matching_response(&joined, wanted_id) {
                return Some(found);
            }
        }
        None
    }

    async fn dispatch_sse_server_requests(&self, raw_json: &str) {
        let Ok(val) = serde_json::from_str::<Value>(raw_json) else {
            return;
        };
        let items = match val {
            Value::Array(arr) => arr,
            other => vec![other],
        };
        for item in items {
            if item.get("result").is_some() || item.get("error").is_some() {
                continue;
            }
            let (Some(req_id), Some(method)) = (
                item.get("id").cloned(),
                item.get("method").and_then(Value::as_str),
            ) else {
                continue;
            };
            if req_id.is_null() {
                continue;
            }
            let method_owned = method.to_string();
            let params = item.get("params").cloned();
            let ctx = self.request_ctx.clone();
            let url = self.url.clone();
            let headers = self.headers.clone();
            let client = self.client.clone();
            let session_id = self.session_id.lock().await.clone();
            let protocol_version = self.protocol_version.lock().await.clone();
            tokio::spawn(async move {
                let reply =
                    handle_mcp_server_request(ctx.as_ref(), req_id, method_owned, params).await;
                let mut req = client
                    .post(&url)
                    .header("Content-Type", "application/json")
                    .header("Accept", "application/json, text/event-stream");
                for (k, v) in &headers {
                    let key = k.trim();
                    if !key.is_empty() {
                        req = req.header(key, v.as_str());
                    }
                }
                if let Some(sid) = session_id.as_deref() {
                    req = req.header("Mcp-Session-Id", sid);
                }
                if let Some(pv) = protocol_version.as_deref() {
                    req = req.header("MCP-Protocol-Version", pv);
                }
                let _ = req.json(&reply).send().await;
            });
        }
    }

    async fn read_sse_stream_for_id(
        &self,
        resp: reqwest::Response,
        wanted_id: u64,
    ) -> Result<Value, JsonRpcWireError> {
        let mut stream = Box::pin(resp.bytes_stream());
        let mut line_bytes: Vec<u8> = Vec::new();
        let mut data_buf: Vec<String> = Vec::new();

        while let Some(chunk_res) = stream.next().await {
            let chunk = chunk_res.map_err(|e| {
                JsonRpcWireError::transport(format!("Failed reading MCP SSE stream: {e}"))
            })?;
            for &byte in chunk.as_ref() {
                if byte == b'\n' {
                    let line_str = String::from_utf8_lossy(&line_bytes);
                    let line = line_str.trim_end_matches('\r');
                    if let Some(rest) = line.strip_prefix("data:") {
                        let piece = rest.strip_prefix(' ').unwrap_or(rest);
                        data_buf.push(piece.to_string());
                    } else if line.is_empty() && !data_buf.is_empty() {
                        let joined = data_buf.join("\n");
                        data_buf.clear();
                        if let Some(found) = Self::find_matching_response(&joined, wanted_id) {
                            return found;
                        }
                        self.dispatch_sse_server_requests(&joined).await;
                    }
                    line_bytes.clear();
                } else {
                    line_bytes.push(byte);
                }
            }
        }

        if !line_bytes.is_empty() {
            let line_str = String::from_utf8_lossy(&line_bytes);
            let line = line_str.trim_end_matches('\r');
            if let Some(rest) = line.strip_prefix("data:") {
                let piece = rest.strip_prefix(' ').unwrap_or(rest);
                data_buf.push(piece.to_string());
            }
        }
        if !data_buf.is_empty() {
            let joined = data_buf.join("\n");
            if let Some(found) = Self::find_matching_response(&joined, wanted_id) {
                return found;
            }
            self.dispatch_sse_server_requests(&joined).await;
        }

        Err(JsonRpcWireError::transport(
            "MCP SSE stream ended without a matching JSON-RPC response",
        ))
    }

    async fn request(
        &self,
        method: &str,
        params: Option<Value>,
        timeout: Duration,
    ) -> Result<Value, JsonRpcWireError> {
        if !self.alive.load(Ordering::SeqCst) {
            return Err(JsonRpcWireError::transport("MCP HTTP connection is closed"));
        }
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let mut msg = serde_json::json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method
        });
        if let Some(p) = params {
            msg["params"] = p;
        }

        let req = self.build_post(&msg).await;
        let fut = async {
            let resp = req.send().await.map_err(|e| {
                JsonRpcWireError::transport(format!(
                    "Could not reach MCP server '{}': {e}",
                    self.url
                ))
            })?;

            if let Some(sid) = resp
                .headers()
                .get("mcp-session-id")
                .and_then(|v| v.to_str().ok())
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                *self.session_id.lock().await = Some(sid.to_string());
            }

            let status = resp.status();
            if !status.is_success() {
                let body = resp.text().await.unwrap_or_default();
                let snippet: String = body.trim().chars().take(400).collect();
                let detail = if snippet.is_empty() {
                    format!("Remote MCP server returned HTTP {}", status.as_u16())
                } else {
                    format!(
                        "Remote MCP server returned HTTP {}: {snippet}",
                        status.as_u16()
                    )
                };
                return Err(JsonRpcWireError::transport(detail));
            }

            let content_type = resp
                .headers()
                .get("content-type")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
                .split(';')
                .next()
                .unwrap_or("")
                .trim()
                .to_ascii_lowercase();

            if content_type == "text/event-stream" {
                self.read_sse_stream_for_id(resp, id).await
            } else {
                let body = resp.text().await.map_err(|e| {
                    JsonRpcWireError::transport(format!("Failed reading MCP HTTP response: {e}"))
                })?;
                let trimmed = body.trim();
                if trimmed.is_empty() {
                    return Err(JsonRpcWireError::transport(format!(
                        "Remote MCP server returned empty response for '{method}'"
                    )));
                }
                if let Some(found) = Self::find_matching_response(trimmed, id) {
                    return found;
                }
                if trimmed.starts_with("data:") || trimmed.starts_with("event:") {
                    if let Some(found) = Self::parse_sse_text_for_id(trimmed, id) {
                        return found;
                    }
                }
                Err(JsonRpcWireError::transport(format!(
                    "Remote MCP response for '{method}' did not contain matching JSON-RPC id {id}"
                )))
            }
        };

        tokio::time::timeout(timeout, fut).await.map_err(|_| {
            JsonRpcWireError::transport(format!(
                "Remote MCP request '{method}' timed out after {}ms",
                timeout.as_millis()
            ))
        })?
    }

    async fn notify(
        &self,
        method: &str,
        params: Option<Value>,
        timeout: Duration,
    ) -> Result<(), String> {
        let mut msg = serde_json::json!({
            "jsonrpc": "2.0",
            "method": method
        });
        if let Some(p) = params {
            msg["params"] = p;
        }
        let req = self.build_post(&msg).await;
        let resp = tokio::time::timeout(timeout, req.send())
            .await
            .map_err(|_| format!("Remote MCP notification '{method}' timed out"))?
            .map_err(|e| format!("Failed sending MCP notification '{method}': {e}"))?;
        if let Some(sid) = resp
            .headers()
            .get("mcp-session-id")
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            *self.session_id.lock().await = Some(sid.to_string());
        }
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            let snippet: String = body.trim().chars().take(400).collect();
            return Err(if snippet.is_empty() {
                format!(
                    "Remote MCP server returned HTTP {} for '{method}'",
                    status.as_u16()
                )
            } else {
                format!(
                    "Remote MCP server returned HTTP {} for '{method}': {snippet}",
                    status.as_u16()
                )
            });
        }
        Ok(())
    }

    fn is_alive(&self) -> bool {
        self.alive.load(Ordering::SeqCst)
    }

    fn close(&self) {
        self.alive.store(false, Ordering::SeqCst);
        if let Some(ctx) = self.request_ctx.as_ref() {
            ctx.broker
                .cancel_for_server(&ctx.server_id, "MCP HTTP connection closed");
        }
    }
}

enum McpTransportClient {
    Stdio(StdioJsonRpcClient),
    Http(HttpMcpClient),
}

struct McpClientConnection {
    transport: McpTransportClient,
    catalog_timeout: Duration,
    execution_timeout: Duration,
}

impl McpClientConnection {
    async fn connect(
        entry: &Map<String, Value>,
        request_ctx: Option<McpServerRequestContext>,
    ) -> Result<Self, String> {
        let startup_ms = entry
            .get("timeouts")
            .and_then(|t| t.get("startupMs"))
            .and_then(Value::as_u64)
            .unwrap_or(MCP_DEFAULT_STARTUP_TIMEOUT_MS)
            .max(1000);
        let catalog_ms = entry
            .get("timeouts")
            .and_then(|t| t.get("catalogMs"))
            .and_then(Value::as_u64)
            .unwrap_or(MCP_DEFAULT_CATALOG_TIMEOUT_MS)
            .max(1000);
        let execution_ms = entry
            .get("timeouts")
            .and_then(|t| t.get("executionMs"))
            .and_then(Value::as_u64)
            .unwrap_or(MCP_DEFAULT_EXECUTION_TIMEOUT_MS)
            .max(1000);

        let startup_timeout = Duration::from_millis(startup_ms);
        let catalog_timeout = Duration::from_millis(catalog_ms);
        let execution_timeout = Duration::from_millis(execution_ms);

        let command = entry
            .get("command")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let url = entry
            .get("url")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let type_hint = entry
            .get("type")
            .or_else(|| entry.get("transport"))
            .and_then(Value::as_str)
            .map(|s| s.trim().to_ascii_lowercase());

        let use_http = match type_hint.as_deref() {
            Some(
                "sse" | "http" | "streamable-http" | "streamable_http" | "streamablehttp"
                | "remote",
            ) => true,
            Some("stdio" | "local") => false,
            _ => url.is_some() && command.is_none(),
        };

        let transport = if use_http {
            let target_url = url.ok_or_else(|| "Remote MCP server missing 'url'".to_string())?;
            let mut headers: Vec<(String, String)> = Vec::new();
            let mut has_auth_header = false;
            if let Some(hdrs) = entry.get("headers").and_then(Value::as_object) {
                for (k, v) in hdrs {
                    if let Some(val_str) = v.as_str() {
                        if k.eq_ignore_ascii_case("authorization") && !val_str.trim().is_empty() {
                            has_auth_header = true;
                        }
                        headers.push((k.clone(), val_str.to_string()));
                    }
                }
            }
            if !has_auth_header {
                if let Some(token) = entry
                    .get("authToken")
                    .or_else(|| entry.get("bearerToken"))
                    .or_else(|| entry.get("token"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    let auth_val = if token.to_ascii_lowercase().starts_with("bearer ") {
                        token.to_string()
                    } else {
                        format!("Bearer {token}")
                    };
                    headers.push(("Authorization".to_string(), auth_val));
                }
            }
            McpTransportClient::Http(HttpMcpClient::new(target_url, headers, request_ctx)?)
        } else {
            let cmd = command.ok_or_else(|| "Local MCP server missing 'command'".to_string())?;
            let args: Vec<String> = entry
                .get("args")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(Value::as_str)
                        .map(str::to_string)
                        .collect()
                })
                .unwrap_or_default();
            let env: HashMap<String, String> = entry
                .get("env")
                .and_then(Value::as_object)
                .map(|map| {
                    map.iter()
                        .filter_map(|(k, v)| match v {
                            Value::String(s) => Some((k.clone(), s.clone())),
                            Value::Number(n) => Some((k.clone(), n.to_string())),
                            Value::Bool(b) => Some((k.clone(), b.to_string())),
                            _ => None,
                        })
                        .collect()
                })
                .unwrap_or_default();
            let cwd = entry
                .get("workingDirectory")
                .or_else(|| entry.get("cwd"))
                .and_then(Value::as_str);
            let inherit_env = entry
                .get("inheritParentEnvironment")
                .and_then(Value::as_bool)
                .unwrap_or(true);
            McpTransportClient::Stdio(
                StdioJsonRpcClient::spawn(cmd, &args, &env, cwd, inherit_env, request_ctx).await?,
            )
        };

        let conn = Self {
            transport,
            catalog_timeout,
            execution_timeout,
        };

        let init_params = serde_json::json!({
            "protocolVersion": MCP_PROTOCOL_VERSION,
            "capabilities": {
                "roots": {},
                "sampling": {},
                "elicitation": {}
            },
            "clientInfo": {
                "name": "flint-daemon",
                "version": env!("CARGO_PKG_VERSION"),
            }
        });

        let init_result = match conn
            .request_raw("initialize", Some(init_params), startup_timeout)
            .await
        {
            Ok(res) => res,
            Err(err) => {
                conn.close().await;
                return Err(format!("MCP initialize failed: {err}"));
            }
        };

        if let McpTransportClient::Http(ref http) = conn.transport {
            if let Some(proto) = init_result.get("protocolVersion").and_then(Value::as_str) {
                http.set_protocol_version(proto.to_string()).await;
            }
        }

        if let Err(err) = conn
            .notify_raw("notifications/initialized", None, startup_timeout)
            .await
        {
            conn.close().await;
            return Err(format!("MCP notifications/initialized failed: {err}"));
        }

        Ok(conn)
    }

    async fn request_raw(
        &self,
        method: &str,
        params: Option<Value>,
        timeout: Duration,
    ) -> Result<Value, JsonRpcWireError> {
        match &self.transport {
            McpTransportClient::Stdio(s) => s.request(method, params, timeout).await,
            McpTransportClient::Http(h) => h.request(method, params, timeout).await,
        }
    }

    async fn notify_raw(
        &self,
        method: &str,
        params: Option<Value>,
        timeout: Duration,
    ) -> Result<(), String> {
        match &self.transport {
            McpTransportClient::Stdio(s) => s.notify(method, params).await,
            McpTransportClient::Http(h) => h.notify(method, params, timeout).await,
        }
    }

    async fn request(&self, method: &str, params: Option<Value>) -> Result<Value, String> {
        let timeout = match method {
            "tools/list" | "resources/list" | "prompts/list" => self.catalog_timeout,
            _ => self.execution_timeout,
        };
        self.request_raw(method, params, timeout)
            .await
            .map_err(|e| e.to_string())
    }

    async fn fetch_tools(&self, server_id: &str) -> Result<Vec<McpToolInfo>, String> {
        let mut all = Vec::new();
        let mut cursor: Option<String> = None;
        for _ in 0..MCP_MAX_CATALOG_PAGES {
            let params = cursor.as_ref().map(|c| serde_json::json!({ "cursor": c }));
            let page = match self
                .request_raw("tools/list", params, self.catalog_timeout)
                .await
            {
                Ok(v) => v,
                Err(e) if e.is_method_not_found() => break,
                Err(e) => return Err(format!("tools/list failed: {e}")),
            };
            if let Some(arr) = page.get("tools").and_then(Value::as_array) {
                for item in arr {
                    let Some(obj) = item.as_object() else {
                        continue;
                    };
                    let Some(name) = obj.get("name").and_then(Value::as_str) else {
                        continue;
                    };
                    all.push(McpToolInfo {
                        name: name.to_string(),
                        description: obj
                            .get("description")
                            .and_then(Value::as_str)
                            .map(str::to_string),
                        input_schema: obj
                            .get("inputSchema")
                            .or_else(|| obj.get("input_schema"))
                            .cloned()
                            .unwrap_or_else(|| serde_json::json!({ "type": "object" })),
                        server_id: Some(server_id.to_string()),
                        ui_resource_uri: obj
                            .get("_meta")
                            .and_then(|m| m.get("ui"))
                            .and_then(|u| u.get("resourceUri"))
                            .and_then(Value::as_str)
                            .map(str::to_string),
                    });
                }
            }
            match page.get("nextCursor").and_then(Value::as_str) {
                Some(next) if !next.is_empty() => cursor = Some(next.to_string()),
                _ => break,
            }
        }
        Ok(all)
    }

    async fn fetch_resources(&self) -> Result<Vec<McpResourceInfo>, String> {
        let mut all = Vec::new();
        let mut cursor: Option<String> = None;
        for _ in 0..MCP_MAX_CATALOG_PAGES {
            let params = cursor.as_ref().map(|c| serde_json::json!({ "cursor": c }));
            let page = match self
                .request_raw("resources/list", params, self.catalog_timeout)
                .await
            {
                Ok(v) => v,
                Err(e) if e.is_method_not_found() => break,
                Err(e) => return Err(format!("resources/list failed: {e}")),
            };
            if let Some(arr) = page.get("resources").and_then(Value::as_array) {
                for item in arr {
                    if let Ok(parsed) = serde_json::from_value::<McpResourceInfo>(item.clone()) {
                        all.push(parsed);
                    } else if let Some(uri) = item.get("uri").and_then(Value::as_str) {
                        all.push(McpResourceInfo {
                            uri: uri.to_string(),
                            name: item
                                .get("name")
                                .and_then(Value::as_str)
                                .unwrap_or(uri)
                                .to_string(),
                            title: item
                                .get("title")
                                .and_then(Value::as_str)
                                .map(str::to_string),
                            description: item
                                .get("description")
                                .and_then(Value::as_str)
                                .map(str::to_string),
                            mime_type: item
                                .get("mimeType")
                                .or_else(|| item.get("mime_type"))
                                .and_then(Value::as_str)
                                .map(str::to_string),
                            size: item.get("size").and_then(Value::as_u64),
                            text: item.get("text").and_then(Value::as_str).map(str::to_string),
                            blob: item.get("blob").and_then(Value::as_str).map(str::to_string),
                        });
                    }
                }
            }
            match page.get("nextCursor").and_then(Value::as_str) {
                Some(next) if !next.is_empty() => cursor = Some(next.to_string()),
                _ => break,
            }
        }
        Ok(all)
    }

    async fn fetch_prompts(&self) -> Result<Vec<McpPromptInfo>, String> {
        let mut all = Vec::new();
        let mut cursor: Option<String> = None;
        for _ in 0..MCP_MAX_CATALOG_PAGES {
            let params = cursor.as_ref().map(|c| serde_json::json!({ "cursor": c }));
            let page = match self
                .request_raw("prompts/list", params, self.catalog_timeout)
                .await
            {
                Ok(v) => v,
                Err(e) if e.is_method_not_found() => break,
                Err(e) => return Err(format!("prompts/list failed: {e}")),
            };
            if let Some(arr) = page.get("prompts").and_then(Value::as_array) {
                for item in arr {
                    if let Ok(parsed) = serde_json::from_value::<McpPromptInfo>(item.clone()) {
                        all.push(parsed);
                    }
                }
            }
            match page.get("nextCursor").and_then(Value::as_str) {
                Some(next) if !next.is_empty() => cursor = Some(next.to_string()),
                _ => break,
            }
        }
        Ok(all)
    }

    fn is_alive(&self) -> bool {
        match &self.transport {
            McpTransportClient::Stdio(s) => s.is_alive(),
            McpTransportClient::Http(h) => h.is_alive(),
        }
    }

    async fn close(&self) {
        match &self.transport {
            McpTransportClient::Stdio(s) => s.close().await,
            McpTransportClient::Http(h) => h.close(),
        }
    }
}

#[derive(Default)]
struct McpRuntimeState {
    statuses: HashMap<String, (String, Option<String>)>,
    tools: HashMap<String, Vec<McpToolInfo>>,
    resources: HashMap<String, Vec<McpResourceInfo>>,
    prompts: HashMap<String, Vec<McpPromptInfo>>,
    oauth_sessions: HashMap<String, McpRemoteOAuthSessionSnapshot>,
    connections: HashMap<String, Arc<McpClientConnection>>,
    generations: HashMap<String, u64>,
    ephemeral_servers: HashMap<String, Map<String, Value>>,
}

fn mcp_call_result_to_tool_output(result: Value) -> ToolOutput {
    let is_error = result
        .get("isError")
        .or_else(|| result.get("is_error"))
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let mut text_parts = Vec::new();
    let mut images = Vec::new();
    if let Some(items) = result.get("content").and_then(Value::as_array) {
        for item in items {
            let block_type = item.get("type").and_then(Value::as_str).unwrap_or("");
            match block_type {
                "text" => {
                    if let Some(text) = item.get("text").and_then(Value::as_str) {
                        if !text.is_empty() {
                            text_parts.push(text.to_string());
                        }
                    }
                }
                "image" => {
                    images.push(item.clone());
                    let mime = item
                        .get("mimeType")
                        .or_else(|| item.get("mime_type"))
                        .and_then(Value::as_str)
                        .unwrap_or("image/*");
                    text_parts.push(format!("[Image: {mime}]"));
                }
                "audio" => {
                    let mime = item
                        .get("mimeType")
                        .or_else(|| item.get("mime_type"))
                        .and_then(Value::as_str)
                        .unwrap_or("audio/*");
                    text_parts.push(format!("[Audio: {mime}]"));
                }
                "resource" => {
                    if let Some(res) = item.get("resource") {
                        if let Some(txt) = res.get("text").and_then(Value::as_str) {
                            text_parts.push(txt.to_string());
                        } else if let Some(uri) = res.get("uri").and_then(Value::as_str) {
                            text_parts.push(format!("[Resource: {uri}]"));
                        }
                    }
                }
                "resource_link" => {
                    if let Some(uri) = item.get("uri").and_then(Value::as_str) {
                        text_parts.push(format!("[Resource Link: {uri}]"));
                    }
                }
                _ => {
                    if let Ok(s) = serde_json::to_string(item) {
                        text_parts.push(s);
                    }
                }
            }
        }
    }
    let content_for_llm = if !text_parts.is_empty() {
        text_parts.join("\n")
    } else if let Some(structured) = result.get("structuredContent") {
        serde_json::to_string_pretty(structured).unwrap_or_default()
    } else if let Some(s) = result.as_str() {
        s.to_string()
    } else {
        serde_json::to_string_pretty(&result).unwrap_or_default()
    };
    ToolOutput {
        content_for_llm,
        structured_result: Some(result),
        images,
        output_path: None,
        is_error,
    }
}

struct McpKernelTool {
    qualified_name: String,
    server_id: String,
    server_name: String,
    raw_tool_name: String,
    description: String,
    input_schema: Value,
    store: Arc<ExtensionsStore>,
}

#[async_trait]
impl KernelTool for McpKernelTool {
    fn name(&self) -> &str {
        &self.qualified_name
    }

    fn description(&self) -> String {
        if self.description.trim().is_empty() {
            format!("[MCP {}] {}", self.server_name, self.raw_tool_name)
        } else {
            format!("[MCP {}] {}", self.server_name, self.description)
        }
    }

    fn input_schema(&self) -> Value {
        if self.input_schema.is_object() {
            self.input_schema.clone()
        } else {
            serde_json::json!({ "type": "object", "properties": {} })
        }
    }

    fn exposure(&self) -> ToolExposure {
        ToolExposure::Deferred
    }

    fn permission_intents(&self, _input: &Value, _ctx: &ToolCtx) -> Vec<PermissionIntent> {
        vec![PermissionIntent::Custom {
            action: "mcp_call".into(),
            detail: format!("{}/{}", self.server_id, self.raw_tool_name),
        }]
    }

    async fn execute(
        &self,
        input: Value,
        ctx: &ToolCtx,
        _on_update: ToolUpdateSink,
    ) -> Result<ToolOutput, ToolError> {
        if ctx.cancel.is_cancelled() {
            return Err(ToolError::Cancelled);
        }
        let result = tokio::select! {
            biased;
            _ = ctx.cancel.cancelled() => return Err(ToolError::Cancelled),
            res = self.store.call_mcp_tool(&self.server_id, &self.raw_tool_name, input) => {
                res.map_err(ToolError::Execution)?
            }
        };
        Ok(mcp_call_result_to_tool_output(result))
    }
}

impl ExtensionsStore {
    async fn stop_mcp_server_internal(&self, server_id: &str) {
        self.interaction_broker
            .cancel_for_server(server_id, &format!("MCP server '{server_id}' stopped"));
        let old_conn = {
            let mut runtime = self.mcp_runtime.lock().await;
            let next_gen = runtime
                .generations
                .get(server_id)
                .copied()
                .unwrap_or(0)
                .wrapping_add(1);
            runtime.generations.insert(server_id.to_string(), next_gen);
            runtime
                .statuses
                .insert(server_id.to_string(), ("Stopped".to_string(), None));
            runtime.tools.remove(server_id);
            runtime.resources.remove(server_id);
            runtime.prompts.remove(server_id);
            runtime.connections.remove(server_id)
        };
        if let Some(conn) = old_conn {
            conn.close().await;
        }
    }

    async fn connect_mcp_server_internal(
        &self,
        server_id: &str,
        entry: &Map<String, Value>,
        events: &DaemonEventBus,
    ) -> Result<(), String> {
        let (my_gen, prev_conn) = {
            let mut runtime = self.mcp_runtime.lock().await;
            let next_gen = runtime
                .generations
                .get(server_id)
                .copied()
                .unwrap_or(0)
                .wrapping_add(1);
            runtime.generations.insert(server_id.to_string(), next_gen);
            runtime
                .statuses
                .insert(server_id.to_string(), ("Starting".to_string(), None));
            runtime.tools.remove(server_id);
            runtime.resources.remove(server_id);
            runtime.prompts.remove(server_id);
            (next_gen, runtime.connections.remove(server_id))
        };
        if let Some(old) = prev_conn {
            self.interaction_broker
                .cancel_for_server(server_id, &format!("MCP server '{server_id}' reconnecting"));
            old.close().await;
        }
        emit_mcp_status_changed(events, server_id, "Starting", None);

        let server_name = entry
            .get("name")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(server_id)
            .to_string();
        let request_ctx = McpServerRequestContext {
            server_id: server_id.to_string(),
            server_name,
            broker: self.interaction_broker.clone(),
            events: events.clone(),
            base_dir: self.base_dir.clone(),
        };

        let conn = match McpClientConnection::connect(entry, Some(request_ctx)).await {
            Ok(c) => Arc::new(c),
            Err(err) => {
                let mut runtime = self.mcp_runtime.lock().await;
                if runtime.generations.get(server_id).copied() == Some(my_gen) {
                    runtime.statuses.insert(
                        server_id.to_string(),
                        ("Failed".to_string(), Some(err.clone())),
                    );
                    drop(runtime);
                    emit_mcp_status_changed(events, server_id, "Failed", Some(&err));
                }
                return Err(err);
            }
        };

        let tools = match conn.fetch_tools(server_id).await {
            Ok(t) => t,
            Err(err) => {
                conn.close().await;
                let mut runtime = self.mcp_runtime.lock().await;
                if runtime.generations.get(server_id).copied() == Some(my_gen) {
                    runtime.statuses.insert(
                        server_id.to_string(),
                        ("Failed".to_string(), Some(err.clone())),
                    );
                    drop(runtime);
                    emit_mcp_status_changed(events, server_id, "Failed", Some(&err));
                }
                return Err(err);
            }
        };
        let resources = conn.fetch_resources().await.unwrap_or_default();
        let prompts = conn.fetch_prompts().await.unwrap_or_default();

        let mut runtime = self.mcp_runtime.lock().await;
        if runtime.generations.get(server_id).copied() != Some(my_gen) {
            drop(runtime);
            conn.close().await;
            return Err(format!("MCP server '{server_id}' startup superseded"));
        }
        runtime
            .statuses
            .insert(server_id.to_string(), ("Connected".to_string(), None));
        runtime.tools.insert(server_id.to_string(), tools);
        runtime.resources.insert(server_id.to_string(), resources);
        runtime.prompts.insert(server_id.to_string(), prompts);
        runtime.connections.insert(server_id.to_string(), conn);
        drop(runtime);

        emit_mcp_status_changed(events, server_id, "Connected", None);
        Ok(())
    }

    async fn initialize_mcp_servers_internal(
        self: &Arc<Self>,
        non_destructive: bool,
        events: &DaemonEventBus,
    ) -> Result<(), String> {
        let doc = self.load_mcp_config_async().await?;
        let servers = doc
            .get("mcpServers")
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default();

        let mut to_stop = Vec::new();
        let mut to_connect: Vec<(String, Map<String, Value>)> = Vec::new();
        let mut simple_transitions = Vec::new();

        {
            let mut runtime = self.mcp_runtime.lock().await;
            // Close connections for servers removed from config (preserving runtime-only ephemeral servers).
            let removed_ids: Vec<String> = runtime
                .connections
                .keys()
                .filter(|id| {
                    !servers.contains_key(*id) && !runtime.ephemeral_servers.contains_key(*id)
                })
                .cloned()
                .collect();
            for id in removed_ids {
                self.interaction_broker
                    .cancel_for_server(&id, "MCP server removed from configuration");
                if let Some(conn) = runtime.connections.remove(&id) {
                    to_stop.push(conn);
                }
                runtime.statuses.remove(&id);
                runtime.tools.remove(&id);
                runtime.resources.remove(&id);
                runtime.prompts.remove(&id);
            }

            for (id, entry_val) in &servers {
                let Some(entry) = entry_val.as_object() else {
                    continue;
                };
                if non_destructive {
                    let already_connected = runtime
                        .statuses
                        .get(id)
                        .is_some_and(|(s, _)| s == "Connected" || s == "Healthy")
                        && runtime.connections.get(id).is_some_and(|c| c.is_alive());
                    if already_connected {
                        continue;
                    }
                }
                let info = build_mcp_server_info(id, entry, &runtime);
                if !info.enabled {
                    let next_gen = runtime
                        .generations
                        .get(id)
                        .copied()
                        .unwrap_or(0)
                        .wrapping_add(1);
                    runtime.generations.insert(id.clone(), next_gen);
                    if let Some(conn) = runtime.connections.remove(id) {
                        to_stop.push(conn);
                    }
                    runtime.tools.remove(id);
                    runtime.resources.remove(id);
                    runtime.prompts.remove(id);
                    runtime
                        .statuses
                        .insert(id.clone(), ("Stopped".to_string(), None));
                    simple_transitions.push((id.clone(), "Stopped".to_string(), None));
                } else if !info.start_supported {
                    let reason = info
                        .start_disabled_reason
                        .unwrap_or_else(|| "Server transport not supported".to_string());
                    if let Some(conn) = runtime.connections.remove(id) {
                        to_stop.push(conn);
                    }
                    runtime
                        .statuses
                        .insert(id.clone(), ("Failed".to_string(), Some(reason.clone())));
                    simple_transitions.push((id.clone(), "Failed".to_string(), Some(reason)));
                } else if info.auto_start {
                    to_connect.push((id.clone(), entry.clone()));
                } else {
                    if let Some(conn) = runtime.connections.remove(id) {
                        to_stop.push(conn);
                    }
                    runtime
                        .statuses
                        .insert(id.clone(), ("Uninitialized".to_string(), None));
                    simple_transitions.push((id.clone(), "Uninitialized".to_string(), None));
                }
            }
        }

        for conn in to_stop {
            conn.close().await;
        }
        for (id, status, msg) in simple_transitions {
            emit_mcp_status_changed(events, &id, &status, msg.as_deref());
        }

        if !to_connect.is_empty() {
            let sem = Arc::new(Semaphore::new(MCP_INIT_CONCURRENCY));
            let mut join_set = JoinSet::new();
            for (id, entry) in to_connect {
                let store = Arc::clone(self);
                let events = events.clone();
                let sem = Arc::clone(&sem);
                join_set.spawn(async move {
                    let Ok(_permit) = sem.acquire_owned().await else {
                        return;
                    };
                    let _ = store
                        .connect_mcp_server_internal(&id, &entry, &events)
                        .await;
                });
            }
            while join_set.join_next().await.is_some() {}
        }

        let action = if non_destructive {
            "initialize_non_destructive"
        } else {
            "initialize"
        };
        emit_mcp_servers_changed(events, action, None, servers.len());
        Ok(())
    }

    async fn get_active_mcp_connection(
        &self,
        server_id: &str,
    ) -> Result<Arc<McpClientConnection>, String> {
        let runtime = self.mcp_runtime.lock().await;
        let Some(conn) = runtime.connections.get(server_id).cloned() else {
            return Err(format!("MCP server not connected: {server_id}"));
        };
        if !conn.is_alive() {
            return Err(format!("MCP server connection closed: {server_id}"));
        }
        Ok(conn)
    }

    /// Terminates all active MCP client connections and child processes cleanly.
    pub async fn shutdown_all(&self, events: &DaemonEventBus) {
        self.interaction_broker
            .cancel_all("MCP daemon shutting down");
        let drained: Vec<(String, Arc<McpClientConnection>)> = {
            let mut runtime = self.mcp_runtime.lock().await;
            let conns: Vec<(String, Arc<McpClientConnection>)> =
                runtime.connections.drain().collect();
            runtime.ephemeral_servers.clear();
            for (id, _) in &conns {
                let next_gen = runtime
                    .generations
                    .get(id)
                    .copied()
                    .unwrap_or(0)
                    .wrapping_add(1);
                runtime.generations.insert(id.clone(), next_gen);
                runtime
                    .statuses
                    .insert(id.clone(), ("Stopped".to_string(), None));
                runtime.tools.remove(id);
                runtime.resources.remove(id);
                runtime.prompts.remove(id);
            }
            conns
        };
        let mut join_set = JoinSet::new();
        for (id, conn) in drained {
            emit_mcp_status_changed(events, &id, "Stopped", None);
            join_set.spawn(async move {
                conn.close().await;
            });
        }
        while join_set.join_next().await.is_some() {}
    }

    /// Starts (or replaces) a runtime-only ephemeral MCP server (e.g. bundled Slipwing)
    /// without persisting it into `config/mcp.json` or `config/app.json`.
    pub async fn add_ephemeral_mcp_server(
        &self,
        server_id: &str,
        entry: Map<String, Value>,
        events: &DaemonEventBus,
    ) -> Result<(), String> {
        {
            let mut runtime = self.mcp_runtime.lock().await;
            runtime
                .ephemeral_servers
                .insert(server_id.to_string(), entry.clone());
        }
        self.connect_mcp_server_internal(server_id, &entry, events)
            .await
    }

    /// Stops and removes a runtime-only ephemeral MCP server if present.
    pub async fn remove_ephemeral_mcp_server(&self, server_id: &str, events: &DaemonEventBus) {
        let was_tracked = {
            let mut runtime = self.mcp_runtime.lock().await;
            let removed_ephemeral = runtime.ephemeral_servers.remove(server_id).is_some();
            let had_status = runtime.statuses.contains_key(server_id);
            let had_conn = runtime.connections.contains_key(server_id);
            removed_ephemeral || had_status || had_conn
        };
        if !was_tracked {
            return;
        }
        self.stop_mcp_server_internal(server_id).await;
        {
            let mut runtime = self.mcp_runtime.lock().await;
            runtime.statuses.remove(server_id);
        }
        emit_mcp_status_changed(events, server_id, "Stopped", None);
    }

    /// Returns `(status, status_message, tool_count, is_alive)` for any tracked MCP server
    /// (persisted or ephemeral).
    pub async fn get_mcp_server_runtime_snapshot(
        &self,
        server_id: &str,
    ) -> Option<(String, Option<String>, usize, bool)> {
        let runtime = self.mcp_runtime.lock().await;
        let (status, msg) = runtime.statuses.get(server_id)?.clone();
        let is_alive = runtime
            .connections
            .get(server_id)
            .is_some_and(|conn| conn.is_alive());
        let tool_count = if is_alive {
            runtime.tools.get(server_id).map_or(0, Vec::len)
        } else {
            0
        };
        Some((status, msg, tool_count, is_alive))
    }

    /// Invokes a tool on a currently connected MCP server via JSON-RPC `tools/call`.
    pub async fn call_mcp_tool(
        &self,
        server_id: &str,
        tool_name: &str,
        arguments: Value,
    ) -> Result<Value, String> {
        let conn = self.get_active_mcp_connection(server_id).await?;
        let args = if arguments.is_null() {
            serde_json::json!({})
        } else {
            arguments
        };
        conn.request(
            "tools/call",
            Some(serde_json::json!({
                "name": tool_name,
                "arguments": args,
            })),
        )
        .await
    }

    /// Snapshots all tools from currently `Connected` (or `Healthy`) MCP servers.
    pub async fn list_connected_tool_snapshots(&self) -> Vec<McpToolInfoSnapshot> {
        let doc = self
            .load_mcp_config_async()
            .await
            .unwrap_or_else(|_| serde_json::json!({ "mcpServers": {} }));
        let server_entries = doc
            .get("mcpServers")
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default();

        let runtime = self.mcp_runtime.lock().await;
        let mut snapshots = Vec::new();
        for (server_id, (status, _)) in &runtime.statuses {
            if status != "Connected" && status != "Healthy" {
                continue;
            }
            if !runtime
                .connections
                .get(server_id)
                .is_some_and(|c| c.is_alive())
            {
                continue;
            }
            let server_name = server_entries
                .get(server_id)
                .and_then(|v| v.get("name"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .or_else(|| {
                    runtime
                        .ephemeral_servers
                        .get(server_id)
                        .and_then(|entry| entry.get("name"))
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                })
                .unwrap_or(server_id)
                .to_string();
            let Some(tools) = runtime.tools.get(server_id) else {
                continue;
            };
            for tool in tools {
                snapshots.push(McpToolInfoSnapshot {
                    qualified_name: qualify_mcp_tool_name(server_id, &tool.name),
                    server_id: server_id.clone(),
                    server_name: server_name.clone(),
                    tool_name: tool.name.clone(),
                    description: tool.description.clone(),
                    input_schema: tool.input_schema.clone(),
                    ui_resource_uri: tool.ui_resource_uri.clone(),
                });
            }
        }
        snapshots.sort_by(|a, b| {
            a.server_name
                .cmp(&b.server_name)
                .then(a.qualified_name.cmp(&b.qualified_name))
        });
        snapshots
    }

    /// Collects the chat MCP tool catalog (`ChatMcpTool` wire shape) for all connected servers.
    pub async fn collect_chat_mcp_catalog(&self) -> Vec<Value> {
        self.list_connected_tool_snapshots()
            .await
            .into_iter()
            .map(|snap| {
                serde_json::json!({
                    "name": snap.qualified_name,
                    "serverId": snap.server_id,
                    "serverName": snap.server_name,
                    "toolName": snap.tool_name,
                    "description": snap.description.unwrap_or_default(),
                })
            })
            .collect()
    }

    /// Collects `ToolExposure::Deferred` `KernelTool` wrappers for every tool of every connected MCP server.
    pub async fn collect_kernel_tools(self: &Arc<Self>) -> Vec<Arc<dyn KernelTool>> {
        self.list_connected_tool_snapshots()
            .await
            .into_iter()
            .map(|snap| {
                let tool: Arc<dyn KernelTool> = Arc::new(McpKernelTool {
                    qualified_name: snap.qualified_name,
                    server_id: snap.server_id,
                    server_name: snap.server_name,
                    raw_tool_name: snap.tool_name,
                    description: snap.description.unwrap_or_default(),
                    input_schema: snap.input_schema,
                    store: Arc::clone(self),
                });
                tool
            })
            .collect()
    }
}

fn load_mcp_config_document(path: &Path) -> Value {
    let default_doc = || serde_json::json!({ "mcpServers": {} });
    let Ok(raw) = fs::read_to_string(path) else {
        return default_doc();
    };
    let Ok(parsed) = serde_json::from_str::<Value>(&raw) else {
        return default_doc();
    };
    if parsed
        .as_object()
        .and_then(|m| m.get("mcpServers"))
        .is_some_and(Value::is_object)
    {
        parsed
    } else {
        default_doc()
    }
}

fn mcp_config_fingerprint(doc: &Value) -> String {
    let canonical = canonical_json_string(doc);
    fnv1a_64_hex(canonical.as_bytes())
}

fn validate_mcp_document(doc: &Value) -> Result<(), String> {
    let obj = doc
        .as_object()
        .ok_or_else(|| "MCP config must be a JSON object".to_string())?;
    let servers = obj
        .get("mcpServers")
        .and_then(Value::as_object)
        .ok_or_else(|| "MCP config must contain an 'mcpServers' object".to_string())?;
    for (id, entry) in servers {
        if id.trim().is_empty() {
            return Err("MCP server id cannot be empty".to_string());
        }
        if !entry.is_object() {
            return Err(format!("MCP server '{id}' configuration must be an object"));
        }
    }
    Ok(())
}

fn save_mcp_config_document(path: &Path, doc: &Value) -> Result<(), String> {
    validate_mcp_document(doc)?;
    atomic_write_json(path, doc)
}

fn probe_command_on_path(command: &str) -> (bool, Option<String>, Option<String>) {
    let trimmed = command.trim();
    if trimmed.is_empty() {
        return (false, None, None);
    }
    let path = Path::new(trimmed);
    if path.is_absolute() || trimmed.contains('/') || trimmed.contains('\\') {
        if path.is_file() {
            return (true, Some("system".to_string()), Some(display_path(path)));
        }
        return (false, None, None);
    }

    let Some(path_var) = std::env::var_os("PATH") else {
        return (false, None, None);
    };

    #[cfg(target_os = "windows")]
    let exts: Vec<String> = {
        let raw = std::env::var("PATHEXT").unwrap_or_else(|_| ".COM;.EXE;.BAT;.CMD".to_string());
        let mut list = vec![String::new()];
        for ext in raw.split(';') {
            let ext = ext.trim();
            if !ext.is_empty() {
                list.push(ext.to_ascii_lowercase());
            }
        }
        list
    };
    #[cfg(not(target_os = "windows"))]
    let exts: Vec<String> = vec![String::new()];

    for dir in std::env::split_paths(&path_var) {
        for ext in &exts {
            let candidate = if ext.is_empty() || trimmed.to_ascii_lowercase().ends_with(ext) {
                dir.join(trimmed)
            } else {
                dir.join(format!("{trimmed}{ext}"))
            };
            if candidate.is_file() {
                return (
                    true,
                    Some("system".to_string()),
                    Some(display_path(&candidate)),
                );
            }
        }
    }
    (false, None, None)
}

fn build_mcp_server_info(
    id: &str,
    entry: &Map<String, Value>,
    runtime: &McpRuntimeState,
) -> McpServerInfo {
    let name = entry
        .get("name")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(id)
        .to_string();
    let enabled = entry
        .get("enabled")
        .and_then(Value::as_bool)
        .unwrap_or(true);
    let auto_start = entry
        .get("autoStart")
        .or_else(|| entry.get("auto_start"))
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let command = entry
        .get("command")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let url = entry
        .get("url")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    let type_hint = entry
        .get("type")
        .or_else(|| entry.get("transport"))
        .and_then(Value::as_str)
        .map(|s| s.trim().to_ascii_lowercase());

    let (server_type, transport) = match type_hint.as_deref() {
        Some("sse") => ("Remote".to_string(), "sse".to_string()),
        Some("http" | "streamable-http" | "streamable_http" | "streamablehttp" | "remote") => {
            ("Remote".to_string(), "streamable-http".to_string())
        }
        Some("stdio" | "local") => ("Local".to_string(), "stdio".to_string()),
        _ => {
            if url.is_some() && command.is_none() {
                ("Remote".to_string(), "streamable-http".to_string())
            } else {
                ("Local".to_string(), "stdio".to_string())
            }
        }
    };

    let is_remote = server_type == "Remote";
    let (command_available, command_source, command_resolved_path) = if transport == "stdio" {
        if let Some(ref cmd) = command {
            let (avail, src, path) = probe_command_on_path(cmd);
            (Some(avail), src, path)
        } else {
            (None, None, None)
        }
    } else {
        (None, None, None)
    };

    let (start_supported, start_disabled_reason) = (true, None);

    let has_header_auth = entry
        .get("headers")
        .and_then(Value::as_object)
        .is_some_and(|headers| {
            headers.iter().any(|(k, v)| {
                k.eq_ignore_ascii_case("authorization")
                    && v.as_str().is_some_and(|s| !s.trim().is_empty())
            })
        });
    let oauth_enabled_flag = entry
        .get("oauthEnabled")
        .and_then(Value::as_bool)
        .or_else(|| entry.get("oauth").and_then(Value::as_bool))
        .unwrap_or_else(|| entry.get("oauth").is_some_and(Value::is_object));
    let oauth_authorized = runtime
        .oauth_sessions
        .get(id)
        .is_some_and(|s| s.status == "authorized");

    let (status, status_message) = if let Some((s, msg)) = runtime.statuses.get(id) {
        (s.clone(), msg.clone())
    } else if !enabled {
        ("Stopped".to_string(), None)
    } else if auto_start {
        ("Starting".to_string(), None)
    } else {
        ("Uninitialized".to_string(), None)
    };

    McpServerInfo {
        import_origin: entry.get("_openbitfunImport").cloned(),
        id: id.to_string(),
        name,
        status,
        status_message,
        server_type,
        transport,
        enabled,
        auto_start,
        url,
        auth_configured: is_remote.then_some(has_header_auth || oauth_authorized),
        auth_source: if is_remote {
            if has_header_auth {
                Some("headers".to_string())
            } else if oauth_authorized {
                Some("oauth".to_string())
            } else {
                None
            }
        } else {
            None
        },
        oauth_enabled: is_remote.then_some(oauth_enabled_flag),
        xaa_enabled: is_remote.then(|| entry.get("xaa").is_some_and(|v| !v.is_null())),
        command,
        command_available,
        command_source,
        command_resolved_path,
        start_supported,
        start_disabled_reason,
    }
}

fn load_cached_mcp_tools_from_entry(id: &str, entry: &Map<String, Value>) -> Vec<McpToolInfo> {
    entry
        .get("cachedTools")
        .or_else(|| entry.get("tools"))
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|item| {
                    let obj = item.as_object()?;
                    let name = obj.get("name")?.as_str()?.to_string();
                    Some(McpToolInfo {
                        name,
                        description: obj
                            .get("description")
                            .and_then(Value::as_str)
                            .map(str::to_string),
                        input_schema: obj
                            .get("inputSchema")
                            .cloned()
                            .unwrap_or_else(|| serde_json::json!({ "type": "object" })),
                        server_id: Some(id.to_string()),
                        ui_resource_uri: obj
                            .get("_meta")
                            .and_then(|m| m.get("ui"))
                            .and_then(|u| u.get("resourceUri"))
                            .and_then(Value::as_str)
                            .map(str::to_string),
                    })
                })
                .collect()
        })
        .unwrap_or_default()
}

fn load_cached_mcp_resources_from_entry(entry: &Map<String, Value>) -> Vec<McpResourceInfo> {
    entry
        .get("cachedResources")
        .or_else(|| entry.get("resources"))
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|item| serde_json::from_value::<McpResourceInfo>(item.clone()).ok())
                .collect()
        })
        .unwrap_or_default()
}

fn load_cached_mcp_prompts_from_entry(entry: &Map<String, Value>) -> Vec<McpPromptInfo> {
    entry
        .get("cachedPrompts")
        .or_else(|| entry.get("prompts"))
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|item| serde_json::from_value::<McpPromptInfo>(item.clone()).ok())
                .collect()
        })
        .unwrap_or_default()
}

fn emit_mcp_status_changed(
    events: &DaemonEventBus,
    server_id: &str,
    status: &str,
    status_message: Option<&str>,
) {
    events.emit(
        EVENT_MCP_STATUS_CHANGED,
        serde_json::json!({
            "serverId": server_id,
            "status": status,
            "statusMessage": status_message,
        }),
    );
}

fn emit_mcp_servers_changed(
    events: &DaemonEventBus,
    action: &str,
    server_id: Option<&str>,
    count: usize,
) {
    events.emit(
        EVENT_MCP_SERVERS_CHANGED,
        serde_json::json!({
            "action": action,
            "serverId": server_id,
            "count": count,
        }),
    );
}

fn build_mcp_entry_from_params(req: &Value, existing: Option<&Map<String, Value>>) -> Value {
    if let Some(cfg) = req.get("config").and_then(Value::as_object) {
        return Value::Object(cfg.clone());
    }
    let mut obj = existing.cloned().unwrap_or_default();
    let copy_keys = [
        "name",
        "type",
        "transport",
        "command",
        "args",
        "url",
        "enabled",
        "autoStart",
        "env",
        "headers",
        "workingDirectory",
        "cwd",
        "inheritParentEnvironment",
        "timeouts",
        "authToken",
        "bearerToken",
        "oauth",
        "oauthEnabled",
        "xaa",
        "cachedTools",
        "cachedResources",
        "cachedPrompts",
    ];
    for key in copy_keys {
        if let Some(val) = req.get(key) {
            obj.insert(key.to_string(), val.clone());
        }
    }
    if let Some(auto_start) = req.get("auto_start") {
        obj.insert("autoStart".to_string(), auto_start.clone());
    }
    if !obj.contains_key("enabled") {
        obj.insert("enabled".to_string(), Value::Bool(true));
    }
    if !obj.contains_key("autoStart") {
        obj.insert("autoStart".to_string(), Value::Bool(false));
    }
    Value::Object(obj)
}

// ─── Custom Agents, Subagents & Modes DTOs & Implementation ──────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CustomAgentDetail {
    pub agent_id: String,
    pub kind: String,
    pub name: String,
    pub description: String,
    pub prompt: String,
    pub tools: Vec<String>,
    pub readonly: bool,
    pub review: bool,
    pub model: String,
    pub path: String,
    pub level: String,
    pub user_context_policy: Vec<String>,
    #[serde(skip_serializing)]
    model_is_explicit: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubagentDetail {
    pub subagent_id: String,
    pub name: String,
    pub description: String,
    pub prompt: String,
    pub tools: Vec<String>,
    pub readonly: bool,
    pub review: bool,
    pub enabled: bool,
    pub model: String,
    pub path: String,
    pub level: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubagentVisibilitySummary {
    pub exposure: String,
    pub allowed_parent_agent_ids: Vec<String>,
    pub denied_parent_agent_ids: Vec<String>,
    pub show_in_global_registry: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubagentInfo {
    pub key: String,
    pub id: String,
    pub name: String,
    pub description: String,
    pub is_readonly: bool,
    pub is_review: bool,
    pub tool_count: usize,
    pub default_tools: Vec<String>,
    pub prompt_cache_scope_key: String,
    pub default_enabled: bool,
    pub effective_enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub override_state: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_reason: Option<String>,
    pub source: String,
    pub subagent_source: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_is_explicit: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub visibility: Option<SubagentVisibilitySummary>,
    #[serde(default = "default_true")]
    pub supports_follow_up: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModeInfoDto {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub manageable_subagent_count: Option<usize>,
    pub id: String,
    pub name: String,
    pub description: String,
    pub is_readonly: bool,
    pub tool_count: usize,
    pub default_tools: Vec<String>,
    pub prompt_cache_scope_key: String,
    pub config_profile_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config_profile_label: Option<String>,
    pub config_profile_member_mode_ids: Vec<String>,
    pub source: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
}

#[derive(Debug, Clone)]
struct BuiltinSubagentRegistryEntry {
    id: String,
    name: String,
    description: String,
    is_readonly: bool,
    is_review: bool,
    default_model: String,
    default_tools: Vec<String>,
    exposure: &'static str,
    allowed_parents: &'static [&'static str],
    denied_parents: &'static [&'static str],
    show_in_global_registry: bool,
}

/// Build the daemon's built-in subagent registry directly from `flint_harness::builtin_subagent_specs()`
/// so the Agents settings UI and runtime `SubagentExtension` always share a single source of truth.
fn builtin_subagent_registry_entries() -> Vec<BuiltinSubagentRegistryEntry> {
    flint_harness::builtin_subagent_specs()
        .into_iter()
        .map(|spec| {
            let mut default_tools = vec![
                "Read".to_string(),
                "Glob".to_string(),
                "Grep".to_string(),
                "Ls".to_string(),
                "FileStats".to_string(),
            ];
            if spec.enable_web {
                default_tools.extend([
                    "WebSearch".to_string(),
                    "WebFetch".to_string(),
                    "ReadPdf".to_string(),
                    "InspectImage".to_string(),
                ]);
            }
            if !spec.readonly {
                default_tools.extend([
                    "Edit".to_string(),
                    "Write".to_string(),
                    "Delete".to_string(),
                    "ExecCommand".to_string(),
                ]);
            }
            let is_review = matches!(
                spec.id.as_str(),
                "ReviewWorker" | "ReviewJudge" | "SwarmReviewer"
            );
            let (exposure, allowed_parents, denied_parents): (
                &'static str,
                &'static [&'static str],
                &'static [&'static str],
            ) = match spec.id.as_str() {
                "Explore" | "GeneralPurpose" | "ResearchSpecialist" | "Verifier" => (
                    "public",
                    &[],
                    &["SwarmPlanner"],
                ),
                "SwarmPlanner" => (
                    "public",
                    &[],
                    &["SwarmWorker", "SwarmReviewer"],
                ),
                "ReviewWorker" | "ReviewJudge" => (
                    "restricted",
                    &["Review", "review", "DeepReview", "Standard", "standard", "Autopilot", "autopilot"],
                    &[],
                ),
                "ReviewFixer" => (
                    "hidden",
                    &["Standard", "standard", "Autopilot", "autopilot", "CodeReview", "DeepReview"],
                    &[],
                ),
                "SwarmWorker" | "SwarmReviewer" => (
                    "hidden",
                    &["SwarmPlanner", "Standard", "standard", "Autopilot", "autopilot"],
                    &[],
                ),
                _ => ("public", &[], &[]),
            };
            let default_model = spec
                .preferred_model
                .unwrap_or_else(|| "inherit".to_string());
            BuiltinSubagentRegistryEntry {
                id: spec.id,
                name: spec.name,
                description: spec.description,
                is_readonly: spec.readonly,
                is_review,
                default_model,
                default_tools,
                exposure,
                allowed_parents,
                denied_parents,
                show_in_global_registry: true,
            }
        })
        .collect()
}

fn validate_agent_identifier(id: &str) -> Result<(), String> {
    let trimmed = id.trim();
    if trimmed.is_empty() {
        return Err("Id cannot be empty".to_string());
    }
    let mut chars = trimmed.chars();
    if !chars.next().is_some_and(|c| c.is_ascii_alphabetic()) {
        return Err(
            "Id must start with a letter and contain only letters, numbers, -, _".to_string(),
        );
    }
    if !chars.all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_') {
        return Err(
            "Id must start with a letter and contain only letters, numbers, -, _".to_string(),
        );
    }
    Ok(())
}

fn ensure_review_tools_readonly(agent_id: &str, tools: &[String]) -> Result<(), String> {
    let readonly: HashSet<&str> = READONLY_BUILTIN_TOOL_NAMES.iter().copied().collect();
    let writable: Vec<&str> = tools
        .iter()
        .map(String::as_str)
        .filter(|tool| !readonly.contains(*tool))
        .collect();
    if writable.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "Review Sub-Agent '{agent_id}' can only use read-only tools; remove writable tools: {}",
            writable.join(", ")
        ))
    }
}

fn default_tools_for_kind(kind: &str) -> Vec<String> {
    if kind == "mode" {
        DEFAULT_CUSTOM_MODE_TOOLS
            .iter()
            .map(|s| (*s).to_string())
            .collect()
    } else {
        DEFAULT_CUSTOM_SUBAGENT_TOOLS
            .iter()
            .map(|s| (*s).to_string())
            .collect()
    }
}

fn default_user_context_policy(kind: &str) -> Vec<String> {
    if kind == "mode" {
        vec![
            "workspace_context".to_string(),
            "workspace_instructions".to_string(),
        ]
    } else {
        vec!["workspace_context".to_string()]
    }
}

fn sanitize_user_context_policy(raw: Option<Vec<String>>, kind: &str) -> Vec<String> {
    match raw {
        Some(sections) => sections
            .into_iter()
            .filter(|s| VALID_USER_CONTEXT_SECTIONS.contains(&s.as_str()))
            .collect(),
        None => default_user_context_policy(kind),
    }
}

fn serialize_custom_agent_markdown(detail: &CustomAgentDetail) -> String {
    let mut lines = vec![
        "---".to_string(),
        format!("id: {}", detail.agent_id),
        format!("name: {}", yaml_quote(&detail.name)),
        format!("description: {}", yaml_quote(&detail.description)),
        format!("kind: {}", detail.kind),
    ];
    if !detail.tools.is_empty() {
        lines.push("tools:".to_string());
        for tool in &detail.tools {
            lines.push(format!("  - {tool}"));
        }
    }
    lines.push(format!("readonly: {}", detail.readonly));
    if detail.kind == "subagent" {
        lines.push(format!("review: {}", detail.review));
    }
    if detail.model_is_explicit || detail.kind == "mode" {
        lines.push(format!("model: {}", detail.model));
    }
    if !detail.user_context_policy.is_empty() {
        lines.push("user_context_policy:".to_string());
        for section in &detail.user_context_policy {
            lines.push(format!("  - {section}"));
        }
    }
    lines.push("---".to_string());
    lines.push(String::new());
    lines.push(detail.prompt.trim().to_string());
    lines.push(String::new());
    lines.join("\n")
}

fn parse_custom_agent_file(path: &Path, level: &str) -> Option<CustomAgentDetail> {
    let ext = path
        .extension()
        .and_then(|e| e.to_str())
        .map(|s| s.to_ascii_lowercase())?;
    let content = fs::read_to_string(path).ok()?;
    let stem = path
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or_default()
        .to_string();

    if ext == "json" {
        let parsed: Value = serde_json::from_str(&content).ok()?;
        let obj = parsed.as_object()?;
        let kind = obj
            .get("kind")
            .and_then(Value::as_str)
            .unwrap_or("subagent")
            .to_ascii_lowercase();
        let kind = if kind == "mode" { "mode" } else { "subagent" };
        if kind == "mode" && level == "project" {
            return None;
        }
        let agent_id = obj
            .get("agentId")
            .or_else(|| obj.get("id"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(&stem)
            .to_string();
        let name = obj
            .get("name")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(&agent_id)
            .to_string();
        let description = obj
            .get("description")
            .and_then(Value::as_str)
            .map(str::trim)
            .unwrap_or_default()
            .to_string();
        let prompt = obj
            .get("prompt")
            .and_then(Value::as_str)
            .map(str::trim)
            .unwrap_or_default()
            .to_string();
        let tools = obj
            .get("tools")
            .and_then(Value::as_array)
            .map(|a| {
                a.iter()
                    .filter_map(Value::as_str)
                    .map(str::to_string)
                    .collect::<Vec<_>>()
            })
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| default_tools_for_kind(kind));
        let review =
            kind == "subagent" && obj.get("review").and_then(Value::as_bool).unwrap_or(false);
        let readonly = if review {
            true
        } else {
            obj.get("readonly")
                .and_then(Value::as_bool)
                .unwrap_or(kind == "subagent")
        };
        let explicit_model = obj
            .get("model")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let model_is_explicit = explicit_model.is_some();
        let model = explicit_model.unwrap_or_else(|| {
            if kind == "mode" {
                "primary".to_string()
            } else {
                "fast".to_string()
            }
        });
        let user_context_policy = sanitize_user_context_policy(
            obj.get("userContextPolicy")
                .or_else(|| obj.get("user_context_policy"))
                .and_then(Value::as_array)
                .map(|a| {
                    a.iter()
                        .filter_map(Value::as_str)
                        .map(str::to_string)
                        .collect()
                }),
            kind,
        );
        return Some(CustomAgentDetail {
            agent_id,
            kind: kind.to_string(),
            name,
            description,
            prompt,
            tools,
            readonly,
            review,
            model,
            path: display_path(path),
            level: level.to_string(),
            user_context_policy,
            model_is_explicit,
        });
    }

    if ext != "md" {
        return None;
    }

    let fm = parse_front_matter(&content).ok()?;
    let kind_raw = fm
        .scalars
        .get("kind")
        .map(|s| s.trim().to_ascii_lowercase())
        .unwrap_or_else(|| "subagent".to_string());
    let kind = if kind_raw == "mode" {
        "mode"
    } else {
        "subagent"
    };
    if kind == "mode" && level == "project" {
        return None;
    }
    let name = fm
        .scalars
        .get("name")
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())?;
    let description = fm
        .scalars
        .get("description")
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())?;
    let agent_id = fm
        .scalars
        .get("id")
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| if !name.is_empty() { name.clone() } else { stem });
    let tools = fm
        .lists
        .get("tools")
        .cloned()
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| default_tools_for_kind(kind));
    let review = kind == "subagent"
        && fm
            .scalars
            .get("review")
            .and_then(|v| parse_yaml_bool(v))
            .unwrap_or(false);
    let readonly = if review {
        true
    } else {
        fm.scalars
            .get("readonly")
            .and_then(|v| parse_yaml_bool(v))
            .unwrap_or(kind == "subagent")
    };
    let explicit_model = fm
        .scalars
        .get("model")
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let model_is_explicit = explicit_model.is_some();
    let model = explicit_model.unwrap_or_else(|| {
        if kind == "mode" {
            "primary".to_string()
        } else {
            "fast".to_string()
        }
    });
    let user_context_policy =
        sanitize_user_context_policy(fm.lists.get("user_context_policy").cloned(), kind);

    Some(CustomAgentDetail {
        agent_id,
        kind: kind.to_string(),
        name,
        description,
        prompt: fm.body,
        tools,
        readonly,
        review,
        model,
        path: display_path(path),
        level: level.to_string(),
        user_context_policy,
        model_is_explicit,
    })
}

fn scan_custom_agents(
    store: &ExtensionsStore,
    workspace_root: Option<&Path>,
) -> Vec<CustomAgentDetail> {
    let mut dirs: Vec<(PathBuf, &str)> = vec![(store.user_agents_dir(), "user")];
    if let Some(ws) = workspace_root {
        dirs.push((ws.join(".flint").join("agents"), "project"));
        dirs.push((ws.join(".openbitfun").join("agents"), "project"));
    }

    let mut out = Vec::new();
    let mut seen_ids = HashSet::new();

    for (dir, level) in dirs {
        if !dir.is_dir() {
            continue;
        }
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        let mut files: Vec<PathBuf> = entries
            .flatten()
            .map(|e| e.path())
            .filter(|p| p.is_file())
            .collect();
        files.sort();

        for file in files {
            if let Some(detail) = parse_custom_agent_file(&file, level) {
                let id_key = detail.agent_id.to_ascii_lowercase();
                if seen_ids.insert(id_key) {
                    out.push(detail);
                }
            }
        }
    }
    out
}

fn all_existing_agent_ids(
    store: &ExtensionsStore,
    workspace_root: Option<&Path>,
) -> HashSet<String> {
    let mut ids = HashSet::new();
    ids.insert("standard".to_string());
    ids.insert("deepreview".to_string());
    ids.insert("openbitfun".to_string());
    ids.insert("memoryphase2".to_string());
    for spec in builtin_subagent_registry_entries() {
        ids.insert(spec.id.to_ascii_lowercase());
    }
    for custom in scan_custom_agents(store, workspace_root) {
        ids.insert(custom.agent_id.to_ascii_lowercase());
    }
    ids
}

fn builtin_default_visible_for_parent(
    spec: &BuiltinSubagentRegistryEntry,
    parent_agent_type: Option<&str>,
) -> bool {
    let Some(parent) = parent_agent_type else {
        return spec.show_in_global_registry;
    };
    if spec.denied_parents.contains(&parent) {
        return false;
    }
    match spec.exposure {
        "public" => true,
        "restricted" => spec.allowed_parents.contains(&parent),
        "hidden" => false,
        _ => false,
    }
}

fn builtin_manageable_for_parent(
    spec: &BuiltinSubagentRegistryEntry,
    parent_agent_type: &str,
) -> bool {
    if spec.denied_parents.contains(&parent_agent_type) {
        return false;
    }
    match spec.exposure {
        "public" => true,
        "restricted" | "hidden" => spec.allowed_parents.contains(&parent_agent_type),
        _ => false,
    }
}

async fn load_parent_subagent_overrides(
    config: &ConfigStore,
    parent_agent_type: &str,
) -> HashMap<String, String> {
    let path = format!("ai.agent_profiles.{parent_agent_type}.subagent_overrides");
    config
        .get_path(Some(&path))
        .await
        .ok()
        .and_then(|v| serde_json::from_value::<HashMap<String, String>>(v).ok())
        .unwrap_or_default()
}

async fn load_builtin_subagent_model_overrides(config: &ConfigStore) -> HashMap<String, Value> {
    config
        .get_path(Some("ai.agent_model_selections.subagents.builtin"))
        .await
        .ok()
        .and_then(|v| serde_json::from_value::<HashMap<String, Value>>(v).ok())
        .unwrap_or_default()
}

pub(crate) fn extract_model_selection_label(val: &Value) -> Option<String> {
    if let Some(s) = val.as_str() {
        return Some(s.to_string());
    }
    let obj = val.as_object()?;
    match obj.get("kind").and_then(Value::as_str) {
        Some("inherit") => Some("inherit".to_string()),
        Some("model") => obj
            .get("model_ref")
            .or_else(|| obj.get("modelRef"))
            .and_then(Value::as_str)
            .map(str::to_string),
        Some("fixed") => obj
            .get("model_id")
            .or_else(|| obj.get("modelId"))
            .and_then(Value::as_str)
            .map(str::to_string),
        _ => None,
    }
}

async fn build_subagent_list(
    store: &Arc<ExtensionsStore>,
    workspace_root: Option<&Path>,
    parent_agent_type: Option<&str>,
    include_disabled: bool,
    only_manageable: bool,
) -> Vec<SubagentInfo> {
    let overrides = match parent_agent_type {
        Some(parent) => load_parent_subagent_overrides(&store.config_store, parent).await,
        None => HashMap::new(),
    };
    let builtin_models = load_builtin_subagent_model_overrides(&store.config_store).await;

    let mut list = Vec::new();

    let builtin_entries = builtin_subagent_registry_entries();
    for spec in &builtin_entries {
        if let Some(parent) = parent_agent_type {
            if only_manageable && !builtin_manageable_for_parent(spec, parent) {
                continue;
            }
            if !only_manageable && !include_disabled && !builtin_manageable_for_parent(spec, parent)
            {
                continue;
            }
        } else if !spec.show_in_global_registry {
            continue;
        }

        let default_enabled = builtin_default_visible_for_parent(spec, parent_agent_type);
        let override_state = overrides.get(&spec.id).cloned();
        let (effective_enabled, state_reason) = match override_state.as_deref() {
            Some("enabled") => (true, "enabled_by_user_override"),
            Some("disabled") => (false, "disabled_by_user_override"),
            _ => (
                default_enabled,
                if default_enabled {
                    "builtin_default_visible"
                } else {
                    "builtin_default_hidden"
                },
            ),
        };

        if !include_disabled && !effective_enabled {
            continue;
        }

        let model_override = builtin_models
            .get(&spec.id)
            .and_then(extract_model_selection_label);
        let model_is_explicit = model_override.is_some();
        let model = model_override.unwrap_or_else(|| spec.default_model.clone());
        let tools: Vec<String> = spec.default_tools.clone();

        list.push(SubagentInfo {
            key: format!("builtin::builtin::{}", spec.id),
            id: spec.id.to_string(),
            name: spec.name.to_string(),
            description: spec.description.to_string(),
            is_readonly: spec.is_readonly,
            is_review: spec.is_review,
            tool_count: tools.len(),
            default_tools: tools,
            prompt_cache_scope_key: spec.id.to_string(),
            default_enabled,
            effective_enabled,
            override_state,
            state_reason: Some(state_reason.to_string()),
            source: "builtin".to_string(),
            subagent_source: "builtin".to_string(),
            path: None,
            model: Some(model),
            model_is_explicit: Some(model_is_explicit),
            visibility: Some(SubagentVisibilitySummary {
                exposure: spec.exposure.to_string(),
                allowed_parent_agent_ids: spec
                    .allowed_parents
                    .iter()
                    .map(|s| (*s).to_string())
                    .collect(),
                denied_parent_agent_ids: spec
                    .denied_parents
                    .iter()
                    .map(|s| (*s).to_string())
                    .collect(),
                show_in_global_registry: spec.show_in_global_registry,
            }),
            supports_follow_up: true,
        });
    }

    let custom_agents = store
        .scan_custom_agents_async(workspace_root.map(Path::to_path_buf))
        .await
        .unwrap_or_default();
    for custom in custom_agents {
        if custom.kind != "subagent" {
            continue;
        }
        let source_str = if custom.level == "project" {
            "project"
        } else {
            "user"
        };
        let override_state = overrides.get(&custom.agent_id).cloned();
        let (effective_enabled, state_reason) = match override_state.as_deref() {
            Some("enabled") => (
                true,
                if source_str == "project" {
                    "enabled_by_project_override"
                } else {
                    "enabled_by_user_override"
                },
            ),
            Some("disabled") => (
                false,
                if source_str == "project" {
                    "disabled_by_project_override"
                } else {
                    "disabled_by_user_override"
                },
            ),
            _ => (true, "custom_default_enabled"),
        };

        if !include_disabled && !effective_enabled {
            continue;
        }

        list.push(SubagentInfo {
            key: format!("{source_str}::openbitfun::{}", custom.agent_id),
            id: custom.agent_id.clone(),
            name: custom.name,
            description: custom.description,
            is_readonly: custom.readonly,
            is_review: custom.review,
            tool_count: custom.tools.len(),
            default_tools: custom.tools,
            prompt_cache_scope_key: custom.agent_id,
            default_enabled: true,
            effective_enabled,
            override_state,
            state_reason: Some(state_reason.to_string()),
            source: source_str.to_string(),
            subagent_source: source_str.to_string(),
            path: Some(custom.path),
            model: Some(custom.model),
            model_is_explicit: Some(custom.model_is_explicit),
            visibility: Some(SubagentVisibilitySummary {
                exposure: "public".to_string(),
                allowed_parent_agent_ids: Vec::new(),
                denied_parent_agent_ids: Vec::new(),
                show_in_global_registry: true,
            }),
            supports_follow_up: true,
        });
    }

    list
}

// ─── Instruction Sources DTOs & Scanner ──────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct InstructionSourceEntry {
    pub ecosystem_id: String,
    pub name: String,
    pub path: String,
    pub scope: String,
    pub path_patterns: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct InstructionSourceCatalog {
    pub schema_version: u32,
    pub entries: Vec<InstructionSourceEntry>,
    pub failed_ecosystems: Vec<String>,
}

fn extract_instruction_path_patterns(path: &Path) -> Vec<String> {
    let Ok(content) = fs::read_to_string(path) else {
        return Vec::new();
    };
    let Ok(fm) = parse_front_matter(&content) else {
        return Vec::new();
    };
    if let Some(list) = fm
        .lists
        .get("paths")
        .or_else(|| fm.lists.get("globs"))
        .or_else(|| fm.lists.get("applyTo"))
    {
        return list.clone();
    }
    if let Some(scalar) = fm
        .scalars
        .get("paths")
        .or_else(|| fm.scalars.get("globs"))
        .or_else(|| fm.scalars.get("applyTo"))
    {
        return scalar
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .collect();
    }
    Vec::new()
}

fn scan_instruction_sources(
    store: &ExtensionsStore,
    workspace_root: Option<&Path>,
) -> InstructionSourceCatalog {
    let mut entries = Vec::new();
    let mut seen_paths = HashSet::new();

    let mut push_file = |ecosystem_id: &str, name: String, path: PathBuf, scope: &str| {
        if !path.is_file() {
            return;
        }
        let canon = canonical_key(&path);
        if !seen_paths.insert(canon) {
            return;
        }
        let path_patterns = extract_instruction_path_patterns(&path);
        entries.push(InstructionSourceEntry {
            ecosystem_id: ecosystem_id.to_string(),
            name,
            path: display_path(&path),
            scope: scope.to_string(),
            path_patterns,
        });
    };

    // 1. User-level instruction sources
    push_file(
        "flint",
        "AGENTS.md".to_string(),
        store.base_dir.join("AGENTS.md"),
        "user",
    );
    if let Some(home) = store.user_home.as_ref() {
        let user_candidates: &[(&str, &str, &[&str])] = &[
            ("flint", "AGENTS.md", &[".flint", "AGENTS.md"]),
            ("openbitfun", "AGENTS.md", &[".openbitfun", "AGENTS.md"]),
            ("claude_code", "CLAUDE.md", &[".claude", "CLAUDE.md"]),
            ("codex", "AGENTS.md", &[".codex", "AGENTS.md"]),
            (
                "opencode",
                "AGENTS.md",
                &[".config", "opencode", "AGENTS.md"],
            ),
        ];
        for (eco, name, segments) in user_candidates {
            let mut p = home.clone();
            for seg in *segments {
                p.push(seg);
            }
            push_file(eco, (*name).to_string(), p, "user");
        }
    }

    // 2. Project-level instruction sources
    if let Some(ws) = workspace_root {
        let project_candidates: &[(&str, &str)] = &[
            ("agents", "AGENTS.override.md"),
            ("agents", "AGENTS.md"),
            ("claude_code", "CLAUDE.md"),
            ("claude_code", ".claude/CLAUDE.md"),
            ("claude_code", "CLAUDE.local.md"),
            ("cursor", ".cursorrules"),
            ("copilot", ".github/copilot-instructions.md"),
            ("windsurf", ".windsurfrules"),
        ];
        for (eco, rel) in project_candidates {
            let full = ws.join(rel);
            push_file(eco, (*rel).to_string(), full, "project");
        }

        // Conditional rule directories: .claude/rules/*.md and .cursor/rules/*.{md,mdc}
        let rule_dirs: &[(&str, &str, &[&str])] = &[
            ("claude_code", ".claude/rules", &["md"]),
            ("cursor", ".cursor/rules", &["mdc", "md"]),
        ];
        for (eco, rel_dir, allowed_exts) in rule_dirs {
            let dir = ws.join(rel_dir);
            if !dir.is_dir() {
                continue;
            }
            if let Ok(read) = fs::read_dir(&dir) {
                let mut paths: Vec<PathBuf> = read
                    .flatten()
                    .map(|e| e.path())
                    .filter(|p| {
                        p.is_file()
                            && p.extension().and_then(|e| e.to_str()).is_some_and(|ext| {
                                allowed_exts.iter().any(|a| a.eq_ignore_ascii_case(ext))
                            })
                    })
                    .collect();
                paths.sort();
                for file in paths {
                    let rel_name = file
                        .strip_prefix(ws)
                        .unwrap_or(&file)
                        .to_string_lossy()
                        .replace('\\', "/");
                    push_file(eco, rel_name, file, "project");
                }
            }
        }
    }

    InstructionSourceCatalog {
        schema_version: 1,
        entries,
        failed_ecosystems: Vec::new(),
    }
}

// ─── External Hooks DTOs & Implementation ────────────────────────────────────

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExternalHookSourceKey {
    pub provider_id: String,
    pub source_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExternalHookDiagnostic {
    pub severity: String,
    pub asset_kind: String,
    pub code: String,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<ExternalHookSourceKey>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExternalHookProviderIdentity {
    pub provider_id: String,
    pub ecosystem_id: String,
    pub display_name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExternalHookSource {
    pub key: ExternalHookSourceKey,
    pub ecosystem_id: String,
    pub display_name: String,
    pub source_kind: String,
    pub scope: String,
    pub location_hint: String,
    pub health: String,
    pub content_version: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub diagnostics: Vec<ExternalHookDiagnostic>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExternalHookMatcher {
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExternalHookMapping {
    pub hook_point: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExternalHookCatalogEntry {
    pub stable_key: String,
    pub source: ExternalHookSourceKey,
    pub native_event: String,
    pub matcher: ExternalHookMatcher,
    pub handler_kind: String,
    pub projection_status: String,
    pub native_activation: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mapping: Option<ExternalHookMapping>,
    pub content_version: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExternalHookCatalogSnapshot {
    pub schema_version: u32,
    pub discovery_pending: bool,
    pub providers: Vec<ExternalHookProviderIdentity>,
    pub sources: Vec<ExternalHookSource>,
    pub entries: Vec<ExternalHookCatalogEntry>,
    pub stale_provider_ids: Vec<String>,
    pub failed_provider_ids: Vec<String>,
    pub diagnostics: Vec<ExternalHookDiagnostic>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExternalHookImportHandler {
    pub stable_key: String,
    pub event: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub matcher: Option<String>,
    pub command: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub command_windows: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_seconds: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status_message: Option<String>,
    #[serde(default)]
    pub dependencies: Vec<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExternalHookSkippedSummary {
    pub reason_code: String,
    pub count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExternalHookImportPlan {
    pub schema_version: u32,
    pub source: ExternalHookSource,
    pub disposition: String,
    pub behavior_version: String,
    pub handlers: Vec<ExternalHookImportHandler>,
    pub skipped: Vec<ExternalHookSkippedSummary>,
    pub plan_fingerprint: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ImportedHookSourceSnapshot {
    pub import_id: String,
    pub source: ExternalHookSource,
    pub enabled: bool,
    pub behavior_version: String,
    pub state: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExternalHookImportSnapshot {
    pub schema_version: u32,
    pub revision: String,
    pub catalog: ExternalHookCatalogSnapshot,
    pub imports: Vec<ImportedHookSourceSnapshot>,
    pub diagnostics: Vec<ExternalHookDiagnostic>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ExternalHooksState {
    revision_seq: u64,
    imports: Vec<ImportedHookSourceSnapshot>,
}

impl Default for ExternalHooksState {
    fn default() -> Self {
        Self {
            revision_seq: 1,
            imports: Vec::new(),
        }
    }
}

impl ExternalHooksState {
    fn revision_string(&self) -> String {
        format!("rev-{}", self.revision_seq)
    }

    fn bump_revision(&mut self) {
        self.revision_seq = self.revision_seq.saturating_add(1);
    }
}

fn load_external_hooks_state(path: &Path) -> ExternalHooksState {
    fs::read_to_string(path)
        .ok()
        .and_then(|raw| serde_json::from_str::<ExternalHooksState>(&raw).ok())
        .unwrap_or_default()
}

fn save_external_hooks_state(path: &Path, state: &ExternalHooksState) -> Result<(), String> {
    let val = serde_json::to_value(state)
        .map_err(|e| format!("Failed to serialize external hooks state: {e}"))?;
    atomic_write_json(path, &val)
}

fn sanitize_bounded_string(raw: &str, max_len: usize) -> String {
    let cleaned: String = raw
        .chars()
        .filter(|&c| {
            let cp = c as u32;
            cp > 0x1f && cp != 0x7f
        })
        .take(max_len)
        .collect();
    if cleaned.is_empty() {
        "unknown".to_string()
    } else {
        cleaned
    }
}

struct DiscoveredHookFile {
    provider_id: &'static str,
    ecosystem_id: &'static str,
    provider_name: &'static str,
    source_id: String,
    display_name: String,
    source_kind: &'static str,
    scope: &'static str,
    path: PathBuf,
}

struct DiscoveredHookScan {
    catalog: ExternalHookCatalogSnapshot,
    handlers_by_source: HashMap<ExternalHookSourceKey, Vec<ExternalHookImportHandler>>,
    skipped_by_source: HashMap<ExternalHookSourceKey, Vec<ExternalHookSkippedSummary>>,
}

fn map_native_event_hook_point(event_name: &str) -> Option<&'static str> {
    match event_name {
        "PreToolUse" | "tool_before" => Some("tool_before"),
        "PostToolUse" | "tool_after" => Some("tool_after"),
        _ => None,
    }
}

fn discover_external_hooks(
    store: &ExtensionsStore,
    workspace_root: Option<&Path>,
) -> DiscoveredHookScan {
    let mut candidates = Vec::new();

    let flint_user = store.resolve_flint_user_hooks_file_for_read();
    if flint_user.is_file() {
        candidates.push(DiscoveredHookFile {
            provider_id: "flint_hooks",
            ecosystem_id: "flint",
            provider_name: "Flint Hooks",
            source_id: "user_hooks".to_string(),
            display_name: "Flint User Hooks".to_string(),
            source_kind: "hooks_file",
            scope: "user_global",
            path: flint_user,
        });
    }

    if let Some(home) = store.user_home.as_ref() {
        let claude_user = home.join(".claude").join("settings.json");
        if claude_user.is_file() {
            candidates.push(DiscoveredHookFile {
                provider_id: "claude_code_hooks",
                ecosystem_id: "claude_code",
                provider_name: "Claude Code",
                source_id: "user_settings".to_string(),
                display_name: "Claude Code User Settings".to_string(),
                source_kind: "settings",
                scope: "user_global",
                path: claude_user,
            });
        }
    }

    if let Some(ws) = workspace_root {
        let flint_proj = ws.join(".flint").join("hooks.json");
        if flint_proj.is_file() {
            candidates.push(DiscoveredHookFile {
                provider_id: "flint_hooks",
                ecosystem_id: "flint",
                provider_name: "Flint Hooks",
                source_id: "project_hooks".to_string(),
                display_name: "Flint Project Hooks".to_string(),
                source_kind: "hooks_file",
                scope: "project",
                path: flint_proj,
            });
        }

        let claude_proj = ws.join(".claude").join("settings.json");
        if claude_proj.is_file() {
            candidates.push(DiscoveredHookFile {
                provider_id: "claude_code_hooks",
                ecosystem_id: "claude_code",
                provider_name: "Claude Code",
                source_id: "project_settings".to_string(),
                display_name: "Claude Code Project Settings".to_string(),
                source_kind: "settings",
                scope: "project",
                path: claude_proj,
            });
        }

        let claude_local = ws.join(".claude").join("settings.local.json");
        if claude_local.is_file() {
            candidates.push(DiscoveredHookFile {
                provider_id: "claude_code_hooks",
                ecosystem_id: "claude_code",
                provider_name: "Claude Code",
                source_id: "workspace_local_settings".to_string(),
                display_name: "Claude Code Local Settings".to_string(),
                source_kind: "settings",
                scope: "workspace_local",
                path: claude_local,
            });
        }
    }

    let mut providers = Vec::new();
    let mut seen_providers = HashSet::new();
    let mut sources = Vec::new();
    let mut entries = Vec::new();
    let mut handlers_by_source: HashMap<ExternalHookSourceKey, Vec<ExternalHookImportHandler>> =
        HashMap::new();
    let mut skipped_by_source: HashMap<ExternalHookSourceKey, Vec<ExternalHookSkippedSummary>> =
        HashMap::new();

    for file in candidates {
        let raw_bytes = match fs::read(&file.path) {
            Ok(bytes) => bytes,
            Err(_) => continue,
        };
        let content_version = format!("v1-{}", fnv1a_64_hex(&raw_bytes));
        let key = ExternalHookSourceKey {
            provider_id: file.provider_id.to_string(),
            source_id: file.source_id.clone(),
        };

        let parsed_res = serde_json::from_slice::<Value>(&raw_bytes);
        let (health, source_diagnostics, hooks_obj) = match parsed_res {
            Ok(val) => {
                let hooks_map = val
                    .get("hooks")
                    .and_then(Value::as_object)
                    .cloned()
                    .unwrap_or_default();
                if hooks_map.is_empty() && val.get("hooks").is_none() {
                    // Settings file exists without a `hooks` section — skip silently.
                    continue;
                }
                ("available".to_string(), Vec::new(), hooks_map)
            }
            Err(err) => (
                "degraded".to_string(),
                vec![ExternalHookDiagnostic {
                    severity: "error".to_string(),
                    asset_kind: "hook".to_string(),
                    code: "invalid_json".to_string(),
                    message: sanitize_bounded_string(&format!("Invalid hook JSON: {err}"), 4096),
                    source: Some(key.clone()),
                }],
                Map::new(),
            ),
        };

        if seen_providers.insert(file.provider_id) {
            providers.push(ExternalHookProviderIdentity {
                provider_id: file.provider_id.to_string(),
                ecosystem_id: file.ecosystem_id.to_string(),
                display_name: file.provider_name.to_string(),
            });
        }

        sources.push(ExternalHookSource {
            key: key.clone(),
            ecosystem_id: file.ecosystem_id.to_string(),
            display_name: sanitize_bounded_string(&file.display_name, 512),
            source_kind: file.source_kind.to_string(),
            scope: file.scope.to_string(),
            location_hint: sanitize_bounded_string(&display_path(&file.path), 512),
            health,
            content_version: content_version.clone(),
            diagnostics: source_diagnostics,
        });

        let mut source_handlers = Vec::new();
        let mut unsupported_count: usize = 0;

        for (event_name, groups_val) in hooks_obj {
            let Some(groups) = groups_val.as_array() else {
                continue;
            };
            for (group_idx, group) in groups.iter().enumerate() {
                let Some(group_obj) = group.as_object() else {
                    continue;
                };
                let matcher_str = group_obj
                    .get("matcher")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty());

                // Support both Claude nested `{ matcher, hooks: [...] }` and flat `{ matcher, command }`
                let nested_hooks: Vec<&Map<String, Value>> = if let Some(arr) =
                    group_obj.get("hooks").and_then(Value::as_array)
                {
                    arr.iter().filter_map(Value::as_object).collect()
                } else if group_obj.get("command").is_some() || group_obj.get("type").is_some() {
                    vec![group_obj]
                } else {
                    Vec::new()
                };

                for (handler_idx, handler_obj) in nested_hooks.into_iter().enumerate() {
                    let handler_type_raw = handler_obj
                        .get("type")
                        .and_then(Value::as_str)
                        .unwrap_or("command")
                        .trim()
                        .to_ascii_lowercase();
                    let handler_kind = match handler_type_raw.as_str() {
                        "function" | "command" | "http" | "mcp_tool" | "prompt" | "agent" => {
                            handler_type_raw.as_str()
                        }
                        _ => "command",
                    };

                    let stable_raw = format!(
                        "{}:{}:{event_name}:{group_idx}:{handler_idx}",
                        key.provider_id, key.source_id
                    );
                    let stable_key = format!("hk-{}", fnv1a_64_hex(stable_raw.as_bytes()));

                    let matcher = match matcher_str {
                        Some(pattern) => ExternalHookMatcher {
                            kind: "pattern".to_string(),
                            display: Some(sanitize_bounded_string(pattern, 512)),
                        },
                        None => ExternalHookMatcher {
                            kind: "any".to_string(),
                            display: None,
                        },
                    };

                    let mapped_point = map_native_event_hook_point(&event_name);
                    let (projection_status, mapping) = match mapped_point {
                        Some(point) => (
                            "mapped".to_string(),
                            Some(ExternalHookMapping {
                                hook_point: point.to_string(),
                            }),
                        ),
                        None => ("native_only".to_string(), None),
                    };

                    entries.push(ExternalHookCatalogEntry {
                        stable_key: stable_key.clone(),
                        source: key.clone(),
                        native_event: sanitize_bounded_string(&event_name, 160),
                        matcher,
                        handler_kind: handler_kind.to_string(),
                        projection_status,
                        native_activation: "disabled".to_string(),
                        mapping,
                        content_version: content_version.clone(),
                    });

                    if handler_kind == "command" {
                        if let Some(cmd) = handler_obj
                            .get("command")
                            .and_then(Value::as_str)
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                        {
                            let timeout_seconds = handler_obj
                                .get("timeout")
                                .or_else(|| handler_obj.get("timeoutSeconds"))
                                .and_then(Value::as_u64)
                                .filter(|&n| n > 0);
                            let status_message = handler_obj
                                .get("statusMessage")
                                .and_then(Value::as_str)
                                .map(|s| sanitize_bounded_string(s, 4096));
                            let command_windows = handler_obj
                                .get("commandWindows")
                                .and_then(Value::as_str)
                                .map(|s| sanitize_bounded_string(s, 65_536));
                            source_handlers.push(ExternalHookImportHandler {
                                stable_key,
                                event: sanitize_bounded_string(&event_name, 160),
                                matcher: matcher_str.map(|m| sanitize_bounded_string(m, 512)),
                                command: sanitize_bounded_string(cmd, 65_536),
                                command_windows,
                                timeout_seconds,
                                status_message,
                                dependencies: Vec::new(),
                            });
                        } else {
                            unsupported_count += 1;
                        }
                    } else {
                        unsupported_count += 1;
                    }
                }
            }
        }

        if unsupported_count > 0 {
            skipped_by_source.insert(
                key.clone(),
                vec![ExternalHookSkippedSummary {
                    reason_code: "unsupported_handler_kind".to_string(),
                    count: unsupported_count,
                }],
            );
        }
        handlers_by_source.insert(key, source_handlers);
    }

    DiscoveredHookScan {
        catalog: ExternalHookCatalogSnapshot {
            schema_version: 1,
            discovery_pending: false,
            providers,
            sources,
            entries,
            stale_provider_ids: Vec::new(),
            failed_provider_ids: Vec::new(),
            diagnostics: Vec::new(),
        },
        handlers_by_source,
        skipped_by_source,
    }
}

fn build_hook_import_plan(
    scan: &DiscoveredHookScan,
    state: &ExternalHooksState,
    source_key: &ExternalHookSourceKey,
) -> Result<ExternalHookImportPlan, String> {
    let source = scan
        .catalog
        .sources
        .iter()
        .find(|s| &s.key == source_key)
        .cloned()
        .ok_or_else(|| {
            format!(
                "External hook source '{}:{}' was not found",
                source_key.provider_id, source_key.source_id
            )
        })?;
    let handlers = scan
        .handlers_by_source
        .get(source_key)
        .cloned()
        .unwrap_or_default();
    let skipped = scan
        .skipped_by_source
        .get(source_key)
        .cloned()
        .unwrap_or_default();
    let behavior_version = source.content_version.clone();

    let existing = state
        .imports
        .iter()
        .find(|imp| &imp.source.key == source_key);
    let disposition = if source.health == "unavailable" || handlers.is_empty() {
        "unavailable"
    } else if let Some(imp) = existing {
        if imp.behavior_version == behavior_version {
            "unchanged"
        } else {
            "update"
        }
    } else {
        "import"
    };

    let fp_seed = serde_json::json!({
        "source": source.key,
        "behaviorVersion": behavior_version,
        "handlers": handlers,
        "disposition": disposition,
    });
    let plan_fingerprint = format!(
        "plan-{}",
        fnv1a_64_hex(canonical_json_string(&fp_seed).as_bytes())
    );

    Ok(ExternalHookImportPlan {
        schema_version: 1,
        source,
        disposition: disposition.to_string(),
        behavior_version,
        handlers,
        skipped,
        plan_fingerprint,
    })
}

fn build_hook_import_snapshot(
    scan: DiscoveredHookScan,
    state: &ExternalHooksState,
) -> ExternalHookImportSnapshot {
    let source_map: HashMap<&ExternalHookSourceKey, &ExternalHookSource> =
        scan.catalog.sources.iter().map(|s| (&s.key, s)).collect();

    let imports = state
        .imports
        .iter()
        .map(|imp| {
            let mut item = imp.clone();
            if let Some(live) = source_map.get(&imp.source.key) {
                item.source = (*live).clone();
                item.state = if live.content_version == imp.behavior_version {
                    "current".to_string()
                } else {
                    "update_available".to_string()
                };
            } else {
                item.state = "source_missing".to_string();
            }
            item
        })
        .collect();

    ExternalHookImportSnapshot {
        schema_version: 1,
        revision: state.revision_string(),
        catalog: scan.catalog,
        imports,
        diagnostics: Vec::new(),
    }
}

// ─── Router Registration ─────────────────────────────────────────────────────

/// Registers all Extensions JSON-RPC commands (Skills, MCP Servers, Custom
/// Agents, Subagents, Modes/Agent Profiles, Instruction Sources, External Hooks).
pub fn register_extension_commands(router: &mut DaemonRouter, store: Arc<ExtensionsStore>) {
    register_skill_commands(router, Arc::clone(&store));
    register_mcp_commands(router, Arc::clone(&store));
    register_agent_and_subagent_commands(router, Arc::clone(&store));
    register_instruction_and_hook_commands(router, store);
}

fn register_skill_commands(router: &mut DaemonRouter, store: Arc<ExtensionsStore>) {
    // 1. get_skill_configs
    {
        let store = Arc::clone(&store);
        router.register("get_skill_configs", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let (ws_id, ws_path) = workspace_params(req);
                let workspace_root = store.resolve_workspace_root(ws_id, ws_path)?;
                let include_diagnostics =
                    param_bool(req, "includeDiagnostics", "include_diagnostics").unwrap_or(false);
                let (skills, diagnostics) = store.scan_skills_async(workspace_root).await?;
                if include_diagnostics {
                    Ok(serde_json::json!({
                        "skills": skills,
                        "diagnostics": diagnostics,
                        "importOperationsVersion": 3,
                    }))
                } else {
                    serde_json::to_value(skills)
                        .map_err(|e| format!("Failed to serialize skills: {e}"))
                }
            }
        });
    }

    // 2. get_mode_skill_configs
    {
        let store = Arc::clone(&store);
        router.register("get_mode_skill_configs", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let mode_id = param_str(req, "modeId", "mode_id")
                    .ok_or_else(|| "Missing 'modeId' parameter".to_string())?
                    .to_string();
                let (ws_id, ws_path) = workspace_params(req);
                let workspace_root = store.resolve_workspace_root(ws_id, ws_path)?;
                let include_diagnostics =
                    param_bool(req, "includeDiagnostics", "include_diagnostics").unwrap_or(false);
                let summary_mode_ids = param_string_vec(req, "summaryModeIds", "summary_mode_ids");

                let (skills, diagnostics) = store.scan_skills_async(workspace_root.clone()).await?;
                let mode_skills =
                    build_mode_skills(&store, &mode_id, &skills, workspace_root.as_deref()).await;

                if include_diagnostics {
                    let mut resp = serde_json::json!({
                        "skills": mode_skills,
                        "diagnostics": diagnostics,
                    });
                    if let Some(mut mode_ids) = summary_mode_ids {
                        if !mode_ids.contains(&mode_id) {
                            mode_ids.push(mode_id.clone());
                        }
                        let mut counts = Map::new();
                        for mid in mode_ids {
                            let ms =
                                build_mode_skills(&store, &mid, &skills, workspace_root.as_deref())
                                    .await;
                            let enabled_count = ms.iter().filter(|s| s.effective_enabled).count();
                            counts.insert(mid, Value::from(enabled_count));
                        }
                        if let Some(obj) = resp.as_object_mut() {
                            obj.insert("skillCountsVersion".to_string(), Value::from(1));
                            obj.insert("enabledSkillCounts".to_string(), Value::Object(counts));
                        }
                    }
                    Ok(resp)
                } else {
                    serde_json::to_value(mode_skills)
                        .map_err(|e| format!("Failed to serialize mode skills: {e}"))
                }
            }
        });
    }

    // 3. get_global_skill_settings
    {
        let store = Arc::clone(&store);
        router.register("get_global_skill_settings", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let (ws_id, ws_path) = workspace_params(req);
                let workspace_root = store.resolve_workspace_root(ws_id, ws_path)?;
                let user_keys = load_globally_disabled_user_skills(&store.config_store).await;
                let project_keys = match workspace_root {
                    Some(ws) => {
                        ExtensionsStore::load_project_skill_policy_async(ws)
                            .await?
                            .globally_disabled_skills
                    }
                    None => Vec::new(),
                };
                serde_json::to_value(GlobalSkillSettingsResponse {
                    globally_disabled_user_skill_keys: user_keys,
                    globally_disabled_project_skill_keys: project_keys,
                    direct_skill_management_version: 1,
                })
                .map_err(|e| format!("Failed to serialize global skill settings: {e}"))
            }
        });
    }

    // 4. set_global_skill_disabled
    {
        let store = Arc::clone(&store);
        router.register("set_global_skill_disabled", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let skill_key = param_str(req, "skillKey", "skill_key")
                    .ok_or_else(|| "Missing 'skillKey' parameter".to_string())?
                    .to_string();
                let disabled = param_bool(req, "disabled", "disabled")
                    .ok_or_else(|| "Missing 'disabled' parameter".to_string())?;
                let (ws_id, ws_path) = workspace_params(req);
                let workspace_root = store.resolve_workspace_root(ws_id, ws_path)?;

                let (skills, _) = store.scan_skills_async(workspace_root.clone()).await?;
                let known = skills
                    .iter()
                    .find(|s| s.key == skill_key)
                    .ok_or_else(|| format!("Skill '{skill_key}' was not found"))?;

                match known.level {
                    SkillLocation::User => {
                        let mut keys =
                            load_globally_disabled_user_skills(&store.config_store).await;
                        if disabled {
                            keys.push(skill_key.clone());
                        } else {
                            keys.retain(|k| k != &skill_key);
                        }
                        save_globally_disabled_user_skills(&store.config_store, keys, &events)
                            .await?;
                    }
                    SkillLocation::Project => {
                        let ws = workspace_root.clone().ok_or_else(|| {
                            "Project Skill availability requires a workspace".to_string()
                        })?;
                        let mut doc =
                            ExtensionsStore::load_project_skill_policy_async(ws.clone()).await?;
                        if disabled {
                            doc.globally_disabled_skills.push(skill_key.clone());
                            doc.globally_disabled_skills =
                                normalize_unique_list(doc.globally_disabled_skills);
                        } else {
                            doc.globally_disabled_skills.retain(|k| k != &skill_key);
                        }
                        ExtensionsStore::save_project_skill_policy_async(ws, doc).await?;
                    }
                }

                events.emit(
                    EVENT_SKILLS_CHANGED,
                    serde_json::json!({
                        "action": "set_global_disabled",
                        "skillKey": skill_key,
                        "disabled": disabled,
                    }),
                );

                let user_keys = load_globally_disabled_user_skills(&store.config_store).await;
                let project_keys = match workspace_root {
                    Some(ws) => {
                        ExtensionsStore::load_project_skill_policy_async(ws)
                            .await?
                            .globally_disabled_skills
                    }
                    None => Vec::new(),
                };
                serde_json::to_value(GlobalSkillSettingsResponse {
                    globally_disabled_user_skill_keys: user_keys,
                    globally_disabled_project_skill_keys: project_keys,
                    direct_skill_management_version: 1,
                })
                .map_err(|e| format!("Failed to serialize global skill settings: {e}"))
            }
        });
    }

    // 5. set_mode_skill_disabled
    {
        let store = Arc::clone(&store);
        router.register("set_mode_skill_disabled", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let mode_id = param_str(req, "modeId", "mode_id")
                    .ok_or_else(|| "Missing 'modeId' parameter".to_string())?
                    .to_string();
                let skill_key = param_str(req, "skillKey", "skill_key")
                    .ok_or_else(|| "Missing 'skillKey' parameter".to_string())?
                    .to_string();
                let disabled = param_bool(req, "disabled", "disabled")
                    .ok_or_else(|| "Missing 'disabled' parameter".to_string())?;
                let (ws_id, ws_path) = workspace_params(req);
                let workspace_root = store.resolve_workspace_root(ws_id, ws_path)?;

                if skill_key.starts_with("user::") {
                    let (mut disabled_set, mut enabled_set) =
                        load_mode_user_skill_overrides(&store.config_store, &mode_id).await;
                    if disabled {
                        disabled_set.insert(skill_key.clone());
                        enabled_set.remove(&skill_key);
                    } else {
                        disabled_set.remove(&skill_key);
                        enabled_set.insert(skill_key.clone());
                    }
                    let mut disabled_vec: Vec<String> = disabled_set.into_iter().collect();
                    disabled_vec.sort();
                    let mut enabled_vec: Vec<String> = enabled_set.into_iter().collect();
                    enabled_vec.sort();
                    store
                        .config_store
                        .set_path(
                            &format!("ai.agent_profiles.{mode_id}.disabled_user_skills"),
                            serde_json::json!(disabled_vec),
                            &events,
                        )
                        .await?;
                    store
                        .config_store
                        .set_path(
                            &format!("ai.agent_profiles.{mode_id}.enabled_user_skills"),
                            serde_json::json!(enabled_vec),
                            &events,
                        )
                        .await?;
                } else if skill_key.starts_with("project::") {
                    let ws = workspace_root.ok_or_else(|| {
                        "Project-level skill overrides require an open workspace".to_string()
                    })?;
                    let mut doc =
                        ExtensionsStore::load_project_skill_policy_async(ws.clone()).await?;
                    let list = doc.mode_disabled_skills.entry(mode_id.clone()).or_default();
                    if disabled {
                        list.push(skill_key.clone());
                        *list = normalize_unique_list(std::mem::take(list));
                    } else {
                        list.retain(|k| k != &skill_key);
                    }
                    ExtensionsStore::save_project_skill_policy_async(ws, doc).await?;
                } else {
                    return Err(format!("Unsupported skill key '{skill_key}'"));
                }

                events.emit(
                    EVENT_SKILLS_CHANGED,
                    serde_json::json!({
                        "action": "set_mode_disabled",
                        "modeId": mode_id,
                        "skillKey": skill_key,
                        "disabled": disabled,
                    }),
                );

                Ok(Value::String(format!(
                    "Mode '{mode_id}' skill '{skill_key}' updated successfully"
                )))
            }
        });
    }

    // 6. replace_mode_skill_selection
    {
        let store = Arc::clone(&store);
        router.register("replace_mode_skill_selection", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let mode_id = param_str(req, "modeId", "mode_id")
                    .ok_or_else(|| "Missing 'modeId' parameter".to_string())?
                    .to_string();
                let enabled_skill_keys = normalize_unique_list(
                    param_string_vec(req, "enabledSkillKeys", "enabled_skill_keys")
                        .ok_or_else(|| "Missing 'enabledSkillKeys' parameter".to_string())?,
                );
                let (ws_id, ws_path) = workspace_params(req);
                let workspace_root = store.resolve_workspace_root(ws_id, ws_path)?;

                let (all_skills, _) = store.scan_skills_async(workspace_root.clone()).await?;
                let known_keys: HashSet<&str> = all_skills.iter().map(|s| s.key.as_str()).collect();
                let unknown: Vec<&str> = enabled_skill_keys
                    .iter()
                    .map(String::as_str)
                    .filter(|k| !known_keys.contains(*k))
                    .collect();
                if !unknown.is_empty() {
                    return Err(format!(
                        "Unknown skill keys for mode '{mode_id}': {}",
                        unknown.join(", ")
                    ));
                }

                let enabled_set: HashSet<String> = enabled_skill_keys.into_iter().collect();
                let disabled_user: Vec<String> = all_skills
                    .iter()
                    .filter(|s| s.level == SkillLocation::User && !enabled_set.contains(&s.key))
                    .map(|s| s.key.clone())
                    .collect();
                let disabled_project: Vec<String> = all_skills
                    .iter()
                    .filter(|s| s.level == SkillLocation::Project && !enabled_set.contains(&s.key))
                    .map(|s| s.key.clone())
                    .collect();

                store
                    .config_store
                    .set_path(
                        &format!("ai.agent_profiles.{mode_id}.disabled_user_skills"),
                        serde_json::json!(disabled_user),
                        &events,
                    )
                    .await?;
                store
                    .config_store
                    .set_path(
                        &format!("ai.agent_profiles.{mode_id}.enabled_user_skills"),
                        serde_json::json!(Vec::<String>::new()),
                        &events,
                    )
                    .await?;

                if let Some(ws) = workspace_root {
                    let mut doc =
                        ExtensionsStore::load_project_skill_policy_async(ws.clone()).await?;
                    doc.mode_disabled_skills
                        .insert(mode_id.clone(), disabled_project);
                    ExtensionsStore::save_project_skill_policy_async(ws, doc).await?;
                }

                events.emit(
                    EVENT_SKILLS_CHANGED,
                    serde_json::json!({ "action": "replace_mode_selection", "modeId": mode_id }),
                );

                Ok(Value::String(format!(
                    "Mode '{mode_id}' skill selection updated successfully"
                )))
            }
        });
    }

    // 7. reset_mode_skill_selection
    {
        let store = Arc::clone(&store);
        router.register("reset_mode_skill_selection", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let mode_id = param_str(req, "modeId", "mode_id")
                    .ok_or_else(|| "Missing 'modeId' parameter".to_string())?
                    .to_string();
                let (ws_id, ws_path) = workspace_params(req);
                let workspace_root = store.resolve_workspace_root(ws_id, ws_path)?;

                let _ = store
                    .config_store
                    .reset_path(
                        Some(&format!("ai.agent_profiles.{mode_id}.disabled_user_skills")),
                        &events,
                    )
                    .await;
                let _ = store
                    .config_store
                    .reset_path(
                        Some(&format!("ai.agent_profiles.{mode_id}.enabled_user_skills")),
                        &events,
                    )
                    .await;

                if let Some(ws) = workspace_root {
                    let mut doc =
                        ExtensionsStore::load_project_skill_policy_async(ws.clone()).await?;
                    doc.mode_disabled_skills.remove(&mode_id);
                    ExtensionsStore::save_project_skill_policy_async(ws, doc).await?;
                }

                events.emit(
                    EVENT_SKILLS_CHANGED,
                    serde_json::json!({ "action": "reset_mode_selection", "modeId": mode_id }),
                );

                Ok(Value::String(format!(
                    "Mode '{mode_id}' skill selection reset successfully"
                )))
            }
        });
    }

    // 8. validate_skill_path
    {
        let store = Arc::clone(&store);
        router.register("validate_skill_path", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let path = param_str(req, "path", "path")
                    .ok_or_else(|| "Missing 'path' parameter".to_string())?;
                let source_key = param_str(req, "sourceKey", "source_key");
                let (ws_id, ws_path) = workspace_params(req);
                let workspace_root = store.resolve_workspace_root(ws_id, ws_path)?;

                let path_owned = path.to_string();
                let mut result = tokio::task::spawn_blocking(move || validate_skill_directory(&path_owned))
                    .await
                    .map_err(|e| format!("Skill validation task failed: {e}"))?;
                if let Some(sk) = source_key {
                    let (skills, _) = store.scan_skills_async(workspace_root).await?;
                    let found = skills.into_iter().find(|s| s.key == sk).ok_or_else(|| {
                        "skill_import_stale: External Skill source changed; refresh before importing"
                            .to_string()
                    })?;
                    if canonical_key(Path::new(&found.path)) != canonical_key(Path::new(path)) {
                        return Err(
                            "External Skill path does not match the selected source".to_string()
                        );
                    }
                    let path_for_hash = PathBuf::from(path);
                    let (file_count, fingerprint) =
                        tokio::task::spawn_blocking(move || count_and_hash_dir(&path_for_hash))
                            .await
                            .map_err(|e| format!("Skill hash task failed: {e}"))??;
                    result.import_preview = Some(SkillImportPreview {
                        fingerprint,
                        file_count,
                        name: found.name.clone(),
                        description: found.description.clone(),
                    });
                    result.valid = true;
                    result.name = Some(found.name);
                    result.description = Some(found.description);
                    result.error = None;
                }

                serde_json::to_value(result)
                    .map_err(|e| format!("Failed to serialize validation result: {e}"))
            }
        });
    }

    // 9. add_skill
    {
        let store = Arc::clone(&store);
        router.register("add_skill", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let (name, target, level, imported) = tokio::task::spawn_blocking(move || {
                    let req = unwrap_request(&params);
                    let source = Path::new(
                        param_str(req, "sourcePath", "source_path")
                            .ok_or("Missing 'sourcePath' parameter")?,
                    );
                    let level = match param_str(req, "level", "level").unwrap_or("user") {
                        "user" => SkillLocation::User,
                        "project" => SkillLocation::Project,
                        _ => return Err("Invalid Skill target scope".to_string()),
                    };
                    // Malformed review fields must never downgrade the request to a folder add.
                    let optional = |camel: &str, snake: &str| {
                        req.get(camel)
                            .or_else(|| req.get(snake))
                            .filter(|v| !v.is_null())
                            .map(|v| {
                                v.as_str()
                                    .filter(|s| !s.trim().is_empty())
                                    .ok_or_else(|| format!("Invalid {camel}"))
                            })
                            .transpose()
                    };
                    let source_key = optional("sourceKey", "source_key")?;
                    let alias = optional("targetName", "target_name")?;
                    let expected =
                        optional("expectedSourceFingerprint", "expected_source_fingerprint")?;
                    if source_key.is_none() && (alias.is_some() || expected.is_some()) {
                        return Err(
                            "Reviewed or renamed Skill imports require their source identity"
                                .into(),
                        );
                    }
                    let (ws_id, ws_path) = workspace_params(req);
                    let ws = store.resolve_workspace_root(ws_id, ws_path)?;
                    let dir_name = alias
                        .or_else(|| source.file_name()?.to_str())
                        .ok_or("Unable to get folder name")?;
                    crate::skill_market_bridge::validate_slug(dir_name)
                        .map_err(|_| format!("Invalid skill folder name '{dir_name}'"))?;
                    let source = fs::canonicalize(source)
                        .map_err(|e| format!("Invalid Skill source: {e}"))?;
                    let reviewed = if let Some(key) = source_key {
                        let info = scan_skills(&store, ws.as_deref())
                            .0
                            .into_iter()
                            .find(|s| s.key == key && !s.is_builtin && s.source_id != "openbitfun")
                            .ok_or(STALE_SKILL_IMPORT)?;
                        if fs::canonicalize(&info.path).map_err(|_| STALE_SKILL_IMPORT)? != source {
                            return Err(
                                "External Skill path does not match the selected source".into()
                            );
                        }
                        Some(info)
                    } else {
                        None
                    };
                    let base = match level {
                        SkillLocation::User => store.base_dir(),
                        SkillLocation::Project => ws
                            .as_deref()
                            .ok_or("No workspace open, cannot add project-level Skill")?,
                    };
                    let (name, target) =
                        stage_added_skill(base, level, dir_name, &source, reviewed, expected)?;
                    Ok::<_, String>((name, target, level.as_str(), source_key.is_some()))
                })
                .await
                .map_err(|e| format!("Skill add task failed: {e}"))??;

                events.emit(
                    EVENT_SKILLS_CHANGED,
                    serde_json::json!({
                        "action": if imported { "import" } else { "add" },
                        "name": name, "level": level, "path": display_path(&target),
                    }),
                );
                Ok(Value::String(if imported {
                    "External Skill imported successfully".into()
                } else {
                    format!("Skill '{name}' added successfully")
                }))
            }
        });
    }

    // 10. delete_skill
    {
        let store = Arc::clone(&store);
        router.register("delete_skill", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let skill_key = param_str(req, "skillKey", "skill_key")
                    .ok_or_else(|| "Missing 'skillKey' parameter".to_string())?;
                let expected_import_id = req
                    .get("expectedImportId")
                    .or_else(|| req.get("expected_import_id"))
                    .filter(|value| !value.is_null())
                    .map(|value| {
                        value
                            .as_str()
                            .filter(|s| !s.trim().is_empty())
                            .ok_or("Invalid expectedImportId")
                    })
                    .transpose()?;
                let (ws_id, ws_path) = workspace_params(req);
                let workspace_root = store.resolve_workspace_root(ws_id, ws_path)?;

                let (skills, _) = store.scan_skills_async(workspace_root).await?;
                let skill = skills
                    .into_iter()
                    .find(|s| s.key == skill_key)
                    .ok_or_else(|| format!("Skill '{skill_key}' not found"))?;
                let expected_import_id = expected_import_id.map(str::to_owned);
                let skill = tokio::task::spawn_blocking(move || {
                    remove_recorded_skill(&skill, expected_import_id.as_deref())?;
                    Ok::<_, String>(skill)
                })
                .await
                .map_err(|e| format!("Skill delete task failed: {e}"))??;

                events.emit(
                    EVENT_SKILLS_CHANGED,
                    serde_json::json!({
                        "action": "delete",
                        "skillKey": skill_key,
                        "name": skill.name,
                    }),
                );

                Ok(Value::String(format!(
                    "Skill '{}' deleted successfully",
                    skill.name
                )))
            }
        });
    }

    // 11. get_skill (single skill detail lookup by key or name)
    {
        let store = Arc::clone(&store);
        router.register("get_skill", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let skill_key = param_str(req, "skillKey", "skill_key")
                    .or_else(|| param_str(req, "key", "name"))
                    .ok_or_else(|| "Missing 'skillKey' parameter".to_string())?;
                let (ws_id, ws_path) = workspace_params(req);
                let workspace_root = store.resolve_workspace_root(ws_id, ws_path)?;

                let (skills, _) = store.scan_skills_async(workspace_root).await?;
                let skill = skills
                    .into_iter()
                    .find(|s| s.key == skill_key || s.name.eq_ignore_ascii_case(skill_key))
                    .ok_or_else(|| format!("Skill '{skill_key}' not found"))?;
                let skill_md = Path::new(&skill.path).join("SKILL.md");
                let content = tokio::task::spawn_blocking(move || {
                    fs::read_to_string(skill_md).unwrap_or_default()
                })
                .await
                .unwrap_or_default();
                let mut val = serde_json::to_value(skill)
                    .map_err(|e| format!("Failed to serialize skill: {e}"))?;
                if let Some(obj) = val.as_object_mut() {
                    obj.insert("content".to_string(), Value::String(content));
                }
                Ok(val)
            }
        });
    }

    // 12. list_skill_market, search_skill_market, get_skill_market_categories & get_skill_market_detail
    {
        let store = Arc::clone(&store);
        router.register("list_skill_market", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let query = param_str(req, "query", "query").map(str::to_string);
                let limit = req
                    .get("limit")
                    .and_then(Value::as_u64)
                    .and_then(|v| u32::try_from(v).ok());
                let include_diagnostics =
                    param_bool(req, "includeDiagnostics", "include_diagnostics").unwrap_or(false);
                let source_id = param_str(req, "sourceId", "source_id").map(str::to_string);
                let filter = crate::skill_market_bridge::SkillMarketFilter {
                    category: param_str(req, "category", "category").map(str::to_string),
                    sort: param_str(req, "sort", "sort").map(str::to_string),
                    tag: param_str(req, "tag", "tag").map(str::to_string),
                    featured: param_bool(req, "featured", "featured"),
                    page: req
                        .get("page")
                        .and_then(Value::as_u64)
                        .and_then(|v| u32::try_from(v).ok()),
                };
                crate::skill_market_bridge::list_skill_market_filtered(
                    &store.config_store,
                    query.as_deref(),
                    limit,
                    include_diagnostics,
                    source_id.as_deref(),
                    &filter,
                )
                .await
            }
        });
    }
    {
        let store = Arc::clone(&store);
        router.register("search_skill_market", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let query = param_str_raw(req, "query", "query")
                    .unwrap_or_default()
                    .to_string();
                let limit = req
                    .get("limit")
                    .and_then(Value::as_u64)
                    .and_then(|v| u32::try_from(v).ok());
                let include_diagnostics =
                    param_bool(req, "includeDiagnostics", "include_diagnostics").unwrap_or(false);
                let source_id = param_str(req, "sourceId", "source_id").map(str::to_string);
                let filter = crate::skill_market_bridge::SkillMarketFilter {
                    category: param_str(req, "category", "category").map(str::to_string),
                    sort: param_str(req, "sort", "sort").map(str::to_string),
                    tag: param_str(req, "tag", "tag").map(str::to_string),
                    featured: param_bool(req, "featured", "featured"),
                    page: req
                        .get("page")
                        .and_then(Value::as_u64)
                        .and_then(|v| u32::try_from(v).ok()),
                };
                crate::skill_market_bridge::search_skill_market_filtered(
                    &store.config_store,
                    &query,
                    limit,
                    include_diagnostics,
                    source_id.as_deref(),
                    &filter,
                )
                .await
            }
        });
    }
    {
        let store = Arc::clone(&store);
        router.register("get_skill_market_categories", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let source_id = param_str(req, "sourceId", "source_id").map(str::to_string);
                crate::skill_market_bridge::get_skill_market_categories(
                    &store.config_store,
                    source_id.as_deref(),
                )
                .await
            }
        });
    }
    {
        let store = Arc::clone(&store);
        router.register("get_skill_market_collections", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let source_id = param_str(req, "sourceId", "source_id").map(str::to_string);
                crate::skill_market_bridge::get_skill_market_collections(
                    &store.config_store,
                    source_id.as_deref(),
                )
                .await
            }
        });
    }
    {
        let store = Arc::clone(&store);
        router.register("get_skill_market_detail", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let install_id = param_str(req, "installId", "install_id")
                    .ok_or_else(|| "Missing installId".to_string())?
                    .to_string();
                crate::skill_market_bridge::get_skill_market_detail(
                    &store.config_store,
                    &install_id,
                )
                .await
            }
        });
    }

    // 13. localize_skills_metadata (local passthrough fallback)
    router.register("localize_skills_metadata", |params, _events| async move {
        let req = unwrap_request(&params);
        let locale = param_str(req, "targetLocale", "target_locale")
            .unwrap_or("en-US")
            .to_string();
        let items: Vec<Value> = req
            .get("skills")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(|item| {
                        let obj = item.as_object()?;
                        let identity = obj.get("identity")?.as_str()?.trim();
                        let name = obj.get("name")?.as_str()?.trim();
                        if identity.is_empty() || name.is_empty() {
                            return None;
                        }
                        let desc = obj
                            .get("description")
                            .and_then(Value::as_str)
                            .unwrap_or_default()
                            .trim();
                        Some(serde_json::json!({
                            "identity": identity,
                            "displayName": name,
                            "summary": desc,
                            "category": "general",
                        }))
                    })
                    .collect()
            })
            .unwrap_or_default();
        Ok(serde_json::json!({
            "items": items,
            "locale": locale,
        }))
    });
}

fn register_mcp_commands(router: &mut DaemonRouter, store: Arc<ExtensionsStore>) {
    // 1. initialize_mcp_servers
    {
        let store = Arc::clone(&store);
        router.register("initialize_mcp_servers", move |_params, events| {
            let store = Arc::clone(&store);
            async move {
                store
                    .initialize_mcp_servers_internal(false, &events)
                    .await?;
                Ok(Value::Null)
            }
        });
    }

    // 2. initialize_mcp_servers_non_destructive
    {
        let store = Arc::clone(&store);
        router.register(
            "initialize_mcp_servers_non_destructive",
            move |_params, events| {
                let store = Arc::clone(&store);
                async move {
                    store.initialize_mcp_servers_internal(true, &events).await?;
                    Ok(Value::Null)
                }
            },
        );
    }

    // 3. get_mcp_servers
    {
        let store = Arc::clone(&store);
        router.register("get_mcp_servers", move |_params, _events| {
            let store = Arc::clone(&store);
            async move {
                let doc = store.load_mcp_config_async().await?;
                let servers = doc
                    .get("mcpServers")
                    .and_then(Value::as_object)
                    .cloned()
                    .unwrap_or_default();
                let runtime = store.mcp_runtime.lock().await;
                let mut ids: Vec<&String> = servers.keys().collect();
                ids.sort();
                let mut infos = Vec::with_capacity(ids.len());
                for id in ids {
                    if let Some(entry) = servers.get(id).and_then(Value::as_object) {
                        infos.push(build_mcp_server_info(id, entry, &runtime));
                    }
                }
                serde_json::to_value(infos)
                    .map_err(|e| format!("Failed to serialize MCP servers: {e}"))
            }
        });
    }

    // 4. get_mcp_server
    {
        let store = Arc::clone(&store);
        router.register("get_mcp_server", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let server_id = param_str(req, "serverId", "server_id")
                    .or_else(|| param_str(req, "id", "id"))
                    .ok_or_else(|| "Missing 'serverId' parameter".to_string())?;
                let doc = store.load_mcp_config_async().await?;
                let entry = doc
                    .get("mcpServers")
                    .and_then(|s| s.get(server_id))
                    .and_then(Value::as_object)
                    .ok_or_else(|| format!("MCP server '{server_id}' not found"))?;
                let runtime = store.mcp_runtime.lock().await;
                let info = build_mcp_server_info(server_id, entry, &runtime);
                serde_json::to_value(info)
                    .map_err(|e| format!("Failed to serialize MCP server: {e}"))
            }
        });
    }

    // 5. add_mcp_server
    {
        let store = Arc::clone(&store);
        router.register("add_mcp_server", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let server_id = param_str(req, "serverId", "server_id")
                    .or_else(|| param_str(req, "id", "id"))
                    .ok_or_else(|| "Missing 'serverId' or 'id' parameter".to_string())?
                    .to_string();
                let mut doc = store.load_mcp_config_async().await?;
                let servers = doc
                    .as_object_mut()
                    .and_then(|m| m.get_mut("mcpServers"))
                    .and_then(Value::as_object_mut)
                    .ok_or_else(|| "Invalid MCP config store".to_string())?;
                if servers.contains_key(&server_id) {
                    return Err(format!("MCP server '{server_id}' already exists"));
                }
                let entry_val = build_mcp_entry_from_params(req, None);
                servers.insert(server_id.clone(), entry_val);
                let count = servers.len();
                store.save_mcp_config_async(doc.clone()).await?;

                let entry_obj = doc["mcpServers"][&server_id]
                    .as_object()
                    .expect("inserted server entry is an object");
                let runtime = store.mcp_runtime.lock().await;
                let info = build_mcp_server_info(&server_id, entry_obj, &runtime);
                drop(runtime);

                emit_mcp_servers_changed(&events, "add", Some(&server_id), count);
                emit_mcp_status_changed(
                    &events,
                    &server_id,
                    &info.status,
                    info.status_message.as_deref(),
                );
                serde_json::to_value(info)
                    .map_err(|e| format!("Failed to serialize MCP server: {e}"))
            }
        });
    }

    // 6. update_mcp_server
    {
        let store = Arc::clone(&store);
        router.register("update_mcp_server", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let server_id = param_str(req, "serverId", "server_id")
                    .or_else(|| param_str(req, "id", "id"))
                    .ok_or_else(|| "Missing 'serverId' or 'id' parameter".to_string())?
                    .to_string();
                let mut doc = store.load_mcp_config_async().await?;
                let servers = doc
                    .as_object_mut()
                    .and_then(|m| m.get_mut("mcpServers"))
                    .and_then(Value::as_object_mut)
                    .ok_or_else(|| "Invalid MCP config store".to_string())?;
                let existing = servers
                    .get(&server_id)
                    .and_then(Value::as_object)
                    .ok_or_else(|| format!("MCP server '{server_id}' not found"))?;
                let updated_val = build_mcp_entry_from_params(req, Some(existing));
                servers.insert(server_id.clone(), updated_val);
                let count = servers.len();
                store.save_mcp_config_async(doc.clone()).await?;

                let entry_obj = doc["mcpServers"][&server_id]
                    .as_object()
                    .expect("updated server entry is an object");
                let runtime = store.mcp_runtime.lock().await;
                let info = build_mcp_server_info(&server_id, entry_obj, &runtime);
                drop(runtime);

                emit_mcp_servers_changed(&events, "update", Some(&server_id), count);
                serde_json::to_value(info)
                    .map_err(|e| format!("Failed to serialize MCP server: {e}"))
            }
        });
    }

    // 7. toggle_mcp_server
    {
        let store = Arc::clone(&store);
        router.register("toggle_mcp_server", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let server_id = param_str(req, "serverId", "server_id")
                    .or_else(|| param_str(req, "id", "id"))
                    .ok_or_else(|| "Missing 'serverId' or 'id' parameter".to_string())?
                    .to_string();
                let requested_enabled = param_bool(req, "enabled", "enabled");

                let mut doc = store.load_mcp_config_async().await?;
                let servers = doc
                    .as_object_mut()
                    .and_then(|m| m.get_mut("mcpServers"))
                    .and_then(Value::as_object_mut)
                    .ok_or_else(|| "Invalid MCP config store".to_string())?;
                let entry = servers
                    .get_mut(&server_id)
                    .and_then(Value::as_object_mut)
                    .ok_or_else(|| format!("MCP server '{server_id}' not found"))?;
                let current_enabled = entry
                    .get("enabled")
                    .and_then(Value::as_bool)
                    .unwrap_or(true);
                let next_enabled = requested_enabled.unwrap_or(!current_enabled);
                entry.insert("enabled".to_string(), Value::Bool(next_enabled));
                let count = servers.len();
                store.save_mcp_config_async(doc.clone()).await?;

                let old_conn = if next_enabled {
                    let mut runtime = store.mcp_runtime.lock().await;
                    runtime
                        .statuses
                        .insert(server_id.clone(), ("Uninitialized".to_string(), None));
                    None
                } else {
                    let mut runtime = store.mcp_runtime.lock().await;
                    let next_gen = runtime
                        .generations
                        .get(&server_id)
                        .copied()
                        .unwrap_or(0)
                        .wrapping_add(1);
                    runtime.generations.insert(server_id.clone(), next_gen);
                    runtime
                        .statuses
                        .insert(server_id.clone(), ("Stopped".to_string(), None));
                    runtime.tools.remove(&server_id);
                    runtime.resources.remove(&server_id);
                    runtime.prompts.remove(&server_id);
                    runtime.connections.remove(&server_id)
                };
                if let Some(conn) = old_conn {
                    conn.close().await;
                }
                let runtime = store.mcp_runtime.lock().await;
                let entry_obj = doc["mcpServers"][&server_id]
                    .as_object()
                    .expect("toggled server entry is an object");
                let info = build_mcp_server_info(&server_id, entry_obj, &runtime);
                drop(runtime);

                emit_mcp_servers_changed(&events, "toggle", Some(&server_id), count);
                emit_mcp_status_changed(
                    &events,
                    &server_id,
                    &info.status,
                    info.status_message.as_deref(),
                );
                serde_json::to_value(info)
                    .map_err(|e| format!("Failed to serialize MCP server: {e}"))
            }
        });
    }

    // 8. delete_mcp_server
    {
        let store = Arc::clone(&store);
        router.register("delete_mcp_server", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let server_id = param_str(req, "serverId", "server_id")
                    .or_else(|| param_str(req, "id", "id"))
                    .ok_or_else(|| "Missing 'serverId' parameter".to_string())?
                    .to_string();
                let mut doc = store.load_mcp_config_async().await?;
                let servers = doc
                    .as_object_mut()
                    .and_then(|m| m.get_mut("mcpServers"))
                    .and_then(Value::as_object_mut)
                    .ok_or_else(|| "Invalid MCP config store".to_string())?;
                if servers.remove(&server_id).is_none() {
                    return Err(format!("MCP server '{server_id}' not found"));
                }
                let count = servers.len();
                store.save_mcp_config_async(doc.clone()).await?;

                let old_conn = {
                    let mut runtime = store.mcp_runtime.lock().await;
                    let next_gen = runtime
                        .generations
                        .get(&server_id)
                        .copied()
                        .unwrap_or(0)
                        .wrapping_add(1);
                    runtime.generations.insert(server_id.clone(), next_gen);
                    runtime.statuses.remove(&server_id);
                    runtime.tools.remove(&server_id);
                    runtime.resources.remove(&server_id);
                    runtime.prompts.remove(&server_id);
                    runtime.oauth_sessions.remove(&server_id);
                    runtime.connections.remove(&server_id)
                };
                if let Some(conn) = old_conn {
                    conn.close().await;
                }

                emit_mcp_status_changed(&events, &server_id, "Stopped", None);
                emit_mcp_servers_changed(&events, "delete", Some(&server_id), count);
                Ok(Value::Null)
            }
        });
    }

    // 9. start_mcp_server
    {
        let store = Arc::clone(&store);
        router.register("start_mcp_server", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let server_id = param_str(req, "serverId", "server_id")
                    .ok_or_else(|| "Missing 'serverId' parameter".to_string())?
                    .to_string();
                let doc = store.load_mcp_config_async().await?;
                let entry = doc
                    .get("mcpServers")
                    .and_then(|s| s.get(&server_id))
                    .and_then(Value::as_object)
                    .ok_or_else(|| format!("MCP server '{server_id}' not found"))?;
                let info = {
                    let runtime = store.mcp_runtime.lock().await;
                    build_mcp_server_info(&server_id, entry, &runtime)
                };
                if !info.start_supported {
                    let reason = info
                        .start_disabled_reason
                        .unwrap_or_else(|| "Server transport not supported".to_string());
                    let mut runtime = store.mcp_runtime.lock().await;
                    runtime.statuses.insert(
                        server_id.clone(),
                        ("Failed".to_string(), Some(reason.clone())),
                    );
                    drop(runtime);
                    emit_mcp_status_changed(&events, &server_id, "Failed", Some(&reason));
                    return Err(reason);
                }
                store
                    .connect_mcp_server_internal(&server_id, entry, &events)
                    .await?;
                Ok(Value::Null)
            }
        });
    }

    // 10. stop_mcp_server
    {
        let store = Arc::clone(&store);
        router.register("stop_mcp_server", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let server_id = param_str(req, "serverId", "server_id")
                    .ok_or_else(|| "Missing 'serverId' parameter".to_string())?
                    .to_string();
                let doc = store.load_mcp_config_async().await?;
                if doc
                    .get("mcpServers")
                    .and_then(|s| s.get(&server_id))
                    .is_none()
                {
                    return Err(format!("MCP server '{server_id}' not found"));
                }
                store.stop_mcp_server_internal(&server_id).await;
                emit_mcp_status_changed(&events, &server_id, "Stopped", None);
                Ok(Value::Null)
            }
        });
    }

    // 11. restart_mcp_server
    {
        let store = Arc::clone(&store);
        router.register("restart_mcp_server", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let server_id = param_str(req, "serverId", "server_id")
                    .ok_or_else(|| "Missing 'serverId' parameter".to_string())?
                    .to_string();
                let doc = store.load_mcp_config_async().await?;
                let entry = doc
                    .get("mcpServers")
                    .and_then(|s| s.get(&server_id))
                    .and_then(Value::as_object)
                    .ok_or_else(|| format!("MCP server '{server_id}' not found"))?;
                let info = {
                    let runtime = store.mcp_runtime.lock().await;
                    build_mcp_server_info(&server_id, entry, &runtime)
                };
                if !info.start_supported {
                    let reason = info
                        .start_disabled_reason
                        .unwrap_or_else(|| "Server transport not supported".to_string());
                    let mut runtime = store.mcp_runtime.lock().await;
                    runtime.statuses.insert(
                        server_id.clone(),
                        ("Failed".to_string(), Some(reason.clone())),
                    );
                    drop(runtime);
                    emit_mcp_status_changed(&events, &server_id, "Failed", Some(&reason));
                    return Err(reason);
                }
                store.stop_mcp_server_internal(&server_id).await;
                store
                    .connect_mcp_server_internal(&server_id, entry, &events)
                    .await?;
                Ok(Value::Null)
            }
        });
    }

    // 12. get_mcp_server_status
    {
        let store = Arc::clone(&store);
        router.register("get_mcp_server_status", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let server_id = param_str(req, "serverId", "server_id")
                    .ok_or_else(|| "Missing 'serverId' parameter".to_string())?;
                let doc = store.load_mcp_config_async().await?;
                let entry = doc
                    .get("mcpServers")
                    .and_then(|s| s.get(server_id))
                    .and_then(Value::as_object)
                    .ok_or_else(|| format!("MCP server '{server_id}' not found"))?;
                let runtime = store.mcp_runtime.lock().await;
                let info = build_mcp_server_info(server_id, entry, &runtime);
                Ok(Value::String(info.status))
            }
        });
    }

    // 13. load_mcp_json_config
    {
        let store = Arc::clone(&store);
        router.register("load_mcp_json_config", move |_params, _events| {
            let store = Arc::clone(&store);
            async move {
                let doc = store.load_mcp_config_async().await?;
                let fingerprint = mcp_config_fingerprint(&doc);
                let json_config = serde_json::to_string_pretty(&doc)
                    .map_err(|e| format!("Failed to serialize MCP config: {e}"))?;
                Ok(serde_json::json!({
                    "jsonConfig": json_config,
                    "fingerprint": fingerprint,
                }))
            }
        });
    }

    // 14. save_mcp_json_config
    {
        let store = Arc::clone(&store);
        router.register("save_mcp_json_config", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let json_config = param_str_raw(req, "jsonConfig", "json_config")
                    .ok_or_else(|| "Missing 'jsonConfig' parameter".to_string())?;
                let expected_fp = param_str(req, "expectedFingerprint", "expected_fingerprint");

                let current = store.load_mcp_config_async().await?;
                if let Some(expected) = expected_fp {
                    let actual = mcp_config_fingerprint(&current);
                    if actual != expected {
                        return Err("MCP configuration changed; reload before saving".to_string());
                    }
                }

                let parsed: Value = serde_json::from_str(json_config)
                    .map_err(|e| format!("JSON parsing failed: {e}. Please check JSON format"))?;
                validate_mcp_document(&parsed)?;
                store.save_mcp_config_async(parsed.clone()).await?;

                let new_servers = parsed
                    .get("mcpServers")
                    .and_then(Value::as_object)
                    .cloned()
                    .unwrap_or_default();
                let removed_conns = {
                    let mut runtime = store.mcp_runtime.lock().await;
                    let removed_ids: Vec<String> = runtime
                        .connections
                        .keys()
                        .filter(|id| {
                            !new_servers.contains_key(*id)
                                && !runtime.ephemeral_servers.contains_key(*id)
                        })
                        .cloned()
                        .collect();
                    let mut conns = Vec::new();
                    for id in removed_ids {
                        let next_gen = runtime
                            .generations
                            .get(&id)
                            .copied()
                            .unwrap_or(0)
                            .wrapping_add(1);
                        runtime.generations.insert(id.clone(), next_gen);
                        if let Some(c) = runtime.connections.remove(&id) {
                            conns.push(c);
                        }
                    }
                    let ephemeral_ids: HashSet<String> =
                        runtime.ephemeral_servers.keys().cloned().collect();
                    runtime
                        .statuses
                        .retain(|id, _| new_servers.contains_key(id) || ephemeral_ids.contains(id));
                    runtime
                        .tools
                        .retain(|id, _| new_servers.contains_key(id) || ephemeral_ids.contains(id));
                    runtime
                        .resources
                        .retain(|id, _| new_servers.contains_key(id) || ephemeral_ids.contains(id));
                    runtime
                        .prompts
                        .retain(|id, _| new_servers.contains_key(id) || ephemeral_ids.contains(id));
                    conns
                };
                for conn in removed_conns {
                    conn.close().await;
                }

                emit_mcp_servers_changed(&events, "save_json", None, new_servers.len());
                Ok(Value::Null)
            }
        });
    }

    // 15. list_mcp_tools
    {
        let store = Arc::clone(&store);
        router.register("list_mcp_tools", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let server_id = param_str(req, "serverId", "server_id");
                let refresh = param_bool(req, "refresh", "refresh").unwrap_or(false);
                let doc = store.load_mcp_config_async().await?;
                let servers = doc
                    .get("mcpServers")
                    .and_then(Value::as_object)
                    .cloned()
                    .unwrap_or_default();

                if let Some(id) = server_id {
                    let entry = servers
                        .get(id)
                        .and_then(Value::as_object)
                        .ok_or_else(|| format!("MCP server '{id}' not found"))?;
                    if refresh {
                        let conn = store.get_active_mcp_connection(id).await?;
                        let fetched = conn.fetch_tools(id).await?;
                        let mut runtime = store.mcp_runtime.lock().await;
                        runtime.tools.insert(id.to_string(), fetched.clone());
                        return serde_json::to_value(fetched)
                            .map_err(|e| format!("Failed to serialize MCP tools: {e}"));
                    }
                    let runtime = store.mcp_runtime.lock().await;
                    let tools = if let Some(cached) = runtime.tools.get(id) {
                        cached.clone()
                    } else if runtime
                        .statuses
                        .get(id)
                        .is_some_and(|(s, _)| s == "Stopped")
                    {
                        Vec::new()
                    } else {
                        load_cached_mcp_tools_from_entry(id, entry)
                    };
                    return serde_json::to_value(tools)
                        .map_err(|e| format!("Failed to serialize MCP tools: {e}"));
                }

                if refresh {
                    let connected: Vec<(String, Arc<McpClientConnection>)> = {
                        let runtime = store.mcp_runtime.lock().await;
                        runtime
                            .connections
                            .iter()
                            .filter(|(id, c)| servers.contains_key(*id) && c.is_alive())
                            .map(|(id, c)| (id.clone(), Arc::clone(c)))
                            .collect()
                    };
                    for (id, conn) in connected {
                        if let Ok(fetched) = conn.fetch_tools(&id).await {
                            let mut runtime = store.mcp_runtime.lock().await;
                            if runtime.connections.contains_key(&id) {
                                runtime.tools.insert(id, fetched);
                            }
                        }
                    }
                }

                let runtime = store.mcp_runtime.lock().await;
                let mut all_tools = Vec::new();
                for (id, val) in &servers {
                    if let Some(entry) = val.as_object() {
                        let tools = if let Some(cached) = runtime.tools.get(id) {
                            cached.clone()
                        } else if runtime
                            .statuses
                            .get(id)
                            .is_some_and(|(s, _)| s == "Stopped")
                        {
                            Vec::new()
                        } else {
                            load_cached_mcp_tools_from_entry(id, entry)
                        };
                        all_tools.extend(tools);
                    }
                }
                serde_json::to_value(all_tools)
                    .map_err(|e| format!("Failed to serialize MCP tools: {e}"))
            }
        });
    }

    // 16. list_mcp_resources
    {
        let store = Arc::clone(&store);
        router.register("list_mcp_resources", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let server_id = param_str(req, "serverId", "server_id")
                    .ok_or_else(|| "Missing 'serverId' parameter".to_string())?;
                let refresh = param_bool(req, "refresh", "refresh").unwrap_or(false);
                let doc = store.load_mcp_config_async().await?;
                let entry = doc
                    .get("mcpServers")
                    .and_then(|s| s.get(server_id))
                    .and_then(Value::as_object)
                    .ok_or_else(|| format!("MCP server '{server_id}' not found"))?;
                if refresh {
                    let conn = store.get_active_mcp_connection(server_id).await?;
                    let fetched = conn.fetch_resources().await?;
                    let mut runtime = store.mcp_runtime.lock().await;
                    runtime
                        .resources
                        .insert(server_id.to_string(), fetched.clone());
                    return serde_json::to_value(fetched)
                        .map_err(|e| format!("Failed to serialize MCP resources: {e}"));
                }

                let (cached_opt, is_stopped, active_conn) = {
                    let runtime = store.mcp_runtime.lock().await;
                    let cached = runtime.resources.get(server_id).cloned();
                    let stopped = runtime
                        .statuses
                        .get(server_id)
                        .is_some_and(|(s, _)| s == "Stopped");
                    let conn = runtime
                        .connections
                        .get(server_id)
                        .filter(|c| c.is_alive())
                        .cloned();
                    (cached, stopped, conn)
                };
                let resources = if let Some(cached) = cached_opt {
                    cached
                } else if is_stopped {
                    Vec::new()
                } else if let Some(conn) = active_conn {
                    let fetched = conn.fetch_resources().await?;
                    let mut runtime = store.mcp_runtime.lock().await;
                    runtime
                        .resources
                        .insert(server_id.to_string(), fetched.clone());
                    fetched
                } else {
                    load_cached_mcp_resources_from_entry(entry)
                };
                serde_json::to_value(resources)
                    .map_err(|e| format!("Failed to serialize MCP resources: {e}"))
            }
        });
    }

    // 17. read_mcp_resource
    {
        let store = Arc::clone(&store);
        router.register("read_mcp_resource", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let server_id = param_str(req, "serverId", "server_id")
                    .ok_or_else(|| "Missing 'serverId' parameter".to_string())?;
                let resource_uri = param_str(req, "resourceUri", "resource_uri")
                    .or_else(|| param_str(req, "uri", "uri"))
                    .ok_or_else(|| "Missing 'resourceUri' parameter".to_string())?;
                let doc = store.load_mcp_config_async().await?;
                if doc
                    .get("mcpServers")
                    .and_then(|s| s.get(server_id))
                    .and_then(Value::as_object)
                    .is_none()
                {
                    return Err(format!("MCP server '{server_id}' not found"));
                }
                let conn = store.get_active_mcp_connection(server_id).await?;
                conn.request(
                    "resources/read",
                    Some(serde_json::json!({ "uri": resource_uri })),
                )
                .await
            }
        });
    }

    // 18. list_mcp_prompts
    {
        let store = Arc::clone(&store);
        router.register("list_mcp_prompts", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let server_id = param_str(req, "serverId", "server_id")
                    .ok_or_else(|| "Missing 'serverId' parameter".to_string())?;
                let refresh = param_bool(req, "refresh", "refresh").unwrap_or(false);
                let doc = store.load_mcp_config_async().await?;
                let entry = doc
                    .get("mcpServers")
                    .and_then(|s| s.get(server_id))
                    .and_then(Value::as_object)
                    .ok_or_else(|| format!("MCP server '{server_id}' not found"))?;
                if refresh {
                    let conn = store.get_active_mcp_connection(server_id).await?;
                    let fetched = conn.fetch_prompts().await?;
                    let mut runtime = store.mcp_runtime.lock().await;
                    runtime
                        .prompts
                        .insert(server_id.to_string(), fetched.clone());
                    return serde_json::to_value(fetched)
                        .map_err(|e| format!("Failed to serialize MCP prompts: {e}"));
                }

                let (cached_opt, is_stopped, active_conn) = {
                    let runtime = store.mcp_runtime.lock().await;
                    let cached = runtime.prompts.get(server_id).cloned();
                    let stopped = runtime
                        .statuses
                        .get(server_id)
                        .is_some_and(|(s, _)| s == "Stopped");
                    let conn = runtime
                        .connections
                        .get(server_id)
                        .filter(|c| c.is_alive())
                        .cloned();
                    (cached, stopped, conn)
                };
                let prompts = if let Some(cached) = cached_opt {
                    cached
                } else if is_stopped {
                    Vec::new()
                } else if let Some(conn) = active_conn {
                    let fetched = conn.fetch_prompts().await?;
                    let mut runtime = store.mcp_runtime.lock().await;
                    runtime
                        .prompts
                        .insert(server_id.to_string(), fetched.clone());
                    fetched
                } else {
                    load_cached_mcp_prompts_from_entry(entry)
                };
                serde_json::to_value(prompts)
                    .map_err(|e| format!("Failed to serialize MCP prompts: {e}"))
            }
        });
    }

    // 19. get_mcp_prompt
    {
        let store = Arc::clone(&store);
        router.register("get_mcp_prompt", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let server_id = param_str(req, "serverId", "server_id")
                    .ok_or_else(|| "Missing 'serverId' parameter".to_string())?;
                let prompt_name = param_str(req, "promptName", "prompt_name")
                    .or_else(|| param_str(req, "name", "name"))
                    .ok_or_else(|| "Missing 'promptName' parameter".to_string())?;
                let doc = store.load_mcp_config_async().await?;
                if doc
                    .get("mcpServers")
                    .and_then(|s| s.get(server_id))
                    .and_then(Value::as_object)
                    .is_none()
                {
                    return Err(format!("MCP server '{server_id}' not found"));
                }
                let conn = store.get_active_mcp_connection(server_id).await?;
                let mut rpc_params = serde_json::json!({ "name": prompt_name });
                if let Some(args) = req.get("arguments").filter(|v| !v.is_null()) {
                    rpc_params["arguments"] = args.clone();
                }
                conn.request("prompts/get", Some(rpc_params)).await
            }
        });
    }

    // 20. get_mcp_tool_ui_uri
    {
        let store = Arc::clone(&store);
        router.register("get_mcp_tool_ui_uri", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let tool_name = param_str(req, "toolName", "tool_name")
                    .ok_or_else(|| "Missing 'toolName' parameter".to_string())?;
                let doc = store.load_mcp_config_async().await?;
                let servers = doc
                    .get("mcpServers")
                    .and_then(Value::as_object)
                    .cloned()
                    .unwrap_or_default();
                let runtime = store.mcp_runtime.lock().await;
                for (id, val) in &servers {
                    let Some(entry) = val.as_object() else {
                        continue;
                    };
                    let tools = runtime
                        .tools
                        .get(id)
                        .cloned()
                        .unwrap_or_else(|| load_cached_mcp_tools_from_entry(id, entry));
                    let raw_prefix = format!("mcp__{id}__");
                    for tool in tools {
                        if tool.name == tool_name
                            || format!("{raw_prefix}{}", tool.name) == tool_name
                            || qualify_mcp_tool_name(id, &tool.name) == tool_name
                        {
                            return Ok(match tool.ui_resource_uri {
                                Some(uri) => Value::String(uri),
                                None => Value::Null,
                            });
                        }
                    }
                }
                Ok(Value::Null)
            }
        });
    }

    // 21. fetch_mcp_app_resource
    {
        let store = Arc::clone(&store);
        router.register("fetch_mcp_app_resource", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let server_id = param_str(req, "serverId", "server_id")
                    .ok_or_else(|| "Missing 'serverId' parameter".to_string())?;
                let resource_uri = param_str(req, "resourceUri", "resource_uri")
                    .ok_or_else(|| "Missing 'resourceUri' parameter".to_string())?;
                if !resource_uri.starts_with("ui://") {
                    return Err("Resource URI must use ui:// scheme".to_string());
                }
                let doc = store.load_mcp_config_async().await?;
                if doc
                    .get("mcpServers")
                    .and_then(|s| s.get(server_id))
                    .and_then(Value::as_object)
                    .is_none()
                {
                    return Err(format!("MCP server '{server_id}' not found"));
                }
                let conn = store.get_active_mcp_connection(server_id).await?;
                let read_res = conn
                    .request(
                        "resources/read",
                        Some(serde_json::json!({ "uri": resource_uri })),
                    )
                    .await?;
                let contents: Vec<Value> = read_res
                    .get("contents")
                    .and_then(Value::as_array)
                    .map(|arr| {
                        arr.iter()
                            .map(|item| {
                                let ui_meta = item.get("_meta").and_then(|m| m.get("ui"));
                                serde_json::json!({
                                    "uri": item.get("uri").cloned().unwrap_or(Value::String(resource_uri.to_string())),
                                    "content": item.get("text").or_else(|| item.get("content")).cloned(),
                                    "blob": item.get("blob").cloned(),
                                    "mimeType": item.get("mimeType").or_else(|| item.get("mime_type")).cloned(),
                                    "csp": ui_meta.and_then(|u| u.get("csp")).cloned(),
                                    "permissions": ui_meta.and_then(|u| u.get("permissions")).cloned(),
                                })
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                Ok(serde_json::json!({ "contents": contents }))
            }
        });
    }

    // 22. send_mcp_app_message
    {
        let store = Arc::clone(&store);
        router.register("send_mcp_app_message", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let server_id = param_str(req, "serverId", "server_id")
                    .ok_or_else(|| "Missing 'serverId' parameter".to_string())?;
                let doc = store.load_mcp_config_async().await?;
                if doc
                    .get("mcpServers")
                    .and_then(|s| s.get(server_id))
                    .is_none()
                {
                    return Err(format!("MCP server '{server_id}' not found"));
                }
                let conn = store.get_active_mcp_connection(server_id).await?;
                let method = param_str(req, "method", "method")
                    .ok_or_else(|| "Missing method".to_string())?;
                let id = req.get("id").cloned().unwrap_or(Value::Null);
                let msg_params = req.get("params").cloned().unwrap_or(Value::Null);

                let result_val = match method {
                    "tools/call" => {
                        let name = msg_params
                            .get("name")
                            .and_then(Value::as_str)
                            .ok_or_else(|| "tools/call: missing name".to_string())?;
                        let args = msg_params
                            .get("arguments")
                            .cloned()
                            .unwrap_or_else(|| serde_json::json!({}));
                        conn.request(
                            "tools/call",
                            Some(serde_json::json!({ "name": name, "arguments": args })),
                        )
                        .await?
                    }
                    "resources/read" => {
                        let uri = msg_params
                            .get("uri")
                            .and_then(Value::as_str)
                            .ok_or_else(|| "resources/read: missing uri".to_string())?;
                        conn.request("resources/read", Some(serde_json::json!({ "uri": uri })))
                            .await?
                    }
                    "ping" => conn.request("ping", Some(serde_json::json!({}))).await?,
                    _ => {
                        return Ok(serde_json::json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "error": {
                                "code": -32601,
                                "message": format!("Method not found: {method}"),
                            }
                        }));
                    }
                };
                Ok(serde_json::json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": result_val,
                }))
            }
        });
    }

    // 23. submit_mcp_interaction_response
    {
        let store = Arc::clone(&store);
        router.register("submit_mcp_interaction_response", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let interaction_id = param_str(req, "interactionId", "interaction_id")
                    .ok_or_else(|| "Missing 'interactionId' parameter".to_string())?
                    .to_string();
                let approve = param_bool(req, "approve", "approve").unwrap_or(false);
                let result = req.get("result").cloned();
                let error = req.get("error").cloned().or_else(|| {
                    let message = param_str(req, "errorMessage", "error_message");
                    let code = req
                        .get("errorCode")
                        .or_else(|| req.get("error_code"))
                        .and_then(Value::as_i64);
                    let data = req
                        .get("errorData")
                        .or_else(|| req.get("error_data"))
                        .cloned();
                    if message.is_none() && code.is_none() && data.is_none() {
                        None
                    } else {
                        let mut map = Map::new();
                        if let Some(c) = code {
                            map.insert("code".to_string(), Value::from(c));
                        }
                        if let Some(m) = message {
                            map.insert("message".to_string(), Value::String(m.to_string()));
                        }
                        if let Some(d) = data {
                            map.insert("data".to_string(), d);
                        }
                        Some(Value::Object(map))
                    }
                });
                store.interaction_broker.submit_response(
                    &interaction_id,
                    approve,
                    result,
                    error,
                )?;
                Ok(Value::Null)
            }
        });
    }

    // 24. update_mcp_remote_auth
    {
        let store = Arc::clone(&store);
        router.register("update_mcp_remote_auth", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let server_id = param_str(req, "serverId", "server_id")
                    .ok_or_else(|| "Missing 'serverId' parameter".to_string())?
                    .to_string();
                let auth_value = param_str(req, "authorizationValue", "authorization_value")
                    .ok_or_else(|| "Missing 'authorizationValue' parameter".to_string())?
                    .to_string();
                let mut doc = store.load_mcp_config_async().await?;
                let servers = doc
                    .as_object_mut()
                    .and_then(|m| m.get_mut("mcpServers"))
                    .and_then(Value::as_object_mut)
                    .ok_or_else(|| "Invalid MCP config store".to_string())?;
                let count = servers.len();
                let entry = servers
                    .get_mut(&server_id)
                    .and_then(Value::as_object_mut)
                    .ok_or_else(|| format!("MCP server '{server_id}' not found"))?;
                let headers = entry
                    .entry("headers".to_string())
                    .or_insert_with(|| Value::Object(Map::new()));
                if !headers.is_object() {
                    *headers = Value::Object(Map::new());
                }
                if let Some(map) = headers.as_object_mut() {
                    map.insert("Authorization".to_string(), Value::String(auth_value));
                }
                store.save_mcp_config_async(doc.clone()).await?;

                emit_mcp_servers_changed(&events, "update_auth", Some(&server_id), count);
                emit_mcp_status_changed(&events, &server_id, "Connected", None);
                Ok(Value::Null)
            }
        });
    }

    // 25. clear_mcp_remote_auth
    {
        let store = Arc::clone(&store);
        router.register("clear_mcp_remote_auth", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let server_id = param_str(req, "serverId", "server_id")
                    .ok_or_else(|| "Missing 'serverId' parameter".to_string())?
                    .to_string();
                let mut doc = store.load_mcp_config_async().await?;
                let servers = doc
                    .as_object_mut()
                    .and_then(|m| m.get_mut("mcpServers"))
                    .and_then(Value::as_object_mut)
                    .ok_or_else(|| "Invalid MCP config store".to_string())?;
                let count = servers.len();
                let entry = servers
                    .get_mut(&server_id)
                    .and_then(Value::as_object_mut)
                    .ok_or_else(|| format!("MCP server '{server_id}' not found"))?;
                if let Some(headers) = entry.get_mut("headers").and_then(Value::as_object_mut) {
                    headers.retain(|k, _| !k.eq_ignore_ascii_case("authorization"));
                }
                store.save_mcp_config_async(doc.clone()).await?;

                let mut runtime = store.mcp_runtime.lock().await;
                runtime.oauth_sessions.remove(&server_id);
                drop(runtime);

                emit_mcp_servers_changed(&events, "clear_auth", Some(&server_id), count);
                emit_mcp_status_changed(&events, &server_id, "NeedsAuth", None);
                Ok(Value::Null)
            }
        });
    }

    // 26. start_mcp_remote_oauth
    {
        let store = Arc::clone(&store);
        router.register("start_mcp_remote_oauth", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let server_id = param_str(req, "serverId", "server_id")
                    .ok_or_else(|| "Missing 'serverId' parameter".to_string())?
                    .to_string();
                let doc = store.load_mcp_config_async().await?;
                if doc
                    .get("mcpServers")
                    .and_then(|s| s.get(&server_id))
                    .is_none()
                {
                    return Err(format!("MCP server '{server_id}' not found"));
                }
                Err(
                    "Remote MCP OAuth login is not yet supported by flint-daemon. Configure a Bearer token or custom headers instead."
                        .to_string(),
                )
            }
        });
    }

    // 27. get_mcp_remote_oauth_session
    {
        let store = Arc::clone(&store);
        router.register("get_mcp_remote_oauth_session", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let server_id = param_str(req, "serverId", "server_id")
                    .ok_or_else(|| "Missing 'serverId' parameter".to_string())?;
                let runtime = store.mcp_runtime.lock().await;
                match runtime.oauth_sessions.get(server_id) {
                    Some(session) => serde_json::to_value(session)
                        .map_err(|e| format!("Failed to serialize OAuth session: {e}")),
                    None => Ok(Value::Null),
                }
            }
        });
    }

    // 28. cancel_mcp_remote_oauth
    {
        let store = Arc::clone(&store);
        router.register("cancel_mcp_remote_oauth", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let server_id = param_str(req, "serverId", "server_id")
                    .ok_or_else(|| "Missing 'serverId' parameter".to_string())?;
                let mut runtime = store.mcp_runtime.lock().await;
                if let Some(session) = runtime.oauth_sessions.get_mut(server_id) {
                    session.status = "cancelled".to_string();
                }
                Ok(Value::Null)
            }
        });
    }
}

fn register_agent_and_subagent_commands(router: &mut DaemonRouter, store: Arc<ExtensionsStore>) {
    // 1. list_custom_agents
    {
        let store = Arc::clone(&store);
        router.register("list_custom_agents", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let (ws_id, ws_path) = workspace_params(req);
                let workspace_root = store.resolve_workspace_root(ws_id, ws_path)?;
                let kind_filter = param_str(req, "kind", "kind");
                let mut agents = store.scan_custom_agents_async(workspace_root).await?;
                if let Some(k) = kind_filter {
                    agents.retain(|a| a.kind.eq_ignore_ascii_case(k));
                }
                serde_json::to_value(agents)
                    .map_err(|e| format!("Failed to serialize custom agents: {e}"))
            }
        });
    }

    // 2. get_custom_agent_detail
    {
        let store = Arc::clone(&store);
        router.register("get_custom_agent_detail", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let agent_id = param_str(req, "agentId", "agent_id")
                    .ok_or_else(|| "Missing 'agentId' parameter".to_string())?;
                let (ws_id, ws_path) = workspace_params(req);
                let workspace_root = store.resolve_workspace_root(ws_id, ws_path)?;

                let found = store
                    .scan_custom_agents_async(workspace_root)
                    .await?
                    .into_iter()
                    .find(|a| a.agent_id.eq_ignore_ascii_case(agent_id))
                    .ok_or_else(|| format!("Custom agent '{agent_id}' not found"))?;
                serde_json::to_value(found)
                    .map_err(|e| format!("Failed to serialize custom agent detail: {e}"))
            }
        });
    }

    // 3. create_custom_agent
    {
        let store = Arc::clone(&store);
        router.register("create_custom_agent", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let kind = param_str(req, "kind", "kind")
                    .ok_or_else(|| "Missing 'kind' parameter".to_string())?
                    .to_ascii_lowercase();
                if !matches!(kind.as_str(), "mode" | "subagent") {
                    return Err(format!("Invalid agent kind '{kind}'"));
                }
                let level = param_str(req, "level", "level")
                    .unwrap_or("user")
                    .to_ascii_lowercase();
                if !matches!(level.as_str(), "user" | "project") {
                    return Err(format!("Invalid agent level '{level}'"));
                }
                let id = param_str(req, "id", "id")
                    .ok_or_else(|| "Id cannot be empty".to_string())?
                    .to_string();
                validate_agent_identifier(&id)?;
                let name = param_str(req, "name", "name")
                    .ok_or_else(|| "Name cannot be empty".to_string())?
                    .to_string();
                let description = param_str(req, "description", "description")
                    .ok_or_else(|| "Description cannot be empty".to_string())?
                    .to_string();
                let prompt = param_str(req, "prompt", "prompt")
                    .ok_or_else(|| "Prompt cannot be empty".to_string())?
                    .to_string();

                let (ws_id, ws_path) = workspace_params(req);
                let workspace_root = store.resolve_workspace_root(ws_id, ws_path)?;

                if kind == "mode" && level == "project" {
                    return Err("Custom modes do not support project level".to_string());
                }
                if level == "project" && workspace_root.is_none() {
                    return Err(
                        "Project-level Agent requires opening a workspace first".to_string()
                    );
                }

                let existing = store
                    .all_existing_agent_ids_async(workspace_root.clone())
                    .await?;
                if existing.contains(&id.to_ascii_lowercase()) {
                    return Err(format!("Id '{id}' conflicts with an existing agent"));
                }

                let tools = param_string_vec(req, "tools", "tools")
                    .filter(|v| !v.is_empty())
                    .unwrap_or_else(|| default_tools_for_kind(&kind));
                let review = param_bool(req, "review", "review").unwrap_or(false);
                if kind == "mode" && review {
                    return Err("Custom modes cannot enable review".to_string());
                }
                if review {
                    ensure_review_tools_readonly(&id, &tools)?;
                }
                let readonly = if review {
                    true
                } else {
                    param_bool(req, "readonly", "readonly").unwrap_or(kind == "subagent")
                };
                let explicit_model = param_str(req, "model", "model").map(str::to_string);
                let model_is_explicit = explicit_model.is_some();
                let model = explicit_model.unwrap_or_else(|| {
                    if kind == "mode" {
                        "primary".to_string()
                    } else {
                        "fast".to_string()
                    }
                });
                let user_context_policy = sanitize_user_context_policy(
                    param_string_vec(req, "userContextPolicy", "user_context_policy"),
                    &kind,
                );

                let agents_dir = if level == "project" {
                    workspace_root
                        .as_deref()
                        .expect("project workspace checked above")
                        .join(".flint")
                        .join("agents")
                } else {
                    store.user_agents_dir()
                };
                let file_path = agents_dir.join(format!("{}.md", id.to_ascii_lowercase()));
                let detail = CustomAgentDetail {
                    agent_id: id.clone(),
                    kind: kind.clone(),
                    name,
                    description,
                    prompt,
                    tools,
                    readonly,
                    review,
                    model,
                    path: display_path(&file_path),
                    level,
                    user_context_policy,
                    model_is_explicit,
                };
                let markdown = serialize_custom_agent_markdown(&detail);
                let agents_dir_for_task = agents_dir.clone();
                let file_path_for_task = file_path.clone();
                tokio::task::spawn_blocking(move || -> Result<(), String> {
                    fs::create_dir_all(&agents_dir_for_task)
                        .map_err(|e| format!("Failed to create directory: {e}"))?;
                    if file_path_for_task.exists() {
                        return Err(format!(
                            "File '{}' already exists",
                            file_path_for_task.display()
                        ));
                    }
                    fs::write(&file_path_for_task, markdown)
                        .map_err(|e| format!("Failed to write custom agent file: {e}"))
                })
                .await
                .map_err(|e| format!("Create custom agent task failed: {e}"))??;

                events.emit(
                    EVENT_AGENTS_CHANGED,
                    serde_json::json!({ "action": "create", "agentId": id, "kind": kind }),
                );
                Ok(Value::Null)
            }
        });
    }

    // 4. update_custom_agent
    {
        let store = Arc::clone(&store);
        router.register("update_custom_agent", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let agent_id = param_str(req, "agentId", "agent_id")
                    .ok_or_else(|| "Missing 'agentId' parameter".to_string())?
                    .to_string();
                let name = param_str(req, "name", "name")
                    .ok_or_else(|| "Name cannot be empty".to_string())?
                    .to_string();
                let description = param_str(req, "description", "description")
                    .ok_or_else(|| "Description cannot be empty".to_string())?
                    .to_string();
                let prompt = param_str(req, "prompt", "prompt")
                    .ok_or_else(|| "Prompt cannot be empty".to_string())?
                    .to_string();
                let (ws_id, ws_path) = workspace_params(req);
                let workspace_root = store.resolve_workspace_root(ws_id, ws_path)?;

                let mut current = store
                    .scan_custom_agents_async(workspace_root)
                    .await?
                    .into_iter()
                    .find(|a| a.agent_id.eq_ignore_ascii_case(&agent_id))
                    .ok_or_else(|| format!("Custom agent '{agent_id}' not found"))?;

                let next_review = param_bool(req, "review", "review").unwrap_or(current.review);
                if current.kind == "mode" && next_review {
                    return Err("Custom modes cannot enable review".to_string());
                }
                let next_tools = param_string_vec(req, "tools", "tools")
                    .filter(|v| !v.is_empty())
                    .unwrap_or_else(|| current.tools.clone());
                if current.kind == "subagent" && next_review {
                    ensure_review_tools_readonly(&agent_id, &next_tools)?;
                }

                current.name = name;
                current.description = description;
                current.prompt = prompt;
                current.tools = next_tools;
                current.review = next_review;
                current.readonly = if next_review {
                    true
                } else {
                    param_bool(req, "readonly", "readonly").unwrap_or(current.readonly)
                };
                if let Some(model) = param_str(req, "model", "model") {
                    current.model = model.to_string();
                    current.model_is_explicit = true;
                }
                if let Some(policy) =
                    param_string_vec(req, "userContextPolicy", "user_context_policy")
                {
                    current.user_context_policy =
                        sanitize_user_context_policy(Some(policy), &current.kind);
                }

                let file_path = PathBuf::from(&current.path);
                let markdown = serialize_custom_agent_markdown(&current);
                tokio::task::spawn_blocking(move || {
                    fs::write(&file_path, markdown)
                        .map_err(|e| format!("Failed to write custom agent file: {e}"))
                })
                .await
                .map_err(|e| format!("Update custom agent task failed: {e}"))??;

                events.emit(
                    EVENT_AGENTS_CHANGED,
                    serde_json::json!({ "action": "update", "agentId": agent_id }),
                );
                Ok(Value::Null)
            }
        });
    }

    // 5. delete_custom_agent
    {
        let store = Arc::clone(&store);
        router.register("delete_custom_agent", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let agent_id = param_str(req, "agentId", "agent_id")
                    .ok_or_else(|| "Missing 'agentId' parameter".to_string())?
                    .to_string();
                let (ws_id, ws_path) = workspace_params(req);
                let workspace_root = store.resolve_workspace_root(ws_id, ws_path)?;

                let found = store
                    .scan_custom_agents_async(workspace_root)
                    .await?
                    .into_iter()
                    .find(|a| a.agent_id.eq_ignore_ascii_case(&agent_id))
                    .ok_or_else(|| format!("Custom agent '{agent_id}' not found"))?;
                let file_path = PathBuf::from(&found.path);
                tokio::task::spawn_blocking(move || -> Result<(), String> {
                    if file_path.exists() {
                        fs::remove_file(&file_path)
                            .map_err(|e| format!("Failed to delete custom agent file: {e}"))?;
                    }
                    Ok(())
                })
                .await
                .map_err(|e| format!("Delete custom agent task failed: {e}"))??;
                let _ = store
                    .config_store
                    .reset_path(Some(&format!("ai.agent_profiles.{agent_id}")), &events)
                    .await;

                events.emit(
                    EVENT_AGENTS_CHANGED,
                    serde_json::json!({ "action": "delete", "agentId": agent_id }),
                );
                Ok(Value::Null)
            }
        });
    }

    // 6. reload_custom_agents
    {
        let store = Arc::clone(&store);
        router.register("reload_custom_agents", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let (ws_id, ws_path) = workspace_params(req);
                let workspace_root = store.resolve_workspace_root(ws_id, ws_path)?;
                let count = store.scan_custom_agents_async(workspace_root).await?.len();
                events.emit(
                    EVENT_AGENTS_CHANGED,
                    serde_json::json!({ "action": "reload", "count": count }),
                );
                Ok(Value::Null)
            }
        });
    }

    // 7. list_subagents
    {
        let store = Arc::clone(&store);
        router.register("list_subagents", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let source_filter = param_str(req, "source", "source");
                let (ws_id, ws_path) = workspace_params(req);
                let workspace_root = store.resolve_workspace_root(ws_id, ws_path)?;

                let mut list =
                    build_subagent_list(&store, workspace_root.as_deref(), None, true, false).await;
                if let Some(src) = source_filter {
                    list.retain(|s| s.subagent_source.eq_ignore_ascii_case(src));
                }
                serde_json::to_value(list)
                    .map_err(|e| format!("Failed to serialize subagents: {e}"))
            }
        });
    }

    // 8. list_visible_subagents
    {
        let store = Arc::clone(&store);
        router.register("list_visible_subagents", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let parent = param_str(req, "parentAgentType", "parent_agent_type")
                    .ok_or_else(|| "Missing 'parentAgentType' parameter".to_string())?;
                let (ws_id, ws_path) = workspace_params(req);
                let workspace_root = store.resolve_workspace_root(ws_id, ws_path)?;

                let list = build_subagent_list(
                    &store,
                    workspace_root.as_deref(),
                    Some(parent),
                    false,
                    false,
                )
                .await;
                serde_json::to_value(list)
                    .map_err(|e| format!("Failed to serialize visible subagents: {e}"))
            }
        });
    }

    // 9. list_manageable_subagents
    {
        let store = Arc::clone(&store);
        router.register("list_manageable_subagents", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let parent = param_str(req, "parentAgentType", "parent_agent_type")
                    .ok_or_else(|| "Missing 'parentAgentType' parameter".to_string())?;
                let (ws_id, ws_path) = workspace_params(req);
                let workspace_root = store.resolve_workspace_root(ws_id, ws_path)?;

                let list = build_subagent_list(
                    &store,
                    workspace_root.as_deref(),
                    Some(parent),
                    true,
                    true,
                )
                .await;
                serde_json::to_value(list)
                    .map_err(|e| format!("Failed to serialize manageable subagents: {e}"))
            }
        });
    }

    // 10. get_subagent_detail
    {
        let store = Arc::clone(&store);
        router.register("get_subagent_detail", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let subagent_id = param_str(req, "subagentId", "subagent_id")
                    .ok_or_else(|| "Missing 'subagentId' parameter".to_string())?;
                let (ws_id, ws_path) = workspace_params(req);
                let workspace_root = store.resolve_workspace_root(ws_id, ws_path)?;

                let found = store
                    .scan_custom_agents_async(workspace_root)
                    .await?
                    .into_iter()
                    .find(|a| a.kind == "subagent" && a.agent_id.eq_ignore_ascii_case(subagent_id))
                    .ok_or_else(|| format!("Custom subagent '{subagent_id}' not found"))?;
                let detail = SubagentDetail {
                    subagent_id: found.agent_id,
                    name: found.name,
                    description: found.description,
                    prompt: found.prompt,
                    tools: found.tools,
                    readonly: found.readonly,
                    review: found.review,
                    enabled: true,
                    model: found.model,
                    path: found.path,
                    level: found.level,
                };
                serde_json::to_value(detail)
                    .map_err(|e| format!("Failed to serialize subagent detail: {e}"))
            }
        });
    }

    // 11. create_subagent
    {
        let store = Arc::clone(&store);
        router.register("create_subagent", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let level = param_str(req, "level", "level")
                    .unwrap_or("user")
                    .to_ascii_lowercase();
                if !matches!(level.as_str(), "user" | "project") {
                    return Err(format!("Invalid subagent level '{level}'"));
                }
                let name = param_str(req, "name", "name")
                    .ok_or_else(|| "Name cannot be empty".to_string())?
                    .to_string();
                validate_agent_identifier(&name)?;
                let description = param_str(req, "description", "description")
                    .ok_or_else(|| "Description cannot be empty".to_string())?
                    .to_string();
                let prompt = param_str(req, "prompt", "prompt")
                    .ok_or_else(|| "Prompt cannot be empty".to_string())?
                    .to_string();

                let (ws_id, ws_path) = workspace_params(req);
                let workspace_root = store.resolve_workspace_root(ws_id, ws_path)?;

                if level == "project" && workspace_root.is_none() {
                    return Err(
                        "Project-level Agent requires opening a workspace first".to_string()
                    );
                }

                let existing = store
                    .all_existing_agent_ids_async(workspace_root.clone())
                    .await?;
                if existing.contains(&name.to_ascii_lowercase()) {
                    return Err(format!(
                        "Name '{name}' conflicts with existing mode or Sub Agent"
                    ));
                }

                let tools = param_string_vec(req, "tools", "tools")
                    .filter(|v| !v.is_empty())
                    .unwrap_or_else(|| default_tools_for_kind("subagent"));
                let review = param_bool(req, "review", "review").unwrap_or(false);
                if review {
                    ensure_review_tools_readonly(&name, &tools)?;
                }
                let readonly = if review {
                    true
                } else {
                    param_bool(req, "readonly", "readonly").unwrap_or(true)
                };

                let agents_dir = if level == "project" {
                    workspace_root
                        .as_deref()
                        .expect("project workspace checked above")
                        .join(".flint")
                        .join("agents")
                } else {
                    store.user_agents_dir()
                };
                let file_path = agents_dir.join(format!("{}.md", name.to_ascii_lowercase()));
                let detail = CustomAgentDetail {
                    agent_id: name.clone(),
                    kind: "subagent".to_string(),
                    name: name.clone(),
                    description,
                    prompt,
                    tools,
                    readonly,
                    review,
                    model: "fast".to_string(),
                    path: display_path(&file_path),
                    level,
                    user_context_policy: default_user_context_policy("subagent"),
                    model_is_explicit: false,
                };
                let serialized = serialize_custom_agent_markdown(&detail);
                tokio::task::spawn_blocking(move || -> Result<(), String> {
                    fs::create_dir_all(&agents_dir)
                        .map_err(|e| format!("Failed to create directory: {e}"))?;
                    if file_path.exists() {
                        return Err(format!("File '{}' already exists", file_path.display()));
                    }
                    fs::write(&file_path, serialized)
                        .map_err(|e| format!("Failed to write subagent file: {e}"))
                })
                .await
                .map_err(|e| format!("Subagent create task failed: {e}"))??;

                events.emit(
                    EVENT_AGENTS_CHANGED,
                    serde_json::json!({ "action": "create_subagent", "subagentId": name }),
                );
                Ok(Value::Null)
            }
        });
    }

    // 12. update_subagent
    {
        let store = Arc::clone(&store);
        router.register("update_subagent", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let subagent_id = param_str(req, "subagentId", "subagent_id")
                    .ok_or_else(|| "Missing 'subagentId' parameter".to_string())?
                    .to_string();
                let description = param_str(req, "description", "description")
                    .ok_or_else(|| "Description cannot be empty".to_string())?
                    .to_string();
                let prompt = param_str(req, "prompt", "prompt")
                    .ok_or_else(|| "Prompt cannot be empty".to_string())?
                    .to_string();
                let (ws_id, ws_path) = workspace_params(req);
                let workspace_root = store.resolve_workspace_root(ws_id, ws_path)?;

                let mut current = store
                    .scan_custom_agents_async(workspace_root.clone())
                    .await?
                    .into_iter()
                    .find(|a| a.kind == "subagent" && a.agent_id.eq_ignore_ascii_case(&subagent_id))
                    .ok_or_else(|| format!("Custom subagent '{subagent_id}' not found"))?;

                let next_review = param_bool(req, "review", "review").unwrap_or(current.review);
                let next_tools = param_string_vec(req, "tools", "tools")
                    .filter(|v| !v.is_empty())
                    .unwrap_or_else(|| current.tools.clone());
                if next_review {
                    ensure_review_tools_readonly(&subagent_id, &next_tools)?;
                }

                current.description = description;
                current.prompt = prompt;
                current.tools = next_tools;
                current.review = next_review;
                current.readonly = if next_review {
                    true
                } else {
                    param_bool(req, "readonly", "readonly").unwrap_or(current.readonly)
                };

                let file_path = PathBuf::from(&current.path);
                let serialized = serialize_custom_agent_markdown(&current);
                tokio::task::spawn_blocking(move || {
                    fs::write(&file_path, serialized)
                        .map_err(|e| format!("Failed to write subagent file: {e}"))
                })
                .await
                .map_err(|e| format!("Subagent update task failed: {e}"))??;

                events.emit(
                    EVENT_AGENTS_CHANGED,
                    serde_json::json!({ "action": "update_subagent", "subagentId": subagent_id }),
                );
                Ok(Value::Null)
            }
        });
    }

    // 13. delete_subagent
    {
        let store = Arc::clone(&store);
        router.register("delete_subagent", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let subagent_id = param_str(req, "subagentId", "subagent_id")
                    .ok_or_else(|| "Missing 'subagentId' parameter".to_string())?
                    .to_string();
                let (ws_id, ws_path) = workspace_params(req);
                let workspace_root = store.resolve_workspace_root(ws_id, ws_path)?;

                let found = store
                    .scan_custom_agents_async(workspace_root.clone())
                    .await?
                    .into_iter()
                    .find(|a| a.kind == "subagent" && a.agent_id.eq_ignore_ascii_case(&subagent_id))
                    .ok_or_else(|| format!("Custom subagent '{subagent_id}' not found"))?;
                let file_path = PathBuf::from(&found.path);
                tokio::task::spawn_blocking(move || -> Result<(), String> {
                    if file_path.exists() {
                        fs::remove_file(&file_path)
                            .map_err(|e| format!("Failed to delete subagent file: {e}"))?;
                    }
                    Ok(())
                })
                .await
                .map_err(|e| format!("Subagent delete task failed: {e}"))??;

                events.emit(
                    EVENT_AGENTS_CHANGED,
                    serde_json::json!({ "action": "delete_subagent", "subagentId": subagent_id }),
                );
                Ok(Value::Null)
            }
        });
    }

    // 14. reload_subagents
    {
        let store = Arc::clone(&store);
        router.register("reload_subagents", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let (ws_id, ws_path) = workspace_params(req);
                let workspace_root = store.resolve_workspace_root(ws_id, ws_path)?;
                let count = store
                    .scan_custom_agents_async(workspace_root.clone())
                    .await?
                    .into_iter()
                    .filter(|a| a.kind == "subagent")
                    .count();
                events.emit(
                    EVENT_AGENTS_CHANGED,
                    serde_json::json!({ "action": "reload_subagents", "count": count }),
                );
                Ok(Value::Null)
            }
        });
    }

    // 15. update_subagent_config
    {
        let store = Arc::clone(&store);
        router.register("update_subagent_config", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let subagent_id = param_str(req, "subagentId", "subagent_id")
                    .ok_or_else(|| "Missing 'subagentId' parameter".to_string())?
                    .to_string();
                let parent_agent_type =
                    param_str(req, "parentAgentType", "parent_agent_type").map(str::to_string);
                let enabled = param_bool(req, "enabled", "enabled");
                let model = param_str(req, "model", "model").map(str::to_string);
                let clear_model_override =
                    param_bool(req, "clearModelOverride", "clear_model_override").unwrap_or(false);
                let (ws_id, ws_path) = workspace_params(req);
                let workspace_root = store.resolve_workspace_root(ws_id, ws_path)?;

                if model.is_some() && clear_model_override {
                    return Err(
                        "model and clearModelOverride cannot be provided together".to_string()
                    );
                }

                let mut availability_updated = false;
                let mut model_updated = false;

                if let Some(enabled_flag) = enabled {
                    let parent = parent_agent_type.as_deref().ok_or_else(|| {
                        "parentAgentType is required when updating subagent availability"
                            .to_string()
                    })?;
                    let state_str = if enabled_flag { "enabled" } else { "disabled" };
                    let path =
                        format!("ai.agent_profiles.{parent}.subagent_overrides.{subagent_id}");
                    store
                        .config_store
                        .set_path(&path, Value::String(state_str.to_string()), &events)
                        .await?;
                    availability_updated = true;
                }

                if model.is_some() || clear_model_override {
                    if let Some(mut custom) = store
                        .scan_custom_agents_async(workspace_root.clone())
                        .await?
                        .into_iter()
                        .find(|a| {
                            a.kind == "subagent" && a.agent_id.eq_ignore_ascii_case(&subagent_id)
                        })
                    {
                        if clear_model_override {
                            custom.model = "fast".to_string();
                            custom.model_is_explicit = false;
                        } else if let Some(ref next_model) = model {
                            custom.model = next_model.clone();
                            custom.model_is_explicit = true;
                        }
                        let file_path = PathBuf::from(&custom.path);
                        let serialized = serialize_custom_agent_markdown(&custom);
                        tokio::task::spawn_blocking(move || {
                            fs::write(&file_path, serialized)
                                .map_err(|e| format!("Failed to update custom subagent model: {e}"))
                        })
                        .await
                        .map_err(|e| format!("Subagent config write task failed: {e}"))??;
                        model_updated = true;
                    } else {
                        let path =
                            format!("ai.agent_model_selections.subagents.builtin.{subagent_id}");
                        if clear_model_override {
                            store.config_store.reset_path(Some(&path), &events).await?;
                        } else if let Some(ref next_model) = model {
                            let selection = if next_model == "inherit" {
                                serde_json::json!({ "kind": "inherit" })
                            } else {
                                serde_json::json!({ "kind": "model", "model_ref": next_model })
                            };
                            store
                                .config_store
                                .set_path(&path, selection, &events)
                                .await?;
                        }
                        model_updated = true;
                    }
                }

                if availability_updated || model_updated {
                    events.emit(
                        EVENT_AGENTS_CHANGED,
                        serde_json::json!({
                            "action": "update_subagent_config",
                            "subagentId": subagent_id,
                            "availabilityUpdated": availability_updated,
                            "modelUpdated": model_updated,
                        }),
                    );
                }

                Ok(serde_json::json!({
                    "availabilityUpdated": availability_updated,
                    "modelUpdated": model_updated,
                }))
            }
        });
    }

    // 16. list_agent_tool_names & get_available_tools
    for cmd in ["list_agent_tool_names", "get_available_tools"] {
        router.register(cmd, |_params, _events| async move {
            let tools: Vec<String> = BUILTIN_TOOL_NAMES
                .iter()
                .map(|s| (*s).to_string())
                .collect();
            serde_json::to_value(tools).map_err(|e| format!("Failed to serialize tools: {e}"))
        });
    }

    // 17. get_available_modes
    {
        let store = Arc::clone(&store);
        router.register("get_available_modes", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let (ws_id, ws_path) = workspace_params(req);
                let workspace_root = store.resolve_workspace_root(ws_id, ws_path)?;
                let include_counts =
                    param_bool(req, "includeSubagentCounts", "include_subagent_counts")
                        .unwrap_or(false);

                let standard_tools = default_tools_for_kind("mode");
                let standard_count = if include_counts {
                    Some(
                        build_subagent_list(
                            &store,
                            workspace_root.as_deref(),
                            Some("Standard"),
                            true,
                            true,
                        )
                        .await
                        .len(),
                    )
                } else {
                    None
                };

                let mut modes = vec![ModeInfoDto {
                    manageable_subagent_count: standard_count,
                    id: "Standard".to_string(),
                    name: "Standard".to_string(),
                    description: "Default Flint coding and general assistance mode".to_string(),
                    is_readonly: false,
                    tool_count: standard_tools.len(),
                    default_tools: standard_tools,
                    prompt_cache_scope_key: "Standard".to_string(),
                    config_profile_id: "Standard".to_string(),
                    config_profile_label: Some("Standard".to_string()),
                    config_profile_member_mode_ids: vec!["Standard".to_string()],
                    source: "builtin".to_string(),
                    path: None,
                    model: Some("primary".to_string()),
                }];

                for custom in store
                    .scan_custom_agents_async(workspace_root.clone())
                    .await?
                {
                    if custom.kind != "mode" {
                        continue;
                    }
                    let count = if include_counts {
                        Some(
                            build_subagent_list(
                                &store,
                                workspace_root.as_deref(),
                                Some(&custom.agent_id),
                                true,
                                true,
                            )
                            .await
                            .len(),
                        )
                    } else {
                        None
                    };
                    modes.push(ModeInfoDto {
                        manageable_subagent_count: count,
                        id: custom.agent_id.clone(),
                        name: custom.name,
                        description: custom.description,
                        is_readonly: custom.readonly,
                        tool_count: custom.tools.len(),
                        default_tools: custom.tools,
                        prompt_cache_scope_key: custom.agent_id.clone(),
                        config_profile_id: custom.agent_id.clone(),
                        config_profile_label: None,
                        config_profile_member_mode_ids: vec![custom.agent_id],
                        source: custom.level,
                        path: Some(custom.path),
                        model: Some(custom.model),
                    });
                }

                serde_json::to_value(modes)
                    .map_err(|e| format!("Failed to serialize available modes: {e}"))
            }
        });
    }

    // 18. Agent profile config commands (get_agent_profile_configs / get / set / reset)
    {
        let store = Arc::clone(&store);
        router.register("get_agent_profile_configs", move |_params, _events| {
            let store = Arc::clone(&store);
            async move {
                let stored = store
                    .config_store
                    .get_path(Some("ai.agent_profiles"))
                    .await
                    .ok()
                    .and_then(|v| v.as_object().cloned())
                    .unwrap_or_default();
                let mut result = Map::new();
                let default_tools = default_tools_for_kind("mode");
                result.insert(
                    "Standard".to_string(),
                    build_agent_profile_view("Standard", stored.get("Standard"), &default_tools),
                );
                for (id, val) in stored {
                    if !result.contains_key(&id) {
                        result.insert(
                            id.clone(),
                            build_agent_profile_view(&id, Some(&val), &default_tools),
                        );
                    }
                }
                Ok(Value::Object(result))
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("get_agent_profile_config", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let agent_id = param_str(req, "agentId", "agent_id")
                    .ok_or_else(|| "Missing 'agentId' parameter".to_string())?;
                let stored = store
                    .config_store
                    .get_path(Some(&format!("ai.agent_profiles.{agent_id}")))
                    .await
                    .ok();
                let default_tools = default_tools_for_kind("mode");
                Ok(build_agent_profile_view(
                    agent_id,
                    stored.as_ref(),
                    &default_tools,
                ))
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("set_agent_profile_config", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let agent_id = param_str(req, "agentId", "agent_id")
                    .ok_or_else(|| "Missing 'agentId' parameter".to_string())?
                    .to_string();
                let config_val = req
                    .get("config")
                    .cloned()
                    .ok_or_else(|| "Missing 'config' parameter".to_string())?;
                store
                    .config_store
                    .set_path(
                        &format!("ai.agent_profiles.{agent_id}"),
                        config_val,
                        &events,
                    )
                    .await?;
                Ok(Value::String(format!(
                    "Agent profile for '{agent_id}' set successfully"
                )))
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("reset_agent_profile_config", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let agent_id = param_str(req, "agentId", "agent_id")
                    .ok_or_else(|| "Missing 'agentId' parameter".to_string())?
                    .to_string();
                store
                    .config_store
                    .reset_path(Some(&format!("ai.agent_profiles.{agent_id}")), &events)
                    .await?;
                Ok(Value::String(format!(
                    "Agent profile for '{agent_id}' reset successfully"
                )))
            }
        });
    }
}

fn build_agent_profile_view(
    profile_id: &str,
    stored: Option<&Value>,
    default_tools: &[String],
) -> Value {
    let obj = stored.and_then(Value::as_object);
    let enabled_tools = obj
        .and_then(|m| m.get("enabled_tools"))
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect::<Vec<_>>()
        })
        .unwrap_or_else(|| default_tools.to_vec());
    let disabled_user_skills = obj
        .and_then(|m| m.get("disabled_user_skills"))
        .cloned()
        .unwrap_or_else(|| serde_json::json!([]));
    let enabled_user_skills = obj
        .and_then(|m| m.get("enabled_user_skills"))
        .cloned()
        .unwrap_or_else(|| serde_json::json!([]));

    serde_json::json!({
        "profile_id": profile_id,
        "enabled_tools": enabled_tools,
        "default_tools": default_tools,
        "disabled_user_skills": disabled_user_skills,
        "enabled_user_skills": enabled_user_skills,
    })
}

fn register_instruction_and_hook_commands(router: &mut DaemonRouter, store: Arc<ExtensionsStore>) {
    // 1. get_instruction_source_catalog
    {
        let store = Arc::clone(&store);
        router.register("get_instruction_source_catalog", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let (ws_id, ws_path) = workspace_params(req);
                let workspace_root = store.resolve_workspace_root(ws_id, ws_path)?;
                let catalog = store
                    .scan_instruction_sources_async(workspace_root.clone())
                    .await?;
                serde_json::to_value(catalog)
                    .map_err(|e| format!("Failed to serialize instruction source catalog: {e}"))
            }
        });
    }

    // 2. get_external_hook_catalog
    {
        let store = Arc::clone(&store);
        router.register("get_external_hook_catalog", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let (ws_id, ws_path) = workspace_params(req);
                let workspace_root = store.resolve_workspace_root(ws_id, ws_path)?;
                let scan = store
                    .discover_external_hooks_async(workspace_root.clone())
                    .await?;
                serde_json::to_value(scan.catalog)
                    .map_err(|e| format!("Failed to serialize external hook catalog: {e}"))
            }
        });
    }

    // 3. get_external_hook_import_snapshot
    {
        let store = Arc::clone(&store);
        router.register(
            "get_external_hook_import_snapshot",
            move |params, _events| {
                let store = Arc::clone(&store);
                async move {
                    let req = unwrap_request(&params);
                    let (ws_id, ws_path) = workspace_params(req);
                    let workspace_root = store.resolve_workspace_root(ws_id, ws_path)?;
                    let scan = store
                        .discover_external_hooks_async(workspace_root.clone())
                        .await?;
                    let state = store.hooks_state.lock().await;
                    let snapshot = build_hook_import_snapshot(scan, &state);
                    serde_json::to_value(snapshot)
                        .map_err(|e| format!("Failed to serialize external hook snapshot: {e}"))
                }
            },
        );
    }

    // 4. plan_external_hook_import_command
    {
        let store = Arc::clone(&store);
        router.register(
            "plan_external_hook_import_command",
            move |params, _events| {
                let store = Arc::clone(&store);
                async move {
                    let req = unwrap_request(&params);
                    let (ws_id, ws_path) = workspace_params(req);
                    let workspace_root = store.resolve_workspace_root(ws_id, ws_path)?;
                    let source_val = req
                        .get("source")
                        .cloned()
                        .ok_or_else(|| "Missing 'source' parameter".to_string())?;
                    let source_key: ExternalHookSourceKey = serde_json::from_value(source_val)
                        .map_err(|e| format!("Invalid 'source' parameter: {e}"))?;

                    let scan = store
                        .discover_external_hooks_async(workspace_root.clone())
                        .await?;
                    let state = store.hooks_state.lock().await;
                    let plan = build_hook_import_plan(&scan, &state, &source_key)?;
                    serde_json::to_value(plan)
                        .map_err(|e| format!("Failed to serialize external hook plan: {e}"))
                }
            },
        );
    }

    // 5. apply_external_hook_import_command
    {
        let store = Arc::clone(&store);
        router.register(
            "apply_external_hook_import_command",
            move |params, events| {
                let store = Arc::clone(&store);
                async move {
                    let req = unwrap_request(&params);
                    let (ws_id, ws_path) = workspace_params(req);
                    let workspace_root = store.resolve_workspace_root(ws_id, ws_path)?;
                    let import_req = req
                        .get("importRequest")
                        .or_else(|| req.get("import_request"))
                        .unwrap_or(req);
                    let source_val = import_req
                        .get("source")
                        .cloned()
                        .ok_or_else(|| "Missing 'importRequest.source' parameter".to_string())?;
                    let source_key: ExternalHookSourceKey = serde_json::from_value(source_val)
                        .map_err(|e| format!("Invalid 'source' parameter: {e}"))?;
                    let expected_fp = param_str(import_req, "planFingerprint", "plan_fingerprint")
                        .ok_or_else(|| "Missing 'planFingerprint' parameter".to_string())?;

                    let scan = store
                        .discover_external_hooks_async(workspace_root.clone())
                        .await?;
                    let mut state = store.hooks_state.lock().await;
                    let plan = build_hook_import_plan(&scan, &state, &source_key)?;

                    if plan.plan_fingerprint != expected_fp {
                        return Ok(serde_json::json!({
                            "schemaVersion": 1,
                            "outcome": {
                                "kind": "stale",
                                "refreshedPlan": plan,
                            }
                        }));
                    }

                    let (outcome_kind, state_to_save) = if plan.disposition == "unchanged" {
                        ("unchanged", None)
                    } else {
                        if let Some(existing) = state
                            .imports
                            .iter_mut()
                            .find(|imp| imp.source.key == source_key)
                        {
                            existing.source = plan.source.clone();
                            existing.behavior_version = plan.behavior_version.clone();
                            existing.state = "current".to_string();
                        } else {
                            state.imports.push(ImportedHookSourceSnapshot {
                                import_id: format!("imp-{}", Uuid::new_v4().simple()),
                                source: plan.source.clone(),
                                enabled: true,
                                behavior_version: plan.behavior_version.clone(),
                                state: "current".to_string(),
                            });
                        }
                        state.bump_revision();
                        ("applied", Some(state.clone()))
                    };

                    let snapshot = build_hook_import_snapshot(scan, &state);
                    drop(state);
                    if let Some(state_snapshot) = state_to_save {
                        store
                            .save_external_hooks_state_async(state_snapshot)
                            .await?;
                    }

                    if outcome_kind == "applied" {
                        events.emit(
                            EVENT_HOOKS_CHANGED,
                            serde_json::json!({
                                "action": "apply_import",
                                "source": source_key,
                                "revision": snapshot.revision,
                            }),
                        );
                    }

                    Ok(serde_json::json!({
                        "schemaVersion": 1,
                        "outcome": {
                            "kind": outcome_kind,
                            "snapshot": snapshot,
                        }
                    }))
                }
            },
        );
    }

    // 6. mutate_external_hook_import_command
    {
        let store = Arc::clone(&store);
        router.register(
            "mutate_external_hook_import_command",
            move |params, events| {
                let store = Arc::clone(&store);
                async move {
                    let req = unwrap_request(&params);
                    let (ws_id, ws_path) = workspace_params(req);
                    let workspace_root = store.resolve_workspace_root(ws_id, ws_path)?;
                    let mutation = req.get("mutation").unwrap_or(req);
                    let expected_revision =
                        param_str(mutation, "expectedRevision", "expected_revision")
                            .ok_or_else(|| "Missing 'expectedRevision' parameter".to_string())?;
                    let action = mutation
                        .get("action")
                        .and_then(Value::as_object)
                        .ok_or_else(|| "Missing 'action' object parameter".to_string())?;
                    let kind = action
                        .get("kind")
                        .and_then(Value::as_str)
                        .ok_or_else(|| "Missing 'action.kind' parameter".to_string())?;

                    let mut state = store.hooks_state.lock().await;
                    if state.revision_string() != expected_revision {
                        return Err(format!(
                            "stale_revision: expected '{}', current is '{}'",
                            expected_revision,
                            state.revision_string()
                        ));
                    }

                    match kind {
                        "set_enabled" => {
                            let import_id = action
                                .get("importId")
                                .and_then(Value::as_str)
                                .ok_or_else(|| "Missing 'importId'".to_string())?;
                            let enabled = action
                                .get("enabled")
                                .and_then(Value::as_bool)
                                .ok_or_else(|| "Missing 'enabled'".to_string())?;
                            let target = state
                                .imports
                                .iter_mut()
                                .find(|imp| imp.import_id == import_id)
                                .ok_or_else(|| format!("Hook import '{import_id}' not found"))?;
                            target.enabled = enabled;
                        }
                        "remove" => {
                            let import_id = action
                                .get("importId")
                                .and_then(Value::as_str)
                                .ok_or_else(|| "Missing 'importId'".to_string())?;
                            let before = state.imports.len();
                            state.imports.retain(|imp| imp.import_id != import_id);
                            if state.imports.len() == before {
                                return Err(format!("Hook import '{import_id}' not found"));
                            }
                        }
                        "reset_corrupt_store" => {
                            if let Some(scope) = action.get("scope").and_then(Value::as_str) {
                                state.imports.retain(|imp| imp.source.scope != scope);
                            } else {
                                state.imports.clear();
                            }
                        }
                        other => {
                            return Err(format!("Unsupported hook import mutation kind '{other}'"));
                        }
                    }

                    state.bump_revision();
                    let state_snapshot = state.clone();
                    drop(state);
                    store
                        .save_external_hooks_state_async(state_snapshot.clone())
                        .await?;
                    let scan = store
                        .discover_external_hooks_async(workspace_root.clone())
                        .await?;
                    let snapshot = build_hook_import_snapshot(scan, &state_snapshot);

                    events.emit(
                        EVENT_HOOKS_CHANGED,
                        serde_json::json!({
                            "action": kind,
                            "revision": snapshot.revision,
                        }),
                    );

                    serde_json::to_value(snapshot)
                        .map_err(|e| format!("Failed to serialize external hook snapshot: {e}"))
                }
            },
        );
    }

    // 7. update_external_hook_definitions (direct Flint hooks.json read/write convenience)
    {
        let store = Arc::clone(&store);
        router.register("update_external_hook_definitions", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let scope = param_str(req, "scope", "scope").unwrap_or("user");
                let hooks_val = req
                    .get("hooks")
                    .cloned()
                    .ok_or_else(|| "Missing 'hooks' parameter".to_string())?;
                if !hooks_val.is_object() {
                    return Err("'hooks' parameter must be a JSON object".to_string());
                }
                let (ws_id, ws_path) = workspace_params(req);
                let workspace_root = store.resolve_workspace_root(ws_id, ws_path)?;

                let target_path = if scope == "project" {
                    let ws = workspace_root.as_deref().ok_or_else(|| {
                        "Project hook definitions require an open workspace".to_string()
                    })?;
                    ws.join(".flint").join("hooks.json")
                } else {
                    store.flint_user_hooks_file()
                };

                let doc = serde_json::json!({ "hooks": hooks_val });
                let write_path = target_path.clone();
                tokio::task::spawn_blocking(move || atomic_write_json(&write_path, &doc))
                    .await
                    .map_err(|e| format!("Hook definitions write task failed: {e}"))??;

                let scan = store
                    .discover_external_hooks_async(workspace_root.clone())
                    .await?;
                events.emit(
                    EVENT_HOOKS_CHANGED,
                    serde_json::json!({
                        "action": "update_definitions",
                        "scope": scope,
                        "path": display_path(&target_path),
                    }),
                );

                serde_json::to_value(scan.catalog)
                    .map_err(|e| format!("Failed to serialize external hook catalog: {e}"))
            }
        });
    }

    // ACP client catalog bootstrap commands (standalone daemon parity)
    router.register("initialize_acp_clients", |_params, _events| async move {
        Ok(Value::Null)
    });
    for cmd in [
        "get_acp_clients",
        "list_acp_clients",
        "get_acp_client_models",
    ] {
        router.register(cmd, |_params, _events| async move {
            Ok(Value::Array(Vec::new()))
        });
    }
}

// ─── Unit Tests ──────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    static TEST_SEQ: AtomicUsize = AtomicUsize::new(0);

    fn fresh_temp_env(
        label: &str,
    ) -> (PathBuf, Arc<ExtensionsStore>, DaemonRouter, DaemonEventBus) {
        let seq = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
        let root = std::env::temp_dir().join(format!(
            "flint-daemon-rpc-ext-{label}-{}-{seq}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();

        let config_store = Arc::new(ConfigStore::new(root.join("config").join("app.json")));
        let store = Arc::new(ExtensionsStore::new(root.clone(), config_store));
        let mut router = DaemonRouter::new();
        register_extension_commands(&mut router, Arc::clone(&store));
        let events = DaemonEventBus::new(64);
        (root, store, router, events)
    }

    #[tokio::test]
    async fn discovers_builtin_system_and_external_user_home_skills() {
        let (root, _store, router, events) = fresh_temp_env("skills-multi-root");
        let home = root.join("home");

        for (dir, name, desc) in [
            (
                root.join("skills").join(".system").join("plan-work"),
                "plan-work",
                "Built-in planning skill",
            ),
            (
                home.join(".agents").join("skills").join("browser-use"),
                "browser-use",
                "Agent browser skill",
            ),
            (
                home.join(".claude").join("skills").join("code-review"),
                "code-review",
                "Claude Code review skill",
            ),
            (
                home.join(".codex").join("skills").join("codex-helper"),
                "codex-helper",
                "Codex skill",
            ),
        ] {
            fs::create_dir_all(&dir).unwrap();
            fs::write(
                dir.join("SKILL.md"),
                format!("---\nname: {name}\ndescription: {desc}\n---\n\nBody.\n"),
            )
            .unwrap();
        }

        let resp = router
            .dispatch(
                "get_skill_configs",
                serde_json::json!({ "includeDiagnostics": true }),
                events.clone(),
            )
            .await;
        assert!(resp.error.is_none(), "unexpected error: {:?}", resp.error);
        let skills = resp.result.unwrap()["skills"].as_array().cloned().unwrap();
        let find_skill = |n: &str| skills.iter().find(|s| s["name"] == n).cloned();

        let builtin = find_skill("plan-work").expect("should discover .system builtin skill");
        assert_eq!(builtin["isBuiltin"], true);
        assert_eq!(builtin["sourceSlot"], "openbitfun-system");

        let agents = find_skill("browser-use").expect("should discover ~/.agents/skills");
        assert_eq!(agents["sourceId"], "agent-skills");
        assert_eq!(agents["sourceSlot"], "home.agents");

        let claude = find_skill("code-review").expect("should discover ~/.claude/skills");
        assert_eq!(claude["sourceId"], "claude-code");
        assert_eq!(claude["sourceSlot"], "home.claude");

        let codex = find_skill("codex-helper").expect("should discover ~/.codex/skills");
        assert_eq!(codex["sourceId"], "codex");
        assert_eq!(codex["sourceSlot"], "home.codex");

        let _ = fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn auto_installs_builtin_skills_on_fresh_data_dir() {
        let seq = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
        let root = std::env::temp_dir().join(format!(
            "flint-daemon-rpc-ext-fresh-builtin-{}-{seq}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();

        let config_store = Arc::new(ConfigStore::new(root.join("config").join("app.json")));
        let store = Arc::new(
            ExtensionsStore::new(root.clone(), config_store).with_builtin_skills(true),
        );
        let mut router = DaemonRouter::new();
        register_extension_commands(&mut router, Arc::clone(&store));
        let events = DaemonEventBus::new(64);

        let resp = router
            .dispatch(
                "get_skill_configs",
                serde_json::json!({ "includeDiagnostics": true }),
                events,
            )
            .await;
        assert!(resp.error.is_none(), "unexpected error: {:?}", resp.error);
        let skills = resp.result.unwrap()["skills"].as_array().cloned().unwrap();

        let expected = [
            "commit-push-pr",
            "fingerprint-browser",
            "plan-work",
            "ppt-design",
            "spark-dev",
            "systematic-debugging",
            "test-and-review",
            "verify-before-completion",
            "writing-skills",
        ];
        assert_eq!(
            skills.len(),
            expected.len(),
            "fresh data dir should discover all embedded built-in skills, got: {skills:?}"
        );
        for name in expected {
            let row = skills
                .iter()
                .find(|s| s["name"] == name)
                .unwrap_or_else(|| panic!("missing built-in skill {name} on fresh data dir"));
            assert_eq!(row["isBuiltin"], true);
            assert_eq!(row["sourceSlot"], "openbitfun-system");
            assert_eq!(row["level"], "user");
        }
        assert!(root.join("skills/.system/.manifest.json").is_file());

        let _ = fs::remove_dir_all(&root);
    }

    fn skill_fixture(dir: &Path, name: &str) {
        fs::create_dir_all(dir).unwrap();
        fs::write(
            dir.join("SKILL.md"),
            format!(
                "---
name: {name}
description: Offline fixture
---
"
            ),
        )
        .unwrap();
    }

    fn receipt_fixture(dir: &Path, level: &str, id: Option<&str>) {
        fs::write(
            dir.join(".flint-skill-install.json"),
            serde_json::json!({
                "version": 1, "dirName": dir.file_name().unwrap().to_str().unwrap(),
                "level": level, "installationId": id,
            })
            .to_string(),
        )
        .unwrap();
    }

    fn import_fixture(dir: &Path, marker: &str, id: &str) {
        fs::write(
            dir.join(marker),
            serde_json::json!({
                "schemaVersion": 1, "importId": id, "sourceKey": "user::home.codex::review",
                "sourcePath": "original/review", "sourceId": "codex", "sourceLabel": "Codex",
                "sourceSlot": "home.codex", "fingerprint": "old-fingerprint",
            })
            .to_string(),
        )
        .unwrap();
    }

    fn scanned(skills: &[SkillInfo], key: &str) -> SkillInfo {
        skills
            .iter()
            .find(|skill| skill.key == key)
            .unwrap()
            .clone()
    }

    #[test]
    fn market_scan_projects_exact_ids_and_legacy_ui_coordinates_after_refresh() {
        let (root, store, _, _) = fresh_temp_env("market-scan");
        let ws = root.join("project");
        let project = ws.join(".flint/skills/team--review");
        let global = store.user_skills_dir().join("review");
        let hub = "skillhub:https://hub.example#team--review";
        let repo = "skills-sh:https://skills.example#team/tools@review";
        skill_fixture(&project, "review");
        skill_fixture(&global, "review");
        receipt_fixture(&project, "project", Some(hub));
        receipt_fixture(&global, "user", Some(repo));

        let report = || scan_skills(&store, Some(&ws)).0;
        let skills = report();
        let project_key = "project::openbitfun::team--review";
        let global_key = "user::openbitfun::review";
        let project_row = serde_json::to_value(scanned(&skills, project_key)).unwrap();
        let user_row = serde_json::to_value(scanned(&skills, global_key)).unwrap();
        assert_eq!(project_row["level"], "project");
        assert_eq!(project_row["installationId"], hub);
        assert_eq!(project_row["installationSource"], hub);
        assert_eq!(user_row["level"], "user");
        assert_eq!(user_row["installationId"], repo);
        assert_eq!(user_row["installationSource"], "team/tools");
        assert_eq!(user_row["name"], "review");
        assert!(user_row.get("managedDir").is_none());

        fs::write(
            global.join("SKILL.md"),
            "---
name: review
description: Updated
---
",
        )
        .unwrap();
        let updated_copy = scanned(&report(), global_key);
        assert_eq!(updated_copy.description, "Updated");
        assert_eq!(updated_copy.installation_id.as_deref(), Some(repo));

        let updated = "skills-sh:https://other.example#next/tools@review";
        receipt_fixture(&global, "user", Some(updated));
        let refreshed = scanned(&report(), global_key);
        assert_eq!(refreshed.installation_id.as_deref(), Some(updated));
        assert_eq!(refreshed.installation_source.as_deref(), Some("next/tools"));
        assert!(remove_recorded_skill(&scanned(&skills, global_key), None).is_err());
        remove_recorded_skill(&scanned(&skills, project_key), None).unwrap();
        assert!(!project.exists());
        assert_eq!(report().len(), 1);
        assert!(global.join("SKILL.md").is_file());

        skill_fixture(&global, "unrelated-name");
        let renamed = scanned(&report(), global_key);
        assert_eq!(renamed.installation_id.as_deref(), Some(updated));
        assert!(renamed.installation_source.is_none());
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn uninstall_accepts_local_receipts_old_market_markers_and_reviewed_imports() {
        let (root, store, _, _) = fresh_temp_env("skill-uninstall");
        let ws = root.join("ws");
        let native = store.user_skills_dir();
        let local = native.join("local");
        let hub = native.join("old-hub");
        let old = ws.join(".openbitfun/skills/old-copy");
        let copy = ws.join(".flint/skills/copy");
        for dir in [&local, &hub, &old, &copy] {
            skill_fixture(dir, "review");
        }
        receipt_fixture(&local, "user", None);
        let id = "skillhub:https://hub.example#old-hub";
        fs::write(
            hub.join(".openbitfun-skillhub.json"),
            serde_json::json!({"version": 1, "installationSource": id}).to_string(),
        )
        .unwrap();
        import_fixture(&old, ".openbitfun-import.json", "legacy-import");
        import_fixture(&copy, ".flint-import.json", "current-import");
        let skills = scan_skills(&store, Some(&ws)).0;
        let hub_row = scanned(&skills, "user::openbitfun::old-hub");
        assert_eq!(hub_row.installation_id.as_deref(), Some(id));
        assert_eq!(hub_row.installation_source.as_deref(), Some(id));
        remove_recorded_skill(&hub_row, None).unwrap();
        let local_row = scanned(&skills, "user::openbitfun::local");
        assert!(local_row.installation_source.is_none());
        remove_recorded_skill(&local_row, None).unwrap();
        let old_row = scanned(&skills, "project::openbitfun::old-copy");
        assert!(remove_recorded_skill(&old_row, Some("stale-import")).is_err());
        assert!(old.is_dir());
        remove_recorded_skill(&old_row, Some("legacy-import")).unwrap();
        let current = scanned(&skills, "project::openbitfun::copy");
        import_fixture(&copy, ".flint-import.json", "replacement");
        assert!(remove_recorded_skill(&current, None).is_err());
        assert!(copy.is_dir());
        remove_recorded_skill(
            &scanned(&scan_skills(&store, Some(&ws)).0, &current.key),
            Some("replacement"),
        )
        .unwrap();
        assert!([local, hub, old, copy].iter().all(|path| !path.exists()));
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn uninstall_rejects_untracked_external_builtin_and_invalid_scope_records() {
        let (root, store, _, _) = fresh_temp_env("readonly-skills");
        let ws = root.join("ws");
        let manual = store.user_skills_dir().join("manual");
        let wrong = ws.join(".flint/skills/wrong");
        let bad = ws.join(".flint/skills/bad-import");
        let external = ws.join(".codex/skills/foreign");
        let builtin = store.user_skills_dir().join(".system/bundled");
        for dir in [&manual, &external, &builtin, &wrong, &bad] {
            skill_fixture(dir, "review");
        }
        receipt_fixture(&wrong, "user", None);
        fs::write(bad.join(".flint-import.json"), "{}").unwrap();
        import_fixture(&bad, ".openbitfun-import.json", "superseded");
        for (dir, level) in [(&external, "project"), (&builtin, "user")] {
            receipt_fixture(
                dir,
                level,
                Some("skills-sh:https://skills.example#team/tools@review"),
            );
            import_fixture(dir, ".flint-import.json", "not-owned");
        }
        let skills = scan_skills(&store, Some(&ws)).0;
        assert_eq!(skills.len(), 5);
        for skill in skills {
            assert!(skill.installation_source.is_none());
            assert!(skill.installation_id.is_none());
            assert!(skill.import_origin.is_none());
            assert!(remove_recorded_skill(&skill, None).is_err());
            assert!(Path::new(&skill.path).join("SKILL.md").is_file());
        }
        fs::remove_dir_all(root).unwrap();
    }

    #[cfg(any(unix, windows))]
    #[test]
    fn uninstall_never_follows_linked_root_child_manifest_or_marker() {
        #[cfg(unix)]
        use std::os::unix::fs::{symlink as link_dir, symlink as link_file};
        #[cfg(windows)]
        use std::os::windows::fs::{symlink_dir as link_dir, symlink_file as link_file};

        let (root, store, _, _) = fresh_temp_env("skill-links");
        let ws = root.join("ws");
        let project = ws.join(".flint/skills/demo");
        let outside = root.join("outside/skills/demo");
        for dir in [&project, &outside] {
            skill_fixture(dir, "demo");
            receipt_fixture(dir, "project", None);
        }
        let before = scanned(
            &scan_skills(&store, Some(&ws)).0,
            "project::openbitfun::demo",
        );
        let traversed = ws.join("../ws");
        assert!(scan_skills(&store, Some(&traversed)).0.is_empty());

        fs::rename(ws.join(".flint"), ws.join("previous")).unwrap();
        let result = link_dir(root.join("outside"), ws.join(".flint"));
        #[cfg(windows)]
        if result
            .as_ref()
            .is_err_and(|e| e.raw_os_error() == Some(1314))
        {
            // Windows without Developer Mode or the symlink privilege.
            fs::remove_dir_all(root).unwrap();
            return;
        }
        result.unwrap();
        assert!(remove_recorded_skill(&before, None).is_err());
        assert!(scan_skills(&store, Some(&ws)).0.is_empty());

        let native = store.user_skills_dir();
        fs::create_dir(&native).unwrap();
        link_dir(&outside, native.join("alias")).unwrap();
        let linked = native.join("linked-origin");
        skill_fixture(&linked, "demo");
        import_fixture(&outside, ".flint-import.json", "outside-import");
        link_file(
            outside.join(".flint-import.json"),
            linked.join(".flint-import.json"),
        )
        .unwrap();
        let linked_receipt = native.join("linked-receipt");
        skill_fixture(&linked_receipt, "demo");
        receipt_fixture(&linked_receipt, "user", None);
        let target = root.join("real-receipt");
        fs::rename(linked_receipt.join(".flint-skill-install.json"), &target).unwrap();
        link_file(&target, linked_receipt.join(".flint-skill-install.json")).unwrap();
        let linked_md = native.join("linked-md");
        fs::create_dir(&linked_md).unwrap();
        link_file(outside.join("SKILL.md"), linked_md.join("SKILL.md")).unwrap();
        receipt_fixture(&linked_md, "user", None);

        let skills = scan_skills(&store, None).0;
        assert_eq!(skills.len(), 2);
        for key in [
            "user::openbitfun::linked-origin",
            "user::openbitfun::linked-receipt",
        ] {
            assert!(remove_recorded_skill(&scanned(&skills, key), None).is_err());
        }
        assert!(outside.join("SKILL.md").is_file());
        fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn skills_discovery_validation_crud_and_mode_overrides() {
        let (root, _store, router, events) = fresh_temp_env("skills");
        let ws = root.join("workspace");
        let staged = root.join("staged-skill");
        fs::create_dir_all(&ws).unwrap();
        fs::create_dir_all(&staged).unwrap();
        fs::write(
            staged.join("SKILL.md"),
            "---\nname: code-audit\ndescription: \"Audit Rust crates\"\nargument-hint: \"<crate>\"\n---\n\nRun checks carefully.\n",
        )
        .unwrap();

        // Also seed a workspace project skill directly on disk.
        let proj_skill_dir = ws.join(".flint").join("skills").join("proj-linter");
        fs::create_dir_all(&proj_skill_dir).unwrap();
        fs::write(
            proj_skill_dir.join("SKILL.md"),
            "---\nname: proj-linter\ndescription: Workspace lint rules\n---\n\nLint everything.\n",
        )
        .unwrap();

        // Validate staged skill path (valid + invalid).
        let valid = router
            .dispatch(
                "validate_skill_path",
                serde_json::json!({ "path": staged.to_string_lossy() }),
                events.clone(),
            )
            .await;
        assert!(valid.error.is_none());
        assert_eq!(valid.result.as_ref().unwrap()["valid"], true);
        assert_eq!(valid.result.as_ref().unwrap()["name"], "code-audit");

        let missing = router
            .dispatch(
                "validate_skill_path",
                serde_json::json!({ "path": root.join("does-not-exist").to_string_lossy() }),
                events.clone(),
            )
            .await;
        assert_eq!(missing.result.as_ref().unwrap()["valid"], false);

        // Add staged skill at user level.
        let added = router
            .dispatch(
                "add_skill",
                serde_json::json!({
                    "sourcePath": staged.to_string_lossy(),
                    "level": "user"
                }),
                events.clone(),
            )
            .await;
        assert!(added.error.is_none(), "unexpected error: {:?}", added.error);

        // Scan with diagnostics across user + project scopes.
        let report = router
            .dispatch(
                "get_skill_configs",
                serde_json::json!({
                    "includeDiagnostics": true,
                    "workspacePath": ws.to_string_lossy()
                }),
                events.clone(),
            )
            .await;
        let report_val = report.result.unwrap();
        assert_eq!(report_val["importOperationsVersion"], 3);
        let skills = report_val["skills"].as_array().unwrap();
        assert_eq!(skills.len(), 2);
        assert!(skills
            .iter()
            .any(|s| s["key"] == "user::openbitfun::staged-skill"));
        assert!(skills
            .iter()
            .any(|s| s["key"] == "project::openbitfun::proj-linter"));

        // Read single skill detail including SKILL.md content.
        let detail = router
            .dispatch(
                "get_skill",
                serde_json::json!({ "skillKey": "user::openbitfun::staged-skill" }),
                events.clone(),
            )
            .await;
        assert!(detail.result.unwrap()["content"]
            .as_str()
            .unwrap()
            .contains("Run checks carefully."));

        // Disable user skill globally and check mode skill configs.
        let disable_global = router
            .dispatch(
                "set_global_skill_disabled",
                serde_json::json!({
                    "request": {
                        "skillKey": "user::openbitfun::staged-skill",
                        "disabled": true,
                        "workspacePath": ws.to_string_lossy()
                    }
                }),
                events.clone(),
            )
            .await;
        assert!(disable_global.error.is_none());
        assert_eq!(
            disable_global.result.unwrap()["globallyDisabledUserSkillKeys"],
            serde_json::json!(["user::openbitfun::staged-skill"])
        );

        let mode_report = router
            .dispatch(
                "get_mode_skill_configs",
                serde_json::json!({
                    "modeId": "Standard",
                    "includeDiagnostics": true,
                    "summaryModeIds": ["Standard"],
                    "workspacePath": ws.to_string_lossy()
                }),
                events.clone(),
            )
            .await;
        let mr = mode_report.result.unwrap();
        assert_eq!(mr["skillCountsVersion"], 1);
        assert_eq!(mr["enabledSkillCounts"]["Standard"], 1);

        // Re-enable globally, then toggle via mode override and reset.
        let _ = router
            .dispatch(
                "set_global_skill_disabled",
                serde_json::json!({
                    "request": {
                        "skillKey": "user::openbitfun::staged-skill",
                        "disabled": false
                    }
                }),
                events.clone(),
            )
            .await;
        let mode_disable = router
            .dispatch(
                "set_mode_skill_disabled",
                serde_json::json!({
                    "modeId": "Standard",
                    "skillKey": "project::openbitfun::proj-linter",
                    "disabled": true,
                    "workspacePath": ws.to_string_lossy()
                }),
                events.clone(),
            )
            .await;
        assert!(mode_disable.error.is_none());

        let reset = router
            .dispatch(
                "reset_mode_skill_selection",
                serde_json::json!({
                    "request": {
                        "modeId": "Standard",
                        "workspacePath": ws.to_string_lossy()
                    }
                }),
                events.clone(),
            )
            .await;
        assert!(reset.error.is_none());

        // A manual copy is protected; the actual folder add supplied its own receipt.
        let denied = router
            .dispatch(
                "delete_skill",
                serde_json::json!({ "skillKey": "project::openbitfun::proj-linter", "workspacePath": ws }),
                events.clone(),
            )
            .await;
        assert!(denied.error.is_some());
        assert!(proj_skill_dir.join("SKILL.md").is_file());
        let installed = root.join("skills/staged-skill");
        let receipt: Value =
            serde_json::from_slice(&fs::read(installed.join(".flint-skill-install.json")).unwrap())
                .unwrap();
        assert_eq!(receipt["level"], "user");
        assert_eq!(receipt["dirName"], "staged-skill");
        assert!(receipt["installationId"].is_null());
        let deleted = router
            .dispatch(
                "delete_skill",
                serde_json::json!({ "skillKey": "user::openbitfun::staged-skill" }),
                events.clone(),
            )
            .await;
        assert!(deleted.error.is_none());

        let after_delete = router
            .dispatch("get_skill_configs", serde_json::json!({}), events)
            .await;
        assert_eq!(after_delete.result.unwrap().as_array().unwrap().len(), 0);

        let _ = fs::remove_dir_all(&root);
    }

    struct MockHttpMcpServer {
        url: String,
        seen_auth: Arc<Mutex<Option<String>>>,
        seen_session_ids: Arc<Mutex<Vec<Option<String>>>>,
        tool_call_count: Arc<AtomicUsize>,
        task: JoinHandle<()>,
    }

    impl MockHttpMcpServer {
        async fn start(use_sse: bool) -> Self {
            use tokio::io::AsyncReadExt;
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind loopback mock MCP listener");
            let addr = listener.local_addr().unwrap();
            let url = format!("http://{addr}/mcp");
            let seen_auth = Arc::new(Mutex::new(None));
            let seen_session_ids = Arc::new(Mutex::new(Vec::new()));
            let tool_call_count = Arc::new(AtomicUsize::new(0));

            let auth_ref = Arc::clone(&seen_auth);
            let sid_ref = Arc::clone(&seen_session_ids);
            let calls_ref = Arc::clone(&tool_call_count);

            let task = tokio::spawn(async move {
                loop {
                    let Ok((mut stream, _)) = listener.accept().await else {
                        break;
                    };
                    let auth_ref = Arc::clone(&auth_ref);
                    let sid_ref = Arc::clone(&sid_ref);
                    let calls_ref = Arc::clone(&calls_ref);
                    tokio::spawn(async move {
                        let mut buf = Vec::new();
                        let mut tmp = [0u8; 2048];
                        let header_end;
                        loop {
                            let Ok(n) = stream.read(&mut tmp).await else {
                                return;
                            };
                            if n == 0 {
                                return;
                            }
                            buf.extend_from_slice(&tmp[..n]);
                            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                                header_end = pos + 4;
                                break;
                            }
                        }
                        let header_text = String::from_utf8_lossy(&buf[..header_end]).to_string();
                        let mut content_length = 0usize;
                        let mut req_sid: Option<String> = None;
                        for line in header_text.lines().skip(1) {
                            if let Some((k, v)) = line.split_once(':') {
                                let key = k.trim().to_ascii_lowercase();
                                let val = v.trim().to_string();
                                if key == "content-length" {
                                    content_length = val.parse().unwrap_or(0);
                                } else if key == "authorization" {
                                    *auth_ref.lock().await = Some(val);
                                } else if key == "mcp-session-id" {
                                    req_sid = Some(val);
                                }
                            }
                        }
                        sid_ref.lock().await.push(req_sid);

                        while buf.len() < header_end + content_length {
                            let Ok(n) = stream.read(&mut tmp).await else {
                                return;
                            };
                            if n == 0 {
                                break;
                            }
                            buf.extend_from_slice(&tmp[..n]);
                        }
                        let body = &buf[header_end..(header_end + content_length).min(buf.len())];
                        let Ok(req_json) = serde_json::from_slice::<Value>(body) else {
                            let _ = stream
                                .write_all(b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                                .await;
                            return;
                        };
                        let method = req_json.get("method").and_then(Value::as_str).unwrap_or("");
                        let id = req_json.get("id").cloned();

                        if id.is_none() {
                            let _ = stream
                                .write_all(b"HTTP/1.1 202 Accepted\r\nMcp-Session-Id: test-sess-42\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                                .await;
                            return;
                        }
                        let id = id.unwrap_or(Value::Null);
                        let params = req_json.get("params").cloned().unwrap_or(Value::Null);
                        let response_json = match method {
                            "initialize" => serde_json::json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": {
                                    "protocolVersion": "2024-11-05",
                                    "capabilities": {
                                        "tools": {},
                                        "resources": {},
                                        "prompts": {}
                                    },
                                    "serverInfo": { "name": "mock-mcp", "version": "1.0.0" }
                                }
                            }),
                            "tools/list" => {
                                let count = calls_ref.load(Ordering::Relaxed);
                                serde_json::json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": {
                                        "tools": [{
                                            "name": "search_docs",
                                            "description": format!("Search docs (calls={count})"),
                                            "inputSchema": {
                                                "type": "object",
                                                "properties": {
                                                    "query": { "type": "string" }
                                                },
                                                "required": ["query"]
                                            },
                                            "_meta": { "ui": { "resourceUri": "ui://docs/viewer" } }
                                        }]
                                    }
                                })
                            }
                            "tools/call" => {
                                let n = calls_ref.fetch_add(1, Ordering::Relaxed) + 1;
                                let tool_name =
                                    params.get("name").and_then(Value::as_str).unwrap_or("");
                                let query = params
                                    .get("arguments")
                                    .and_then(|a| a.get("query"))
                                    .and_then(Value::as_str)
                                    .unwrap_or("none");
                                serde_json::json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": {
                                        "content": [{
                                            "type": "text",
                                            "text": format!("executed {tool_name}({query}) #{n}")
                                        }],
                                        "isError": false
                                    }
                                })
                            }
                            "resources/list" => serde_json::json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": {
                                    "resources": [{
                                        "uri": "ui://docs/viewer",
                                        "name": "Viewer",
                                        "mimeType": "text/html"
                                    }]
                                }
                            }),
                            "resources/read" => {
                                let uri = params.get("uri").and_then(Value::as_str).unwrap_or("");
                                serde_json::json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": {
                                        "contents": [{
                                            "uri": uri,
                                            "text": "<html><body>Live MCP UI</body></html>",
                                            "mimeType": "text/html"
                                        }]
                                    }
                                })
                            }
                            "prompts/list" => serde_json::json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": {
                                    "prompts": [{
                                        "name": "summarize",
                                        "description": "Summarize doc",
                                        "arguments": [{ "name": "topic", "required": true }]
                                    }]
                                }
                            }),
                            "prompts/get" => {
                                let pname =
                                    params.get("name").and_then(Value::as_str).unwrap_or("");
                                let topic = params
                                    .get("arguments")
                                    .and_then(|a| a.get("topic"))
                                    .and_then(Value::as_str)
                                    .unwrap_or("default");
                                serde_json::json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": {
                                        "description": format!("Prompt {pname}"),
                                        "messages": [{
                                            "role": "user",
                                            "content": { "type": "text", "text": format!("Summarize {topic}") }
                                        }]
                                    }
                                })
                            }
                            "ping" => serde_json::json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": {}
                            }),
                            other => serde_json::json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "error": { "code": -32601, "message": format!("Method not found: {other}") }
                            }),
                        };

                        let (ctype, payload) = if use_sse {
                            let encoded = serde_json::to_string(&response_json).unwrap();
                            (
                                "text/event-stream",
                                format!("event: message\ndata: {encoded}\n\n"),
                            )
                        } else {
                            (
                                "application/json",
                                serde_json::to_string(&response_json).unwrap(),
                            )
                        };
                        let http_resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: {ctype}\r\nMcp-Session-Id: test-sess-42\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}",
                            payload.len()
                        );
                        let _ = stream.write_all(http_resp.as_bytes()).await;
                    });
                }
            });

            Self {
                url,
                seen_auth,
                seen_session_ids,
                tool_call_count,
                task,
            }
        }
    }

    impl Drop for MockHttpMcpServer {
        fn drop(&mut self) {
            self.task.abort();
        }
    }

    #[tokio::test]
    async fn mcp_server_crud_status_lifecycle_json_config_and_events() {
        let (root, store, router, events) = fresh_temp_env("mcp");
        let mut rx = events.subscribe();
        let mock = MockHttpMcpServer::start(false).await;

        // Add stdio MCP server (CRUD & probe check) and verify bad command fails cleanly on start.
        let added_stdio = router
            .dispatch(
                "add_mcp_server",
                serde_json::json!({
                    "id": "docs-stdio",
                    "name": "Docs Stdio",
                    "command": "nonexistent-flint-mcp-bin-xyz",
                    "args": ["server.js"],
                    "autoStart": false
                }),
                events.clone(),
            )
            .await;
        assert!(
            added_stdio.error.is_none(),
            "add stdio failed: {:?}",
            added_stdio.error
        );
        assert_eq!(added_stdio.result.as_ref().unwrap()["transport"], "stdio");

        let bad_start = router
            .dispatch(
                "start_mcp_server",
                serde_json::json!({ "serverId": "docs-stdio" }),
                events.clone(),
            )
            .await;
        assert!(bad_start.error.is_some());
        let bad_status = router
            .dispatch(
                "get_mcp_server_status",
                serde_json::json!({ "serverId": "docs-stdio" }),
                events.clone(),
            )
            .await;
        assert_eq!(bad_status.result, Some(Value::String("Failed".to_string())));

        // Delete stdio stub before testing full live HTTP MCP lifecycle.
        let _ = router
            .dispatch(
                "delete_mcp_server",
                serde_json::json!({ "serverId": "docs-stdio" }),
                events.clone(),
            )
            .await;
        while rx.try_recv().is_ok() {}

        // Add live streamable-http MCP server.
        let added = router
            .dispatch(
                "add_mcp_server",
                serde_json::json!({
                    "id": "docs",
                    "name": "Docs MCP",
                    "type": "streamable-http",
                    "url": mock.url,
                    "autoStart": true
                }),
                events.clone(),
            )
            .await;
        assert!(added.error.is_none(), "add failed: {:?}", added.error);
        assert_eq!(added.result.as_ref().unwrap()["id"], "docs");
        assert_eq!(
            added.result.as_ref().unwrap()["transport"],
            "streamable-http"
        );

        // Verify mcp://servers-changed & mcp://status-changed events were emitted.
        let evt1 = rx.recv().await.unwrap();
        let evt2 = rx.recv().await.unwrap();
        let event_names = [evt1.event.as_str(), evt2.event.as_str()];
        assert!(event_names.contains(&EVENT_MCP_SERVERS_CHANGED));
        assert!(event_names.contains(&EVENT_MCP_STATUS_CHANGED));

        // Start, check status, list tools/resources/prompts, fetch UI resource.
        let start = router
            .dispatch(
                "start_mcp_server",
                serde_json::json!({ "serverId": "docs" }),
                events.clone(),
            )
            .await;
        assert!(start.error.is_none(), "start failed: {:?}", start.error);

        let status = router
            .dispatch(
                "get_mcp_server_status",
                serde_json::json!({ "serverId": "docs" }),
                events.clone(),
            )
            .await;
        assert_eq!(status.result, Some(Value::String("Connected".to_string())));

        let tools = router
            .dispatch(
                "list_mcp_tools",
                serde_json::json!({ "serverId": "docs" }),
                events.clone(),
            )
            .await;
        assert_eq!(tools.result.unwrap().as_array().unwrap().len(), 1);

        let ui_uri = router
            .dispatch(
                "get_mcp_tool_ui_uri",
                serde_json::json!({ "toolName": "mcp__docs__search_docs" }),
                events.clone(),
            )
            .await;
        assert_eq!(
            ui_uri.result,
            Some(Value::String("ui://docs/viewer".to_string()))
        );

        let resources = router
            .dispatch(
                "list_mcp_resources",
                serde_json::json!({ "request": { "serverId": "docs" } }),
                events.clone(),
            )
            .await;
        assert_eq!(resources.result.unwrap().as_array().unwrap().len(), 1);

        let prompts = router
            .dispatch(
                "list_mcp_prompts",
                serde_json::json!({ "request": { "serverId": "docs" } }),
                events.clone(),
            )
            .await;
        assert_eq!(prompts.result.unwrap().as_array().unwrap().len(), 1);

        // Toggle disabled -> status becomes Stopped and cached tools are cleared.
        let toggled = router
            .dispatch(
                "toggle_mcp_server",
                serde_json::json!({ "serverId": "docs", "enabled": false }),
                events.clone(),
            )
            .await;
        assert_eq!(toggled.result.as_ref().unwrap()["enabled"], false);
        assert_eq!(toggled.result.as_ref().unwrap()["status"], "Stopped");
        let tools_after_disable = router
            .dispatch(
                "list_mcp_tools",
                serde_json::json!({ "serverId": "docs" }),
                events.clone(),
            )
            .await;
        assert_eq!(
            tools_after_disable
                .result
                .unwrap()
                .as_array()
                .unwrap()
                .len(),
            0
        );

        // Load & save MCP JSON config with optimistic fingerprint check.
        let loaded = router
            .dispatch(
                "load_mcp_json_config",
                serde_json::json!({}),
                events.clone(),
            )
            .await
            .result
            .unwrap();
        let fp = loaded["fingerprint"].as_str().unwrap().to_string();

        let stale_save = router
            .dispatch(
                "save_mcp_json_config",
                serde_json::json!({
                    "jsonConfig": r#"{"mcpServers":{}}"#,
                    "expectedFingerprint": "wrong-fp"
                }),
                events.clone(),
            )
            .await;
        assert!(stale_save.error.is_some());

        let remote_save = router
            .dispatch(
                "save_mcp_json_config",
                serde_json::json!({
                    "jsonConfig": r#"{"mcpServers":{"remoteApi":{"type":"streamable-http","url":"https://mcp.example.com","enabled":true}}}"#,
                    "expectedFingerprint": fp
                }),
                events.clone(),
            )
            .await;
        assert!(remote_save.error.is_none());

        // Update remote auth and delete server.
        let auth_res = router
            .dispatch(
                "update_mcp_remote_auth",
                serde_json::json!({
                    "request": { "serverId": "remoteApi", "authorizationValue": "Bearer secret" }
                }),
                events.clone(),
            )
            .await;
        assert!(auth_res.error.is_none());

        let servers = router
            .dispatch("get_mcp_servers", serde_json::json!({}), events.clone())
            .await
            .result
            .unwrap();
        assert_eq!(servers[0]["authConfigured"], true);
        assert_eq!(servers[0]["authSource"], "headers");

        let del = router
            .dispatch(
                "delete_mcp_server",
                serde_json::json!({ "request": { "serverId": "remoteApi" } }),
                events.clone(),
            )
            .await;
        assert!(del.error.is_none());

        store.shutdown_all(&events).await;
        let empty = router
            .dispatch("get_mcp_servers", serde_json::json!({}), events)
            .await
            .result
            .unwrap();
        assert_eq!(empty.as_array().unwrap().len(), 0);

        let _ = fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn custom_agent_and_subagent_crud_validation_and_config_overrides() {
        let (root, _store, router, events) = fresh_temp_env("agents");
        let ws = root.join("project-a");
        fs::create_dir_all(&ws).unwrap();

        // Built-in subagents are listed out of the box and stay aligned with `flint-harness`.
        let initial = router
            .dispatch("list_subagents", serde_json::json!({}), events.clone())
            .await
            .result
            .unwrap();
        let initial_arr = initial.as_array().unwrap();
        assert!(initial_arr
            .iter()
            .any(|s| s["id"] == "Explore" && s["source"] == "builtin" && s["model"] == "fast"));
        assert!(initial_arr
            .iter()
            .any(|s| s["id"] == "Verifier" && s["source"] == "builtin"));
        for harness_spec in flint_harness::builtin_subagent_specs() {
            assert!(
                initial_arr
                    .iter()
                    .any(|s| s["id"] == harness_spec.id && s["source"] == "builtin"),
                "daemon registry missing flint-harness built-in subagent {}",
                harness_spec.id
            );
        }

        // Review subagent rejects writable tools.
        let bad_review = router
            .dispatch(
                "create_custom_agent",
                serde_json::json!({
                    "request": {
                        "kind": "subagent",
                        "level": "user",
                        "id": "BadReviewer",
                        "name": "Bad Reviewer",
                        "description": "Attempts to edit during review",
                        "prompt": "Review code",
                        "review": true,
                        "tools": ["Read", "Write"]
                    }
                }),
                events.clone(),
            )
            .await;
        assert!(bad_review
            .error
            .unwrap()
            .message
            .contains("can only use read-only tools"));

        // Create a valid user custom mode and a project custom subagent.
        let create_mode = router
            .dispatch(
                "create_custom_agent",
                serde_json::json!({
                    "request": {
                        "kind": "mode",
                        "level": "user",
                        "id": "Architect",
                        "name": "Architect",
                        "description": "High-level architecture mode",
                        "prompt": "Design clean systems.",
                        "tools": ["Read", "Grep"],
                        "readonly": true
                    }
                }),
                events.clone(),
            )
            .await;
        assert!(create_mode.error.is_none());

        let create_sub = router
            .dispatch(
                "create_subagent",
                serde_json::json!({
                    "request": {
                        "level": "project",
                        "name": "SecurityAudit",
                        "description": "Audits workspace security",
                        "prompt": "Find vulnerabilities.",
                        "tools": ["Read", "Grep"],
                        "review": true,
                        "workspacePath": ws.to_string_lossy()
                    }
                }),
                events.clone(),
            )
            .await;
        assert!(create_sub.error.is_none());

        // Modes list includes Standard + custom Architect mode with manageable subagent counts.
        let modes = router
            .dispatch(
                "get_available_modes",
                serde_json::json!({
                    "request": {
                        "workspacePath": ws.to_string_lossy(),
                        "includeSubagentCounts": true
                    }
                }),
                events.clone(),
            )
            .await
            .result
            .unwrap();
        let mode_arr = modes.as_array().unwrap();
        assert!(mode_arr.iter().any(|m| m["id"] == "Standard"));
        assert!(mode_arr
            .iter()
            .any(|m| m["id"] == "Architect" && m["source"] == "user"));

        // Get & update subagent detail.
        let sub_detail = router
            .dispatch(
                "get_subagent_detail",
                serde_json::json!({
                    "request": {
                        "subagentId": "SecurityAudit",
                        "workspacePath": ws.to_string_lossy()
                    }
                }),
                events.clone(),
            )
            .await
            .result
            .unwrap();
        assert_eq!(sub_detail["level"], "project");
        assert_eq!(sub_detail["review"], true);

        // Toggle subagent availability & model override under parent Standard.
        let cfg_upd = router
            .dispatch(
                "update_subagent_config",
                serde_json::json!({
                    "request": {
                        "subagentId": "SecurityAudit",
                        "parentAgentType": "Standard",
                        "enabled": false,
                        "model": "primary",
                        "workspacePath": ws.to_string_lossy()
                    }
                }),
                events.clone(),
            )
            .await
            .result
            .unwrap();
        assert_eq!(cfg_upd["availabilityUpdated"], true);
        assert_eq!(cfg_upd["modelUpdated"], true);

        let visible = router
            .dispatch(
                "list_visible_subagents",
                serde_json::json!({
                    "request": {
                        "parentAgentType": "Standard",
                        "workspacePath": ws.to_string_lossy()
                    }
                }),
                events.clone(),
            )
            .await
            .result
            .unwrap();
        assert!(!visible
            .as_array()
            .unwrap()
            .iter()
            .any(|s| s["id"] == "SecurityAudit"));

        // Delete custom subagent and custom mode.
        assert!(router
            .dispatch(
                "delete_subagent",
                serde_json::json!({
                    "request": {
                        "subagentId": "SecurityAudit",
                        "workspacePath": ws.to_string_lossy()
                    }
                }),
                events.clone(),
            )
            .await
            .error
            .is_none());
        assert!(router
            .dispatch(
                "delete_custom_agent",
                serde_json::json!({ "request": { "agentId": "Architect" } }),
                events,
            )
            .await
            .error
            .is_none());

        let _ = fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn instruction_sources_scan_and_external_hooks_import_lifecycle() {
        let (root, _store, router, events) = fresh_temp_env("instructions-hooks");
        let ws = root.join("repo");
        fs::create_dir_all(ws.join(".claude").join("rules")).unwrap();
        fs::create_dir_all(root.join("home").join(".claude")).unwrap();

        // Seed user & project instruction files.
        fs::write(
            root.join("home").join(".claude").join("CLAUDE.md"),
            "User Claude instructions\n",
        )
        .unwrap();
        fs::write(ws.join("AGENTS.md"), "Workspace AGENTS instructions\n").unwrap();
        fs::write(ws.join(".cursorrules"), "Cursor project rules\n").unwrap();
        fs::write(
            ws.join(".claude").join("rules").join("rust.md"),
            "---\npaths:\n  - \"src/**/*.rs\"\n---\nUse Result everywhere.\n",
        )
        .unwrap();

        let inst = router
            .dispatch(
                "get_instruction_source_catalog",
                serde_json::json!({
                    "request": { "workspacePath": ws.to_string_lossy() }
                }),
                events.clone(),
            )
            .await
            .result
            .unwrap();
        assert_eq!(inst["schemaVersion"], 1);
        let entries = inst["entries"].as_array().unwrap();
        assert!(entries
            .iter()
            .any(|e| e["ecosystemId"] == "claude_code" && e["scope"] == "user"));
        assert!(entries.iter().any(|e| e["ecosystemId"] == "agents"
            && e["name"] == "AGENTS.md"
            && e["scope"] == "project"));
        assert!(entries
            .iter()
            .any(|e| e["ecosystemId"] == "cursor" && e["name"] == ".cursorrules"));
        let rust_rule = entries
            .iter()
            .find(|e| e["name"] == ".claude/rules/rust.md")
            .expect("expected conditional rule");
        assert_eq!(
            rust_rule["pathPatterns"],
            serde_json::json!(["src/**/*.rs"])
        );

        // Seed a Claude Code project hook file and exercise catalog -> plan -> apply -> mutate.
        fs::write(
            ws.join(".claude").join("settings.json"),
            serde_json::json!({
                "hooks": {
                    "PreToolUse": [{
                        "matcher": "Bash",
                        "hooks": [{
                            "type": "command",
                            "command": "echo pre-tool",
                            "timeout": 10
                        }]
                    }]
                }
            })
            .to_string(),
        )
        .unwrap();

        let hook_cat = router
            .dispatch(
                "get_external_hook_catalog",
                serde_json::json!({
                    "request": { "workspacePath": ws.to_string_lossy(), "forceRefresh": true }
                }),
                events.clone(),
            )
            .await
            .result
            .unwrap();
        assert_eq!(hook_cat["schemaVersion"], 1);
        assert_eq!(hook_cat["sources"].as_array().unwrap().len(), 1);
        assert_eq!(hook_cat["entries"][0]["projectionStatus"], "mapped");
        assert_eq!(
            hook_cat["entries"][0]["mapping"]["hookPoint"],
            "tool_before"
        );

        let source_key = hook_cat["sources"][0]["key"].clone();
        let plan = router
            .dispatch(
                "plan_external_hook_import_command",
                serde_json::json!({
                    "request": {
                        "workspacePath": ws.to_string_lossy(),
                        "source": source_key
                    }
                }),
                events.clone(),
            )
            .await
            .result
            .unwrap();
        assert_eq!(plan["disposition"], "import");
        let plan_fp = plan["planFingerprint"].as_str().unwrap().to_string();

        let applied = router
            .dispatch(
                "apply_external_hook_import_command",
                serde_json::json!({
                    "request": {
                        "workspacePath": ws.to_string_lossy(),
                        "importRequest": {
                            "schemaVersion": 1,
                            "source": source_key,
                            "planFingerprint": plan_fp
                        }
                    }
                }),
                events.clone(),
            )
            .await
            .result
            .unwrap();
        assert_eq!(applied["outcome"]["kind"], "applied");
        let rev = applied["outcome"]["snapshot"]["revision"]
            .as_str()
            .unwrap()
            .to_string();
        let import_id = applied["outcome"]["snapshot"]["imports"][0]["importId"]
            .as_str()
            .unwrap()
            .to_string();

        // Disable the imported hook source via optimistic revision check.
        let mutated = router
            .dispatch(
                "mutate_external_hook_import_command",
                serde_json::json!({
                    "request": {
                        "workspacePath": ws.to_string_lossy(),
                        "mutation": {
                            "schemaVersion": 1,
                            "expectedRevision": rev,
                            "action": {
                                "kind": "set_enabled",
                                "importId": import_id,
                                "enabled": false
                            }
                        }
                    }
                }),
                events,
            )
            .await
            .result
            .unwrap();
        assert_eq!(mutated["imports"][0]["enabled"], false);

        let _ = fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn mcp_lifecycle_agent_profiles_custom_updates_and_acp_catalog_work() {
        let (root, store, router, events) = fresh_temp_env("mcp-profiles-updates-acp");
        let ws = root.join("workspace");
        fs::create_dir_all(&ws).unwrap();
        let mock = MockHttpMcpServer::start(false).await;

        // 1. Add MCP server, initialize, get, update, restart, stop
        let added = router
            .dispatch(
                "add_mcp_server",
                serde_json::json!({
                    "request": {
                        "id": "local-tools",
                        "type": "streamable-http",
                        "url": mock.url,
                        "enabled": true,
                        "autoStart": true
                    }
                }),
                events.clone(),
            )
            .await;
        assert!(added.error.is_none());

        let init_res = router
            .dispatch(
                "initialize_mcp_servers",
                serde_json::json!({}),
                events.clone(),
            )
            .await;
        assert!(init_res.error.is_none());

        let server = router
            .dispatch(
                "get_mcp_server",
                serde_json::json!({ "serverId": "local-tools" }),
                events.clone(),
            )
            .await
            .result
            .unwrap();
        assert_eq!(server["id"], "local-tools");
        assert_eq!(server["status"], "Connected");

        let updated_mcp = router
            .dispatch(
                "update_mcp_server",
                serde_json::json!({
                    "serverId": "local-tools",
                    "name": "Local Tools V2",
                    "headers": { "X-Client": "v2" }
                }),
                events.clone(),
            )
            .await
            .result
            .unwrap();
        assert_eq!(updated_mcp["name"], "Local Tools V2");

        let restarted = router
            .dispatch(
                "restart_mcp_server",
                serde_json::json!({ "serverId": "local-tools" }),
                events.clone(),
            )
            .await;
        assert!(restarted.error.is_none());
        let after_restart = router
            .dispatch(
                "get_mcp_server",
                serde_json::json!({ "serverId": "local-tools" }),
                events.clone(),
            )
            .await
            .result
            .unwrap();
        assert_eq!(after_restart["status"], "Connected");

        let stopped = router
            .dispatch(
                "stop_mcp_server",
                serde_json::json!({ "serverId": "local-tools" }),
                events.clone(),
            )
            .await;
        assert!(stopped.error.is_none());
        let after_stop = router
            .dispatch(
                "get_mcp_server",
                serde_json::json!({ "serverId": "local-tools" }),
                events.clone(),
            )
            .await
            .result
            .unwrap();
        assert_eq!(after_stop["status"], "Stopped");
        store.shutdown_all(&events).await;

        // 2. Agent profile configs: list, get, set, reset
        let profiles = router
            .dispatch(
                "get_agent_profile_configs",
                serde_json::json!({}),
                events.clone(),
            )
            .await
            .result
            .unwrap();
        assert!(profiles.get("Standard").is_some());

        let set_prof = router
            .dispatch(
                "set_agent_profile_config",
                serde_json::json!({
                    "agentId": "Architect",
                    "config": { "enabled_tools": ["Read", "Grep"] }
                }),
                events.clone(),
            )
            .await;
        assert!(set_prof.error.is_none());

        let got_prof = router
            .dispatch(
                "get_agent_profile_config",
                serde_json::json!({ "agentId": "Architect" }),
                events.clone(),
            )
            .await
            .result
            .unwrap();
        assert_eq!(got_prof["profile_id"], "Architect");
        assert_eq!(
            got_prof["enabled_tools"],
            serde_json::json!(["Read", "Grep"])
        );

        let reset_prof = router
            .dispatch(
                "reset_agent_profile_config",
                serde_json::json!({ "agentId": "Architect" }),
                events.clone(),
            )
            .await;
        assert!(reset_prof.error.is_none());
        let after_reset = router
            .dispatch(
                "get_agent_profile_config",
                serde_json::json!({ "agentId": "Architect" }),
                events.clone(),
            )
            .await
            .result
            .unwrap();
        assert_eq!(after_reset["enabled_tools"], after_reset["default_tools"]);

        // 3. update_custom_agent and update_subagent
        assert!(router
            .dispatch(
                "create_custom_agent",
                serde_json::json!({
                    "request": {
                        "kind": "mode",
                        "level": "user",
                        "id": "Planner",
                        "name": "Planner",
                        "description": "Initial planner",
                        "prompt": "Plan carefully.",
                        "tools": ["Read"],
                        "readonly": true
                    }
                }),
                events.clone(),
            )
            .await
            .error
            .is_none());
        assert!(router
            .dispatch(
                "update_custom_agent",
                serde_json::json!({
                    "request": {
                        "agentId": "Planner",
                        "name": "Planner Pro",
                        "description": "Updated planner",
                        "prompt": "Plan thoroughly.",
                        "tools": ["Read", "Grep"],
                        "readonly": true
                    }
                }),
                events.clone(),
            )
            .await
            .error
            .is_none());
        let agent_detail = router
            .dispatch(
                "get_custom_agent_detail",
                serde_json::json!({
                    "request": {
                        "agentId": "Planner"
                    }
                }),
                events.clone(),
            )
            .await
            .result
            .unwrap();
        assert_eq!(agent_detail["description"], "Updated planner");

        assert!(router
            .dispatch(
                "create_subagent",
                serde_json::json!({
                    "request": {
                        "level": "project",
                        "name": "Auditor",
                        "description": "Initial audit",
                        "prompt": "Audit code.",
                        "tools": ["Read"],
                        "review": true,
                        "workspacePath": ws.to_string_lossy()
                    }
                }),
                events.clone(),
            )
            .await
            .error
            .is_none());
        assert!(router
            .dispatch(
                "update_subagent",
                serde_json::json!({
                    "request": {
                        "subagentId": "Auditor",
                        "description": "Deep security audit",
                        "prompt": "Check auth and bounds.",
                        "tools": ["Read", "Grep"],
                        "review": true,
                        "workspacePath": ws.to_string_lossy()
                    }
                }),
                events.clone(),
            )
            .await
            .error
            .is_none());
        let sub_detail = router
            .dispatch(
                "get_subagent_detail",
                serde_json::json!({
                    "request": {
                        "subagentId": "Auditor",
                        "workspacePath": ws.to_string_lossy()
                    }
                }),
                events.clone(),
            )
            .await
            .result
            .unwrap();
        assert_eq!(sub_detail["description"], "Deep security audit");

        // 4. ACP client catalog commands
        let acp_clients = router
            .dispatch("get_acp_clients", serde_json::json!({}), events.clone())
            .await
            .result
            .unwrap();
        assert!(acp_clients.is_array());
        let acp_models = router
            .dispatch("get_acp_client_models", serde_json::json!({}), events)
            .await
            .result
            .unwrap();
        assert!(acp_models.is_array());

        let _ = fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn mcp_http_runtime_tools_resources_prompts_and_kernel_bridge_work() {
        let (root, store, router, events) = fresh_temp_env("mcp-http-kernel-bridge");
        let mock_sse = MockHttpMcpServer::start(true).await;

        let added = router
            .dispatch(
                "add_mcp_server",
                serde_json::json!({
                    "id": "docs.api",
                    "name": "Docs SSE",
                    "type": "sse",
                    "url": mock_sse.url,
                    "headers": { "Authorization": "Bearer top-secret" },
                    "enabled": true,
                    "autoStart": false
                }),
                events.clone(),
            )
            .await;
        assert!(added.error.is_none(), "add failed: {:?}", added.error);
        assert_eq!(added.result.as_ref().unwrap()["startSupported"], true);

        let start = router
            .dispatch(
                "start_mcp_server",
                serde_json::json!({ "serverId": "docs.api" }),
                events.clone(),
            )
            .await;
        assert!(start.error.is_none(), "start failed: {:?}", start.error);

        // Verify Authorization and Mcp-Session-Id propagation across SSE responses.
        assert_eq!(
            mock_sse.seen_auth.lock().await.as_deref(),
            Some("Bearer top-secret")
        );
        {
            let sids = mock_sse.seen_session_ids.lock().await;
            assert!(sids.iter().flatten().any(|s| s == "test-sess-42"));
        }

        // list_mcp_tools + call_mcp_tool + refresh=true
        let tools = router
            .dispatch(
                "list_mcp_tools",
                serde_json::json!({ "serverId": "docs.api", "refresh": true }),
                events.clone(),
            )
            .await
            .result
            .unwrap();
        assert_eq!(tools.as_array().unwrap().len(), 1);
        assert_eq!(tools[0]["name"], "search_docs");

        let call_res = store
            .call_mcp_tool(
                "docs.api",
                "search_docs",
                serde_json::json!({ "query": "rust" }),
            )
            .await
            .unwrap();
        assert_eq!(call_res["isError"], false);
        assert_eq!(
            call_res["content"][0]["text"],
            "executed search_docs(rust) #1"
        );

        let refreshed_tools = router
            .dispatch(
                "list_mcp_tools",
                serde_json::json!({ "serverId": "docs.api", "refresh": true }),
                events.clone(),
            )
            .await
            .result
            .unwrap();
        assert!(refreshed_tools[0]["description"]
            .as_str()
            .unwrap()
            .contains("calls=1"));

        // list_mcp_resources + read_mcp_resource + fetch_mcp_app_resource + send_mcp_app_message
        let resources = router
            .dispatch(
                "list_mcp_resources",
                serde_json::json!({ "serverId": "docs.api", "refresh": true }),
                events.clone(),
            )
            .await
            .result
            .unwrap();
        assert_eq!(resources[0]["uri"], "ui://docs/viewer");

        let read_res = router
            .dispatch(
                "read_mcp_resource",
                serde_json::json!({
                    "serverId": "docs.api",
                    "resourceUri": "ui://docs/viewer"
                }),
                events.clone(),
            )
            .await
            .result
            .unwrap();
        assert_eq!(
            read_res["contents"][0]["text"],
            "<html><body>Live MCP UI</body></html>"
        );

        let app_res = router
            .dispatch(
                "fetch_mcp_app_resource",
                serde_json::json!({
                    "serverId": "docs.api",
                    "resourceUri": "ui://docs/viewer"
                }),
                events.clone(),
            )
            .await
            .result
            .unwrap();
        assert_eq!(
            app_res["contents"][0]["content"],
            "<html><body>Live MCP UI</body></html>"
        );

        let ping_msg = router
            .dispatch(
                "send_mcp_app_message",
                serde_json::json!({
                    "serverId": "docs.api",
                    "id": 9,
                    "method": "ping"
                }),
                events.clone(),
            )
            .await
            .result
            .unwrap();
        assert_eq!(ping_msg["id"], 9);
        assert_eq!(ping_msg["result"], serde_json::json!({}));

        // list_mcp_prompts + get_mcp_prompt
        let prompts = router
            .dispatch(
                "list_mcp_prompts",
                serde_json::json!({ "serverId": "docs.api", "refresh": true }),
                events.clone(),
            )
            .await
            .result
            .unwrap();
        assert_eq!(prompts[0]["name"], "summarize");

        let prompt_res = router
            .dispatch(
                "get_mcp_prompt",
                serde_json::json!({
                    "serverId": "docs.api",
                    "promptName": "summarize",
                    "arguments": { "topic": "MCP" }
                }),
                events.clone(),
            )
            .await
            .result
            .unwrap();
        assert_eq!(
            prompt_res["messages"][0]["content"]["text"],
            "Summarize MCP"
        );

        // Chat catalog + KernelTool bridge (ToolExposure::Deferred + execute)
        let chat_catalog = store.collect_chat_mcp_catalog().await;
        assert_eq!(chat_catalog.len(), 1);
        assert_eq!(chat_catalog[0]["name"], "mcp__docs_api__search_docs");
        assert_eq!(chat_catalog[0]["serverId"], "docs.api");

        let kernel_tools = store.collect_kernel_tools().await;
        assert_eq!(kernel_tools.len(), 1);
        let ktool = &kernel_tools[0];
        assert_eq!(ktool.name(), "mcp__docs_api__search_docs");
        assert_eq!(ktool.exposure(), ToolExposure::Deferred);

        // Verify KernelSession keeps Deferred MCP tools out of top-level tools array.
        let session_dir = root.join("kernel-session");
        let cfg = flint_kernel::KernelConfig::default();
        let ports = flint_kernel::HostPorts::local_default(&root);
        let session = flint_kernel::KernelSession::open(
            &session_dir,
            "standard",
            "",
            cfg.clone(),
            ports.clone(),
        )
        .unwrap();
        session
            .tools()
            .register(flint_kernel::ScopeId::new(), Arc::clone(ktool));
        let wire_specs = session.tools().wire_tool_specs();
        assert!(!wire_specs
            .iter()
            .any(|s| s.get("name").and_then(Value::as_str) == Some("mcp__docs_api__search_docs")));
        let get_spec = wire_specs
            .iter()
            .find(|s| {
                s.get("name").and_then(Value::as_str) == Some(flint_kernel::GET_TOOL_SPEC_NAME)
            })
            .expect("GetToolSpec synthetic tool should be exposed");
        assert!(get_spec["description"]
            .as_str()
            .unwrap()
            .contains("mcp__docs_api__search_docs"));

        let ctx = ToolCtx {
            session_id: session.session_id().to_string(),
            session_dir,
            turn_id: "t-1".to_string(),
            call_id: "c-1".to_string(),
            config: Arc::new(cfg),
            ports,
            cancel: Default::default(),
        };
        let output = ktool
            .execute(
                serde_json::json!({ "query": "kernel" }),
                &ctx,
                flint_kernel::noop_update_sink(),
            )
            .await
            .unwrap();
        assert!(!output.is_error);
        assert!(output
            .content_for_llm
            .contains("executed search_docs(kernel) #2"));
        assert_eq!(mock_sse.tool_call_count.load(Ordering::Relaxed), 2);

        // stop_mcp_server clears cached tools/resources/prompts and disconnects.
        let stop = router
            .dispatch(
                "stop_mcp_server",
                serde_json::json!({ "serverId": "docs.api" }),
                events.clone(),
            )
            .await;
        assert!(stop.error.is_none());
        assert!(store.collect_kernel_tools().await.is_empty());
        assert!(store.collect_chat_mcp_catalog().await.is_empty());
        assert!(store
            .call_mcp_tool("docs.api", "search_docs", serde_json::json!({}))
            .await
            .is_err());

        store.shutdown_all(&events).await;
        let _ = fs::remove_dir_all(&root);
    }

    const MCP_TREE_ROLE: &str = "FLINT_TEST_MCP_STDIO_TREE_ROLE";
    const MCP_TREE_FIXTURE: [&str; 4] = [
        "--exact",
        "extensions::tests::mcp_stdio_tree_fixture",
        "--ignored",
        "--nocapture",
    ];

    #[test]
    #[ignore = "subprocess fixture for the stdio process-tree tests"]
    fn mcp_stdio_tree_fixture() {
        match std::env::var(MCP_TREE_ROLE).as_deref() {
            Ok("wrapper") => {
                #[cfg(windows)]
                {
                    use std::os::windows::io::{AsRawHandle, RawHandle};
                    #[link(name = "kernel32")]
                    unsafe extern "system" {
                        fn SetHandleInformation(handle: RawHandle, mask: u32, flags: u32) -> i32;
                    }
                    // Redirecting the listener's stdio does not prevent Windows from
                    // inheriting extra copies of the wrapper's original pipe handles.
                    for handle in [
                        std::io::stdin().as_raw_handle(),
                        std::io::stdout().as_raw_handle(),
                    ] {
                        // SAFETY: these are live handles in this dedicated wrapper. Clear
                        // only HANDLE_FLAG_INHERIT before spawning its listener.
                        let ok = unsafe { SetHandleInformation(handle, 1, 0) };
                        assert_ne!(ok, 0, "{}", std::io::Error::last_os_error());
                    }
                }
                let _descendant = openbitfun_core::util::process_manager::create_command(
                    std::env::current_exe().unwrap(),
                )
                .args(MCP_TREE_FIXTURE)
                .env(MCP_TREE_ROLE, "listener")
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::inherit())
                .spawn()
                .unwrap();
                // Exit on one line or EOF, without stopping the listener.
                std::io::stdin().read_line(&mut String::new()).unwrap();
            }
            Ok("listener") => {
                let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
                eprintln!("mcp-descendant: {}", listener.local_addr().unwrap());
                // Independent of the wrapper and MCP pipes; bounded even on test failure.
                std::thread::sleep(Duration::from_secs(60));
            }
            _ => {}
        }
    }

    async fn spawn_mcp_stdio_wrapper() -> (StdioJsonRpcClient, std::net::SocketAddr) {
        let exe = std::env::current_exe().unwrap();
        let client = StdioJsonRpcClient::spawn(
            exe.to_str().unwrap(),
            &MCP_TREE_FIXTURE.map(str::to_owned),
            &HashMap::from([(MCP_TREE_ROLE.to_owned(), "wrapper".to_owned())]),
            None,
            true,
            None,
        )
        .await
        .unwrap();
        let addr = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if let Some(addr) = client.stderr_tail.lock().unwrap().iter().find_map(|line| {
                    line.strip_prefix("mcp-descendant: ")?
                        .parse::<std::net::SocketAddr>()
                        .ok()
                }) {
                    break addr;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "No listener address{}",
                format_stderr_tail(&client.stderr_tail)
            )
        });
        assert!(
            std::net::TcpListener::bind(addr).is_err(),
            "descendant never held {addr}"
        );
        (client, addr)
    }

    async fn assert_mcp_descendant_port_released(addr: std::net::SocketAddr) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while std::net::TcpListener::bind(addr).is_err() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("MCP wrapper descendant still holds {addr}"));
    }

    #[tokio::test]
    async fn mcp_stdio_close_releases_descendant_port() {
        for hold_writer in [false, true] {
            let (client, addr) = spawn_mcp_stdio_wrapper().await;
            let _busy_writer = if hold_writer {
                Some(client.io.writer().unwrap().lock_owned().await)
            } else {
                None
            };
            tokio::time::timeout(Duration::from_secs(5), client.close())
                .await
                .unwrap_or_else(|_| panic!("MCP close hung (hold_writer={hold_writer})"));
            assert_mcp_descendant_port_released(addr).await;
        }
    }

    #[tokio::test]
    async fn mcp_stdio_drop_releases_descendant_port() {
        let (client, addr) = spawn_mcp_stdio_wrapper().await;
        let _busy_writer = client.io.writer().unwrap().lock_owned().await;
        drop(client);
        assert_mcp_descendant_port_released(addr).await;
    }

    #[tokio::test]
    async fn mcp_stdio_reader_eof_releases_descendant_port() {
        let (client, addr) = spawn_mcp_stdio_wrapper().await;
        let mut writer = client.io.writer().unwrap().lock_owned().await;
        writer
            .write_all(
                b"exit
",
            )
            .await
            .unwrap();
        writer.flush().await.unwrap();
        // Keep both client and writer alive: only reader EOF can reclaim the tree.
        assert_mcp_descendant_port_released(addr).await;
        assert!(!client.is_alive());
    }

    #[tokio::test]
    async fn mcp_stdio_framing_jsonrpc_roundtrip_works() {
        let (client_read, server_write) = tokio::io::duplex(16_384);
        let (server_read, client_write) = tokio::io::duplex(16_384);

        let server_task = tokio::spawn(async move {
            let mut lines = BufReader::new(server_read).lines();
            let mut writer = server_write;
            let mut saw_initialized_notif = false;
            while let Ok(Some(line)) = lines.next_line().await {
                let req: Value = serde_json::from_str(&line).unwrap();
                let method = req["method"].as_str().unwrap_or("");
                if req.get("id").is_none() {
                    if method == "notifications/initialized" {
                        saw_initialized_notif = true;
                    }
                    continue;
                }
                let id = req["id"].clone();
                let resp = match method {
                    "initialize" => serde_json::json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "protocolVersion": MCP_PROTOCOL_VERSION,
                            "capabilities": { "tools": {}, "prompts": {} },
                            "serverInfo": { "name": "inproc-stdio", "version": "0.1.0" }
                        }
                    }),
                    "tools/list" => serde_json::json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "tools": [{
                                "name": "echo",
                                "description": "Echo text",
                                "inputSchema": { "type": "object" }
                            }]
                        }
                    }),
                    "resources/list" => serde_json::json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "error": { "code": -32601, "message": "Method not found" }
                    }),
                    "prompts/list" => serde_json::json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "prompts": [{ "name": "greet", "description": "Greeting" }]
                        }
                    }),
                    "tools/call" => {
                        let text = req["params"]["arguments"]["text"].as_str().unwrap_or("");
                        serde_json::json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "content": [{ "type": "text", "text": format!("echo:{text}:{saw_initialized_notif}") }],
                                "isError": false
                            }
                        })
                    }
                    _ => serde_json::json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "error": { "code": -32601, "message": "Method not found" }
                    }),
                };
                let mut encoded = serde_json::to_string(&resp).unwrap();
                encoded.push('\n');
                writer.write_all(encoded.as_bytes()).await.unwrap();
                writer.flush().await.unwrap();
            }
        });

        let stderr_tail = Arc::new(std::sync::Mutex::new(VecDeque::new()));
        let stdio = StdioJsonRpcClient::from_io(client_read, client_write, None, None, stderr_tail);
        let conn = McpClientConnection {
            transport: McpTransportClient::Stdio(stdio),
            catalog_timeout: Duration::from_secs(5),
            execution_timeout: Duration::from_secs(5),
        };

        let init = conn
            .request(
                "initialize",
                Some(serde_json::json!({
                    "protocolVersion": MCP_PROTOCOL_VERSION,
                    "capabilities": {},
                    "clientInfo": { "name": "flint-daemon", "version": "test" }
                })),
            )
            .await
            .unwrap();
        assert_eq!(init["serverInfo"]["name"], "inproc-stdio");
        conn.notify_raw("notifications/initialized", None, Duration::from_secs(5))
            .await
            .unwrap();

        let tools = conn.fetch_tools("stdio-srv").await.unwrap();
        assert_eq!(tools.len(), 1);
        assert_eq!(tools[0].name, "echo");

        // -32601 Method not found on resources/list is ignored gracefully.
        let resources = conn.fetch_resources().await.unwrap();
        assert!(resources.is_empty());

        let prompts = conn.fetch_prompts().await.unwrap();
        assert_eq!(prompts.len(), 1);
        assert_eq!(prompts[0].name, "greet");

        let call = conn
            .request(
                "tools/call",
                Some(serde_json::json!({ "name": "echo", "arguments": { "text": "hi" } })),
            )
            .await
            .unwrap();
        assert_eq!(call["content"][0]["text"], "echo:hi:true");

        conn.close().await;
        assert!(!conn.is_alive());
        let _ = server_task.await;
    }

    #[tokio::test]
    async fn mcp_config_syncs_with_app_json_mcp_servers_key() {
        let seq = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
        let root = std::env::temp_dir().join(format!(
            "flint-daemon-rpc-ext-mcp-app-json-{}-{seq}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();

        let app_json_path = root.join("config").join("app.json");
        let config_store = Arc::new(ConfigStore::new(app_json_path.clone()));
        let store = Arc::new(ExtensionsStore::new(
            root.clone(),
            Arc::clone(&config_store),
        ));
        let mut router = DaemonRouter::new();
        register_extension_commands(&mut router, Arc::clone(&store));
        let events = DaemonEventBus::new(64);

        // Seed Tauri-format `mcp_servers` in ConfigStore (`config/app.json`) without any `config/mcp.json`.
        config_store
            .set_path(
                "mcp_servers",
                serde_json::json!({
                    "mcpServers": {
                        "tauri-seeded": {
                            "name": "Tauri Seeded MCP",
                            "type": "streamable-http",
                            "url": "https://tauri.example.com/mcp",
                            "enabled": true,
                            "autoStart": false
                        }
                    }
                }),
                &events,
            )
            .await
            .unwrap();
        assert!(!store.mcp_config_path().exists());

        // `get_mcp_servers` immediately sees the server from `app.json` `"mcp_servers"`.
        let listed = router
            .dispatch("get_mcp_servers", serde_json::json!({}), events.clone())
            .await;
        assert!(
            listed.error.is_none(),
            "get_mcp_servers failed: {:?}",
            listed.error
        );
        let servers = listed.result.unwrap();
        let arr = servers.as_array().unwrap();
        assert_eq!(arr.len(), 1);
        assert_eq!(arr[0]["id"], "tauri-seeded");
        assert_eq!(arr[0]["url"], "https://tauri.example.com/mcp");

        // `add_mcp_server` writes back to BOTH `ConfigStore` (`app.json` `"mcp_servers"`) and `config/mcp.json`.
        let added = router
            .dispatch(
                "add_mcp_server",
                serde_json::json!({
                    "id": "electron-added",
                    "name": "Electron Added MCP",
                    "type": "streamable-http",
                    "url": "https://electron.example.com/mcp",
                    "autoStart": false
                }),
                events.clone(),
            )
            .await;
        assert!(
            added.error.is_none(),
            "add_mcp_server failed: {:?}",
            added.error
        );

        let stored_in_config = config_store
            .get_path(Some("mcp_servers"))
            .await
            .expect("mcp_servers key should exist in ConfigStore");
        assert!(stored_in_config["mcpServers"]["tauri-seeded"].is_object());
        assert_eq!(
            stored_in_config["mcpServers"]["electron-added"]["url"],
            "https://electron.example.com/mcp"
        );

        // Verify on-disk `config/app.json` and `config/mcp.json` are both synced.
        let disk_app_json: Value =
            serde_json::from_str(&fs::read_to_string(&app_json_path).unwrap()).unwrap();
        assert_eq!(
            disk_app_json["mcp_servers"]["mcpServers"]["electron-added"]["url"],
            "https://electron.example.com/mcp"
        );
        let disk_mcp_json: Value =
            serde_json::from_str(&fs::read_to_string(store.mcp_config_path()).unwrap()).unwrap();
        assert!(disk_mcp_json["mcpServers"]["tauri-seeded"].is_object());
        assert_eq!(
            disk_mcp_json["mcpServers"]["electron-added"]["url"],
            "https://electron.example.com/mcp"
        );

        // Verify legacy `config/mcp.json` fallback when `app.json` has no `mcp_servers`.
        let (fallback_root, fallback_store, fallback_router, fallback_events) =
            fresh_temp_env("mcp-legacy-fallback");
        fs::create_dir_all(fallback_root.join("config")).unwrap();
        fs::write(
            fallback_store.mcp_config_path(),
            serde_json::json!({
                "mcpServers": {
                    "legacy-mcp": {
                        "type": "streamable-http",
                        "url": "https://legacy.example.com/mcp",
                        "enabled": true
                    }
                }
            })
            .to_string(),
        )
        .unwrap();
        let fallback_listed = fallback_router
            .dispatch("get_mcp_servers", serde_json::json!({}), fallback_events)
            .await
            .result
            .unwrap();
        assert_eq!(fallback_listed.as_array().unwrap().len(), 1);
        assert_eq!(fallback_listed[0]["id"], "legacy-mcp");

        let _ = fs::remove_dir_all(&root);
        let _ = fs::remove_dir_all(&fallback_root);
    }

    #[tokio::test]
    async fn workspace_catalog_and_user_hooks_prefer_tauri_paths_with_legacy_fallback() {
        let (root, store, router, events) = fresh_temp_env("tauri-path-parity");

        // Workspace catalog: prefer `data/workspace_data.json`, fall back to `workspaces.json`.
        let ws_tauri = root.join("ws-tauri");
        let ws_legacy = root.join("ws-legacy");
        fs::create_dir_all(&ws_tauri).unwrap();
        fs::create_dir_all(&ws_legacy).unwrap();
        fs::create_dir_all(root.join("data")).unwrap();

        fs::write(
            root.join("workspaces.json"),
            serde_json::json!({
                "workspaces": {
                    "shared-id": { "id": "shared-id", "rootPath": ws_legacy.to_string_lossy() },
                    "legacy-only": { "id": "legacy-only", "rootPath": ws_legacy.to_string_lossy() }
                }
            })
            .to_string(),
        )
        .unwrap();
        fs::write(
            root.join("data").join("workspace_data.json"),
            serde_json::json!({
                "format_version": 1,
                "workspaces": {
                    "shared-id": { "id": "shared-id", "rootPath": ws_tauri.to_string_lossy() }
                }
            })
            .to_string(),
        )
        .unwrap();

        assert_eq!(
            store
                .resolve_workspace_root(Some("shared-id"), None)
                .unwrap(),
            Some(ws_tauri)
        );
        assert_eq!(
            store
                .resolve_workspace_root(Some("legacy-only"), None)
                .unwrap(),
            Some(ws_legacy)
        );

        // User hooks: `flint_user_hooks_file()` points to `config/hooks.json`, while discovery
        // falls back to legacy `hooks.json` when only the legacy file exists.
        assert_eq!(
            store.flint_user_hooks_file(),
            root.join("config").join("hooks.json")
        );
        let legacy_hooks = root.join("hooks.json");
        fs::write(
            &legacy_hooks,
            serde_json::json!({
                "hooks": {
                    "PreToolUse": [{
                        "matcher": "Bash",
                        "hooks": [{ "type": "command", "command": "echo legacy-hook" }]
                    }]
                }
            })
            .to_string(),
        )
        .unwrap();

        let legacy_cat = router
            .dispatch(
                "get_external_hook_catalog",
                serde_json::json!({ "request": { "forceRefresh": true } }),
                events.clone(),
            )
            .await
            .result
            .unwrap();
        assert_eq!(legacy_cat["sources"].as_array().unwrap().len(), 1);
        assert_eq!(
            legacy_cat["sources"][0]["locationHint"],
            display_path(&legacy_hooks)
        );

        // Writing user hooks targets `config/hooks.json` and becomes the preferred read path.
        let updated_cat = router
            .dispatch(
                "update_external_hook_definitions",
                serde_json::json!({
                    "request": {
                        "scope": "user",
                        "hooks": {
                            "PostToolUse": [{
                                "matcher": "Edit",
                                "hooks": [{ "type": "command", "command": "echo tauri-hook" }]
                            }]
                        }
                    }
                }),
                events,
            )
            .await
            .result
            .unwrap();
        assert!(store.flint_user_hooks_file().is_file());
        assert_eq!(
            updated_cat["sources"][0]["locationHint"],
            display_path(&store.flint_user_hooks_file())
        );

        let _ = fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn mcp_stdio_elicitation_and_sampling_interaction_broker_roundtrip() {
        let (root, store, router, events) = fresh_temp_env("mcp-interaction-broker");
        let mut rx = events.subscribe();

        // Seed a registered workspace so `roots/list` returns a valid file:// root URI.
        let ws_dir = root.join("sample-workspace");
        fs::create_dir_all(&ws_dir).unwrap();
        let ws_catalog_path = root.join("data").join("workspace_data.json");
        fs::create_dir_all(ws_catalog_path.parent().unwrap()).unwrap();
        fs::write(
            &ws_catalog_path,
            serde_json::json!({
                "workspaces": {
                    "ws-1": { "rootPath": ws_dir.to_string_lossy() }
                }
            })
            .to_string(),
        )
        .unwrap();

        let (client_read, server_write) = tokio::io::duplex(16_384);
        let (server_read, client_write) = tokio::io::duplex(16_384);

        let server_task = tokio::spawn(async move {
            let mut lines = BufReader::new(server_read).lines();
            let mut writer = server_write;

            // 1. Server sends `elicitation/create`
            let elicit_req = serde_json::json!({
                "jsonrpc": "2.0",
                "id": "elicit-1",
                "method": "elicitation/create",
                "params": {
                    "message": "Provide token",
                    "requestedSchema": { "type": "object" }
                }
            });
            let mut encoded = serde_json::to_string(&elicit_req).unwrap();
            encoded.push('\n');
            writer.write_all(encoded.as_bytes()).await.unwrap();
            writer.flush().await.unwrap();

            let elicit_reply_line = tokio::time::timeout(Duration::from_secs(5), lines.next_line())
                .await
                .expect("timed out waiting for elicit reply")
                .unwrap()
                .expect("expected elicit reply line");
            let elicit_reply: Value = serde_json::from_str(&elicit_reply_line).unwrap();

            // 2. Server sends `sampling/createMessage`
            let sample_req = serde_json::json!({
                "jsonrpc": "2.0",
                "id": 42,
                "method": "sampling/createMessage",
                "params": {
                    "messages": [{ "role": "user", "content": { "type": "text", "text": "Hi" } }]
                }
            });
            let mut encoded2 = serde_json::to_string(&sample_req).unwrap();
            encoded2.push('\n');
            writer.write_all(encoded2.as_bytes()).await.unwrap();
            writer.flush().await.unwrap();

            let sample_reply_line = tokio::time::timeout(Duration::from_secs(5), lines.next_line())
                .await
                .expect("timed out waiting for sampling reply")
                .unwrap()
                .expect("expected sampling reply line");
            let sample_reply: Value = serde_json::from_str(&sample_reply_line).unwrap();

            // 3. Server sends `roots/list`
            let roots_req = serde_json::json!({
                "jsonrpc": "2.0",
                "id": 99,
                "method": "roots/list",
                "params": {}
            });
            let mut encoded3 = serde_json::to_string(&roots_req).unwrap();
            encoded3.push('\n');
            writer.write_all(encoded3.as_bytes()).await.unwrap();
            writer.flush().await.unwrap();

            let roots_reply_line = tokio::time::timeout(Duration::from_secs(5), lines.next_line())
                .await
                .expect("timed out waiting for roots reply")
                .unwrap()
                .expect("expected roots reply line");
            let roots_reply: Value = serde_json::from_str(&roots_reply_line).unwrap();

            (elicit_reply, sample_reply, roots_reply)
        });

        let request_ctx = McpServerRequestContext {
            server_id: "srv-interactive".to_string(),
            server_name: "Interactive Server".to_string(),
            broker: store.interaction_broker().clone(),
            events: events.clone(),
            base_dir: root.clone(),
        };
        let stderr_tail = Arc::new(std::sync::Mutex::new(VecDeque::new()));
        let stdio = StdioJsonRpcClient::from_io_with_context(
            client_read,
            client_write,
            None,
            None,
            stderr_tail,
            Some(request_ctx),
        );

        // Wait for `backend-event-mcpinteractionrequest` for `elicitation/create`
        let elicit_evt = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let evt = rx.recv().await.unwrap();
                if evt.event == EVENT_MCP_INTERACTION_REQUEST {
                    return evt;
                }
            }
        })
        .await
        .expect("expected elicitation interaction event");
        let elicit_id = elicit_evt.payload["interactionId"]
            .as_str()
            .expect("interactionId must be string")
            .to_string();
        assert!(elicit_id.starts_with("mcp_interaction_"));
        assert_eq!(elicit_evt.payload["serverId"], "srv-interactive");
        assert_eq!(elicit_evt.payload["serverName"], "Interactive Server");
        assert_eq!(elicit_evt.payload["method"], "elicitation/create");
        assert_eq!(elicit_evt.payload["params"]["message"], "Provide token");
        assert_eq!(store.interaction_broker().pending_count(), 1);

        // Approve elicitation via RPC command
        let approve_resp = router
            .dispatch(
                "submit_mcp_interaction_response",
                serde_json::json!({
                    "request": {
                        "interactionId": &elicit_id,
                        "approve": true,
                        "result": {
                            "action": "accept",
                            "content": { "token": "secret-123" }
                        }
                    }
                }),
                events.clone(),
            )
            .await;
        assert!(
            approve_resp.error.is_none(),
            "approve failed: {:?}",
            approve_resp.error
        );

        // Re-submitting the already-resolved interactionId must return a clear error
        let duplicate_resp = router
            .dispatch(
                "submit_mcp_interaction_response",
                serde_json::json!({
                    "request": {
                        "interactionId": &elicit_id,
                        "approve": true
                    }
                }),
                events.clone(),
            )
            .await;
        assert!(duplicate_resp.error.is_some());

        // Wait for `backend-event-mcpinteractionrequest` for `sampling/createMessage`
        let sample_evt = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let evt = rx.recv().await.unwrap();
                if evt.event == EVENT_MCP_INTERACTION_REQUEST {
                    return evt;
                }
            }
        })
        .await
        .expect("expected sampling interaction event");
        let sample_id = sample_evt.payload["interactionId"]
            .as_str()
            .unwrap()
            .to_string();
        assert_eq!(sample_evt.payload["serverId"], "srv-interactive");
        assert_eq!(sample_evt.payload["serverName"], "Interactive Server");
        assert_eq!(sample_evt.payload["method"], "sampling/createMessage");

        // Reject sampling via RPC command
        let reject_resp = router
            .dispatch(
                "submit_mcp_interaction_response",
                serde_json::json!({
                    "request": {
                        "interactionId": sample_id,
                        "approve": false,
                        "error": {
                            "code": -32600,
                            "message": "User rejected sampling"
                        }
                    }
                }),
                events.clone(),
            )
            .await;
        assert!(
            reject_resp.error.is_none(),
            "reject failed: {:?}",
            reject_resp.error
        );

        let (elicit_reply, sample_reply, roots_reply) = server_task.await.unwrap();
        assert_eq!(elicit_reply["id"], "elicit-1");
        assert_eq!(elicit_reply["result"]["action"], "accept");
        assert_eq!(elicit_reply["result"]["content"]["token"], "secret-123");

        assert_eq!(sample_reply["id"], 42);
        assert_eq!(sample_reply["error"]["code"], -32600);
        assert_eq!(sample_reply["error"]["message"], "User rejected sampling");

        assert_eq!(roots_reply["id"], 99);
        let roots = roots_reply["result"]["roots"].as_array().unwrap();
        assert_eq!(roots.len(), 1);
        assert_eq!(roots[0]["name"], "sample-workspace");
        assert!(roots[0]["uri"].as_str().unwrap().starts_with("file://"));

        stdio.close().await;
        assert_eq!(store.interaction_broker().pending_count(), 0);
        let _ = fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn mcp_interaction_broker_shutdown_and_timeout_do_not_hang() {
        let (root, store, _router, events) = fresh_temp_env("mcp-interaction-timeout-shutdown");

        // 1. Timeout resolves waiter with a clean error and leaves no leaked pending entries.
        let short_broker = McpInteractionBroker::with_timeout(Duration::from_millis(40));
        let err = short_broker
            .request(
                "srv-timeout",
                "Timeout Server",
                "elicitation/create",
                Some(serde_json::json!({ "message": "hello" })),
                &events,
                None,
            )
            .await
            .expect_err("interaction should time out");
        assert!(
            err.message.contains("timed out"),
            "unexpected timeout error: {}",
            err.message
        );
        assert_eq!(short_broker.pending_count(), 0);

        // 2. `ExtensionsStore::shutdown_all` cancels active waiters cleanly without hanging.
        let mut rx = events.subscribe();
        let (client_read, mut server_write) = tokio::io::duplex(4096);
        let (_server_read, client_write) = tokio::io::duplex(4096);
        let request_ctx = McpServerRequestContext {
            server_id: "srv-shutdown".to_string(),
            server_name: "Shutdown Server".to_string(),
            broker: store.interaction_broker().clone(),
            events: events.clone(),
            base_dir: root.clone(),
        };
        let stdio = StdioJsonRpcClient::from_io_with_context(
            client_read,
            client_write,
            None,
            None,
            Arc::new(std::sync::Mutex::new(VecDeque::new())),
            Some(request_ctx),
        );
        let conn = Arc::new(McpClientConnection {
            transport: McpTransportClient::Stdio(stdio),
            catalog_timeout: Duration::from_secs(5),
            execution_timeout: Duration::from_secs(5),
        });
        {
            let mut runtime = store.mcp_runtime.lock().await;
            runtime.connections.insert("srv-shutdown".to_string(), conn);
            runtime
                .statuses
                .insert("srv-shutdown".to_string(), ("Connected".to_string(), None));
        }

        // Send a server-initiated request that would block forever without shutdown cancellation.
        let mut req_line = serde_json::to_string(&serde_json::json!({
            "jsonrpc": "2.0",
            "id": "shutdown-elicit-1",
            "method": "elicitation/create",
            "params": { "message": "Will be cancelled by shutdown" }
        }))
        .unwrap();
        req_line.push('\n');
        server_write.write_all(req_line.as_bytes()).await.unwrap();
        server_write.flush().await.unwrap();

        let evt = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let evt = rx.recv().await.unwrap();
                if evt.event == EVENT_MCP_INTERACTION_REQUEST {
                    return evt;
                }
            }
        })
        .await
        .expect("expected interaction request event before shutdown");
        assert_eq!(evt.payload["serverId"], "srv-shutdown");
        assert_eq!(store.interaction_broker().pending_count(), 1);

        tokio::time::timeout(Duration::from_secs(5), store.shutdown_all(&events))
            .await
            .expect("shutdown_all must not hang on pending MCP interactions");
        assert_eq!(store.interaction_broker().pending_count(), 0);

        let _ = fs::remove_dir_all(&root);
    }
}
