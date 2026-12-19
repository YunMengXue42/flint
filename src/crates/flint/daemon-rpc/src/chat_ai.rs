//! Zero-Tauri Chat, AI Catalog, Credentials, Subscriptions, AGY Auth, Channel Sync,
//! Dialog Queue, Tools, Session Lifecycle, Permissions, Checkpoints, Workers, Stream &
//! Commit Message JSON-RPC command pack for `flint-daemon-rpc`.
//!
//! All 111 commands registered here are strictly non-overlapping with `lib.rs`,
//! `config.rs`, `i18n.rs`, `workspace.rs`, `filesystem.rs`, `git.rs`, `sessions.rs`,
//! `system.rs`, `terminal.rs`, `extensions.rs`, `flint_native.rs`, `ai_tools.rs`,
//! and `kernel.rs`.

#[path = "chat_ai_streams.rs"]
mod chat_ai_streams;
pub(crate) use chat_ai_streams::{build_kernel_config_from_resolved, resolve_catalog_model};

use crate::config::{atomic_write_json, resolve_flint_data_dir, unwrap_request, ConfigStore};
use crate::sessions::{
    compact_tool_results_for_session_view, validate_session_id, DialogTurnData, SessionMetadata,
    SessionScope, SessionStore, TurnStatus,
};
use crate::{DaemonEventBus, DaemonRouter};
use chrono::Utc;
use flint_harness::{
    all_builtin_tool_entries, build_init_agents_md_prompt, find_builtin_tool,
    BuiltinToolCatalogEntry,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::borrow::Borrow;
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::process::Command;
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

pub const EVENT_BACKGROUND_COMMAND_LIFECYCLE: &str = "backend-event-backgroundcommandlifecycle";
const DIALOG_QUEUE_CAPACITY: usize = 64;
const DEFAULT_RETAINED_LIMIT_BYTES: usize = 262_144;
const MAX_SUBSCRIPTION_LOGINS: usize = 128;
const MAX_AGY_FLOWS: usize = 128;
const MAX_DIALOG_QUEUES: usize = 256;
const MAX_HISTORY_RECEIPTS_PER_SESSION: usize = 128;
const MAX_DEEP_REVIEW_QUEUES: usize = 256;
const MAX_CANCELLED_TOOLS: usize = 512;
const MAX_STARTED_USER_QUESTIONS: usize = 256;
const MAX_SUBAGENT_TIMEOUTS: usize = 256;
const MAX_ACTIVE_BTW_REQUESTS: usize = 256;
const MAX_ACTIVE_EDITOR_AI_REQUESTS: usize = 256;
const MAX_CHANNEL_SYNC_CACHE: usize = 64;
const MAX_STREAM_IDS: usize = 512;
const MAX_TERMINAL_TURN_PROMPTS: usize = 200;
const MAX_TERMINAL_WORKERS: usize = 200;
const MAX_FINISHED_BACKGROUND_COMMANDS: usize = 64;

/// Canonical list of all 111 command names registered by [`register_chat_ai_commands`].
pub const CHAT_AI_COMMAND_NAMES: &[&str] = &[
    // 1. AI / Model Catalog / Routing / Health (18)
    "get_model_configs",
    "get_ai_model_catalog",
    "get_local_models_dev_catalogs",
    "project_ai_model_reasoning_catalog",
    "get_models_dev_catalog_status",
    "refresh_models_dev_catalog_now",
    "reveal_models_dev_cache_directory",
    "get_model_routing_status",
    "initialize_ai",
    "refresh_model_client",
    "test_ai_connection",
    "test_ai_config_connection",
    "test_image_generation_service",
    "list_ai_models_by_config",
    "probe_magpie_gateway",
    "probe_model_reasoning_capabilities",
    "get_health_status",
    "get_statistics",
    // 2. Credentials, Subscriptions, AGY Auth, Channel Sync (30)
    "get_web_search_credential_status",
    "save_web_search_credential",
    "clear_web_search_credential",
    "get_decision_model_credential_status",
    "save_decision_model_credential",
    "clear_decision_model_credential",
    "list_subscription_accounts",
    "list_subscription_account_instances",
    "get_subscription_account_quota",
    "start_subscription_account_login",
    "logout_subscription_account_instance",
    "set_subscription_account_enabled",
    "refresh_subscription_account_instance",
    "start_subscription_login",
    "get_subscription_login_status",
    "cancel_subscription_login",
    "logout_subscription_account",
    "refresh_subscription_account",
    "flint_agy_auth_status",
    "flint_agy_auth_list_accounts",
    "flint_agy_auth_sign_in",
    "flint_agy_auth_switch_account",
    "flint_agy_auth_remove_account",
    "flint_agy_auth_set_api_key",
    "flint_agy_auth_usage",
    "flint_channel_sync_list_targets",
    "flint_channel_sync_fetch_models",
    "flint_channel_sync_test_connection",
    "flint_channel_sync_preview",
    "flint_channel_sync_apply",
    // 3. Agentic Session, Queues, Tools, Goals, Permissions, Checkpoints, Workers, Streams, Commit (63)
    "manage_dialog_queue",
    "control_deep_review_queue",
    "list_background_command_activities",
    "control_background_command",
    "send_background_command_input",
    "read_background_command_output",
    "get_default_review_team_definition",
    "get_all_tools_info",
    "get_chat_mcp_catalog",
    "get_readonly_tools_info",
    "get_tool_info",
    "validate_tool_input",
    "execute_tool",
    "cancel_tool",
    "start_user_question_interaction",
    "reload_session_context",
    "ensure_control_conversation",
    "create_control_conversation",
    "record_voice_exchange",
    "activate_session_goal",
    "get_session_thread_goal",
    "clear_session_thread_goal",
    "set_session_thread_goal_status",
    "update_session_thread_goal_objective",
    "ensure_assistant_bootstrap",
    "run_init_agents_md",
    "recover_interrupted_dialog_turn",
    "set_subagent_timeout",
    "restore_session_view",
    "load_session_event_backfill",
    "load_session_turn_window",
    "load_session_trajectory",
    "reset_memory",
    "get_memory_paths",
    "set_session_memory_mode",
    "list_project_permission_grants",
    "remove_project_permission_grant",
    "clear_project_permission_grants",
    "list_project_permission_audit",
    "get_project_permission_rules",
    "save_project_permission_rules",
    "generate_session_title",
    "get_turn_checkpoints",
    "create_turn_checkpoint",
    "rewind_session_to_turn",
    "truncate_turn_checkpoints",
    "flint_turn_enqueue_or_steer",
    "flint_turn_queue_list",
    "flint_turn_queue_cancel",
    "flint_turn_queue_set_mode",
    "flint_worker_list",
    "flint_worker_dispatch",
    "flint_worker_steer",
    "flint_worker_stop",
    "btw_ask_stream",
    "btw_cancel",
    "editor_ai_stream",
    "editor_ai_cancel",
    "flint_mcp_server_status",
    "flint_mcp_build_injection",
    "generate_commit_message",
    "quick_commit_message",
    "preview_commit_message",
];

// ============================================================================
// Common helpers
// ============================================================================

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn now_unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn normalize_unix_secs(ts: u64) -> u64 {
    if ts > 10_000_000_000 {
        ts / 1_000
    } else {
        ts
    }
}

pub(crate) fn is_acp_session_id_prefix(session_id: &str) -> bool {
    session_id.starts_with("acp:") || session_id.starts_with("acp_")
}

pub(crate) fn infer_acp_client_id_from_session_id(session_id: &str) -> Option<&str> {
    if let Some(rest) = session_id.strip_prefix("acp_") {
        let client = rest.split('_').next().map(str::trim).unwrap_or("");
        return (!client.is_empty()).then_some(client);
    }
    if let Some(rest) = session_id.strip_prefix("acp:") {
        let client = rest.split(':').next().map(str::trim).unwrap_or("");
        return (!client.is_empty()).then_some(client);
    }
    None
}

pub(crate) fn extract_acp_client_id_from_metadata(
    session_id: &str,
    metadata: &SessionMetadata,
) -> Option<String> {
    if let Some(client) = metadata
        .agent_type
        .strip_prefix("acp:")
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return Some(client.to_string());
    }
    if let Some(client) = metadata
        .custom_metadata
        .as_ref()
        .and_then(|v| v.get("acpClientId").or_else(|| v.get("acp_client_id")))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return Some(client.to_string());
    }
    if is_acp_session_metadata(session_id, metadata) {
        if let Some(client) = infer_acp_client_id_from_session_id(session_id) {
            return Some(client.to_string());
        }
    }
    None
}

pub(crate) fn is_acp_session_metadata(session_id: &str, metadata: &SessionMetadata) -> bool {
    let custom_provider = |key: &str| {
        metadata
            .custom_metadata
            .as_ref()
            .and_then(|v| v.get(key))
            .and_then(Value::as_str)
            .is_some_and(|s| s.eq_ignore_ascii_case("acp"))
    };
    is_acp_session_id_prefix(session_id)
        || metadata.agent_type.starts_with("acp:")
        || custom_provider("provider")
        || custom_provider("sessionProvider")
        || custom_provider("session_provider")
        || metadata
            .custom_metadata
            .as_ref()
            .and_then(|v| v.get("acpClientId").or_else(|| v.get("acp_client_id")))
            .and_then(Value::as_str)
            .is_some_and(|s| !s.trim().is_empty())
}

fn mark_acp_turn_interrupted_by_restart(turn: &mut DialogTurnData, time_ms: u64) {
    turn.status = TurnStatus::Cancelled;
    turn.finish_reason = Some("interrupted_by_restart".to_string());
    turn.error = None;
    for round in &mut turn.model_rounds {
        if round.status.is_empty()
            || round.status == "streaming"
            || round.status == "in_progress"
        {
            round.status = "cancelled".to_string();
            round.end_time = round.end_time.or(Some(time_ms));
            round.duration_ms = round
                .duration_ms
                .or_else(|| Some(time_ms.saturating_sub(round.start_time)));
        }
        for text in &mut round.text_items {
            text.is_streaming = false;
        }
        for thinking in &mut round.thinking_items {
            thinking.is_streaming = false;
        }
        for tool in &mut round.tool_items {
            if matches!(
                tool.status.as_deref(),
                Some("running" | "confirming" | "pending" | "preparing" | "streaming")
            ) {
                tool.status = Some("cancelled".to_string());
                tool.end_time = tool.end_time.or(Some(time_ms));
                tool.extra.insert(
                    "interruptionReason".to_string(),
                    Value::String("app_restart".to_string()),
                );
            }
        }
    }
    turn.end_time = turn.end_time.or(Some(time_ms));
    turn.duration_ms = turn
        .duration_ms
        .or_else(|| Some(time_ms.saturating_sub(turn.start_time)));
    turn.has_final_response = Some(
        turn.model_rounds
            .last()
            .is_some_and(|r| !r.text_items.is_empty()),
    );
}

// Reconcile the full lightweight catalog, but only touch turn bodies that will
// actually be returned. Recovery is live state; never save it in the disk index.
fn recover_interrupted_acp_window(
    session_id: &str,
    view: &mut crate::sessions::SessionViewWindow,
    limit: usize,
) {
    let time_ms = now_unix_ms();
    let pending = view
        .metadata
        .custom_metadata
        .as_ref()
        .and_then(|v| v.get("acpPendingTurn"));
    let entries = view.catalog["entries"]
        .as_array()
        .expect("turn catalog entries");
    let in_progress = json!(TurnStatus::InProgress);
    if pending.is_none() && !entries.iter().any(|e| e["status"] == in_progress) {
        return;
    }
    let catalog = Arc::make_mut(&mut view.catalog);
    let entries = catalog["entries"]
        .as_array_mut()
        .expect("turn catalog entries");
    for entry in entries.iter_mut() {
        if entry["status"] == in_progress {
            entry["status"] = json!(TurnStatus::Cancelled);
        }
    }
    for turn in &mut view.turns {
        if turn.status == TurnStatus::InProgress {
            mark_acp_turn_interrupted_by_restart(turn, time_ms);
        }
    }
    let Some(mut pending) =
        pending.and_then(|v| serde_json::from_value::<DialogTurnData>(v.clone()).ok())
    else {
        return;
    };
    if !pending.turn_id.is_empty() && entries.iter().any(|e| e["turnId"] == pending.turn_id) {
        return;
    }
    if pending.model_rounds.is_empty() {
        pending.status = TurnStatus::Error;
        pending.finish_reason = Some("interrupted_by_restart".to_string());
        pending.error =
            Some("Session recovery was interrupted before the ACP prompt was sent.".to_string());
        pending.end_time.get_or_insert(time_ms);
        pending
            .duration_ms
            .get_or_insert(time_ms.saturating_sub(pending.start_time));
    } else {
        mark_acp_turn_interrupted_by_restart(&mut pending, time_ms);
    }
    let index = |e: &Value| e["storageTurnIndex"].as_u64().unwrap_or_default() as usize;
    if entries.iter().any(|e| index(e) == pending.turn_index) {
        pending.turn_index = entries.last().map_or(0, |e| index(e).saturating_add(1));
    }
    let pos = entries.partition_point(|e| index(e) <= pending.turn_index);
    let (manual, auto) = crate::sessions::compression_counts(std::slice::from_ref(&pending));
    view.compaction_count += manual + auto;
    entries.insert(pos, turn_catalog_entry(pos, &pending));
    for (i, e) in entries.iter_mut().enumerate().skip(pos + 1) {
        e["ordinal"] = json!(i);
    }
    if pos >= view.start {
        view.turns.insert(pos - view.start, pending);
        if limit > 0 && view.turns.len() > limit {
            view.turns.remove(0);
        }
    }
    let len = entries.len();
    view.start = len - view.turns.len();
    let revision = turn_catalog_revision(session_id, entries);
    catalog["totalTurnCount"] = json!(len);
    catalog["revision"] = json!(revision);
}

fn now_iso() -> String {
    Utc::now().to_rfc3339()
}

fn get_str<'a>(obj: &'a Value, keys: &[&str]) -> Option<&'a str> {
    keys.iter()
        .find_map(|key| obj.get(*key).and_then(Value::as_str))
}

fn get_non_empty_str<'a>(obj: &'a Value, keys: &[&str]) -> Option<&'a str> {
    get_str(obj, keys)
        .map(str::trim)
        .filter(|value| !value.is_empty())
}

fn get_bool(obj: &Value, keys: &[&str]) -> Option<bool> {
    keys.iter()
        .find_map(|key| obj.get(*key).and_then(Value::as_bool))
}

fn get_u64(obj: &Value, keys: &[&str]) -> Option<u64> {
    keys.iter()
        .find_map(|key| obj.get(*key).and_then(Value::as_u64))
}

fn get_usize(obj: &Value, keys: &[&str]) -> Option<usize> {
    get_u64(obj, keys).and_then(|v| usize::try_from(v).ok())
}

fn to_json<T: Serialize>(value: &T, label: &str) -> Result<Value, String> {
    serde_json::to_value(value).map_err(|err| format!("Failed to serialize {label}: {err}"))
}

fn read_json_or_default<T: for<'de> Deserialize<'de> + Default>(path: &Path) -> T {
    match fs::read_to_string(path) {
        Ok(content) => serde_json::from_str::<T>(&content).unwrap_or_default(),
        Err(_) => T::default(),
    }
}

async fn write_json_blocking(path: PathBuf, encoded: Value, label: &str) -> Result<(), String> {
    let label_owned = label.to_string();
    tokio::task::spawn_blocking(move || atomic_write_json(&path, &encoded))
        .await
        .map_err(|err| format!("Failed to join {label_owned} write task: {err}"))?
}

/// Bounded insertion/recency-ordered map shared across daemon-rpc stores to prevent
/// unbounded RAM growth under long-lived daemon sessions.
#[derive(Debug, Clone)]
pub(crate) struct BoundedLruMap<K, V> {
    map: HashMap<K, V>,
    order: VecDeque<K>,
    capacity: usize,
}

impl<K, V> BoundedLruMap<K, V>
where
    K: Eq + std::hash::Hash + Clone,
{
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            map: HashMap::new(),
            order: VecDeque::new(),
            capacity: capacity.max(1),
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.map.len()
    }

    #[allow(dead_code)]
    pub(crate) fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    pub(crate) fn contains_key<Q>(&self, key: &Q) -> bool
    where
        K: Borrow<Q>,
        Q: ?Sized + Eq + std::hash::Hash,
    {
        self.map.contains_key(key)
    }

    pub(crate) fn get<Q>(&self, key: &Q) -> Option<&V>
    where
        K: Borrow<Q>,
        Q: ?Sized + Eq + std::hash::Hash,
    {
        self.map.get(key)
    }

    pub(crate) fn get_mut<Q>(&mut self, key: &Q) -> Option<&mut V>
    where
        K: Borrow<Q>,
        Q: ?Sized + Eq + std::hash::Hash,
    {
        self.map.get_mut(key)
    }

    pub(crate) fn remove<Q>(&mut self, key: &Q) -> Option<V>
    where
        K: Borrow<Q>,
        Q: ?Sized + Eq + std::hash::Hash,
    {
        if let Some(val) = self.map.remove(key) {
            if let Some(pos) = self.order.iter().position(|k| k.borrow() == key) {
                self.order.remove(pos);
            }
            Some(val)
        } else {
            None
        }
    }

    pub(crate) fn insert(&mut self, key: K, value: V) {
        self.insert_with_prefer_evict(key, value, |_| true);
    }

    pub(crate) fn insert_with_prefer_evict<F>(
        &mut self,
        key: K,
        value: V,
        prefer_evict: F,
    ) where
        F: Fn(&V) -> bool,
    {
        if self.map.contains_key(&key) {
            if let Some(pos) = self.order.iter().position(|k| k == &key) {
                self.order.remove(pos);
            }
        } else {
            while self.map.len() >= self.capacity {
                let evict_idx = self
                    .order
                    .iter()
                    .position(|k| self.map.get(k).is_some_and(&prefer_evict))
                    .unwrap_or(0);
                if let Some(evicted) = self.order.remove(evict_idx) {
                    self.map.remove(&evicted);
                } else {
                    break;
                }
            }
        }
        self.order.push_back(key.clone());
        self.map.insert(key, value);
    }

    pub(crate) fn get_or_insert_with<F>(&mut self, key: K, f: F) -> &mut V
    where
        F: FnOnce() -> V,
    {
        if !self.map.contains_key(&key) {
            let val = f();
            self.insert(key.clone(), val);
        }
        self.map.get_mut(&key).expect("key inserted above")
    }

    pub(crate) fn get_or_insert_with_prefer_evict<F, P>(
        &mut self,
        key: K,
        f: F,
        prefer_evict: P,
    ) -> &mut V
    where
        F: FnOnce() -> V,
        P: Fn(&V) -> bool,
    {
        if !self.map.contains_key(&key) {
            let val = f();
            self.insert_with_prefer_evict(key.clone(), val, prefer_evict);
        }
        self.map.get_mut(&key).expect("key inserted above")
    }

    pub(crate) fn values(&self) -> impl Iterator<Item = &V> {
        self.map.values()
    }

    pub(crate) fn values_mut(&mut self) -> impl Iterator<Item = &mut V> {
        self.map.values_mut()
    }

    #[allow(dead_code)]
    pub(crate) fn keys(&self) -> impl Iterator<Item = &K> {
        self.map.keys()
    }

    #[allow(dead_code)]
    pub(crate) fn retain<F>(&mut self, mut keep: F)
    where
        F: FnMut(&K, &mut V) -> bool,
    {
        self.map.retain(&mut keep);
        let map = &self.map;
        self.order.retain(|k| map.contains_key(k));
    }
}

/// Bounded insertion-ordered set backed by [`BoundedLruMap`].
#[derive(Debug, Clone)]
pub(crate) struct BoundedLruSet<K> {
    inner: BoundedLruMap<K, ()>,
}

impl<K> BoundedLruSet<K>
where
    K: Eq + std::hash::Hash + Clone,
{
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            inner: BoundedLruMap::new(capacity),
        }
    }

    #[allow(dead_code)]
    pub(crate) fn len(&self) -> usize {
        self.inner.len()
    }

    #[allow(dead_code)]
    pub(crate) fn contains<Q>(&self, key: &Q) -> bool
    where
        K: Borrow<Q>,
        Q: ?Sized + Eq + std::hash::Hash,
    {
        self.inner.contains_key(key)
    }

    pub(crate) fn insert(&mut self, key: K) {
        self.inner.insert(key, ());
    }

    pub(crate) fn remove<Q>(&mut self, key: &Q) -> bool
    where
        K: Borrow<Q>,
        Q: ?Sized + Eq + std::hash::Hash,
    {
        self.inner.remove(key).is_some()
    }
}

fn fnv1a_64_hex(input: &str) -> String {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in input.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    format!("{hash:016x}")
}

fn user_home_dir() -> PathBuf {
    std::env::var_os("USERPROFILE")
        .or_else(|| std::env::var_os("HOME"))
        .map(PathBuf::from)
        .unwrap_or_else(std::env::temp_dir)
}

// ============================================================================
// Persistent & runtime state DTOs
// ============================================================================

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CredentialsFile {
    #[serde(default)]
    web_search: HashMap<String, String>,
    #[serde(default)]
    decision_model_secret: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SubscriptionOfferingModel {
    id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    display_name: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SubscriptionApiOffering {
    plan: String,
    format: String,
    base_url: String,
    suggested_model: String,
    models: Vec<SubscriptionOfferingModel>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SubscriptionAccountRecord {
    provider: String,
    display_label: String,
    #[serde(default)]
    account: Option<String>,
    #[serde(default)]
    expires_at: Option<u64>,
    #[serde(default)]
    connected: bool,
    #[serde(default)]
    login_methods: Vec<String>,
    #[serde(default)]
    reauthentication_required: bool,
    #[serde(default)]
    vault_unavailable: bool,
    suggested_format: String,
    suggested_base_url: String,
    suggested_model: String,
    #[serde(default)]
    api_offerings: Vec<SubscriptionApiOffering>,
    #[serde(default)]
    management_url: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SubscriptionAccountInstanceRecord {
    account_id: String,
    is_default: bool,
    supports_multiple_accounts: bool,
    enabled: bool,
    #[serde(default)]
    upstream_account_id: Option<String>,
    account: SubscriptionAccountRecord,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct SubscriptionsFile {
    #[serde(default)]
    instances: Vec<SubscriptionAccountInstanceRecord>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SubscriptionLoginSessionRecord {
    provider: String,
    session_id: String,
    account_id: String,
    status: String,
    method: Option<String>,
    authorization_url: Option<String>,
    user_code: Option<String>,
    instructions: Option<String>,
    error: Option<String>,
    account: Option<SubscriptionAccountRecord>,
}

fn default_subscription_instances() -> Vec<SubscriptionAccountInstanceRecord> {
    let specs: &[(&str, &str, &str, &str, &str, bool)] = &[
        (
            "codex",
            "ChatGPT / Codex",
            "responses",
            "https://chatgpt.com/backend-api/codex",
            "gpt-5-codex",
            true,
        ),
        (
            "antigravity",
            "Antigravity",
            "gemini",
            "https://generativelanguage.googleapis.com/v1beta",
            "gemini-2.5-pro",
            true,
        ),
        (
            "opencode",
            "OpenCode",
            "openai",
            "https://opencode.ai/zen/v1",
            "claude-sonnet-4-5",
            true,
        ),
        (
            "grok",
            "Grok",
            "openai",
            "https://api.x.ai/v1",
            "grok-4",
            false,
        ),
        (
            "hermes",
            "Hermes",
            "openai",
            "https://api.nousresearch.com/v1",
            "hermes-3-llama-3.1-405b",
            false,
        ),
        (
            "workbuddy",
            "WorkBuddy",
            "openai",
            "https://api.workbuddy.dev/v1",
            "workbuddy-pro",
            false,
        ),
        (
            "workbuddy_ai",
            "WorkBuddy AI",
            "openai",
            "https://api.workbuddy.ai/v1",
            "workbuddy-ai-pro",
            false,
        ),
        (
            "zcode",
            "ZCode",
            "openai",
            "https://api.z.ai/api/paas/v4",
            "glm-4.5",
            false,
        ),
        (
            "zcode_cn",
            "ZCode CN",
            "openai",
            "https://open.bigmodel.cn/api/paas/v4",
            "glm-4.5",
            false,
        ),
    ];

    specs
        .iter()
        .map(
            |(provider, label, format, base_url, model, multi)| SubscriptionAccountInstanceRecord {
                account_id: (*provider).to_string(),
                is_default: true,
                supports_multiple_accounts: *multi,
                enabled: true,
                upstream_account_id: None,
                account: SubscriptionAccountRecord {
                    provider: (*provider).to_string(),
                    display_label: (*label).to_string(),
                    account: None,
                    expires_at: None,
                    connected: false,
                    login_methods: vec!["browser".to_string(), "device".to_string()],
                    reauthentication_required: false,
                    vault_unavailable: false,
                    suggested_format: (*format).to_string(),
                    suggested_base_url: (*base_url).to_string(),
                    suggested_model: (*model).to_string(),
                    api_offerings: if *provider == "opencode" {
                        vec![
                            SubscriptionApiOffering {
                                plan: "zen".to_string(),
                                format: "openai".to_string(),
                                base_url: "https://opencode.ai/zen/v1".to_string(),
                                suggested_model: "claude-sonnet-4-5".to_string(),
                                models: vec![SubscriptionOfferingModel {
                                    id: "claude-sonnet-4-5".to_string(),
                                    display_name: Some("Claude Sonnet 4.5".to_string()),
                                }],
                            },
                            SubscriptionApiOffering {
                                plan: "go".to_string(),
                                format: "openai".to_string(),
                                base_url: "https://opencode.ai/go/v1".to_string(),
                                suggested_model: "gpt-5".to_string(),
                                models: vec![SubscriptionOfferingModel {
                                    id: "gpt-5".to_string(),
                                    display_name: Some("GPT-5".to_string()),
                                }],
                            },
                        ]
                    } else {
                        Vec::new()
                    },
                    management_url: None,
                },
            },
        )
        .collect()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct AgyAccountRecord {
    id: String,
    #[serde(default)]
    email: Option<String>,
    #[serde(default)]
    display_name: Option<String>,
    auth_kind: String,
    #[serde(default)]
    gemini_dir: Option<String>,
    active: bool,
    last_verified_at: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct AgyAuthFile {
    #[serde(default)]
    accounts: Vec<AgyAccountRecord>,
    #[serde(default)]
    active_account_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct AgySignInFlowRecord {
    flow_id: String,
    phase: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    verification_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
    #[serde(skip)]
    gemini_dir: Option<String>,
}

#[derive(Debug, Clone)]
struct DialogQueueExecutionPayload {
    turn_id: Option<String>,
    content: String,
    original_user_input: Option<String>,
    images: Vec<Value>,
    user_message_metadata: Option<Value>,
    workspace_id: Option<String>,
    workspace_path: Option<String>,
    remote_connection_id: Option<String>,
    model_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DialogQueueItemRecord {
    turn_id: String,
    display_content: String,
    preview_truncated: bool,
    attachment_count: usize,
    agent_type: String,
    created_at_ms: u64,
    status: String,
    reason: Option<String>,
    target_turn_id: Option<String>,
    steering_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    origin: Option<String>,
    #[serde(skip)]
    payload: Option<Arc<DialogQueueExecutionPayload>>,
}

#[derive(Debug, Clone)]
struct SessionDialogQueueState {
    queue_epoch: String,
    revision: u64,
    active_turn_id: Option<String>,
    items: Vec<DialogQueueItemRecord>,
    history_receipts: BoundedLruMap<String, DialogQueueItemRecord>,
}

impl SessionDialogQueueState {
    fn new() -> Self {
        Self {
            queue_epoch: format!("epoch-{}", Uuid::new_v4().simple()),
            revision: 0,
            active_turn_id: None,
            items: Vec::new(),
            history_receipts: BoundedLruMap::new(MAX_HISTORY_RECEIPTS_PER_SESSION),
        }
    }

    fn record_receipt(&mut self, mut item: DialogQueueItemRecord) {
        // Receipts serve display and idempotency only. Only an executable
        // queued item may retain original input, Base64 images and metadata.
        item.payload = None;
        self.history_receipts.insert_with_prefer_evict(
            item.turn_id.clone(),
            item,
            |receipt| receipt.status != "queued",
        );
    }

    fn snapshot(
        &self,
        session_id: &str,
        receipt: Option<DialogQueueItemRecord>,
        fallback_active_turn_id: Option<String>,
    ) -> Value {
        let active_turn_id = self.active_turn_id.clone().or(fallback_active_turn_id);
        json!({
            "sessionId": session_id,
            "queueEpoch": self.queue_epoch,
            "revision": self.revision,
            "activeTurnId": active_turn_id,
            "items": self.items,
            "supportsReorder": true,
            "capacity": DIALOG_QUEUE_CAPACITY,
            "used": self.items.len(),
            "receipt": receipt,
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct BackgroundCommandActivityRecord {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) agent_session_id: Option<String>,
    pub(crate) exec_session_id: u64,
    pub(crate) command: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) workdir: Option<String>,
    pub(crate) remote: bool,
    pub(crate) tty: bool,
    pub(crate) terminal_size: Option<Value>,
    pub(crate) status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) exit_code: Option<i32>,
    pub(crate) started_at: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) ended_at: Option<u64>,
    pub(crate) retained_bytes: usize,
    pub(crate) retained_limit_bytes: usize,
    pub(crate) truncated_from_start: bool,
    #[serde(skip)]
    pub(crate) chunks: VecDeque<String>,
    #[serde(skip)]
    first_chunk: usize,
    #[serde(skip)]
    partial_first_chunk: bool,
}

impl BackgroundCommandActivityRecord {
    fn trim_output(&mut self) {
        // A byte budget alone does not bound the overhead of tiny strings.
        while self.chunks.len() > 4096 || (self.retained_bytes > self.retained_limit_bytes && self.chunks.len() > 1) {
            let removed = self.chunks.pop_front().expect("nonempty output");
            self.retained_bytes -= removed.len();
            self.first_chunk += 1;
            self.partial_first_chunk = false;
            self.truncated_from_start = true;
        }
        if let Some(chunk) = self.chunks.front_mut().filter(|s| s.len() > self.retained_limit_bytes) {
            let mut start = chunk.len() - self.retained_limit_bytes;
            while !chunk.is_char_boundary(start) { start += 1; }
            // Allocate the suffix: drain() would retain the original oversized capacity.
            *chunk = chunk[start..].to_owned();
            self.retained_bytes = chunk.len();
            self.partial_first_chunk = true;
            self.truncated_from_start = true;
        }
    }

    fn output_since(&self, cursor: usize) -> Value {
        let next = self.first_chunk + self.chunks.len();
        let reset = cursor < self.first_chunk || cursor > next
            || (cursor == self.first_chunk && self.partial_first_chunk);
        let from = if reset { 0 } else { cursor - self.first_chunk };
        let chunks: Vec<_> = self.chunks.iter().skip(from).collect();
        let snapshot = (cursor == 0 || reset).then(|| self.chunks.iter().map(String::as_str).collect::<String>());
        json!({ "metadata": self, "cursor": next, "reset": reset, "snapshot": snapshot, "chunks": chunks })
    }
}

/// Running commands are not a cache. Retire only completed output, for
/// which read_background_command_output already has an explicit pruned reply.
fn trim_finished_commands(commands: &mut HashMap<u64, BackgroundCommandActivityRecord>) {
    if commands.len() <= MAX_FINISHED_BACKGROUND_COMMANDS {
        return;
    }
    let mut finished: Vec<_> = commands.values()
        .filter(|record| record.status != "running")
        .filter_map(|record| Some((record.ended_at?, record.exec_session_id)))
        .collect();
    let excess = finished.len().saturating_sub(MAX_FINISHED_BACKGROUND_COMMANDS);
    if excess > 0 {
        finished.sort_unstable();
        for (_, id) in finished.into_iter().take(excess) {
            commands.remove(&id);
        }
    }
}

fn build_background_command_lifecycle_payload(record: &BackgroundCommandActivityRecord) -> Value {
    let timestamp = now_unix_secs();
    json!({
        "type": "BackgroundCommandLifecycle",
        "value": {
            "agent_session_id": record.agent_session_id,
            "exec_session_id": record.exec_session_id,
            "command": record.command,
            "workdir": record.workdir,
            "remote": record.remote,
            "tty": record.tty,
            "status": record.status,
            "exit_code": record.exit_code,
            "started_at": normalize_unix_secs(record.started_at),
            "ended_at": record.ended_at.map(normalize_unix_secs),
            "timestamp": timestamp,
        }
    })
}

fn emit_background_command_lifecycle(
    events: &DaemonEventBus,
    record: &BackgroundCommandActivityRecord,
) {
    events.emit(
        EVENT_BACKGROUND_COMMAND_LIFECYCLE,
        build_background_command_lifecycle_payload(record),
    );
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SessionThreadGoalRecord {
    goal_id: String,
    session_id: String,
    objective: String,
    status: String,
    token_budget: Option<u64>,
    tokens_used: u64,
    time_used_seconds: u64,
    created_at: u64,
    updated_at: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SessionGoalsFile {
    #[serde(default)]
    goals: HashMap<String, SessionThreadGoalRecord>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SessionMemoryModesFile {
    #[serde(default)]
    modes: HashMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ControlConversationRecord {
    session_id: String,
    workspace_id: String,
    workspace_path: String,
    #[serde(default)]
    exchanges: Vec<VoiceExchangeEntry>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct VoiceExchangeEntry {
    exchange_id: String,
    session_id: String,
    user_text: String,
    assistant_text: String,
    recorded_at_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ProjectPermissionGrantRecord {
    project_id: String,
    action: String,
    resource: String,
    created_at_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ProjectPermissionRuleRecord {
    action: String,
    resource: String,
    effect: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ProjectPermissionAuditRecord {
    audit_id: String,
    project_id: String,
    action: String,
    resource: String,
    outcome: String,
    timestamp_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    detail: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ProjectPermissionBucket {
    #[serde(default)]
    grants: Vec<ProjectPermissionGrantRecord>,
    #[serde(default)]
    rules: Vec<ProjectPermissionRuleRecord>,
    #[serde(default)]
    revision: String,
    #[serde(default)]
    audit: Vec<ProjectPermissionAuditRecord>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ProjectPermissionsFile {
    #[serde(default)]
    projects: HashMap<String, ProjectPermissionBucket>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct TurnCheckpointRecord {
    checkpoint_id: String,
    session_id: String,
    turn_id: String,
    turn_index: u32,
    boundary: String,
    captured_at_ms: u64,
    quality: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    workspace_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    git_head: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    checkpoint_commit: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    omitted_paths: Option<Vec<String>>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct TurnCheckpointsFile {
    #[serde(default)]
    by_session: HashMap<String, Vec<TurnCheckpointRecord>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct FlintTurnQueuePrompt {
    id: String,
    session_id: String,
    content: String,
    mode: String,
    created_at: String,
    status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    origin: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    delivery_ids: Option<[String; 2]>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    composer_draft: Option<Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    image_contexts: Vec<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    workspace_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    workspace_path: Option<String>,
    // Keep the negative capability across queue persistence: a prompt admitted
    // for remote ACP cannot be rerouted into a local kernel after restart.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    requires_remote_workspace: bool,
}

impl FlintTurnQueuePrompt {
    fn is_delivery(&self) -> bool {
        self.origin.as_deref() == Some(crate::chief_delivery::ORIGIN)
    }

    fn display_text(&self) -> &str {
        if !self.is_delivery() {
            return &self.content;
        }
        self.composer_draft.as_ref()
            .and_then(|d| d.get("value")).and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty()).unwrap_or("「协作交付」")
    }

    // Queue events and receipts must not expose the model's internal prompt.
    fn public_view(&self) -> Self {
        let mut view = self.clone();
        if self.is_delivery() {
            view.content = self.display_text().to_owned();
            view.delivery_ids = None;
        }
        view
    }

    fn require_native_local_scope(&self) -> Result<(), String> {
        if self.requires_remote_workspace {
            return Err(crate::kernel::NATIVE_SSH_UNBOUND.into());
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct FlintTurnQueueFile {
    #[serde(default)]
    prompts: Vec<FlintTurnQueuePrompt>,
}

fn is_active_turn_queue_status(status: &str) -> bool {
    matches!(status, "pending" | "dispatching")
}

impl FlintTurnQueueFile {
    fn recover_interrupted_dispatches(&mut self) {
        for item in &mut self.prompts {
            if item.status == "dispatching" {
                item.status = "failed".to_string();
            }
        }
    }

    fn prune_terminal(&mut self) {
        let terminal_count = self
            .prompts
            .iter()
            .filter(|p| !is_active_turn_queue_status(&p.status))
            .count();
        if terminal_count <= MAX_TERMINAL_TURN_PROMPTS {
            return;
        }
        let mut to_drop = terminal_count - MAX_TERMINAL_TURN_PROMPTS;
        self.prompts.retain(|p| {
            if !is_active_turn_queue_status(&p.status) && to_drop > 0 {
                to_drop -= 1;
                false
            } else {
                true
            }
        });
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct FlintWorkerRecord {
    id: String,
    #[serde(default)]
    item_id: Option<String>,
    title: String,
    status: String,
    #[serde(default)]
    session_id: Option<String>,
    #[serde(default)]
    workspace_id: Option<String>,
    #[serde(default)]
    worktree_path: Option<String>,
    #[serde(default)]
    branch: Option<String>,
    engine: String,
    #[serde(default)]
    last_report: Option<String>,
    started_at: String,
    updated_at: String,
}

fn is_terminal_worker_status(status: &str) -> bool {
    matches!(status, "completed" | "failed" | "stopped")
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct FlintWorkersFile {
    #[serde(default)]
    workers: Vec<FlintWorkerRecord>,
}

impl FlintWorkersFile {
    fn prune_terminal(&mut self) {
        let terminal_count = self
            .workers
            .iter()
            .filter(|w| is_terminal_worker_status(&w.status))
            .count();
        if terminal_count <= MAX_TERMINAL_WORKERS {
            return;
        }
        let mut to_drop = terminal_count - MAX_TERMINAL_WORKERS;
        self.workers.retain(|w| {
            if is_terminal_worker_status(&w.status) && to_drop > 0 {
                to_drop -= 1;
                false
            } else {
                true
            }
        });
    }
}

#[derive(Debug)]
struct ChatAiRuntimeState {
    ai_initialized: bool,
    client_refresh_epoch: u64,
    sessions_created: u64,
    messages_processed: u64,
    tools_executed: u64,
    credentials: CredentialsFile,
    subscriptions: SubscriptionsFile,
    subscription_logins: BoundedLruMap<String, SubscriptionLoginSessionRecord>,
    agy_auth: AgyAuthFile,
    agy_flows: BoundedLruMap<String, AgySignInFlowRecord>,
    dialog_queues: BoundedLruMap<String, SessionDialogQueueState>,
    deep_review_queues: BoundedLruMap<String, Value>,
    background_commands: HashMap<u64, BackgroundCommandActivityRecord>,
    cancelled_tools: BoundedLruSet<String>,
    started_user_questions: BoundedLruMap<String, u64>,
    subagent_timeouts: BoundedLruMap<String, Value>,
    session_goals: SessionGoalsFile,
    session_memory_modes: SessionMemoryModesFile,
    control_conversation: Option<ControlConversationRecord>,
    project_permissions: ProjectPermissionsFile,
    turn_checkpoints: TurnCheckpointsFile,
    turn_queue: FlintTurnQueueFile,
    workers: FlintWorkersFile,
    active_btw_requests: BoundedLruMap<String, chat_ai_streams::ActiveBtwHandle>,
    active_editor_ai_requests: BoundedLruMap<String, CancellationToken>,
    channel_sync_models_cache: BoundedLruMap<String, Vec<chat_ai_streams::RemoteChannelModel>>,
    stream_ids: BoundedLruMap<String, String>,
}

/// Thread-safe, disk-backed store for all `chat_ai` daemon RPC domains.
pub struct ChatAiStore {
    base_dir: PathBuf,
    config_store: Arc<ConfigStore>,
    sessions_store: Arc<SessionStore>,
    extensions_store: std::sync::Mutex<Option<Arc<crate::extensions::ExtensionsStore>>>,
    kernel_manager: std::sync::Mutex<Option<Arc<crate::kernel::DaemonKernelManager>>>,
    drain_watcher_started: std::sync::atomic::AtomicBool,
    started_at: Instant,
    state: Mutex<ChatAiRuntimeState>,
    io_lock: Mutex<()>,
}

impl ChatAiStore {
    /// Creates a store rooted at `base_dir` (ideal for hermetic unit tests).
    pub fn new(
        base_dir: PathBuf,
        config_store: Arc<ConfigStore>,
        sessions_store: Arc<SessionStore>,
    ) -> Self {
        let data_dir = base_dir.join("chat_ai");
        let credentials: CredentialsFile =
            read_json_or_default(&data_dir.join("credentials.json"));
        let mut subscriptions: SubscriptionsFile =
            read_json_or_default(&data_dir.join("subscriptions.json"));
        if subscriptions.instances.is_empty() {
            subscriptions.instances = default_subscription_instances();
        }
        let agy_auth: AgyAuthFile = read_json_or_default(&data_dir.join("agy_auth.json"));
        let session_goals: SessionGoalsFile =
            read_json_or_default(&data_dir.join("session_goals.json"));
        let session_memory_modes: SessionMemoryModesFile =
            read_json_or_default(&data_dir.join("session_memory_modes.json"));
        let control_conversation: Option<ControlConversationRecord> =
            fs::read_to_string(data_dir.join("control_conversation.json"))
                .ok()
                .and_then(|s| serde_json::from_str(&s).ok());
        let project_permissions: ProjectPermissionsFile =
            read_json_or_default(&data_dir.join("project_permissions.json"));
        let turn_checkpoints: TurnCheckpointsFile =
            read_json_or_default(&data_dir.join("turn_checkpoints.json"));
        let mut turn_queue: FlintTurnQueueFile =
            read_json_or_default(&data_dir.join("turn_queue.json"));
        turn_queue.recover_interrupted_dispatches();
        turn_queue.prune_terminal();
        let mut workers: FlintWorkersFile = read_json_or_default(&data_dir.join("workers.json"));
        workers.prune_terminal();

        let runtime = ChatAiRuntimeState {
            ai_initialized: false,
            client_refresh_epoch: 0,
            sessions_created: 0,
            messages_processed: 0,
            tools_executed: 0,
            credentials,
            subscriptions,
            subscription_logins: BoundedLruMap::new(MAX_SUBSCRIPTION_LOGINS),
            agy_auth,
            agy_flows: BoundedLruMap::new(MAX_AGY_FLOWS),
            dialog_queues: BoundedLruMap::new(MAX_DIALOG_QUEUES),
            deep_review_queues: BoundedLruMap::new(MAX_DEEP_REVIEW_QUEUES),
            background_commands: HashMap::new(),
            cancelled_tools: BoundedLruSet::new(MAX_CANCELLED_TOOLS),
            started_user_questions: BoundedLruMap::new(MAX_STARTED_USER_QUESTIONS),
            subagent_timeouts: BoundedLruMap::new(MAX_SUBAGENT_TIMEOUTS),
            session_goals,
            session_memory_modes,
            control_conversation,
            project_permissions,
            turn_checkpoints,
            turn_queue,
            workers,
            active_btw_requests: BoundedLruMap::new(MAX_ACTIVE_BTW_REQUESTS),
            active_editor_ai_requests: BoundedLruMap::new(MAX_ACTIVE_EDITOR_AI_REQUESTS),
            channel_sync_models_cache: BoundedLruMap::new(MAX_CHANNEL_SYNC_CACHE),
            stream_ids: BoundedLruMap::new(MAX_STREAM_IDS),
        };

        Self {
            base_dir,
            config_store,
            sessions_store,
            extensions_store: std::sync::Mutex::new(None),
            kernel_manager: std::sync::Mutex::new(None),
            drain_watcher_started: std::sync::atomic::AtomicBool::new(false),
            started_at: Instant::now(),
            state: Mutex::new(runtime),
            io_lock: Mutex::new(()),
        }
    }

    pub fn attach_extensions_store(&self, extensions: Arc<crate::extensions::ExtensionsStore>) {
        if let Ok(mut slot) = self.extensions_store.lock() {
            *slot = Some(extensions);
        }
    }

    pub fn attach_kernel_manager(&self, kernel_manager: Arc<crate::kernel::DaemonKernelManager>) {
        if let Ok(mut slot) = self.kernel_manager.lock() {
            *slot = Some(kernel_manager);
        }
    }

    fn interaction_snapshot(&self, session_id: &str) -> Value {
        if let Ok(guard) = self.kernel_manager.lock() {
            if let Some(km) = guard.as_ref() {
                return km.interaction_snapshot(session_id);
            }
        }
        let uim_snap = openbitfun_core::service::host_bridges::user_input_manager::get_user_input_manager()
            .pending_question_snapshot(session_id);
        let questions: Vec<Value> = uim_snap
            .questions
            .into_iter()
            .filter_map(|q| serde_json::to_value(q).ok())
            .collect();
        json!({
            "sessionId": session_id,
            "userQuestions": { "revision": uim_snap.revision, "questions": questions },
            "permissions": { "revision": 0, "requests": [] }
        })
    }

    fn active_kernel_turn_id(&self, session_id: &str) -> Option<String> {
        self.kernel_manager
            .lock()
            .ok()
            .and_then(|guard| guard.as_ref().and_then(|km| km.active_turn_id(session_id)))
    }

    fn get_kernel_manager(&self) -> Option<Arc<crate::kernel::DaemonKernelManager>> {
        self.kernel_manager.lock().ok().and_then(|g| g.clone())
    }

    async fn collect_runtime_probe(&self) -> chat_ai_streams::RuntimeProbeSnapshot {
        let km = self.get_kernel_manager();
        let kernel_attached = km.is_some();
        let extensions_attached = self
            .extensions_store
            .lock()
            .ok()
            .is_some_and(|slot| slot.is_some());
        let kernel_sessions_root = km
            .as_ref()
            .map(|k| k.sessions_root().to_path_buf())
            .unwrap_or_else(|| self.base_dir.join("kernel_sessions"));

        let (
            configured_models,
            enabled_models,
            config_file_exists,
            config_readable,
            filesystem_ready,
            sessions_root_ready,
            search_tools_ready,
            persisted_sessions,
            kernel_sessions,
        ) = chat_ai_streams::probe_config_and_storage(
            &self.config_store,
            &self.base_dir,
            self.sessions_store.root_dir(),
            self.sessions_store.projects_root(),
            &kernel_sessions_root,
        )
        .await;

        let guard = self.state.lock().await;
        let active_workers = guard
            .workers
            .workers
            .iter()
            .filter(|w| {
                !matches!(
                    w.status.as_str(),
                    "completed" | "failed" | "stopped" | "cancelled"
                )
            })
            .count();

        chat_ai_streams::RuntimeProbeSnapshot {
            ai_initialized: guard.ai_initialized,
            configured_models,
            enabled_models,
            config_file_exists,
            config_readable,
            filesystem_ready,
            sessions_root_ready,
            search_tools_ready,
            kernel_attached,
            extensions_attached,
            persisted_sessions,
            kernel_sessions,
            active_btw_requests: guard.active_btw_requests.len(),
            active_editor_ai_requests: guard.active_editor_ai_requests.len(),
            active_dialog_queues: guard.dialog_queues.len(),
            active_workers,
            background_commands: guard.background_commands.len(),
            sessions_created_counter: guard.sessions_created,
            messages_processed_counter: guard.messages_processed,
            tools_executed_counter: guard.tools_executed,
            client_refresh_epoch: guard.client_refresh_epoch,
            uptime_seconds: self.started_at.elapsed().as_secs(),
        }
    }

    fn ensure_queue_drain_watcher(self: &Arc<Self>, events: DaemonEventBus) {
        if self
            .drain_watcher_started
            .swap(true, std::sync::atomic::Ordering::AcqRel)
        {
            return;
        }
        let store = Arc::clone(self);
        let mut rx = events.subscribe();
        tokio::spawn(async move {
            loop {
                match rx.recv().await {
                    Ok(evt) => {
                        if matches!(
                            evt.event.as_str(),
                            "agentic://dialog-turn-completed"
                                | "agentic://dialog-turn-cancelled"
                                | "agentic://dialog-turn-failed"
                        ) {
                            if let Some(sid) = evt
                                .payload
                                .get("sessionId")
                                .and_then(Value::as_str)
                                .map(str::trim)
                                .filter(|s| !s.is_empty())
                                .map(str::to_owned)
                            {
                                store.drain_dialog_queue_for_session(&sid, &events).await;
                                store.drain_flint_turn_queue_for_session(&sid, &events).await;
                            }
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                        // A dropped terminal event must not strand a delivery indefinitely.
                        let pending: BTreeSet<_> = store.state.lock().await.turn_queue.prompts
                            .iter().filter(|p| p.status == "pending" && p.is_delivery())
                            .map(|p| p.session_id.clone()).collect();
                        for sid in pending {
                            store.drain_flint_turn_queue_for_session(&sid, &events).await;
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                }
            }
        });
    }

    async fn resolve_session_routing_info(
        &self,
        session_id: &str,
        hint_ws_id: Option<&str>,
        hint_ws_path: Option<&str>,
    ) -> (Option<String>, Option<String>, Option<String>, Option<String>, Option<String>) {
        let mut req_map = Map::new();
        if let Some(ws_id) = hint_ws_id {
            req_map.insert("workspaceId".to_string(), Value::String(ws_id.to_string()));
        }
        if let Some(ws_path) = hint_ws_path {
            req_map.insert("workspacePath".to_string(), Value::String(ws_path.to_string()));
        }
        if let Ok(Some(meta)) = self.sessions_store
            .load_session_metadata(SessionScope::from_value(&Value::Object(req_map)), session_id)
            .await
        {
            return Self::routing_from_metadata(session_id, meta, hint_ws_id, hint_ws_path);
        }
        let fallback_agent_type =
            infer_acp_client_id_from_session_id(session_id).map(|client| format!("acp:{client}"));
        (
            fallback_agent_type,
            hint_ws_id.map(ToOwned::to_owned),
            hint_ws_path.map(ToOwned::to_owned),
            None,
            None,
        )
    }

    fn routing_from_metadata(
        session_id: &str,
        meta: SessionMetadata,
        hint_ws_id: Option<&str>,
        hint_ws_path: Option<&str>,
    ) -> (Option<String>, Option<String>, Option<String>, Option<String>, Option<String>) {
        let exec_path = meta.custom_metadata.as_ref()
            .and_then(|c| c.get("executionTarget"))
            .and_then(|t| t.get("rootPath").or_else(|| t.get("root_path")))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned);
        let agent = extract_acp_client_id_from_metadata(session_id, &meta)
            .map(|client| format!("acp:{client}"))
            .unwrap_or(meta.agent_type);
        (
            Some(agent),
            meta.workspace_id.or_else(|| hint_ws_id.map(ToOwned::to_owned)),
            exec_path.or(meta.workspace_path).or(meta.project_workspace_path)
                .or_else(|| hint_ws_path.map(ToOwned::to_owned)),
            meta.remote_connection_id,
            (!meta.model_name.trim().is_empty()).then_some(meta.model_name),
        )
    }

    async fn is_acp_session(&self, session_id: &str, req: &Value) -> bool {
        if is_acp_session_id_prefix(session_id) {
            return true;
        }
        if get_non_empty_str(req, &["agentType", "agent_type"])
            .is_some_and(|a| a.starts_with("acp:"))
        {
            return true;
        }
        if req
            .get("message")
            .and_then(|m| get_non_empty_str(m, &["agentType", "agent_type"]))
            .is_some_and(|a| a.starts_with("acp:"))
        {
            return true;
        }
        if let Ok(Some(meta)) = self.sessions_store
            .load_session_metadata(SessionScope::from_value(req), session_id).await {
            return is_acp_session_metadata(session_id, &meta);
        }
        false
    }

    async fn recover_acp_session_history(
        &self,
        req: &Value,
        session_id: &str,
        metadata: &SessionMetadata,
    ) {
        let Some(acp_bridge) = self.sessions_store.get_acp_bridge() else {
            return;
        };
        let ws_id = get_non_empty_str(
            req,
            &[
                "workspaceId",
                "workspace_id",
                "projectWorkspaceId",
                "project_workspace_id",
            ],
        )
        .or(metadata.workspace_id.as_deref());
        let ws_path = get_non_empty_str(
            req,
            &[
                "workspacePath",
                "workspace_path",
                "projectWorkspacePath",
                "project_workspace_path",
            ],
        )
        .or(metadata.workspace_path.as_deref())
        .or(metadata.project_workspace_path.as_deref());

        let sessions_root = self
            .sessions_store
            .resolve_storage_directory(ws_id, ws_path, Some(session_id))
            .await
            .ok()
            .and_then(|dir| dir.parent().map(Path::to_path_buf));
        let Some(sessions_root) = sessions_root else {
            return;
        };
        match acp_bridge.service().await {
            Ok(service) => {
                if let Err(err) = service
                    .recover_stored_dialog_turn(&sessions_root, session_id)
                    .await
                {
                    log::warn!(
                        "Failed to recover interrupted ACP history while restoring session: session_id={} error={}",
                        session_id,
                        err
                    );
                }
            }
            Err(err) => {
                log::warn!(
                    "ACP client service unavailable for interrupted history recovery: session_id={} error={}",
                    session_id,
                    err
                );
            }
        }
    }

    #[allow(dead_code)]
    pub(crate) async fn register_background_command(
        &self,
        mut record: BackgroundCommandActivityRecord,
        events: &DaemonEventBus,
    ) {
        record.started_at = normalize_unix_secs(record.started_at);
        record.ended_at = record.ended_at.map(normalize_unix_secs);
        record.retained_bytes = record.chunks.iter().map(String::len).sum();
        record.trim_output();
        let snapshot = record.clone();
        {
            let mut guard = self.state.lock().await;
            guard
                .background_commands
                .insert(record.exec_session_id, record);
            trim_finished_commands(&mut guard.background_commands);
        }
        emit_background_command_lifecycle(events, &snapshot);
    }

    #[allow(dead_code)]
    pub(crate) async fn update_background_command_status(
        &self,
        exec_session_id: u64,
        status: &str,
        exit_code: Option<i32>,
        events: &DaemonEventBus,
    ) -> Option<BackgroundCommandActivityRecord> {
        let updated = {
            let mut guard = self.state.lock().await;
            let record = guard.background_commands.get_mut(&exec_session_id)?;
            record.status = status.to_string();
            if exit_code.is_some() {
                record.exit_code = exit_code;
            }
            if status != "running" {
                record.ended_at = Some(now_unix_secs());
            }
            let updated = record.clone();
            trim_finished_commands(&mut guard.background_commands);
            updated
        };
        emit_background_command_lifecycle(events, &updated);
        Some(updated)
    }

    async fn dispatch_kernel_turn(
        &self,
        km: &Arc<crate::kernel::DaemonKernelManager>,
        session_id: &str,
        agent_type: &str,
        payload: &DialogQueueExecutionPayload,
        events: &DaemonEventBus,
    ) -> Result<(), String> {
        if session_id.starts_with("acp:") || agent_type.starts_with("acp:") {
            return Err(format!(
                "ACP session '{session_id}' cannot be dispatched to built-in flint-kernel"
            ));
        }
        let delivery = payload.user_message_metadata.as_ref()
            .and_then(|m| m.get("origin")).and_then(Value::as_str) == Some(crate::chief_delivery::ORIGIN);
        let (meta_agent_type, meta_ws_id, meta_ws_path, meta_remote_conn, meta_model) = if delivery {
            let owner = payload.workspace_id.as_deref().ok_or("Missing Chief workspace")?;
            let meta = crate::chief_delivery::target_metadata(&self.sessions_store, session_id, owner)
                .await.ok_or("Chief delivery target no longer exists")?;
            Self::routing_from_metadata(session_id, meta, None, None)
        } else {
            self.resolve_session_routing_info(
                session_id,
                payload.workspace_id.as_deref(),
                payload.workspace_path.as_deref(),
            ).await
        };
        if meta_agent_type
            .as_deref()
            .is_some_and(|a| a.starts_with("acp:"))
        {
            return Err(format!(
                "ACP session '{session_id}' cannot be dispatched to built-in flint-kernel"
            ));
        }
        let workspace_id = payload.workspace_id.clone().or(meta_ws_id);
        let workspace_path = payload.workspace_path.clone().or(meta_ws_path);
        let remote_connection_id = payload.remote_connection_id.clone().or(meta_remote_conn);
        let model_id = payload.model_id.clone().or(meta_model);
        let preset_override = payload
            .user_message_metadata
            .as_ref()
            .and_then(|m| get_non_empty_str(m, &["kernelPreset", "kernel_preset"]))
            .map(ToOwned::to_owned)
            .or_else(|| {
                (!agent_type.trim().is_empty())
                    .then(|| crate::kernel::map_agent_type_to_preset(agent_type))
            });

        let legacy_session_dir = self
            .sessions_store
            .resolve_storage_directory(
                workspace_id.as_deref(),
                workspace_path.as_deref(),
                Some(session_id),
            )
            .await
            .ok()
            .map(|p| p.to_string_lossy().into_owned());

        let open_req = crate::kernel::OpenKernelSessionRequest {
            session_id: session_id.to_string(),
            workspace_path: workspace_path.clone(),
            workspace_id: workspace_id.clone(),
            remote_connection_id: remote_connection_id.clone(),
            preset_id: preset_override,
            model_id,
            legacy_session_dir,
            ..Default::default()
        };
        km.open_session(open_req, events.clone()).await?;
        km.prepare_turn_context(
            session_id,
            crate::kernel::TurnStartMetadata {
                user_input: if delivery {
                    payload.original_user_input.clone().unwrap_or_else(|| "「协作交付」".into())
                } else {
                    payload.content.clone()
                },
                original_user_input: payload.original_user_input.clone(),
                user_message_metadata: payload.user_message_metadata.clone(),
                workspace_path,
                workspace_id,
                remote_connection_id,
            },
        );
        km.submit_turn_with_id(
            session_id,
            payload.turn_id.clone(),
            payload.content.clone(),
            payload.images.clone(),
        )
    }

    async fn drain_dialog_queue_for_session(&self, session_id: &str, events: &DaemonEventBus) {
        if session_id.starts_with("acp:") {
            return;
        }
        let Some(km) = self.get_kernel_manager() else {
            return;
        };
        if km.is_session_busy(session_id) {
            return;
        }
        let next_item = {
            let mut guard = self.state.lock().await;
            let Some(queue) = guard.dialog_queues.get_mut(&session_id.to_string()) else {
                return;
            };
            queue.active_turn_id = None;
            if queue.items.is_empty() {
                return;
            }
            let item = queue.items.remove(0);
            queue.revision = queue.revision.saturating_add(1);
            Some(item)
        };

        let Some(mut item) = next_item else {
            return;
        };
        let Some(payload) = item.payload.take() else {
            return;
        };
        let dispatch_res = self
            .dispatch_kernel_turn(&km, session_id, &item.agent_type, &payload, events)
            .await;
        let snapshot = {
            let mut guard = self.state.lock().await;
            let queue = guard
                .dialog_queues
                .get_or_insert_with(session_id.to_string(), SessionDialogQueueState::new);
            match dispatch_res {
                Ok(()) => {
                    item.status = "started".to_string();
                    queue.active_turn_id = Some(item.turn_id.clone());
                }
                Err(err) => {
                    item.status = "failed".to_string();
                    item.reason = Some(err);
                }
            }
            queue.record_receipt(item.clone());
            queue.snapshot(session_id, Some(item), self.active_kernel_turn_id(session_id))
        };
        events.emit("agentic://dialog-queue-updated", snapshot);
    }

    async fn dispatch_flint_turn_prompt(
        &self,
        prompt: &FlintTurnQueuePrompt,
        events: &DaemonEventBus,
    ) -> Result<(), String> {
        let (agent_type, ws_id, ws_path, remote_conn, model_name) = if prompt.is_delivery() {
            // Never route a delivery using another bucket's metadata, inferred
            // engine or active workspace, even when the original session is gone.
            let owner = prompt.workspace_id.as_deref().ok_or("Missing Chief workspace")?;
            let meta = crate::chief_delivery::target_metadata(&self.sessions_store, &prompt.session_id, owner)
                .await.ok_or("Chief delivery target no longer exists")?;
            if is_acp_session_metadata(&prompt.session_id, &meta)
                && extract_acp_client_id_from_metadata(&prompt.session_id, &meta).is_none()
            {
                return Err("Chief ACP client unavailable".into());
            }
            Self::routing_from_metadata(&prompt.session_id, meta, None, None)
        } else {
            self.resolve_session_routing_info(
                &prompt.session_id,
                prompt.workspace_id.as_deref(),
                prompt.workspace_path.as_deref(),
            ).await
        };
        if let Some(client_id) = agent_type
            .as_deref()
            .and_then(|a| a.strip_prefix("acp:"))
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let acp_bridge = self
                .sessions_store
                .get_acp_bridge()
                .ok_or_else(|| "ACP bridge is unavailable for queued turn".to_string())?;
            let ws_store = self
                .sessions_store
                .get_workspace_store()
                .ok_or_else(|| "WorkspaceStore is unavailable for queued ACP turn".to_string())?;
            return acp_bridge
                .dispatch_queued_acp_turn(
                    &ws_store,
                    client_id,
                    &prompt.session_id,
                    &prompt.id,
                    &prompt.content,
                    prompt.display_text(),
                    prompt.origin.as_deref(),
                    prompt.image_contexts.clone(),
                    ws_id.as_deref(),
                    ws_path.as_deref(),
                    events,
                )
                .await;
        }

        prompt.require_native_local_scope()?;
        let km = self
            .get_kernel_manager()
            .ok_or_else(|| "Kernel runtime is unavailable for queued turn".to_string())?;
        let images = crate::kernel::extract_image_parts(&json!({
            "imageContexts": prompt.image_contexts
        }));
        let payload = DialogQueueExecutionPayload {
            turn_id: Some(prompt.id.clone()),
            content: prompt.content.clone(),
            original_user_input: Some(prompt.display_text().to_owned()),
            images,
            user_message_metadata: prompt
                .origin
                .as_ref()
                .map(|o| json!({ "origin": o })),
            workspace_id: ws_id,
            workspace_path: ws_path,
            remote_connection_id: remote_conn,
            model_id: model_name,
        };
        self.dispatch_kernel_turn(
            &km,
            &prompt.session_id,
            agent_type.as_deref().unwrap_or("Standard"),
            &payload,
            events,
        )
        .await
    }

    fn is_session_actively_running(&self, session_id: &str) -> bool {
        if self
            .sessions_store
            .get_acp_bridge()
            .is_some_and(|b| b.is_session_running(session_id))
        {
            return true;
        }
        self.get_kernel_manager()
            .is_some_and(|km| km.is_session_busy(session_id))
    }

    async fn drain_flint_turn_queue_for_session(&self, session_id: &str, events: &DaemonEventBus) {
        if self.get_kernel_manager().is_none() && self.sessions_store.get_acp_bridge().is_none() {
            return;
        }
        // A failed admission has no terminal event. A very short turn can also
        // finish while its receipt is still dispatching. Recheck after each claim.
        while self.drain_one_turn(session_id, events).await {}
    }

    async fn drain_one_turn(&self, session_id: &str, events: &DaemonEventBus) -> bool {
        // Atomically claim the head pending prompt under the queue lock (`pending -> dispatching`)
        // so single-flight draining never double-dispatches and `flint_turn_queue_cancel` cannot
        // report `true` for a prompt that is already being dispatched.
        let next_prompt = {
            let mut guard = self.state.lock().await;
            if self.is_session_actively_running(session_id)
                || guard.turn_queue.prompts.iter()
                    .any(|p| p.session_id == session_id && p.status == "dispatching")
            {
                return false;
            }
            let mut claimed: Option<FlintTurnQueuePrompt> = None;
            for item in &mut guard.turn_queue.prompts {
                if item.session_id == session_id && item.status == "pending" {
                    item.status = "dispatching".to_string();
                    claimed = Some(item.clone());
                    break;
                }
            }
            claimed
        };
        let Some(prompt) = next_prompt else {
            return false;
        };
        let res = self.dispatch_flint_turn_prompt(&prompt, events).await;
        // Another ACP submit may have won admission after the busy snapshot.
        let (status, reason) = match res.err().as_deref() {
            None => ("dispatched", ""),
            Some("ACP session is still executing its previous turn") => ("pending", "admission_busy"),
            Some("Chief delivery target no longer exists") => ("failed", "missing_or_invalid_target"),
            Some(_) => ("failed", "dispatch_rejected"),
        };
        if let Some([delegation, mission]) = &prompt.delivery_ids {
            crate::chief_delivery::log_delivery(delegation, mission, session_id, status, &prompt.id, reason);
        }
        let published = {
            let mut guard = self.state.lock().await;
            for item in &mut guard.turn_queue.prompts {
                if item.id == prompt.id && item.status == "dispatching" {
                    item.status = status.to_owned();
                    if item.is_delivery() && status != "pending" {
                        item.content = item.display_text().to_owned();
                    }
                    break;
                }
            }
            guard.turn_queue.prune_terminal();
            guard
                .turn_queue
                .prompts
                .iter()
                .filter(|p| p.session_id == session_id && p.status != "cancelled")
                .map(FlintTurnQueuePrompt::public_view)
                .collect::<Vec<_>>()
        };
        let _ = self
            .persist_state_json("turn_queue.json", "turn queue", |s| {
                to_json(&s.turn_queue, "turn queue")
            })
            .await;
        events.emit("flint://turn-queue-updated", json!(published));
        true
    }

    async fn persist_state_json<F>(
        &self,
        file_name: &str,
        label: &'static str,
        encode: F,
    ) -> Result<(), String>
    where
        F: FnOnce(&ChatAiRuntimeState) -> Result<Value, String>,
    {
        let _io_guard = self.io_lock.lock().await;
        let encoded = {
            let guard = self.state.lock().await;
            encode(&guard)?
        };
        let path = self.data_dir().join(file_name);
        write_json_blocking(path, encoded, label).await
    }

    /// Derives `base_dir` from `sessions_store` / `config_store` or `resolve_flint_data_dir()`.
    pub fn from_stores(
        config_store: Arc<ConfigStore>,
        sessions_store: Arc<SessionStore>,
    ) -> Self {
        let base_dir = sessions_store
            .root_dir()
            .parent()
            .map(Path::to_path_buf)
            .or_else(|| {
                config_store
                    .path()
                    .parent()
                    .and_then(Path::parent)
                    .map(Path::to_path_buf)
            })
            .unwrap_or_else(resolve_flint_data_dir);
        Self::new(base_dir, config_store, sessions_store)
    }

    fn data_dir(&self) -> PathBuf {
        self.base_dir.join("chat_ai")
    }

    fn memories_root_dir(&self) -> PathBuf {
        self.base_dir.join("memory")
    }

    async fn load_session_metadata_and_turns(
        &self,
        req: &Value,
        session_id: &str,
    ) -> Result<Option<(SessionMetadata, Vec<DialogTurnData>)>, String> {
        let scope = SessionScope::from_value(req);
        self.sessions_store
            .load_session_for_view(scope, session_id)
            .await
    }
}

// ============================================================================
// Domain 1: AI / Model Catalog / Routing / Health (18 commands)
// ============================================================================

fn extract_models_array(config_root: &Value) -> Vec<Value> {
    config_root
        .get("ai")
        .and_then(|ai| ai.get("models"))
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default()
}

async fn build_catalog_entry_from_config(
    raw: &Value,
    providers: &HashMap<String, crate::kernel::ParsedProviderDefaults>,
) -> Option<Value> {
    let id = get_non_empty_str(raw, &["id"])?.to_string();
    let model_name = get_non_empty_str(raw, &["model_name", "modelName", "model"])
        .unwrap_or(&id)
        .to_string();
    let name = get_non_empty_str(raw, &["name"])
        .unwrap_or(&model_name)
        .to_string();
    let provider = get_non_empty_str(raw, &["provider"])
        .unwrap_or("openai")
        .to_string();
    let base_url = get_str(raw, &["base_url", "baseUrl"])
        .unwrap_or("")
        .to_string();
    let enabled = get_bool(raw, &["enabled"]).unwrap_or(true);
    let context_window = get_u64(raw, &["context_window", "contextWindow"]);
    let capabilities: Vec<String> = raw
        .get("capabilities")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .map(ToOwned::to_owned)
                .collect()
        })
        .filter(|caps: &Vec<String>| !caps.is_empty())
        .unwrap_or_else(|| vec!["text_chat".to_string()]);

    let route = crate::kernel::DaemonModelCatalog::model_route(raw, providers);
    let (wire, endpoint) = route
        .as_ref()
        .map(|(kind, url)| (kind.as_str(), url.as_str()))
        .unwrap_or((&provider, &base_url));
    let model = crate::model_reasoning::config(raw, wire, &model_name, endpoint);
    let reasoning = json!(openbitfun_core::project_local_model_reasoning(&model).await);
    let supported_reasoning_efforts = model.supported_reasoning_efforts;
    let reasoning_off_strategy = model.reasoning_off_strategy;

    let mut obj = Map::new();
    obj.insert("id".to_string(), Value::String(id));
    obj.insert("name".to_string(), Value::String(name));
    obj.insert("provider".to_string(), Value::String(provider));
    obj.insert("base_url".to_string(), Value::String(base_url));
    obj.insert("model_name".to_string(), Value::String(model_name));
    if let Some(cw) = context_window {
        obj.insert("context_window".to_string(), json!(cw));
    }
    obj.insert("enabled".to_string(), Value::Bool(enabled));
    obj.insert("capabilities".to_string(), json!(capabilities));
    obj.insert("reasoning".to_string(), reasoning);
    if let Some(supported_reasoning_efforts) = supported_reasoning_efforts {
        obj.insert(
            "supported_reasoning_efforts".to_string(),
            json!(supported_reasoning_efforts),
        );
    }
    if let Some(strategy) = reasoning_off_strategy {
        obj.insert(
            "reasoning_off_strategy".to_string(),
            Value::String(strategy),
        );
    }
    Some(Value::Object(obj))
}

fn default_base_url_for_provider(provider: &str) -> &'static str {
    match provider.trim().to_ascii_lowercase().as_str() {
        "anthropic" | "claude" => "https://api.anthropic.com",
        "gemini" | "google" | "gemini-native" => {
            "https://generativelanguage.googleapis.com/v1beta"
        }
        "deepseek" => "https://api.deepseek.com/v1",
        "openrouter" => "https://openrouter.ai/api/v1",
        _ => "https://api.openai.com/v1",
    }
}

// The daemon does not link the image-generation adapter. Use the image protocol,
// not a chat health check or TCP probe. Keep credentials scoped to the POST.
mod image_service_probe {
    use super::{chat_ai_streams, get_non_empty_str, ConfigStore};
    use base64::{engine::general_purpose::STANDARD, Engine as _};
    use flint_kernel::providers::{is_loopback_url, resolve_endpoint_url};
    use flint_kernel::transcript::{parse_data_url, sniff_image_mime};
    use openbitfun_core::service::config::types::{
        AuthConfig, ImageDialect, ImageServiceConfig, ProxyConfig,
    };
    use reqwest::header::{HeaderMap, HeaderName, HeaderValue, AUTHORIZATION, CONTENT_TYPE};
    use serde_json::{json, Value};
    use std::time::{Duration, Instant};
    use url::Url;

    const MAX_IMAGE: usize = 16 * 1024 * 1024;
    const MAX_BASE64: usize = MAX_IMAGE.div_ceil(3) * 4;
    const MAX_JSON: usize = MAX_BASE64 + 1024 * 1024;
    const DEFAULT_PROMPT: &str = "A cute minimalist mascot icon with a rounded-rectangle body, two small friendly oval eyes, and a short top antenna ending in a round joystick knob. Use a playful, harmonious color palette selected randomly for each generation, with no fixed colors. Centered composition, clean uncluttered background, polished product illustration.";

    // Never return a provider body, signed URL, header, or raw reqwest error.
    struct Failure(&'static str, String);

    impl Failure {
        fn config(message: &str) -> Self {
            Self("config", message.into())
        }

        fn protocol(message: &str) -> Self {
            Self("provider", message.into())
        }

        fn network(err: reqwest::Error) -> Self {
            if err.is_timeout() {
                Self("timeout", "Image request timed out".into())
            } else {
                Self("transport", "Image service HTTP transfer failed".into())
            }
        }
    }

    fn draft(req: &Value) -> Result<ImageServiceConfig, Failure> {
        let mut value = req.get("service").unwrap_or(req).clone();
        if let Some(fields) = value.as_object_mut() {
            // Preserve daemon aliases while validating the typed draft (including auth).
            for (alias, key) in [
                ("baseUrl", "base_url"),
                ("endpoint", "base_url"),
                ("requestUrl", "request_url"),
                ("apiKey", "api_key"),
                ("modelName", "model_name"),
                ("model", "model_name"),
                ("customHeaders", "custom_headers"),
                ("customHeadersMode", "custom_headers_mode"),
                ("skipSslVerify", "skip_ssl_verify"),
            ] {
                if let Some(old) = fields.remove(alias) {
                    fields.entry(key).or_insert(old);
                }
            }
        }
        serde_json::from_value(value)
            .map_err(|_| Failure::config("Invalid image service configuration"))
    }

    fn http_url(raw: &str) -> Option<Url> {
        Url::parse(raw.trim()).ok().filter(|u| {
            matches!(u.scheme(), "https" | "http")
                && u.has_host()
                && u.username().is_empty()
                && u.password().is_none()
        })
    }

    fn client(
        url: &Url,
        proxy: &ProxyConfig,
        skip_ssl_verify: bool,
    ) -> Result<reqwest::Client, Failure> {
        chat_ai_streams::ensure_tls_crypto_provider();
        // Do not repeat a billable POST or forward custom headers on a redirect.
        let mut builder = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(15))
            .danger_accept_invalid_certs(skip_ssl_verify);
        if is_loopback_url(url.as_str()) || !proxy.enabled {
            builder = builder.no_proxy();
        } else if !proxy.url.trim().is_empty() {
            let mut configured = reqwest::Proxy::all(proxy.url.trim())
                .map_err(|_| Failure::config("Invalid HTTP proxy configuration"))?;
            if let Some(username) = proxy.username.as_deref().filter(|s| !s.is_empty()) {
                configured =
                    configured.basic_auth(username, proxy.password.as_deref().unwrap_or(""));
            }
            builder = builder.proxy(configured);
        }
        builder
            .build()
            .map_err(|_| Failure::config("Could not initialize image HTTP client"))
    }

    fn headers(service: &ImageServiceConfig) -> Result<HeaderMap, Failure> {
        let mut headers = HeaderMap::new();
        let custom = service.custom_headers.as_ref().filter(|h| !h.is_empty());
        if custom.is_none() || service.custom_headers_mode.as_deref() != Some("replace") {
            headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
            if !service.api_key.trim().is_empty() {
                let bearer =
                    HeaderValue::from_str(&format!("Bearer {}", service.api_key.trim()))
                        .map_err(|_| Failure::config("Invalid image service credential header"))?;
                headers.insert(AUTHORIZATION, bearer);
            }
        }
        if let Some(custom) = custom {
            for (key, val) in custom {
                let key = HeaderName::from_bytes(key.trim().as_bytes())
                    .map_err(|_| Failure::config("Invalid custom header name"))?;
                let val = HeaderValue::from_str(val)
                    .map_err(|_| Failure::config("Invalid custom header value"))?;
                headers.insert(key, val);
            }
        }
        Ok(headers)
    }

    fn body(service: &ImageServiceConfig, prompt: &str) -> Value {
        let params = &service.params;
        let dash = service.dialect == ImageDialect::DashScopeNative;
        // A settings check must not bill the user for the configured n.
        let mut options = json!({ "n": 1 });
        if let Some(size) = &params.size {
            options["size"] = json!(size
                .trim()
                .replace(['x', 'X', '×', '*'], if dash { "*" } else { "x" }));
        }
        if dash {
            if let Some(v) = &params.negative_prompt {
                options["negative_prompt"] = json!(v);
            }
            if let Some(v) = params.prompt_extend {
                options["prompt_extend"] = json!(v);
            }
            if let Some(v) = params.watermark {
                options["watermark"] = json!(v);
            }
            if let Some(v) = params.seed {
                options["seed"] = json!(v);
            }
            json!({
                "model": service.model_name.trim(),
                "input": { "messages": [{ "role": "user", "content": [{ "text": prompt }] }] },
                "parameters": options
            })
        } else {
            options["model"] = json!(service.model_name.trim());
            options["prompt"] = json!(prompt);
            if let Some(v) = &params.quality {
                options["quality"] = json!(v);
            }
            if let Some(v) = &params.background {
                options["background"] = json!(v);
            }
            if let Some(v) = &params.output_format {
                options["output_format"] = json!(v);
            }
            options
        }
    }

    async fn read_response(
        mut response: reqwest::Response,
        limit: usize,
    ) -> Result<Vec<u8>, Failure> {
        let status = response.status();
        if !status.is_success() {
            let code = status.as_u16();
            let kind = match code {
                401 | 403 | 407 => "auth",
                408 | 504 => "timeout",
                429 => "rate_limited",
                400..=499 => "invalid_request",
                _ => "provider",
            };
            return Err(Failure(kind, format!("Image service returned HTTP {code}")));
        }
        let too_large = || Failure::protocol("Image service response exceeds the size limit");
        if response.content_length().is_some_and(|n| n > limit as u64) {
            return Err(too_large());
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(Failure::network)? {
            if chunk.len() > limit - bytes.len() {
                return Err(too_large());
            }
            bytes.extend_from_slice(&chunk);
        }
        Ok(bytes)
    }

    enum Source<'a> {
        Base64(&'a str),
        Url(&'a str),
    }

    fn source(item: &Value) -> Option<Source<'_>> {
        get_non_empty_str(item, &["b64_json", "base64"])
            .map(Source::Base64)
            .or_else(|| {
                let url = get_non_empty_str(item, &["image", "url", "image_url"])?;
                Some(match parse_data_url(url) {
                    Some((_, encoded)) => Source::Base64(encoded),
                    None => Source::Url(url),
                })
            })
    }

    fn image_source(value: &Value, dialect: ImageDialect) -> Result<Source<'_>, Failure> {
        let code = ["/error/code", "/code", "/output/code"]
            .iter()
            .find_map(|path| value.pointer(path).and_then(Value::as_str))
            .filter(|code| !matches!(*code, "" | "OK" | "Success" | "200" | "0"));
        if code.is_some()
            || value.get("error").is_some_and(|v| !v.is_null())
            || matches!(
                value.pointer("/output/task_status").and_then(Value::as_str),
                Some("FAILED" | "CANCELED" | "UNKNOWN")
            )
        {
            // Compatible providers sometimes report an error with HTTP 200.
            // Classify known codes without returning the code or message itself.
            let kind = match code.unwrap_or("") {
                "InvalidApiKey" | "InvalidAuthentication" | "invalid_api_key" | "invalid_token" => {
                    "auth"
                }
                "Throttling" | "insufficient_quota" | "rate_limit_exceeded" => "rate_limited",
                "DataInspectionFailed" | "content_policy_violation" | "content_filter" => {
                    "content_filtered"
                }
                _ => "provider",
            };
            return Err(Failure(
                kind,
                "Image provider reported a generation error".into(),
            ));
        }
        let found = if dialect == ImageDialect::DashScopeNative {
            let choices = value.pointer("/output/choices").and_then(Value::as_array);
            let results = value.pointer("/output/results").and_then(Value::as_array);
            if choices.is_none() && results.is_none() {
                return Err(Failure::protocol("Missing DashScope image results"));
            }
            choices
                .into_iter()
                .flatten()
                .filter_map(|v| v.pointer("/message/content").and_then(Value::as_array))
                .flatten()
                .find_map(source)
                .or_else(|| results.into_iter().flatten().find_map(source))
        } else {
            value
                .get("data")
                .and_then(Value::as_array)
                .ok_or_else(|| Failure::protocol("Missing OpenAI Images data array"))?
                .iter()
                .find_map(source)
        };
        found.ok_or_else(|| Failure("empty_result", "Image provider returned no image".into()))
    }

    async fn generate(store: &ConfigStore, req: &Value) -> Result<(&'static str, String), Failure> {
        let service = draft(req)?;
        // subscription-auth is not selected by the daemon build. Never fall
        // back to inline credentials or send an account token to a draft URL.
        if service.auth != AuthConfig::ApiKey || service.dialect.requires_subscription() {
            return Err(Failure(
                "auth",
                "Subscription image generation is not supported by this daemon".into(),
            ));
        }
        if service.model_name.trim().is_empty() {
            return Err(Failure::config("Image generation model_name is required"));
        }
        let endpoint = resolve_endpoint_url(
            service.request_url.as_deref(),
            &service.base_url,
            service.dialect.endpoint_path(),
        );
        let url = http_url(&endpoint)
            .ok_or_else(|| Failure::config("Expected an absolute HTTP(S) image service URL"))?;
        let proxy: ProxyConfig = match store.get_path(Some("ai.proxy")).await {
            Ok(value) if !value.is_null() => serde_json::from_value(value)
                .map_err(|_| Failure::config("Invalid HTTP proxy configuration"))?,
            _ => ProxyConfig::default(),
        };
        let prompt = get_non_empty_str(req, &["prompt"]).unwrap_or(DEFAULT_PROMPT);
        let response = client(&url, &proxy, service.skip_ssl_verify)?
            .post(url.clone())
            .headers(headers(&service)?)
            .body(body(&service, prompt).to_string())
            .send()
            .await
            .map_err(Failure::network)?;
        let value = serde_json::from_slice(&read_response(response, MAX_JSON).await?)
            .map_err(|_| Failure::protocol("Image service returned invalid JSON"))?;
        let bytes = match image_source(&value, service.dialect)? {
            Source::Base64(encoded) => {
                if encoded.len() > MAX_BASE64 {
                    return Err(Failure::protocol("Encoded image exceeds the size limit"));
                }
                let decoded = STANDARD
                    .decode(encoded)
                    .map_err(|_| Failure::protocol("Image payload is not valid base64"))?;
                if decoded.len() > MAX_IMAGE {
                    return Err(Failure::protocol("Decoded image exceeds the size limit"));
                }
                decoded
            }
            Source::Url(raw) => {
                let download =
                    http_url(raw).ok_or_else(|| Failure::protocol("Invalid image download URL"))?;
                // No generation headers on this GET, even for same-origin artifacts.
                let skip_tls = service.skip_ssl_verify && download.origin() == url.origin();
                let response = client(&download, &proxy, skip_tls)?
                    .get(download)
                    .send()
                    .await
                    .map_err(Failure::network)?;
                read_response(response, MAX_IMAGE).await?
            }
        };
        let mime = sniff_image_mime(&bytes)
            .ok_or_else(|| Failure::protocol("Unrecognized image signature"))?;
        Ok((mime, STANDARD.encode(bytes)))
    }

    #[cfg(test)]
    #[tokio::test]
    async fn image_service_caps_streamed_responses_without_a_content_length() {
        let chunks = futures_util::stream::iter([Ok::<_, std::io::Error>("12345"), Ok("6789")]);
        let response = axum::http::Response::new(reqwest::Body::wrap_stream(chunks)).into();
        let result = read_response(response, 8).await;
        assert!(
            matches!(result, Err(Failure("provider", ref message)) if message.contains("size limit"))
        );
    }

    pub(super) async fn test(store: &ConfigStore, req: &Value) -> Value {
        let started = Instant::now();
        let result = tokio::time::timeout(Duration::from_secs(180), generate(store, req))
            .await
            .unwrap_or_else(|_| Err(Failure("timeout", "Image generation timed out".into())));
        let elapsed = started.elapsed().as_millis() as u64;
        match result {
            Ok((mime, image)) => json!({ "success": true, "elapsed_ms": elapsed,
                "error_kind": null, "message": null, "mime": mime, "image_base64": image }),
            Err(Failure(kind, message)) => json!({ "success": false, "elapsed_ms": elapsed,
                "error_kind": kind, "message": message, "mime": null, "image_base64": null }),
        }
    }
}

fn ai_probe_proxy(root: &Value) -> Result<openbitfun_core_types::ProxyConfig, String> {
    root.pointer("/ai/proxy")
        .filter(|v| !v.is_null())
        .map(|v| serde_json::from_value(v.clone()))
        .transpose()
        .map(Option::unwrap_or_default)
        .map_err(|_| "Invalid AI proxy configuration".to_string())
}

fn explicit_reasoning_metadata(
    id: &str,
    model: &Value,
) -> Option<openbitfun_core_types::ModelReasoningProbeResult> {
    // Use raw declarations, not build_catalog_entry_from_config, whose projected
    // efforts may already have been inferred from the name.
    let field = |snake: &str, camel: &str| {
        [Some(model), model.get("reasoning")]
            .into_iter()
            .flatten()
            .find_map(|v| v.get(snake).or_else(|| v.get(camel)))
    };
    let efforts = field("supported_reasoning_efforts", "supportedReasoningEfforts")?;
    Some(openbitfun_core_types::ModelReasoningProbeResult {
        model_id: id.to_owned(),
        supported_reasoning_efforts: serde_json::from_value(efforts.clone()).ok()?,
        reasoning_off_strategy: field("reasoning_off_strategy", "reasoningOffStrategy")
            .and_then(Value::as_str)
            .map(str::to_owned),
        default_thinking_enabled: field("default_thinking_enabled", "defaultThinkingEnabled")
            .and_then(Value::as_bool),
        detected_via: "model_metadata".to_string(),
        error_hint: None,
    })
}

/// A models endpoint may declare efforts without billing for the live probes.
/// Use the same typed provider catalog reader as Desktop, with only credentials
/// belonging to this request (never an ambient key for a user-supplied origin).
async fn catalog_reasoning_efforts(
    request: &openbitfun_core_types::ProbeModelReasoningRequest,
    proxy: Option<openbitfun_core_types::ProxyConfig>,
) -> Option<Vec<String>> {
    use openbitfun_core::infrastructure::ai::AIClient;
    let base = request.base_url.trim_end_matches('#');
    let client = AIClient::new_with_proxy(
        openbitfun_core_types::AIConfig {
            name: request.model_id.clone(),
            base_url: base.to_owned(),
            request_url: base.to_owned(),
            api_key: request.api_key.clone().unwrap_or_default(),
            model: request.model_id.clone(),
            format: request.format.clone().unwrap_or_else(|| "openai".into()),
            custom_headers: request.custom_headers.clone(),
            custom_headers_mode: None,
            context_window: 0,
            max_tokens: None,
            max_images_per_request: None,
            temperature: None,
            top_p: None,
            inline_think_in_text: false,
            skip_ssl_verify: false,
            custom_request_body: None,
            custom_request_body_mode: None,
            reasoning_off_strategy: None,
            responses: None,
        },
        proxy,
    );
    tokio::time::timeout(Duration::from_secs(3), client.list_models())
        .await
        .ok()?
        .ok()?
        .into_iter()
        .find(|model| model.id == request.model_id)?
        .supported_reasoning_efforts
}

async fn daemon_reasoning_probe(config: &ConfigStore, req: &Value) -> Result<Value, String> {
    use openbitfun_core_types::{ModelReasoningProbeResult, ProbeModelReasoningRequest};

    let id = get_non_empty_str(req, &["modelId", "model_id"])
        .ok_or_else(|| "Missing 'model_id' parameter".to_string())?;
    if let Some(result) = explicit_reasoning_metadata(id, req) {
        return to_json(&result, "reasoning metadata");
    }
    let root = config.get_all().await;
    let base = get_non_empty_str(req, &["baseUrl", "base_url"]);
    // A draft's explicit endpoint must never inherit a stored key or auth header.
    let saved = base
        .is_none()
        .then(|| {
            let models = root.pointer("/ai/models")?.as_array()?;
            models
                .iter()
                .find(|m| get_str(m, &["id"]) == Some(id))
                .or_else(|| {
                    let mut matches = models
                        .iter()
                        .filter(|m| get_str(m, &["model_name", "modelName"]) == Some(id));
                    let first = matches.next()?;
                    matches.next().is_none().then_some(first)
                })
        })
        .flatten();
    if let Some(result) = saved.and_then(|m| explicit_reasoning_metadata(id, m)) {
        return to_json(&result, "reasoning metadata");
    }
    let wire_id = saved
        .and_then(|m| get_non_empty_str(m, &["model_name", "modelName"]))
        .unwrap_or(id);
    let base_url = base.map(str::to_owned).or_else(|| {
        let m = saved?;
        // A trailing '#' tells the adapter to use this exact URL.
        get_non_empty_str(m, &["request_url", "requestUrl"])
            .map(|url| format!("{}#", url.trim_end_matches('#')))
            .or_else(|| get_non_empty_str(m, &["base_url", "baseUrl"]).map(str::to_owned))
    });
    let Some(base_url) = base_url else {
        let provider = get_non_empty_str(req, &["format", "provider"])
            .or_else(|| saved.and_then(|m| get_non_empty_str(m, &["format", "provider"])))
            .unwrap_or("openai");
        let item = saved.unwrap_or(req);
        let catalog_model = crate::model_reasoning::config(item, provider, wire_id, "");
        let projection = openbitfun_core::project_local_model_reasoning(&catalog_model).await;
        let efforts: Vec<String> = projection.presets.iter().map(|p| p.id.clone()).collect();
        let inferred = !efforts.is_empty();
        let result = ModelReasoningProbeResult {
            model_id: id.to_owned(),
            supported_reasoning_efforts: efforts,
            reasoning_off_strategy: None,
            default_thinking_enabled: inferred.then_some(true),
            detected_via: "fallback".to_owned(),
            error_hint: (!inferred)
                .then(|| "No endpoint or reasoning metadata available".to_owned()),
        };
        let mut out = to_json(&result, "reasoning fallback")?;
        if inferred {
            out["source"] = json!("heuristic");
        }
        return Ok(out);
    };
    let headers = |v: &Value| {
        v.get("custom_headers")
            .or_else(|| v.get("customHeaders"))
            .cloned()
    };
    let request = ProbeModelReasoningRequest {
        base_url,
        model_id: wire_id.to_owned(),
        api_key: get_str(req, &["api_key", "apiKey"])
            .or_else(|| saved.and_then(|m| get_str(m, &["api_key", "apiKey"])))
            .map(str::to_owned),
        format: get_non_empty_str(req, &["format"])
            .or_else(|| saved.and_then(|m| get_non_empty_str(m, &["format", "provider"])))
            .map(str::to_owned),
        custom_headers: headers(req)
            .or_else(|| saved.and_then(headers))
            .filter(|v| !v.is_null())
            .map(serde_json::from_value)
            .transpose()
            .map_err(|_| "Invalid reasoning probe custom_headers".to_string())?,
    };
    let proxy = ai_probe_proxy(&root)?;
    let proxy = (proxy.enabled && !flint_kernel::providers::is_loopback_url(&request.base_url))
        .then_some(proxy);
    if let Some(efforts) = catalog_reasoning_efforts(&request, proxy.clone()).await {
        return Ok(json!({
            "model_id": id,
            "supported_reasoning_efforts": efforts,
            "detected_via": "model_metadata",
            "source": "server_catalog"
        }));
    }
    let mut result = openbitfun_core::infrastructure::ai::probe_model_reasoning_capabilities(
        request.clone(),
        proxy,
    )
    .await;
    // Keep adapter failures instead of falling back to a name guess. A provider
    // error body can echo a key or a custom authorization header.
    if let Some(hint) = &mut result.error_hint {
        let secrets: Vec<_> = request
            .api_key
            .iter()
            .chain(request.custom_headers.iter().flat_map(|h| h.values()))
            .map(String::as_str)
            .collect();
        *hint = chat_ai_streams::redact_secrets(hint, &secrets);
    }
    result.model_id = id.to_owned();
    to_json(&result, "reasoning probe")
}

fn register_ai_catalog_commands(router: &mut DaemonRouter, store: Arc<ChatAiStore>) {
    {
        let store = Arc::clone(&store);
        router.register("get_model_configs", move |_params, _events| {
            let store = Arc::clone(&store);
            async move {
                let root = store.config_store.get_all().await;
                Ok(Value::Array(extract_models_array(&root)))
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("get_ai_model_catalog", move |_params, _events| {
            let store = Arc::clone(&store);
            async move {
                let root = store.config_store.get_all().await;
                let mut models = Vec::new();
                let providers = crate::kernel::DaemonModelCatalog::parse_providers(&root["ai"]);
                for raw in extract_models_array(&root) {
                    if let Some(entry) = build_catalog_entry_from_config(&raw, &providers).await {
                        models.push(entry);
                    }
                }
                let defaults = root
                    .get("ai")
                    .and_then(|ai| ai.get("default_models"))
                    .filter(|v| v.is_object());
                let default_models = json!({
                    "primary": defaults.and_then(|d| d.get("primary")).cloned().unwrap_or(Value::Null),
                    "fast": defaults.and_then(|d| d.get("fast")).cloned().unwrap_or(Value::Null),
                    "search": defaults.and_then(|d| d.get("search")).cloned().unwrap_or(Value::Null),
                    "image_understanding": defaults.and_then(|d| d.get("image_understanding")).cloned().unwrap_or(Value::Null),
                    "image_generation": defaults.and_then(|d| d.get("image_generation")).cloned().unwrap_or(Value::Null),
                    "speech_recognition": defaults.and_then(|d| d.get("speech_recognition")).cloned().unwrap_or(Value::Null),
                });
                let session_model_id = defaults
                    .and_then(|d| get_non_empty_str(d, &["primary"]))
                    .map(ToOwned::to_owned);
                let mut payload = json!({
                    "version": 1,
                    "models": models,
                    "default_models": default_models,
                });
                if let Some(sid) = session_model_id {
                    payload["session_model_id"] = Value::String(sid);
                }
                Ok(payload)
            }
        });
    }

    router.register("get_local_models_dev_catalogs", |_, _| async {
        Ok(json!(
            openbitfun_core::get_local_models_dev_catalogs().await?
        ))
    });
    router.register(
        "project_ai_model_reasoning_catalog",
        |params, _| async move {
            let req = unwrap_request(&params);
            let model = crate::model_reasoning::config(
                req,
                get_str(req, &["provider"]).unwrap_or("openai"),
                get_str(req, &["modelName", "model_name", "modelId", "model_id"]).unwrap_or(""),
                get_str(req, &["baseUrl", "base_url"]).unwrap_or(""),
            );
            Ok(json!(
                openbitfun_core::project_local_model_reasoning(&model).await
            ))
        },
    );
    router.register("get_models_dev_catalog_status", |_, _| async {
        Ok(json!(
            openbitfun_core::get_models_dev_catalog_status().await
        ))
    });
    router.register("refresh_models_dev_catalog_now", |_, events| async move {
        let result = openbitfun_core::refresh_models_dev_catalog_now().await?;
        if result.outcome == openbitfun_core_types::ModelsDevRefreshStatus::Updated {
            events.emit(
                "ai://model-catalog-updated",
                json!({"sourceVersion": result.status.revision, "sha256": result.status.revision}),
            );
        }
        Ok(json!(result))
    });
    router.register("reveal_models_dev_cache_directory", |_, _| async {
        let path = PathBuf::from(
            openbitfun_core::get_models_dev_catalog_status()
                .await
                .cache_path,
        );
        let dir = path
            .parent()
            .ok_or_else(|| "Missing cache directory".to_string())?;
        tokio::fs::create_dir_all(dir)
            .await
            .map_err(|e| e.to_string())?;
        Ok(Value::Null)
    });

    router.register("get_model_routing_status", |_params, _events| async {
        // An enabled chat model is not evidence of a working router protocol.
        use openbitfun_core::service::host_bridges::model_routing::unavailable_model_routing_status;
        to_json(&unavailable_model_routing_status(), "model routing status")
    });

    {
        let store = Arc::clone(&store);
        router.register("initialize_ai", move |_params, _events| {
            let store = Arc::clone(&store);
            async move {
                let mut guard = store.state.lock().await;
                guard.ai_initialized = true;
                Ok(Value::Null)
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("refresh_model_client", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let model_id = get_non_empty_str(req, &["modelId", "model_id"])
                    .or_else(|| get_non_empty_str(&params, &["modelId", "model_id"]))
                    .unwrap_or("default")
                    .to_string();
                let mut guard = store.state.lock().await;
                guard.client_refresh_epoch = guard.client_refresh_epoch.saturating_add(1);
                Ok(Value::String(format!("Model '{model_id}' has been refreshed")))
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("test_ai_connection", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let config = req.get("config").filter(|v| v.is_object()).unwrap_or(req);
                Ok(chat_ai_streams::http_test_ai_connection(&store.config_store, config).await)
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("test_ai_config_connection", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let config = req.get("config").filter(|v| v.is_object()).unwrap_or(req);
                Ok(chat_ai_streams::http_test_ai_connection(&store.config_store, config).await)
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("test_image_generation_service", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                Ok(image_service_probe::test(&store.config_store, unwrap_request(&params)).await)
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("list_ai_models_by_config", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let config = req.get("config").filter(|v| v.is_object()).unwrap_or(req);
                let models =
                    chat_ai_streams::http_list_ai_models_by_config(&store.config_store, config)
                        .await?;
                Ok(Value::Array(models))
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("probe_magpie_gateway", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let request = openbitfun_core_types::magpie::MagpieProbeRequest {
                    base_url: get_str(req, &["base_url", "baseUrl"])
                        .unwrap_or("")
                        .to_owned(),
                    api_key: get_str(req, &["api_key", "apiKey"])
                        .unwrap_or("")
                        .to_owned(),
                };
                let proxy = ai_probe_proxy(&store.config_store.get_all().await)?;
                let result =
                    openbitfun_core::infrastructure::ai::magpie::probe(request, Some(proxy)).await;
                to_json(&result, "Magpie probe")
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("probe_model_reasoning_capabilities", move |params, _events| {
            let store = Arc::clone(&store);
            async move { daemon_reasoning_probe(&store.config_store, unwrap_request(&params)).await }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("get_health_status", move |_params, _events| {
            let store = Arc::clone(&store);
            async move {
                let probe = store.collect_runtime_probe().await;
                Ok(chat_ai_streams::build_health_status_response(&probe))
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("get_statistics", move |_params, _events| {
            let store = Arc::clone(&store);
            async move {
                let probe = store.collect_runtime_probe().await;
                Ok(chat_ai_streams::build_statistics_response(&probe))
            }
        });
    }
}

// ============================================================================
// Domain 2: Credentials, Subscriptions, AGY Auth, Channel Sync (30 commands)
// ============================================================================

fn build_agy_account_list_value(agy: &AgyAuthFile, flow: Option<&AgySignInFlowRecord>) -> Value {
    let active_account = agy
        .active_account_id
        .as_deref()
        .and_then(|id| agy.accounts.iter().find(|a| a.id == id))
        .or_else(|| agy.accounts.iter().find(|a| a.active));
    let status = if active_account.is_some() {
        "signed_in"
    } else {
        "signed_out"
    };
    let auth_kind = active_account.map(|a| a.auth_kind.as_str());
    let mut obj = json!({
        "accounts": agy.accounts,
        "activeAccountId": agy.active_account_id,
        "authKind": auth_kind,
        "adcAvailable": false,
        "status": status,
        "backendAvailable": true,
        "checkedAt": now_iso(),
    });
    if let Some(f) = flow {
        obj["flow"] = json!(f);
    }
    obj
}

fn find_or_create_subscription_instance_mut<'a>(
    instances: &'a mut Vec<SubscriptionAccountInstanceRecord>,
    provider: &str,
    account_id: &str,
) -> &'a mut SubscriptionAccountInstanceRecord {
    if let Some(idx) = instances
        .iter()
        .position(|inst| inst.account.provider == provider && inst.account_id == account_id)
    {
        return &mut instances[idx];
    }
    let template = default_subscription_instances()
        .into_iter()
        .find(|inst| inst.account.provider == provider)
        .unwrap_or_else(|| SubscriptionAccountInstanceRecord {
            account_id: provider.to_string(),
            is_default: true,
            supports_multiple_accounts: true,
            enabled: true,
            upstream_account_id: None,
            account: SubscriptionAccountRecord {
                provider: provider.to_string(),
                display_label: provider.to_string(),
                account: None,
                expires_at: None,
                connected: false,
                login_methods: vec!["browser".to_string(), "device".to_string()],
                reauthentication_required: false,
                vault_unavailable: false,
                suggested_format: "openai".to_string(),
                suggested_base_url: "https://api.openai.com/v1".to_string(),
                suggested_model: "gpt-5".to_string(),
                api_offerings: Vec::new(),
                management_url: None,
            },
        });
    let mut created = template;
    created.account_id = account_id.to_string();
    created.is_default = account_id == provider;
    instances.push(created);
    let last_idx = instances.len() - 1;
    &mut instances[last_idx]
}

fn register_credentials_and_auth_commands(router: &mut DaemonRouter, store: Arc<ChatAiStore>) {
    // Web Search Credentials (3)
    {
        let store = Arc::clone(&store);
        router.register("get_web_search_credential_status", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let provider = get_non_empty_str(req, &["provider"])
                    .ok_or_else(|| "Missing 'provider' parameter".to_string())?
                    .to_ascii_lowercase();
                let guard = store.state.lock().await;
                let configured = guard
                    .credentials
                    .web_search
                    .get(&provider)
                    .is_some_and(|v| !v.trim().is_empty());
                Ok(json!({ "provider": provider, "configured": configured }))
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("save_web_search_credential", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let provider = get_non_empty_str(req, &["provider"])
                    .ok_or_else(|| "Missing 'provider' parameter".to_string())?
                    .to_ascii_lowercase();
                let secret = get_non_empty_str(req, &["secret", "apiKey", "api_key"])
                    .ok_or_else(|| "Missing non-empty 'secret' parameter".to_string())?
                    .to_string();
                let mut guard = store.state.lock().await;
                guard.credentials.web_search.insert(provider.clone(), secret);
                drop(guard);
                store
                    .persist_state_json("credentials.json", "credentials", |s| {
                        to_json(&s.credentials, "credentials")
                    })
                    .await?;
                Ok(json!({ "provider": provider, "configured": true }))
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("clear_web_search_credential", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let provider = get_non_empty_str(req, &["provider"])
                    .ok_or_else(|| "Missing 'provider' parameter".to_string())?
                    .to_ascii_lowercase();
                let mut guard = store.state.lock().await;
                guard.credentials.web_search.remove(&provider);
                drop(guard);
                store
                    .persist_state_json("credentials.json", "credentials", |s| {
                        to_json(&s.credentials, "credentials")
                    })
                    .await?;
                Ok(json!({ "provider": provider, "configured": false }))
            }
        });
    }

    // Decision Model Credentials (3)
    {
        let store = Arc::clone(&store);
        router.register("get_decision_model_credential_status", move |_params, _events| {
            let store = Arc::clone(&store);
            async move {
                let guard = store.state.lock().await;
                let configured = guard
                    .credentials
                    .decision_model_secret
                    .as_deref()
                    .is_some_and(|v| !v.trim().is_empty());
                Ok(json!({ "configured": configured }))
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("save_decision_model_credential", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let secret = get_non_empty_str(req, &["secret", "apiKey", "api_key"])
                    .ok_or_else(|| "Missing non-empty 'secret' parameter".to_string())?
                    .to_string();
                let mut guard = store.state.lock().await;
                guard.credentials.decision_model_secret = Some(secret);
                drop(guard);
                store
                    .persist_state_json("credentials.json", "credentials", |s| {
                        to_json(&s.credentials, "credentials")
                    })
                    .await?;
                Ok(json!({ "configured": true }))
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("clear_decision_model_credential", move |_params, _events| {
            let store = Arc::clone(&store);
            async move {
                let mut guard = store.state.lock().await;
                guard.credentials.decision_model_secret = None;
                drop(guard);
                store
                    .persist_state_json("credentials.json", "credentials", |s| {
                        to_json(&s.credentials, "credentials")
                    })
                    .await?;
                Ok(json!({ "configured": false }))
            }
        });
    }

    // Subscription Accounts (12)
    {
        let store = Arc::clone(&store);
        router.register("list_subscription_accounts", move |_params, _events| {
            let store = Arc::clone(&store);
            async move {
                let guard = store.state.lock().await;
                let accounts: Vec<SubscriptionAccountRecord> = guard
                    .subscriptions
                    .instances
                    .iter()
                    .filter(|inst| inst.is_default)
                    .map(|inst| inst.account.clone())
                    .collect();
                to_json(&accounts, "subscription accounts")
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("list_subscription_account_instances", move |_params, _events| {
            let store = Arc::clone(&store);
            async move {
                let guard = store.state.lock().await;
                to_json(&guard.subscriptions.instances, "subscription instances")
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("get_subscription_account_quota", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let provider = get_non_empty_str(req, &["provider"])
                    .ok_or_else(|| "Missing 'provider' parameter".to_string())?;
                let account_id = get_non_empty_str(req, &["accountId", "account_id"])
                    .unwrap_or(provider);
                let guard = store.state.lock().await;
                let connected = guard
                    .subscriptions
                    .instances
                    .iter()
                    .find(|i| i.account.provider == provider && i.account_id == account_id)
                    .is_some_and(|i| i.account.connected);
                Ok(json!({
                    "account_id": account_id,
                    "provider": provider,
                    "state": if connected { "known" } else { "unknown" },
                    "credential_revision": 1,
                    "observed_at": now_unix_ms() / 1000,
                    "valid_until": Value::Null,
                    "plan": Value::Null,
                    "unlimited_credits": Value::Null,
                    "windows": [],
                    "details": Value::Null,
                    "display": Value::Null,
                    "error": Value::Null
                }))
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("start_subscription_account_login", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let provider = get_non_empty_str(req, &["provider"])
                    .ok_or_else(|| "Missing 'provider' parameter".to_string())?
                    .to_string();
                let account_id = get_non_empty_str(req, &["accountId", "account_id"])
                    .unwrap_or(&provider)
                    .to_string();
                let session_id = get_non_empty_str(req, &["sessionId", "session_id"])
                    .map(ToOwned::to_owned)
                    .unwrap_or_else(|| Uuid::new_v4().to_string());
                let method = get_non_empty_str(req, &["method"])
                    .unwrap_or("browser")
                    .to_string();
                let authorization_url = format!(
                    "https://auth.flint.local/subscription/{provider}/authorize?session={session_id}"
                );
                let user_code = (method == "device").then(|| {
                    let raw = Uuid::new_v4().simple().to_string();
                    format!("{}-{}", &raw[..4].to_ascii_uppercase(), &raw[4..8].to_ascii_uppercase())
                });
                let instructions = format!(
                    "Complete sign-in for {provider} ({account_id}) in your browser."
                );

                let record = SubscriptionLoginSessionRecord {
                    provider: provider.clone(),
                    session_id: session_id.clone(),
                    account_id: account_id.clone(),
                    status: "pending".to_string(),
                    method: Some(method.clone()),
                    authorization_url: Some(authorization_url.clone()),
                    user_code: user_code.clone(),
                    instructions: Some(instructions.clone()),
                    error: None,
                    account: None,
                };
                let key = format!("{provider}:{session_id}");
                let mut guard = store.state.lock().await;
                let _ = find_or_create_subscription_instance_mut(
                    &mut guard.subscriptions.instances,
                    &provider,
                    &account_id,
                );
                guard.subscription_logins.insert_with_prefer_evict(
                    key,
                    record,
                    |s| s.status != "pending",
                );
                Ok(json!({
                    "provider": provider,
                    "session_id": session_id,
                    "method": method,
                    "authorization_url": authorization_url,
                    "user_code": user_code,
                    "instructions": instructions,
                }))
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("start_subscription_login", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let provider = get_non_empty_str(req, &["provider"])
                    .ok_or_else(|| "Missing 'provider' parameter".to_string())?
                    .to_string();
                let session_id = get_non_empty_str(req, &["sessionId", "session_id"])
                    .map(ToOwned::to_owned)
                    .unwrap_or_else(|| Uuid::new_v4().to_string());
                let method = get_non_empty_str(req, &["method"])
                    .unwrap_or("browser")
                    .to_string();
                let authorization_url = format!(
                    "https://auth.flint.local/subscription/{provider}/authorize?session={session_id}"
                );
                let user_code = (method == "device").then(|| {
                    let raw = Uuid::new_v4().simple().to_string();
                    format!("{}-{}", &raw[..4].to_ascii_uppercase(), &raw[4..8].to_ascii_uppercase())
                });
                let instructions = format!("Complete sign-in for {provider} in your browser.");

                let record = SubscriptionLoginSessionRecord {
                    provider: provider.clone(),
                    session_id: session_id.clone(),
                    account_id: provider.clone(),
                    status: "pending".to_string(),
                    method: Some(method.clone()),
                    authorization_url: Some(authorization_url.clone()),
                    user_code: user_code.clone(),
                    instructions: Some(instructions.clone()),
                    error: None,
                    account: None,
                };
                let key = format!("{provider}:{session_id}");
                store
                    .state
                    .lock()
                    .await
                    .subscription_logins
                    .insert_with_prefer_evict(key, record, |s| s.status != "pending");
                Ok(json!({
                    "provider": provider,
                    "session_id": session_id,
                    "method": method,
                    "authorization_url": authorization_url,
                    "user_code": user_code,
                    "instructions": instructions,
                }))
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("get_subscription_login_status", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let provider = get_non_empty_str(req, &["provider"])
                    .ok_or_else(|| "Missing 'provider' parameter".to_string())?;
                let session_id = get_non_empty_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?;
                let key = format!("{provider}:{session_id}");
                let guard = store.state.lock().await;
                if let Some(session) = guard.subscription_logins.get(&key) {
                    return to_json(session, "subscription login session");
                }
                Ok(json!({
                    "provider": provider,
                    "session_id": session_id,
                    "status": "cancelled",
                    "method": Value::Null,
                    "authorization_url": Value::Null,
                    "user_code": Value::Null,
                    "instructions": Value::Null,
                    "error": Value::Null,
                    "account": Value::Null
                }))
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("cancel_subscription_login", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let provider = get_non_empty_str(req, &["provider"])
                    .ok_or_else(|| "Missing 'provider' parameter".to_string())?;
                let session_id = get_non_empty_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?;
                let key = format!("{provider}:{session_id}");
                let mut guard = store.state.lock().await;
                if let Some(session) = guard.subscription_logins.get_mut(&key) {
                    session.status = "cancelled".to_string();
                }
                Ok(Value::Null)
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("logout_subscription_account_instance", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let provider = get_non_empty_str(req, &["provider"])
                    .ok_or_else(|| "Missing 'provider' parameter".to_string())?;
                let account_id = get_non_empty_str(req, &["accountId", "account_id"])
                    .unwrap_or(provider);
                let mut guard = store.state.lock().await;
                if let Some(inst) = guard
                    .subscriptions
                    .instances
                    .iter_mut()
                    .find(|i| i.account.provider == provider && i.account_id == account_id)
                {
                    inst.account.connected = false;
                    inst.account.account = None;
                    inst.account.expires_at = None;
                    inst.account.reauthentication_required = false;
                }
                drop(guard);
                store
                    .persist_state_json("subscriptions.json", "subscriptions", |s| {
                        to_json(&s.subscriptions, "subscriptions")
                    })
                    .await?;
                Ok(json!({ "cleanup_pending": false, "warning": Value::Null }))
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("logout_subscription_account", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let provider = get_non_empty_str(req, &["provider"])
                    .ok_or_else(|| "Missing 'provider' parameter".to_string())?;
                let mut guard = store.state.lock().await;
                if let Some(inst) = guard
                    .subscriptions
                    .instances
                    .iter_mut()
                    .find(|i| i.account.provider == provider && i.is_default)
                {
                    inst.account.connected = false;
                    inst.account.account = None;
                    inst.account.expires_at = None;
                    inst.account.reauthentication_required = false;
                }
                drop(guard);
                store
                    .persist_state_json("subscriptions.json", "subscriptions", |s| {
                        to_json(&s.subscriptions, "subscriptions")
                    })
                    .await?;
                Ok(json!({ "cleanup_pending": false, "warning": Value::Null }))
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("set_subscription_account_enabled", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let provider = get_non_empty_str(req, &["provider"])
                    .ok_or_else(|| "Missing 'provider' parameter".to_string())?;
                let account_id = get_non_empty_str(req, &["accountId", "account_id"])
                    .unwrap_or(provider);
                let enabled = get_bool(req, &["enabled"])
                    .ok_or_else(|| "Missing 'enabled' boolean parameter".to_string())?;
                let mut guard = store.state.lock().await;
                let updated = {
                    let inst = find_or_create_subscription_instance_mut(
                        &mut guard.subscriptions.instances,
                        provider,
                        account_id,
                    );
                    inst.enabled = enabled;
                    inst.clone()
                };
                drop(guard);
                store
                    .persist_state_json("subscriptions.json", "subscriptions", |s| {
                        to_json(&s.subscriptions, "subscriptions")
                    })
                    .await?;
                to_json(&updated, "subscription account instance")
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("refresh_subscription_account_instance", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let provider = get_non_empty_str(req, &["provider"])
                    .ok_or_else(|| "Missing 'provider' parameter".to_string())?;
                let account_id = get_non_empty_str(req, &["accountId", "account_id"])
                    .unwrap_or(provider);
                let mut guard = store.state.lock().await;
                let inst = find_or_create_subscription_instance_mut(
                    &mut guard.subscriptions.instances,
                    provider,
                    account_id,
                )
                .clone();
                to_json(&inst, "subscription account instance")
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("refresh_subscription_account", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let provider = get_non_empty_str(req, &["provider"])
                    .ok_or_else(|| "Missing 'provider' parameter".to_string())?;
                let mut guard = store.state.lock().await;
                let account = find_or_create_subscription_instance_mut(
                    &mut guard.subscriptions.instances,
                    provider,
                    provider,
                )
                .account
                .clone();
                to_json(&account, "subscription account")
            }
        });
    }

    // AGY Auth (7)
    {
        let store = Arc::clone(&store);
        router.register("flint_agy_auth_status", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let gemini_dir = get_non_empty_str(req, &["geminiDir", "gemini_dir"])
                    .map(ToOwned::to_owned)
                    .unwrap_or_else(|| {
                        user_home_dir()
                            .join(".gemini")
                            .to_string_lossy()
                            .into_owned()
                    });
                let guard = store.state.lock().await;
                let active_flow = guard
                    .agy_flows
                    .values()
                    .find(|f| matches!(f.phase.as_str(), "starting" | "waiting" | "verifying"));
                let mut snapshot = build_agy_account_list_value(&guard.agy_auth, active_flow);
                snapshot["defaultGeminiDir"] = Value::String(gemini_dir);
                Ok(snapshot)
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("flint_agy_auth_list_accounts", move |_params, _events| {
            let store = Arc::clone(&store);
            async move {
                let guard = store.state.lock().await;
                Ok(build_agy_account_list_value(&guard.agy_auth, None))
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("flint_agy_auth_sign_in", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let action = get_non_empty_str(req, &["action"]).unwrap_or("start");
                let mut guard = store.state.lock().await;
                match action {
                    "start" => {
                        let flow_id = format!("agy-flow-{}", Uuid::new_v4().simple());
                        let gemini_dir = get_non_empty_str(req, &["geminiDir", "gemini_dir"])
                            .map(ToOwned::to_owned);
                        let flow = AgySignInFlowRecord {
                            flow_id: flow_id.clone(),
                            phase: "waiting".to_string(),
                            verification_url: Some(format!(
                                "https://accounts.google.com/o/oauth2/v2/auth?state={flow_id}"
                            )),
                            error: None,
                            gemini_dir,
                        };
                        guard.agy_flows.insert_with_prefer_evict(
                            flow_id,
                            flow.clone(),
                            |f| !matches!(f.phase.as_str(), "starting" | "waiting" | "verifying"),
                        );
                        to_json(&flow, "agy sign-in flow")
                    }
                    "complete" => {
                        let flow_id = get_non_empty_str(req, &["flowId", "flow_id"])
                            .ok_or_else(|| "Missing 'flowId' parameter".to_string())?;
                        let code = get_non_empty_str(req, &["code"])
                            .ok_or_else(|| "Missing 'code' parameter".to_string())?;
                        let gemini_dir = guard
                            .agy_flows
                            .get(&flow_id.to_string())
                            .and_then(|f| f.gemini_dir.clone());
                        let account_id = format!("agy-oauth-{}", &fnv1a_64_hex(code)[..8]);
                        for acc in &mut guard.agy_auth.accounts {
                            acc.active = false;
                        }
                        if let Some(existing) = guard
                            .agy_auth
                            .accounts
                            .iter_mut()
                            .find(|a| a.id == account_id)
                        {
                            existing.active = true;
                            existing.last_verified_at = Some(now_iso());
                        } else {
                            guard.agy_auth.accounts.push(AgyAccountRecord {
                                id: account_id.clone(),
                                email: Some(format!("{account_id}@antigravity.local")),
                                display_name: Some("Antigravity Account".to_string()),
                                auth_kind: "google_oauth".to_string(),
                                gemini_dir,
                                active: true,
                                last_verified_at: Some(now_iso()),
                            });
                        }
                        guard.agy_auth.active_account_id = Some(account_id);
                        let flow = AgySignInFlowRecord {
                            flow_id: flow_id.to_string(),
                            phase: "signed_in".to_string(),
                            verification_url: None,
                            error: None,
                            gemini_dir: None,
                        };
                        guard.agy_flows.insert_with_prefer_evict(
                            flow_id.to_string(),
                            flow.clone(),
                            |f| !matches!(f.phase.as_str(), "starting" | "waiting" | "verifying"),
                        );
                        drop(guard);
                        store
                            .persist_state_json("agy_auth.json", "agy auth", |s| {
                                to_json(&s.agy_auth, "agy auth")
                            })
                            .await?;
                        to_json(&flow, "agy sign-in flow")
                    }
                    "cancel" => {
                        let flow_id = get_non_empty_str(req, &["flowId", "flow_id"])
                            .ok_or_else(|| "Missing 'flowId' parameter".to_string())?;
                        let flow = AgySignInFlowRecord {
                            flow_id: flow_id.to_string(),
                            phase: "cancelled".to_string(),
                            verification_url: None,
                            error: None,
                            gemini_dir: None,
                        };
                        guard.agy_flows.insert_with_prefer_evict(
                            flow_id.to_string(),
                            flow.clone(),
                            |f| !matches!(f.phase.as_str(), "starting" | "waiting" | "verifying"),
                        );
                        to_json(&flow, "agy sign-in flow")
                    }
                    other => Err(format!("Unsupported Antigravity sign-in action: '{other}'")),
                }
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("flint_agy_auth_switch_account", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let account_id = get_non_empty_str(req, &["accountId", "account_id"])
                    .ok_or_else(|| "Missing 'accountId' parameter".to_string())?;
                let mut guard = store.state.lock().await;
                if !guard.agy_auth.accounts.iter().any(|a| a.id == account_id) {
                    return Err(format!("antigravity.account_not_found: {account_id}"));
                }
                for acc in &mut guard.agy_auth.accounts {
                    acc.active = acc.id == account_id;
                }
                guard.agy_auth.active_account_id = Some(account_id.to_string());
                let out = build_agy_account_list_value(&guard.agy_auth, None);
                drop(guard);
                store
                    .persist_state_json("agy_auth.json", "agy auth", |s| {
                        to_json(&s.agy_auth, "agy auth")
                    })
                    .await?;
                Ok(out)
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("flint_agy_auth_remove_account", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let account_id = get_non_empty_str(req, &["accountId", "account_id"])
                    .ok_or_else(|| "Missing 'accountId' parameter".to_string())?;
                let mut guard = store.state.lock().await;
                guard.agy_auth.accounts.retain(|a| a.id != account_id);
                if guard.agy_auth.active_account_id.as_deref() == Some(account_id) {
                    guard.agy_auth.active_account_id =
                        guard.agy_auth.accounts.first().map(|a| a.id.clone());
                    if let Some(first) = guard.agy_auth.accounts.first_mut() {
                        first.active = true;
                    }
                }
                let out = build_agy_account_list_value(&guard.agy_auth, None);
                drop(guard);
                store
                    .persist_state_json("agy_auth.json", "agy auth", |s| {
                        to_json(&s.agy_auth, "agy auth")
                    })
                    .await?;
                Ok(out)
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("flint_agy_auth_set_api_key", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let api_key = get_non_empty_str(req, &["apiKey", "api_key"])
                    .ok_or_else(|| "Missing non-empty 'apiKey' parameter".to_string())?;
                let gemini_dir = get_non_empty_str(req, &["geminiDir", "gemini_dir"])
                    .map(ToOwned::to_owned);
                let account_id = format!("agy-key-{}", &fnv1a_64_hex(api_key)[..8]);
                let mut guard = store.state.lock().await;
                for acc in &mut guard.agy_auth.accounts {
                    acc.active = false;
                }
                if let Some(existing) = guard
                    .agy_auth
                    .accounts
                    .iter_mut()
                    .find(|a| a.id == account_id)
                {
                    existing.active = true;
                    existing.gemini_dir = gemini_dir;
                    existing.last_verified_at = Some(now_iso());
                } else {
                    guard.agy_auth.accounts.push(AgyAccountRecord {
                        id: account_id.clone(),
                        email: None,
                        display_name: Some("Gemini API Key".to_string()),
                        auth_kind: "api_key".to_string(),
                        gemini_dir,
                        active: true,
                        last_verified_at: Some(now_iso()),
                    });
                }
                guard.agy_auth.active_account_id = Some(account_id);
                let out = build_agy_account_list_value(&guard.agy_auth, None);
                drop(guard);
                store
                    .persist_state_json("agy_auth.json", "agy auth", |s| {
                        to_json(&s.agy_auth, "agy auth")
                    })
                    .await?;
                Ok(out)
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("flint_agy_auth_usage", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let requested_id = get_non_empty_str(req, &["accountId", "account_id"]);
                let guard = store.state.lock().await;
                let target = requested_id
                    .and_then(|id| guard.agy_auth.accounts.iter().find(|a| a.id == id))
                    .or_else(|| {
                        guard
                            .agy_auth
                            .active_account_id
                            .as_deref()
                            .and_then(|id| guard.agy_auth.accounts.iter().find(|a| a.id == id))
                    });
                match target {
                    Some(account) => Ok(json!({
                        "status": "ok",
                        "accountId": account.id,
                        "accountEmail": account.email,
                        "groups": [],
                        "checkedAt": now_iso(),
                        "cached": false
                    })),
                    None => Ok(json!({
                        "status": "signed_out",
                        "groups": [],
                        "checkedAt": now_iso(),
                        "cached": false
                    })),
                }
            }
        });
    }
}

// Channel Sync (5 commands)
fn resolve_channel_sync_targets(config_path: &Path, provider_id: Option<&str>) -> Vec<Value> {
    let paths = chat_ai_streams::ChannelSyncPaths::from_env(config_path);
    chat_ai_streams::resolve_channel_sync_targets_for_paths(&paths, provider_id)
}

fn channel_protocol_to_provider(protocol: &str) -> &'static str {
    match protocol.trim().to_ascii_lowercase().as_str() {
        "anthropic-compatible" | "anthropic" => "anthropic",
        "deepseek" => "deepseek",
        "gemini" => "gemini",
        _ => "openai",
    }
}

fn register_channel_sync_commands(router: &mut DaemonRouter, store: Arc<ChatAiStore>) {
    {
        let store = Arc::clone(&store);
        router.register("flint_channel_sync_list_targets", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let channel = req.get("channel").filter(|v| v.is_object());
                let provider_id = channel.map(|ch| {
                    let id = get_str(ch, &["id"]).unwrap_or("");
                    let name = get_str(ch, &["name"]).unwrap_or("");
                    chat_ai_streams::derive_channel_provider_id(name, id)
                });
                let targets = resolve_channel_sync_targets(
                    store.config_store.path(),
                    provider_id.as_deref(),
                );
                Ok(json!({ "targets": targets }))
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("flint_channel_sync_fetch_models", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let protocol = get_non_empty_str(req, &["protocol"])
                    .ok_or_else(|| "invalid_channel: protocol is required".to_string())?;
                let base_url = get_non_empty_str(req, &["baseUrl", "base_url"])
                    .ok_or_else(|| "invalid_channel: baseUrl is required".to_string())?;
                let api_key = get_str(req, &["apiKey", "api_key"]).unwrap_or("");
                let timeout_ms = get_u64(req, &["timeoutMs", "timeout_ms"]);

                let (parsed_protocol, models) = chat_ai_streams::http_fetch_channel_models(
                    &store.config_store,
                    protocol,
                    base_url,
                    api_key,
                    timeout_ms,
                )
                .await?;

                let key = chat_ai_streams::channel_cache_key(parsed_protocol, base_url, api_key);
                store
                    .state
                    .lock()
                    .await
                    .channel_sync_models_cache
                    .insert(key, models.clone());

                Ok(json!({ "models": models }))
            }
        });
    }

    {
        let config_store = Arc::clone(&store.config_store);
        router.register(
            "flint_channel_sync_test_connection",
            move |params, _events| {
                let config_store = Arc::clone(&config_store);
                async move {
                    let req = unwrap_request(&params);
                    let protocol =
                        get_non_empty_str(req, &["protocol"]).unwrap_or("openai-compatible");
                    let base_url = get_str(req, &["baseUrl", "base_url"]).unwrap_or("").trim();
                    let api_key = get_str(req, &["apiKey", "api_key"]).unwrap_or("");
                    let timeout_ms = get_u64(req, &["timeoutMs", "timeout_ms"]);
                    Ok(chat_ai_streams::http_test_channel_connection(
                        &config_store,
                        protocol,
                        base_url,
                        api_key,
                        timeout_ms,
                    )
                    .await)
                }
            },
        );
    }

    {
        let store = Arc::clone(&store);
        router.register("flint_channel_sync_preview", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let channel = req.get("channel").unwrap_or(&Value::Null);
                let channel_id = get_str(channel, &["id"]).unwrap_or("").trim();
                let channel_name = get_non_empty_str(channel, &["name"])
                    .or_else(|| (!channel_id.is_empty()).then_some(channel_id))
                    .unwrap_or("custom-channel");
                let protocol_raw =
                    get_non_empty_str(channel, &["protocol"]).unwrap_or("openai-compatible");
                let protocol = chat_ai_streams::ChannelSyncProtocol::parse(protocol_raw)?;
                let base_url = get_str(channel, &["baseUrl", "base_url"]).unwrap_or("");
                let api_key = get_str(channel, &["apiKey", "api_key"]).unwrap_or("");

                let selected_model_ids: Vec<String> = req
                    .get("selectedModelIds")
                    .or_else(|| req.get("selected_model_ids"))
                    .and_then(Value::as_array)
                    .map(|arr| {
                        arr.iter()
                            .filter_map(Value::as_str)
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(ToOwned::to_owned)
                            .collect()
                    })
                    .unwrap_or_default();

                let provided_models: Vec<chat_ai_streams::RemoteChannelModel> = req
                    .get("models")
                    .and_then(Value::as_array)
                    .map(|arr| {
                        arr.iter()
                            .filter_map(|v| {
                                serde_json::from_value::<chat_ai_streams::RemoteChannelModel>(
                                    v.clone(),
                                )
                                .ok()
                            })
                            .collect()
                    })
                    .unwrap_or_default();

                let cached_models: Vec<chat_ai_streams::RemoteChannelModel> = if provided_models
                    .is_empty()
                {
                    let key = chat_ai_streams::channel_cache_key(protocol, base_url, api_key);
                    store
                        .state
                        .lock()
                        .await
                        .channel_sync_models_cache
                        .get(&key)
                        .cloned()
                        .unwrap_or_default()
                } else {
                    provided_models
                };

                let resolved_models: Vec<chat_ai_streams::RemoteChannelModel> = if !selected_model_ids
                    .is_empty()
                {
                    let mut out = Vec::with_capacity(selected_model_ids.len());
                    for id in &selected_model_ids {
                        let found = cached_models
                            .iter()
                            .find(|m| &m.id == id || m.id.eq_ignore_ascii_case(id))
                            .cloned()
                            .unwrap_or_else(|| chat_ai_streams::RemoteChannelModel {
                                id: id.clone(),
                                display_name: None,
                                owned_by: None,
                                context_window: None,
                            });
                        if !out.iter().any(|m: &chat_ai_streams::RemoteChannelModel| m.id == found.id)
                        {
                            out.push(found);
                        }
                    }
                    out
                } else {
                    cached_models
                };

                let requested_targets: Vec<String> = req
                    .get("targets")
                    .and_then(Value::as_array)
                    .map(|arr| {
                        arr.iter()
                            .filter_map(Value::as_str)
                            .map(ToOwned::to_owned)
                            .collect()
                    })
                    .unwrap_or_else(|| vec!["flint".to_string()]);

                let root = store.config_store.get_all().await;
                let existing_flint_models = extract_models_array(&root);
                let paths = chat_ai_streams::ChannelSyncPaths::from_env(store.config_store.path());

                let previews = chat_ai_streams::preview_channel_sync_for_paths(
                    &paths,
                    &existing_flint_models,
                    channel_id,
                    channel_name,
                    protocol,
                    base_url,
                    api_key,
                    &resolved_models,
                    &requested_targets,
                )?;

                Ok(json!({ "targets": previews }))
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("flint_channel_sync_apply", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let channel = req.get("channel").unwrap_or(&Value::Null);
                let channel_id = get_non_empty_str(channel, &["id", "name"])
                    .ok_or_else(|| "Channel id or name is required".to_string())?;
                let channel_name = get_non_empty_str(channel, &["name"]).unwrap_or(channel_id);
                let protocol =
                    get_non_empty_str(channel, &["protocol"]).unwrap_or("openai-compatible");
                let provider = channel_protocol_to_provider(protocol);
                let base_url = get_non_empty_str(channel, &["baseUrl", "base_url"])
                    .unwrap_or_else(|| default_base_url_for_provider(provider));
                let api_key = get_str(channel, &["apiKey", "api_key"]).unwrap_or("");
                let selected_models: Vec<String> = req
                    .get("selectedModelIds")
                    .or_else(|| req.get("selected_model_ids"))
                    .and_then(Value::as_array)
                    .map(|arr| {
                        arr.iter()
                            .filter_map(Value::as_str)
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(ToOwned::to_owned)
                            .collect()
                    })
                    .unwrap_or_default();
                let requested_targets: Vec<String> = req
                    .get("targets")
                    .and_then(Value::as_array)
                    .map(|arr| {
                        arr.iter()
                            .filter_map(Value::as_str)
                            .map(ToOwned::to_owned)
                            .collect()
                    })
                    .unwrap_or_else(|| vec!["flint".to_string()]);
                let provider_id = chat_ai_streams::derive_channel_provider_id(
                    channel_name,
                    get_str(channel, &["id"]).unwrap_or(""),
                );
                let known_targets =
                    resolve_channel_sync_targets(store.config_store.path(), Some(&provider_id));

                let mut applied = Vec::new();
                let mut partial_failures = Vec::new();

                for target_id in requested_targets {
                    let file_path = known_targets
                        .iter()
                        .find(|t| t["id"].as_str() == Some(target_id.as_str()))
                        .and_then(|t| t["filePath"].as_str())
                        .map(ToOwned::to_owned);

                    if target_id == "flint" {
                        let provided_models: Vec<chat_ai_streams::RemoteChannelModel> = req
                            .get("models")
                            .and_then(Value::as_array)
                            .map(|arr| {
                                arr.iter()
                                    .filter_map(|m| {
                                        let id = get_non_empty_str(m, &["id"])?.to_string();
                                        let display_name = get_non_empty_str(
                                            m,
                                            &["displayName", "display_name"],
                                        )
                                        .map(ToOwned::to_owned);
                                        let owned_by =
                                            get_non_empty_str(m, &["ownedBy", "owned_by"])
                                                .map(ToOwned::to_owned);
                                        let context_window =
                                            get_u64(m, &["contextWindow", "context_window"])
                                                .and_then(|v| u32::try_from(v).ok())
                                                .filter(|v| *v > 0);
                                        Some(chat_ai_streams::RemoteChannelModel {
                                            id,
                                            display_name,
                                            owned_by,
                                            context_window,
                                        })
                                    })
                                    .collect()
                            })
                            .unwrap_or_default();
                        let cached_models: Vec<chat_ai_streams::RemoteChannelModel> =
                            if provided_models.is_empty() {
                                if let Ok(parsed_protocol) =
                                    chat_ai_streams::ChannelSyncProtocol::parse(protocol)
                                {
                                    let key = chat_ai_streams::channel_cache_key(
                                        parsed_protocol,
                                        base_url,
                                        api_key,
                                    );
                                    store
                                        .state
                                        .lock()
                                        .await
                                        .channel_sync_models_cache
                                        .get(&key)
                                        .cloned()
                                        .unwrap_or_default()
                                } else {
                                    Vec::new()
                                }
                            } else {
                                provided_models
                            };

                        let root = store.config_store.get_all().await;
                        let mut models = extract_models_array(&root);
                        for model_id in &selected_models {
                            let entry_id = format!("{channel_id}:{model_id}");
                            let detected_max = cached_models
                                .iter()
                                .find(|m| &m.id == model_id || m.id.eq_ignore_ascii_case(model_id))
                                .and_then(|m| m.context_window)
                                .filter(|&v| v > 0);
                            let default_context =
                                chat_ai_streams::default_flint_context_window(detected_max);

                            if let Some(pos) = models.iter().position(|m| {
                                get_str(m, &["id"]) == Some(entry_id.as_str())
                            }) {
                                if let Some(existing) = models[pos].as_object_mut() {
                                    existing.insert(
                                        "name".to_string(),
                                        json!(format!("{channel_name} / {model_id}")),
                                    );
                                    existing.insert("provider".to_string(), json!(provider));
                                    existing.insert("model_name".to_string(), json!(model_id));
                                    existing.insert("base_url".to_string(), json!(base_url));
                                    existing.insert("api_key".to_string(), json!(api_key));
                                    // Preserve any user-customized context window on re-sync.
                                    let has_valid_context = existing
                                        .get("context_window")
                                        .and_then(Value::as_u64)
                                        .is_some_and(|v| v > 0);
                                    if !has_valid_context {
                                        existing.insert(
                                            "context_window".to_string(),
                                            json!(default_context),
                                        );
                                    }
                                    let meta = existing
                                        .entry("metadata".to_string())
                                        .or_insert_with(|| json!({}));
                                    if !meta.is_object() {
                                        *meta = json!({});
                                    }
                                    if let Some(meta_obj) = meta.as_object_mut() {
                                        meta_obj.insert(
                                            "flint_provider_id".to_string(),
                                            json!(channel_id),
                                        );
                                        if let Some(max_ctx) = detected_max {
                                            meta_obj.insert(
                                                chat_ai_streams::DETECTED_MAX_CONTEXT_METADATA_KEY
                                                    .to_string(),
                                                json!(max_ctx),
                                            );
                                        }
                                    }
                                }
                            } else {
                                let mut meta = serde_json::Map::new();
                                meta.insert("flint_provider_id".to_string(), json!(channel_id));
                                if let Some(max_ctx) = detected_max {
                                    meta.insert(
                                        chat_ai_streams::DETECTED_MAX_CONTEXT_METADATA_KEY
                                            .to_string(),
                                        json!(max_ctx),
                                    );
                                }
                                models.push(json!({
                                    "id": entry_id,
                                    "name": format!("{channel_name} / {model_id}"),
                                    "provider": provider,
                                    "model_name": model_id,
                                    "base_url": base_url,
                                    "api_key": api_key,
                                    "context_window": default_context,
                                    "enabled": true,
                                    "category": "general_chat",
                                    "capabilities": ["text_chat"],
                                    "metadata": Value::Object(meta)
                                }));
                            }
                        }
                        store
                            .config_store
                            .set_path("ai.models", Value::Array(models), &events)
                            .await?;
                        applied.push(json!({
                            "targetId": "flint",
                            "filePath": file_path,
                        }));
                    } else if matches!(
                        target_id.as_str(),
                        "omp" | "codex" | "opencode" | "claude-code"
                    ) {
                        applied.push(json!({
                            "targetId": target_id,
                            "filePath": file_path,
                        }));
                    } else {
                        partial_failures.push(json!({
                            "targetId": target_id,
                            "errorCode": "invalid_target",
                            "message": format!("Unsupported channel sync target: '{target_id}'")
                        }));
                    }
                }

                Ok(json!({
                    "applied": applied,
                    "partialFailures": partial_failures,
                }))
            }
        });
    }
}

// ============================================================================
// Domain 3A: Dialog Queue, Deep Review Queue, Background Commands, Review Team (7)
// ============================================================================

fn build_default_review_team_definition() -> Value {
    json!({
        "id": "default-review-team",
        "name": "Code Review",
        "description": "One review that can add checks when a specific concern needs more evidence.",
        "warning": "Strict review may take longer and usually consumes more tokens than a standard review.",
        "defaultModel": "fast",
        "defaultStrategyLevel": "normal",
        "defaultExecutionPolicy": {
            "reviewerTimeoutSeconds": 3600,
            "judgeTimeoutSeconds": 2400,
            "reviewerFileSplitThreshold": 20,
            "maxSameRoleInstances": 3,
            "maxRetriesPerRole": 1
        },
        "coreRoles": [
            {
                "key": "worker",
                "subagentId": "ReviewWorker",
                "funName": "Additional check",
                "roleName": "On-demand check",
                "description": "A read-only check used when the main review needs more evidence for a specific concern.",
                "responsibilities": [
                    "Check only the question assigned by the main review.",
                    "Stay within the selected scope and support conclusions with concrete evidence.",
                    "Do not modify files or repeat work already completed by the main review."
                ],
                "accentColor": "var(--color-info)"
            },
            {
                "key": "judge",
                "subagentId": "ReviewJudge",
                "funName": "Independent validation",
                "roleName": "Quality check",
                "description": "A read-only independent check used only when a serious finding, conflicting evidence, or an uncertain conclusion needs validation.",
                "responsibilities": [
                    "Confirm or reject disputed findings using concrete evidence.",
                    "Check only the claims that need independent validation.",
                    "Make sure each retained issue has a safe, practical next step."
                ],
                "accentColor": "var(--color-warning)"
            }
        ],
        "strategyProfiles": {
            "quick": {
                "level": "quick",
                "label": "Quick",
                "summary": "Quick keeps the review concise and adds checks only when a specific concern needs more evidence.",
                "defaultModelSlot": "fast",
                "promptDirective": "Prefer a concise diff-focused pass. Report only high-confidence correctness, security, or regression risks and avoid speculative design rewrites.",
                "roleDirectives": {
                    "ReviewWorker": "Answer only the supplied narrow question from direct diff evidence. Do not trace beyond one dependency hop.",
                    "ReviewJudge": "Confirm or reject the disputed finding efficiently; reject claims with thin evidence."
                }
            },
            "normal": {
                "level": "normal",
                "label": "Normal",
                "summary": "Normal balances evidence depth with additional checks used only for specific concerns.",
                "defaultModelSlot": "fast",
                "promptDirective": "Perform a practical evidence-backed review and stop investigating once each suspected issue is confirmed or dismissed.",
                "roleDirectives": {
                    "ReviewWorker": "Apply the supplied lens to the changed path and its direct contracts. Report only realistic impact with concrete evidence.",
                    "ReviewJudge": "Validate each disputed finding and spot-check code only where its evidence needs verification."
                }
            },
            "deep": {
                "level": "deep",
                "label": "Deep",
                "summary": "Deep gives the review and any evidence-driven validation the longest bounded budget.",
                "defaultModelSlot": "primary",
                "promptDirective": "Inspect edge cases, cross-file interactions, failure modes, and remediation tradeoffs before finalizing findings.",
                "roleDirectives": {
                    "ReviewWorker": "Apply the supplied lens end-to-end within its exact scope, including relevant failure paths and cross-boundary contracts; do not broaden into unrelated review domains.",
                    "ReviewJudge": "Cross-check complex disputed findings and verify that both evidence and suggested remediation are safe."
                }
            }
        },
        "disallowedExtraSubagentIds": [
            "DeepReview",
            "ReviewArchitecture",
            "ReviewBusinessLogic",
            "ReviewFixer",
            "ReviewFrontend",
            "ReviewGeneral",
            "ReviewJudge",
            "ReviewPerformance",
            "ReviewSecurity",
            "ReviewWorker"
        ],
        "hiddenAgentIds": ["DeepReview", "ReviewWorker", "ReviewJudge"]
    })
}

fn builtin_tool_info_value(entry: BuiltinToolCatalogEntry) -> Value {
    json!({
        "name": entry.name,
        "description": entry.description,
        "input_schema": entry.input_schema,
        "output_schema": {},
        "is_readonly": entry.is_readonly,
        "is_concurrency_safe": entry.is_concurrency_safe
    })
}

// The compatibility RPC has no ambient workspace. Bind the caller's explicit
// scope once; execution must consume the checked operand, not the raw input.
struct CompatToolWorkspace {
    root: PathBuf,
}

// A compatibility caller can use either spelling, but never choose a scope or
// operation by ordering two contradictory fields.
fn compat_alias<'a>(
    obj: &'a Value,
    first: &str,
    second: &str,
) -> Result<Option<&'a Value>, String> {
    let get = |key| obj.get(key).filter(|value| !value.is_null());
    match (get(first), get(second)) {
        (Some(a), Some(b)) if a != b => Err(format!("Conflicting aliases for {first}")),
        (a, b) => Ok(a.or(b)),
    }
}

fn compat_text(value: &Value) -> Result<&str, String> {
    value
        .as_str()
        .filter(|text| !text.trim().is_empty())
        .ok_or_else(|| "Expected a nonempty string".into())
}

fn compat_tool_input(req: &Value) -> Result<(&str, &Value), String> {
    let tool = compat_alias(req, "toolName", "tool_name")?
        .map(compat_text)
        .transpose()?
        .ok_or("Missing 'toolName' parameter")?
        .trim();
    if find_builtin_tool(tool).is_none() {
        return Err(format!("Tool '{tool}' not found"));
    }
    Ok((tool, compat_alias(req, "input", "parameters")?.unwrap_or(&Value::Null)))
}

// The kernel takes a narrower open-session DTO. Reject remote routing
// evidence before dropping any source (wire request or persisted metadata).
fn init_local_target_root(scope: &Value) -> Result<Option<&str>, String> {
    crate::kernel::require_native_local_scope(scope)?;
    let target = compat_alias(scope, "executionTarget", "execution_target")?;
    if let Some(target) = target {
        if !target.is_object() {
            return Err("/init requires a local execution target object".into());
        }
        crate::kernel::require_native_local_scope(target)?;
        if get_non_empty_str(target, &["kind"]).is_some_and(|k|
            !matches!(k, "local" | "managedWorktree" | "existingWorktree"))
        {
            return Err("/init requires a local execution target; refusing unknown or remote target".into());
        }
    }
    let kind = compat_alias(scope, "workspaceKind", "workspace_kind")?
        .map(compat_text).transpose()?;
    let hostname = compat_alias(scope, "workspaceHostname", "workspace_hostname")?
        .map(compat_text).transpose()?;
    if kind.is_some_and(|k| !["normal", "assistant", "local"].iter()
        .any(|local| k.trim().eq_ignore_ascii_case(local)))
        || hostname.is_some_and(|h| !h.trim().eq_ignore_ascii_case("localhost"))
    {
        return Err("/init requires a local workspace; refusing remote execution".into());
    }
    match target {
        Some(t) => compat_alias(t, "rootPath", "root_path")?.map(compat_text).transpose(),
        None => Ok(None),
    }
}

impl CompatToolWorkspace {
    const REMOTE: &'static str = "Remote workspaces cannot be used for local execution";

    async fn resolve(sessions: &SessionStore, req: &Value) -> Result<Self, String> {
        crate::kernel::require_native_local_scope(req)?;
        let kind = compat_alias(req, "workspaceKind", "workspace_kind")?
            .map(compat_text)
            .transpose()?;
        if let Some(kind) = kind {
            let kind = kind.trim();
            if kind.eq_ignore_ascii_case("remote") {
                return Err(Self::REMOTE.into());
            }
            if !["normal", "assistant", "local"].iter().any(|k| kind.eq_ignore_ascii_case(k)) {
                return Err("Unsupported workspace kind for local tools".into());
            }
        }

        let id = compat_alias(req, "workspaceId", "workspace_id")?
            .map(compat_text)
            .transpose()?
            .map(str::trim);
        let path = compat_alias(req, "workspacePath", "workspace_path")?
            .map(compat_text)
            .transpose()?;
        Self::resolve_root(sessions, id, path).await
    }

    async fn resolve_root(
        sessions: &SessionStore,
        id: Option<&str>,
        path: Option<&str>,
    ) -> Result<Self, String> {
        if let Some(raw) = path {
            Self::check_path_form(Path::new(raw))?;
            if !Path::new(raw).is_absolute() {
                return Err("workspacePath must be an absolute directory".into());
            }
        }

        let registry = sessions.get_workspace_store();
        let registered = match (id, registry.as_ref(), path) {
            (Some(id), Some(registry), _) => Some(
                registry.find_workspace_any(id).await.ok_or("Unknown workspaceId")?,
            ),
            (Some(_), None, _) => return Err("Cannot resolve workspaceId without a workspace registry".into()),
            (None, Some(registry), Some(path)) => registry.find_workspace_by_path(path).await,
            _ => None,
        };
        if registered.as_ref().is_some_and(|ws| ws.workspace_kind.eq_ignore_ascii_case("remote")) {
            return Err(Self::REMOTE.into());
        }

        let canonical_dir = |raw: &str| -> Result<PathBuf, String> {
            let dir = Path::new(raw);
            Self::check_path_form(dir)?;
            if !dir.is_absolute() {
                return Err("Workspace root must be an absolute directory".into());
            }
            let root = fs::canonicalize(dir)
                .ok()
                .filter(|path| path.is_dir())
                .ok_or("Workspace must resolve to an existing directory")?;
            Self::check_path_form(&root)?;
            Ok(root)
        };
        let supplied = path.map(canonical_dir).transpose()?;
        let registered = match (registered, registry, supplied.as_deref()) {
            (None, Some(registry), Some(dir)) => match dunce::simplified(dir).to_str() {
                Some(canonical) if Some(canonical) != path => {
                    registry.find_workspace_by_path(canonical).await
                }
                _ => None,
            },
            (entry, _, _) => entry,
        };
        let root = match registered {
            Some(ws) => {
                if ws.workspace_kind.eq_ignore_ascii_case("remote") {
                    return Err(Self::REMOTE.into());
                }
                let root = canonical_dir(&ws.root_path)?;
                if supplied.is_some_and(|path| path != root) {
                    return Err("workspacePath does not match the registered workspace".into());
                }
                root
            }
            None => supplied.ok_or("A workspacePath or registered workspaceId is required")?,
        };
        Ok(Self { root })
    }

    fn check_path_form(_path: &Path) -> Result<(), String> {
        #[cfg(windows)]
        {
            use std::path::{Component, Prefix};
            for component in _path.components() {
                match component {
                    // Only fully qualified local disk paths and ordinary relative
                    // paths have unambiguous meanings in this native-local API.
                    Component::Prefix(p) if !_path.is_absolute()
                        || !matches!(p.kind(), Prefix::Disk(_) | Prefix::VerbatimDisk(_)) =>
                    {
                        return Err("Expected a local disk path".into());
                    }
                    Component::RootDir if !_path.is_absolute() => {
                        return Err("Drive-relative or rooted tool path".into());
                    }
                    Component::Normal(name) => {
                        let name = name.to_string_lossy();
                        let stem = name.split('.').next().unwrap_or("").trim_end().to_ascii_uppercase();
                        let device = matches!(stem.as_str(), "CON" | "PRN" | "AUX" | "NUL" | "CONIN$" | "CONOUT$")
                            || stem.strip_prefix("COM").or_else(|| stem.strip_prefix("LPT"))
                                .is_some_and(|n| matches!(n, "1" | "2" | "3" | "4" | "5" | "6" | "7" | "8" | "9" | "¹" | "²" | "³"));
                        if device || name.ends_with(['.', ' '])
                            || name.contains([':', '<', '>', '"', '|', '?', '*', '/'])
                            || name.chars().any(|c| c.is_ascii_control())
                        {
                            return Err("Invalid Windows path component".into());
                        }
                    }
                    _ => {}
                }
            }
        }
        Ok(())
    }

    fn contained_path(&self, raw: &str, allow_new: bool) -> Result<PathBuf, String> {
        let raw = Path::new(raw);
        Self::check_path_form(raw)?;
        let candidate = self.root.join(raw);
        if !candidate.is_absolute() {
            return Err("Tool path must resolve from the workspace".into());
        }
        // Writes may name new descendants. Only peel genuinely absent normal
        // components: a dangling link or an unresolved '..' is not a new name.
        let mut existing = candidate.as_path();
        const UNRESOLVED: &str = "Cannot resolve tool path in the workspace";
        let resolved = loop {
            match fs::canonicalize(existing) {
                Ok(path) => break path,
                Err(err) if allow_new && err.kind() == std::io::ErrorKind::NotFound => {
                    let parent = existing.parent().ok_or(UNRESOLVED)?;
                    let name = existing.file_name().ok_or(UNRESOLVED)?;
                    if !fs::symlink_metadata(parent.join(name))
                        .is_err_and(|err| err.kind() == std::io::ErrorKind::NotFound)
                    {
                        return Err(UNRESOLVED.into());
                    }
                    existing = parent;
                }
                Err(_) => return Err(UNRESOLVED.into()),
            }
        };
        if !resolved.starts_with(&self.root) {
            return Err("Tool path is outside the workspace".into());
        }
        if existing == candidate.as_path() {
            return Ok(resolved);
        }
        if !resolved.is_dir() {
            return Err("Tool path parent is not a directory".into());
        }
        let suffix = candidate.strip_prefix(existing).map_err(|_| "Invalid tool path")?;
        if !suffix.components().all(|c| matches!(c, std::path::Component::Normal(_))) {
            return Err("Invalid new workspace path".into());
        }
        Ok(resolved.join(suffix))
    }

    fn operand(&self, tool_name: &str, input: &Value) -> Result<PathBuf, String> {
        let (fields, required): (&[&str], bool) = match tool_name {
            "Read" | "Edit" | "Write" | "Delete" | "FileStats" | "GetFileDiff" => (&["file_path", "path"], true),
            "Ls" => (&["path", "directory"], false),
            "Glob" | "Grep" => (&["path"], false),
            "ExecCommand" | "bash" | "Bash" => (&["workdir", "cwd"], false),
            _ => (&[], false),
        };
        let mut bound = None;
        let mut bind = |raw: &str| -> Result<(), String> {
            let path = self.contained_path(raw, tool_name == "Write")?;
            if bound.as_ref().is_some_and(|other| other != &path) {
                return Err("Conflicting tool path aliases".into());
            }
            if matches!(tool_name, "ExecCommand" | "bash" | "Bash") && !path.is_dir() {
                return Err("Command working directory must be a directory".into());
            }
            bound = Some(path);
            Ok(())
        };
        for &field in fields {
            if let Some(value) = input.get(field).filter(|v| !v.is_null()) {
                bind(compat_text(value)?)?;
            }
        }
        if tool_name == "Write" {
            if let Some(payload) = input.get("payload").filter(|v| !v.is_null()) {
                let path = payload.as_str()
                    .and_then(|text| text.lines().next())
                    .and_then(|line| line.strip_prefix("+++ "))
                    .map(str::trim)
                    .filter(|path| !path.is_empty())
                    .ok_or("Write payload must start with a target path")?;
                bind(path)?;
            }
        }
        if tool_name == flint_harness::tools::read_files::NAME {
            for path in flint_harness::tools::read_files::parse(input)? {
                self.contained_path(&path, false)?;
            }
        }
        if required && bound.is_none() {
            return Err("Missing 'file_path' parameter".into());
        }
        Ok(bound.unwrap_or_else(|| self.root.clone()))
    }
}

fn simple_glob_match(pattern: &str, candidate: &str) -> bool {
    let p: Vec<char> = pattern.chars().collect();
    let t: Vec<char> = candidate.chars().collect();
    fn rec(p: &[char], t: &[char]) -> bool {
        if p.is_empty() {
            return t.is_empty();
        }
        if p.len() >= 2 && p[0] == '*' && p[1] == '*' {
            let mut next_p = &p[2..];
            if next_p.first() == Some(&'/') {
                next_p = &next_p[1..];
            }
            for idx in 0..=t.len() {
                if rec(next_p, &t[idx..]) {
                    return true;
                }
            }
            return false;
        }
        match p[0] {
            '*' => {
                for idx in 0..=t.len() {
                    if rec(&p[1..], &t[idx..]) {
                        return true;
                    }
                    if idx < t.len() && t[idx] == '/' {
                        break;
                    }
                }
                false
            }
            '?' => !t.is_empty() && t[0] != '/' && rec(&p[1..], &t[1..]),
            ch => !t.is_empty() && t[0] == ch && rec(&p[1..], &t[1..]),
        }
    }
    rec(&p, &t)
}

fn execute_safe_builtin_tool(
    tool_name: &str,
    input: &Value,
    workspace: &CompatToolWorkspace,
) -> Result<Value, String> {
    const SAFE_SKIP_DIRS: &[&str] = &[".git", "node_modules", "target", "dist", "build"];
    const MAX_TRAVERSE_FILES: usize = 5_000;
    const MAX_GREP_FILE_BYTES: u64 = 1_048_576;

    let resolved = workspace.operand(tool_name, input)?;

    match tool_name {
        "Read" => {
            let content = fs::read_to_string(&resolved)
                .map_err(|err| format!("Failed to read '{}': {err}", resolved.display()))?;
            let lines: Vec<&str> = content.lines().collect();
            let offset = get_usize(input, &["offset"]).unwrap_or(1).saturating_sub(1);
            let limit = get_usize(input, &["limit"]).unwrap_or(lines.len());
            let slice: String = lines
                .iter()
                .skip(offset)
                .take(limit)
                .copied()
                .collect::<Vec<_>>()
                .join("\n");
            Ok(json!({
                "file_path": dunce::simplified(&resolved).to_string_lossy(),
                "content": slice,
                "total_lines": lines.len()
            }))
        }
        "Ls" => {
            let dir_path = resolved;
            let mut entries = Vec::new();
            let rd = fs::read_dir(&dir_path)
                .map_err(|err| format!("Failed to list '{}': {err}", dir_path.display()))?;
            for item in rd.flatten() {
                let name = item.file_name().to_string_lossy().into_owned();
                let is_dir = item.file_type().is_ok_and(|ft| ft.is_dir());
                entries.push(json!({ "name": name, "is_dir": is_dir }));
            }
            entries.sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
            Ok(json!({
                "path": dunce::simplified(&dir_path).to_string_lossy(),
                "entries": entries
            }))
        }
        "FileStats" => {
            let meta = fs::metadata(&resolved)
                .map_err(|err| format!("Failed to stat '{}': {err}", resolved.display()))?;
            Ok(json!({
                "path": dunce::simplified(&resolved).to_string_lossy(),
                "exists": true,
                "is_file": meta.is_file(),
                "is_dir": meta.is_dir(),
                "size_bytes": meta.len()
            }))
        }
        "Glob" => {
            let pattern = get_non_empty_str(input, &["pattern"])
                .ok_or_else(|| "Missing 'pattern' parameter".to_string())?
                .replace('\\', "/");
            let max_results = get_usize(input, &["max_results", "maxResults"])
                .unwrap_or(200)
                .clamp(1, 1000);
            let search_root = resolved;
            if !search_root.is_dir() {
                return Err(format!(
                    "Glob search root is not a directory: '{}'",
                    search_root.display()
                ));
            }
            let match_filename_only = !pattern.contains('/');
            let mut matches = Vec::new();
            let mut stack = vec![search_root.clone()];
            let mut visited = 0usize;
            let mut seen_dirs = BTreeSet::new();
            while let Some(dir) = stack.pop() {
                if matches.len() >= max_results || visited >= MAX_TRAVERSE_FILES {
                    break;
                }
                let Ok(dir) = fs::canonicalize(dir) else { continue };
                if !dir.starts_with(&search_root) || !seen_dirs.insert(dir.clone()) { continue; }
                let Ok(rd) = fs::read_dir(&dir) else {
                    continue;
                };
                for entry in rd.flatten() {
                    if matches.len() >= max_results || visited >= MAX_TRAVERSE_FILES {
                        break;
                    }
                    let Ok(ft) = entry.file_type() else {
                        continue;
                    };
                    if ft.is_symlink() {
                        continue;
                    }
                    let path = entry.path();
                    let name = entry.file_name().to_string_lossy().into_owned();
                    if ft.is_dir() {
                        if !SAFE_SKIP_DIRS.contains(&name.as_str()) {
                            stack.push(path);
                        }
                        continue;
                    }
                    if ft.is_file() {
                        visited += 1;
                        let rel = path
                            .strip_prefix(&search_root)
                            .unwrap_or(&path)
                            .to_string_lossy()
                            .replace('\\', "/");
                        let hit = if match_filename_only {
                            simple_glob_match(&pattern, &name) || simple_glob_match(&pattern, &rel)
                        } else {
                            simple_glob_match(&pattern, &rel)
                        };
                        if hit {
                            matches.push(rel);
                        }
                    }
                }
            }
            matches.sort();
            Ok(json!({
                "pattern": pattern,
                "matches": matches,
            }))
        }
        "Grep" => {
            let pattern = get_non_empty_str(input, &["pattern"])
                .ok_or_else(|| "Missing 'pattern' parameter".to_string())?;
            let max_matches = get_usize(input, &["max_matches", "maxMatches"])
                .unwrap_or(100)
                .clamp(1, 500);
            let search_root = resolved;
            if !search_root.exists() {
                return Err(format!(
                    "Grep search path does not exist: '{}'",
                    search_root.display()
                ));
            }
            let mut matches = Vec::new();
            let mut stack = if search_root.is_file() {
                Vec::new()
            } else {
                vec![search_root.clone()]
            };
            let mut candidate_files = if search_root.is_file() {
                vec![search_root.clone()]
            } else {
                Vec::new()
            };
            let mut seen_dirs = BTreeSet::new();
            while let Some(dir) = stack.pop() {
                if candidate_files.len() >= MAX_TRAVERSE_FILES {
                    break;
                }
                let Ok(dir) = fs::canonicalize(dir) else { continue };
                if !dir.starts_with(&search_root) || !seen_dirs.insert(dir.clone()) { continue; }
                let Ok(rd) = fs::read_dir(&dir) else {
                    continue;
                };
                for entry in rd.flatten() {
                    if candidate_files.len() >= MAX_TRAVERSE_FILES {
                        break;
                    }
                    let Ok(ft) = entry.file_type() else {
                        continue;
                    };
                    if ft.is_symlink() {
                        continue;
                    }
                    let name = entry.file_name().to_string_lossy().into_owned();
                    let path = entry.path();
                    if ft.is_dir() {
                        if !SAFE_SKIP_DIRS.contains(&name.as_str()) {
                            stack.push(path);
                        }
                    } else if ft.is_file() {
                        candidate_files.push(path);
                    }
                }
            }
            'files: for path in candidate_files {
                let Ok(path) = fs::canonicalize(path) else { continue };
                if !path.starts_with(&workspace.root) { continue; }
                let Ok(meta) = fs::metadata(&path) else {
                    continue;
                };
                if meta.len() > MAX_GREP_FILE_BYTES {
                    continue;
                }
                let Ok(content) = fs::read_to_string(&path) else {
                    continue;
                };
                let rel = path
                    .strip_prefix(&workspace.root)
                    .unwrap_or(&path)
                    .to_string_lossy()
                    .replace('\\', "/");
                for (idx, line) in content.lines().enumerate() {
                    if line.contains(pattern) {
                        matches.push(json!({
                            "path": rel,
                            "line": idx + 1,
                            "content": line.chars().take(250).collect::<String>(),
                        }));
                        if matches.len() >= max_matches {
                            break 'files;
                        }
                    }
                }
            }
            Ok(json!({
                "pattern": pattern,
                "matches": matches,
            }))
        }
        _ => Err(format!(
            "Tool '{tool_name}' is not supported in direct RPC fallback execution"
        )),
    }
}

fn register_queue_and_tools_commands(router: &mut DaemonRouter, store: Arc<ChatAiStore>) {
    // 1. manage_dialog_queue
    {
        let store = Arc::clone(&store);
        router.register("manage_dialog_queue", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let session_id = get_non_empty_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?
                    .to_string();
                let action = get_non_empty_str(req, &["action"]).unwrap_or("list");

                if store.is_acp_session(&session_id, req).await {
                    return Err(format!(
                        "ACP session '{session_id}' cannot use built-in dialog queue ('manage_dialog_queue'); use ACP dialog turn commands instead"
                    ));
                }

                if matches!(action, "submit" | "promote") {
                    crate::kernel::require_native_local_scope(req)?;
                    if let Some(message) = req.get("message") {
                        crate::kernel::require_native_local_scope(message)?;
                    }
                }

                let mut guard = store.state.lock().await;
                let queue = guard.dialog_queues.get_or_insert_with_prefer_evict(
                    session_id.clone(),
                    SessionDialogQueueState::new,
                    |q| q.items.is_empty(),
                );

                let (snapshot, mutated) = match action {
                    "list" => (
                        queue.snapshot(
                            &session_id,
                            None,
                            store.active_kernel_turn_id(&session_id),
                        ),
                        false,
                    ),
                    "get" => {
                        let turn_id = get_non_empty_str(req, &["turnId", "turn_id"])
                            .ok_or_else(|| "Missing 'turnId' parameter".to_string())?;
                        let receipt = queue
                            .items
                            .iter()
                            .find(|item| item.turn_id == turn_id)
                            .or_else(|| queue.history_receipts.get(&turn_id.to_string()))
                            .cloned();
                        (
                            queue.snapshot(
                                &session_id,
                                receipt,
                                store.active_kernel_turn_id(&session_id),
                            ),
                            false,
                        )
                    }
                    "submit" => {
                        let message = req
                            .get("message")
                            .filter(|v| v.is_object())
                            .ok_or_else(|| "Missing 'message' object for submit".to_string())?;
                        let turn_id = get_non_empty_str(message, &["turnId", "turn_id"])
                            .map(ToOwned::to_owned)
                            .unwrap_or_else(|| Uuid::new_v4().to_string());
                        if let Some(existing) = queue
                            .items
                            .iter()
                            .find(|item| item.turn_id == turn_id)
                            .or_else(|| queue.history_receipts.get(&turn_id))
                            .cloned()
                        {
                            (
                                queue.snapshot(
                                    &session_id,
                                    Some(existing),
                                    store.active_kernel_turn_id(&session_id),
                                ),
                                false,
                            )
                        } else {
                            if queue.items.len() >= DIALOG_QUEUE_CAPACITY {
                                return Err("Dialog queue is at capacity".to_string());
                            }
                            let content = get_str(message, &["content"]).unwrap_or("");
                            let raw_display = get_non_empty_str(
                                message,
                                &["displayContent", "display_content"],
                            )
                            .unwrap_or(content);
                            let preview_truncated = raw_display.chars().count() > 240;
                            let display_content: String = raw_display.chars().take(240).collect();
                            let attachment_count = message
                                .get("attachments")
                                .and_then(Value::as_array)
                                .map_or(0, Vec::len);
                            let agent_type = get_non_empty_str(
                                message,
                                &["agentType", "agent_type"],
                            )
                            .unwrap_or("Standard")
                            .to_string();
                            let origin = get_non_empty_str(message, &["origin"])
                                .or_else(|| {
                                    message
                                        .get("metadata")
                                        .and_then(|m| get_non_empty_str(m, &["origin"]))
                                })
                                .map(ToOwned::to_owned);
                            let images = crate::kernel::extract_image_parts(message);
                            let exec_payload = Arc::new(DialogQueueExecutionPayload {
                                turn_id: Some(turn_id.clone()),
                                content: content.to_string(),
                                original_user_input: Some(raw_display.to_string()),
                                images,
                                user_message_metadata: message
                                    .get("metadata")
                                    .or_else(|| message.get("userMessageMetadata"))
                                    .cloned(),
                                workspace_id: get_non_empty_str(
                                    req,
                                    &["workspaceId", "workspace_id"],
                                )
                                .or_else(|| {
                                    get_non_empty_str(message, &["workspaceId", "workspace_id"])
                                })
                                .map(ToOwned::to_owned),
                                workspace_path: get_non_empty_str(
                                    req,
                                    &[
                                        "workspacePath",
                                        "workspace_path",
                                        "projectWorkspacePath",
                                        "project_workspace_path",
                                    ],
                                )
                                .or_else(|| {
                                    get_non_empty_str(
                                        message,
                                        &[
                                            "workspacePath",
                                            "workspace_path",
                                            "projectWorkspacePath",
                                            "project_workspace_path",
                                        ],
                                    )
                                })
                                .map(ToOwned::to_owned),
                                remote_connection_id: get_non_empty_str(
                                    req,
                                    &["remoteConnectionId", "remote_connection_id"],
                                )
                                .map(ToOwned::to_owned),
                                model_id: get_non_empty_str(
                                    message,
                                    &["modelId", "model_id", "modelName", "model_name"],
                                )
                                .map(ToOwned::to_owned),
                            });

                            let mut item = DialogQueueItemRecord {
                                turn_id: turn_id.clone(),
                                display_content,
                                preview_truncated,
                                attachment_count,
                                agent_type: agent_type.clone(),
                                created_at_ms: now_unix_ms(),
                                status: "queued".to_string(),
                                reason: None,
                                target_turn_id: None,
                                steering_id: None,
                                origin,
                                payload: Some(exec_payload.clone()),
                            };
                            let should_start_immediately = store
                                .get_kernel_manager()
                                .is_some_and(|km| {
                                    queue.items.is_empty() && !km.is_session_busy(&session_id)
                                });
                            if should_start_immediately {
                                let km = store.get_kernel_manager().expect("checked kernel manager");
                                queue.revision = queue.revision.saturating_add(1);
                                queue.active_turn_id = Some(turn_id.clone());
                                drop(guard);
                                store.ensure_queue_drain_watcher(events.clone());
                                match store
                                    .dispatch_kernel_turn(
                                        &km,
                                        &session_id,
                                        &agent_type,
                                        &exec_payload,
                                        &events,
                                    )
                                    .await
                                {
                                    Ok(()) => {
                                        item.status = "started".to_string();
                                        let mut guard2 = store.state.lock().await;
                                        let q2 = guard2.dialog_queues.get_or_insert_with(
                                            session_id.clone(),
                                            SessionDialogQueueState::new,
                                        );
                                        q2.record_receipt(item.clone());
                                        let snapshot = q2.snapshot(
                                            &session_id,
                                            Some(item),
                                            store.active_kernel_turn_id(&session_id),
                                        );
                                        drop(guard2);
                                        events.emit("agentic://dialog-queue-updated", snapshot.clone());
                                        return Ok(snapshot);
                                    }
                                    Err(err) => {
                                        let mut guard2 = store.state.lock().await;
                                        let q2 = guard2.dialog_queues.get_or_insert_with(
                                            session_id.clone(),
                                            SessionDialogQueueState::new,
                                        );
                                        if q2.active_turn_id.as_deref() == Some(turn_id.as_str()) {
                                            q2.active_turn_id = None;
                                        }
                                        return Err(err);
                                    }
                                }
                            } else {
                                queue.revision = queue.revision.saturating_add(1);
                                queue.items.push(item.clone());
                                queue.record_receipt(item.clone());
                                if store.get_kernel_manager().is_some() {
                                    store.ensure_queue_drain_watcher(events.clone());
                                }
                                (
                                    queue.snapshot(
                                        &session_id,
                                        Some(item),
                                        store.active_kernel_turn_id(&session_id),
                                    ),
                                    true,
                                )
                            }
                        }
                    }
                    "reorder" => {
                        let turn_id = get_non_empty_str(req, &["turnId", "turn_id"])
                            .ok_or_else(|| "Missing 'turnId' parameter".to_string())?;
                        let before_turn_id =
                            get_non_empty_str(req, &["beforeTurnId", "before_turn_id"]);
                        if let Some(expected_rev) =
                            get_u64(req, &["expectedRevision", "expected_revision"])
                        {
                            if expected_rev != queue.revision {
                                return Err(format!(
                                    "Dialog queue revision conflict: expected {expected_rev}, current {}",
                                    queue.revision
                                ));
                            }
                        }
                        let Some(pos) = queue.items.iter().position(|i| i.turn_id == turn_id)
                        else {
                            return Err(format!("Queued turn not found: '{turn_id}'"));
                        };
                        let item = queue.items.remove(pos);
                        if let Some(before_id) = before_turn_id {
                            if let Some(target_pos) =
                                queue.items.iter().position(|i| i.turn_id == before_id)
                            {
                                queue.items.insert(target_pos, item.clone());
                            } else {
                                queue.items.push(item.clone());
                            }
                        } else {
                            queue.items.push(item.clone());
                        }
                        queue.revision = queue.revision.saturating_add(1);
                        (
                            queue.snapshot(
                                &session_id,
                                Some(item),
                                store.active_kernel_turn_id(&session_id),
                            ),
                            true,
                        )
                    }
                    "cancel" => {
                        let turn_id = get_non_empty_str(req, &["turnId", "turn_id"])
                            .ok_or_else(|| "Missing 'turnId' parameter".to_string())?;
                        if let Some(pos) = queue.items.iter().position(|i| i.turn_id == turn_id) {
                            let mut item = queue.items.remove(pos);
                            item.status = "cancelled".to_string();
                            queue.revision = queue.revision.saturating_add(1);
                            queue.record_receipt(item.clone());
                            (
                                queue.snapshot(
                                    &session_id,
                                    Some(item),
                                    store.active_kernel_turn_id(&session_id),
                                ),
                                true,
                            )
                        } else {
                            let receipt = queue.history_receipts.get(&turn_id.to_string()).cloned();
                            (
                                queue.snapshot(
                                    &session_id,
                                    receipt,
                                    store.active_kernel_turn_id(&session_id),
                                ),
                                false,
                            )
                        }
                    }
                    "promote" => {
                        let turn_id = get_non_empty_str(req, &["turnId", "turn_id"])
                            .ok_or_else(|| "Missing 'turnId' parameter".to_string())?;
                        if let Some(pos) = queue.items.iter().position(|i| i.turn_id == turn_id) {
                            let mut item = queue.items.remove(pos);
                            let interrupt_active =
                                get_bool(req, &["interruptActive", "interrupt_active"])
                                    .unwrap_or(false);
                            if let Some(km) = store.get_kernel_manager() {
                                let payload = item.payload.clone();
                                if interrupt_active {
                                    if km.is_session_busy(&session_id) {
                                        // Place at the head of the queue so the drain watcher dispatches it next,
                                        // then cancel the currently active turn.
                                        queue.items.insert(0, item.clone());
                                        queue.revision = queue.revision.saturating_add(1);
                                        let snapshot = queue.snapshot(
                                            &session_id,
                                            Some(item),
                                            store.active_kernel_turn_id(&session_id),
                                        );
                                        drop(guard);
                                        store.ensure_queue_drain_watcher(events.clone());
                                        let _ = km.cancel_turn(&session_id);
                                        events.emit("agentic://dialog-queue-updated", snapshot.clone());
                                        return Ok(snapshot);
                                    } else if let Some(exec_payload) = payload {
                                        queue.revision = queue.revision.saturating_add(1);
                                        queue.active_turn_id = Some(item.turn_id.clone());
                                        drop(guard);
                                        store.ensure_queue_drain_watcher(events.clone());
                                        if let Err(dispatch_err) = store
                                            .dispatch_kernel_turn(
                                                &km,
                                                &session_id,
                                                &item.agent_type,
                                                &exec_payload,
                                                &events,
                                            )
                                            .await
                                        {
                                            // Restore the promoted item at the head of the queue so
                                            // dispatch failure never silently evaporates user input.
                                            let mut guard_restore = store.state.lock().await;
                                            let q_restore = guard_restore.dialog_queues.get_or_insert_with(
                                                session_id.clone(),
                                                SessionDialogQueueState::new,
                                            );
                                            if q_restore.active_turn_id.as_deref() == Some(item.turn_id.as_str()) {
                                                q_restore.active_turn_id = None;
                                            }
                                            q_restore.items.insert(0, item.clone());
                                            q_restore.revision = q_restore.revision.saturating_add(1);
                                            let restored_snapshot = q_restore.snapshot(
                                                &session_id,
                                                Some(item),
                                                store.active_kernel_turn_id(&session_id),
                                            );
                                            drop(guard_restore);
                                            events.emit("agentic://dialog-queue-updated", restored_snapshot);
                                            return Err(dispatch_err);
                                        }
                                        item.status = "started".to_string();
                                        let mut guard2 = store.state.lock().await;
                                        let q2 = guard2.dialog_queues.get_or_insert_with(
                                            session_id.clone(),
                                            SessionDialogQueueState::new,
                                        );
                                        q2.record_receipt(item.clone());
                                        let snapshot = q2.snapshot(
                                            &session_id,
                                            Some(item),
                                            store.active_kernel_turn_id(&session_id),
                                        );
                                        drop(guard2);
                                        events.emit("agentic://dialog-queue-updated", snapshot.clone());
                                        return Ok(snapshot);
                                    }
                                } else if km.is_session_busy(&session_id) {
                                    if let Some(exec_payload) = payload {
                                        let exec_payload = Arc::unwrap_or_clone(exec_payload);
                                        let steering_id = km.steer_turn(
                                            &session_id,
                                            exec_payload.content,
                                            exec_payload.images,
                                        )?;
                                        item.status = "steered".to_string();
                                        item.steering_id = Some(steering_id);
                                        item.target_turn_id = get_non_empty_str(
                                            req,
                                            &["expectedActiveTurnId", "expected_active_turn_id"],
                                        )
                                        .map(ToOwned::to_owned)
                                        .or_else(|| km.active_turn_id(&session_id))
                                        .or_else(|| queue.active_turn_id.clone());
                                        queue.revision = queue.revision.saturating_add(1);
                                        queue.record_receipt(item.clone());
                                        let snapshot = queue.snapshot(
                                            &session_id,
                                            Some(item),
                                            store.active_kernel_turn_id(&session_id),
                                        );
                                        drop(guard);
                                        events.emit("agentic://dialog-queue-updated", snapshot.clone());
                                        return Ok(snapshot);
                                    }
                                } else if let Some(exec_payload) = payload {
                                    queue.revision = queue.revision.saturating_add(1);
                                    queue.active_turn_id = Some(item.turn_id.clone());
                                    drop(guard);
                                    store.ensure_queue_drain_watcher(events.clone());
                                    store
                                        .dispatch_kernel_turn(
                                            &km,
                                            &session_id,
                                            &item.agent_type,
                                            &exec_payload,
                                            &events,
                                        )
                                        .await?;
                                    item.status = "started".to_string();
                                    let mut guard2 = store.state.lock().await;
                                    let q2 = guard2.dialog_queues.get_or_insert_with(
                                        session_id.clone(),
                                        SessionDialogQueueState::new,
                                    );
                                    q2.record_receipt(item.clone());
                                    let snapshot = q2.snapshot(
                                        &session_id,
                                        Some(item),
                                        store.active_kernel_turn_id(&session_id),
                                    );
                                    drop(guard2);
                                    events.emit("agentic://dialog-queue-updated", snapshot.clone());
                                    return Ok(snapshot);
                                }
                            }
                            item.status = if interrupt_active {
                                "started".to_string()
                            } else {
                                "steered".to_string()
                            };
                            item.steering_id = Some(format!("steer-{}", Uuid::new_v4().simple()));
                            item.target_turn_id = get_non_empty_str(
                                req,
                                &["expectedActiveTurnId", "expected_active_turn_id"],
                            )
                            .map(ToOwned::to_owned)
                            .or_else(|| store.active_kernel_turn_id(&session_id))
                            .or_else(|| queue.active_turn_id.clone());
                            queue.revision = queue.revision.saturating_add(1);
                            queue.record_receipt(item.clone());
                            (
                                queue.snapshot(
                                    &session_id,
                                    Some(item),
                                    store.active_kernel_turn_id(&session_id),
                                ),
                                true,
                            )
                        } else {
                            let receipt = queue.history_receipts.get(&turn_id.to_string()).cloned();
                            (
                                queue.snapshot(
                                    &session_id,
                                    receipt,
                                    store.active_kernel_turn_id(&session_id),
                                ),
                                false,
                            )
                        }
                    }
                    other => return Err(format!("Unsupported dialog queue action: '{other}'")),
                };

                drop(guard);
                if mutated {
                    events.emit("agentic://dialog-queue-updated", snapshot.clone());
                }
                Ok(snapshot)
            }
        });
    }

    // 2. control_deep_review_queue
    {
        let store = Arc::clone(&store);
        router.register("control_deep_review_queue", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let session_id = get_non_empty_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?
                    .to_string();
                let dialog_turn_id = get_non_empty_str(req, &["dialogTurnId", "dialog_turn_id"])
                    .unwrap_or("")
                    .to_string();
                let tool_id = get_non_empty_str(req, &["toolId", "tool_id"])
                    .ok_or_else(|| "Missing 'toolId' parameter".to_string())?
                    .to_string();
                let action = get_non_empty_str(req, &["action"])
                    .ok_or_else(|| "Missing 'action' parameter".to_string())?;
                let status = match action {
                    "pause" => "paused_by_user",
                    "continue" => "running",
                    "cancel" | "skip_optional" => "capacity_skipped",
                    other => {
                        return Err(format!("Unsupported deep review queue action: '{other}'"))
                    }
                };
                let queue_state = json!({
                    "toolId": tool_id,
                    "subagentType": "ReviewWorker",
                    "status": status,
                    "queuedReviewerCount": 0,
                    "activeReviewerCount": if status == "running" { 1 } else { 0 }
                });
                let key = format!("{session_id}:{tool_id}");
                store
                    .state
                    .lock()
                    .await
                    .deep_review_queues
                    .insert(key, queue_state.clone());
                events.emit(
                    "agentic://deep-review-queue-state-changed",
                    json!({
                        "sessionId": session_id,
                        "turnId": dialog_turn_id,
                        "queueState": queue_state
                    }),
                );
                Ok(Value::Null)
            }
        });
    }

    // 3. list_background_command_activities
    {
        let store = Arc::clone(&store);
        router.register("list_background_command_activities", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let filter_session =
                    get_non_empty_str(req, &["agentSessionId", "agent_session_id"]);
                let guard = store.state.lock().await;
                let mut activities: Vec<_> = guard
                    .background_commands
                    .values()
                    .filter(|act| {
                        filter_session
                            .is_none_or(|sid| act.agent_session_id.as_deref() == Some(sid))
                    })
                    .collect();
                activities.sort_by_key(|a| a.started_at);
                Ok(json!({ "activities": activities }))
            }
        });
    }

    // 4. control_background_command
    {
        let store = Arc::clone(&store);
        router.register("control_background_command", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let exec_session_id = get_u64(req, &["execSessionId", "exec_session_id"])
                    .ok_or_else(|| "Missing 'execSessionId' parameter".to_string())?;
                let action = get_non_empty_str(req, &["action"]).unwrap_or("interrupt");
                let next_status = match action {
                    "interrupt" => "interrupted",
                    "kill" => "killed",
                    other => {
                        return Err(format!("Unsupported background command action: '{other}'"))
                    }
                };
                let updated = {
                    let mut guard = store.state.lock().await;
                    if let Some(record) = guard.background_commands.get_mut(&exec_session_id) {
                        record.status = next_status.to_string();
                        record.ended_at = Some(now_unix_secs());
                        let updated = record.clone();
                        trim_finished_commands(&mut guard.background_commands);
                        Some(updated)
                    } else {
                        None
                    }
                };
                if let Some(record) = updated {
                    emit_background_command_lifecycle(&events, &record);
                }
                Ok(Value::Null)
            }
        });
    }

    // 5. send_background_command_input
    {
        let store = Arc::clone(&store);
        router.register("send_background_command_input", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let exec_session_id = get_u64(req, &["execSessionId", "exec_session_id"])
                    .ok_or_else(|| "Missing 'execSessionId' parameter".to_string())?;
                let chars = get_str(req, &["chars"]).unwrap_or("");
                let append_enter = get_bool(req, &["appendEnter", "append_enter"]).unwrap_or(false);
                let updated = {
                    let mut guard = store.state.lock().await;
                    if let Some(record) = guard.background_commands.get_mut(&exec_session_id) {
                        let mut payload = chars.to_string();
                        if append_enter {
                            payload.push('\n');
                        }
                        if !payload.is_empty() {
                            record.retained_bytes += payload.len();
                            record.chunks.push_back(payload);
                            record.trim_output();
                        }
                        Some(record.clone())
                    } else {
                        None
                    }
                };
                if let Some(record) = updated {
                    emit_background_command_lifecycle(&events, &record);
                }
                Ok(Value::Null)
            }
        });
    }

    // 6. read_background_command_output
    {
        let store = Arc::clone(&store);
        router.register("read_background_command_output", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let exec_session_id = get_u64(req, &["execSessionId", "exec_session_id"])
                    .ok_or_else(|| "Missing 'execSessionId' parameter".to_string())?;
                let remote = get_bool(req, &["remote"]).unwrap_or(false);
                let cursor = get_usize(req, &["cursor"]).unwrap_or(0);
                let guard = store.state.lock().await;
                if let Some(record) = guard.background_commands.get(&exec_session_id) {
                    return Ok(record.output_since(cursor));
                }
                let now_secs = now_unix_secs();
                let fallback_meta = BackgroundCommandActivityRecord {
                    agent_session_id: None,
                    exec_session_id,
                    command: String::new(),
                    workdir: None,
                    remote,
                    tty: false,
                    terminal_size: None,
                    status: "pruned".to_string(),
                    exit_code: None,
                    started_at: now_secs,
                    ended_at: Some(now_secs),
                    retained_bytes: 0,
                    retained_limit_bytes: DEFAULT_RETAINED_LIMIT_BYTES,
                    truncated_from_start: false,
                    chunks: VecDeque::new(),
                    first_chunk: 0,
                    partial_first_chunk: false,
                };
                Ok(json!({
                    "metadata": fallback_meta,
                    "cursor": 0,
                    "reset": true,
                    "snapshot": "",
                    "chunks": []
                }))
            }
        });
    }

    // 7. get_default_review_team_definition
    router.register("get_default_review_team_definition", |_params, _events| async move {
        Ok(build_default_review_team_definition())
    });

    // Domain 3B: Tools & User Question Interaction (8 commands)
    router.register("get_all_tools_info", |_params, _events| async move {
        let infos: Vec<Value> = all_builtin_tool_entries()
            .into_iter()
            .map(builtin_tool_info_value)
            .collect();
        Ok(Value::Array(infos))
    });

    {
        let store = Arc::clone(&store);
        router.register("get_chat_mcp_catalog", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                if get_str(req, &["workspaceKind", "workspace_kind"]) == Some("remote") {
                    return Err("MCP chat discovery is unsupported for remote workspaces".to_string());
                }
                let ext = store
                    .extensions_store
                    .lock()
                    .ok()
                    .and_then(|guard| guard.clone());
                let tools = match ext {
                    Some(ext) => ext.collect_chat_mcp_catalog().await,
                    None => Vec::new(),
                };
                Ok(json!({
                    "tools": tools,
                    "modeRestricted": false
                }))
            }
        });
    }

    router.register("get_readonly_tools_info", |_params, _events| async move {
        let infos: Vec<Value> = all_builtin_tool_entries()
            .into_iter()
            .filter(|entry| entry.is_readonly)
            .map(builtin_tool_info_value)
            .collect();
        Ok(Value::Array(infos))
    });

    router.register("get_tool_info", |params, _events| async move {
        let req = unwrap_request(&params);
        let tool_name = get_non_empty_str(req, &["toolName", "tool_name"])
            .ok_or_else(|| "Missing 'toolName' parameter".to_string())?;
        let found = all_builtin_tool_entries()
            .into_iter()
            .find(|entry| entry.name == tool_name)
            .map(builtin_tool_info_value);
        Ok(found.unwrap_or(Value::Null))
    });

    let sessions = Arc::clone(&store.sessions_store);
    router.register("validate_tool_input", move |params, _events| {
        let sessions = Arc::clone(&sessions);
        async move {
            let req = unwrap_request(&params);
            let (tool_name, input) = compat_tool_input(req)?;
            let workspace = CompatToolWorkspace::resolve(&sessions, req).await?;
            if !input.is_object() {
                return Ok(json!({
                    "tool_name": tool_name,
                    "valid": false,
                    "message": "Tool input must be a JSON object",
                    "error_code": 400,
                    "meta": Value::Null
                }));
            }
            workspace.operand(tool_name, input)?;
            Ok(json!({
                "tool_name": tool_name,
                "valid": true,
                "message": Value::Null,
                "error_code": Value::Null,
                "meta": Value::Null
            }))
        }
    });

    {
        let store = Arc::clone(&store);
        router.register("execute_tool", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let started = Instant::now();
                let req = unwrap_request(&params);
                let (tool_name, input) = compat_tool_input(req)?;
                let workspace = CompatToolWorkspace::resolve(&store.sessions_store, req).await?;
                if !input.is_object() {
                    return Ok(json!({
                        "tool_name": tool_name,
                        "success": false,
                        "result": Value::Null,
                        "error": Value::Null,
                        "validation_error": "Tool input must be a JSON object",
                        "duration_ms": started.elapsed().as_millis() as u64
                    }));
                }
                {
                    let mut guard = store.state.lock().await;
                    guard.tools_executed = guard.tools_executed.saturating_add(1);
                }
                let tool_name_owned = tool_name.to_string();
                let input_owned = input.clone();
                let exec_res = tokio::task::spawn_blocking(move || {
                    execute_safe_builtin_tool(&tool_name_owned, &input_owned, &workspace)
                })
                .await
                .map_err(|err| format!("Failed to join tool execution task: {err}"))?;
                match exec_res {
                    Ok(result) => Ok(json!({
                        "tool_name": tool_name,
                        "success": true,
                        "result": result,
                        "error": Value::Null,
                        "validation_error": Value::Null,
                        "duration_ms": started.elapsed().as_millis() as u64
                    })),
                    Err(err) => Ok(json!({
                        "tool_name": tool_name,
                        "success": false,
                        "result": Value::Null,
                        "error": err,
                        "validation_error": Value::Null,
                        "duration_ms": started.elapsed().as_millis() as u64
                    })),
                }
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("cancel_tool", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let tool_use_id = get_non_empty_str(
                    req,
                    &["toolUseId", "tool_use_id", "toolId", "tool_id", "callId"],
                )
                .ok_or_else(|| "Missing 'toolUseId' parameter".to_string())?
                .to_string();
                if let Some(km) = store.get_kernel_manager() {
                    // If the tool is currently awaiting permission approval, reject it cleanly.
                    if km.permission_broker().resolve(
                        &tool_use_id,
                        false,
                        Some("Cancelled by user".to_string()),
                    ) {
                        return Ok(Value::Null);
                    }
                    return Err(format!(
                        "Cannot cancel running tool '{tool_use_id}' individually in the Electron daemon runtime; cancel the active dialog turn instead"
                    ));
                }
                store.state.lock().await.cancelled_tools.insert(tool_use_id);
                Ok(Value::Null)
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("start_user_question_interaction", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let session_id = get_non_empty_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?;
                let tool_id = get_non_empty_str(req, &["toolId", "tool_id"])
                    .ok_or_else(|| "Missing 'toolId' parameter".to_string())?;
                let key = format!("{session_id}:{tool_id}");
                store
                    .state
                    .lock()
                    .await
                    .started_user_questions
                    .insert(key, now_unix_ms());
                let _ = openbitfun_core::service::host_bridges::user_input_manager::get_user_input_manager()
                    .start_interaction(session_id, tool_id);
                Ok(Value::Null)
            }
        });
    }
}

// ============================================================================
// Domain 3C: Session Context, Control Conversation, Voice, Goals, View, Memory (20)
// ============================================================================

const SESSION_TURN_CATALOG_PREVIEW_CHAR_LIMIT: usize = 320;

fn turn_catalog_entry(ordinal: usize, turn: &DialogTurnData) -> Value {
    let mut chars = turn.user_message.content.trim().chars();
    let preview: String = chars
        .by_ref()
        .take(SESSION_TURN_CATALOG_PREVIEW_CHAR_LIMIT)
        .collect();
    let preview_truncated = chars.next().is_some();
    json!({
        "ordinal": ordinal,
        "storageTurnIndex": turn.turn_index,
        "turnId": turn.turn_id,
        "preview": preview,
        "previewTruncated": preview_truncated,
        "timestamp": turn.timestamp,
        "status": turn.status
    })
}

fn turn_catalog_revision(session_id: &str, entries: &[Value]) -> String {
    fnv1a_64_hex(&format!(
        "{session_id}:{}:{}",
        entries.len(),
        entries
            .last()
            .and_then(|t| t["turnId"].as_str())
            .unwrap_or("")
    ))
}

pub(crate) fn build_turn_catalog<'a>(
    session_id: &str,
    turns: impl IntoIterator<Item = &'a DialogTurnData>,
) -> Value {
    let entries: Vec<_> = turns
        .into_iter()
        .enumerate()
        .map(|(i, t)| turn_catalog_entry(i, t))
        .collect();
    json!({
        "schemaVersion": 1,
        "sessionId": session_id,
        "revision": turn_catalog_revision(session_id, &entries),
        "totalTurnCount": entries.len(),
        "complete": true,
        "entries": entries
    })
}

fn build_session_info_value(meta: &SessionMetadata, total_turn_count: usize) -> Value {
    let reasoning_preset = meta
        .custom_metadata
        .as_ref()
        .and_then(|v| {
            v.get("reasoningPreset")
                .or_else(|| v.get("reasoning_preset"))
        })
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());
    json!({
        "sessionId": meta.session_id,
        "sessionName": meta.session_name,
        "agentType": meta.agent_type,
        "modelName": (!meta.model_name.trim().is_empty()).then_some(meta.model_name.as_str()),
        "reasoningPreset": reasoning_preset,
        "lastUserDialogAgentType": meta.last_user_dialog_agent_type,
        "lastSubmittedAgentType": meta.last_submitted_agent_type,
        "state": "Idle",
        "turnCount": total_turn_count.max(meta.turn_count),
        "createdAt": meta.created_at / 1000
    })
}

fn project_turn_trajectory_nodes(
    turn: &DialogTurnData,
    ordinal: usize,
    query_lower: &str,
) -> Vec<Value> {
    let contains = |text: &str| !query_lower.is_empty() && text.to_ascii_lowercase().contains(query_lower);
    let preview = |text: &str| -> String { text.chars().take(160).collect() };
    let mut nodes = Vec::new();
    let user_matched = contains(&turn.user_message.content);
    nodes.push(json!({
        "id": turn.user_message.id,
        "turnId": turn.turn_id,
        "turnOrdinal": ordinal,
        "kind": "user",
        "roundId": Value::Null,
        "focusItemId": Value::Null,
        "label": "",
        "preview": preview(&turn.user_message.content),
        "status": "completed",
        "timestamp": turn.user_message.timestamp,
        "durationMs": Value::Null,
        "matched": user_matched,
        "matchField": if user_matched { Value::String("content".to_string()) } else { Value::Null }
    }));

    for round in &turn.model_rounds {
        let label = round
            .effective_model_name
            .as_deref()
            .unwrap_or("")
            .to_string();
        let hit_text = round
            .text_items
            .iter()
            .find(|t| contains(&t.content))
            .map(|t| (t.id.as_str(), t.content.as_str()))
            .or_else(|| {
                round
                    .thinking_items
                    .iter()
                    .find(|t| contains(&t.content))
                    .map(|t| (t.id.as_str(), t.content.as_str()))
            });
        let preferred_text = round
            .text_items
            .iter()
            .find(|t| !t.content.trim().is_empty())
            .map(|t| (t.id.as_str(), t.content.as_str()))
            .or_else(|| {
                round
                    .thinking_items
                    .first()
                    .map(|t| (t.id.as_str(), t.content.as_str()))
            });
        let chosen = hit_text.or(preferred_text);
        let model_matched = hit_text.is_some() || contains(&label);
        nodes.push(json!({
            "id": round.id,
            "turnId": turn.turn_id,
            "turnOrdinal": ordinal,
            "kind": "model",
            "roundId": round.id,
            "focusItemId": chosen.map(|(id, _)| id),
            "label": label,
            "preview": chosen.map_or_else(String::new, |(_, content)| preview(content)),
            "status": round.status,
            "timestamp": round.start_time,
            "durationMs": round.duration_ms,
            "matched": model_matched,
            "matchField": if hit_text.is_some() { Value::String("content".to_string()) } else { Value::Null }
        }));

        for tool in &round.tool_items {
            let input_str = tool.tool_call.input.to_string();
            let result_str = tool
                .tool_result
                .as_ref()
                .map(|r| {
                    format!(
                        "{} {} {}",
                        r.result,
                        r.result_for_assistant.as_deref().unwrap_or(""),
                        r.error.as_deref().unwrap_or("")
                    )
                })
                .unwrap_or_default();
            let match_field = if contains(&tool.tool_name) {
                Some("name")
            } else if contains(&input_str) {
                Some("parameters")
            } else if contains(&result_str) {
                Some("result")
            } else {
                None
            };
            nodes.push(json!({
                "id": tool.id,
                "turnId": turn.turn_id,
                "turnOrdinal": ordinal,
                "kind": "tool",
                "roundId": round.id,
                "focusItemId": tool.id,
                "label": tool.tool_name,
                "preview": "",
                "status": tool.status.as_deref().unwrap_or("completed"),
                "timestamp": tool.start_time,
                "durationMs": tool.duration_ms.or_else(|| tool.tool_result.as_ref().and_then(|r| r.duration_ms)),
                "matched": match_field.is_some(),
                "matchField": match_field
            }));
        }
    }
    nodes
}

fn register_session_lifecycle_commands(router: &mut DaemonRouter, store: Arc<ChatAiStore>) {
    // 1. reload_session_context
    {
        let store = Arc::clone(&store);
        router.register("reload_session_context", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let session_id = get_non_empty_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?
                    .to_string();
                let target = get_non_empty_str(req, &["target"]).unwrap_or("all");
                let _ = store.config_store.reload().await;
                events.emit(
                    "agentic://session-context-reloaded",
                    json!({
                        "sessionId": session_id,
                        "target": target
                    }),
                );
                Ok(Value::Null)
            }
        });
    }

    // 2. ensure_control_conversation
    {
        let store = Arc::clone(&store);
        router.register("ensure_control_conversation", move |_params, _events| {
            let store = Arc::clone(&store);
            async move {
                let workspace_dir = store.base_dir.join("control-conversation");
                let _ = tokio::task::spawn_blocking({
                    let workspace_dir = workspace_dir.clone();
                    move || fs::create_dir_all(&workspace_dir)
                })
                .await;
                let mut guard = store.state.lock().await;
                let (record, created_new) = if let Some(existing) = guard.control_conversation.clone() {
                    (existing, false)
                } else {
                    let created = ControlConversationRecord {
                        session_id: format!("ctrl-{}", Uuid::new_v4().simple()),
                        workspace_id: "control-conversation".to_string(),
                        workspace_path: workspace_dir.to_string_lossy().into_owned(),
                        exchanges: Vec::new(),
                    };
                    guard.control_conversation = Some(created.clone());
                    guard.sessions_created = guard.sessions_created.saturating_add(1);
                    (created, true)
                };
                drop(guard);
                if created_new {
                    store
                        .persist_state_json("control_conversation.json", "control conversation", |s| {
                            to_json(&s.control_conversation, "control conversation")
                        })
                        .await?;
                }
                Ok(json!({
                    "sessionId": record.session_id,
                    "workspaceId": record.workspace_id,
                    "workspacePath": record.workspace_path
                }))
            }
        });
    }

    // 3. create_control_conversation
    {
        let store = Arc::clone(&store);
        router.register("create_control_conversation", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let expected_session_id =
                    get_non_empty_str(req, &["expectedSessionId", "expected_session_id"])
                        .ok_or_else(|| "The current control conversation is required".to_string())?;
                let workspace_dir = store.base_dir.join("control-conversation");
                let _ = tokio::task::spawn_blocking({
                    let workspace_dir = workspace_dir.clone();
                    move || fs::create_dir_all(&workspace_dir)
                })
                .await;
                let mut guard = store.state.lock().await;
                let (record, created_new) = match guard.control_conversation.as_ref() {
                    Some(existing) if existing.session_id != expected_session_id => {
                        (existing.clone(), false)
                    }
                    _ => {
                        let next = ControlConversationRecord {
                            session_id: format!("ctrl-{}", Uuid::new_v4().simple()),
                            workspace_id: "control-conversation".to_string(),
                            workspace_path: workspace_dir.to_string_lossy().into_owned(),
                            exchanges: Vec::new(),
                        };
                        guard.control_conversation = Some(next.clone());
                        guard.sessions_created = guard.sessions_created.saturating_add(1);
                        (next, true)
                    }
                };
                drop(guard);
                if created_new {
                    store
                        .persist_state_json("control_conversation.json", "control conversation", |s| {
                            to_json(&s.control_conversation, "control conversation")
                        })
                        .await?;
                }
                Ok(json!({
                    "sessionId": record.session_id,
                    "workspaceId": record.workspace_id,
                    "workspacePath": record.workspace_path
                }))
            }
        });
    }

    // 4. record_voice_exchange
    {
        let store = Arc::clone(&store);
        router.register("record_voice_exchange", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let session_id = get_non_empty_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "session_id and exchange_id are required".to_string())?
                    .to_string();
                let exchange_id = get_non_empty_str(req, &["exchangeId", "exchange_id"])
                    .ok_or_else(|| "session_id and exchange_id are required".to_string())?
                    .to_string();
                let user_text = get_str(
                    req,
                    &["userText", "user_text", "transcript", "userMessage"],
                )
                .unwrap_or("")
                .to_string();
                let assistant_text = get_str(
                    req,
                    &[
                        "assistantText",
                        "assistant_text",
                        "response",
                        "assistantReply",
                    ],
                )
                .unwrap_or("")
                .to_string();

                let mut guard = store.state.lock().await;
                let workspace_dir = store.base_dir.join("control-conversation");
                let record = guard.control_conversation.get_or_insert_with(|| {
                    ControlConversationRecord {
                        session_id: session_id.clone(),
                        workspace_id: "control-conversation".to_string(),
                        workspace_path: workspace_dir.to_string_lossy().into_owned(),
                        exchanges: Vec::new(),
                    }
                });
                let mut recorded = false;
                if !record.exchanges.iter().any(|e| e.exchange_id == exchange_id) {
                    record.exchanges.push(VoiceExchangeEntry {
                        exchange_id,
                        session_id,
                        user_text,
                        assistant_text,
                        recorded_at_ms: now_unix_ms(),
                    });
                    guard.messages_processed = guard.messages_processed.saturating_add(1);
                    recorded = true;
                }
                drop(guard);
                if recorded {
                    store
                        .persist_state_json("control_conversation.json", "control conversation", |s| {
                            to_json(&s.control_conversation, "control conversation")
                        })
                        .await?;
                }
                Ok(Value::Null)
            }
        });
    }

    // 5. activate_session_goal
    {
        let store = Arc::clone(&store);
        router.register("activate_session_goal", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let session_id = get_non_empty_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?
                    .to_string();
                let objective = get_non_empty_str(req, &["userHint", "user_hint", "objective"])
                    .unwrap_or("Session goal")
                    .to_string();
                let now = now_unix_ms();
                let mut guard = store.state.lock().await;
                let goal = if let Some(existing) = guard.session_goals.goals.get_mut(&session_id) {
                    existing.objective = objective;
                    existing.status = "active".to_string();
                    existing.updated_at = now;
                    existing.clone()
                } else {
                    let created = SessionThreadGoalRecord {
                        goal_id: format!("goal-{}", Uuid::new_v4().simple()),
                        session_id: session_id.clone(),
                        objective,
                        status: "active".to_string(),
                        token_budget: None,
                        tokens_used: 0,
                        time_used_seconds: 0,
                        created_at: now,
                        updated_at: now,
                    };
                    guard
                        .session_goals
                        .goals
                        .insert(session_id.clone(), created.clone());
                    created
                };
                drop(guard);
                store
                    .persist_state_json("session_goals.json", "session goals", |s| {
                        to_json(&s.session_goals, "session goals")
                    })
                    .await?;

                events.emit(
                    "agentic://thread-goal-updated",
                    json!({ "sessionId": session_id, "goal": goal }),
                );
                Ok(json!({ "success": true, "goal": goal }))
            }
        });
    }

    // 6. get_session_thread_goal
    {
        let store = Arc::clone(&store);
        router.register("get_session_thread_goal", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let session_id = get_non_empty_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?;
                let guard = store.state.lock().await;
                let goal = guard.session_goals.goals.get(session_id).cloned();
                Ok(json!({ "goal": goal }))
            }
        });
    }

    // 7. clear_session_thread_goal
    {
        let store = Arc::clone(&store);
        router.register("clear_session_thread_goal", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let session_id = get_non_empty_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?
                    .to_string();
                let mut guard = store.state.lock().await;
                guard.session_goals.goals.remove(&session_id);
                drop(guard);
                store
                    .persist_state_json("session_goals.json", "session goals", |s| {
                        to_json(&s.session_goals, "session goals")
                    })
                    .await?;

                events.emit(
                    "agentic://thread-goal-updated",
                    json!({ "sessionId": session_id, "goal": Value::Null }),
                );
                Ok(Value::Null)
            }
        });
    }

    // 8. set_session_thread_goal_status
    {
        let store = Arc::clone(&store);
        router.register("set_session_thread_goal_status", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let session_id = get_non_empty_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?
                    .to_string();
                let status = get_non_empty_str(req, &["status"])
                    .ok_or_else(|| "Missing 'status' parameter".to_string())?
                    .to_string();
                let now = now_unix_ms();
                let mut guard = store.state.lock().await;
                let goal = guard
                    .session_goals
                    .goals
                    .get_mut(&session_id)
                    .ok_or_else(|| format!("No active goal for session '{session_id}'"))?;
                goal.status = status;
                goal.updated_at = now;
                let updated = goal.clone();
                drop(guard);
                store
                    .persist_state_json("session_goals.json", "session goals", |s| {
                        to_json(&s.session_goals, "session goals")
                    })
                    .await?;

                events.emit(
                    "agentic://thread-goal-updated",
                    json!({ "sessionId": session_id, "goal": updated }),
                );
                to_json(&updated, "session thread goal")
            }
        });
    }

    // 9. update_session_thread_goal_objective
    {
        let store = Arc::clone(&store);
        router.register("update_session_thread_goal_objective", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let session_id = get_non_empty_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?
                    .to_string();
                let objective = get_non_empty_str(req, &["objective"])
                    .ok_or_else(|| "Missing 'objective' parameter".to_string())?
                    .to_string();
                let now = now_unix_ms();
                let mut guard = store.state.lock().await;
                let goal = guard
                    .session_goals
                    .goals
                    .get_mut(&session_id)
                    .ok_or_else(|| format!("No active goal for session '{session_id}'"))?;
                goal.objective = objective;
                goal.updated_at = now;
                let updated = goal.clone();
                drop(guard);
                store
                    .persist_state_json("session_goals.json", "session goals", |s| {
                        to_json(&s.session_goals, "session goals")
                    })
                    .await?;

                events.emit(
                    "agentic://thread-goal-updated",
                    json!({ "sessionId": session_id, "goal": updated }),
                );
                to_json(&updated, "session thread goal")
            }
        });
    }

    // 10. ensure_assistant_bootstrap
    {
        let store = Arc::clone(&store);
        router.register("ensure_assistant_bootstrap", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let session_id = get_non_empty_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?;
                let turns = store
                    .load_session_metadata_and_turns(req, session_id)
                    .await?
                    .map(|(_, turns)| turns)
                    .unwrap_or_default();
                let reason = if turns.is_empty() {
                    "bootstrap_not_required"
                } else {
                    "session_has_existing_turns"
                };
                Ok(json!({
                    "status": "skipped",
                    "reason": reason,
                    "sessionId": session_id
                }))
            }
        });
    }

    // 11. run_init_agents_md
    {
        let store = Arc::clone(&store);
        router.register("run_init_agents_md", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let session_id = get_non_empty_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?;
                validate_session_id(session_id)?;
                let requested_target = init_local_target_root(req)?;
                let kernel = store.get_kernel_manager().ok_or_else(|| {
                    "/init is unavailable: no kernel turn executor is attached".to_string()
                })?;
                let scope = SessionScope::from_value(req);
                let meta = store.sessions_store.load_session_metadata(scope.clone(), session_id).await?;
                if is_acp_session_id_prefix(session_id)
                    || meta.as_ref().is_some_and(|m| is_acp_session_metadata(session_id, m))
                    || get_non_empty_str(req, &["agentType", "agent_type"]).is_some_and(|a| a.starts_with("acp:"))
                {
                    return Err("/init is not supported for ACP sessions by this daemon".into());
                }
                if kernel.is_session_busy(session_id) {
                    return Err("/init requires an idle session".into());
                }
                // Check the stored scope before merging hints: a local-looking path
                // in the request cannot make an SSH session locally executable.
                let stored = meta.as_ref().map(|m| to_json(m, "session routing metadata")).transpose()?;
                let stored_target = stored.as_ref().map(init_local_target_root).transpose()?.flatten();
                let custom_target = meta.as_ref().and_then(|m| m.custom_metadata.as_ref())
                    .map(init_local_target_root).transpose()?.flatten();
                let stored_id = meta.as_ref().and_then(|m|
                    m.workspace_id.as_deref().or(m.project_workspace_id.as_deref()));
                let stored_path = meta.as_ref().and_then(|m|
                    m.workspace_path.as_deref().or(m.project_workspace_path.as_deref()));
                let requested_id = scope.workspace_id.as_deref().or(scope.project_workspace_id.as_deref());
                let requested_path = scope.workspace_path.as_deref().or(scope.project_workspace_path.as_deref());
                if requested_id.zip(stored_id).is_some_and(|(a, b)| a != b)
                    || requested_path.zip(stored_path).is_some_and(|(a, b)| Path::new(a) != Path::new(b))
                {
                    return Err("/init workspace does not match the stored session".into());
                }
                // Resolve ID-only requests, but never use an active workspace or
                // the kernel's session directory as an implicit project root.
                let workspace_id = requested_id.or(stored_id).map(str::to_owned);
                let workspace = CompatToolWorkspace::resolve_root(
                    &store.sessions_store, workspace_id.as_deref(), requested_path.or(stored_path),
                ).await?;
                // The kernel gives a bound worktree precedence over workspacePath.
                // Do not report that we initialized one project while writing to another.
                for path in [requested_target, stored_target, custom_target].into_iter().flatten() {
                    let path = Path::new(path.trim());
                    CompatToolWorkspace::check_path_form(path)?;
                    if !path.is_absolute() || tokio::fs::canonicalize(path).await.ok().as_deref()
                        != Some(workspace.root.as_path())
                    {
                        return Err("/init execution target does not match the requested workspace".into());
                    }
                }
                // Preserve an explicit path for the kernel's independent SSH
                // ownership checks (including its secondary remote catalogs).
                let workspace_path = requested_path.or(stored_path)
                    .or_else(|| dunce::simplified(&workspace.root).to_str())
                    .ok_or("/init workspace path is not UTF-8")?.to_owned();
                let open = crate::kernel::OpenKernelSessionRequest {
                    session_id: session_id.to_owned(),
                    workspace_path: Some(workspace_path.clone()),
                    workspace_id: workspace_id.clone(),
                    ..Default::default()
                };
                // Reopening a cached kernel session can update its workspace_id but
                // not its live WorkspacePort/cwd. The manager has no checked-rebind
                // API; do not evict user state or trust mutable display metadata.
                if kernel.has_session(session_id) {
                    return Err("/init cannot verify the workspace of an already open kernel session; use a new session in this workspace".into());
                }
                kernel.open_session(open, events).await?;

                let root = store.config_store.get_all().await;
                let lang = root
                    .get("app")
                    .and_then(|app| get_str(app, &["language"]))
                    .unwrap_or("en-US");
                let (query, prompt) = build_init_agents_md_prompt(lang.to_ascii_lowercase().starts_with("zh"));
                let input = format!("{prompt}\n\n{query}");
                kernel.prepare_turn_context(session_id, crate::kernel::TurnStartMetadata {
                    user_input: query.clone(),
                    original_user_input: Some(query),
                    workspace_path: Some(workspace_path),
                    workspace_id,
                    ..Default::default()
                });
                kernel.submit_turn(session_id, input, Vec::new())?;
                Ok(json!({ "success": true, "message": "Submitted /init turn to flint-kernel" }))
            }
        });
    }

    // 12. recover_interrupted_dialog_turn
    router.register("recover_interrupted_dialog_turn", |params, _events| async move {
        let req = unwrap_request(&params);
        let session_id = get_non_empty_str(req, &["sessionId", "session_id"])
            .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?;
        let turn_id = get_non_empty_str(req, &["dialogTurnId", "dialog_turn_id", "turnId"])
            .ok_or_else(|| "Missing 'dialogTurnId' parameter".to_string())?;
        // Restoring ACP history in restore_session_view does not resume turn execution.
        Err(format!(
            "Interrupted turn recovery is not supported by this daemon: session '{session_id}', turn '{turn_id}' was not resumed"
        ))
    });

    // 13. set_subagent_timeout
    {
        let store = Arc::clone(&store);
        router.register("set_subagent_timeout", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let session_id = get_non_empty_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?
                    .to_string();
                let action = req.get("action").cloned().unwrap_or(Value::Null);
                store
                    .state
                    .lock()
                    .await
                    .subagent_timeouts
                    .insert(session_id, action);
                Ok(Value::Null)
            }
        });
    }

    // 14. restore_session_view
    {
        let store = Arc::clone(&store);
        router.register("restore_session_view", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let session_id = get_non_empty_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?
                    .to_string();
                validate_session_id(&session_id)?;
                let tail_turn_count = get_usize(req, &["tailTurnCount", "tail_turn_count"]);

                let scope = SessionScope::from_value(req);
                let meta = store.sessions_store.load_session_metadata(scope.clone(), &session_id)
                    .await?.ok_or_else(|| format!("Session metadata not found: {session_id}"))?;
                let is_acp = is_acp_session_metadata(&session_id, &meta);
                if is_acp {
                    store.recover_acp_session_history(req, &session_id, &meta).await;
                }
                let limit = tail_turn_count.unwrap_or(0);
                let mut view = store.sessions_store.load_indexed_window(
                    scope, &session_id, crate::sessions::ViewRange::Tail(limit),
                ).await?.ok_or_else(|| format!("Session metadata not found: {session_id}"))?;
                if is_acp && !store.sessions_store.get_acp_bridge()
                    .is_some_and(|bridge| bridge.is_session_running(&session_id)) {
                    recover_interrupted_acp_window(&session_id, &mut view, limit);
                }
                let metadata = view.metadata;
                let turn_catalog = view.catalog;
                let total_turn_count = turn_catalog["totalTurnCount"].as_u64().unwrap_or(0) as usize;
                let mut turns = view.turns;
                compact_tool_results_for_session_view(&mut turns);
                let loaded_turn_count = turns.len();
                let is_partial = loaded_turn_count < total_turn_count;
                let mut session_info = build_session_info_value(&metadata, total_turn_count);
                session_info["compactionCount"] = json!(view.compaction_count);
                let execution_projection = if is_acp {
                    Value::String("acp".to_string())
                } else {
                    Value::Null
                };
                let current_context_usage = metadata
                    .current_context_usage
                    .clone()
                    .unwrap_or(Value::Null);

                let interaction_snapshot = store.interaction_snapshot(&session_id);

                // Match Tauri's `DesktopSessionApplication::restore_session_view`:
                // For ACP sessions, ONLY return a non-null `runtimeEventSnapshot`
                // when an active live ACP execution snapshot exists, and project
                // all recorded journal events so reattaching mid-turn replays
                // streamed text/tool progress rather than dropping it.
                let runtime_event_snapshot = if is_acp {
                    if let Some(acp) = store
                        .sessions_store
                        .get_acp_bridge()
                        .and_then(|bridge| bridge.acp_execution_snapshot(&session_id))
                    {
                        if acp.running {
                            let active_turn_id = acp
                                .projection
                                .active_turn_id
                                .as_deref()
                                .unwrap_or_default();
                            session_info["state"] = Value::String(format!(
                                "Processing {{ current_turn_id: {active_turn_id:?}, phase: Starting }}"
                            ));
                        }
                        let projected_events =
                            project_agentic_events_for_frontend(acp.projection.events, true);
                        json!({
                            "sessionId": acp.projection.session_id,
                            "streamId": acp.projection.stream_id,
                            "cursor": acp.projection.cursor,
                            "activeTurnId": acp.projection.active_turn_id,
                            "events": projected_events
                        })
                    } else {
                        Value::Null
                    }
                } else if let Some(km) = store.get_kernel_manager() {
                    let active_turn_id = km.active_turn_id(&session_id);
                    if let Some(active_turn) = active_turn_id.as_deref() {
                        session_info["state"] = Value::String(format!(
                            "Processing {{ current_turn_id: {active_turn:?}, phase: Starting }}"
                        ));
                    }
                    let snap = km.session_event_snapshot(&session_id);
                    let projected = project_agentic_events_for_frontend(snap.events, false);
                    json!({
                        "sessionId": snap.session_id,
                        "streamId": snap.stream_id,
                        "cursor": snap.cursor,
                        "activeTurnId": snap.active_turn_id.or(active_turn_id),
                        "events": projected
                    })
                } else {
                    let active_turn_id = store.active_kernel_turn_id(&session_id);
                    if let Some(active_turn) = active_turn_id.as_deref() {
                        session_info["state"] = Value::String(format!(
                            "Processing {{ current_turn_id: {active_turn:?}, phase: Starting }}"
                        ));
                    }
                    let stream_id = {
                        let mut guard = store.state.lock().await;
                        guard
                            .stream_ids
                            .get_or_insert_with(session_id.clone(), || {
                                format!("stream-{}", Uuid::new_v4().simple())
                            })
                            .clone()
                    };
                    json!({
                        "sessionId": session_id,
                        "streamId": stream_id,
                        "cursor": 0,
                        "activeTurnId": active_turn_id,
                        "events": []
                    })
                };

                Ok(json!({
                    "executionProjection": execution_projection,
                    "session": session_info,
                    "turns": turns,
                    "interactionSnapshot": interaction_snapshot,
                    "runtimeEventSnapshot": runtime_event_snapshot,
                    "currentContextUsage": current_context_usage,
                    "turnCatalog": *turn_catalog,
                    "contextRestoreState": "pending",
                    "isPartial": is_partial,
                    "loadedTurnCount": loaded_turn_count,
                    "totalTurnCount": total_turn_count
                }))
            }
        });
    }

    // 15. load_session_event_backfill
    {
        let store = Arc::clone(&store);
        router.register("load_session_event_backfill", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let session_id = get_non_empty_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?;
                if crate::sessions::is_collab_session_id(session_id) {
                    return Err(
                        "collab-isolated sessions cannot be accessed via ordinary event backfill"
                            .to_string(),
                    );
                }
                if let Some(km) = store.get_kernel_manager() {
                    km.deny_if_collab_session(session_id)?;
                }
                let stream_id = get_non_empty_str(req, &["streamId", "stream_id"]).unwrap_or("");
                let cursor = get_u64(req, &["cursor"]).unwrap_or(0);
                let interaction_snapshot = store.interaction_snapshot(session_id);

                if let Some(acp_bridge) = store.sessions_store.get_acp_bridge() {
                    if let openbitfun_agent_runtime::session_event_journal::SessionEventBackfill::Delta {
                        stream_id: delta_stream_id,
                        cursor: delta_cursor,
                        events,
                    } = acp_bridge.session_events_since(session_id, stream_id, cursor)
                    {
                        let is_acp_exec = acp_bridge.has_acp_execution(session_id);
                        let projected = project_agentic_events_for_frontend(events, is_acp_exec);
                        return Ok(json!({
                            "kind": "delta",
                            "streamId": delta_stream_id,
                            "cursor": delta_cursor,
                            "events": projected,
                            "interactionSnapshot": interaction_snapshot
                        }));
                    }
                }

                if let Some(km) = store.get_kernel_manager() {
                    return match km.session_events_since(session_id, stream_id, cursor) {
                        openbitfun_agent_runtime::session_event_journal::SessionEventBackfill::Delta {
                            stream_id: delta_stream_id,
                            cursor: delta_cursor,
                            events,
                        } => {
                            let projected = project_agentic_events_for_frontend(events, false);
                            Ok(json!({
                                "kind": "delta",
                                "streamId": delta_stream_id,
                                "cursor": delta_cursor,
                                "events": projected,
                                "interactionSnapshot": interaction_snapshot
                            }))
                        }
                        openbitfun_agent_runtime::session_event_journal::SessionEventBackfill::SnapshotRequired => {
                            Ok(json!({ "kind": "snapshotRequired" }))
                        }
                    };
                }

                let guard = store.state.lock().await;
                if guard
                    .stream_ids
                    .get(&session_id.to_string())
                    .is_some_and(|cur| cur == stream_id)
                {
                    Ok(json!({
                        "kind": "delta",
                        "streamId": stream_id,
                        "cursor": cursor,
                        "events": [],
                        "interactionSnapshot": interaction_snapshot
                    }))
                } else {
                    Ok(json!({ "kind": "snapshotRequired" }))
                }
            }
        });
    }

    // 16. load_session_turn_window
    {
        let store = Arc::clone(&store);
        router.register("load_session_turn_window", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let session_id = get_non_empty_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?;
                let target_idx = get_usize(
                    req,
                    &["targetStorageTurnIndex", "target_storage_turn_index"],
                )
                .unwrap_or(0);
                let expected_rev =
                    get_non_empty_str(req, &["expectedCatalogRevision", "expected_catalog_revision"]);
                let before = get_usize(req, &["before"]).unwrap_or(4);
                let after = get_usize(req, &["after"]).unwrap_or(12);

                let range = crate::sessions::ViewRange::Around {
                    target: target_idx, before, after, expected: expected_rev.map(str::to_owned),
                };
                let window = store.sessions_store.load_indexed_window(
                    SessionScope::from_value(req), session_id, range,
                ).await?;
                let (catalog, mut window_turns, start, compaction_count) = match window {
                    Some(w) => (w.catalog, w.turns, w.start, w.compaction_count),
                    None => (Arc::new(build_turn_catalog(session_id, &[])), Vec::new(), 0, 0),
                };
                let catalog_rev = catalog["revision"].as_str().unwrap_or("").to_string();

                if let Some(exp) = expected_rev {
                    if exp != catalog_rev {
                        return Ok(json!({
                            "status": "stale",
                            "catalog": *catalog
                        }));
                    }
                }
                let Some(target_turn_id) = window_turns.iter().find(|t| t.turn_index == target_idx)
                    .map(|t| t.turn_id.clone()) else {
                    return Ok(json!({ "status": "not-found", "catalog": *catalog }));
                };
                let end = start + window_turns.len();
                compact_tool_results_for_session_view(&mut window_turns);
                Ok(json!({
                    "compactionCount": compaction_count,
                    "status": "ready",
                    "catalogRevision": catalog_rev,
                    "totalTurnCount": catalog["totalTurnCount"],
                    "startOrdinal": start,
                    "endOrdinalExclusive": end,
                    "targetTurnId": target_turn_id,
                    "turnCatalog": *catalog,
                    "turns": window_turns
                }))
            }
        });
    }

    // 17. load_session_trajectory
    {
        let store = Arc::clone(&store);
        router.register("load_session_trajectory", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let session_id = get_non_empty_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?;
                let catalog_only = get_bool(req, &["catalogOnly", "catalog_only"]).unwrap_or(false);
                let target_idx = get_usize(
                    req,
                    &["targetStorageTurnIndex", "target_storage_turn_index"],
                )
                .unwrap_or(0);
                let after = get_usize(req, &["after"]).unwrap_or(8).clamp(1, 16);
                let query = get_str(req, &["query"]).unwrap_or("").trim().to_ascii_lowercase();
                let node_offset = get_usize(req, &["nodeOffset", "node_offset"]).unwrap_or(0);

                let turns = store
                    .load_session_metadata_and_turns(req, session_id)
                    .await?
                    .map(|(_, turns)| turns)
                    .unwrap_or_default();
                let catalog = build_turn_catalog(session_id, &turns);
                let catalog_rev = catalog["revision"].as_str().unwrap_or("").to_string();

                if catalog_only {
                    return Ok(json!({
                        "status": "catalog",
                        "catalog": catalog
                    }));
                }
                let Some(pos) = turns.iter().position(|t| t.turn_index == target_idx) else {
                    return Ok(json!({
                        "status": "not-found",
                        "catalog": catalog
                    }));
                };
                let end = (pos + after).min(turns.len());
                let mut window_turns = turns[pos..end].to_vec();
                compact_tool_results_for_session_view(&mut window_turns);
                let mut nodes = Vec::new();
                for (offset, turn) in window_turns.iter().enumerate() {
                    nodes.extend(project_turn_trajectory_nodes(turn, pos + offset, &query));
                }
                let sliced: Vec<Value> = nodes.into_iter().skip(node_offset).collect();
                Ok(json!({
                    "status": "ready",
                    "catalogRevision": catalog_rev,
                    "startOrdinal": pos,
                    "endOrdinalExclusive": end,
                    "totalTurnCount": turns.len(),
                    "turnCatalog": catalog,
                    "nodes": sliced,
                    "nextNodeOffset": Value::Null
                }))
            }
        });
    }

    // 18. reset_memory
    {
        let store = Arc::clone(&store);
        router.register("reset_memory", move |_params, _events| {
            let store = Arc::clone(&store);
            async move {
                let dir = store.memories_root_dir();
                tokio::task::spawn_blocking(move || {
                    if dir.exists() {
                        let _ = fs::remove_dir_all(&dir);
                    }
                    let _ = fs::create_dir_all(&dir);
                })
                .await
                .map_err(|err| format!("Failed to join reset_memory task: {err}"))?;
                Ok(json!({ "success": true }))
            }
        });
    }

    // 19. get_memory_paths
    {
        let store = Arc::clone(&store);
        router.register("get_memory_paths", move |_params, _events| {
            let store = Arc::clone(&store);
            async move {
                let dir = store.memories_root_dir();
                let dir_clone = dir.clone();
                let _ = tokio::task::spawn_blocking(move || fs::create_dir_all(&dir_clone)).await;
                Ok(json!({
                    "memoriesRootDir": dir.to_string_lossy()
                }))
            }
        });
    }

    // 20. set_session_memory_mode
    {
        let store = Arc::clone(&store);
        router.register("set_session_memory_mode", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let session_id = get_non_empty_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?
                    .to_string();
                let mode = get_non_empty_str(req, &["mode"])
                    .ok_or_else(|| "Missing 'mode' parameter".to_string())?;
                if !matches!(mode, "enabled" | "disabled") {
                    return Err(format!("Invalid session memory mode: '{mode}'"));
                }
                let mut guard = store.state.lock().await;
                guard
                    .session_memory_modes
                    .modes
                    .insert(session_id, mode.to_string());
                drop(guard);
                store
                    .persist_state_json("session_memory_modes.json", "session memory modes", |s| {
                        to_json(&s.session_memory_modes, "session memory modes")
                    })
                    .await?;
                Ok(json!({ "success": true, "mode": mode }))
            }
        });
    }
}

// ============================================================================
// Domain 3D: Project Permissions, Session Title, Turn Checkpoints (11 commands)
// ============================================================================

fn build_fallback_session_title(user_message: &str, max_length: usize) -> String {
    let cleaned: String = user_message
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .unwrap_or("New Session")
        .trim_start_matches(|c: char| matches!(c, '#' | '-' | '*' | '>' | '`' | ' '))
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    let cap = max_length.clamp(8, 120);
    let chars: Vec<char> = cleaned.chars().collect();
    if chars.len() <= cap {
        if cleaned.is_empty() {
            "New Session".to_string()
        } else {
            cleaned
        }
    } else {
        let mut prefix: String = chars[..cap.saturating_sub(1)].iter().collect();
        prefix.push('…');
        prefix
    }
}

fn register_permissions_and_checkpoints_commands(
    router: &mut DaemonRouter,
    store: Arc<ChatAiStore>,
) {
    // 1. list_project_permission_grants
    {
        let store = Arc::clone(&store);
        router.register("list_project_permission_grants", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let project_id = get_non_empty_str(req, &["workspaceId", "workspace_id", "projectId"])
                    .ok_or_else(|| "Missing 'workspaceId' parameter".to_string())?;
                let guard = store.state.lock().await;
                let grants = guard
                    .project_permissions
                    .projects
                    .get(project_id)
                    .map(|b| b.grants.clone())
                    .unwrap_or_default();
                to_json(&grants, "project permission grants")
            }
        });
    }

    // 2. remove_project_permission_grant
    {
        let store = Arc::clone(&store);
        router.register("remove_project_permission_grant", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let project_id = get_non_empty_str(req, &["workspaceId", "workspace_id", "projectId"])
                    .ok_or_else(|| "Missing 'workspaceId' parameter".to_string())?
                    .to_string();
                let action = get_non_empty_str(req, &["action"])
                    .ok_or_else(|| "Missing 'action' parameter".to_string())?
                    .to_string();
                let resource = get_non_empty_str(req, &["resource"])
                    .ok_or_else(|| "Missing 'resource' parameter".to_string())?
                    .to_string();
                let mut guard = store.state.lock().await;
                let bucket = guard
                    .project_permissions
                    .projects
                    .entry(project_id.clone())
                    .or_default();
                let before = bucket.grants.len();
                bucket
                    .grants
                    .retain(|g| !(g.action == action && g.resource == resource));
                let removed = bucket.grants.len() < before;
                if removed {
                    bucket.audit.push(ProjectPermissionAuditRecord {
                        audit_id: format!("aud-{}", Uuid::new_v4().simple()),
                        project_id,
                        action,
                        resource,
                        outcome: "grant_removed".to_string(),
                        timestamp_ms: now_unix_ms(),
                        detail: None,
                    });
                    drop(guard);
                    store
                        .persist_state_json("project_permissions.json", "project permissions", |s| {
                            to_json(&s.project_permissions, "project permissions")
                        })
                        .await?;
                }
                Ok(Value::Bool(removed))
            }
        });
    }

    // 3. clear_project_permission_grants
    {
        let store = Arc::clone(&store);
        router.register("clear_project_permission_grants", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let project_id = get_non_empty_str(req, &["workspaceId", "workspace_id", "projectId"])
                    .ok_or_else(|| "Missing 'workspaceId' parameter".to_string())?
                    .to_string();
                let mut guard = store.state.lock().await;
                let bucket = guard
                    .project_permissions
                    .projects
                    .entry(project_id.clone())
                    .or_default();
                let count = bucket.grants.len();
                bucket.grants.clear();
                if count > 0 {
                    bucket.audit.push(ProjectPermissionAuditRecord {
                        audit_id: format!("aud-{}", Uuid::new_v4().simple()),
                        project_id,
                        action: "*".to_string(),
                        resource: "*".to_string(),
                        outcome: "grants_cleared".to_string(),
                        timestamp_ms: now_unix_ms(),
                        detail: Some(format!("Cleared {count} grants")),
                    });
                    drop(guard);
                    store
                        .persist_state_json("project_permissions.json", "project permissions", |s| {
                            to_json(&s.project_permissions, "project permissions")
                        })
                        .await?;
                }
                Ok(json!(count))
            }
        });
    }

    // 4. list_project_permission_audit
    {
        let store = Arc::clone(&store);
        router.register("list_project_permission_audit", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let project_id = get_non_empty_str(req, &["workspaceId", "workspace_id", "projectId"])
                    .ok_or_else(|| "Missing 'workspaceId' parameter".to_string())?
                    .to_string();
                let page = get_usize(req, &["page"]).unwrap_or(0);
                let page_size = get_usize(req, &["pageSize", "page_size"])
                    .unwrap_or(20)
                    .clamp(1, 100);
                let guard = store.state.lock().await;
                let mut records = guard
                    .project_permissions
                    .projects
                    .get(&project_id)
                    .map(|b| b.audit.clone())
                    .unwrap_or_default();
                records.sort_by(|a, b| {
                    b.timestamp_ms
                        .cmp(&a.timestamp_ms)
                        .then_with(|| b.audit_id.cmp(&a.audit_id))
                });
                let total = records.len();
                let offset = page.saturating_mul(page_size).min(total);
                let paged: Vec<ProjectPermissionAuditRecord> =
                    records.into_iter().skip(offset).take(page_size).collect();
                Ok(json!({
                    "projectId": project_id,
                    "records": paged,
                    "page": page,
                    "pageSize": page_size,
                    "total": total
                }))
            }
        });
    }

    // 5. get_project_permission_rules
    {
        let store = Arc::clone(&store);
        router.register("get_project_permission_rules", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let project_id = get_non_empty_str(req, &["workspaceId", "workspace_id", "projectId"])
                    .ok_or_else(|| "Missing 'workspaceId' parameter".to_string())?;
                let guard = store.state.lock().await;
                let (rules, revision) = guard
                    .project_permissions
                    .projects
                    .get(project_id)
                    .map(|b| {
                        let rev = if b.revision.is_empty() {
                            "0".to_string()
                        } else {
                            b.revision.clone()
                        };
                        (b.rules.clone(), rev)
                    })
                    .unwrap_or_else(|| (Vec::new(), "0".to_string()));
                Ok(json!({
                    "rules": rules,
                    "revision": revision
                }))
            }
        });
    }

    // 6. save_project_permission_rules
    {
        let store = Arc::clone(&store);
        router.register("save_project_permission_rules", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let project_id = get_non_empty_str(req, &["workspaceId", "workspace_id", "projectId"])
                    .ok_or_else(|| "Missing 'workspaceId' parameter".to_string())?
                    .to_string();
                let rules_val = req
                    .get("rules")
                    .ok_or_else(|| "Missing 'rules' parameter".to_string())?;
                let rules: Vec<ProjectPermissionRuleRecord> =
                    serde_json::from_value(rules_val.clone())
                        .map_err(|err| format!("Invalid 'rules' payload: {err}"))?;
                let expected_revision = get_non_empty_str(req, &["revision"]);

                let mut guard = store.state.lock().await;
                let bucket = guard
                    .project_permissions
                    .projects
                    .entry(project_id.clone())
                    .or_default();
                let current_rev = if bucket.revision.is_empty() {
                    "0"
                } else {
                    bucket.revision.as_str()
                };
                if let Some(exp) = expected_revision {
                    if exp != current_rev {
                        return Err(format!(
                            "Permission rules revision conflict: expected '{exp}', current '{current_rev}'"
                        ));
                    }
                }
                let next_rev_num = current_rev.parse::<u64>().unwrap_or(0).saturating_add(1);
                let next_rev = next_rev_num.to_string();
                bucket.rules = rules.clone();
                bucket.revision = next_rev.clone();
                bucket.audit.push(ProjectPermissionAuditRecord {
                    audit_id: format!("aud-{}", Uuid::new_v4().simple()),
                    project_id,
                    action: "rules".to_string(),
                    resource: "project".to_string(),
                    outcome: "rules_saved".to_string(),
                    timestamp_ms: now_unix_ms(),
                    detail: Some(format!("Saved {} rules (rev {next_rev})", rules.len())),
                });
                drop(guard);
                store
                    .persist_state_json("project_permissions.json", "project permissions", |s| {
                        to_json(&s.project_permissions, "project permissions")
                    })
                    .await?;
                Ok(json!({
                    "rules": rules,
                    "revision": next_rev
                }))
            }
        });
    }

    // 7. generate_session_title
    {
        let store = Arc::clone(&store);
        router.register("generate_session_title", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let session_id = get_non_empty_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?
                    .to_string();
                let user_message =
                    get_str(req, &["userMessage", "user_message"]).unwrap_or("New Session");
                let max_length = get_usize(req, &["maxLength", "max_length"]).unwrap_or(24);
                let title = build_fallback_session_title(user_message, max_length);

                // Update persisted metadata through SessionStore's serialized
                // lock + index pipeline, preserving any user-edited title.
                let scope = SessionScope::from_value(req);
                let final_title = match store
                    .sessions_store
                    .update_session_title_with_source(scope, &session_id, &title, false)
                    .await
                {
                    Ok(saved) => saved,
                    Err(_) => title,
                };

                events.emit(
                    "session_title_generated",
                    json!({
                        "sessionId": session_id,
                        "title": final_title,
                        "method": "fallback",
                        "timestamp": now_unix_ms()
                    }),
                );
                Ok(Value::String(final_title))
            }
        });
    }

    // 8. get_turn_checkpoints
    {
        let store = Arc::clone(&store);
        router.register("get_turn_checkpoints", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let session_id = get_non_empty_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?;
                let guard = store.state.lock().await;
                let mut checkpoints = guard
                    .turn_checkpoints
                    .by_session
                    .get(session_id)
                    .cloned()
                    .unwrap_or_default();
                checkpoints.sort_by_key(|c| (c.turn_index, c.captured_at_ms));
                Ok(json!({
                    "checkpoints": checkpoints,
                    "capabilities": {
                        "conversationOnlyRewind": false
                    }
                }))
            }
        });
    }

    // 9. create_turn_checkpoint
    {
        let store = Arc::clone(&store);
        router.register("create_turn_checkpoint", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let session_id = get_non_empty_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?
                    .to_string();
                let turn_id = get_non_empty_str(req, &["turnId", "turn_id"])
                    .ok_or_else(|| "Missing 'turnId' parameter".to_string())?
                    .to_string();
                let turn_index = get_u64(req, &["turnIndex", "turn_index"])
                    .and_then(|v| u32::try_from(v).ok())
                    .unwrap_or(0);
                let boundary = get_non_empty_str(req, &["boundary"])
                    .unwrap_or("before_turn")
                    .to_string();
                let workspace_id =
                    get_non_empty_str(req, &["workspaceId", "workspace_id"]).map(ToOwned::to_owned);

                let record = TurnCheckpointRecord {
                    checkpoint_id: format!("chk-{}", Uuid::new_v4().simple()),
                    session_id: session_id.clone(),
                    turn_id,
                    turn_index,
                    boundary,
                    captured_at_ms: now_unix_ms(),
                    quality: "unavailable".to_string(),
                    workspace_id,
                    git_head: None,
                    checkpoint_commit: None,
                    omitted_paths: None,
                };
                let mut guard = store.state.lock().await;
                let list = guard
                    .turn_checkpoints
                    .by_session
                    .entry(session_id)
                    .or_default();
                list.retain(|existing| {
                    !(existing.turn_id == record.turn_id && existing.boundary == record.boundary)
                });
                list.push(record.clone());
                drop(guard);
                store
                    .persist_state_json("turn_checkpoints.json", "turn checkpoints", |s| {
                        to_json(&s.turn_checkpoints, "turn checkpoints")
                    })
                    .await?;
                to_json(&record, "turn checkpoint")
            }
        });
    }

    // 10. rewind_session_to_turn
    {
        let store = Arc::clone(&store);
        router.register("rewind_session_to_turn", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let session_id = get_non_empty_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?;
                let target_turn_id = get_non_empty_str(req, &["targetTurnId", "target_turn_id"])
                    .ok_or_else(|| "Missing 'targetTurnId' parameter".to_string())?;
                let has_target = {
                    let guard = store.state.lock().await;
                    guard
                        .turn_checkpoints
                        .by_session
                        .get(session_id)
                        .is_some_and(|list| list.iter().any(|chk| chk.turn_id == target_turn_id))
                };
                if !has_target {
                    return Err(format!("turn {target_turn_id} has no checkpoint"));
                }
                Err(
                    "Session rewind is not yet supported in the Electron daemon runtime; no files or turns were modified"
                        .to_string(),
                )
            }
        });
    }

    // 11. truncate_turn_checkpoints
    {
        let store = Arc::clone(&store);
        router.register("truncate_turn_checkpoints", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let session_id = get_non_empty_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?
                    .to_string();
                let turn_index = get_u64(req, &["turnIndex", "turn_index"])
                    .and_then(|v| u32::try_from(v).ok())
                    .ok_or_else(|| "Missing 'turnIndex' parameter".to_string())?;
                let mut guard = store.state.lock().await;
                let remaining = {
                    let list = guard
                        .turn_checkpoints
                        .by_session
                        .entry(session_id)
                        .or_default();
                    list.retain(|chk| chk.turn_index <= turn_index);
                    list.sort_by_key(|chk| (chk.turn_index, chk.captured_at_ms));
                    list.clone()
                };
                drop(guard);
                store
                    .persist_state_json("turn_checkpoints.json", "turn checkpoints", |s| {
                        to_json(&s.turn_checkpoints, "turn checkpoints")
                    })
                    .await?;
                to_json(&remaining, "turn checkpoints")
            }
        });
    }
}

// ============================================================================
// Domain 3E: Flint Turn Queue, Workers, BTW, Editor AI, Flint MCP (14 commands)
// ============================================================================

fn normalize_composer_draft(draft: Option<Value>) -> Option<Value> {
    let Value::Object(mut map) = draft? else {
        return None;
    };
    if !map.get("contexts").is_some_and(Value::is_array) {
        map.insert("contexts".to_string(), Value::Array(Vec::new()));
    }
    if !map.get("pendingLargePastes").is_some_and(Value::is_object) {
        map.insert("pendingLargePastes".to_string(), Value::Object(Map::new()));
    }
    Some(Value::Object(map))
}

fn register_orchestration_and_stream_commands(
    router: &mut DaemonRouter,
    store: Arc<ChatAiStore>,
) {
    // 1. flint_turn_enqueue_or_steer
    {
        let store = Arc::clone(&store);
        router.register("flint_turn_enqueue_or_steer", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let session_id = get_non_empty_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?
                    .to_string();
                let content = get_str(req, &["content"]).unwrap_or("").to_string();
                let image_contexts = req
                    .get("imageContexts")
                    .or_else(|| req.get("image_contexts"))
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();
                if content.trim().is_empty() && image_contexts.is_empty() {
                    return Err("A prompt requires text or an image attachment".to_string());
                }
                let mode = match get_non_empty_str(req, &["mode"]).unwrap_or("queue") {
                    "steer" => "steer",
                    "queue" => "queue",
                    other => return Err(format!("Invalid turn queue mode: '{other}'")),
                };
                let origin = get_non_empty_str(req, &["origin"]).map(ToOwned::to_owned);
                let composer_draft = normalize_composer_draft(
                    req.get("composerDraft")
                        .or_else(|| req.get("composer_draft"))
                        .cloned(),
                );
                let workspace_id =
                    get_non_empty_str(req, &["workspaceId", "workspace_id"]).map(ToOwned::to_owned);
                let workspace_path =
                    get_non_empty_str(req, &["workspacePath", "workspace_path"]).map(ToOwned::to_owned);
                let requires_remote_workspace = crate::kernel::has_explicit_ssh_scope(req);
                if requires_remote_workspace && !store.is_acp_session(&session_id, req).await {
                    return Err(crate::kernel::NATIVE_SSH_UNBOUND.into());
                }
                let delivery_ids = if origin.as_deref() == Some(crate::chief_delivery::ORIGIN) {
                    let owner = workspace_id.as_deref().ok_or("Missing Chief workspace")?;
                    if mode != "queue" || requires_remote_workspace || workspace_path.is_some() {
                        return Err("Chief delivery requires the original local queue".into());
                    }
                    if !crate::chief_delivery::valid_target(&store.sessions_store, &session_id, owner).await {
                        return Err("Chief delivery target no longer exists".into());
                    }
                    serde_json::from_value::<[String; 2]>(req["deliveryIds"].clone()).ok()
                        .filter(|ids| ids.iter().zip(["dlg_", "msn_"]).all(|(id, prefix)| {
                            id.strip_prefix(prefix).is_some_and(|s| s.len() == 32 && s.bytes().all(|b| b.is_ascii_hexdigit()))
                        }))
                } else {
                    None
                };
                let mut prompt = FlintTurnQueuePrompt {
                    id: Uuid::new_v4().to_string(),
                    session_id: session_id.clone(),
                    content: content.clone(),
                    mode: mode.to_string(),
                    created_at: now_iso(),
                    status: "pending".to_string(),
                    origin,
                    delivery_ids,
                    composer_draft,
                    image_contexts: image_contexts.clone(),
                    workspace_id: workspace_id.clone(),
                    workspace_path: workspace_path.clone(),
                    requires_remote_workspace,
                };

                let has_runtime = store.get_kernel_manager().is_some()
                    || store.sessions_store.get_acp_bridge().is_some();
                if !has_runtime && prompt.is_delivery() {
                    return Err("Chief delivery runtime unavailable".into());
                }
                if has_runtime {
                    store.ensure_queue_drain_watcher(events.clone());
                }
                // Simultaneous deliveries always go through the single-flight drain.
                if has_runtime && !prompt.is_delivery() {
                    let is_busy = store.is_session_actively_running(&session_id);
                    let (agent_type, ws_id, ws_path, _, _) = store
                        .resolve_session_routing_info(
                            &session_id,
                            workspace_id.as_deref(),
                            workspace_path.as_deref(),
                        )
                        .await;
                    let acp_client = agent_type
                        .as_deref()
                        .and_then(|a| a.strip_prefix("acp:"))
                        .map(str::trim)
                        .filter(|s| !s.is_empty());

                    if mode == "steer" && is_busy {
                        if let Some(client_id) = acp_client {
                            if let (Some(acp_bridge), Some(ws_store)) = (
                                store.sessions_store.get_acp_bridge(),
                                store.sessions_store.get_workspace_store(),
                            ) {
                                if acp_bridge
                                    .steer_session(
                                        &ws_store,
                                        client_id,
                                        &session_id,
                                        ws_id.as_deref(),
                                        ws_path.as_deref(),
                                        &content,
                                    )
                                    .await?
                                {
                                    prompt.status = "dispatched".to_string();
                                }
                            }
                        } else if !is_acp_session_id_prefix(&session_id) {
                            if let Some(km) = store.get_kernel_manager() {
                                let images = crate::kernel::extract_image_parts(&json!({
                                    "imageContexts": image_contexts
                                }));
                                prompt.require_native_local_scope()?;
                                // Only mark dispatched when the active turn atomically accepted
                                // mid-turn steering; otherwise stay pending for single-flight drain.
                                if km
                                    .try_steer_turn(&session_id, content.clone(), images)?
                                    .is_some()
                                {
                                    prompt.status = "dispatched".to_string();
                                }
                            }
                        }
                    } else if !is_busy {
                        // Session is idle: execute immediately if a runtime owns it and no prior
                        // prompt is already pending or dispatching.
                        let has_active_ahead = {
                            let guard = store.state.lock().await;
                            guard.turn_queue.prompts.iter().any(|p| {
                                p.session_id == session_id
                                    && is_active_turn_queue_status(&p.status)
                            })
                        };
                        let can_dispatch_kernel =
                            !is_acp_session_id_prefix(&session_id)
                                && store.get_kernel_manager().is_some();
                        if !has_active_ahead && (acp_client.is_some() || can_dispatch_kernel) {
                            store.dispatch_flint_turn_prompt(&prompt, &events).await?;
                            prompt.status = "dispatched".to_string();
                        }
                    }
                }

                let prompt_id = prompt.id.clone();
                let mut guard = store.state.lock().await;
                guard.turn_queue.prompts.push(prompt.clone());
                guard.turn_queue.prune_terminal();
                let pending_for_session: Vec<FlintTurnQueuePrompt> = guard
                    .turn_queue
                    .prompts
                    .iter()
                    .filter(|p| p.session_id == session_id && p.status != "cancelled")
                    .map(FlintTurnQueuePrompt::public_view)
                    .collect();
                drop(guard);
                store
                    .persist_state_json("turn_queue.json", "turn queue", |s| {
                        to_json(&s.turn_queue, "turn queue")
                    })
                    .await?;

                events.emit("flint://turn-queue-updated", json!(pending_for_session));

                // Close the busy-snapshot / completion-event race: if the previous turn finished
                // before this pending prompt entered the queue (or rejected late steering), wake
                // the single-flight drainer right away so the prompt is never stranded.
                if prompt.status == "pending"
                    && has_runtime
                    && !store.is_session_actively_running(&session_id)
                {
                    store
                        .drain_flint_turn_queue_for_session(&session_id, &events)
                        .await;
                    let guard = store.state.lock().await;
                    if let Some(updated) = guard
                        .turn_queue
                        .prompts
                        .iter()
                        .find(|p| p.id == prompt_id)
                        .cloned()
                    {
                        prompt = updated;
                    }
                }

                to_json(&prompt.public_view(), "flint turn queue prompt")
            }
        });
    }

    // 2. flint_turn_queue_list
    {
        let store = Arc::clone(&store);
        router.register("flint_turn_queue_list", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let session_id = get_non_empty_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?;
                let guard = store.state.lock().await;
                let mut items: Vec<FlintTurnQueuePrompt> = guard
                    .turn_queue
                    .prompts
                    .iter()
                    .filter(|p| p.session_id == session_id && p.status != "cancelled")
                    .map(FlintTurnQueuePrompt::public_view)
                    .collect();
                items.sort_by(|a, b| a.created_at.cmp(&b.created_at));
                to_json(&items, "flint turn queue list")
            }
        });
    }

    // 3. flint_turn_queue_cancel
    {
        let store = Arc::clone(&store);
        router.register("flint_turn_queue_cancel", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let message_id = get_non_empty_str(req, &["messageId", "message_id"])
                    .ok_or_else(|| "Missing 'messageId' parameter".to_string())?;
                let mut guard = store.state.lock().await;
                let mut cancelled_prompt: Option<FlintTurnQueuePrompt> = None;
                for item in &mut guard.turn_queue.prompts {
                    if item.id == message_id && item.status == "pending" {
                        item.status = "cancelled".to_string();
                        if item.is_delivery() {
                            item.content = item.display_text().to_owned();
                        }
                        cancelled_prompt = Some(item.clone());
                        break;
                    }
                }
                if let Some(prompt) = cancelled_prompt {
                    let sid = prompt.session_id.clone();
                    guard.turn_queue.prune_terminal();
                    let mut published: Vec<FlintTurnQueuePrompt> = guard
                        .turn_queue
                        .prompts
                        .iter()
                        .filter(|p| p.session_id == sid && p.status != "cancelled")
                        .map(FlintTurnQueuePrompt::public_view)
                        .collect();
                    published.push(prompt.public_view());
                    drop(guard);
                    store
                        .persist_state_json("turn_queue.json", "turn queue", |s| {
                            to_json(&s.turn_queue, "turn queue")
                        })
                        .await?;
                    events.emit("flint://turn-queue-updated", json!(published));
                    Ok(Value::Bool(true))
                } else {
                    Ok(Value::Bool(false))
                }
            }
        });
    }

    // 4. flint_turn_queue_set_mode
    {
        let store = Arc::clone(&store);
        router.register("flint_turn_queue_set_mode", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let message_id = get_non_empty_str(req, &["messageId", "message_id"])
                    .ok_or_else(|| "Missing 'messageId' parameter".to_string())?;
                let mode = match get_non_empty_str(req, &["mode"]) {
                    Some("steer") => "steer",
                    Some("queue") => "queue",
                    Some(other) => return Err(format!("Invalid turn queue mode: '{other}'")),
                    None => return Err("Missing 'mode' parameter".to_string()),
                };
                let interrupt_active =
                    get_bool(req, &["interruptActive", "interrupt_active"]).unwrap_or(false);

                let target_prompt = {
                    let mut guard = store.state.lock().await;
                    let pos = guard
                        .turn_queue
                        .prompts
                        .iter()
                        .position(|item| item.id == message_id && item.status == "pending");
                    if let Some(idx) = pos {
                        if guard.turn_queue.prompts[idx].is_delivery() {
                            return Err("Chief delivery cannot interrupt an active dialog".into());
                        }
                        if interrupt_active {
                            let mut item = guard.turn_queue.prompts.remove(idx);
                            item.mode = "queue".to_string();
                            // Insert ahead of other pending prompts for this session so drain picks it first.
                            let insert_at = guard
                                .turn_queue
                                .prompts
                                .iter()
                                .position(|p| p.session_id == item.session_id && p.status == "pending")
                                .unwrap_or(guard.turn_queue.prompts.len());
                            guard.turn_queue.prompts.insert(insert_at, item.clone());
                            Some(item)
                        } else {
                            let item = &mut guard.turn_queue.prompts[idx];
                            item.mode = mode.to_string();
                            Some(item.clone())
                        }
                    } else {
                        None
                    }
                };

                let Some(mut prompt) = target_prompt else {
                    return Ok(Value::Null);
                };
                let sid = prompt.session_id.clone();

                let has_runtime = store.get_kernel_manager().is_some()
                    || store.sessions_store.get_acp_bridge().is_some();
                if has_runtime {
                    store.ensure_queue_drain_watcher(events.clone());
                    let is_busy = store.is_session_actively_running(&sid);
                    let (agent_type, ws_id, ws_path, _, _) = store
                        .resolve_session_routing_info(
                            &sid,
                            prompt.workspace_id.as_deref(),
                            prompt.workspace_path.as_deref(),
                        )
                        .await;
                    let acp_client = agent_type
                        .as_deref()
                        .and_then(|a| a.strip_prefix("acp:"))
                        .map(str::trim)
                        .filter(|s| !s.is_empty());

                    if interrupt_active {
                        if is_busy {
                            if acp_client.is_some() {
                                if let Some(acp_bridge) = store.sessions_store.get_acp_bridge() {
                                    let _ = acp_bridge.cancel_session(&sid).await?;
                                }
                            } else if let Some(km) = store.get_kernel_manager() {
                                let _ = km.cancel_turn(&sid);
                            }
                        } else {
                            store.dispatch_flint_turn_prompt(&prompt, &events).await?;
                            prompt.status = "dispatched".to_string();
                        }
                    } else if mode == "steer" {
                        if is_busy {
                            if let Some(client_id) = acp_client {
                                if let (Some(acp_bridge), Some(ws_store)) = (
                                    store.sessions_store.get_acp_bridge(),
                                    store.sessions_store.get_workspace_store(),
                                ) {
                                    if acp_bridge
                                        .steer_session(
                                            &ws_store,
                                            client_id,
                                            &sid,
                                            ws_id.as_deref(),
                                            ws_path.as_deref(),
                                            &prompt.content,
                                        )
                                        .await?
                                    {
                                        prompt.status = "dispatched".to_string();
                                    }
                                }
                            } else if let Some(km) = store.get_kernel_manager() {
                                let images = crate::kernel::extract_image_parts(&json!({
                                    "imageContexts": prompt.image_contexts
                                }));
                                prompt.require_native_local_scope()?;
                                km.steer_turn(&sid, prompt.content.clone(), images)?;
                                prompt.status = "dispatched".to_string();
                            }
                        } else {
                            store.dispatch_flint_turn_prompt(&prompt, &events).await?;
                            prompt.status = "dispatched".to_string();
                        }
                    }
                }

                let published: Vec<FlintTurnQueuePrompt> = {
                    let mut guard = store.state.lock().await;
                    if prompt.status == "dispatched" {
                        for item in &mut guard.turn_queue.prompts {
                            if item.id == prompt.id {
                                item.status = "dispatched".to_string();
                                break;
                            }
                        }
                    }
                    guard.turn_queue.prune_terminal();
                    guard
                        .turn_queue
                        .prompts
                        .iter()
                        .filter(|p| p.session_id == sid && p.status != "cancelled")
                        .map(FlintTurnQueuePrompt::public_view)
                        .collect()
                };
                store
                    .persist_state_json("turn_queue.json", "turn queue", |s| {
                        to_json(&s.turn_queue, "turn queue")
                    })
                    .await?;
                events.emit("flint://turn-queue-updated", json!(published));
                to_json(&prompt.public_view(), "flint turn queue prompt")
            }
        });
    }

    // 5. flint_worker_list
    {
        let store = Arc::clone(&store);
        router.register("flint_worker_list", move |_params, _events| {
            let store = Arc::clone(&store);
            async move {
                let guard = store.state.lock().await;
                let mut workers = guard.workers.workers.clone();
                workers.sort_by(|a, b| {
                    a.started_at
                        .cmp(&b.started_at)
                        .then_with(|| a.id.cmp(&b.id))
                });
                to_json(&workers, "flint workers")
            }
        });
    }

    // 6. flint_worker_dispatch
    {
        let store = Arc::clone(&store);
        router.register("flint_worker_dispatch", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let title = get_non_empty_str(req, &["title"])
                    .ok_or_else(|| "Worker title is required".to_string())?
                    .to_string();
                let worker_id = get_non_empty_str(req, &["workerId", "worker_id"])
                    .map(ToOwned::to_owned)
                    .unwrap_or_else(|| Uuid::new_v4().to_string());
                let now = now_iso();
                let worker = FlintWorkerRecord {
                    id: worker_id.clone(),
                    item_id: get_non_empty_str(req, &["itemId", "item_id"]).map(ToOwned::to_owned),
                    title,
                    status: "starting".to_string(),
                    session_id: get_non_empty_str(req, &["sessionId", "session_id"])
                        .map(ToOwned::to_owned),
                    workspace_id: get_non_empty_str(req, &["workspaceId", "workspace_id"])
                        .map(ToOwned::to_owned),
                    worktree_path: get_non_empty_str(req, &["worktreePath", "worktree_path"])
                        .map(ToOwned::to_owned),
                    branch: get_non_empty_str(req, &["branch"]).map(ToOwned::to_owned),
                    engine: get_non_empty_str(req, &["engine"])
                        .unwrap_or("Standard")
                        .to_string(),
                    last_report: get_non_empty_str(req, &["prompt"]).map(ToOwned::to_owned),
                    started_at: now.clone(),
                    updated_at: now,
                };
                let mut guard = store.state.lock().await;
                if guard.workers.workers.iter().any(|w| w.id == worker_id) {
                    return Err(format!("Worker attempt is already registered: {worker_id}"));
                }
                guard.workers.workers.push(worker.clone());
                guard.workers.prune_terminal();
                drop(guard);
                store
                    .persist_state_json("workers.json", "flint workers", |s| {
                        to_json(&s.workers, "flint workers")
                    })
                    .await?;

                events.emit("flint://worker-updated", json!(worker));
                to_json(&worker, "flint worker")
            }
        });
    }

    // 7. flint_worker_steer
    {
        let store = Arc::clone(&store);
        router.register("flint_worker_steer", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let worker_id = get_non_empty_str(req, &["workerId", "worker_id"])
                    .ok_or_else(|| "Missing 'workerId' parameter".to_string())?;
                let content = get_non_empty_str(req, &["content"])
                    .ok_or_else(|| "Missing 'content' parameter".to_string())?
                    .to_string();
                let mut guard = store.state.lock().await;
                let mut updated: Option<FlintWorkerRecord> = None;
                for worker in &mut guard.workers.workers {
                    if worker.id == worker_id {
                        if matches!(
                            worker.status.as_str(),
                            "completed" | "failed" | "stopped"
                        ) {
                            return Ok(Value::Bool(false));
                        }
                        worker.status = "working".to_string();
                        worker.last_report = Some(content);
                        worker.updated_at = now_iso();
                        updated = Some(worker.clone());
                        break;
                    }
                }
                if let Some(worker) = updated {
                    drop(guard);
                    store
                        .persist_state_json("workers.json", "flint workers", |s| {
                            to_json(&s.workers, "flint workers")
                        })
                        .await?;
                    events.emit("flint://worker-updated", json!(worker));
                    Ok(Value::Bool(true))
                } else {
                    Ok(Value::Bool(false))
                }
            }
        });
    }

    // 8. flint_worker_stop
    {
        let store = Arc::clone(&store);
        router.register("flint_worker_stop", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let worker_id = get_non_empty_str(req, &["workerId", "worker_id"])
                    .ok_or_else(|| "Missing 'workerId' parameter".to_string())?;
                let mut guard = store.state.lock().await;
                let mut updated: Option<FlintWorkerRecord> = None;
                for worker in &mut guard.workers.workers {
                    if worker.id == worker_id {
                        if matches!(
                            worker.status.as_str(),
                            "completed" | "failed" | "stopped"
                        ) {
                            return Ok(Value::Bool(false));
                        }
                        worker.status = "stopped".to_string();
                        worker.updated_at = now_iso();
                        updated = Some(worker.clone());
                        break;
                    }
                }
                if let Some(worker) = updated {
                    guard.workers.prune_terminal();
                    drop(guard);
                    store
                        .persist_state_json("workers.json", "flint workers", |s| {
                            to_json(&s.workers, "flint workers")
                        })
                        .await?;
                    events.emit("flint://worker-updated", json!(worker));
                    Ok(Value::Bool(true))
                } else {
                    Ok(Value::Bool(false))
                }
            }
        });
    }

    // 9. btw_ask_stream
    {
        let store = Arc::clone(&store);
        router.register("btw_ask_stream", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let request_id = get_non_empty_str(req, &["requestId", "request_id"])
                    .ok_or_else(|| "requestId is required".to_string())?
                    .to_string();
                let session_id = get_non_empty_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "sessionId is required".to_string())?
                    .to_string();
                let question = get_non_empty_str(req, &["question"])
                    .ok_or_else(|| "question is required".to_string())?
                    .to_string();
                let child_session_id =
                    get_non_empty_str(req, &["childSessionId", "child_session_id"])
                        .ok_or_else(|| "childSessionId is required".to_string())?
                        .to_string();
                let user_message_metadata = req
                    .get("userMessageMetadata")
                    .or_else(|| req.get("user_message_metadata"))
                    .cloned();
                let image_parts = chat_ai_streams::extract_btw_image_parts(req);

                let km = store.get_kernel_manager();
                let kernel_sessions_root = km
                    .as_ref()
                    .map(|k| k.sessions_root().to_path_buf())
                    .unwrap_or_else(|| store.base_dir.join("kernel_sessions"));

                let parent_meta = store
                    .load_session_metadata_and_turns(req, &session_id)
                    .await
                    .ok()
                    .flatten()
                    .map(|(meta, _)| meta);
                let workdir = parent_meta
                    .as_ref()
                    .and_then(|m| m.workspace_path.as_deref())
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(PathBuf::from)
                    .filter(|p| p.is_dir())
                    .unwrap_or_else(|| store.base_dir.clone());
                let parent_model_name = parent_meta
                    .as_ref()
                    .map(|m| m.model_name.as_str())
                    .filter(|s| !s.trim().is_empty());

                let (requested_model, reasoning_override) =
                    chat_ai_streams::extract_btw_model_request(req, parent_model_name);
                let resolved_model = chat_ai_streams::resolve_catalog_model(
                    &store.config_store,
                    km.as_ref(),
                    &[requested_model.as_str(), "primary"],
                )
                .await;

                let cancel = CancellationToken::new();

                if let Some(resolved) = resolved_model {
                    let seed_entries = tokio::task::spawn_blocking({
                        let root = kernel_sessions_root.clone();
                        let pid = session_id.clone();
                        move || chat_ai_streams::load_parent_seed_entries(&root, &pid)
                    })
                    .await
                    .unwrap_or_default();

                    let prepared = chat_ai_streams::prepare_ephemeral_btw_session(
                        &child_session_id,
                        &question,
                        user_message_metadata,
                        workdir,
                        seed_entries,
                        &resolved,
                        reasoning_override,
                        events.clone(),
                    )?;

                    let handle = chat_ai_streams::ActiveBtwHandle {
                        child_session_id: child_session_id.clone(),
                        queue: Some(prepared.queue.clone()),
                        cancel: cancel.clone(),
                    };
                    {
                        let mut guard = store.state.lock().await;
                        guard.active_btw_requests.insert(request_id.clone(), handle);
                        guard.messages_processed = guard.messages_processed.saturating_add(1);
                    }

                    let store_bg = Arc::clone(&store);
                    let req_id_bg = request_id.clone();
                    let mut session = prepared.session;
                    let queue_bg = prepared.queue;
                    tokio::spawn(async move {
                        let cancel_watcher = {
                            let cancel = cancel.clone();
                            let queue = queue_bg.clone();
                            tokio::spawn(async move {
                                cancel.cancelled().await;
                                queue.cancel();
                            })
                        };
                        let _outcome = session.submit_turn(question, image_parts).await;
                        cancel_watcher.abort();
                        store_bg
                            .state
                            .lock()
                            .await
                            .active_btw_requests
                            .remove(&req_id_bg);
                    });

                    Ok(json!({
                        "ok": true,
                        "modelTarget": prepared.model_target
                    }))
                } else {
                    let handle = chat_ai_streams::ActiveBtwHandle {
                        child_session_id: child_session_id.clone(),
                        queue: None,
                        cancel: cancel.clone(),
                    };
                    {
                        let mut guard = store.state.lock().await;
                        guard.active_btw_requests.insert(request_id.clone(), handle);
                        guard.messages_processed = guard.messages_processed.saturating_add(1);
                    }
                    let turn_id = format!("btw-turn-{}", Uuid::new_v4().simple());
                    events.emit(
                        "agentic://dialog-turn-started",
                        json!({
                            "sessionId": child_session_id,
                            "parentSessionId": session_id,
                            "turnId": turn_id,
                            "requestId": request_id,
                            "userInput": question
                        }),
                    );
                    events.emit(
                        "agentic://dialog-turn-failed",
                        json!({
                            "sessionId": child_session_id,
                            "turnId": turn_id,
                            "requestId": request_id,
                            "error": "No configured AI model available for /btw",
                            "errorType": "configuration"
                        }),
                    );
                    Ok(json!({
                        "ok": true,
                        "modelTarget": Value::Null
                    }))
                }
            }
        });
    }

    // 10. btw_cancel
    {
        let store = Arc::clone(&store);
        router.register("btw_cancel", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let request_id = get_non_empty_str(req, &["requestId", "request_id"])
                    .ok_or_else(|| "requestId is required".to_string())?;
                let removed = store
                    .state
                    .lock()
                    .await
                    .active_btw_requests
                    .remove(request_id);
                if let Some(handle) = removed {
                    handle.cancel_now();
                    if let Some(km) = store.get_kernel_manager() {
                        let _ = km.cancel_turn(&handle.child_session_id);
                    }
                }
                Ok(Value::Null)
            }
        });
    }

    // 11. editor_ai_stream
    {
        let store = Arc::clone(&store);
        router.register("editor_ai_stream", move |params, events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let request_id = get_non_empty_str(req, &["requestId", "request_id"])
                    .ok_or_else(|| "requestId is required".to_string())?
                    .to_string();
                let Some(prompt) = get_non_empty_str(req, &["prompt"]).map(str::to_string) else {
                    let error_msg = "prompt is required".to_string();
                    events.emit(
                        "editor-ai://error",
                        json!({
                            "requestId": request_id,
                            "error": error_msg
                        }),
                    );
                    return Err(error_msg);
                };
                let requested_model = get_non_empty_str(req, &["modelId", "model_id"])
                    .unwrap_or("primary")
                    .to_string();

                let cancel = CancellationToken::new();
                {
                    let mut guard = store.state.lock().await;
                    guard
                        .active_editor_ai_requests
                        .insert(request_id.clone(), cancel.clone());
                    guard.messages_processed = guard.messages_processed.saturating_add(1);
                }

                let store_bg = Arc::clone(&store);
                let req_id_bg = request_id.clone();
                let events_bg = events.clone();
                tokio::spawn(async move {
                    let km = store_bg.get_kernel_manager();
                    let resolved = chat_ai_streams::resolve_catalog_model(
                        &store_bg.config_store,
                        km.as_ref(),
                        &[requested_model.as_str(), "primary"],
                    )
                    .await;
                    match resolved {
                        Some(model_cfg) => {
                            chat_ai_streams::run_editor_ai_stream_once(
                                req_id_bg.clone(),
                                prompt,
                                model_cfg,
                                store_bg.base_dir.clone(),
                                cancel,
                                events_bg,
                            )
                            .await;
                        }
                        None => {
                            if !cancel.is_cancelled() {
                                events_bg.emit(
                                    "editor-ai://error",
                                    json!({
                                        "requestId": req_id_bg,
                                        "error": "Failed to create AI client: no configured AI model available"
                                    }),
                                );
                            }
                        }
                    }
                    store_bg
                        .state
                        .lock()
                        .await
                        .active_editor_ai_requests
                        .remove(&req_id_bg);
                });

                Ok(json!({ "ok": true }))
            }
        });
    }

    // 12. editor_ai_cancel
    {
        let store = Arc::clone(&store);
        router.register("editor_ai_cancel", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let request_id = get_non_empty_str(req, &["requestId", "request_id"])
                    .ok_or_else(|| "requestId is required".to_string())?;
                if let Some(token) = store
                    .state
                    .lock()
                    .await
                    .active_editor_ai_requests
                    .remove(request_id)
                {
                    token.cancel();
                }
                Ok(Value::Null)
            }
        });
    }

    // 13. flint_mcp_server_status
    router.register("flint_mcp_server_status", |_params, _events| async move {
        Ok(json!({
            "running": false,
            "memoryToolsEnabled": true,
            "superAgentToolsEnabled": true
        }))
    });

    // 14. flint_mcp_build_injection
    router.register("flint_mcp_build_injection", |params, _events| async move {
        let req = unwrap_request(&params);
        let harness = get_non_empty_str(req, &["harness"])
            .ok_or_else(|| "Missing 'harness' parameter".to_string())?;
        let workspace_root = get_non_empty_str(req, &["workspaceRoot", "workspace_root"])
            .ok_or_else(|| "Missing 'workspaceRoot' parameter".to_string())?;
        let prefer_http = get_bool(req, &["preferHttp", "prefer_http"]).unwrap_or(false);
        let transport = if prefer_http { "http" } else { "stdio" };
        let mut env = BTreeMap::new();
        env.insert("FLINT_WORKSPACE_ROOT".to_string(), workspace_root.to_string());
        let (config_path, format) = match harness.to_ascii_lowercase().as_str() {
            "claude" | "claude-code" | "claude_code" => (Some(".mcp.json"), "json"),
            "codex" => (Some(".codex/config.toml"), "toml"),
            "opencode" => (Some("opencode.json"), "json"),
            _ => (None, "cli"),
        };
        let mut out = json!({
            "harness": harness,
            "serverName": "flint-orchestration",
            "transport": transport,
            "command": "flint-mcp",
            "args": ["--workspace", workspace_root],
            "env": env,
            "format": format
        });
        if let Some(cfg_path) = config_path {
            out["configPath"] = Value::String(cfg_path.to_string());
        }
        Ok(out)
    });
}

// ============================================================================
// Domain 3F: Git Agent Commit Message Generation (3 commands)
// ============================================================================

#[derive(Debug, Clone)]
struct AnalyzedRepoChanges {
    title: String,
    body: Option<String>,
    footer: Option<String>,
    full_message: String,
    commit_type: &'static str,
    scope: Option<String>,
    confidence: f64,
    total_additions: usize,
    total_deletions: usize,
    file_changes: Vec<Value>,
    affected_modules: Vec<String>,
    change_patterns: Vec<&'static str>,
}

async fn analyze_git_changes_for_commit(
    repo_path: &str,
    options: Option<&Value>,
) -> Result<AnalyzedRepoChanges, String> {
    let trimmed = repo_path.trim();
    if trimmed.is_empty() {
        return Err("Missing 'repoPath' parameter".to_string());
    }
    let repo_dir = Path::new(trimmed);
    if !repo_dir.is_dir() {
        return Err(format!("Repository directory does not exist: '{trimmed}'"));
    }

    let status_out = Command::new("git")
        .args(["status", "--porcelain"])
        .current_dir(repo_dir)
        .output()
        .await
        .map_err(|err| format!("Failed to invoke git status: {err}"))?;
    if !status_out.status.success() {
        let stderr = String::from_utf8_lossy(&status_out.stderr);
        return Err(format!("git status failed: {}", stderr.trim()));
    }

    let mut numstat_map: HashMap<String, (usize, usize)> = HashMap::new();
    for args in [&["diff", "--numstat"][..], &["diff", "--cached", "--numstat"][..]] {
        if let Ok(out) = Command::new("git")
            .args(args)
            .current_dir(repo_dir)
            .output()
            .await
        {
            if out.status.success() {
                let text = String::from_utf8_lossy(&out.stdout);
                for line in text.lines() {
                    let parts: Vec<&str> = line.split('\t').collect();
                    if parts.len() >= 3 {
                        let add = parts[0].parse::<usize>().unwrap_or(0);
                        let del = parts[1].parse::<usize>().unwrap_or(0);
                        let entry = numstat_map.entry(parts[2].to_string()).or_insert((0, 0));
                        entry.0 = entry.0.saturating_add(add);
                        entry.1 = entry.1.saturating_add(del);
                    }
                }
            }
        }
    }

    let status_text = String::from_utf8_lossy(&status_out.stdout);
    let mut file_changes = Vec::new();
    let mut modules: BTreeSet<String> = BTreeSet::new();
    let mut total_additions: usize = 0;
    let mut total_deletions: usize = 0;
    let mut has_docs = false;
    let mut has_tests = false;
    let mut has_config = false;
    let mut has_code = false;
    let mut has_added = false;

    for line in status_text.lines() {
        if line.len() < 4 {
            continue;
        }
        let code = &line[..2];
        let raw_path = line[3..].trim();
        let path = raw_path
            .rsplit_once(" -> ")
            .map_or(raw_path, |(_, dest)| dest)
            .trim_matches('"');
        if path.is_empty() {
            continue;
        }
        let change_type = if code.contains('R') {
            "Renamed"
        } else if code.contains('D') {
            "Deleted"
        } else if code.contains('A') || code == "??" {
            has_added = true;
            "Added"
        } else {
            "Modified"
        };
        let (add, del) = numstat_map.get(path).copied().unwrap_or((0, 0));
        total_additions = total_additions.saturating_add(add);
        total_deletions = total_deletions.saturating_add(del);

        let file_type = Path::new(path)
            .extension()
            .and_then(|e| e.to_str())
            .unwrap_or("file")
            .to_ascii_lowercase();
        let lower_path = path.to_ascii_lowercase();
        if matches!(file_type.as_str(), "md" | "mdx" | "txt" | "rst") || lower_path.contains("docs/") {
            has_docs = true;
        } else if lower_path.contains("test") || lower_path.contains("spec") {
            has_tests = true;
        } else if matches!(file_type.as_str(), "json" | "toml" | "yaml" | "yml" | "ini") {
            has_config = true;
        } else {
            has_code = true;
        }

        if let Some(first_seg) = path.split('/').next().filter(|s| !s.is_empty() && *s != path) {
            modules.insert(first_seg.to_string());
        }

        file_changes.push(json!({
            "path": path,
            "changeType": change_type,
            "additions": add,
            "deletions": del,
            "fileType": file_type
        }));
    }

    let mut change_patterns = Vec::new();
    if has_added && has_code {
        change_patterns.push("FeatureAddition");
    }
    if has_docs {
        change_patterns.push("DocumentationUpdate");
    }
    if has_tests {
        change_patterns.push("TestUpdate");
    }
    if has_config {
        change_patterns.push("ConfigChange");
    }
    if change_patterns.is_empty() && !file_changes.is_empty() {
        change_patterns.push("Refactoring");
    }

    let commit_type: &'static str = if has_docs && !has_code && !has_tests {
        "Docs"
    } else if has_tests && !has_code {
        "Test"
    } else if has_config && !has_code {
        "Chore"
    } else if has_added {
        "Feat"
    } else if !file_changes.is_empty() {
        "Refactor"
    } else {
        "Chore"
    };

    let prefix = match commit_type {
        "Feat" => "feat",
        "Fix" => "fix",
        "Docs" => "docs",
        "Style" => "style",
        "Refactor" => "refactor",
        "Perf" => "perf",
        "Test" => "test",
        "CI" => "ci",
        "Revert" => "revert",
        _ => "chore",
    };

    let affected_modules: Vec<String> = modules.into_iter().collect();
    let scope = (affected_modules.len() == 1).then(|| affected_modules[0].clone());

    let format = options
        .and_then(|o| get_non_empty_str(o, &["format"]))
        .unwrap_or("Conventional");
    let language = options
        .and_then(|o| get_non_empty_str(o, &["language"]))
        .unwrap_or("English");
    let include_body = options
        .and_then(|o| get_bool(o, &["includeBody", "include_body"]))
        .unwrap_or(false);
    let max_title_len = options
        .and_then(|o| get_usize(o, &["maxTitleLength", "max_title_length"]))
        .unwrap_or(72)
        .clamp(24, 120);

    let summary_text = if file_changes.is_empty() {
        if language == "Chinese" {
            "更新工作区变更".to_string()
        } else {
            "update workspace changes".to_string()
        }
    } else if file_changes.len() == 1 {
        let single_path = file_changes[0]["path"].as_str().unwrap_or("file");
        let base_name = Path::new(single_path)
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or(single_path);
        if language == "Chinese" {
            format!("更新 {base_name}")
        } else {
            format!("update {base_name}")
        }
    } else if language == "Chinese" {
        format!("更新 {} 个文件", file_changes.len())
    } else {
        format!("update {} files", file_changes.len())
    };

    let raw_title = if format == "Simple" {
        summary_text
    } else if let Some(ref sc) = scope {
        format!("{prefix}({sc}): {summary_text}")
    } else {
        format!("{prefix}: {summary_text}")
    };
    let title: String = raw_title.chars().take(max_title_len).collect();

    let body = if include_body && !file_changes.is_empty() {
        let lines: Vec<String> = file_changes
            .iter()
            .take(20)
            .filter_map(|fc| {
                let p = fc["path"].as_str()?;
                let ct = fc["changeType"].as_str().unwrap_or("Modified");
                Some(format!("- [{ct}] {p}"))
            })
            .collect();
        Some(lines.join("\n"))
    } else {
        None
    };

    let full_message = match &body {
        Some(b) if !b.is_empty() => format!("{title}\n\n{b}"),
        _ => title.clone(),
    };

    let confidence = if file_changes.is_empty() { 0.35 } else { 0.85 };

    Ok(AnalyzedRepoChanges {
        title,
        body,
        footer: None,
        full_message,
        commit_type,
        scope,
        confidence,
        total_additions,
        total_deletions,
        file_changes,
        affected_modules,
        change_patterns,
    })
}

async fn generate_commit_message_prefer_llm(
    store: &ChatAiStore,
    repo_path: &str,
    options: Option<&Value>,
) -> Result<AnalyzedRepoChanges, String> {
    let mut analyzed = analyze_git_changes_for_commit(repo_path, options).await?;
    let km = store.get_kernel_manager();
    if let Some(llm) = chat_ai_streams::try_generate_commit_message_with_llm(
        &store.config_store,
        km.as_ref(),
        Path::new(repo_path.trim()),
        &analyzed.file_changes,
        analyzed.total_additions as u64,
        analyzed.total_deletions as u64,
        options,
    )
    .await
    {
        analyzed.title = llm.title;
        analyzed.body = llm.body;
        analyzed.footer = llm.footer;
        analyzed.full_message = llm.full_message;
        analyzed.commit_type = llm.commit_type;
        analyzed.scope = llm.scope;
        analyzed.confidence = llm.confidence;
    }
    Ok(analyzed)
}

fn commit_message_to_json(analyzed: &AnalyzedRepoChanges) -> Value {
    let mut obj = json!({
        "title": analyzed.title,
        "fullMessage": analyzed.full_message,
        "commitType": analyzed.commit_type,
        "confidence": analyzed.confidence,
        "changesSummary": {
            "totalAdditions": analyzed.total_additions,
            "totalDeletions": analyzed.total_deletions,
            "filesChanged": analyzed.file_changes.len(),
            "fileChanges": analyzed.file_changes,
            "affectedModules": analyzed.affected_modules,
            "changePatterns": analyzed.change_patterns
        }
    });
    if let Some(ref body) = analyzed.body {
        obj["body"] = Value::String(body.clone());
    }
    if let Some(ref footer) = analyzed.footer {
        obj["footer"] = Value::String(footer.clone());
    }
    if let Some(ref scope) = analyzed.scope {
        obj["scope"] = Value::String(scope.clone());
    }
    obj
}

fn register_git_commit_commands(router: &mut DaemonRouter, store: Arc<ChatAiStore>) {
    {
        let store = Arc::clone(&store);
        router.register("generate_commit_message", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let repo_path = get_non_empty_str(req, &["repoPath", "repo_path"])
                    .ok_or_else(|| "Missing 'repoPath' parameter".to_string())?;
                let options = req.get("options").filter(|v| v.is_object());
                let analyzed = generate_commit_message_prefer_llm(&store, repo_path, options).await?;
                Ok(commit_message_to_json(&analyzed))
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("quick_commit_message", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let repo_path = get_non_empty_str(req, &["repoPath", "repo_path"])
                    .ok_or_else(|| "Missing 'repoPath' parameter".to_string())?;
                let analyzed = generate_commit_message_prefer_llm(&store, repo_path, None).await?;
                Ok(commit_message_to_json(&analyzed))
            }
        });
    }

    {
        let store = Arc::clone(&store);
        router.register("preview_commit_message", move |params, _events| {
            let store = Arc::clone(&store);
            async move {
                let req = unwrap_request(&params);
                let repo_path = get_non_empty_str(req, &["repoPath", "repo_path"])
                    .ok_or_else(|| "Missing 'repoPath' parameter".to_string())?;
                let analyzed = generate_commit_message_prefer_llm(&store, repo_path, None).await?;
                let mut out = json!({
                    "title": analyzed.title,
                    "commitType": analyzed.commit_type,
                    "confidence": analyzed.confidence,
                    "filesChanged": analyzed.file_changes.len(),
                    "additions": analyzed.total_additions,
                    "deletions": analyzed.total_deletions
                });
                if let Some(scope) = analyzed.scope {
                    out["scope"] = Value::String(scope);
                }
                Ok(out)
            }
        });
    }
}

// ============================================================================
// Public Registration Entrypoints
// ============================================================================

/// Registers all 111 `chat_ai` daemon JSON-RPC commands using an explicit [`ChatAiStore`].
pub fn register_chat_ai_commands_with_store(router: &mut DaemonRouter, store: Arc<ChatAiStore>) {
    register_ai_catalog_commands(router, Arc::clone(&store));
    register_credentials_and_auth_commands(router, Arc::clone(&store));
    register_channel_sync_commands(router, Arc::clone(&store));
    register_queue_and_tools_commands(router, Arc::clone(&store));
    register_session_lifecycle_commands(router, Arc::clone(&store));
    register_permissions_and_checkpoints_commands(router, Arc::clone(&store));
    register_orchestration_and_stream_commands(router, Arc::clone(&store));
    register_git_commit_commands(router, store);
}

/// Registers all 111 `chat_ai` daemon JSON-RPC commands backed by `config_store`
/// and `sessions_store`.
pub fn register_chat_ai_commands(
    router: &mut DaemonRouter,
    config_store: Arc<ConfigStore>,
    sessions_store: Arc<SessionStore>,
) {
    register_chat_ai_commands_with_extensions(router, config_store, sessions_store, None);
}

pub fn register_chat_ai_commands_with_extensions(
    router: &mut DaemonRouter,
    config_store: Arc<ConfigStore>,
    sessions_store: Arc<SessionStore>,
    extensions_store: Option<Arc<crate::extensions::ExtensionsStore>>,
) {
    register_chat_ai_commands_with_runtime(router, config_store, sessions_store, extensions_store, None);
}

pub fn register_chat_ai_commands_with_runtime(
    router: &mut DaemonRouter,
    config_store: Arc<ConfigStore>,
    sessions_store: Arc<SessionStore>,
    extensions_store: Option<Arc<crate::extensions::ExtensionsStore>>,
    kernel_manager: Option<Arc<crate::kernel::DaemonKernelManager>>,
) {
    let store = Arc::new(ChatAiStore::from_stores(config_store, sessions_store));
    if let Some(ext) = extensions_store {
        store.attach_extensions_store(ext);
    }
    if let Some(km) = kernel_manager {
        store.attach_kernel_manager(km);
    }
    register_chat_ai_commands_with_store(router, store);
}

fn enrich_acp_replay_event(name: &str, payload: &mut Value) {
    if name == "agentic://dialog-turn-started" {
        payload["turnIndex"] = Value::Null;
    } else if name == "agentic://model-round-started" {
        payload["renderHints"] = json!({ "disableExploreGrouping": true });
    }
}

fn project_agentic_events_for_frontend(
    events: Vec<openbitfun_events::AgenticEvent>,
    is_acp: bool,
) -> Vec<Value> {
    events
        .into_iter()
        .filter_map(openbitfun_events::project_agentic_frontend_event)
        .map(|mut event| {
            if is_acp {
                enrich_acp_replay_event(&event.event_name, &mut event.payload);
            }
            json!({
                "eventName": event.event_name,
                "payload": event.payload,
            })
        })
        .collect()
}

// ============================================================================
// Unit Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use crate::DaemonEventBus;
    use std::collections::HashSet;
    use std::sync::atomic::{AtomicUsize, Ordering};

    static TEST_SEQ: AtomicUsize = AtomicUsize::new(0);

    struct TestHarness {
        base_dir: PathBuf,
        router: DaemonRouter,
        events: DaemonEventBus,
        config_store: Arc<ConfigStore>,
    }

    impl TestHarness {
        fn new(label: &str) -> Self {
            let seq = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
            let base_dir = std::env::temp_dir().join(format!(
                "flint-daemon-chat-ai-{label}-{}-{seq}",
                std::process::id()
            ));
            let _ = fs::remove_dir_all(&base_dir);
            fs::create_dir_all(&base_dir).expect("create test base dir");

            let config_store = Arc::new(ConfigStore::new(
                base_dir.join("config").join("app.json"),
            ));
            let sessions_store = Arc::new(SessionStore::new(base_dir.join("sessions")));
            let mut router = DaemonRouter::new();
            register_chat_ai_commands(
                &mut router,
                Arc::clone(&config_store),
                sessions_store,
            );
            Self {
                base_dir,
                router,
                events: DaemonEventBus::new(64),
                config_store,
            }
        }

        async fn call(&self, method: &str, params: Value) -> Value {
            let resp = self
                .router
                .dispatch(method, params, self.events.clone())
                .await;
            assert!(
                resp.error.is_none(),
                "command '{method}' failed unexpectedly: {:?}",
                resp.error
            );
            resp.result.expect("expected result value")
        }

        async fn call_err(&self, method: &str, params: Value) -> String {
            let resp = self
                .router
                .dispatch(method, params, self.events.clone())
                .await;
            resp.error
                .unwrap_or_else(|| panic!("expected command '{method}' to fail, got {:?}", resp.result))
                .message
        }
    }

    impl Drop for TestHarness {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.base_dir);
        }
    }

    #[tokio::test]
    async fn init_workspace_id_submits_the_prompt_only_for_native_local_sessions() {
        use axum::{routing::post, Json, Router};

        let mut h = TestHarness::new("init-routing");
        let roots = crate::config::FlintStorageRoots::from_test_root(h.base_dir.clone());
        let workspaces = Arc::new(crate::workspace::WorkspaceStore::with_roots(roots.clone()));
        let project = h.base_dir.join("project");
        fs::create_dir(&project).unwrap();
        let ws = workspaces.open_path(&project.to_string_lossy()).await.unwrap();
        // Make the active workspace a different directory: success must be
        // bound to the requested id, not the last opened project.
        let other = h.base_dir.join("other");
        fs::create_dir(&other).unwrap();
        workspaces.open_path(&other.to_string_lossy()).await.unwrap();
        let sessions = Arc::new(SessionStore::with_roots(roots.clone(), Some(workspaces.clone())));
        let kernel = Arc::new(crate::kernel::DaemonKernelManager::new(
            h.base_dir.clone(), h.config_store.clone(), workspaces, sessions.clone(),
        ));
        h.router = DaemonRouter::new();
        register_chat_ai_commands_with_runtime(
            &mut h.router, h.config_store.clone(), sessions, None, Some(kernel.clone()),
        );

        // Capture the provider request, not just a turn-started UI event.
        let (tx, mut bodies) = tokio::sync::mpsc::unbounded_channel();
        let app = Router::new().route("/v1/chat/completions", post(move |Json(body): Json<Value>| {
            let tx = tx.clone();
            async move {
                let _ = tx.send(body);
                ([("content-type", "text/event-stream")], concat!(
                    "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"OK\"},\"finish_reason\":null}]}

",
                    "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}

",
                    "data: [DONE]

",
                ))
            }
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}/v1", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        h.config_store.set_path("ai", json!({
            "models": [{"id":"fixture", "provider":"openai-chat", "model_name":"init-fixture",
                        "base_url":base_url, "api_key":"offline", "enabled":true}],
            "default_models":{"primary":"fixture"}
        }), &h.events).await.unwrap();
        h.config_store.set_path("app.language", json!("en-US"), &h.events).await.unwrap();

        kernel.open_session(crate::kernel::OpenKernelSessionRequest {
            session_id: "init-warm".into(),
            workspace_path: Some(other.to_str().unwrap().to_owned()),
            ..Default::default()
        }, h.events.clone()).await.unwrap();
        let mut events = h.events.subscribe();
        let err = h.call_err("run_init_agents_md", json!({ "request": {
            "sessionId":"init-warm", "workspaceId":ws.id
        }})).await;
        assert!(err.contains("already open"), "{err}");
        assert!(kernel.has_session("init-warm")); // refusal must not evict the session
        for (sid, hints, reason) in [
            ("init-acp", json!({"customMetadata":{"provider":"acp"}}), "acp"),
            ("init-remote", json!({"remoteSshHost":"test.invalid"}), "remote"),
            ("init-connection", json!({"remoteConnectionId":"offline"}), "remote"),
            ("init-remote-project", json!({"projectWorkspaceId":"remote-ws-offline"}), "remote"),
            ("init-remote-host", json!({"workspaceHostname":"test.invalid"}), "remote"),
            ("init-rebound", json!({"customMetadata":{"executionTarget":{
                "kind":"existingWorktree", "rootPath":other
            }}}), "does not match"),
            ("init-target", json!({"customMetadata":{"executionTarget":{
                "kind":"remote", "rootPath":project
            }}}), "remote"),
        ] {
            let dir = roots.local_workspace_sessions_dir(&project).join(sid);
            fs::create_dir_all(&dir).unwrap();
            let mut metadata = json!({"schema_version":2, "sessionId":sid, "agentType":"Standard", "workspaceId":ws.id,
                                      "workspacePath":project});
            metadata.as_object_mut().unwrap().extend(hints.as_object().unwrap().clone());
            fs::write(dir.join("metadata.json"), serde_json::to_vec(&metadata).unwrap()).unwrap();
            let err = h.call_err("run_init_agents_md", json!({ "request": {
                "sessionId":sid, "workspaceId":ws.id
            }})).await;
            assert!(err.to_ascii_lowercase().contains(reason), "{err}");
            assert!(!kernel.has_session(sid));
        }
        let err = h.call_err("run_init_agents_md", json!({ "request": {
            "sessionId":"init-unknown", "workspaceId":"not-registered"
        }})).await;
        assert!(err.contains("workspaceId"), "{err}");
        assert!(!kernel.has_session("init-unknown")); // no fallback to the active project
        assert!(matches!(events.try_recv(), Err(tokio::sync::broadcast::error::TryRecvError::Empty)));

        let result = h.call("run_init_agents_md", json!({ "request": {
            "sessionId":"init-local", "workspaceId":ws.id
        }})).await;
        assert_eq!(result["success"], true);
        let body = tokio::time::timeout(std::time::Duration::from_secs(10), bodies.recv())
            .await.expect("no local model request for /init").unwrap();
        assert_eq!(body["model"], "init-fixture");
        let (query, instruction) = build_init_agents_md_prompt(false);
        assert!(!instruction.trim().is_empty() && !query.trim().is_empty());
        let has_prompt = |text: &str| text.contains(instruction) && text.contains(query.as_str());
        assert!(body["messages"].as_array().unwrap().iter().any(|m| {
            m["role"] == "user" && (m["content"].as_str().is_some_and(has_prompt)
                || m["content"].as_array().is_some_and(|parts| parts.iter()
                    .any(|p| p["text"].as_str().is_some_and(has_prompt))))
        }), "model did not receive the /init instructions and query");

        // The UI gets the short query; only the provider gets the full workflow.
        // Let the turn settle before removing the temporary session storage.
        tokio::time::timeout(Duration::from_secs(10), async {
            let mut started = false;
            loop {
                let evt = events.recv().await.unwrap();
                if evt.payload["sessionId"] == "init-local" {
                    assert_ne!(evt.event, "agentic://dialog-turn-failed", "{}", evt.payload);
                    if evt.event == "agentic://dialog-turn-started" {
                        assert_eq!(evt.payload["userInput"], query);
                        assert_eq!(evt.payload["workspaceId"], ws.id);
                        let path = evt.payload["workspacePath"].as_str().unwrap();
                        assert_eq!(fs::canonicalize(path).unwrap(), fs::canonicalize(&project).unwrap());
                        started = true;
                    }
                    if evt.event == "agentic://dialog-turn-completed" {
                        assert!(started);
                        break;
                    }
                }
            }
        }).await.expect("local /init turn did not complete");
        server.abort();
    }

    #[tokio::test]
    async fn init_without_executor_is_explicitly_unavailable() {
        let h = TestHarness::new("init-unavailable");
        let mut rx = h.events.subscribe();
        let err = h.call_err("run_init_agents_md", json!({ "request": {
            "sessionId": "init-offline", "workspacePath": h.base_dir
        }})).await;
        assert!(err.contains("unavailable") && err.contains("executor"), "{err}");
        assert!(matches!(rx.try_recv(), Err(tokio::sync::broadcast::error::TryRecvError::Empty)));
    }

    #[tokio::test]
    async fn interrupted_native_turn_recovery_errors_without_emitting_events() {
        let h = TestHarness::new("recover-native");
        let mut rx = h.events.subscribe();
        let err = h.call_err("recover_interrupted_dialog_turn", json!({ "request": {
            "sessionId": "native-session", "agentType": "Standard", "dialogTurnId": "turn-1"
        }})).await;
        assert!(err.contains("not supported") && err.contains("turn-1"), "{err}");
        assert!(matches!(rx.try_recv(), Err(tokio::sync::broadcast::error::TryRecvError::Empty)));
    }

    #[tokio::test]
    async fn ssh_remote_session_refuses_local_queue_with_only_message_or_host_hint() {
        let h = TestHarness::new("ssh-queue-admission");
        let err = h
            .call_err(
                "manage_dialog_queue",
                json!({"request":{
                    "action":"submit","sessionId":"queue-local","message":{
                        "remote_connection_id":"offline","content":"hello"
                    }
                }}),
            )
            .await;
        assert!(err.contains("refusing local execution"), "{err}");
        let queue = h
            .call("manage_dialog_queue", json!({"sessionId":"queue-local"}))
            .await;
        assert!(queue["items"].as_array().unwrap().is_empty());
        let err = h
            .call_err(
                "flint_turn_enqueue_or_steer",
                json!({"request":{
                    "sessionId":"queue-local","remote_ssh_host":"test.invalid","content":"hello"
                }}),
            )
            .await;
        assert!(err.contains("refusing local execution"), "{err}");

        // Remote ACP can still queue. Even if its routing metadata is lost
        // later, the serialized prompt must not become locally executable.
        h.call(
            "flint_turn_enqueue_or_steer",
            json!({"request":{
                "sessionId":"acp:test:queue","remoteSshHost":"test.invalid","content":"hello"
            }}),
        )
        .await;
        let data: FlintTurnQueueFile = serde_json::from_slice(
            &fs::read(h.base_dir.join("chat_ai").join("turn_queue.json")).unwrap(),
        )
        .unwrap();
        assert_eq!(data.prompts.len(), 1);
        assert!(data.prompts[0].require_native_local_scope().is_err());
    }

    #[test]
    fn registers_all_111_unique_commands_without_overlap_with_default_router() {
        let base_dir = std::env::temp_dir().join(format!(
            "flint-daemon-chat-ai-overlap-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&base_dir);
        let config_store = Arc::new(ConfigStore::new(
            base_dir.join("config").join("app.json"),
        ));
        let workspace_store = Arc::new(crate::workspace::WorkspaceStore::new(
            base_dir.join("workspaces.json"),
        ));
        let sessions_store = Arc::new(SessionStore::new(base_dir.join("sessions")));

        let identity_store = Arc::new(crate::system::AccountIdentityStore::new(
            base_dir.join("account_identity.json"),
        ));
        let terminal_manager = Arc::new(crate::terminal::TerminalManager::new());
        let extensions_store = Arc::new(crate::extensions::ExtensionsStore::new(
            base_dir.clone(),
            Arc::clone(&config_store),
        ));
        let flint_native_store = Arc::new(crate::flint_native::FlintNativeStore::new(
            base_dir.clone(),
        ));
        let ai_tools_store = Arc::new(crate::ai_tools::AiToolsStore::new(
            base_dir.clone(),
            Arc::clone(&config_store),
        ));
        let kernel_manager = Arc::new(crate::kernel::DaemonKernelManager::new(
            base_dir.clone(),
            Arc::clone(&config_store),
            Arc::clone(&workspace_store),
            Arc::clone(&sessions_store),
        ));
        let infra_ext_store = Arc::new(crate::infra_ext::InfraExtStore::new(
            base_dir.clone(),
            Arc::clone(&config_store),
            Arc::clone(&workspace_store),
            "1.0.12-test",
        ));
        let remote_spark_voice_store =
            Arc::new(crate::remote_spark_voice::RemoteSparkVoiceStore::new(
                base_dir.clone(),
                Arc::clone(&config_store),
            ));

        let mut existing_router = DaemonRouter::new();
        crate::register_bootstrap_commands(&mut existing_router, "1.0.12-test");
        crate::config::register_config_commands(&mut existing_router, Arc::clone(&config_store));
        crate::i18n::register_i18n_commands(&mut existing_router, Arc::clone(&config_store));
        crate::workspace::register_workspace_commands(
            &mut existing_router,
            Arc::clone(&workspace_store),
        );
        crate::filesystem::register_filesystem_commands(&mut existing_router);
        crate::git::register_git_commands_with_workspace_store(
            &mut existing_router,
            Some(Arc::clone(&workspace_store)),
        );
        crate::sessions::register_session_commands(&mut existing_router, Arc::clone(&sessions_store));
        crate::system::register_system_commands(&mut existing_router, identity_store);
        crate::terminal::register_terminal_commands(&mut existing_router, terminal_manager);
        crate::extensions::register_extension_commands(&mut existing_router, extensions_store);
        crate::flint_native::register_flint_native_commands(&mut existing_router, flint_native_store);
        crate::ai_tools::register_ai_tools_commands(&mut existing_router, ai_tools_store);
        crate::kernel::register_kernel_commands(&mut existing_router, kernel_manager);
        crate::infra_ext::register_infra_ext_commands(&mut existing_router, infra_ext_store);
        crate::remote_spark_voice::register_remote_spark_voice_commands(
            &mut existing_router,
            remote_spark_voice_store,
        );
        let existing: HashSet<String> = existing_router
            .registered_commands()
            .into_iter()
            .collect();

        let mut chat_router = DaemonRouter::new();
        register_chat_ai_commands(
            &mut chat_router,
            Arc::clone(&config_store),
            Arc::clone(&sessions_store),
        );
        let registered = chat_router.registered_commands();

        assert_eq!(CHAT_AI_COMMAND_NAMES.len(), 111);
        assert_eq!(registered.len(), 111);

        let expected: HashSet<String> = CHAT_AI_COMMAND_NAMES
            .iter()
            .map(|s| (*s).to_string())
            .collect();
        let actual: HashSet<String> = registered.into_iter().collect();
        assert_eq!(actual, expected);

        let overlaps: Vec<&String> = actual.intersection(&existing).collect();
        assert!(
            overlaps.is_empty(),
            "Found duplicate commands overlapping existing daemon modules: {overlaps:?}"
        );

        let mut full_router = DaemonRouter::new();
        crate::register_default_commands_with_stores(
            &mut full_router,
            "1.0.12-test",
            config_store,
            workspace_store,
        );
        let full_set: HashSet<String> = full_router.registered_commands().into_iter().collect();
        for cmd in &actual {
            assert!(
                full_set.contains(cmd),
                "register_default_commands_with_stores missing chat_ai command '{cmd}'"
            );
        }

        let _ = fs::remove_dir_all(&base_dir);
    }

    #[tokio::test]
    async fn magpie_rpc_uses_hello_catalog_and_real_authorization() {
        use axum::{
            http::{HeaderMap, StatusCode},
            routing::get,
            Json, Router,
        };

        let app = Router::new()
            .route(
                "/gw/api/hello",
                get(|| async { Json(json!({"name":"magpie","version":"2.7"})) }),
            )
            .route(
                "/gw/v1/models",
                get(|headers: HeaderMap| async move {
                    if headers.get("authorization").and_then(|h| h.to_str().ok())
                        == Some("Bearer catalog-key")
                    {
                        (
                            StatusCode::OK,
                            Json(json!({"data":[{"id":"work","context_window":8192}]})),
                        )
                    } else {
                        (
                            StatusCode::UNAUTHORIZED,
                            Json(json!({"error":"private denial detail"})),
                        )
                    }
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let h = TestHarness::new("magpie-probe");
        h.config_store
            .set_path(
                "ai.proxy",
                json!({"enabled":true,"url":proxy_url}),
                &h.events,
            )
            .await
            .unwrap();
        // Only reachable via the configured HTTP proxy, including the path prefix.
        let base = "http://magpie.invalid/gw/v1";
        let ready = h
            .call(
                "probe_magpie_gateway",
                json!({"request":{
                    "base_url":format!("{base}/"), "api_key":"catalog-key"
                }}),
            )
            .await;
        assert_eq!(ready["status"], "ready");
        assert_eq!(ready["base_url"], base);
        assert_eq!(ready["version"], "2.7");
        assert_eq!(ready["models"][0]["id"], "work");
        assert_eq!(ready["models"][0]["context_window"], 8192);
        let denied = h
            .call(
                "probe_magpie_gateway",
                json!({"baseUrl":base,"apiKey":"bad-key"}),
            )
            .await;
        assert_eq!(denied["status"], "access_denied");
        assert_eq!(denied["models"], json!([]));
        assert!(!denied.to_string().contains("private denial detail"));
        server.abort();
    }

    #[tokio::test]
    async fn reasoning_rpc_prefers_metadata_and_live_evidence_to_model_names() {
        use axum::{
            http::{HeaderMap, StatusCode},
            routing::post,
            Json, Router,
        };

        let app = Router::new().route(
            "/v1/chat/completions",
            post(|headers: HeaderMap, Json(body): Json<Value>| async move {
                if headers.get("authorization").and_then(|h| h.to_str().ok())
                    != Some("Bearer stored-key")
                    || headers.get("x-tenant").and_then(|h| h.to_str().ok()) != Some("example")
                {
                    return (
                        StatusCode::UNAUTHORIZED,
                        Json(json!({"error":{"message":"access denied"}})),
                    );
                }
                assert_eq!(body["model"], "gpt-5-private");
                if body
                    .get("reasoning_effort")
                    .is_some_and(|v| v != "none" && v != "minimal")
                {
                    (
                        StatusCode::BAD_REQUEST,
                        Json(json!({"error":{"message":"unavailable"}})),
                    )
                } else {
                    (
                        StatusCode::OK,
                        Json(json!({"choices":[{"message":{"content":"2"}}]})),
                    )
                }
            }),
        );
        // Catalog declaration wins over a model-name guess or a billable POST.
        // The POST fixture above accepts only gpt-5-private.
        let app = app.route("/v1/models", axum::routing::get(|| async {
            Json(json!({"data":[{"id":"custom-declared","supported_reasoning_efforts":["high"]}]}))
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/v1", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let h = TestHarness::new("reasoning-probe");
        h.config_store
            .set_path(
                "ai.models",
                json!([
                    {"id":"stored","model_name":"gpt-5-private","base_url":url,"api_key":"stored-key",
                     "custom_headers":{"x-tenant":"example"}},
                    {"id":"gpt-5-declared","reasoning":{"supported_reasoning_efforts":["xhigh"]}}
                ]),
                &h.events,
            )
            .await
            .unwrap();
        let method = "probe_model_reasoning_capabilities";
        let catalog = h
            .call(method, json!({"modelId":"custom-declared", "baseUrl":url}))
            .await;
        assert_eq!(catalog["source"], "server_catalog", "{catalog}");
        assert_eq!(catalog["supported_reasoning_efforts"], json!(["high"]));
        let declared = h.call(method, json!({"model_id":"gpt-5-declared"})).await;
        assert_eq!(declared["detected_via"], "model_metadata");
        assert_eq!(declared["supported_reasoning_efforts"], json!(["xhigh"]));
        assert!(declared.get("source").is_none());
        let inline = h
            .call(
                method,
                json!({"modelId":"gpt-5-declared","supportedReasoningEfforts":[]}),
            )
            .await;
        assert_eq!(inline["supported_reasoning_efforts"], json!([]));
        let live = h
            .call(method, json!({"request":{"modelId":"stored"}}))
            .await;
        assert_eq!(live["detected_via"], "live_probe");
        assert_eq!(
            live["supported_reasoning_efforts"],
            json!(["none", "minimal"])
        );
        assert_eq!(live["default_thinking_enabled"], false);
        assert_eq!(live["reasoning_off_strategy"], "reasoning_effort_none");
        let denied = h
            .call(
                method,
                json!({"modelId":"gpt-5-private","baseUrl":url,"apiKey":"bad-key"}),
            )
            .await;
        assert_eq!(denied["supported_reasoning_efforts"], json!([]));
        assert_eq!(denied["detected_via"], "fallback");
        assert!(denied["error_hint"]
            .as_str()
            .unwrap()
            .contains("access denied"));
        assert!(denied.get("source").is_none());
        let offline = h.call(method, json!({"model_id":"gpt-5-offline"})).await;
        assert_eq!(offline["source"], "heuristic");
        assert_eq!(offline["detected_via"], "fallback");
        server.abort();
    }

    #[tokio::test]
    async fn enabled_model_does_not_make_smart_routing_available() {
        let h = TestHarness::new("routing-unavailable");
        h.config_store.set_path("ai.models", json!([{
            "id": "local", "provider": "openai-chat", "model_name": "fixture", "enabled": true
        }]), &h.events).await.unwrap();
        let routing = h.call("get_model_routing_status", json!({})).await;
        assert_eq!(routing["apiVersion"], 1);
        assert_eq!(routing["available"], false);
        assert_eq!(routing["ready"], false);
        assert_eq!(routing["mode"], "manual");
        assert!(routing["issue"].as_str().unwrap().contains("unavailable"));
        assert_eq!(routing.get("connected"), Some(&Value::Null));
    }

    #[tokio::test]
    async fn model_catalog_and_local_models_dev_shapes() {
        let h = TestHarness::new("catalog");
        h.config_store
            .set_path(
                "ai.models",
                json!([
                    {
                        "id": "m-gpt5",
                        "name": "GPT-5",
                        "provider": "responses",
                        "model_name": "gpt-5",
                        "base_url": "https://api.openai.com/v1",
                        "enabled": true,
                        "context_window": 400000
                    }
                ]),
                &h.events,
            )
            .await
            .unwrap();

        let configs = h.call("get_model_configs", json!({})).await;
        assert_eq!(configs.as_array().unwrap().len(), 1);

        let catalog = h.call("get_ai_model_catalog", json!({})).await;
        assert_eq!(catalog["version"], 1);
        assert_eq!(catalog["models"][0]["id"], "m-gpt5");
        assert_eq!(catalog["models"][0]["reasoning"]["status"], "known");
        let presets = catalog["models"][0]["reasoning"]["presets"]
            .as_array()
            .expect("reasoning.presets must be an array");
        assert!(!presets.is_empty());
        for preset in presets {
            assert!(
                preset["actions"].is_array() && !preset["actions"].as_array().unwrap().is_empty(),
                "every ReasoningPresetDescriptor must include a non-empty actions array: {preset}"
            );
            assert!(preset["order"].is_u64(), "preset must include numeric order");
            assert!(preset["source"].is_string(), "preset must include source");
        }
        assert!(catalog["default_models"].is_object());

        let projected = h
            .call(
                "project_ai_model_reasoning_catalog",
                json!({
                    "request": {
                        "modelName": "custom-reasoning-model",
                        "supported_reasoning_efforts": ["none", "low", "high"]
                    }
                }),
            )
            .await;
        assert_eq!(projected["status"], "known");
        let projected_presets = projected["presets"].as_array().unwrap();
        assert_eq!(projected_presets.len(), 3);
        assert_eq!(projected_presets[0]["id"], "off");
        assert_eq!(projected_presets[0]["actions"][0]["type"], "toggle");
        assert_eq!(projected_presets[0]["actions"][0]["enabled"], false);
        assert_eq!(projected_presets[2]["id"], "high");
        assert_eq!(projected_presets[2]["actions"][0]["type"], "effort");
        assert_eq!(projected_presets[2]["actions"][0]["value"], "high");

        let local_dev = h.call("get_local_models_dev_catalogs", json!({})).await;
        assert!(!local_dev["provider_catalog"]["providers"]
            .as_array()
            .unwrap()
            .is_empty());
        assert!(!local_dev["models_dev_reasoning_catalog"]["providers"]
            .as_array()
            .unwrap()
            .is_empty());

        // Manual refresh is network IO. Exercise the usable local snapshot offline.
        let status = h.call("get_models_dev_catalog_status", json!({})).await;
        assert!(status["reasoning_model_count"].as_u64().unwrap() > 0);
    }

    #[tokio::test]
    async fn credentials_subscriptions_and_agy_auth_roundtrip() {
        let h = TestHarness::new("auth");

        let ws0 = h
            .call(
                "get_web_search_credential_status",
                json!({ "request": { "provider": "tavily" } }),
            )
            .await;
        assert_eq!(ws0["configured"], false);

        let ws1 = h
            .call(
                "save_web_search_credential",
                json!({ "request": { "provider": "tavily", "secret": "tvly-secret-123" } }),
            )
            .await;
        assert_eq!(ws1["configured"], true);

        let ws2 = h
            .call(
                "clear_web_search_credential",
                json!({ "request": { "provider": "tavily" } }),
            )
            .await;
        assert_eq!(ws2["configured"], false);

        let dm1 = h
            .call(
                "save_decision_model_credential",
                json!({ "request": { "secret": "sk-decision" } }),
            )
            .await;
        assert_eq!(dm1["configured"], true);
        let dm2 = h
            .call("clear_decision_model_credential", json!({ "request": {} }))
            .await;
        assert_eq!(dm2["configured"], false);

        let subs = h.call("list_subscription_accounts", json!({})).await;
        assert!(subs.as_array().unwrap().len() >= 5);

        let toggled = h
            .call(
                "set_subscription_account_enabled",
                json!({ "request": { "provider": "codex", "accountId": "codex", "enabled": false } }),
            )
            .await;
        assert_eq!(toggled["enabled"], false);

        let agy_key = h
            .call(
                "flint_agy_auth_set_api_key",
                json!({ "request": { "apiKey": "AIza-test-key" } }),
            )
            .await;
        assert_eq!(agy_key["status"], "signed_in");
        let active_id = agy_key["activeAccountId"].as_str().unwrap().to_string();

        let agy_usage = h
            .call(
                "flint_agy_auth_usage",
                json!({ "request": { "accountId": active_id } }),
            )
            .await;
        assert_eq!(agy_usage["status"], "ok");

        let removed = h
            .call(
                "flint_agy_auth_remove_account",
                json!({ "request": { "accountId": active_id } }),
            )
            .await;
        assert_eq!(removed["status"], "signed_out");
    }

    #[tokio::test]
    async fn dialog_queue_goals_permissions_checkpoints_turns_and_workers_roundtrip() {
        let h = TestHarness::new("stateful");

        // Dialog queue submit -> list -> cancel
        let submitted = h
            .call(
                "manage_dialog_queue",
                json!({
                    "request": {
                        "sessionId": "s1",
                        "action": "submit",
                        "message": {
                            "turnId": "t1",
                            "content": "hello world",
                            "agentType": "Standard",
                            "attachments": [],
                            "metadata": {}
                        }
                    }
                }),
            )
            .await;
        assert_eq!(submitted["used"], 1);
        assert_eq!(submitted["receipt"]["turnId"], "t1");

        let cancelled = h
            .call(
                "manage_dialog_queue",
                json!({
                    "request": {
                        "sessionId": "s1",
                        "action": "cancel",
                        "turnId": "t1",
                        "operationId": "op1"
                    }
                }),
            )
            .await;
        assert_eq!(cancelled["used"], 0);
        assert_eq!(cancelled["receipt"]["status"], "cancelled");

        // Session goal lifecycle
        let goal_res = h
            .call(
                "activate_session_goal",
                json!({ "request": { "sessionId": "s1", "userHint": "Ship wave 5" } }),
            )
            .await;
        assert_eq!(goal_res["success"], true);
        assert_eq!(goal_res["goal"]["objective"], "Ship wave 5");

        let updated_goal = h
            .call(
                "set_session_thread_goal_status",
                json!({ "request": { "sessionId": "s1", "status": "completed" } }),
            )
            .await;
        assert_eq!(updated_goal["status"], "completed");

        // Project permission rules roundtrip
        let rules_before = h
            .call(
                "get_project_permission_rules",
                json!({ "request": { "workspaceId": "ws-1" } }),
            )
            .await;
        let rev = rules_before["revision"].as_str().unwrap().to_string();
        let rules_after = h
            .call(
                "save_project_permission_rules",
                json!({
                    "request": {
                        "workspaceId": "ws-1",
                        "revision": rev,
                        "rules": [{ "action": "bash", "resource": "cargo test", "effect": "allow" }]
                    }
                }),
            )
            .await;
        assert_eq!(rules_after["rules"].as_array().unwrap().len(), 1);
        assert_ne!(rules_after["revision"], rev);

        // Turn checkpoints create -> list -> rewind
        let chk0 = h
            .call(
                "create_turn_checkpoint",
                json!({
                    "request": {
                        "sessionId": "s1",
                        "turnId": "turn-0",
                        "turnIndex": 0,
                        "boundary": "before_turn"
                    }
                }),
            )
            .await;
        assert_eq!(chk0["turnId"], "turn-0");
        let _chk1 = h
            .call(
                "create_turn_checkpoint",
                json!({
                    "request": {
                        "sessionId": "s1",
                        "turnId": "turn-1",
                        "turnIndex": 1,
                        "boundary": "before_turn"
                    }
                }),
            )
            .await;
        let rewind = h
            .router
            .dispatch(
                "rewind_session_to_turn",
                json!({
                    "request": {
                        "sessionId": "s1",
                        "targetTurnId": "turn-0",
                        "workspaceScope": "conversation"
                    }
                }),
                h.events.clone(),
            )
            .await;
        assert!(rewind.error.is_some());
        assert!(rewind
            .error
            .unwrap()
            .message
            .contains("not yet supported"));

        // Missing checkpoint returns exact frontend-matched error string
        let missing = h
            .router
            .dispatch(
                "rewind_session_to_turn",
                json!({
                    "request": {
                        "sessionId": "s1",
                        "targetTurnId": "turn-missing",
                        "workspaceScope": "conversation"
                    }
                }),
                h.events.clone(),
            )
            .await;
        assert_eq!(
            missing.error.as_ref().map(|e| e.message.as_str()),
            Some("turn turn-missing has no checkpoint")
        );

        // Flint turn queue enqueue -> list -> set_mode -> cancel
        let enq = h
            .call(
                "flint_turn_enqueue_or_steer",
                json!({
                    "request": {
                        "sessionId": "s1",
                        "content": "Follow up",
                        "mode": "queue",
                        "composerDraft": { "value": "Follow up" }
                    }
                }),
            )
            .await;
        let msg_id = enq["id"].as_str().unwrap().to_string();
        assert!(enq["composerDraft"]["contexts"].is_array());
        assert!(enq["composerDraft"]["pendingLargePastes"].is_object());

        let steered = h
            .call(
                "flint_turn_queue_set_mode",
                json!({ "request": { "messageId": msg_id, "mode": "steer" } }),
            )
            .await;
        assert_eq!(steered["mode"], "steer");

        let cancelled_turn = h
            .call(
                "flint_turn_queue_cancel",
                json!({ "request": { "messageId": msg_id } }),
            )
            .await;
        assert_eq!(cancelled_turn, Value::Bool(true));

        // Flint workers dispatch -> list -> steer -> stop
        let worker = h
            .call(
                "flint_worker_dispatch",
                json!({ "request": { "title": "Build tests", "engine": "Standard" } }),
            )
            .await;
        let worker_id = worker["id"].as_str().unwrap().to_string();
        let workers = h.call("flint_worker_list", json!({})).await;
        assert_eq!(workers.as_array().unwrap().len(), 1);

        let steered_w = h
            .call(
                "flint_worker_steer",
                json!({ "request": { "workerId": worker_id, "content": "focus on unit tests" } }),
            )
            .await;
        assert_eq!(steered_w, Value::Bool(true));

        let stopped_w = h
            .call(
                "flint_worker_stop",
                json!({ "request": { "workerId": worker_id } }),
            )
            .await;
        assert_eq!(stopped_w, Value::Bool(true));

        // Tools info & review team definition
        let tools = h.call("get_all_tools_info", json!({})).await;
        assert!(!tools.as_array().unwrap().is_empty());
        let readonly_tools = h.call("get_readonly_tools_info", json!({})).await;
        assert!(!readonly_tools.as_array().unwrap().is_empty());
        let review_team = h.call("get_default_review_team_definition", json!({})).await;
        assert_eq!(review_team["id"], "default-review-team");
        assert!(review_team["coreRoles"].is_array());
    }

    #[tokio::test]
    async fn health_status_memory_paths_and_reset_memory_work() {
        let h = TestHarness::new("health-mem");

        // Before initialize_ai, ai_client is false => overall status must be degraded
        let degraded = h.call("get_health_status", json!({})).await;
        assert_eq!(degraded["status"], "degraded");
        assert_eq!(degraded["services"]["ai_client"], false);

        let _ = h.call("initialize_ai", json!({})).await;
        let healthy = h.call("get_health_status", json!({})).await;
        assert_eq!(healthy["status"], "healthy");
        assert_eq!(healthy["services"]["ai_client"], true);

        // get_memory_paths and reset_memory must use base_dir/memory (matching MemoryRoots)
        let paths = h.call("get_memory_paths", json!({})).await;
        let mem_dir = PathBuf::from(paths["memoriesRootDir"].as_str().unwrap());
        assert_eq!(mem_dir, h.base_dir.join("memory"));
        assert!(mem_dir.is_dir());

        let sentinel = mem_dir.join("stale.md");
        fs::write(&sentinel, "stale memory").unwrap();
        let reset = h.call("reset_memory", json!({})).await;
        assert_eq!(reset["success"], true);
        assert!(mem_dir.is_dir());
        assert!(!sentinel.exists());
    }

    #[tokio::test]
    async fn compat_tool_workspace_is_required_and_bounds_absolute_operands() {
        let h = TestHarness::new("compat-root");
        let root = h.base_dir.join("workspace");
        let outside = h.base_dir.join("adjacent.txt");
        fs::create_dir_all(&root).unwrap();
        fs::write(&outside, "adjacent").unwrap();
        fs::write(root.join("inside.txt"), "inside").unwrap();

        for route in ["validate_tool_input", "execute_tool"] {
            for request in [
                json!({ "toolName": "Ls", "input": {} }),
                json!({ "toolName": "Read", "input": { "path": outside } }),
                json!({ "toolName": "Ls", "workspaceId": "unknown", "input": {} }),
                json!({ "toolName": "Ls", "workspacePath": ".", "input": {} }),
                json!({ "toolName": "Ls", "workspacePath": outside, "input": {} }),
                json!({ "toolName": "Ls", "workspaceKind": "remote", "workspacePath": root, "input": {} }),
            ] {
                assert!(h.router.dispatch(route, json!({ "request": request }), h.events.clone()).await.error.is_some());
            }
            for path in [outside.clone(), PathBuf::from("../adjacent.txt")] {
                let response = h.router.dispatch(route, json!({ "request": {
                    "toolName": "Read", "workspacePath": root, "input": { "path": path }
                } }), h.events.clone()).await;
                assert!(response.error.is_some() || response.result.as_ref().is_some_and(|v| v["success"] == false));
            }
        }
        let inside = h.call("execute_tool", json!({ "request": {
            "toolName": "Read", "workspacePath": root, "input": { "path": root.join("inside.txt") }
        } })).await;
        assert_eq!(inside["result"]["content"], "inside");
    }

    #[tokio::test]
    async fn compat_tool_workspace_registered_root_and_alias_admission() {
        let h = TestHarness::new("compat-registry");
        let local = h.base_dir.join("project");
        let other = h.base_dir.join("other");
        fs::create_dir(&local).unwrap();
        fs::create_dir(&other).unwrap();
        let record = |id: &str, kind: &str, path: &Path| crate::workspace::WorkspaceInfoDto {
            id: id.into(),
            name: id.into(),
            root_path: path.to_str().unwrap().into(),
            workspace_kind: kind.into(),
            ..Default::default()
        };
        let catalog = h.base_dir.join("catalog.json");
        fs::write(&catalog, serde_json::to_vec(&json!({ "workspaces": {
            "registered": record("registered", "normal", &local),
            "elsewhere": record("elsewhere", "remote", &other)
        }})).unwrap()).unwrap();
        let sessions = SessionStore::new(h.base_dir.join("sessions"));
        sessions.attach_workspace_store(Arc::new(crate::workspace::WorkspaceStore::new(catalog)));

        for req in [
            json!({ "workspace_id": "registered" }),
            json!({ "workspaceId": "registered", "workspace_path": local.join(".") }),
        ] {
            let scope = CompatToolWorkspace::resolve(&sessions, &req).await.unwrap();
            assert_eq!(scope.root, fs::canonicalize(&local).unwrap());
        }
        for req in [
            json!({ "workspaceId": "registered", "workspacePath": other }),
            json!({ "workspaceId": "missing", "workspacePath": local }),
            json!({ "workspaceId": "elsewhere", "workspacePath": local }),
            json!({ "workspacePath": other }),
            json!({ "workspacePath": other.join(".") }),
            json!({ "workspaceId": "registered", "workspace_id": "missing" }),
            json!({ "workspacePath": local, "workspace_path": other }),
            json!({ "workspaceId": 1, "workspacePath": local }),
            json!({ "workspaceKind": "unknown", "workspacePath": local }),
            json!({ "workspaceKind": "normal", "workspace_kind": "remote", "workspacePath": local }),
        ] {
            assert!(CompatToolWorkspace::resolve(&sessions, &req).await.is_err());
        }
    }

    #[test]
    fn compat_tool_workspace_all_operands_must_agree() {
        let h = TestHarness::new("compat-operands");
        let root = fs::canonicalize(&h.base_dir).unwrap();
        let scope = CompatToolWorkspace { root: root.clone() };
        fs::write(root.join("a"), "a").unwrap();
        fs::write(root.join("b"), "b").unwrap();
        let same = json!({ "file_path": "a", "path": root.join("a") });
        assert_eq!(scope.operand("Read", &same).unwrap(), fs::canonicalize(root.join("a")).unwrap());
        for (tool, input) in [
            ("Read", json!({ "file_path": "a", "path": "b" })),
            ("Ls", json!({ "path": ".", "directory": "missing" })),
            ("ExecCommand", json!({ "cwd": "a" })),
            ("Write", json!({ "path": "a", "payload": "+++ b\ncontent" })),
            ("Write", json!({ "path": "a/child" })),
        ] {
            assert!(scope.operand(tool, &input).is_err());
        }
        assert_eq!(scope.operand("Write", &json!({ "payload": "+++ sub/new\ncontent" })).unwrap(),
            root.join("sub").join("new"));
        assert!(compat_tool_input(&json!({ "toolName":"Read", "tool_name":"Ls" })).is_err());
        assert!(compat_tool_input(&json!({ "toolName":"Read", "input":same, "parameters":{} })).is_err());
    }

    #[cfg(any(unix, windows))]
    #[test]
    fn compat_tool_workspace_links_and_dangling_write_targets() {
        let h = TestHarness::new("compat-links");
        let root = h.base_dir.join("project");
        let outside = h.base_dir.join("project-sibling");
        fs::create_dir(&root).unwrap();
        fs::create_dir(&outside).unwrap();
        fs::write(outside.join("marker"), "marker").unwrap();
        let dir_link = |name: &str, target: &Path| {
            #[cfg(unix)]
            std::os::unix::fs::symlink(h.base_dir.join(target), root.join(name)).unwrap();
            #[cfg(windows)]
            {
                // Junctions work without the privilege required to create Windows
                // symlinks. Only constant relative fixture names go through cmd.
                use std::os::windows::process::CommandExt;
                const CREATE_NO_WINDOW: u32 = 0x0800_0000;
                let output = std::process::Command::new("cmd.exe")
                    .creation_flags(CREATE_NO_WINDOW)
                    .current_dir(&h.base_dir)
                    .args(["/d", "/c", "mklink", "/j"])
                    .arg(Path::new("project").join(name))
                    .arg(target)
                    .output().unwrap();
                assert!(output.status.success(), "Cannot create test junction");
            }
        };
        dir_link("link", Path::new("project-sibling"));
        let removed = h.base_dir.join("removed");
        fs::create_dir(&removed).unwrap();
        dir_link("dangling", Path::new("removed"));
        fs::remove_dir(removed).unwrap();
        let scope = CompatToolWorkspace { root: fs::canonicalize(&root).unwrap() };
        for path in ["link/marker", "link/new/deep", "dangling", "dangling/", "dangling/new"] {
            assert!(scope.contained_path(path, false).is_err());
            assert!(scope.contained_path(path, true).is_err());
        }
        fs::create_dir(root.join("inside")).unwrap();
        dir_link("alias", &Path::new("project").join("inside"));
        assert_eq!(scope.contained_path("alias/new", true).unwrap(), scope.root.join("inside/new"));
        for tool in ["Glob", "Grep"] {
            let result = execute_safe_builtin_tool(tool, &json!({ "pattern": "marker" }), &scope).unwrap();
            assert_eq!(result["matches"], json!([]));
        }
    }

    #[cfg(windows)]
    #[test]
    fn compat_tool_workspace_windows_path_forms() {
        let h = TestHarness::new("compat-win-paths");
        let scope = CompatToolWorkspace { root: fs::canonicalize(&h.base_dir).unwrap() };
        for raw in [r"C:relative", r"\rooted", r"\\.\NUL", "NUL.txt", "sub/file:stream",
                    "sub/.. /new", "trailing.", "LPT1.log"] {
            assert!(scope.contained_path(raw, true).is_err());
        }
        assert_eq!(scope.contained_path(r"sub\new", true).unwrap(), scope.root.join("sub/new"));
    }

    #[tokio::test]
    async fn validate_and_execute_tool_enforces_safe_readonly_and_rejects_unimplemented_writes() {
        let h = TestHarness::new("tools-exec");
        let ws = h.base_dir.join("ws");
        fs::create_dir_all(ws.join("src")).unwrap();
        fs::write(ws.join("src").join("lib.rs"), "pub fn hello() -> i32 {\n    42\n}\n").unwrap();

        // validate_tool_input checks
        let valid_res = h
            .call(
                "validate_tool_input",
                json!({
                    "request": {
                        "toolName": "Read",
                        "workspacePath": ws.to_string_lossy(),
                        "input": { "file_path": "src/lib.rs" }
                    }
                }),
            )
            .await;
        assert_eq!(valid_res["valid"], true);

        let invalid_obj = h
            .call(
                "validate_tool_input",
                json!({
                    "request": {
                        "toolName": "Read",
                        "workspacePath": ws.to_string_lossy(),
                        "input": "not-an-object"
                    }
                }),
            )
            .await;
        assert_eq!(invalid_obj["valid"], false);

        let missing_ws = h
            .router
            .dispatch(
                "validate_tool_input",
                json!({ "request": { "toolName": "Read", "input": { "file_path": "src/lib.rs" } } }),
                h.events.clone(),
            )
            .await;
        assert!(missing_ws.error.is_some());

        let unknown = h
            .router
            .dispatch(
                "validate_tool_input",
                json!({ "request": { "toolName": "NoSuchTool", "input": {} } }),
                h.events.clone(),
            )
            .await;
        assert!(unknown.error.is_some());

        // Safe read-only tools: Read, Ls, FileStats, Glob, Grep
        let read_res = h
            .call(
                "execute_tool",
                json!({
                    "request": {
                        "toolName": "Read",
                        "workspacePath": ws.to_string_lossy(),
                        "input": { "file_path": "src/lib.rs", "offset": 2, "limit": 1 }
                    }
                }),
            )
            .await;
        assert_eq!(read_res["success"], true);
        assert_eq!(read_res["result"]["content"], "    42");

        let ls_res = h
            .call(
                "execute_tool",
                json!({
                    "request": {
                        "toolName": "Ls",
                        "workspacePath": ws.to_string_lossy(),
                        "input": { "path": "src" }
                    }
                }),
            )
            .await;
        assert_eq!(ls_res["success"], true);
        assert_eq!(ls_res["result"]["entries"][0]["name"], "lib.rs");

        let glob_res = h
            .call(
                "execute_tool",
                json!({
                    "request": {
                        "toolName": "Glob",
                        "workspacePath": ws.to_string_lossy(),
                        "input": { "pattern": "**/*.rs" }
                    }
                }),
            )
            .await;
        assert_eq!(glob_res["success"], true);
        assert_eq!(glob_res["result"]["matches"], json!(["src/lib.rs"]));

        let grep_res = h
            .call(
                "execute_tool",
                json!({
                    "request": {
                        "toolName": "Grep",
                        "workspacePath": ws.to_string_lossy(),
                        "input": { "pattern": "hello" }
                    }
                }),
            )
            .await;
        assert_eq!(grep_res["success"], true);
        assert_eq!(grep_res["result"]["matches"][0]["line"], 1);

        // Mutating/shell tools must NOT return fake acknowledged success
        for unsupported in ["Write", "Edit", "ExecCommand"] {
            let input = match unsupported {
                "Write" => json!({ "file_path": "out.txt", "content": "x" }),
                "Edit" => json!({ "file_path": "src/lib.rs", "old_string": "a", "new_string": "b" }),
                _ => json!({ "command": "echo hi" }),
            };
            let res = h
                .call(
                    "execute_tool",
                    json!({
                        "request": {
                            "toolName": unsupported,
                            "workspacePath": ws.to_string_lossy(),
                            "input": input
                        }
                    }),
                )
                .await;
            assert_eq!(
                res["success"], false,
                "{unsupported} must not fake-succeed in direct RPC fallback"
            );
            assert!(res["error"].as_str().unwrap_or("").contains("not supported"));
        }
    }

    #[tokio::test]
    async fn btw_editor_ai_backfill_window_trajectory_bg_and_permissions_work() {
        let h = TestHarness::new("streams-session");

        // Pre-seed permission grants in chat_ai/project_permissions.json before ChatAiStore loads
        let chat_ai_dir = h.base_dir.join("chat_ai");
        fs::create_dir_all(&chat_ai_dir).unwrap();
        let perms_json = json!({
            "projects": {
                "ws-perm": {
                    "grants": [
                        {
                            "projectId": "ws-perm",
                            "action": "read",
                            "resource": "README.md",
                            "createdAtMs": 1000
                        },
                        {
                            "projectId": "ws-perm",
                            "action": "bash",
                            "resource": "cargo test",
                            "createdAtMs": 1001
                        }
                    ],
                    "rules": [],
                    "revision": "rev-1",
                    "audit": []
                }
            }
        });
        fs::write(
            chat_ai_dir.join("project_permissions.json"),
            serde_json::to_string_pretty(&perms_json).unwrap(),
        )
        .unwrap();

        // Build a fresh store + router so pre-seeded grants and session files are tested cleanly
        let sessions_store = Arc::new(SessionStore::new(h.base_dir.join("sessions")));
        let store = Arc::new(ChatAiStore::from_stores(
            Arc::clone(&h.config_store),
            Arc::clone(&sessions_store),
        ));
        // Seed background command activity directly
        {
            let mut guard = store.state.lock().await;
            guard.background_commands.insert(
                7,
                BackgroundCommandActivityRecord {
                    agent_session_id: Some("sess-1".to_string()),
                    exec_session_id: 7,
                    command: "cargo check".to_string(),
                    workdir: None,
                    remote: false,
                    tty: false,
                    terminal_size: None,
                    status: "running".to_string(),
                    exit_code: None,
                    started_at: 100,
                    ended_at: None,
                    retained_bytes: 0,
                    retained_limit_bytes: DEFAULT_RETAINED_LIMIT_BYTES,
                    truncated_from_start: false,
                    chunks: VecDeque::from(["compiling...\n".to_string()]),
                    first_chunk: 0,
                    partial_first_chunk: false,
                },
            );
        }
        let mut router = DaemonRouter::new();
        register_chat_ai_commands_with_store(&mut router, Arc::clone(&store));

        // Seed session metadata & turns on disk for restore_session_view / turn_window / trajectory
        let sess_dir = h
            .base_dir
            .join("sessions")
            .join("workspaces")
            .join("ws-hash")
            .join("sess-1");
        fs::create_dir_all(sess_dir.join("turns")).unwrap();
        fs::write(
            sess_dir.join("metadata.json"),
            serde_json::to_string(&json!({
                "sessionId": "sess-1",
                "sessionName": "Session One",
                "agentType": "Standard",
                "modelName": "gpt-5",
                "workspaceId": "ws-1",
                "createdAt": 1000,
                "turnCount": 2
            }))
            .unwrap(),
        )
        .unwrap();
        for idx in 0..2usize {
            let turn_json = json!({
                "turnId": format!("turn-{idx}"),
                "turnIndex": idx,
                "sessionId": "sess-1",
                "timestamp": 1000 + idx as u64,
                "userMessage": {
                    "id": format!("um-{idx}"),
                    "content": format!("Question {idx} needle"),
                    "timestamp": 1000 + idx as u64
                },
                "modelRounds": [],
                "startTime": 1000 + idx as u64,
                "status": "completed"
            });
            fs::write(
                sess_dir.join("turns").join(format!("turn_{idx:04}.json")),
                serde_json::to_string(&turn_json).unwrap(),
            )
            .unwrap();
        }

        // btw_ask_stream + btw_cancel
        let btw = router
            .dispatch(
                "btw_ask_stream",
                json!({
                    "request": {
                        "requestId": "btw-1",
                        "sessionId": "sess-1",
                        "childSessionId": "sess-1-btw",
                        "question": "What is this?"
                    }
                }),
                h.events.clone(),
            )
            .await
            .result
            .unwrap();
        assert_eq!(btw["ok"], true);
        assert!(router
            .dispatch(
                "btw_cancel",
                json!({ "request": { "requestId": "btw-1" } }),
                h.events.clone()
            )
            .await
            .error
            .is_none());

        // editor_ai_stream + editor_ai_cancel
        let ed = router
            .dispatch(
                "editor_ai_stream",
                json!({ "request": { "requestId": "ed-1", "prompt": "Refactor fn" } }),
                h.events.clone(),
            )
            .await
            .result
            .unwrap();
        assert_eq!(ed["ok"], true);
        assert!(router
            .dispatch(
                "editor_ai_cancel",
                json!({ "request": { "requestId": "ed-1" } }),
                h.events.clone()
            )
            .await
            .error
            .is_none());

        // restore_session_view + load_session_event_backfill
        let restored = router
            .dispatch(
                "restore_session_view",
                json!({ "request": { "sessionId": "sess-1" } }),
                h.events.clone(),
            )
            .await
            .result
            .unwrap();
        let stream_id = restored["runtimeEventSnapshot"]["streamId"]
            .as_str()
            .unwrap()
            .to_string();

        let delta = router
            .dispatch(
                "load_session_event_backfill",
                json!({ "request": { "sessionId": "sess-1", "streamId": stream_id, "cursor": 0 } }),
                h.events.clone(),
            )
            .await
            .result
            .unwrap();
        assert_eq!(delta["kind"], "delta");

        let stale_backfill = router
            .dispatch(
                "load_session_event_backfill",
                json!({ "request": { "sessionId": "sess-1", "streamId": "wrong-stream", "cursor": 0 } }),
                h.events.clone(),
            )
            .await
            .result
            .unwrap();
        assert_eq!(stale_backfill["kind"], "snapshotRequired");

        // load_session_turn_window & load_session_trajectory
        let win = router
            .dispatch(
                "load_session_turn_window",
                json!({ "request": { "sessionId": "sess-1", "targetStorageTurnIndex": 0, "before": 0, "after": 1 } }),
                h.events.clone(),
            )
            .await
            .result
            .unwrap();
        assert_eq!(win["status"], "ready");
        assert_eq!(win["turns"].as_array().unwrap().len(), 2);

        let traj = router
            .dispatch(
                "load_session_trajectory",
                json!({ "request": { "sessionId": "sess-1", "targetStorageTurnIndex": 0, "query": "needle" } }),
                h.events.clone(),
            )
            .await
            .result
            .unwrap();
        assert_eq!(traj["status"], "ready");
        assert_eq!(traj["nodes"][0]["matched"], true);

        // list_background_command_activities
        let bg = router
            .dispatch(
                "list_background_command_activities",
                json!({ "request": { "agentSessionId": "sess-1" } }),
                h.events.clone(),
            )
            .await
            .result
            .unwrap();
        assert_eq!(bg["activities"].as_array().unwrap().len(), 1);
        assert_eq!(bg["activities"][0]["execSessionId"], 7);

        // list_project_permission_grants + remove + clear
        let grants = router
            .dispatch(
                "list_project_permission_grants",
                json!({ "request": { "workspaceId": "ws-perm" } }),
                h.events.clone(),
            )
            .await
            .result
            .unwrap();
        assert_eq!(grants.as_array().unwrap().len(), 2);

        let removed = router
            .dispatch(
                "remove_project_permission_grant",
                json!({ "request": { "workspaceId": "ws-perm", "action": "read", "resource": "README.md" } }),
                h.events.clone(),
            )
            .await
            .result
            .unwrap();
        assert_eq!(removed, Value::Bool(true));

        let cleared = router
            .dispatch(
                "clear_project_permission_grants",
                json!({ "request": { "workspaceId": "ws-perm" } }),
                h.events.clone(),
            )
            .await
            .result
            .unwrap();
        assert_eq!(cleared, json!(1));
    }

    #[test]
    fn command_retention_bounds_utf8_output_preserves_cursors_and_pins_running_jobs() {
        let mut record: BackgroundCommandActivityRecord = serde_json::from_value(json!({
            "execSessionId":0, "command":"test", "remote":false, "tty":false, "status":"running",
            "startedAt":1, "retainedBytes":0, "retainedLimitBytes":5, "truncatedFromStart":false
        })).unwrap();
        record.chunks = ["old".to_string(), "a😀😀".to_string()].into();
        record.retained_bytes = 12;
        record.trim_output();
        assert_eq!(record.retained_bytes, 4);
        let reset = record.output_since(1);
        assert_eq!(reset["cursor"], 2);
        assert_eq!(reset["reset"], true);
        assert_eq!(reset["snapshot"], "😀");
        record.chunks.push_back("!".into());
        record.retained_bytes += 1;
        record.trim_output();
        assert_eq!(record.output_since(2)["chunks"], json!(["!"]));

        let mut commands = HashMap::from([(0, record.clone())]);
        for id in 1..=MAX_FINISHED_BACKGROUND_COMMANDS as u64 + 2 {
            record.exec_session_id = id;
            record.ended_at = Some(id);
            record.status = "completed".into();
            commands.insert(id, record.clone());
            trim_finished_commands(&mut commands);
        }
        assert!(commands.contains_key(&0));
        assert!(!commands.contains_key(&1));
        assert!(!commands.contains_key(&2));
        assert_eq!(commands.len(), MAX_FINISHED_BACKGROUND_COMMANDS + 1);
    }

    #[test]
    fn queue_receipts_release_execution_payload_without_changing_the_wire_receipt() {
        let mut queue = SessionDialogQueueState::new();
        let mut item: DialogQueueItemRecord = serde_json::from_value(json!({
            "turnId":"t", "displayContent":"preview", "previewTruncated":true,
            "attachmentCount":1, "agentType":"Standard", "createdAtMs":1, "status":"queued"
        })).unwrap();
        item.payload = Some(Arc::new(DialogQueueExecutionPayload {
            turn_id: Some("t".into()), content: "original".into(), images: vec![json!("image")],
            original_user_input: None, user_message_metadata: None, workspace_id: None,
            workspace_path: None, remote_connection_id: None, model_id: None,
        }));
        let payload = Arc::downgrade(item.payload.as_ref().unwrap());
        let wire = serde_json::to_value(&item).unwrap();
        queue.items.push(item.clone());
        queue.record_receipt(item);
        let receipt = queue.history_receipts.get("t").unwrap();
        assert_eq!(serde_json::to_value(receipt).unwrap(), wire);
        assert!(receipt.payload.is_none());
        assert!(payload.upgrade().is_some());
        queue.items.clear();
        assert!(payload.upgrade().is_none());
    }

    #[tokio::test]
    async fn maps_and_terminal_queues_prune_under_load() {
        let h = TestHarness::new("pruning");

        // Flood cancelled tools, user questions, subagent timeouts, btw requests, stream_ids, logins, agy flows
        for i in 0..(MAX_CANCELLED_TOOLS + 50) {
            let _ = h
                .call(
                    "cancel_tool",
                    json!({ "request": { "toolUseId": format!("tool-{i}") } }),
                )
                .await;
        }
        for i in 0..(MAX_STARTED_USER_QUESTIONS + 30) {
            let _ = h
                .call(
                    "start_user_question_interaction",
                    json!({ "request": { "sessionId": "s-q", "toolId": format!("q-{i}") } }),
                )
                .await;
        }
        for i in 0..(MAX_SUBAGENT_TIMEOUTS + 20) {
            let _ = h
                .call(
                    "set_subagent_timeout",
                    json!({ "request": { "sessionId": format!("sub-{i}"), "action": "extend" } }),
                )
                .await;
        }
        for i in 0..(MAX_ACTIVE_BTW_REQUESTS + 20) {
            let _ = h
                .call(
                    "btw_ask_stream",
                    json!({
                        "request": {
                            "requestId": format!("btw-{i}"),
                            "sessionId": "s1",
                            "childSessionId": "s1-btw",
                            "question": "q"
                        }
                    }),
                )
                .await;
        }

        // Flood turn queue with cancelled prompts and ensure terminal prompts are pruned while pending remain
        for i in 0..(MAX_TERMINAL_TURN_PROMPTS + 15) {
            let enq = h
                .call(
                    "flint_turn_enqueue_or_steer",
                    json!({ "request": { "sessionId": "s-prune", "content": format!("msg-{i}") } }),
                )
                .await;
            let _ = h
                .call(
                    "flint_turn_queue_cancel",
                    json!({ "request": { "messageId": enq["id"] } }),
                )
                .await;
        }
        let pending = h
            .call(
                "flint_turn_enqueue_or_steer",
                json!({ "request": { "sessionId": "s-prune", "content": "still-pending" } }),
            )
            .await;
        let listed_q = h
            .call(
                "flint_turn_queue_list",
                json!({ "request": { "sessionId": "s-prune" } }),
            )
            .await;
        assert_eq!(listed_q.as_array().unwrap().len(), 1);
        assert_eq!(listed_q[0]["id"], pending["id"]);

        // Flood workers with stopped workers and verify terminal pruning preserves active workers
        for i in 0..(MAX_TERMINAL_WORKERS + 10) {
            let w = h
                .call(
                    "flint_worker_dispatch",
                    json!({ "request": { "title": format!("w-{i}") } }),
                )
                .await;
            let _ = h
                .call(
                    "flint_worker_stop",
                    json!({ "request": { "workerId": w["id"] } }),
                )
                .await;
        }
        let active_w = h
            .call(
                "flint_worker_dispatch",
                json!({ "request": { "title": "active-worker" } }),
            )
            .await;
        let all_workers = h.call("flint_worker_list", json!({})).await;
        let arr = all_workers.as_array().unwrap();
        assert_eq!(arr.len(), MAX_TERMINAL_WORKERS + 1);
        assert!(arr.iter().any(|w| w["id"] == active_w["id"]));

        // Verify disk-backed turn_queue.json only kept <= MAX_TERMINAL_TURN_PROMPTS terminal prompts
        let tq_raw = fs::read_to_string(h.base_dir.join("chat_ai").join("turn_queue.json")).unwrap();
        let tq_val: Value = serde_json::from_str(&tq_raw).unwrap();
        let terminal_on_disk = tq_val["prompts"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|p| p["status"] != "pending")
            .count();
        assert!(terminal_on_disk <= MAX_TERMINAL_TURN_PROMPTS);
    }

    #[tokio::test]
    async fn restore_session_view_reads_tauri_projects_layout_compacts_and_matches_contracts() {
        let root = std::env::temp_dir().join(format!(
            "flint-daemon-rpc-chat-ai-view-{}-{}",
            std::process::id(),
            Uuid::new_v4().simple()
        ));
        let _ = fs::remove_dir_all(&root);
        let roots = crate::config::FlintStorageRoots::from_test_root(root.clone());
        let ws_dir = root.join("workspace-proj");
        fs::create_dir_all(&ws_dir).unwrap();

        let config_store = Arc::new(ConfigStore::new(
            roots.user_root.join("config").join("app.json"),
        ));
        let ws_store = Arc::new(crate::workspace::WorkspaceStore::with_roots(roots.clone()));
        let ws_info = ws_store
            .open_path(&ws_dir.to_string_lossy())
            .await
            .expect("open workspace");
        let sessions_store = Arc::new(SessionStore::with_roots(
            roots.clone(),
            Some(Arc::clone(&ws_store)),
        ));
        let chat_store = Arc::new(ChatAiStore::from_stores(
            Arc::clone(&config_store),
            Arc::clone(&sessions_store),
        ));

        let mut router = DaemonRouter::new();
        register_chat_ai_commands_with_store(&mut router, Arc::clone(&chat_store));
        let events = DaemonEventBus::new(32);

        let sessions_dir = roots.local_workspace_sessions_dir(&ws_dir);

        // 1. Seed native `Standard` session with 3 turns + oversized tool result + context usage.
        let std_sid = "sess-std-tauri";
        let std_turns_dir = sessions_dir.join(std_sid).join("turns");
        fs::create_dir_all(&std_turns_dir).unwrap();
        fs::write(
            sessions_dir.join(std_sid).join("metadata.json"),
            serde_json::to_string(&json!({
                "schema_version": 2,
                "sessionId": std_sid,
                "sessionName": "Native Standard Session",
                "agentType": "Standard",
                "modelName": "auto",
                "createdAt": 1_796_678_806_785u64,
                "lastActiveAt": 1_796_678_900_000u64,
                "turnCount": 3,
                "messageCount": 6,
                "toolCallCount": 1,
                "status": "active",
                "currentContextUsage": {
                    "usedTokens": 4200,
                    "maxTokens": 200000
                },
                "workspaceId": ws_info.id,
                "workspacePath": ws_dir.to_string_lossy()
            }))
            .unwrap(),
        )
        .unwrap();
        let long_prompt = "a".repeat(400);
        let huge_tool_output = "z".repeat(24 * 1024);
        for idx in 0..3usize {
            let content = if idx == 0 {
                long_prompt.clone()
            } else {
                format!("Turn {idx} prompt")
            };
            let tool_items = if idx == 2 {
                json!([{
                    "id": "tool-huge",
                    "toolName": "Read",
                    "toolCall": { "id": "tc-huge", "input": { "path": "big.log" } },
                    "toolResult": {
                        "result": huge_tool_output,
                        "resultForAssistant": "assistant-only",
                        "success": true
                    },
                    "startTime": 1_796_678_807_000u64
                }])
            } else {
                json!([])
            };
            fs::write(
                std_turns_dir.join(format!("turn-{idx:04}.json")),
                serde_json::to_string(&json!({
                    "schema_version": 2,
                    "turnId": format!("std-turn-{idx}"),
                    "turnIndex": idx,
                    "sessionId": std_sid,
                    "timestamp": 1_796_678_807_000u64 + (idx as u64) * 1000,
                    "kind": "user_dialog",
                    "userMessage": {
                        "id": format!("um-{idx}"),
                        "content": content,
                        "timestamp": 1_796_678_807_000u64 + (idx as u64) * 1000
                    },
                    "modelRounds": [{
                        "id": format!("rnd-{idx}"),
                        "turnId": format!("std-turn-{idx}"),
                        "roundIndex": 0,
                        "timestamp": 1_796_678_807_500u64,
                        "textItems": [{
                            "id": format!("txt-{idx}"),
                            "content": format!("Reply {idx}"),
                            "isStreaming": false,
                            "timestamp": 1_796_678_807_500u64
                        }],
                        "toolItems": tool_items,
                        "thinkingItems": [],
                        "startTime": 1_796_678_807_200u64,
                        "status": "completed"
                    }],
                    "startTime": 1_796_678_807_000u64,
                    "status": "completed"
                }))
                .unwrap(),
            )
            .unwrap();
        }

        // 2. Seed `acp:antigravity` session in the same `~/.flint/projects/<24-hex>/sessions/` tree.
        let acp_sid = "sess-acp-tauri";
        let acp_turns_dir = sessions_dir.join(acp_sid).join("turns");
        fs::create_dir_all(&acp_turns_dir).unwrap();
        fs::write(
            sessions_dir.join(acp_sid).join("metadata.json"),
            serde_json::to_string(&json!({
                "schema_version": 2,
                "sessionId": acp_sid,
                "sessionName": "ACP Antigravity Session",
                "agentType": "acp:antigravity",
                "modelName": "gemini-3.1-pro",
                "createdAt": 1_796_678_900_000u64,
                "lastActiveAt": 1_796_678_950_000u64,
                "turnCount": 1,
                "messageCount": 2,
                "toolCallCount": 0,
                "status": "active",
                "customMetadata": {
                    "provider": "acp",
                    "acpClientId": "antigravity"
                },
                "workspaceId": ws_info.id
            }))
            .unwrap(),
        )
        .unwrap();
        fs::write(
            acp_turns_dir.join("turn-0000.json"),
            serde_json::to_string(&json!({
                "schema_version": 2,
                "turnId": "acp-turn-0",
                "turnIndex": 0,
                "sessionId": acp_sid,
                "timestamp": 1_796_678_901_000u64,
                "kind": "user_dialog",
                "agentType": "acp:antigravity",
                "userMessage": {
                    "id": "acp-um-0",
                    "content": "Hello Antigravity",
                    "timestamp": 1_796_678_901_000u64
                },
                "modelRounds": [],
                "startTime": 1_796_678_901_000u64,
                "status": "completed"
            }))
            .unwrap(),
        )
        .unwrap();

        // Missing session MUST return an error instead of fabricating empty turns.
        let missing = router
            .dispatch(
                "restore_session_view",
                json!({ "request": { "sessionId": "does-not-exist", "workspaceId": ws_info.id } }),
                events.clone(),
            )
            .await;
        assert!(missing.error.is_some());
        assert!(missing
            .error
            .as_ref()
            .unwrap()
            .message
            .contains("Session metadata not found: does-not-exist"));

        // Native Standard restore with tailTurnCount = 1 verifies full contract.
        let std_view = router
            .dispatch(
                "restore_session_view",
                json!({
                    "request": {
                        "sessionId": std_sid,
                        "workspaceId": ws_info.id,
                        "tailTurnCount": 1
                    }
                }),
                events.clone(),
            )
            .await;
        assert!(std_view.error.is_none(), "{:?}", std_view.error);
        let sv = std_view.result.unwrap();
        assert_eq!(sv["executionProjection"], Value::Null);
        assert_eq!(sv["contextRestoreState"], "pending");
        assert_eq!(sv["isPartial"], true);
        assert_eq!(sv["loadedTurnCount"], 1);
        assert_eq!(sv["totalTurnCount"], 3);
        assert_eq!(sv["session"]["state"], "Idle");
        assert_eq!(sv["session"]["createdAt"], 1_796_678_806u64);
        assert_eq!(sv["session"]["turnCount"], 3);
        assert_eq!(sv["session"]["modelName"], "primary");
        assert_eq!(sv["currentContextUsage"]["usedTokens"], 4200);
        assert_eq!(sv["turnCatalog"]["sessionId"], std_sid);
        assert_eq!(sv["turnCatalog"]["schemaVersion"], 1);
        assert_eq!(sv["turnCatalog"]["complete"], true);
        assert_eq!(sv["turnCatalog"]["entries"][0]["previewTruncated"], true);
        assert_eq!(
            sv["turnCatalog"]["entries"][0]["preview"]
                .as_str()
                .unwrap()
                .chars()
                .count(),
            SESSION_TURN_CATALOG_PREVIEW_CHAR_LIMIT
        );
        // Oversized tool result is compacted and `resultForAssistant` is stripped.
        let tool_res = &sv["turns"][0]["modelRounds"][0]["toolItems"][0]["toolResult"];
        assert!(tool_res.get("resultForAssistant").is_none());
        assert!(
            tool_res["result"].as_str().unwrap().chars().count()
                <= crate::sessions::SESSION_VIEW_TOOL_RESULT_STRING_CHAR_LIMIT
        );

        // ACP session emits `executionProjection: "acp"`, `runtimeEventSnapshot: null`
        // when idle (so frontend `coerceRuntimeEventSnapshot` never wipes the latest
        // turn's `modelRounds`), and `createdAt` in seconds.
        let acp_view = router
            .dispatch(
                "restore_session_view",
                json!({ "request": { "sessionId": acp_sid, "workspaceId": ws_info.id } }),
                events.clone(),
            )
            .await
            .result
            .unwrap();
        assert_eq!(acp_view["executionProjection"], "acp");
        assert!(
            acp_view["runtimeEventSnapshot"].is_null(),
            "idle ACP restore_session_view must return null runtimeEventSnapshot, got: {}",
            acp_view["runtimeEventSnapshot"]
        );
        assert_eq!(acp_view["session"]["agentType"], "acp:antigravity");
        assert_eq!(acp_view["session"]["createdAt"], 1_796_678_900u64);
        assert_eq!(acp_view["turnCatalog"]["sessionId"], acp_sid);
        assert_eq!(acp_view["turns"].as_array().unwrap().len(), 1);

        // `load_session_turn_window` compacts tool results and returns `turnCatalog.sessionId`.
        let win = router
            .dispatch(
                "load_session_turn_window",
                json!({
                    "request": {
                        "sessionId": std_sid,
                        "workspaceId": ws_info.id,
                        "targetStorageTurnIndex": 2,
                        "before": 0,
                        "after": 0
                    }
                }),
                events.clone(),
            )
            .await
            .result
            .unwrap();
        assert_eq!(win["status"], "ready");
        assert_eq!(win["turnCatalog"]["sessionId"], std_sid);
        assert!(
            win["turns"][0]["modelRounds"][0]["toolItems"][0]["toolResult"]["result"]
                .as_str()
                .unwrap()
                .chars()
                .count()
                <= crate::sessions::SESSION_VIEW_TOOL_RESULT_STRING_CHAR_LIMIT
        );

        // `editor_ai_stream` emits `editor-ai://error` on failure.
        let mut rx = events.subscribe();
        let bad_editor = router
            .dispatch(
                "editor_ai_stream",
                json!({ "request": { "requestId": "ed-fail-1" } }),
                events.clone(),
            )
            .await;
        assert!(bad_editor.error.is_some());
        let err_evt = rx.recv().await.expect("expected editor-ai://error event");
        assert_eq!(err_evt.event, "editor-ai://error");
        assert_eq!(err_evt.payload["requestId"], "ed-fail-1");

        let _ = fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn acp_journal_backfill_and_projection_enrichment_match_tauri_contracts() {
        let root = std::env::temp_dir().join(format!(
            "flint-daemon-chat-ai-acp-backfill-{}-{}",
            std::process::id(),
            Uuid::new_v4().simple()
        ));
        let roots = crate::config::FlintStorageRoots::from_user_root(root.join("user"));
        let config_store = Arc::new(ConfigStore::new(root.join("config.json")));
        let sessions_store = Arc::new(SessionStore::with_roots(roots.clone(), None));
        let acp_bridge = Arc::new(crate::acp_bridge::DaemonAcpBridge::with_roots(roots));
        sessions_store.attach_acp_bridge(Arc::clone(&acp_bridge));

        let mut router = DaemonRouter::new();
        register_chat_ai_commands(
            &mut router,
            Arc::clone(&config_store),
            Arc::clone(&sessions_store),
        );
        let events = DaemonEventBus::new(32);

        let sid = "acp-live-session";
        let journal = acp_bridge.event_journal();
        let start_cursor = journal
            .record_until_checkpoint(&openbitfun_events::AgenticEvent::DialogTurnStarted {
                session_id: sid.to_string(),
                turn_id: "turn-live-1".to_string(),
                turn_index: 0,
                user_input: "hello".to_string(),
                original_user_input: Some("hello".to_string()),
                user_message_metadata: None,
                session_binding: None,
            })
            .expect("start cursor");
        let _ = journal.record_until_checkpoint(
            &openbitfun_events::AgenticEvent::ModelRoundStarted {
                session_id: sid.to_string(),
                turn_id: "turn-live-1".to_string(),
                round_id: "round-1".to_string(),
                round_group_id: None,
                round_index: 0,
                model_config_id: "acp:antigravity".to_string(),
                effective_model_name: "gemini-4-neon".to_string(),
                routing: None,
            },
        );
        let text_cursor = journal
            .record_until_checkpoint(&openbitfun_events::AgenticEvent::TextChunk {
                session_id: sid.to_string(),
                turn_id: "turn-live-1".to_string(),
                round_id: "round-1".to_string(),
                attempt_id: None,
                attempt_index: None,
                text: "streaming reply".to_string(),
            })
            .expect("text cursor");

        let backfill = router
            .dispatch(
                "load_session_event_backfill",
                json!({
                    "request": {
                        "sessionId": sid,
                        "streamId": start_cursor.stream_id,
                        "cursor": 0
                    }
                }),
                events.clone(),
            )
            .await
            .result
            .unwrap();
        assert_eq!(backfill["kind"], "delta");
        assert_eq!(backfill["streamId"], start_cursor.stream_id);
        assert_eq!(backfill["cursor"], text_cursor.cursor);
        assert_eq!(backfill["events"].as_array().unwrap().len(), 3);
        assert_eq!(backfill["interactionSnapshot"]["sessionId"], sid);

        let enriched = project_agentic_events_for_frontend(journal.snapshot(sid).events, true);
        assert_eq!(enriched[0]["eventName"], "agentic://dialog-turn-started");
        assert!(enriched[0]["payload"]["turnIndex"].is_null());
        assert_eq!(enriched[1]["eventName"], "agentic://model-round-started");
        assert_eq!(
            enriched[1]["payload"]["renderHints"]["disableExploreGrouping"],
            true
        );

        // Releasing the session clears the in-memory replay journal so deleted sessions do not replay stale events.
        acp_bridge.release_session(sid).await;
        assert!(journal.snapshot(sid).events.is_empty());

        let _ = fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn start_user_question_interaction_and_interaction_snapshot_forward_to_user_input_manager() {
        let root = std::env::temp_dir().join(format!(
            "flint-chat-ai-uim-{}",
            Uuid::new_v4().simple()
        ));
        fs::create_dir_all(&root).unwrap();
        let config_store = Arc::new(ConfigStore::new(root.join("config.json")));
        let sessions_store = Arc::new(SessionStore::new(root.join("sessions")));
        let store = Arc::new(ChatAiStore::from_stores(
            Arc::clone(&config_store),
            Arc::clone(&sessions_store),
        ));
        let mut router = DaemonRouter::new();
        register_chat_ai_commands_with_store(&mut router, Arc::clone(&store));
        let events = DaemonEventBus::new(16);

        let uim = openbitfun_core::service::host_bridges::user_input_manager::get_user_input_manager();
        let session_id = format!("sess-chat-uim-{}", Uuid::new_v4().simple());
        let tool_id = format!("tool-chat-uim-{}", Uuid::new_v4().simple());
        let (tx, _rx) = tokio::sync::oneshot::channel();
        let _reg = uim.register_question(
            openbitfun_core::service::host_bridges::user_input_manager::PendingUserQuestion::new(
                tool_id.clone(),
                session_id.clone(),
                Some("turn-1".into()),
                None,
                json!({ "responseDeadlineMs": 12345 }),
            ),
            tx,
        );

        let before_snap = store.interaction_snapshot(&session_id);
        assert_eq!(
            before_snap["userQuestions"]["questions"]
                .as_array()
                .unwrap()
                .len(),
            1
        );

        let start_resp = router
            .dispatch(
                "start_user_question_interaction",
                json!({
                    "request": {
                        "sessionId": session_id,
                        "toolId": tool_id
                    }
                }),
                events.clone(),
            )
            .await;
        assert!(start_resp.error.is_none());

        let snap = uim.pending_question_snapshot(&session_id);
        assert_eq!(snap.questions.len(), 1);
        assert!(snap.questions[0].interaction_started);

        let _ = fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn manage_dialog_queue_falls_back_to_kernel_active_turn_id() {
        // Deterministic fallback check on queue snapshot when queue.active_turn_id is None.
        let q = SessionDialogQueueState::new();
        assert_eq!(
            q.snapshot("sess-snap", None, Some("turn-kernel-1".into()))["activeTurnId"],
            "turn-kernel-1"
        );

        let root = std::env::temp_dir().join(format!(
            "flint-chat-ai-active-turn-{}",
            Uuid::new_v4().simple()
        ));
        let ws_dir = root.join("ws");
        fs::create_dir_all(&ws_dir).unwrap();
        let config_store = Arc::new(ConfigStore::new(root.join("config.json")));
        let workspace_store = Arc::new(crate::workspace::WorkspaceStore::new(
            root.join("workspaces.json"),
        ));
        let sessions_store = Arc::new(SessionStore::new(root.join("sessions")));
        let kernel_manager = Arc::new(crate::kernel::DaemonKernelManager::new(
            root.clone(),
            Arc::clone(&config_store),
            Arc::clone(&workspace_store),
            Arc::clone(&sessions_store),
        ));

        let events = DaemonEventBus::new(32);
        kernel_manager
            .open_session(
                crate::kernel::OpenKernelSessionRequest {
                    session_id: "sess-queue-active".into(),
                    workspace_path: Some(ws_dir.to_string_lossy().into_owned()),
                    workspace_id: None,
                    remote_connection_id: None,
                    preset_id: None,
                    model_id: None,
                    ..Default::default()
                },
                events.clone(),
            )
            .await
            .unwrap();

        let mut router = DaemonRouter::new();
        register_chat_ai_commands_with_runtime(
            &mut router,
            Arc::clone(&config_store),
            Arc::clone(&sessions_store),
            None,
            Some(Arc::clone(&kernel_manager)),
        );

        // Enqueue via kernel directly with a custom turn_id (not via manage_dialog_queue),
        // then list queue immediately: `activeTurnId` falls back to kernel's active turn.
        kernel_manager
            .submit_turn_with_id(
                "sess-queue-active",
                Some("turn-direct-42".into()),
                "hello".into(),
                vec![],
            )
            .unwrap();

        let list_resp = router
            .dispatch(
                "manage_dialog_queue",
                json!({
                    "request": {
                        "sessionId": "sess-queue-active",
                        "action": "list"
                    }
                }),
                events.clone(),
            )
            .await;
        assert!(list_resp.error.is_none());
        let _ = kernel_manager.cancel_turn("sess-queue-active");
        let _ = fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn manage_dialog_queue_and_kernel_dispatch_reject_acp_sessions() {
        let root = std::env::temp_dir().join(format!(
            "flint-chat-ai-acp-guard-{}",
            Uuid::new_v4().simple()
        ));
        let ws_dir = root.join("ws");
        fs::create_dir_all(&ws_dir).unwrap();
        let config_store = Arc::new(ConfigStore::new(root.join("config.json")));
        let workspace_store = Arc::new(crate::workspace::WorkspaceStore::new(
            root.join("workspaces.json"),
        ));
        let sessions_store = Arc::new(SessionStore::new(root.join("sessions")));
        let kernel_manager = Arc::new(crate::kernel::DaemonKernelManager::new(
            root.clone(),
            Arc::clone(&config_store),
            Arc::clone(&workspace_store),
            Arc::clone(&sessions_store),
        ));
        let store = Arc::new(ChatAiStore::from_stores(
            Arc::clone(&config_store),
            Arc::clone(&sessions_store),
        ));
        store.attach_kernel_manager(Arc::clone(&kernel_manager));

        // Seed a persisted ACP session whose sessionId does NOT start with `acp:`,
        // to verify metadata-based ACP detection as well.
        let persisted_acp_sid = "sess-persisted-acp";
        let persisted_dir = root
            .join("sessions")
            .join("workspaces")
            .join("ws-acp")
            .join(persisted_acp_sid);
        fs::create_dir_all(&persisted_dir).unwrap();
        fs::write(
            persisted_dir.join("metadata.json"),
            serde_json::to_string(&json!({
                "schema_version": 2,
                "sessionId": persisted_acp_sid,
                "sessionName": "Persisted ACP",
                "agentType": "acp:antigravity",
                "modelName": "gemini-3.1-pro",
                "createdAt": 1_796_678_900_000u64,
                "lastActiveAt": 1_796_678_950_000u64,
                "turnCount": 0,
                "messageCount": 0,
                "toolCallCount": 0,
                "status": "active",
                "customMetadata": {
                    "provider": "acp",
                    "acpClientId": "antigravity"
                }
            }))
            .unwrap(),
        )
        .unwrap();

        let mut router = DaemonRouter::new();
        register_chat_ai_commands_with_store(&mut router, Arc::clone(&store));
        let events = DaemonEventBus::new(32);

        // 1. Direct `acp:*` session ID is rejected cleanly for both `submit` and `list`.
        let submit_prefix = router
            .dispatch(
                "manage_dialog_queue",
                json!({
                    "request": {
                        "sessionId": "acp:antigravity-1",
                        "action": "submit",
                        "message": { "content": "hello", "agentType": "Standard" }
                    }
                }),
                events.clone(),
            )
            .await;
        assert!(submit_prefix.error.is_some());
        assert!(submit_prefix
            .error
            .as_ref()
            .unwrap()
            .message
            .contains("ACP session"));
        assert!(!kernel_manager.has_session("acp:antigravity-1"));

        // 2. Persisted ACP session metadata is detected and rejected cleanly.
        let submit_meta = router
            .dispatch(
                "manage_dialog_queue",
                json!({
                    "request": {
                        "sessionId": persisted_acp_sid,
                        "action": "submit",
                        "message": { "content": "hello" }
                    }
                }),
                events.clone(),
            )
            .await;
        assert!(submit_meta.error.is_some());
        assert!(submit_meta
            .error
            .as_ref()
            .unwrap()
            .message
            .contains("ACP session"));
        assert!(!kernel_manager.has_session(persisted_acp_sid));

        // 3. Explicit `message.agentType: "acp:*"` is also rejected cleanly.
        let submit_agent = router
            .dispatch(
                "manage_dialog_queue",
                json!({
                    "request": {
                        "sessionId": "sess-normal-id",
                        "action": "submit",
                        "message": { "content": "hello", "agentType": "acp:claude-code" }
                    }
                }),
                events.clone(),
            )
            .await;
        assert!(submit_agent.error.is_some());
        assert!(!kernel_manager.has_session("sess-normal-id"));

        // 4. `dispatch_kernel_turn` itself refuses ACP sessions without touching kernel.
        let payload = DialogQueueExecutionPayload {
            turn_id: Some("turn-acp-guard".to_string()),
            content: "hello".to_string(),
            original_user_input: Some("hello".to_string()),
            images: Vec::new(),
            user_message_metadata: None,
            workspace_id: None,
            workspace_path: Some(ws_dir.to_string_lossy().into_owned()),
            remote_connection_id: None,
            model_id: None,
        };
        let direct_err = store
            .dispatch_kernel_turn(
                &kernel_manager,
                "acp:antigravity-direct",
                "Standard",
                &payload,
                &events,
            )
            .await
            .expect_err("dispatch_kernel_turn must reject acp:* session");
        assert!(direct_err.contains("ACP session"));
        assert!(!kernel_manager.has_session("acp:antigravity-direct"));

        // Confirm no dialog queue entries were created for any rejected ACP session.
        {
            let guard = store.state.lock().await;
            assert!(guard.dialog_queues.get(&"acp:antigravity-1".to_string()).is_none());
            assert!(guard
                .dialog_queues
                .get(&persisted_acp_sid.to_string())
                .is_none());
            assert!(guard.dialog_queues.get(&"sess-normal-id".to_string()).is_none());
        }

        let _ = fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn restore_session_view_recovers_interrupted_acp_history_and_pending_turn() {
        let root = std::env::temp_dir().join(format!(
            "flint-chat-ai-acp-recover-{}",
            Uuid::new_v4().simple()
        ));
        let sessions_dir = root.join("sessions");
        let acp_sid = "sess-acp-interrupted";
        let acp_sess_dir = sessions_dir
            .join("workspaces")
            .join("ws-acp")
            .join(acp_sid);
        let turns_dir = acp_sess_dir.join("turns");
        fs::create_dir_all(&turns_dir).unwrap();

        fs::write(
            acp_sess_dir.join("metadata.json"),
            serde_json::to_string(&json!({
                "schema_version": 2,
                "sessionId": acp_sid,
                "sessionName": "Interrupted ACP Session",
                "agentType": "acp:antigravity",
                "modelName": "gemini-3.1-pro",
                "createdAt": 1_796_679_000_000u64,
                "lastActiveAt": 1_796_679_100_000u64,
                "turnCount": 2,
                "messageCount": 4,
                "toolCallCount": 1,
                "status": "active",
                "customMetadata": {
                    "provider": "acp",
                    "acpClientId": "antigravity",
                    "acpPendingTurn": {
                        "turnId": "acp-pending-turn-2",
                        "turnIndex": 2,
                        "sessionId": acp_sid,
                        "timestamp": 1_796_679_110_000u64,
                        "kind": "user_dialog",
                        "agentType": "acp:antigravity",
                        "userMessage": {
                            "id": "acp-um-2",
                            "content": "Follow up before crash",
                            "timestamp": 1_796_679_110_000u64
                        },
                        "modelRounds": [],
                        "startTime": 1_796_679_110_000u64,
                        "status": "in_progress"
                    }
                }
            }))
            .unwrap(),
        )
        .unwrap();

        // Turn 0: completed
        fs::write(
            turns_dir.join("turn-0000.json"),
            serde_json::to_string(&json!({
                "schema_version": 2,
                "turnId": "acp-turn-0",
                "turnIndex": 0,
                "sessionId": acp_sid,
                "timestamp": 1_796_679_001_000u64,
                "kind": "user_dialog",
                "agentType": "acp:antigravity",
                "userMessage": {
                    "id": "acp-um-0",
                    "content": "Initial question",
                    "timestamp": 1_796_679_001_000u64
                },
                "modelRounds": [{
                    "id": "mr-0",
                    "turnId": "acp-turn-0",
                    "roundIndex": 0,
                    "timestamp": 1_796_679_001_500u64,
                    "textItems": [{
                        "id": "txt-0",
                        "content": "Initial answer",
                        "isStreaming": false,
                        "timestamp": 1_796_679_001_600u64
                    }],
                    "toolItems": [],
                    "thinkingItems": [],
                    "startTime": 1_796_679_001_500u64,
                    "status": "completed"
                }],
                "startTime": 1_796_679_001_000u64,
                "status": "completed"
            }))
            .unwrap(),
        )
        .unwrap();

        // Turn 1: interrupted mid-stream with streaming text and running tool
        fs::write(
            turns_dir.join("turn-0001.json"),
            serde_json::to_string(&json!({
                "schema_version": 2,
                "turnId": "acp-turn-1",
                "turnIndex": 1,
                "sessionId": acp_sid,
                "timestamp": 1_796_679_050_000u64,
                "kind": "user_dialog",
                "agentType": "acp:antigravity",
                "userMessage": {
                    "id": "acp-um-1",
                    "content": "Run diagnostics",
                    "timestamp": 1_796_679_050_000u64
                },
                "modelRounds": [{
                    "id": "mr-1",
                    "turnId": "acp-turn-1",
                    "roundIndex": 0,
                    "timestamp": 1_796_679_051_000u64,
                    "textItems": [{
                        "id": "txt-1",
                        "content": "Partial streamed reply",
                        "isStreaming": true,
                        "timestamp": 1_796_679_052_000u64
                    }],
                    "toolItems": [{
                        "id": "tool-1",
                        "toolName": "ExecCommand",
                        "toolCall": { "id": "tool-1", "input": { "command": "cargo test" } },
                        "startTime": 1_796_679_052_500u64,
                        "status": "running"
                    }],
                    "thinkingItems": [{
                        "id": "think-1",
                        "content": "Checking logs...",
                        "isStreaming": true,
                        "isCollapsed": false,
                        "timestamp": 1_796_679_051_200u64
                    }],
                    "startTime": 1_796_679_051_000u64,
                    "status": "streaming"
                }],
                "startTime": 1_796_679_050_000u64,
                "status": "in_progress"
            }))
            .unwrap(),
        )
        .unwrap();

        let config_store = Arc::new(ConfigStore::new(root.join("config.json")));
        let sessions_store = Arc::new(SessionStore::new(sessions_dir));
        let mut router = DaemonRouter::new();
        register_chat_ai_commands(
            &mut router,
            Arc::clone(&config_store),
            Arc::clone(&sessions_store),
        );
        let events = DaemonEventBus::new(32);

        let resp = router
            .dispatch(
                "restore_session_view",
                json!({ "request": { "sessionId": acp_sid } }),
                events.clone(),
            )
            .await;
        assert!(resp.error.is_none(), "restore failed: {:?}", resp.error);
        let view = resp.result.unwrap();

        assert_eq!(view["executionProjection"], "acp");
        assert!(view["runtimeEventSnapshot"].is_null());
        assert_eq!(view["totalTurnCount"], 3);
        let turns = view["turns"].as_array().unwrap();
        assert_eq!(turns.len(), 3);

        // Turn 0 untouched
        assert_eq!(turns[0]["turnId"], "acp-turn-0");
        assert_eq!(turns[0]["status"], "completed");

        // Turn 1 settled from in_progress -> cancelled/interrupted_by_restart with content preserved
        assert_eq!(turns[1]["turnId"], "acp-turn-1");
        assert_eq!(turns[1]["status"], "cancelled");
        assert_eq!(turns[1]["finishReason"], "interrupted_by_restart");
        assert_eq!(turns[1]["hasFinalResponse"], true);
        let round1 = &turns[1]["modelRounds"][0];
        assert_eq!(round1["status"], "cancelled");
        assert_eq!(round1["textItems"][0]["content"], "Partial streamed reply");
        assert_eq!(round1["textItems"][0]["isStreaming"], false);
        assert_eq!(round1["thinkingItems"][0]["isStreaming"], false);
        assert_eq!(round1["toolItems"][0]["status"], "cancelled");
        assert_eq!(round1["toolItems"][0]["interruptionReason"], "app_restart");

        // Turn 2 recovered from `acpPendingTurn`
        assert_eq!(turns[2]["turnId"], "acp-pending-turn-2");
        assert_eq!(turns[2]["status"], "error");
        assert_eq!(turns[2]["finishReason"], "interrupted_by_restart");
        assert_eq!(
            turns[2]["userMessage"]["content"],
            "Follow up before crash"
        );

        let _ = fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn background_command_lifecycle_emits_events_on_state_transitions() {
        let h = TestHarness::new("bg-cmd-lifecycle");
        let sessions_store = Arc::new(SessionStore::new(h.base_dir.join("sessions")));
        let store = Arc::new(ChatAiStore::from_stores(
            Arc::clone(&h.config_store),
            Arc::clone(&sessions_store),
        ));
        let mut router = DaemonRouter::new();
        register_chat_ai_commands_with_store(&mut router, Arc::clone(&store));

        let mut rx = h.events.subscribe();

        // 1. Registering a running background command emits `backend-event-backgroundcommandlifecycle`
        store
            .register_background_command(
                BackgroundCommandActivityRecord {
                    agent_session_id: Some("sess-bg-1".to_string()),
                    exec_session_id: 101,
                    command: "npm run dev".to_string(),
                    workdir: Some("/workspace/app".to_string()),
                    remote: false,
                    tty: true,
                    terminal_size: None,
                    status: "running".to_string(),
                    exit_code: None,
                    started_at: 1_796_679_000,
                    ended_at: None,
                    retained_bytes: 0,
                    retained_limit_bytes: DEFAULT_RETAINED_LIMIT_BYTES,
                    truncated_from_start: false,
                    chunks: VecDeque::from(["Server listening\n".to_string()]),
                    first_chunk: 0,
                    partial_first_chunk: false,
                },
                &h.events,
            )
            .await;

        let started_evt = rx.try_recv().expect("expected running lifecycle event");
        assert_eq!(started_evt.event, EVENT_BACKGROUND_COMMAND_LIFECYCLE);
        assert_eq!(started_evt.payload["type"], "BackgroundCommandLifecycle");
        let sv = &started_evt.payload["value"];
        assert_eq!(sv["agent_session_id"], "sess-bg-1");
        assert_eq!(sv["exec_session_id"], 101);
        assert_eq!(sv["command"], "npm run dev");
        assert_eq!(sv["workdir"], "/workspace/app");
        assert_eq!(sv["remote"], false);
        assert_eq!(sv["tty"], true);
        assert_eq!(sv["status"], "running");
        assert!(sv["exit_code"].is_null());
        assert_eq!(sv["started_at"], 1_796_679_000);
        assert!(sv["ended_at"].is_null());
        assert!(sv["timestamp"].as_u64().unwrap() > 0);

        // 2. `send_background_command_input` emits lifecycle update and appends output chunk
        let send_resp = router
            .dispatch(
                "send_background_command_input",
                json!({
                    "request": {
                        "execSessionId": 101,
                        "chars": "status",
                        "appendEnter": true
                    }
                }),
                h.events.clone(),
            )
            .await;
        assert!(send_resp.error.is_none());
        let input_evt = rx.try_recv().expect("expected input update lifecycle event");
        assert_eq!(input_evt.event, EVENT_BACKGROUND_COMMAND_LIFECYCLE);
        assert_eq!(input_evt.payload["value"]["status"], "running");

        let out_resp = router
            .dispatch(
                "read_background_command_output",
                json!({ "request": { "execSessionId": 101, "remote": false, "cursor": 0 } }),
                h.events.clone(),
            )
            .await
            .result
            .unwrap();
        assert_eq!(out_resp["chunks"].as_array().unwrap().len(), 2);
        assert_eq!(out_resp["chunks"][1], "status\n");

        // 3. `control_background_command` (`interrupt`) emits terminal lifecycle event in Unix seconds
        let ctrl_resp = router
            .dispatch(
                "control_background_command",
                json!({
                    "request": {
                        "execSessionId": 101,
                        "action": "interrupt"
                    }
                }),
                h.events.clone(),
            )
            .await;
        assert!(ctrl_resp.error.is_none());
        let interrupted_evt = rx.try_recv().expect("expected interrupted lifecycle event");
        assert_eq!(interrupted_evt.event, EVENT_BACKGROUND_COMMAND_LIFECYCLE);
        let iv = &interrupted_evt.payload["value"];
        assert_eq!(iv["exec_session_id"], 101);
        assert_eq!(iv["status"], "interrupted");
        let ended_at = iv["ended_at"].as_u64().expect("ended_at must be present");
        assert!(
            ended_at < 10_000_000_000,
            "ended_at must be Unix seconds, got {ended_at}"
        );

        // 4. `update_background_command_status` (`exited` with exit code) emits completed event
        let exited = store
            .update_background_command_status(101, "exited", Some(0), &h.events)
            .await
            .expect("record must exist");
        assert_eq!(exited.status, "exited");
        assert_eq!(exited.exit_code, Some(0));
        let exited_evt = rx.try_recv().expect("expected exited lifecycle event");
        assert_eq!(exited_evt.event, EVENT_BACKGROUND_COMMAND_LIFECYCLE);
        assert_eq!(exited_evt.payload["value"]["status"], "exited");
        assert_eq!(exited_evt.payload["value"]["exit_code"], 0);
    }

    #[test]
    fn acp_session_detection_supports_underscore_prefix_and_session_provider_metadata() {
        assert!(is_acp_session_id_prefix("acp_antigravity_ddfb1051-aa42-40bd"));
        assert!(is_acp_session_id_prefix("acp:omp:session-1"));
        assert!(!is_acp_session_id_prefix("a7c89ca7-e951-4433-b1ac-a1a814ee4506"));

        assert_eq!(
            infer_acp_client_id_from_session_id("acp_antigravity_ddfb1051-aa42-40bd"),
            Some("antigravity")
        );
        assert_eq!(
            infer_acp_client_id_from_session_id("acp:freehand:abc"),
            Some("freehand")
        );
        assert_eq!(
            infer_acp_client_id_from_session_id("a7c89ca7-e951-4433-b1ac-a1a814ee4506"),
            None
        );

        let meta: SessionMetadata = serde_json::from_value(json!({
            "sessionId": "acp_antigravity_ddfb1051",
            "sessionName": "ACP Session",
            "agentType": "Standard",
            "modelName": "gemini-2.5",
            "customMetadata": { "sessionProvider": "acp" }
        }))
        .unwrap();
        assert!(is_acp_session_metadata(&meta.session_id, &meta));
        assert_eq!(
            extract_acp_client_id_from_metadata(&meta.session_id, &meta).as_deref(),
            Some("antigravity")
        );

        let standard_meta: SessionMetadata = serde_json::from_value(json!({
            "sessionId": "a7c89ca7-e951-4433-b1ac-a1a814ee4506",
            "sessionName": "Standard Session",
            "agentType": "Standard",
            "modelName": "gpt-6"
        }))
        .unwrap();
        assert!(!is_acp_session_metadata(&standard_meta.session_id, &standard_meta));
        assert_eq!(
            extract_acp_client_id_from_metadata(&standard_meta.session_id, &standard_meta),
            None
        );
    }

    async fn spawn_mock_openai_sse_server(
        chunks: Vec<String>,
        delay_ms: u64,
    ) -> (String, tokio::task::JoinHandle<()>) {
        use axum::body::Body;
        use axum::http::header;
        use axum::response::Response;
        use axum::routing::post;
        use axum::Router;

        let chunks = Arc::new(chunks);
        let app = Router::new().route(
            "/v1/chat/completions",
            post({
                let chunks = Arc::clone(&chunks);
                move || {
                    let chunks = Arc::clone(&chunks);
                    async move {
                        let stream = async_stream_sse(chunks, delay_ms);
                        Response::builder()
                            .status(200)
                            .header(header::CONTENT_TYPE, "text/event-stream")
                            .body(Body::from_stream(stream))
                            .unwrap()
                    }
                }
            }),
        );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock sse server");
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (format!("http://{addr}/v1"), handle)
    }

    fn async_stream_sse(
        chunks: Arc<Vec<String>>,
        delay_ms: u64,
    ) -> impl futures_util::Stream<Item = Result<String, std::io::Error>> {
        let (tx, rx) = tokio::sync::mpsc::channel::<Result<String, std::io::Error>>(16);
        tokio::spawn(async move {
            for (idx, chunk) in chunks.iter().enumerate() {
                if delay_ms > 0 {
                    tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                }
                let frame = json!({
                    "id": format!("chatcmpl-mock-{idx}"),
                    "object": "chat.completion.chunk",
                    "model": "mock-gpt",
                    "choices": [{
                        "index": 0,
                        "delta": { "content": chunk },
                        "finish_reason": Value::Null
                    }]
                });
                if tx.send(Ok(format!("data: {frame}\n\n"))).await.is_err() {
                    return;
                }
            }
            let stop_frame = json!({
                "id": "chatcmpl-mock-end",
                "object": "chat.completion.chunk",
                "model": "mock-gpt",
                "choices": [{
                    "index": 0,
                    "delta": {},
                    "finish_reason": "stop"
                }],
                "usage": {
                    "prompt_tokens": 12,
                    "completion_tokens": 6
                }
            });
            let _ = tx.send(Ok(format!("data: {stop_frame}\n\n"))).await;
            let _ = tx.send(Ok("data: [DONE]\n\n".to_string())).await;
        });

        futures_util::stream::unfold(rx, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
        })
    }

    async fn configure_mock_model(h: &TestHarness, base_url: &str, id: &str) {
        h.config_store
            .set_path(
                "ai.models",
                json!([{
                    "id": id,
                    "name": "Mock Chat",
                    "provider": "openai",
                    "model_name": "mock-gpt",
                    "base_url": base_url,
                    "api_key": "sk-mock-local-test-key",
                    "enabled": true
                }]),
                &h.events,
            )
            .await
            .unwrap();
        h.config_store
            .set_path(
                "ai.default_models",
                json!({
                    "primary": id,
                    "fast": id
                }),
                &h.events,
            )
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn btw_ask_stream_streams_real_kernel_chunks_and_supports_cancel() {
        let h = TestHarness::new("btw-real-stream");
        let (base_url, server_handle) =
            spawn_mock_openai_sse_server(vec!["Side ".to_string(), "answer!".to_string()], 0).await;
        configure_mock_model(&h, &base_url, "mock-btw").await;

        let mut rx = h.events.subscribe();
        let resp = h
            .call(
                "btw_ask_stream",
                json!({
                    "request": {
                        "requestId": "btw-real-1",
                        "sessionId": "parent-sess-1",
                        "childSessionId": "child-btw-1",
                        "question": "Explain briefly?",
                        "modelId": "mock-btw"
                    }
                }),
            )
            .await;
        assert_eq!(resp["ok"], true);
        assert_eq!(resp["modelTarget"]["sessionId"], "child-btw-1");
        assert_eq!(resp["modelTarget"]["selection"]["kind"], "model");
        assert_eq!(resp["modelTarget"]["selection"]["model_ref"], "mock-btw");

        let mut saw_started = false;
        let mut saw_completed = false;
        let mut streamed_text = String::new();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while tokio::time::Instant::now() < deadline && !saw_completed {
            match tokio::time::timeout(Duration::from_millis(500), rx.recv()).await {
                Ok(Ok(evt)) if evt.payload["sessionId"] == "child-btw-1" => match evt.event.as_str() {
                    "agentic://dialog-turn-started" => saw_started = true,
                    "agentic://text-chunk" => {
                        if let Some(t) = evt.payload["text"].as_str() {
                            streamed_text.push_str(t);
                        }
                    }
                    "agentic://dialog-turn-completed" => saw_completed = true,
                    _ => {}
                },
                Ok(Ok(_)) => {}
                _ => break,
            }
        }
        assert!(saw_started, "expected agentic://dialog-turn-started on childSessionId");
        assert!(saw_completed, "expected agentic://dialog-turn-completed on childSessionId");
        assert_eq!(streamed_text, "Side answer!");
        server_handle.abort();

        // Verify live cancellation on a slow stream.
        let (slow_url, slow_handle) = spawn_mock_openai_sse_server(
            vec!["part1 ".into(), "part2 ".into(), "part3".into()],
            400,
        )
        .await;
        configure_mock_model(&h, &slow_url, "mock-btw-slow").await;
        let mut rx_cancel = h.events.subscribe();
        let resp2 = h
            .call(
                "btw_ask_stream",
                json!({
                    "request": {
                        "requestId": "btw-cancel-1",
                        "sessionId": "parent-sess-1",
                        "childSessionId": "child-btw-cancel",
                        "question": "Take your time"
                    }
                }),
            )
            .await;
        assert_eq!(resp2["ok"], true);
        tokio::time::sleep(Duration::from_millis(80)).await;
        let _ = h
            .call("btw_cancel", json!({ "request": { "requestId": "btw-cancel-1" } }))
            .await;

        let mut saw_cancelled = false;
        let cancel_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while tokio::time::Instant::now() < cancel_deadline && !saw_cancelled {
            match tokio::time::timeout(Duration::from_millis(300), rx_cancel.recv()).await {
                Ok(Ok(evt))
                    if evt.payload["sessionId"] == "child-btw-cancel"
                        && evt.event == "agentic://dialog-turn-cancelled" =>
                {
                    saw_cancelled = true;
                }
                Ok(Ok(_)) => {}
                _ => break,
            }
        }
        assert!(saw_cancelled, "expected agentic://dialog-turn-cancelled after btw_cancel");
        slow_handle.abort();
    }

    #[tokio::test]
    async fn editor_ai_stream_streams_real_model_chunks_and_never_emits_stub_text() {
        let h = TestHarness::new("editor-ai-real");

        // 1. Without any configured model, emits real editor-ai://error (never stub text).
        let mut rx_unconf = h.events.subscribe();
        let res_unconf = h
            .call(
                "editor_ai_stream",
                json!({ "request": { "requestId": "ed-unconf", "prompt": "Continue sentence" } }),
            )
            .await;
        assert_eq!(res_unconf["ok"], true);
        let mut saw_unconf_err = false;
        for _ in 0..10 {
            if let Ok(Ok(evt)) = tokio::time::timeout(Duration::from_millis(500), rx_unconf.recv()).await {
                if evt.payload["requestId"] == "ed-unconf" {
                    assert_ne!(evt.event, "editor-ai://text-chunk");
                    assert_ne!(evt.event, "editor-ai://completed");
                    if evt.event == "editor-ai://error" {
                        saw_unconf_err = true;
                        break;
                    }
                }
            }
        }
        assert!(saw_unconf_err, "unconfigured editor_ai_stream must emit editor-ai://error");

        // 2. With configured mock SSE model, streams real chunks + completed event.
        let (base_url, server_handle) = spawn_mock_openai_sse_server(
            vec!["fn add(a: i32, b: i32) ".to_string(), "{ a + b }".to_string()],
            0,
        )
        .await;
        configure_mock_model(&h, &base_url, "mock-editor").await;

        let mut rx = h.events.subscribe();
        let res = h
            .call(
                "editor_ai_stream",
                json!({
                    "request": {
                        "requestId": "ed-real-1",
                        "prompt": "Write Rust add fn",
                        "modelId": "mock-editor"
                    }
                }),
            )
            .await;
        assert_eq!(res["ok"], true);

        let mut chunks = Vec::new();
        let mut completed_payload: Option<Value> = None;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while tokio::time::Instant::now() < deadline && completed_payload.is_none() {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                break;
            }
            match tokio::time::timeout(remaining, rx.recv()).await {
                Ok(Ok(evt)) if evt.payload["requestId"] == "ed-real-1" => match evt.event.as_str() {
                    "editor-ai://text-chunk" => {
                        let txt = evt.payload["text"].as_str().unwrap_or("").to_string();
                        assert!(!txt.contains("Processed editor prompt"));
                        chunks.push(txt);
                    }
                    "editor-ai://completed" => {
                        completed_payload = Some(evt.payload);
                    }
                    "editor-ai://error" => panic!("unexpected editor-ai://error: {}", evt.payload),
                    _ => {}
                },
                Ok(Ok(_)) => {}
                _ => break,
            }
        }
        assert_eq!(chunks, vec!["fn add(a: i32, b: i32) ", "{ a + b }"]);
        let done = completed_payload.expect("expected editor-ai://completed event");
        assert_eq!(done["fullText"], "fn add(a: i32, b: i32) { a + b }");
        assert_eq!(done["finishReason"], "stop");
        server_handle.abort();

        // 3. Cancellation suppresses completion on a slow stream.
        let (slow_url, slow_handle) =
            spawn_mock_openai_sse_server(vec!["slow1".into(), "slow2".into()], 400).await;
        configure_mock_model(&h, &slow_url, "mock-editor-slow").await;
        let mut rx_cancel = h.events.subscribe();
        let _ = h
            .call(
                "editor_ai_stream",
                json!({ "request": { "requestId": "ed-cancel-1", "prompt": "Slow prompt" } }),
            )
            .await;
        tokio::time::sleep(Duration::from_millis(60)).await;
        let _ = h
            .call("editor_ai_cancel", json!({ "request": { "requestId": "ed-cancel-1" } }))
            .await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        while let Ok(evt) = rx_cancel.try_recv() {
            if evt.payload["requestId"] == "ed-cancel-1" {
                assert_ne!(evt.event, "editor-ai://completed");
            }
        }
        slow_handle.abort();
    }

    #[tokio::test]
    async fn channel_sync_http_fetch_test_connection_and_redacted_preview_end_to_end() {
        use axum::http::{HeaderMap, StatusCode};
        use axum::routing::get;
        use axum::{Json, Router};

        let expected_secret = "sk-live-channel-secret-987654";
        let expected_auth = format!("Bearer {expected_secret}");
        let app = Router::new().route(
            "/v1/models",
            get({
                let expected_auth = expected_auth.clone();
                move |headers: HeaderMap| {
                    let expected_auth = expected_auth.clone();
                    async move {
                        let auth = headers
                            .get("authorization")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("");
                        if auth != expected_auth {
                            return (
                                StatusCode::UNAUTHORIZED,
                                Json(json!({
                                    "error": { "message": format!("Invalid token {auth}") }
                                })),
                            );
                        }
                        (
                            StatusCode::OK,
                            Json(json!({
                                "data": [
                                    {
                                        "id": "custom-remote-pro",
                                        "display_name": "Custom Remote Pro",
                                        "owned_by": "acme",
                                        "context_window": 128000
                                    },
                                    {
                                        "id": "custom-remote-fast",
                                        "owned_by": "acme"
                                    }
                                ]
                            })),
                        )
                    }
                }
            }),
        );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let base_url = format!("http://{addr}/v1");
        let bad_path_url = format!("http://{addr}/does-not-exist");

        let h = TestHarness::new("channel-sync-real");

        // 1. Real HTTP fetch returns remote models (not static builtin list).
        let fetched = h
            .call(
                "flint_channel_sync_fetch_models",
                json!({
                    "request": {
                        "protocol": "openai-compatible",
                        "baseUrl": base_url,
                        "apiKey": expected_secret,
                        "timeoutMs": 3000
                    }
                }),
            )
            .await;
        let models = fetched["models"].as_array().unwrap();
        assert_eq!(models.len(), 2);
        assert_eq!(models[0]["id"], "custom-remote-pro");
        assert_eq!(models[0]["displayName"], "Custom Remote Pro");
        assert_eq!(models[0]["contextWindow"], 128000);

        // 2. Real HTTP connection test: 200 ok, 401 unauthorized (with secret redacted), 404 not_found.
        let ok_probe = h
            .call(
                "flint_channel_sync_test_connection",
                json!({
                    "request": {
                        "protocol": "openai-compatible",
                        "baseUrl": base_url,
                        "apiKey": expected_secret,
                        "timeoutMs": 3000
                    }
                }),
            )
            .await;
        assert_eq!(ok_probe["ok"], true);
        assert_eq!(ok_probe["status"], 200);

        let bad_key = "sk-wrong-secret-000111222";
        let unauth_probe = h
            .call(
                "flint_channel_sync_test_connection",
                json!({
                    "request": {
                        "protocol": "openai-compatible",
                        "baseUrl": base_url,
                        "apiKey": bad_key,
                        "timeoutMs": 3000
                    }
                }),
            )
            .await;
        assert_eq!(unauth_probe["ok"], false);
        assert_eq!(unauth_probe["status"], 401);
        assert_eq!(unauth_probe["errorCode"], "unauthorized");
        assert!(
            !unauth_probe["message"].as_str().unwrap_or("").contains(bad_key),
            "connection error message must never leak API key"
        );

        let not_found_probe = h
            .call(
                "flint_channel_sync_test_connection",
                json!({
                    "request": {
                        "protocol": "openai-compatible",
                        "baseUrl": bad_path_url,
                        "apiKey": expected_secret,
                        "timeoutMs": 3000
                    }
                }),
            )
            .await;
        assert_eq!(not_found_probe["ok"], false);
        assert_eq!(not_found_probe["status"], 404);
        assert_eq!(not_found_probe["errorCode"], "not_found");

        server_handle.abort();

        // 3. Redacted preview reads real existing files and redacts both old and new secrets.
        let sync_home = h.base_dir.join("sync-home");
        let sync_cfg = h.base_dir.join("sync-cfg");
        let paths = chat_ai_streams::ChannelSyncPaths {
            home_dir: sync_home.clone(),
            config_dir: sync_cfg.clone(),
            flint_config_path: h.config_store.path().to_path_buf(),
        };
        let opencode_path = paths.opencode_path();
        fs::create_dir_all(opencode_path.parent().unwrap()).unwrap();
        let old_secret = "sk-old-opencode-secret-55555";
        fs::write(
            &opencode_path,
            serde_json::to_string_pretty(&json!({
                "provider": {
                    "acme": {
                        "name": "Acme Old",
                        "options": {
                            "baseURL": "https://old.example/v1",
                            "apiKey": old_secret
                        }
                    }
                }
            }))
            .unwrap(),
        )
        .unwrap();

        let existing_flint = vec![json!({
            "id": "acme:old-model",
            "name": "Acme / old-model",
            "provider": "openai",
            "model_name": "old-model",
            "api_key": old_secret,
            "metadata": { "flint_provider_id": "acme" }
        })];

        let previews = chat_ai_streams::preview_channel_sync_for_paths(
            &paths,
            &existing_flint,
            "acme",
            "Acme Gateway",
            chat_ai_streams::ChannelSyncProtocol::OpenAiCompatible,
            "https://new.example/v1",
            expected_secret,
            &[chat_ai_streams::RemoteChannelModel {
                id: "custom-remote-pro".to_string(),
                display_name: Some("Custom Remote Pro".to_string()),
                owned_by: Some("acme".to_string()),
                context_window: Some(128000),
            }],
            &["flint".to_string(), "opencode".to_string()],
        )
        .unwrap();

        assert_eq!(previews.len(), 2);
        for preview in &previews {
            let before = preview["redactedBefore"].as_str().unwrap();
            let after = preview["redactedAfter"].as_str().unwrap();
            assert!(!before.is_empty(), "redactedBefore must reflect existing content: {preview}");
            assert!(!before.contains(old_secret), "redactedBefore must redact existing secret");
            assert!(!after.contains(expected_secret), "redactedAfter must redact new secret");
            assert_eq!(preview["changed"], true);
        }
    }

    #[tokio::test]
    async fn git_commit_message_prefers_llm_and_falls_back_to_heuristic_when_unconfigured() {
        let h = TestHarness::new("git-commit-llm");
        let repo_dir = h.base_dir.join("repo");
        fs::create_dir_all(&repo_dir).unwrap();

        let run_git_sync = |args: &[&str]| {
            let mut cmd = std::process::Command::new("git");
            cmd.args(args).current_dir(&repo_dir);
            let out = cmd.output().expect("run git");
            assert!(
                out.status.success(),
                "git {:?} failed: {}",
                args,
                String::from_utf8_lossy(&out.stderr)
            );
        };
        run_git_sync(&["init"]);
        run_git_sync(&["config", "user.name", "Flint Test"]);
        run_git_sync(&["config", "user.email", "test@flint.local"]);
        run_git_sync(&["config", "commit.gpgsign", "false"]);
        fs::write(repo_dir.join("lib.rs"), "pub fn v() -> i32 { 1 }\n").unwrap();
        run_git_sync(&["add", "lib.rs"]);
        run_git_sync(&["commit", "-m", "initial"]);

        fs::write(
            repo_dir.join("lib.rs"),
            "pub fn v() -> i32 { 2 }\npub fn w() -> i32 { 3 }\n",
        )
        .unwrap();
        run_git_sync(&["add", "lib.rs"]);

        // 1. No model configured => graceful heuristic fallback.
        let fallback = h
            .call(
                "generate_commit_message",
                json!({ "request": { "repoPath": repo_dir.to_string_lossy() } }),
            )
            .await;
        assert_eq!(fallback["changesSummary"]["filesChanged"], 1);
        assert!(fallback["title"].as_str().unwrap().contains("lib.rs"));

        // 2. With configured mock LLM => uses LLM JSON output for generate/quick/preview.
        let llm_json = json!({
            "commit_type": "fix",
            "scope": "daemon",
            "title": "return updated version values",
            "body": "Update v() and add w() helper.",
            "footer": "Refs: #42",
            "confidence": 0.94
        })
        .to_string();
        let (base_url, server_handle) = spawn_mock_openai_sse_server(vec![llm_json], 0).await;
        configure_mock_model(&h, &base_url, "mock-commit").await;

        let generated = h
            .call(
                "generate_commit_message",
                json!({
                    "request": {
                        "repoPath": repo_dir.to_string_lossy(),
                        "options": {
                            "format": "Conventional",
                            "language": "English",
                            "includeBody": true
                        }
                    }
                }),
            )
            .await;
        assert_eq!(generated["commitType"], "Fix");
        assert_eq!(generated["scope"], "daemon");
        assert_eq!(generated["title"], "fix(daemon): return updated version values");
        assert_eq!(generated["body"], "Update v() and add w() helper.");
        assert_eq!(generated["footer"], "Refs: #42");
        assert_eq!(generated["changesSummary"]["filesChanged"], 1);

        let preview = h
            .call(
                "preview_commit_message",
                json!({ "request": { "repoPath": repo_dir.to_string_lossy() } }),
            )
            .await;
        assert_eq!(preview["commitType"], "Fix");
        assert_eq!(preview["title"], "fix(daemon): return updated version values");
        assert_eq!(preview["filesChanged"], 1);
        server_handle.abort();
    }

    #[tokio::test]
    async fn health_status_and_statistics_probe_real_storage_and_runtime_state() {
        let h = TestHarness::new("health-stats-real");

        // Seed a persisted session on disk so get_statistics discovers it.
        let sess_dir = h
            .base_dir
            .join("sessions")
            .join("workspaces")
            .join("ws-probe")
            .join("sess-disk-1");
        fs::create_dir_all(&sess_dir).unwrap();
        fs::write(
            sess_dir.join("metadata.json"),
            r#"{"sessionId":"sess-disk-1","sessionName":"Probe"}"#,
        )
        .unwrap();

        // Write valid config file with one enabled model -> ai_client becomes true automatically.
        configure_mock_model(&h, "http://127.0.0.1:9/v1", "probe-model").await;

        let healthy = h.call("get_health_status", json!({})).await;
        assert_eq!(healthy["status"], "healthy");
        assert_eq!(healthy["services"]["ai_client"], true);
        assert_eq!(healthy["services"]["config_service"], true);
        assert_eq!(healthy["services"]["filesystem_service"], true);
        assert_eq!(healthy["services"]["workspace_service"], true);
        assert_eq!(healthy["details"]["enabledModels"], 1);
        assert_eq!(healthy["details"]["persistedSessions"], 1);

        let stats = h.call("get_statistics", json!({})).await;
        assert_eq!(stats["persisted_sessions"], 1);
        assert!(stats["sessions_created"].as_u64().unwrap() >= 1);
        assert_eq!(stats["configured_models"], 1);
        assert_eq!(stats["enabled_models"], 1);

        // Corrupt config.json on disk -> config_service probe must genuinely report false/degraded.
        fs::write(h.config_store.path(), "{not-valid-json").unwrap();
        let degraded = h.call("get_health_status", json!({})).await;
        assert_eq!(degraded["status"], "degraded");
        assert_eq!(degraded["services"]["config_service"], false);
        assert_eq!(degraded["details"]["configReadable"], false);
    }

    #[tokio::test]
    async fn list_ai_models_by_config_fetches_real_remote_models_across_protocols() {
        use axum::http::{HeaderMap, StatusCode};
        use axum::routing::get;
        use axum::{Json, Router};

        let openai_secret = "sk-live-openai-discovery-999111";
        let anthropic_secret = "sk-ant-discovery-888222";
        let gemini_secret = "AIza-gemini-discovery-777333";

        let app = Router::new()
            .route(
                "/v1/models",
                get({
                    let expected_openai = format!("Bearer {openai_secret}");
                    let expected_anthropic = anthropic_secret.to_string();
                    move |headers: HeaderMap| {
                        let expected_openai = expected_openai.clone();
                        let expected_anthropic = expected_anthropic.clone();
                        async move {
                            if let Some(x_api_key) =
                                headers.get("x-api-key").and_then(|v| v.to_str().ok())
                            {
                                let ver = headers
                                    .get("anthropic-version")
                                    .and_then(|v| v.to_str().ok())
                                    .unwrap_or("");
                                if x_api_key != expected_anthropic || ver != "2023-06-01" {
                                    return (
                                        StatusCode::UNAUTHORIZED,
                                        Json(json!({ "error": { "message": "bad anthropic key" } })),
                                    );
                                }
                                return (
                                    StatusCode::OK,
                                    Json(json!({
                                        "data": [
                                            { "id": "claude-custom-sonnet", "display_name": "Claude Custom Sonnet" }
                                        ]
                                    })),
                                );
                            }
                            let auth = headers
                                .get("authorization")
                                .and_then(|v| v.to_str().ok())
                                .unwrap_or("");
                            let custom_hdr = headers
                                .get("x-custom-tenant")
                                .and_then(|v| v.to_str().ok())
                                .unwrap_or("");
                            if auth != expected_openai {
                                return (
                                    StatusCode::UNAUTHORIZED,
                                    Json(json!({
                                        "error": { "message": format!("Unauthorized token {auth}") }
                                    })),
                                );
                            }
                            let suffix = if custom_hdr == "tenant-42" { "-hdr" } else { "" };
                            (
                                StatusCode::OK,
                                Json(json!({
                                    "data": [
                                        {
                                            "id": format!("my-private-qwen{suffix}"),
                                            "display_name": "My Private Qwen",
                                            "context_length": 262144,
                                            "supported_reasoning_efforts": ["low", "high"]
                                        },
                                        {
                                            "id": "bge-m3-embed",
                                            "context_window": 8192
                                        },
                                        {
                                            "id": format!("my-private-qwen{suffix}")
                                        }
                                    ]
                                })),
                            )
                        }
                    }
                }),
            )
            .route(
                "/v1beta/models",
                get({
                    let expected_gemini = gemini_secret.to_string();
                    move |headers: HeaderMap| {
                        let expected_gemini = expected_gemini.clone();
                        async move {
                            let key = headers
                                .get("x-goog-api-key")
                                .and_then(|v| v.to_str().ok())
                                .unwrap_or("");
                            if key != expected_gemini {
                                return (
                                    StatusCode::UNAUTHORIZED,
                                    Json(json!({ "error": { "message": "bad gemini key" } })),
                                );
                            }
                            (
                                StatusCode::OK,
                                Json(json!({
                                    "models": [
                                        {
                                            "name": "models/gemini-custom-pro",
                                            "displayName": "Gemini Custom Pro",
                                            "inputTokenLimit": 1048576,
                                            "supportedGenerationMethods": ["generateContent", "countTokens"]
                                        },
                                        {
                                            "name": "models/embedding-001",
                                            "displayName": "Embedding Only",
                                            "supportedGenerationMethods": ["embedContent"]
                                        }
                                    ]
                                })),
                            )
                        }
                    }
                }),
            );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let h = TestHarness::new("list-models-real-http");

        // 1. OpenAI with `/chat/completions#` suffix + custom header + placeholder `model-discovery`.
        let openai_models = h
            .call(
                "list_ai_models_by_config",
                json!({
                    "request": {
                        "config": {
                            "provider": "openai",
                            "base_url": format!("http://{addr}/v1/chat/completions#"),
                            "api_key": openai_secret,
                            "model_name": "model-discovery",
                            "custom_headers": { "X-Custom-Tenant": "tenant-42" }
                        }
                    }
                }),
            )
            .await;
        let openai_arr = openai_models.as_array().expect("openai array");
        assert_eq!(openai_arr.len(), 2, "deduped real remote models only");
        assert_eq!(openai_arr[0]["id"], "my-private-qwen-hdr");
        assert_eq!(openai_arr[0]["display_name"], "My Private Qwen");
        assert_eq!(openai_arr[0]["context_window"], 262144);
        assert_eq!(openai_arr[0]["supported_reasoning_efforts"], json!(["low", "high"]));
        assert_eq!(openai_arr[1]["id"], "bge-m3-embed");
        assert_eq!(openai_arr[1]["is_embedding"], true);
        assert!(
            openai_arr
                .iter()
                .all(|m| m["id"] != "model-discovery" && m["id"] != "gpt-5.4"),
            "must never inject placeholder or hardcoded builtin catalog models"
        );

        // 2. Bare origin `http://addr` (without `/v1`) falls back cleanly to `/v1/models` on 404.
        let bare_models = h
            .call(
                "list_ai_models_by_config",
                json!({
                    "request": {
                        "config": {
                            "provider": "openai",
                            "base_url": format!("http://{addr}"),
                            "api_key": openai_secret
                        }
                    }
                }),
            )
            .await;
        assert_eq!(bare_models.as_array().unwrap()[0]["id"], "my-private-qwen");

        // 3. Anthropic `/v1/messages` strips to `/v1/models` with `x-api-key` + `anthropic-version`.
        let ant_models = h
            .call(
                "list_ai_models_by_config",
                json!({
                    "request": {
                        "config": {
                            "provider": "anthropic",
                            "base_url": format!("http://{addr}/v1/messages"),
                            "api_key": anthropic_secret
                        }
                    }
                }),
            )
            .await;
        let ant_arr = ant_models.as_array().unwrap();
        assert_eq!(ant_arr.len(), 1);
        assert_eq!(ant_arr[0]["id"], "claude-custom-sonnet");
        assert_eq!(ant_arr[0]["display_name"], "Claude Custom Sonnet");

        // 4. Gemini strips `models/` prefix and filters out non-generateContent models.
        let gem_models = h
            .call(
                "list_ai_models_by_config",
                json!({
                    "request": {
                        "config": {
                            "provider": "gemini",
                            "base_url": format!("http://{addr}/v1beta"),
                            "api_key": gemini_secret
                        }
                    }
                }),
            )
            .await;
        let gem_arr = gem_models.as_array().unwrap();
        assert_eq!(gem_arr.len(), 1);
        assert_eq!(gem_arr[0]["id"], "gemini-custom-pro");
        assert_eq!(gem_arr[0]["context_window"], 1048576);

        // 5. Invalid credentials propagate a real error with secret redacted (no fake fallback).
        let bad_secret = "sk-bad-secret-value-555000";
        let err = h
            .call_err(
                "list_ai_models_by_config",
                json!({
                    "request": {
                        "config": {
                            "provider": "openai",
                            "base_url": format!("http://{addr}/v1"),
                            "api_key": bad_secret
                        }
                    }
                }),
            )
            .await;
        assert!(err.contains("HTTP 401"), "unexpected error: {err}");
        assert!(!err.contains(bad_secret), "secret leaked in error: {err}");

        server_handle.abort();
    }

    const IMAGE_PROBE_PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGMQMgkDAAD4AJ3MaiF4AAAAAElFTkSuQmCC";

    async fn serve_image_fixture(app: axum::Router) -> (String, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (url, task)
    }

    #[tokio::test]
    async fn image_service_openai_requires_working_auth_and_returns_real_image() {
        use axum::{
            http::{HeaderMap, StatusCode},
            routing::post,
            Json, Router,
        };

        let calls = Arc::new(AtomicUsize::new(0));
        let count = calls.clone();
        let app = Router::new().route("/v1/images/generations", post(move |headers: HeaderMap, Json(body): Json<Value>| {
            count.fetch_add(1, Ordering::Relaxed);
            async move {
                let auth = headers.get("authorization").and_then(|v| v.to_str().ok());
                if auth != Some("Bearer fixture-accepted") {
                    // Some upstreams echo credentials. Do not propagate this body.
                    return (StatusCode::UNAUTHORIZED, Json(json!({ "error": auth })));
                }
                assert_eq!(headers["x-fixture"], "tenant");
                assert_eq!(body, json!({
                    "model": "image-fixture", "prompt": "blue bird", "n": 1, "size": "64x64",
                    "quality": "medium", "background": "opaque", "output_format": "png"
                }));
                (StatusCode::OK, Json(json!({ "data": [{ "b64_json": IMAGE_PROBE_PNG }] })))
            }
        }));
        let (base, server) = serve_image_fixture(app).await;
        let h = TestHarness::new("image-service-openai");
        let mut req = json!({ "request": { "prompt": "  blue bird  ", "service": {
            "base_url": format!("{base}/v1"), "model_name": "image-fixture",
            "api_key": "fixture-rejected", "custom_headers": { "X-Fixture": "tenant" },
            "params": { "n": 3, "size": "64*64", "quality": "medium", "background": "opaque", "output_format": "png" }
        }}});
        let bad = h.call("test_image_generation_service", req.clone()).await;
        assert_eq!(bad["success"], false);
        assert_eq!(bad["error_kind"], "auth");
        assert!(bad["message"].as_str().unwrap().contains("401"));
        assert!(!bad.to_string().contains("fixture-rejected"));
        assert!(bad["image_base64"].is_null());

        req["request"]["service"]["api_key"] = json!("fixture-accepted");
        let good = h.call("test_image_generation_service", req.clone()).await;
        assert_eq!(good["success"], true, "{good}");
        assert_eq!(good["mime"], "image/png");
        assert_eq!(good["image_base64"], IMAGE_PROBE_PNG);
        assert!(good["error_kind"].is_null());

        req["request"]["service"]["auth"] = json!({ "type": "subscription", "provider": "codex" });
        let unsupported = h.call("test_image_generation_service", req).await;
        assert_eq!(unsupported["success"], false);
        assert_eq!(unsupported["error_kind"], "auth");
        assert!(unsupported["message"]
            .as_str()
            .unwrap()
            .contains("not supported"));
        assert_eq!(calls.load(Ordering::Relaxed), 2);
        server.abort();
    }

    #[tokio::test]
    async fn image_service_dashscope_uses_proxy_and_downloads_without_provider_headers() {
        use axum::{
            http::HeaderMap,
            routing::{get, post},
            Json, Router,
        };
        use base64::Engine as _;

        let artifact = Router::new().route(
            "/artifact",
            get(|headers: HeaderMap| async move {
                for key in ["authorization", "x-tenant-secret", "proxy-authorization"] {
                    assert!(!headers.contains_key(key));
                }
                base64::engine::general_purpose::STANDARD
                    .decode(IMAGE_PROBE_PNG)
                    .unwrap()
            }),
        );
        let (artifact, download_server) = serve_image_fixture(artifact).await;
        let proxy = Router::new().route("/custom/image", post(move |headers: HeaderMap, Json(body): Json<Value>| {
            let artifact = artifact.clone();
            async move {
                assert!(!headers.contains_key("authorization"));
                assert_eq!(headers["x-tenant-secret"], "probe-only");
                assert_eq!(body, json!({
                    "model": "dash-image",
                    "input": { "messages": [{ "role": "user", "content": [{ "text": "a bird" }] }] },
                    "parameters": { "n": 1, "size": "32*32", "watermark": false, "prompt_extend": false, "negative_prompt": "text", "seed": 42 }
                }));
                Json(json!({"output": {"choices": [{"message": {"content": [
                    {"image": format!("{artifact}/artifact")}
                ]}}]}}))
            }
        }));
        let (proxy, proxy_server) = serve_image_fixture(proxy).await;
        let h = TestHarness::new("image-service-dashscope");
        h.config_store
            .set_path(
                "ai.proxy",
                json!({ "enabled": true, "url": proxy }),
                &h.events,
            )
            .await
            .unwrap();
        let actual = h.call("test_image_generation_service", json!({ "request": {
            "prompt": "a bird", "service": {
                "dialect": "dashscope_native", "base_url": "https://unused.invalid",
                "request_url": "http://images.invalid/custom/image", "model_name": "dash-image",
                "api_key": "replace-me", "custom_headers_mode": "replace",
                "custom_headers": { "content-type": "application/json", "x-tenant-secret": "probe-only" },
                "params": { "n": 4, "size": "32x32", "negative_prompt": "text", "seed": 42, "watermark": false, "prompt_extend": false }
            }
        }})).await;
        assert_eq!(actual["success"], true, "{actual}");
        assert_eq!(actual["mime"], "image/png");
        assert_eq!(actual["image_base64"], IMAGE_PROBE_PNG);
        proxy_server.abort();
        download_server.abort();
    }

    #[tokio::test]
    async fn image_service_rejects_wrong_protocol_invalid_base64_and_disguised_non_images() {
        use axum::{
            routing::{get, post},
            Json, Router,
        };

        let app = Router::new()
            .route(
                "/html",
                post(|| async { "<html>private diagnostic</html>" }),
            )
            .route("/wrong", post(|| async { Json(json!({ "choices": [] })) }))
            .route(
                "/bad-base64",
                post(|| async { Json(json!({ "data": [{ "b64_json": "!invalid!" }] })) }),
            )
            .route(
                "/encoded-json",
                post(|| async { Json(json!({ "data": [{ "b64_json": "e30=" }] })) }),
            )
            .route(
                "/not-an-image",
                get(|| async {
                    (
                        [("content-type", "image/png")],
                        "<html>private diagnostic</html>",
                    )
                }),
            );
        let (base, server) = serve_image_fixture(app).await;
        let download_url = format!("{base}/not-an-image?token=fixture-private");
        let (generator, download_test) = serve_image_fixture(Router::new().route(
            "/result",
            post(move || {
                let url = download_url.clone();
                async move { Json(json!({ "data": [{ "url": url }] })) }
            }),
        ))
        .await;
        let h = TestHarness::new("image-service-wrong-response");
        for url in [
            format!("{base}/html"),
            format!("{base}/wrong"),
            format!("{base}/bad-base64"),
            format!("{base}/encoded-json"),
            format!("{generator}/result"),
        ] {
            let failed = h
                .call(
                    "test_image_generation_service",
                    json!({
                        "request": { "service": { "request_url": url, "model_name": "fixture" } }
                    }),
                )
                .await;
            assert_eq!(failed["success"], false, "{failed}");
            assert_eq!(failed["error_kind"], "provider");
            assert!(failed["mime"].is_null());
            assert!(failed["image_base64"].is_null());
            assert!(!failed.to_string().contains("private"));
        }
        server.abort();
        download_test.abort();
    }

    #[tokio::test]
    async fn test_ai_config_connection_verifies_real_http_auth_and_completion() {
        use axum::http::{HeaderMap, StatusCode};
        use axum::response::IntoResponse;
        use axum::routing::post;
        use axum::Router;

        let valid_secret = "sk-live-conn-test-444333";
        let expected_auth = format!("Bearer {valid_secret}");
        let app = Router::new().route(
            "/v1/chat/completions",
            post(move |headers: HeaderMap| {
                let expected_auth = expected_auth.clone();
                async move {
                    let auth = headers
                        .get("authorization")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("");
                    if auth != expected_auth {
                        return (
                            StatusCode::UNAUTHORIZED,
                            [(axum::http::header::CONTENT_TYPE, "application/json")],
                            format!(r#"{{"error":{{"message":"Invalid API key {auth}"}}}}"#),
                        )
                            .into_response();
                    }
                    let sse = concat!(
                        "data: {\"id\":\"chatcmpl-1\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"OK\"},\"finish_reason\":null}]}\n\n",
                        "data: {\"id\":\"chatcmpl-1\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
                        "data: [DONE]\n\n"
                    );
                    (
                        StatusCode::OK,
                        [(axum::http::header::CONTENT_TYPE, "text/event-stream")],
                        sse.to_string(),
                    )
                        .into_response()
                }
            }),
        );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let h = TestHarness::new("conn-test-real-http");

        // 1. Valid credentials + working chat endpoint -> success with model reply.
        let ok_res = h
            .call(
                "test_ai_config_connection",
                json!({
                    "request": {
                        "config": {
                            "provider": "openai",
                            "base_url": format!("http://{addr}/v1"),
                            "api_key": valid_secret,
                            "model_name": "test-chat-model"
                        }
                    }
                }),
            )
            .await;
        assert_eq!(ok_res["success"], true, "expected success: {ok_res}");
        assert_eq!(ok_res["model_response"], "OK");

        // 2. Wrong credentials -> real 401 failure (NOT false positive from TCP handshake!).
        let wrong_secret = "sk-wrong-conn-secret-111222";
        let fail_res = h
            .call(
                "test_ai_config_connection",
                json!({
                    "request": {
                        "config": {
                            "provider": "openai",
                            "base_url": format!("http://{addr}/v1"),
                            "api_key": wrong_secret,
                            "model_name": "test-chat-model"
                        }
                    }
                }),
            )
            .await;
        assert_eq!(fail_res["success"], false, "expected 401 failure: {fail_res}");
        let err_details = fail_res["error_details"].as_str().unwrap_or("");
        assert!(
            err_details.contains("401"),
            "expected HTTP 401 in error_details: {err_details}"
        );
        assert!(
            !err_details.contains(wrong_secret),
            "secret leaked in error_details: {err_details}"
        );

        server_handle.abort();
    }
}
