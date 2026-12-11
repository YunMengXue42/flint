//! Zero-Tauri `flint-kernel` + `flint-harness` execution runtime and JSON-RPC command pack
//! for `flint-daemon`.
//!
//! Connects the Electron shell and FlowChat UI directly to `flint-kernel` without any Tauri or
//! `openbitfun-*` dependencies:
//! - [`DaemonModelCatalog`]: `ModelCatalogPort` backed by `ConfigStore` (`ai.models`,
//!   `ai.default_models`, `ai.providers`, `ai.proxy`) with env-var API key fallbacks across all
//!   four native wire protocols (OpenAI Responses, OpenAI Chat, Anthropic Messages, Gemini Native).
//! - [`DaemonEventBridge`]: 1:1 `EventSinkPort` translating `KernelEvent` streams into FlowChat
//!   `agentic://*` and `flint-kernel://*` events published over [`DaemonEventBus`].
//! - [`DaemonPermissionBroker`] & [`DaemonPermissionPort`]: interactive `PermissionPort` with
//!   oneshot approval waiters, per-session/per-turn policy modes (`ask`, `auto_approve`,
//!   `full_access`, `read_only`), and explicit session grants.
//! - [`DaemonUserInputBroker`] & [`DaemonUserInputPort`]: interactive `UserInputPort` for
//!   `AskUserQuestion` prompts and `submit_user_answer` resolution.
//! - [`DaemonKernelManager`]: hosts live `KernelSession`s, `DualInputQueue`s, `HarnessRegistry`,
//!   and JSONL `SessionTree` persistence under `<base_dir>/kernel_sessions/<session_id>/session.jsonl`.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::fs;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicI32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex, Weak};

use crate::ai_tools::{AiToolsStore, StoredTokenUsageRecord};
use crate::chat_ai::BoundedLruMap;
use openbitfun_agent_runtime::session_event_journal::{SessionEventBackfill, SessionEventJournal};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use base64::Engine as _;
use dashmap::DashMap;
use flint_harness::{HarnessPresetInfo, HarnessRegistry, StandardPresetOptions};
use flint_kernel::providers::StreamEvent;
use flint_kernel::shell::{classify_command_safety, CommandSafety};
use flint_kernel::{
    lazy_import_legacy_session_into_tree, ApprovalDecision, BashPermissionPolicy, CheckpointPort,
    DualInputQueue, EventSinkPort, ExtensionMountCtx, HostPorts, KernelConfig, KernelEvent,
    KernelExtension, KernelSession, KernelTool, LocalWorkspacePort, ModelCatalogEntry,
    ModelCatalogPort, PermissionIntent, PermissionPort, PermissionRequest, ProviderKind,
    ResolvedModelConfig, ScopeId, SessionEntryKind, SessionTree, ToolCtx, ToolError, ToolExposure,
    ToolOutput, ToolUpdateSink, TreeNodeSummary, UserInputPort, UserQuestionItem,
    UserQuestionRequest, UserQuestionResponse,
};
use openbitfun_core::flint_checkpoint::TurnCheckpointService;
use openbitfun_events::{BackgroundCommandLifecycleInfo, SubagentParentInfo};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::sync::{oneshot, Mutex};

use crate::checkpoint_bridge::DaemonCheckpointPort;
use crate::config::{atomic_write_json, unwrap_request, ConfigStore};
use crate::sessions::{validate_session_id, SessionStore};
use crate::workspace::WorkspaceStore;
use crate::{DaemonEventBus, DaemonRouter};

/// Raw host event publisher callback used by [`DaemonEventBridge`] and [`DaemonPermissionPort`].
pub type RawEventPublisher = Arc<dyn Fn(&str, Value) + Send + Sync>;

/// Pluggable orchestration tool invoker registered on [`DaemonKernelManager`] to expose
/// `super_agent_*` / `memory_*` / `item_*` / `job_*` / `worker_*` tools to built-in
/// `flint-kernel` sessions.
pub type OrchestrationToolInvoker = Arc<
    dyn Fn(
            String,
            Value,
            Option<PathBuf>,
        ) -> Pin<Box<dyn Future<Output = Result<Value, String>> + Send>>
        + Send
        + Sync,
>;

/// Optional pluggable hook generating a one-sentence follow-up prompt suggestion after a
/// settled turn `(session_id, turn_id, summary) -> Option<suggestion>`.
pub type PromptSuggestionHook = Arc<
    dyn Fn(String, String, String) -> Pin<Box<dyn Future<Output = Option<String>> + Send>>
        + Send
        + Sync,
>;

static EXEC_COMMAND_SESSION_SEQ: AtomicI32 = AtomicI32::new(1);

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

fn to_json_value(value: impl Serialize) -> Result<Value, String> {
    serde_json::to_value(value).map_err(|err| format!("Failed to serialize response: {err}"))
}

fn parse_request<T: for<'de> Deserialize<'de>>(params: &Value) -> Result<T, String> {
    let req = unwrap_request(params);
    serde_json::from_value(req.clone()).map_err(|err| format!("Invalid request parameters: {err}"))
}

pub(crate) const NATIVE_SSH_UNBOUND: &str = "Remote SSH workspace has no authenticated remote-only native execution port; refusing local execution";

// Inspect the wire scope before narrower execution DTOs discard it. A host
// without a connection id still requests SSH, it is not a local target.
pub(crate) fn has_explicit_ssh_scope(req: &Value) -> bool {
    [
        "remoteConnectionId",
        "remote_connection_id",
        "remoteSshHost",
        "remote_ssh_host",
    ]
    .iter()
    .any(|key| req.get(*key).is_some_and(|v| !v.is_null()))
        || [
            "workspaceId",
            "workspace_id",
            "projectWorkspaceId",
            "project_workspace_id",
        ]
        .iter()
        .any(|key| {
            req.get(*key)
                .and_then(Value::as_str)
                .is_some_and(|id| id.trim().starts_with("remote-ws-"))
        })
}

pub(crate) fn require_native_local_scope(req: &Value) -> Result<(), String> {
    if has_explicit_ssh_scope(req) {
        return Err(NATIVE_SSH_UNBOUND.into());
    }
    Ok(())
}

fn parse_native_admission<T: for<'de> Deserialize<'de>>(params: &Value) -> Result<T, String> {
    require_native_local_scope(unwrap_request(params))?;
    parse_request(params)
}

fn value_str<'a>(obj: &'a Value, keys: &[&str]) -> Option<&'a str> {
    for key in keys {
        if let Some(s) = obj.get(*key).and_then(Value::as_str) {
            let trimmed = s.trim();
            if !trimmed.is_empty() {
                return Some(trimmed);
            }
        }
    }
    None
}

fn value_u64(obj: &Value, keys: &[&str]) -> Option<u64> {
    for key in keys {
        if let Some(n) = obj.get(*key).and_then(Value::as_u64) {
            return Some(n);
        }
    }
    None
}

fn value_bool(obj: &Value, keys: &[&str]) -> Option<bool> {
    for key in keys {
        if let Some(b) = obj.get(*key).and_then(Value::as_bool) {
            return Some(b);
        }
    }
    None
}

fn env_var_non_empty(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
}

// ============================================================================
// 1. DaemonModelCatalog (ModelCatalogPort backed by ConfigStore + env fallback)
// ============================================================================

/// Live `flint_kernel::ModelCatalogPort` backed by `ConfigStore` (`ai.models`,
/// `ai.default_models`, `ai.providers`, `ai.proxy`) with environment variable key fallbacks.
pub struct DaemonModelCatalog {
    config_store: Arc<ConfigStore>,
}

#[derive(Debug, Clone, Default)]
struct ParsedProxy {
    url: Option<String>,
    username: Option<String>,
    password: Option<String>,
}

#[derive(Debug, Clone)]
pub(crate) struct ParsedProviderDefaults {
    provider_kind: Option<ProviderKind>,
    api_base: Option<String>,
    api_key: Option<String>,
    api_key_env: Option<String>,
    custom_headers: HashMap<String, String>,
    skip_ssl_verify: bool,
}

#[derive(Debug, Clone)]
struct ParsedModel {
    id: String,
    name: String,
    model_name: String,
    provider_raw: String,
    provider: ProviderKind,
    base_url: String,
    request_url: Option<String>,
    api_key: Option<String>,
    api_key_env: Option<String>,
    custom_headers: HashMap<String, String>,
    skip_ssl_verify: bool,
    context_window: Option<u64>,
    max_output_tokens: Option<u32>,
    default_reasoning_effort: Option<String>,
    catalog_request: flint_kernel::config::CatalogRequestPolicy,
    supported_reasoning_efforts: Option<Vec<String>>,
    reasoning_explicitly_disabled: bool,
    provider_label: String,
    usage_labels: flint_kernel::config::ModelUsageLabels,
}

/// Reasoning preset capability metadata for one configured model.
#[derive(Debug, Clone, Default)]
pub struct ModelReasoningSupport {
    pub explicitly_disabled: bool,
    pub supported_presets: Option<Vec<String>>,
}

impl ModelReasoningSupport {
    /// Prefer the exact catalog ID; legacy callers may capitalize standard levels.
    fn canonical(&self, preset: &str) -> Option<String> {
        let id = preset.trim();
        if id.is_empty() || self.explicitly_disabled {
            return None;
        }
        let Some(ids) = &self.supported_presets else {
            return Some(id.to_owned());
        };
        if ids.iter().any(|p| p == id) {
            return Some(id.to_owned());
        }
        let lower = id.to_ascii_lowercase();
        (matches!(
            lower.as_str(),
            "off" | "minimal" | "low" | "medium" | "high" | "xhigh" | "max"
        ) && ids.contains(&lower))
            .then_some(lower)
    }

    pub fn supports(&self, preset: &str) -> bool {
        self.canonical(preset).is_some()
    }
}

impl DaemonModelCatalog {
    pub fn new(config_store: Arc<ConfigStore>) -> Self {
        Self { config_store }
    }

    async fn load_ai_section(&self) -> Value {
        let root = self.config_store.get_all().await;
        root.get("ai").cloned().unwrap_or(Value::Null)
    }

    fn parse_proxy(ai: &Value) -> ParsedProxy {
        let Some(proxy) = ai.get("proxy").filter(|v| v.is_object()) else {
            return ParsedProxy::default();
        };
        let enabled = value_bool(proxy, &["enabled"]).unwrap_or(false);
        if !enabled {
            return ParsedProxy::default();
        }
        let url = value_str(proxy, &["url", "proxyUrl", "proxy_url"]).map(ToString::to_string);
        if url.is_none() {
            return ParsedProxy::default();
        }
        ParsedProxy {
            url,
            username: value_str(proxy, &["username", "user"]).map(ToString::to_string),
            password: proxy
                .get("password")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string),
        }
    }

    fn parse_custom_headers(obj: &Value) -> HashMap<String, String> {
        let Some(headers_obj) = obj
            .get("custom_headers")
            .or_else(|| obj.get("customHeaders"))
            .and_then(Value::as_object)
        else {
            return HashMap::new();
        };
        headers_obj
            .iter()
            .filter_map(|(k, v)| v.as_str().map(|val| (k.clone(), val.to_string())))
            .collect()
    }

    pub(crate) fn parse_providers(ai: &Value) -> HashMap<String, ParsedProviderDefaults> {
        let mut map = HashMap::new();
        let Some(providers) = ai.get("providers") else {
            return map;
        };

        let mut insert_provider = |key: String, entry: &Value| {
            let norm_key = key.trim().to_ascii_lowercase();
            if norm_key.is_empty() || !entry.is_object() {
                return;
            }
            let wire = value_str(entry, &["provider", "protocol", "wire", "kind"]).unwrap_or(&key);
            let provider_kind = ProviderKind::from_catalog_provider(wire)
                .or_else(|| ProviderKind::from_catalog_provider(&norm_key));
            let defaults = ParsedProviderDefaults {
                provider_kind,
                api_base: value_str(entry, &["base_url", "baseUrl", "api_base", "apiBase"])
                    .map(ToString::to_string),
                api_key: value_str(entry, &["api_key", "apiKey"]).map(ToString::to_string),
                api_key_env: value_str(entry, &["api_key_env", "apiKeyEnv"])
                    .map(ToString::to_string),
                custom_headers: Self::parse_custom_headers(entry),
                skip_ssl_verify: value_bool(entry, &["skip_ssl_verify", "skipSslVerify"])
                    .unwrap_or(false),
            };
            map.insert(norm_key, defaults);
        };

        if let Some(obj) = providers.as_object() {
            for (k, v) in obj {
                insert_provider(k.clone(), v);
            }
        } else if let Some(arr) = providers.as_array() {
            for entry in arr {
                if let Some(id) = value_str(entry, &["id", "name", "provider"]) {
                    insert_provider(id.to_string(), entry);
                }
            }
        }

        map
    }

    pub(crate) fn model_route(
        item: &Value,
        providers: &HashMap<String, ParsedProviderDefaults>,
    ) -> Option<(ProviderKind, String)> {
        let raw = value_str(item, &["provider", "protocol", "wire"]).unwrap_or("openai");
        let defaults = providers.get(&raw.to_ascii_lowercase());
        let provider = value_str(item, &["protocol", "wire"])
            .and_then(ProviderKind::from_catalog_provider)
            .or_else(|| defaults.and_then(|p| p.provider_kind))
            .or_else(|| ProviderKind::from_catalog_provider(raw))?;
        let base = value_str(item, &["base_url", "baseUrl", "api_base", "apiBase"])
            .map(str::to_owned)
            .or_else(|| defaults.and_then(|p| p.api_base.clone()))
            .unwrap_or_else(|| provider.default_api_base().into());
        let endpoint = value_str(item, &["request_url", "requestUrl"]).unwrap_or(&base);
        Some((provider.for_endpoint(endpoint), base))
    }

    /// A provider/model selector inherits the same route, catalog and validation as
    /// a saved model. Only resolve explicitly configured provider keys here.
    async fn parse_explicit(
        requested: &str,
        providers: &HashMap<String, ParsedProviderDefaults>,
    ) -> Option<ParsedModel> {
        let (provider, name) = requested.split_once('/')?;
        let provider = provider.trim().to_ascii_lowercase();
        if name.trim().is_empty() || !providers.contains_key(&provider) {
            return None;
        }
        let model =
            json!({"models":[{"id":requested,"provider":provider,"model_name":name.trim()}]});
        Self::parse_models(&model, providers).await.pop()
    }

    async fn parse_models(
        ai: &Value,
        providers: &HashMap<String, ParsedProviderDefaults>,
    ) -> Vec<ParsedModel> {
        let Some(models_arr) = ai.get("models").and_then(Value::as_array) else {
            return Vec::new();
        };

        let mut out = Vec::new();
        for item in models_arr {
            if !item.is_object() {
                continue;
            }
            let enabled = value_bool(item, &["enabled"]).unwrap_or(true);
            if !enabled {
                continue;
            }

            let provider_raw = value_str(item, &["provider", "protocol", "wire"]).unwrap_or("");
            let provider_defaults = providers.get(&provider_raw.to_ascii_lowercase());
            let Some((provider, base_url)) = Self::model_route(item, providers) else {
                continue;
            };

            let model_name = value_str(item, &["model_name", "modelName", "model"])
                .or_else(|| value_str(item, &["name", "id"]))
                .unwrap_or("")
                .to_string();
            if model_name.is_empty() {
                continue;
            }
            let id = value_str(item, &["id"]).unwrap_or(&model_name).to_string();
            let name = value_str(item, &["name"])
                .unwrap_or(&model_name)
                .to_string();

            let request_url =
                value_str(item, &["request_url", "requestUrl"]).map(ToString::to_string);
            let api_key = value_str(item, &["api_key", "apiKey"])
                .map(ToString::to_string)
                .or_else(|| provider_defaults.and_then(|p| p.api_key.clone()));
            let api_key_env = value_str(item, &["api_key_env", "apiKeyEnv"])
                .map(ToString::to_string)
                .or_else(|| provider_defaults.and_then(|p| p.api_key_env.clone()));

            let mut custom_headers = provider_defaults
                .map(|p| p.custom_headers.clone())
                .unwrap_or_default();
            custom_headers.extend(Self::parse_custom_headers(item));

            let skip_ssl_verify = value_bool(item, &["skip_ssl_verify", "skipSslVerify"])
                .unwrap_or_else(|| provider_defaults.is_some_and(|p| p.skip_ssl_verify));

            let context_window = value_u64(item, &["context_window", "contextWindow"])
                .filter(|&w| w > 0);
            let max_output_tokens = value_u64(
                item,
                &[
                    "max_tokens",
                    "maxTokens",
                    "max_output_tokens",
                    "maxOutputTokens",
                ],
            )
            .filter(|&t| t > 0)
            .and_then(|t| u32::try_from(t).ok());

            let catalog_model =
                crate::model_reasoning::config(item, provider.as_str(), &model_name, &base_url);
            let projection = openbitfun_core::project_local_model_reasoning(&catalog_model).await;
            let default_reasoning_effort = projection.default_preset.clone();
            let supported_reasoning_efforts =
                Some(projection.presets.iter().map(|p| p.id.clone()).collect());
            let reasoning_explicitly_disabled =
                projection.status == openbitfun_core_types::ReasoningCapabilityStatus::Unsupported;
            let options = openbitfun_core::catalog_request_options(&catalog_model, projection);
            let catalog_request =
                flint_kernel::config::CatalogRequestPolicy::new(move |body, id| {
                    options.apply(body, id).map_err(|e| e.to_string())
                });

            let provider_label = item
                .get("metadata")
                .and_then(|m| value_str(m, &["providerName", "provider_name"]))
                .map(ToString::to_string)
                .unwrap_or_else(|| provider.display_name().to_string());

            let label = |keys: &[&str]| {
                value_str(&item["metadata"], keys).or_else(|| value_str(item, keys))
            };
            let usage_labels = flint_kernel::config::ModelUsageLabels {
                provider_name: Some(label(&["providerName", "provider_name"])
                    .or_else(|| provider_defaults.is_some().then_some(provider_raw))
                    .or_else(|| value_str(item, &["name"]))
                    .unwrap_or(provider_raw).into()),
                channel_name: Some(label(&["channelName", "channel_name"]).unwrap_or(&name).into()),
                group: label(&["group", "providerGroup", "provider_group"]).map(str::to_owned),
                provider_instance_id: label(&["provider_instance_id", "providerInstanceId"]).map(str::to_owned),
            };
            out.push(ParsedModel {
                usage_labels,
                id,
                name,
                model_name,
                provider_raw: provider_raw.to_string(),
                provider,
                base_url,
                request_url,
                api_key,
                api_key_env,
                custom_headers,
                skip_ssl_verify,
                context_window,
                max_output_tokens,
                default_reasoning_effort,
                catalog_request,
                supported_reasoning_efforts,
                reasoning_explicitly_disabled,
                provider_label,
            });
        }
        out
    }

    fn resolve_default_slot(ai: &Value, slot: &str) -> Option<String> {
        let defaults = ai
            .get("default_models")
            .or_else(|| ai.get("defaultModels"))?;
        value_str(defaults, &[slot]).map(ToString::to_string)
    }

    /// Unlike interactive selector resolution, exhaust configured lightweight
    /// slots before falling back to primary. Never send to a disabled model.
    pub(crate) async fn maintenance_model(&self) -> Option<ResolvedModelConfig> {
        let ai = self.load_ai_section().await;
        let models = Self::parse_models(&ai, &Self::parse_providers(&ai)).await;
        let mut assigned = false;
        for slot in ["fast", "economy", "primary"] {
            if let Some(id) = Self::resolve_default_slot(&ai, slot) {
                assigned = true;
                if let Some(model) = Self::find_model(&models, &id) {
                    return Some(Self::to_resolved(model, &Self::parse_proxy(&ai)));
                }
            }
        }
        // With no assigned slots the normal catalog default is its first
        // enabled model. Broken explicit assignments must not redirect transcripts.
        if assigned {
            None
        } else {
            models
                .first()
                .map(|m| Self::to_resolved(m, &Self::parse_proxy(&ai)))
        }
    }

    fn resolve_api_key_for_provider(
        configured: Option<&str>,
        env_override: Option<&str>,
        provider: ProviderKind,
    ) -> Option<String> {
        if let Some(key) = configured.map(str::trim).filter(|s| !s.is_empty()) {
            return Some(key.to_string());
        }
        if let Some(env_name) = env_override.map(str::trim).filter(|s| !s.is_empty()) {
            if let Some(val) = env_var_non_empty(env_name) {
                return Some(val);
            }
        }
        if let Some(val) = env_var_non_empty(provider.default_api_key_env()) {
            return Some(val);
        }
        if provider == ProviderKind::GeminiNative {
            return env_var_non_empty("GOOGLE_API_KEY");
        }
        None
    }

    fn to_resolved(model: &ParsedModel, proxy: &ParsedProxy) -> ResolvedModelConfig {
        let api_key = Self::resolve_api_key_for_provider(
            model.api_key.as_deref(),
            model.api_key_env.as_deref(),
            model.provider,
        );
        ResolvedModelConfig {
            usage_labels: model.usage_labels.clone(),
            id: model.id.clone(),
            model_name: model.model_name.clone(),
            provider: model.provider,
            api_base: model.base_url.clone(),
            request_url: model.request_url.clone(),
            api_key,
            custom_headers: model.custom_headers.clone(),
            skip_ssl_verify: model.skip_ssl_verify,
            proxy_url: proxy.url.clone(),
            proxy_username: proxy.username.clone(),
            proxy_password: proxy.password.clone(),
            context_window: model.context_window,
            max_output_tokens: model.max_output_tokens,
            default_reasoning_effort: model.default_reasoning_effort.clone(),
            catalog_request: Some(model.catalog_request.clone()),
        }
    }

    fn find_model<'a>(models: &'a [ParsedModel], key: &str) -> Option<&'a ParsedModel> {
        models.iter().find(|m| m.id == key).or_else(|| {
            models.iter().find(|m| {
                m.model_name == key
                    || m.name == key
                    || (!m.provider_raw.is_empty()
                        && format!("{}/{}", m.provider_raw, m.model_name)
                            .eq_ignore_ascii_case(key))
            })
        })
    }

    /// Inspect reasoning-preset capability metadata for `model_id` (matching by id, model_name,
    /// name, `provider/model_name`, or named default slot).
    pub async fn reasoning_preset_support(&self, model_id: &str) -> ModelReasoningSupport {
        let requested = model_id.trim();
        if requested.is_empty() {
            return ModelReasoningSupport::default();
        }
        let ai = self.load_ai_section().await;
        let providers = Self::parse_providers(&ai);
        let models = Self::parse_models(&ai, &providers).await;

        let find_direct = |needle: &str| Self::find_model(&models, needle);

        let found = find_direct(requested).or_else(|| {
            let slot = match requested.to_ascii_lowercase().as_str() {
                "primary" | "default" | "auto" => Some("primary"),
                "fast" => Some("fast"),
                "economy" => Some("economy"),
                _ => None,
            }?;
            Self::resolve_default_slot(&ai, slot)
                .or_else(|| Self::resolve_default_slot(&ai, "primary"))
                .and_then(|target| find_direct(&target))
                .or_else(|| models.first())
        });

        let explicit;
        let found = if found.is_none() {
            explicit = Self::parse_explicit(requested, &providers).await;
            explicit.as_ref()
        } else {
            found
        };
        match found {
            Some(model) => ModelReasoningSupport {
                explicitly_disabled: model.reasoning_explicitly_disabled,
                supported_presets: model.supported_reasoning_efforts.clone(),
            },
            None => ModelReasoningSupport::default(),
        }
    }
}

#[async_trait]
impl ModelCatalogPort for DaemonModelCatalog {
    async fn list_models(&self) -> Vec<ModelCatalogEntry> {
        let ai = self.load_ai_section().await;
        let providers = Self::parse_providers(&ai);
        Self::parse_models(&ai, &providers)
            .await
            .into_iter()
            .map(|m| ModelCatalogEntry {
                id: m.id,
                name: m.model_name.clone(),
                provider_label: Some(m.provider_label.clone()),
                description: Some(format!("{} / {}", m.provider_label, m.model_name)),
                context_window: m.context_window,
                supported_reasoning_efforts: m.supported_reasoning_efforts,
            })
            .collect()
    }

    async fn default_model_id(&self) -> Option<String> {
        let ai = self.load_ai_section().await;
        let providers = Self::parse_providers(&ai);
        let models = Self::parse_models(&ai, &providers).await;

        if let Some(primary_id) = Self::resolve_default_slot(&ai, "primary") {
            if let Some(found) = Self::find_model(&models, &primary_id) {
                return Some(found.id.clone());
            }
        }
        models.first().map(|m| m.id.clone())
    }

    async fn resolve_model(&self, model_id: &str) -> Option<ResolvedModelConfig> {
        let requested = model_id.trim();
        if requested.is_empty() {
            return None;
        }
        let ai = self.load_ai_section().await;
        let providers = Self::parse_providers(&ai);
        let models = Self::parse_models(&ai, &providers).await;
        let proxy = Self::parse_proxy(&ai);

        // 1. Direct match by id, model_name, name, or `provider/model_name`.
        if let Some(found) = Self::find_model(&models, requested) {
            return Some(Self::to_resolved(found, &proxy));
        }

        // 2. Named default slots (`primary`, `fast`, `economy`, `default`).
        let slot = match requested.to_ascii_lowercase().as_str() {
            "primary" | "default" | "auto" => Some("primary"),
            "fast" => Some("fast"),
            "economy" => Some("economy"),
            _ => None,
        };
        if let Some(slot_name) = slot {
            if let Some(slot_target) = Self::resolve_default_slot(&ai, slot_name)
                .or_else(|| Self::resolve_default_slot(&ai, "primary"))
            {
                if let Some(found) = Self::find_model(&models, &slot_target) {
                    return Some(Self::to_resolved(found, &proxy));
                }
            }
            if let Some(first) = models.first() {
                return Some(Self::to_resolved(first, &proxy));
            }
        }

        // 3. Explicit `<provider>/<model>` selector backed by `ai.providers.<provider>`.
        Self::parse_explicit(requested, &providers)
            .await
            .map(|m| Self::to_resolved(&m, &proxy))
    }
}

// ============================================================================
// 2. DaemonEventBridge (1:1 KernelEvent -> FlowChat agentic://* & flint-kernel://*)
// ============================================================================

/// Per-turn metadata supplied by FlowChat callers so `agentic://dialog-turn-started` matches
/// the exact FlowChat contract (`userInput`, `workspacePath`, `workspaceId`, etc.).
#[derive(Debug, Clone, Default)]
pub struct TurnStartMetadata {
    pub user_input: String,
    pub original_user_input: Option<String>,
    pub user_message_metadata: Option<Value>,
    pub workspace_path: Option<String>,
    pub workspace_id: Option<String>,
    pub remote_connection_id: Option<String>,
}

#[derive(Debug, Clone)]
struct ActiveExecCommand {
    exec_session_id: i32,
    command: String,
    workdir: Option<String>,
    started_at_sec: u64,
    tty: bool,
}

#[derive(Default)]
struct StreamState {
    active_turn_id: String,
    active_round_id: String,
    active_round_has_tools: bool,
    active_is_subagent: bool,
    active_workspace_id: Option<String>,
    model_name: String,
    turn_started_at: Option<Instant>,
    round_started_at: Option<Instant>,
    round_ttft_ms: Option<u64>,
    pending_turn_meta: Option<TurnStartMetadata>,
    next_pending_token: u64,
    pending_turns: Vec<PendingTurn>,
    active_compression_id: Option<String>,
    deferred_tools: HashMap<String, String>,
    active_exec_commands: HashMap<String, ActiveExecCommand>,
}

struct PendingTurn {
    token: u64,
    id: Option<String>,
    cancelled: bool,
}

#[derive(Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum DialogCancelStatus {
    Cancelled,
    AlreadySettled,
    StaleTurn,
}

/// RAII guard tracking an enqueued-but-not-yet-started turn on [`DaemonEventBridge`].
/// Removed automatically when `TurnStarted` fires or when the spawned turn task exits early.
struct PendingTurnGuard {
    bridge: Arc<DaemonEventBridge>,
    token: u64,
}

impl Drop for PendingTurnGuard {
    fn drop(&mut self) {
        self.bridge.finish_pending_turn(self.token);
    }
}

fn normalize_tool_params(
    tool_name: &str,
    effective_tool_name: Option<&str>,
    mut input: Value,
) -> Value {
    let effective = effective_tool_name
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let target_name = effective.unwrap_or(tool_name);

    if target_name == "ExecCommand" {
        if let Some(obj) = input.as_object_mut() {
            if !obj.contains_key("cmd") {
                if let Some(cmd) = obj.get("command").cloned() {
                    obj.insert("cmd".to_string(), cmd);
                }
            }
        }
    }

    if tool_name == "CallDeferredTool" {
        if let Some(eff) = effective {
            let already_wrapped = input.as_object().is_some_and(|obj| {
                obj.get("tool_name")
                    .and_then(Value::as_str)
                    .is_some_and(|s| !s.trim().is_empty())
                    && obj.get("args").is_some_and(Value::is_object)
            });
            if !already_wrapped {
                let args = if input.is_object() {
                    input
                } else if input.is_null() {
                    json!({})
                } else {
                    json!({ "value": input })
                };
                return json!({
                    "tool_name": eff,
                    "args": args,
                });
            }
        }
    }

    input
}

/// Translates `flint_kernel::KernelEvent` into FlowChat `agentic://*` and `flint-kernel://*`
/// host events published over [`DaemonEventBus`].
pub struct DaemonEventBridge {
    session_id: String,
    publisher: RawEventPublisher,
    journal: Option<Arc<openbitfun_agent_runtime::session_event_journal::SessionEventJournal>>,
    subagent_parent_info: Option<SubagentParentInfo>,
    usage_target: Option<(Arc<AiToolsStore>, DaemonEventBus)>,
    state: StdMutex<StreamState>,
    execution_queue: std::sync::OnceLock<DualInputQueue>,
    history_store: Weak<SessionStore>,
}

impl DaemonEventBridge {
    pub fn new(session_id: impl Into<String>, event_bus: DaemonEventBus) -> Self {
        let publisher: RawEventPublisher = Arc::new(move |event_name, payload| {
            event_bus.emit(event_name, payload);
        });
        Self::with_publisher(session_id, publisher)
    }

    pub fn with_publisher(session_id: impl Into<String>, publisher: RawEventPublisher) -> Self {
        Self {
            session_id: session_id.into(),
            publisher,
            journal: None,
            subagent_parent_info: None,
            usage_target: None,
            state: StdMutex::new(StreamState::default()),
            execution_queue: Default::default(),
            history_store: Weak::new(),
        }
    }

    pub fn with_publisher_and_journal(
        session_id: impl Into<String>,
        publisher: RawEventPublisher,
        journal: Arc<openbitfun_agent_runtime::session_event_journal::SessionEventJournal>,
    ) -> Self {
        Self {
            session_id: session_id.into(),
            publisher,
            journal: Some(journal),
            subagent_parent_info: None,
            usage_target: None,
            state: StdMutex::new(StreamState::default()),
            execution_queue: Default::default(),
            history_store: Weak::new(),
        }
    }

    fn with_history_store(mut self, store: &Arc<SessionStore>) -> Self {
        self.history_store = Arc::downgrade(store);
        self
    }

    fn with_usage_store(mut self, store: Option<&Arc<AiToolsStore>>, events: DaemonEventBus) -> Self {
        self.usage_target = store.map(|s| (Arc::clone(s), events));
        self
    }

    pub fn with_subagent_parent(mut self, parent: SubagentParentInfo) -> Self {
        self.subagent_parent_info = Some(parent);
        self
    }

    fn subagent_parent_json(&self) -> Value {
        self.subagent_parent_info
            .as_ref()
            .and_then(|info| serde_json::to_value(info).ok())
            .unwrap_or(Value::Null)
    }

    fn is_subagent(&self) -> bool {
        self.subagent_parent_info.is_some() || crate::sessions::is_internal_runtime_session_id(&self.session_id)
    }

    pub fn emit_raw_event(&self, event_name: &str, payload: Value) {
        self.emit_raw(event_name, payload);
    }

    pub fn set_next_turn_metadata(&self, meta: TurnStartMetadata) {
        if let Ok(mut st) = self.state.lock() {
            st.pending_turn_meta = Some(meta);
        }
    }

    pub fn active_turn_id(&self) -> Option<String> {
        let st = self.state.lock().ok()?;
        let id = st.active_turn_id.trim();
        if !id.is_empty() {
            return Some(id.to_string());
        }
        st.pending_turns
            .first()
            .and_then(|p| p.id.clone())
    }

    // Compare and signal while holding the same lock that publishes start/settle.
    // Never bump the session cancel epoch for a targeted stop: another submit may
    // already have captured that epoch while waiting for the executor mutex.
    fn cancel_if_current(&self, turn: &str, on_active: impl FnOnce()) -> DialogCancelStatus {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if !st.active_turn_id.is_empty() {
            if st.active_turn_id != turn {
                return DialogCancelStatus::StaleTurn;
            }
            if let Some(queue) = self.execution_queue.get() {
                queue.current_token().cancel();
            }
            on_active();
        } else if let Some(p) = st.pending_turns.first_mut() {
            if p.id.as_deref() != Some(turn) {
                return DialogCancelStatus::StaleTurn;
            }
            p.cancelled = true;
        } else {
            return DialogCancelStatus::AlreadySettled;
        }
        DialogCancelStatus::Cancelled
    }

    pub fn active_round_id(&self) -> Option<String> {
        let st = self.state.lock().ok()?;
        let id = st.active_round_id.trim();
        (!id.is_empty()).then(|| id.to_string())
    }

    pub fn active_workspace_id(&self) -> Option<String> {
        let st = self.state.lock().ok()?;
        st.active_workspace_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string)
    }

    pub fn is_turn_active(&self) -> bool {
        self.state
            .lock()
            .ok()
            .is_some_and(|st| st.turn_started_at.is_some() || !st.pending_turns.is_empty())
    }

    fn begin_pending_turn(self: &Arc<Self>, turn_id: Option<&str>) -> PendingTurnGuard {
        let token = if let Ok(mut st) = self.state.lock() {
            let tok = st.next_pending_token;
            st.next_pending_token = st.next_pending_token.saturating_add(1);
            let tid = turn_id
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string);
            st.pending_turns.push(PendingTurn { token: tok, id: tid, cancelled: false });
            tok
        } else {
            0
        };
        PendingTurnGuard {
            bridge: Arc::clone(self),
            token,
        }
    }

    fn finish_pending_turn(&self, token: u64) {
        if let Ok(mut st) = self.state.lock() {
            st.pending_turns.retain(|p| p.token != token);
        }
    }

    fn emit_cancelled_before_start(&self, turn_id: &str) {
        let effective_sid = self.session_id.clone();
        self.emit_raw(
            "agentic://dialog-turn-cancelled",
            json!({ "sessionId": effective_sid, "turnId": turn_id }),
        );
        self.emit_raw(
            "agentic://session-state-changed",
            json!({ "sessionId": effective_sid, "newState": "Idle" }),
        );
        self.emit_raw(
            "agentic://session-history-changed",
            json!({ "sessionId": effective_sid, "settledTurnId": turn_id }),
        );
    }

    fn emit_raw(&self, event_name: &str, mut payload: Value) {
        if let Some(journal) = self.journal.as_ref() {
            if let Some(agentic) = kernel_payload_to_agentic_event(event_name, &payload) {
                if let Some(cursor) = journal.record(&agentic) {
                    openbitfun_agent_runtime::session_event_journal::attach_session_event_cursor(
                        &mut payload,
                        cursor,
                    );
                }
            }
        }
        (self.publisher)(event_name, payload);
    }
}

fn kernel_payload_to_agentic_event(
    event_name: &str,
    payload: &Value,
) -> Option<openbitfun_events::AgenticEvent> {
    use openbitfun_events::AgenticEvent;
    let session_id = payload.get("sessionId").and_then(Value::as_str)?.to_string();
    let turn_id = payload.get("turnId").and_then(Value::as_str)?.to_string();
    match event_name {
        "agentic://context-compression-started" => Some(AgenticEvent::ContextCompressionStarted {
            session_id, turn_id, compression_id: payload["compressionId"].as_str()?.into(),
            trigger: payload["trigger"].as_str()?.into(), tokens_before: payload["tokensBefore"].as_u64()? as usize,
            context_window: payload["contextWindow"].as_u64()? as usize,
        }),
        "agentic://context-compression-progress" => Some(AgenticEvent::ContextCompressionProgress {
            session_id, turn_id, compression_id: payload["compressionId"].as_str()?.into(), stage:payload["stage"].as_str()?.into(),
        }),
        "agentic://context-compression-completed" => Some(AgenticEvent::ContextCompressionCompleted {
            session_id, turn_id, compression_id: payload["compressionId"].as_str()?.into(),
            compression_count: payload["compressionCount"].as_u64()? as usize, tokens_before: payload["tokensBefore"].as_u64()? as usize,
            tokens_after: payload["tokensAfter"].as_u64()? as usize, compression_ratio: payload["compressionRatio"].as_f64()?,
            duration_ms: payload["durationMs"].as_u64()?, has_summary: payload["hasSummary"].as_bool()?,
            summary_source: payload["summarySource"].as_str()?.into(), summary_content: payload["summaryContent"].as_str().map(str::to_owned),
            applied: payload["applied"].as_bool()?,
        }),
        "agentic://context-compression-failed" => Some(AgenticEvent::ContextCompressionFailed {
            session_id, turn_id, compression_id: payload["compressionId"].as_str()?.into(), error: payload["error"].as_str()?.into(),
        }),
        "agentic://token-usage-updated" => Some(AgenticEvent::TokenUsageUpdated {
            session_id, turn_id, model_config_id: payload["modelConfigId"].as_str().unwrap_or_default().into(),
            effective_model_name: payload["effectiveModelName"].as_str()?.into(),
            input_tokens: payload["inputTokens"].as_u64()? as usize, output_tokens: payload["outputTokens"].as_u64().map(|t| t as usize),
            total_tokens: payload["totalTokens"].as_u64()? as usize, max_context_tokens: payload["maxContextTokens"].as_u64().map(|t| t as usize),
            cached_tokens: payload["cachedTokens"].as_u64().map(|t| t as usize), is_subagent: payload["isSubagent"].as_bool().unwrap_or(false),
            token_details: payload.get("tokenDetails").cloned(),
        }),
        "agentic://dialog-turn-started" => Some(AgenticEvent::DialogTurnStarted {
            session_id,
            turn_id,
            turn_index: payload
                .get("turnIndex")
                .and_then(Value::as_u64)
                .unwrap_or(0) as usize,
            user_input: payload
                .get("userInput")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
            original_user_input: payload
                .get("originalUserInput")
                .and_then(Value::as_str)
                .map(ToOwned::to_owned),
            user_message_metadata: payload.get("userMessageMetadata").cloned(),
            session_binding: None,
        }),
        "agentic://model-round-started" => Some(AgenticEvent::ModelRoundStarted {
            session_id,
            turn_id,
            round_id: payload.get("roundId").and_then(Value::as_str)?.to_string(),
            round_group_id: payload
                .get("roundGroupId")
                .and_then(Value::as_str)
                .map(ToOwned::to_owned),
            round_index: payload
                .get("roundIndex")
                .and_then(Value::as_u64)
                .unwrap_or(0) as usize,
            model_config_id: payload
                .get("modelConfigId")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
            effective_model_name: payload
                .get("effectiveModelName")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
            routing: None,
        }),
        "agentic://text-chunk" => {
            let round_id = payload.get("roundId").and_then(Value::as_str)?.to_string();
            if payload.get("contentType").and_then(Value::as_str) == Some("thinking") {
                Some(AgenticEvent::ThinkingChunk {
                    session_id,
                    turn_id,
                    round_id,
                    attempt_id: None,
                    attempt_index: None,
                    content: payload
                        .get("text")
                        .or_else(|| payload.get("content"))
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string(),
                    reasoning_kind: None,
                    is_end: payload
                        .get("isThinkingEnd")
                        .or_else(|| payload.get("isEnd"))
                        .and_then(Value::as_bool)
                        .unwrap_or(false),
                })
            } else {
                Some(AgenticEvent::TextChunk {
                    session_id,
                    turn_id,
                    round_id,
                    attempt_id: None,
                    attempt_index: None,
                    text: payload
                        .get("text")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string(),
                })
            }
        }
        "agentic://thinking-chunk" => Some(AgenticEvent::ThinkingChunk {
            session_id,
            turn_id,
            round_id: payload.get("roundId").and_then(Value::as_str)?.to_string(),
            attempt_id: None,
            attempt_index: None,
            content: payload
                .get("content")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
            reasoning_kind: None,
            is_end: payload
                .get("isEnd")
                .and_then(Value::as_bool)
                .unwrap_or(false),
        }),
        "agentic://tool-event" => {
            let round_id = payload.get("roundId").and_then(Value::as_str)?.to_string();
            let tool_event_val = payload.get("toolEvent")?.clone();
            let tool_event: openbitfun_events::ToolEventData =
                serde_json::from_value(tool_event_val).ok()?;
            Some(AgenticEvent::ToolEvent {
                session_id,
                turn_id,
                round_id,
                attempt_id: None,
                attempt_index: None,
                tool_event,
            })
        }
        "agentic://model-round-attempt-superseded" => {
            let round_id = payload.get("roundId").and_then(Value::as_str)?.to_string();
            let diagnostic_val = payload.get("diagnostic")?.clone();
            let diagnostic: openbitfun_events::ModelRoundAttemptDiagnostic =
                serde_json::from_value(diagnostic_val).ok()?;
            Some(AgenticEvent::ModelRoundAttemptSuperseded {
                session_id,
                turn_id,
                round_id,
                diagnostic,
            })
        }
        "agentic://model-round-completed" => Some(AgenticEvent::ModelRoundCompleted {
            session_id,
            turn_id,
            round_id: payload.get("roundId").and_then(Value::as_str)?.to_string(),
            has_tool_calls: payload
                .get("hasToolCalls")
                .and_then(Value::as_bool)
                .unwrap_or(false),
            duration_ms: payload.get("durationMs").and_then(Value::as_u64),
            provider_id: payload
                .get("providerId")
                .and_then(Value::as_str)
                .map(ToOwned::to_owned),
            model_config_id: payload
                .get("modelConfigId")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
            effective_model_name: payload
                .get("effectiveModelName")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
            first_chunk_ms: payload.get("firstChunkMs").and_then(Value::as_u64),
            first_visible_output_ms: payload.get("firstVisibleOutputMs").and_then(Value::as_u64),
            stream_duration_ms: payload.get("streamDurationMs").and_then(Value::as_u64),
            ttft_ms: payload.get("ttftMs").and_then(Value::as_u64),
            attempt_count: None,
            failure_category: None,
            token_details: None,
        }),
        "agentic://dialog-turn-completed" => Some(AgenticEvent::DialogTurnCompleted {
            session_id,
            turn_id,
            total_rounds: payload
                .get("totalRounds")
                .and_then(Value::as_u64)
                .unwrap_or(0) as usize,
            total_tools: payload
                .get("totalTools")
                .and_then(Value::as_u64)
                .unwrap_or(0) as usize,
            duration_ms: payload
                .get("durationMs")
                .and_then(Value::as_u64)
                .unwrap_or(0),
            partial_recovery_reason: None,
            success: Some(true),
            finish_reason: None,
            has_final_response: None,
            background_delivery: None,
        }),
        "agentic://dialog-turn-cancelled" => Some(AgenticEvent::DialogTurnCancelled {
            session_id,
            turn_id,
        }),
        "agentic://dialog-turn-failed" => Some(AgenticEvent::DialogTurnFailed {
            session_id,
            turn_id,
            error: payload
                .get("error")
                .and_then(Value::as_str)
                .unwrap_or("Unknown error")
                .to_string(),
            error_category: None,
            error_detail: None,
        }),
        _ => None,
    }
}

#[async_trait]
impl EventSinkPort for DaemonEventBridge {
    async fn record_model_usage(&self, receipt: flint_kernel::ports::ModelCallUsage<'_>) {
        let Some((store, events)) = &self.usage_target else { return };
        let usage = receipt.tokens;
        let Some(total_tokens) = usage.total_tokens else { return };
        let (workspace, child) = {
            let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            (st.active_workspace_id.clone(), st.active_is_subagent)
        };
        let labels = receipt.labels;
        let provider = labels.provider_name.as_deref().unwrap_or(receipt.provider.as_str());
        let key = format!("kernel:{}", receipt.request_id);
        let record = StoredTokenUsageRecord {
            id: key.clone(),
            request_id: Some(key),
            session_id: self.session_id.clone(),
            turn_id: receipt.turn_id.to_owned(),
            timestamp: chrono::Utc::now(),
            workspace_id: receipt.workspace_id.map(str::to_owned).or(workspace),
            assistant_id: receipt.assistant_id.map(str::to_owned),
            is_subagent: child || receipt.is_subagent,
            model_config_id: receipt.model_config_id.unwrap_or_default().to_owned(),
            effective_model_name: receipt.effective_model_name,
            response_model: receipt.response_model.map(str::to_owned),
            provider_name: Some(provider.to_owned()),
            channel_name: labels.channel_name.clone(),
            group: labels.group.clone().or_else(|| Some(provider.to_owned())),
            provider_instance_id: labels.provider_instance_id.clone(),
            endpoint: receipt.endpoint,
            protocol: Some(receipt.provider.as_str().into()),
            engine_kind: Some("flint-kernel".into()),
            input_tokens: usage.input_tokens,
            output_tokens: usage.output_tokens,
            total_tokens,
            cached_tokens: usage.cached_tokens,
            cached_tokens_available: usage.cached_tokens_available,
            cache_reported_input_tokens: usage.cached_tokens_available.then_some(usage.input_tokens),
            cache_write_tokens: usage.cache_write_tokens,
            ..Default::default()
        };
        // No bridge lock across I/O. The store runs disk work on the blocking pool;
        // settle it before publishing terminal events, without failing the model turn.
        if let Err(error) = store.record_token_usage_entry(record, Some(events)).await {
            log::warn!("Native token receipt could not be persisted for {}: {error}", self.session_id);
        }
    }

    fn emit(&self, event: KernelEvent) {
        let Ok(mut st) = self.state.lock() else {
            return;
        };

        match event {
            KernelEvent::TurnStarted {
                manual_compaction,
                session_id: _,
                turn_id,
                turn_index,
            } => {
                // Always emit under the canonical FlowChat session ID owned by this bridge
                // (never a kernel-internal meta UUID) and convert 1-based kernel turn counters
                // to FlowChat's 0-based `turnIndex` storage convention.
                let effective_sid = self.session_id.clone();
                let zero_based_turn_index = turn_index.saturating_sub(1);
                if let Some(i) = st.pending_turns.iter().position(|p| p.id.as_deref() == Some(&turn_id)) {
                    if st.pending_turns.remove(i).cancelled {
                        if let Some(queue) = self.execution_queue.get() { queue.current_token().cancel(); }
                    }
                }
                st.active_turn_id = turn_id.clone();
                st.active_round_id.clear();
                st.active_round_has_tools = false;
                st.turn_started_at = Some(Instant::now());
                st.round_started_at = None;
                st.round_ttft_ms = None;
                st.active_compression_id = None;
                st.deferred_tools.clear();
                st.active_exec_commands.clear();
                let meta = if manual_compaction {
                    TurnStartMetadata {
                        user_input: "/compact".to_string(),
                        user_message_metadata: Some(json!({ "kind": "manual_compaction" })),
                        ..Default::default()
                    }
                } else { st.pending_turn_meta.take().unwrap_or_default() };
                st.active_is_subagent = self.is_subagent()
                    || meta.user_message_metadata.as_ref()
                        .and_then(|m| m.pointer("/sessionRelationship/kind"))
                        .and_then(Value::as_str) == Some("subagent");
                if meta.workspace_id.is_some() {
                    st.active_workspace_id = meta.workspace_id.clone();
                }
                if let (Some(store), Ok(index @ 1..)) = (
                    self.history_store.upgrade(),
                    usize::try_from(zero_based_turn_index),
                ) {
                    let scope = crate::sessions::SessionScope {
                        workspace_id: st.active_workspace_id.clone(),
                        workspace_path: meta.workspace_path.clone(),
                        remote_connection_id: meta.remote_connection_id.clone(),
                        ..Default::default()
                    };
                    let (sid, tid) = (effective_sid.clone(), turn_id.clone());
                    tokio::spawn(async move {
                        if let Err(err) = store.repair_before_turn(scope, sid, tid, index).await {
                            log::warn!("Could not reconcile previous turn at startup: {err}");
                        }
                    });
                }
                self.emit_raw(
                    "agentic://dialog-turn-started",
                    json!({
                        "sessionId": effective_sid,
                        "turnId": turn_id,
                        "turnIndex": zero_based_turn_index,
                        "userInput": meta.user_input,
                        "originalUserInput": meta.original_user_input,
                        "userMessageMetadata": meta.user_message_metadata,
                        "workspacePath": meta.workspace_path,
                        "workspaceId": meta.workspace_id,
                        "remoteConnectionId": meta.remote_connection_id,
                        "subagentParentInfo": self.subagent_parent_json(),
                    }),
                );
                self.emit_raw(
                    "agentic://session-state-changed",
                    json!({
                        "sessionId": effective_sid,
                        "newState": "Processing",
                    }),
                );
            }
            KernelEvent::ModelRoundStarted {
                turn_id,
                round_index,
                model,
                ..
            } => {
                if !st.active_round_id.is_empty() {
                    let duration_ms = st
                        .round_started_at
                        .map(|t| t.elapsed().as_millis() as u64);
                    self.emit_raw(
                        "agentic://model-round-completed",
                        json!({
                            "sessionId": self.session_id,
                            "turnId": st.active_turn_id,
                            "roundId": st.active_round_id,
                            "hasToolCalls": st.active_round_has_tools,
                            "effectiveModelName": st.model_name,
                            "durationMs": duration_ms,
                            "ttftMs": st.round_ttft_ms,
                            "subagentParentInfo": self.subagent_parent_json(),
                        }),
                    );
                }
                let round_id = format!("{turn_id}_r{round_index}");
                st.active_turn_id = turn_id.clone();
                st.active_round_id = round_id.clone();
                st.active_round_has_tools = false;
                st.model_name = model.clone();
                st.round_started_at = Some(Instant::now());
                st.round_ttft_ms = None;
                self.emit_raw(
                    "agentic://model-round-started",
                    json!({
                        "sessionId": self.session_id,
                        "turnId": turn_id,
                        "roundId": round_id,
                        "roundIndex": round_index,
                        "effectiveModelName": model,
                        "subagentParentInfo": self.subagent_parent_json(),
                    }),
                );
            }
            KernelEvent::Stream(stream_ev) => match stream_ev {
                StreamEvent::TextDelta(text) => {
                    if st.round_ttft_ms.is_none() {
                        st.round_ttft_ms = st
                            .round_started_at
                            .map(|t| t.elapsed().as_millis() as u64);
                    }
                    self.emit_raw(
                        "agentic://text-chunk",
                        json!({
                            "sessionId": self.session_id,
                            "turnId": st.active_turn_id,
                            "roundId": st.active_round_id,
                            "text": text,
                            "subagentParentInfo": self.subagent_parent_json(),
                        }),
                    );
                }
                StreamEvent::ReasoningDelta(text) => {
                    if st.round_ttft_ms.is_none() {
                        st.round_ttft_ms = st
                            .round_started_at
                            .map(|t| t.elapsed().as_millis() as u64);
                    }
                    self.emit_raw(
                        "agentic://text-chunk",
                        json!({
                            "sessionId": self.session_id,
                            "turnId": st.active_turn_id,
                            "roundId": st.active_round_id,
                            "text": text,
                            "contentType": "thinking",
                            "isThinkingEnd": false,
                            "subagentParentInfo": self.subagent_parent_json(),
                        }),
                    );
                }
                StreamEvent::ReasoningPartDone => {
                    self.emit_raw(
                        "agentic://text-chunk",
                        json!({
                            "sessionId": self.session_id,
                            "turnId": st.active_turn_id,
                            "roundId": st.active_round_id,
                            "text": "",
                            "contentType": "thinking",
                            "isThinkingEnd": true,
                            "subagentParentInfo": self.subagent_parent_json(),
                        }),
                    );
                }
                _ => {}
            },
            KernelEvent::ToolStarted {
                call_id,
                tool_name,
                effective_tool_name,
                input,
                ..
            } => {
                st.active_round_has_tools = true;
                if tool_name == "CallDeferredTool" {
                    if let Some(eff) = effective_tool_name
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    {
                        st.deferred_tools.insert(call_id.clone(), eff.to_string());
                    }
                }
                let normalized_params =
                    normalize_tool_params(&tool_name, effective_tool_name.as_deref(), input);
                let target_tool = effective_tool_name
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .unwrap_or(tool_name.as_str());
                let bg_exec_started = if matches!(target_tool, "ExecCommand" | "Bash") {
                    let cmd_str = value_str(&normalized_params, &["cmd", "command"])
                        .unwrap_or("")
                        .to_string();
                    let workdir = value_str(&normalized_params, &["workdir", "cwd"])
                        .map(ToString::to_string);
                    let tty = value_bool(&normalized_params, &["tty"]).unwrap_or(false);
                    let started_at_sec = now_unix_secs();
                    let exec_session_id =
                        EXEC_COMMAND_SESSION_SEQ.fetch_add(1, Ordering::Relaxed);
                    let entry = ActiveExecCommand {
                        exec_session_id,
                        command: cmd_str.clone(),
                        workdir: workdir.clone(),
                        started_at_sec,
                        tty,
                    };
                    st.active_exec_commands.insert(call_id.clone(), entry);
                    Some(BackgroundCommandLifecycleInfo {
                        agent_session_id: Some(self.session_id.clone()),
                        exec_session_id,
                        command: cmd_str,
                        workdir,
                        remote: false,
                        tty,
                        status: "running".to_string(),
                        exit_code: None,
                        started_at: started_at_sec,
                        ended_at: None,
                        timestamp: started_at_sec,
                    })
                } else {
                    None
                };
                self.emit_raw(
                    "agentic://tool-event",
                    json!({
                        "sessionId": self.session_id,
                        "turnId": st.active_turn_id,
                        "roundId": st.active_round_id,
                        "toolEvent": {
                            "event_type": "Started",
                            "tool_id": call_id,
                            "tool_name": tool_name,
                            "effective_tool_name": effective_tool_name,
                            "params": normalized_params,
                        },
                        "subagentParentInfo": self.subagent_parent_json(),
                    }),
                );
                if let Some(info) = bg_exec_started {
                    if let Ok(payload) = serde_json::to_value(info) {
                        self.emit_raw("backend-event-backgroundcommandlifecycle", payload);
                    }
                }
            }
            KernelEvent::ToolProgress {
                call_id,
                tool_name,
                message,
                percentage,
            } => {
                let (wire_tool_name, effective_tool_name) =
                    if let Some(eff) = st.deferred_tools.get(&call_id).cloned() {
                        ("CallDeferredTool".to_string(), Some(eff))
                    } else {
                        (tool_name, None)
                    };
                self.emit_raw(
                    "agentic://tool-event",
                    json!({
                        "sessionId": self.session_id,
                        "turnId": st.active_turn_id,
                        "roundId": st.active_round_id,
                        "toolEvent": {
                            "event_type": "Progress",
                            "tool_id": call_id,
                            "tool_name": wire_tool_name,
                            "effective_tool_name": effective_tool_name,
                            "message": message,
                            "percentage": percentage.unwrap_or(0.0),
                        },
                        "subagentParentInfo": self.subagent_parent_json(),
                    }),
                );
            }
            KernelEvent::ToolStreamChunk {
                call_id,
                tool_name,
                data,
            } => {
                let (wire_tool_name, effective_tool_name) =
                    if let Some(eff) = st.deferred_tools.get(&call_id).cloned() {
                        ("CallDeferredTool".to_string(), Some(eff))
                    } else {
                        (tool_name, None)
                    };
                self.emit_raw(
                    "agentic://tool-event",
                    json!({
                        "sessionId": self.session_id,
                        "turnId": st.active_turn_id,
                        "roundId": st.active_round_id,
                        "toolEvent": {
                            "event_type": "StreamChunk",
                            "tool_id": call_id,
                            "tool_name": wire_tool_name,
                            "effective_tool_name": effective_tool_name,
                            "data": data,
                        },
                        "subagentParentInfo": self.subagent_parent_json(),
                    }),
                );
            }
            KernelEvent::ToolCompleted {
                call_id,
                tool_name,
                effective_tool_name,
                duration_ms,
                result_text,
                structured_result,
                blocked,
                is_error,
                ..
            } => {
                let tracked_eff = st.deferred_tools.remove(&call_id);
                let resolved_effective_name = effective_tool_name.or(tracked_eff);
                let bg_exec_completed = st.active_exec_commands.remove(&call_id).map(|active| {
                    let ended_at_sec = now_unix_secs();
                    let exit_code = structured_result
                        .as_ref()
                        .and_then(|res| {
                            res.get("exit_code")
                                .or_else(|| res.get("exitCode"))
                                .and_then(Value::as_i64)
                        })
                        .and_then(|v| i32::try_from(v).ok());
                    let cancelled = structured_result
                        .as_ref()
                        .and_then(|res| res.get("cancelled").and_then(Value::as_bool))
                        .unwrap_or(false);
                    let timed_out = structured_result
                        .as_ref()
                        .and_then(|res| {
                            res.get("timed_out")
                                .or_else(|| res.get("timedOut"))
                                .and_then(Value::as_bool)
                        })
                        .unwrap_or(false);
                    let status = if blocked || cancelled {
                        "cancelled"
                    } else if timed_out {
                        "killed"
                    } else if is_error || exit_code.is_some_and(|code| code != 0) {
                        "failed"
                    } else {
                        "completed"
                    };
                    BackgroundCommandLifecycleInfo {
                        agent_session_id: Some(self.session_id.clone()),
                        exec_session_id: active.exec_session_id,
                        command: active.command,
                        workdir: active.workdir,
                        remote: false,
                        tty: active.tty,
                        status: status.to_string(),
                        exit_code,
                        started_at: active.started_at_sec,
                        ended_at: Some(ended_at_sec),
                        timestamp: ended_at_sec,
                    }
                });
                let tool_event = if blocked {
                    json!({
                        "event_type": "Rejected",
                        "tool_id": call_id,
                        "tool_name": tool_name,
                        "effective_tool_name": resolved_effective_name,
                        "reason": result_text,
                    })
                } else if is_error {
                    json!({
                        "event_type": "Failed",
                        "tool_id": call_id,
                        "tool_name": tool_name,
                        "effective_tool_name": resolved_effective_name,
                        "error": result_text,
                        "duration_ms": duration_ms,
                    })
                } else {
                    json!({
                        "event_type": "Completed",
                        "tool_id": call_id,
                        "tool_name": tool_name,
                        "effective_tool_name": resolved_effective_name,
                        "result": structured_result.unwrap_or_else(|| json!({ "output": result_text })),
                        "result_for_assistant": result_text,
                        "duration_ms": duration_ms,
                    })
                };
                self.emit_raw(
                    "agentic://tool-event",
                    json!({
                        "sessionId": self.session_id,
                        "turnId": st.active_turn_id,
                        "roundId": st.active_round_id,
                        "toolEvent": tool_event,
                        "subagentParentInfo": self.subagent_parent_json(),
                    }),
                );
                if let Some(info) = bg_exec_completed {
                    if let Ok(payload) = serde_json::to_value(info) {
                        self.emit_raw("backend-event-backgroundcommandlifecycle", payload);
                    }
                }
            }
            KernelEvent::UsageUpdated {
                model_config_id,
                reported_total_tokens,
                cached_tokens_available,
                cache_write_tokens,
                is_subagent,
                input_tokens,
                cached_tokens,
                output_tokens,
                context_tokens,
                context_window,
                compression_threshold,
                ..
            } => {
                self.emit_raw(
                    "agentic://token-usage-updated",
                    json!({
                        "sessionId": self.session_id,
                        "turnId": st.active_turn_id,
                        "modelConfigId": model_config_id,
                        "effectiveModelName": st.model_name,
                        "inputTokens": input_tokens,
                        "outputTokens": output_tokens,
                        "totalTokens": reported_total_tokens.unwrap_or_else(|| input_tokens.saturating_add(output_tokens)),
                        "maxContextTokens": context_window,
                        "tokenDetails": { "compressionTriggerTokens": compression_threshold,
                            "estimatedContextTokens": (input_tokens == 0).then_some(context_tokens) },
                        "cachedTokens": cached_tokens_available.then_some(cached_tokens),
                        "cachedTokensAvailable": cached_tokens_available,
                        "cacheReportedInputTokens": cached_tokens_available.then_some(input_tokens),
                        "cacheWriteTokens": cache_write_tokens,
                        "isSubagent": st.active_is_subagent || is_subagent,
                    }),
                );
            }
            KernelEvent::SteeringInjected { steering_id, text } => {
                self.emit_raw(
                    "agentic://user-steering-injected",
                    json!({
                        "sessionId": self.session_id,
                        "turnId": st.active_turn_id,
                        "steeringId": steering_id,
                        "content": text,
                        "displayContent": text,
                    }),
                );
            }
            KernelEvent::CompactionStarted { compression_id, tokens_before, reason, context_window } => {
                st.active_compression_id = Some(compression_id.clone());
                self.emit_raw("agentic://context-compression-started", json!({
                    "sessionId": self.session_id, "turnId": st.active_turn_id, "compressionId": compression_id,
                    "trigger": reason, "tokensBefore": tokens_before, "contextWindow": context_window,
                }));
            }
            KernelEvent::CompactionProgress { stage } => {
                self.emit_raw("agentic://context-compression-progress", json!({
                    "sessionId": self.session_id, "turnId": st.active_turn_id, "compressionId": st.active_compression_id, "stage": stage,
                }));
            }
            KernelEvent::CompactionCompleted { tokens_before, tokens_after_est, summary, receipt, count } => {
                st.active_compression_id = None;
                self.emit_raw("agentic://context-compression-completed", json!({
                    "sessionId": self.session_id, "turnId": st.active_turn_id, "compressionId": receipt.id,
                    "compressionCount": count, "tokensBefore": tokens_before, "tokensAfter": tokens_after_est,
                    "compressionRatio": tokens_after_est as f64 / tokens_before.max(1) as f64,
                    "contextWindow": receipt.context_window, "durationMs": receipt.duration_ms,
                    "trigger": receipt.trigger, "hasSummary": true, "summarySource": receipt.summary_source,
                    "summaryContent": summary, "applied": true,
                }));
            }
            KernelEvent::CompactionFailed { error } => {
                self.emit_raw("agentic://context-compression-failed", json!({
                    "sessionId": self.session_id, "turnId": st.active_turn_id,
                    "compressionId": st.active_compression_id.take(), "error": error,
                }));
            }
            KernelEvent::BranchSwitched { new_leaf_id } => {
                self.emit_raw(
                    "flint-kernel://branch-switched",
                    json!({
                        "sessionId": self.session_id,
                        "leafId": new_leaf_id,
                    }),
                );
                self.emit_raw(
                    "agentic://session-history-changed",
                    json!({
                        "sessionId": self.session_id,
                        "settledTurnId": Value::Null,
                    }),
                );
            }
            KernelEvent::ModeSwitched {
                from_preset,
                to_preset,
            } => {
                self.emit_raw(
                    "flint-kernel://mode-switched",
                    json!({
                        "sessionId": self.session_id,
                        "fromPreset": from_preset,
                        "toPreset": to_preset,
                    }),
                );
            }
            KernelEvent::TurnCompleted {
                session_id: _,
                turn_id,
                status,
                summary,
            } => {
                let effective_sid = self.session_id.clone();
                if !st.active_round_id.is_empty() {
                    let round_duration_ms = st
                        .round_started_at
                        .map(|t| t.elapsed().as_millis() as u64);
                    self.emit_raw(
                        "agentic://model-round-completed",
                        json!({
                            "sessionId": effective_sid,
                            "turnId": turn_id,
                            "roundId": st.active_round_id,
                            "hasToolCalls": st.active_round_has_tools,
                            "effectiveModelName": st.model_name,
                            "durationMs": round_duration_ms,
                            "ttftMs": st.round_ttft_ms,
                            "subagentParentInfo": self.subagent_parent_json(),
                        }),
                    );
                    st.active_round_id.clear();
                }
                let turn_duration_ms = st
                    .turn_started_at
                    .take()
                    .map(|t| t.elapsed().as_millis() as u64);
                if turn_duration_ms.is_none() {
                    st.pending_turns.retain(|p| p.id.as_deref() != Some(&turn_id));
                }
                st.active_turn_id.clear();
                st.active_compression_id = None;
                st.deferred_tools.clear();
                let dangling_execs: Vec<ActiveExecCommand> = st
                    .active_exec_commands
                    .drain()
                    .map(|(_, entry)| entry)
                    .collect();
                // Drop lock before publishing terminal events so queue drain watchers
                // immediately observe `is_turn_active() == false` without contending on `state`.
                drop(st);
                if !dangling_execs.is_empty() {
                    let ended_at_sec = now_unix_secs();
                    for active in dangling_execs {
                        let info = BackgroundCommandLifecycleInfo {
                            agent_session_id: Some(effective_sid.clone()),
                            exec_session_id: active.exec_session_id,
                            command: active.command,
                            workdir: active.workdir,
                            remote: false,
                            tty: active.tty,
                            status: "cancelled".to_string(),
                            exit_code: None,
                            started_at: active.started_at_sec,
                            ended_at: Some(ended_at_sec),
                            timestamp: ended_at_sec,
                        };
                        if let Ok(payload) = serde_json::to_value(info) {
                            self.emit_raw("backend-event-backgroundcommandlifecycle", payload);
                        }
                    }
                }
                match status.as_str() {
                    "cancelled" => {
                        self.emit_raw(
                            "agentic://dialog-turn-cancelled",
                            json!({ "sessionId": effective_sid, "turnId": turn_id }),
                        );
                    }
                    "error" | "aborted" | "context_full" => {
                        self.emit_raw(
                            "agentic://dialog-turn-failed",
                            json!({
                                "sessionId": effective_sid,
                                "turnId": turn_id,
                                "error": summary,
                            }),
                        );
                    }
                    _ => {
                        let finish_reason = match status.as_str() {
                            "completed" => "complete",
                            "stopped_max_turns" => "max_rounds",
                            other => other,
                        };
                        let mut payload = json!({
                            "sessionId": effective_sid,
                            "turnId": turn_id,
                            "success": true,
                            "finishReason": finish_reason,
                            "hasFinalResponse": !summary.is_empty(),
                            "durationMs": turn_duration_ms,
                        });
                        if !summary.is_empty() {
                            payload["finalText"] = json!(summary);
                        }
                        self.emit_raw("agentic://dialog-turn-completed", payload);
                    }
                }
                self.emit_raw(
                    "agentic://session-state-changed",
                    json!({
                        "sessionId": effective_sid,
                        "newState": "Idle",
                    }),
                );
                self.emit_raw(
                    "agentic://session-history-changed",
                    json!({
                        "sessionId": effective_sid,
                        "settledTurnId": turn_id,
                    }),
                );
            }
            KernelEvent::CacheBreak {
                round,
                prev_cached_tokens,
                curr_cached_tokens,
                drop_tokens,
                reason,
            } => {
                eprintln!(
                    "[flint-daemon] flint-kernel CacheBreak session={} round={} prev={} curr={} drop={} reason={}",
                    self.session_id,
                    round,
                    prev_cached_tokens,
                    curr_cached_tokens,
                    drop_tokens,
                    reason
                );
            }
            KernelEvent::Retry {
                reason,
                status,
                wait_s,
                attempt,
                max_retries,
                layer,
            } => {
                if !st.active_turn_id.is_empty() && !st.active_round_id.is_empty() {
                    let attempt_id = format!("{}_a{}", st.active_round_id, attempt);
                    let category = match status {
                        Some(429) => "rate_limit".to_string(),
                        Some(code) => format!("http_{code}"),
                        None if !layer.trim().is_empty() => layer,
                        None => "retry".to_string(),
                    };
                    self.emit_raw(
                        "agentic://model-round-attempt-superseded",
                        json!({
                            "sessionId": self.session_id,
                            "turnId": st.active_turn_id,
                            "roundId": st.active_round_id,
                            "diagnostic": {
                                "attemptId": attempt_id,
                                "attemptIndex": attempt,
                                "category": category,
                                "rawError": reason,
                                "toolCalls": [],
                            },
                            "waitSeconds": wait_s,
                            "maxRetries": max_retries,
                            "subagentParentInfo": self.subagent_parent_json(),
                        }),
                    );
                }
            }
            KernelEvent::Log(_) => {}
        }
    }
}

// ============================================================================
// 3. DaemonPermissionBroker + DaemonPermissionPort (flint_kernel::PermissionPort)
// ============================================================================

/// Zero-Tauri per-session / per-turn permission policy mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DaemonPermissionMode {
    Ask,
    AutoApprove,
    FullAccess,
    ReadOnly,
}

impl DaemonPermissionMode {
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "ask" | "always_ask" | "always-ask" => Some(Self::Ask),
            "auto_approve" | "auto-approve" | "smart" => Some(Self::AutoApprove),
            "full_access" | "full-access" | "auto" | "allow" | "auto_allow" | "auto-allow" => {
                Some(Self::FullAccess)
            }
            "read_only" | "read-only" | "readonly" => Some(Self::ReadOnly),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ask => "ask",
            Self::AutoApprove => "auto_approve",
            Self::FullAccess => "full_access",
            Self::ReadOnly => "read_only",
        }
    }
}

/// Persisted-in-memory grant allowing (or denying) a tool/resource within one session.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct SessionPermissionGrant {
    pub id: String,
    pub session_id: String,
    pub tool_name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resource_pattern: Option<String>,
    pub allow: bool,
    pub granted_at_ms: u64,
}

impl SessionPermissionGrant {
    fn matches(&self, tool_name: &str, resources: &[String]) -> bool {
        let tool_ok = self.tool_name == "*" || self.tool_name.eq_ignore_ascii_case(tool_name);
        if !tool_ok {
            return false;
        }
        match self.resource_pattern.as_deref().map(str::trim) {
            None | Some("") | Some("*") => true,
            Some(pattern) => {
                if resources.is_empty() {
                    return true;
                }
                resources
                    .iter()
                    .all(|res| res == pattern || res.contains(pattern))
            }
        }
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct PendingPermissionMetadata {
    request_id: String,
    call_id: String,
    session_id: String,
    round_id: String,
    order: u64,
    tool_call_id: String,
    project_id: String,
    agent_id: String,
    action: String,
    tool_name: String,
    description: String,
    resources: Vec<String>,
    intents: Vec<PermissionIntent>,
    created_at_ms: u64,
}

impl PendingPermissionMetadata {
    fn emit_requested_events(&self, publish: &dyn Fn(&str, Value)) {
        let flowchat_request = self.to_flowchat_value();
        let kernel_payload = json!({
            "sessionId": self.session_id,
            "callId": self.call_id,
            "requestId": self.request_id,
            "toolName": self.tool_name,
            "description": self.description,
            "intents": self.intents,
            "resources": self.resources,
        });

        publish("flint://kernel-permission-requested", kernel_payload.clone());
        publish("flint-kernel://permission-request", kernel_payload);
        publish(
            "agentic://tool-confirmation-required",
            json!({
                "sessionId": self.session_id,
                "requestId": self.request_id,
                "toolCallId": self.tool_call_id,
                "toolName": self.tool_name,
                "description": self.description,
                "resources": self.resources,
            }),
        );
        publish(
            "permission://event",
            json!({
                "event": "asked",
                "request": flowchat_request,
            }),
        );
    }

    fn to_flowchat_value(&self) -> Value {
        json!({
            "requestId": self.request_id,
            "callId": self.call_id,
            "roundId": self.round_id,
            "order": self.order,
            "toolCallId": self.tool_call_id,
            "projectId": self.project_id,
            "sessionId": self.session_id,
            "agentId": self.agent_id,
            "action": self.action,
            "toolName": self.tool_name,
            "description": self.description,
            "resources": self.resources,
            "saveResources": [],
            "source": {
                "kind": "tool_call",
                "identity": "flint_kernel",
            },
            "displayMetadata": {
                "description": self.description,
                "toolName": self.tool_name,
            },
            "createdAtMs": self.created_at_ms,
        })
    }
}

struct PendingPermissionWaiter {
    tx: oneshot::Sender<ApprovalDecision>,
    publisher: RawEventPublisher,
    metadata: PendingPermissionMetadata,
}

/// Shared interactive permission broker managing in-flight approval waiters, policy modes,
/// and per-session tool grants across all daemon `KernelSession`s.
#[derive(Clone, Default)]
pub struct DaemonPermissionBroker {
    pending: Arc<DashMap<String, PendingPermissionWaiter>>,
    session_modes: Arc<DashMap<String, DaemonPermissionMode>>,
    active_turn_modes: Arc<DashMap<String, (String, DaemonPermissionMode)>>,
    session_grants: Arc<DashMap<String, Vec<SessionPermissionGrant>>>,
    // Mailbox mutations take the revision write lock; snapshots hold the
    // read side. A coalesced notification never carries a request payload.
    revision: tokio::sync::watch::Sender<u64>,
    order_seq: Arc<AtomicU64>,
}

impl DaemonPermissionBroker {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn revision(&self) -> u64 {
        *self.revision.borrow()
    }

    fn bump_revision(&self) {
        self.revision.send_modify(|revision| *revision += 1);
    }

    pub(crate) fn subscribe_revisions(&self) -> tokio::sync::watch::Receiver<u64> {
        self.revision.subscribe()
    }

    pub(crate) fn pending_sessions_snapshot(&self) -> (u64, BTreeSet<String>) {
        let revision = self.revision.borrow();
        let sessions = self
            .pending
            .iter()
            .map(|e| e.metadata.session_id.clone())
            .collect();
        (*revision, sessions)
    }

    fn permission_snapshot(&self, session_id: &str) -> Value {
        let (revision, pending) = {
            let revision = self.revision.borrow();
            (*revision, self.pending_metadata(Some(session_id)))
        };
        let requests: Vec<_> = pending
            .iter()
            .map(PendingPermissionMetadata::to_flowchat_value)
            .collect();
        json!({ "revision": revision, "requests": requests })
    }

    fn register_waiter(&self, id: &str, waiter: PendingPermissionWaiter) -> bool {
        self.revision.send_if_modified(|revision| {
            let dashmap::mapref::entry::Entry::Vacant(entry) = self.pending.entry(id.to_owned())
            else {
                return false;
            };
            entry.insert(waiter);
            *revision += 1;
            true
        })
    }

    fn take_waiter(
        &self,
        id: &str,
        session: Option<&str>,
        order: Option<u64>,
    ) -> Option<PendingPermissionWaiter> {
        let mut taken = None;
        self.revision.send_if_modified(|revision| {
            taken = self
                .pending
                .remove_if(id, |_, w| {
                    session.is_none_or(|sid| sid == w.metadata.session_id)
                        && order.is_none_or(|n| n == w.metadata.order)
                })
                .map(|(_, w)| w);
            if taken.is_some() {
                *revision += 1;
            }
            taken.is_some()
        });
        taken
    }

    pub fn set_session_mode(&self, session_id: &str, mode: Option<DaemonPermissionMode>) {
        match mode {
            Some(mode) => {
                self.session_modes.insert(session_id.to_string(), mode);
            }
            None => {
                self.session_modes.remove(session_id);
            }
        }
    }

    pub fn session_mode(&self, session_id: &str) -> Option<DaemonPermissionMode> {
        self.session_modes.get(session_id).map(|e| *e.value())
    }

    pub fn set_active_turn_mode(
        &self,
        session_id: &str,
        turn_id: &str,
        mode: Option<DaemonPermissionMode>,
    ) {
        match mode {
            Some(mode) => {
                self.active_turn_modes
                    .insert(session_id.to_string(), (turn_id.to_string(), mode));
            }
            None => {
                self.clear_active_turn_mode(session_id, Some(turn_id));
            }
        }
    }

    pub fn clear_active_turn_mode(&self, session_id: &str, expected_turn_id: Option<&str>) {
        match expected_turn_id {
            Some(turn_id) => {
                self.active_turn_modes.remove_if(session_id, |_, entry| entry.0 == turn_id);
            }
            None => {
                self.active_turn_modes.remove(session_id);
            }
        }
    }

    pub fn active_turn_mode(
        &self,
        session_id: &str,
        turn_id: &str,
    ) -> Option<DaemonPermissionMode> {
        self.active_turn_modes
            .get(session_id)
            .filter(|e| e.value().0 == turn_id)
            .map(|e| e.value().1)
    }

    pub fn effective_mode(
        &self,
        session_id: &str,
        fallback: BashPermissionPolicy,
    ) -> DaemonPermissionMode {
        if let Some(mode) = self
            .active_turn_modes
            .get(session_id)
            .map(|e| e.value().1)
            .or_else(|| self.session_modes.get(session_id).map(|e| *e.value()))
        {
            return mode;
        }
        match fallback {
            BashPermissionPolicy::AutoApprove => DaemonPermissionMode::FullAccess,
            BashPermissionPolicy::Smart => DaemonPermissionMode::AutoApprove,
            BashPermissionPolicy::AlwaysAsk => DaemonPermissionMode::Ask,
        }
    }

    pub fn grant_permission(
        &self,
        session_id: &str,
        tool_name: &str,
        resource_pattern: Option<String>,
        allow: bool,
    ) -> SessionPermissionGrant {
        let grant = SessionPermissionGrant {
            id: format!("grant_{}", uuid::Uuid::new_v4().simple()),
            session_id: session_id.to_string(),
            tool_name: tool_name.trim().to_string(),
            resource_pattern: resource_pattern
                .map(|p| p.trim().to_string())
                .filter(|p| !p.is_empty()),
            allow,
            granted_at_ms: now_unix_ms(),
        };
        self.session_grants
            .entry(session_id.to_string())
            .or_default()
            .push(grant.clone());
        self.bump_revision();
        grant
    }

    pub fn revoke_permission(
        &self,
        session_id: &str,
        grant_id: Option<&str>,
        tool_name: Option<&str>,
        resource_pattern: Option<&str>,
    ) -> usize {
        let Some(mut entry) = self.session_grants.get_mut(session_id) else {
            return 0;
        };
        let before = entry.len();
        if let Some(gid) = grant_id.map(str::trim).filter(|s| !s.is_empty()) {
            entry.retain(|g| g.id != gid);
        } else if let Some(tool) = tool_name.map(str::trim).filter(|s| !s.is_empty()) {
            let pat = resource_pattern.map(str::trim).filter(|s| !s.is_empty());
            entry.retain(|g| {
                let tool_match = g.tool_name.eq_ignore_ascii_case(tool);
                let pat_match = match pat {
                    Some(p) => g.resource_pattern.as_deref() == Some(p),
                    None => true,
                };
                !(tool_match && pat_match)
            });
        } else {
            entry.clear();
        }
        let removed = before.saturating_sub(entry.len());
        if removed > 0 {
            self.bump_revision();
        }
        removed
    }

    pub fn list_grants(&self, session_id: &str) -> Vec<SessionPermissionGrant> {
        self.session_grants
            .get(session_id)
            .map(|e| e.value().clone())
            .unwrap_or_default()
    }

    fn check_session_grant(
        &self,
        session_id: &str,
        tool_name: &str,
        resources: &[String],
    ) -> Option<ApprovalDecision> {
        let grants = self.session_grants.get(session_id)?;
        for grant in grants.value().iter().rev() {
            if grant.matches(tool_name, resources) {
                return Some(if grant.allow {
                    ApprovalDecision::Allow
                } else {
                    ApprovalDecision::Deny(format!(
                        "denied by session permission rule for `{tool_name}`"
                    ))
                });
            }
        }
        None
    }

    fn pending_metadata(&self, session_id: Option<&str>) -> Vec<PendingPermissionMetadata> {
        let filter_sid = session_id.map(str::trim).filter(|s| !s.is_empty());
        let mut items: Vec<PendingPermissionMetadata> = self
            .pending
            .iter()
            .filter(|entry| match filter_sid {
                Some(sid) => entry.value().metadata.session_id == sid,
                None => true,
            })
            .map(|entry| entry.value().metadata.clone())
            .collect();
        items.sort_by_key(|m| (m.order, m.created_at_ms));
        items
    }

    pub fn pending_requests(&self, session_id: Option<&str>) -> Vec<Value> {
        self.pending_metadata(session_id)
            .into_iter()
            .map(|m| m.to_flowchat_value())
            .collect()
    }

    pub fn replay_pending(&self, session_id: Option<&str>, events: &DaemonEventBus) -> usize {
        let items = self.pending_metadata(session_id);
        let count = items.len();
        let publish = |name: &str, payload: Value| {
            events.emit(name, payload);
        };
        for meta in items {
            meta.emit_requested_events(&publish);
        }
        count
    }

    pub fn resolve(&self, call_id: &str, allow: bool, reason: Option<String>) -> bool {
        let reply_kind = if allow { "once" } else { "reject" };
        self.resolve_with_reply(call_id, reply_kind, reason)
    }

    pub fn resolve_with_reply(
        &self,
        call_id: &str,
        reply_kind: &str,
        feedback: Option<String>,
    ) -> bool {
        self.resolve_scoped(call_id, reply_kind, feedback, None, None)
    }

    fn resolve_scoped(
        &self,
        call_id: &str,
        reply_kind: &str,
        feedback: Option<String>,
        session: Option<&str>,
        order: Option<u64>,
    ) -> bool {
        let canonical_reply = match reply_kind.trim().to_ascii_lowercase().as_str() {
            "always" => "always",
            "once" | "allow" | "approve" | "true" => "once",
            "reject" | "deny" | "denied" | "false" => "reject",
            _ => return false,
        };
        let Some(waiter) = self.take_waiter(call_id, session, order) else {
            return false;
        };
        let decision = if canonical_reply == "reject" {
            ApprovalDecision::Deny(feedback.unwrap_or_else(|| "denied by user".to_string()))
        } else {
            ApprovalDecision::Allow
        };
        // An abandoned tool cannot acknowledge a decision or create a grant.
        if waiter.tx.send(decision).is_err() {
            return false;
        }
        if canonical_reply == "always" {
            self.grant_permission(
                &waiter.metadata.session_id,
                &waiter.metadata.tool_name,
                None,
                true,
            );
        }

        (waiter.publisher)(
            "permission://event",
            json!({
                "event": "replied",
                "requestId": call_id,
                "reply": { "reply": canonical_reply },
                "source": "flint_kernel",
            }),
        );
        true
    }

    pub fn resolve_batch(
        &self,
        call_id: &str,
        reply_kind: &str,
        feedback: Option<String>,
    ) -> Vec<String> {
        self.resolve_batch_scoped(call_id, reply_kind, feedback, None)
    }

    fn resolve_batch_scoped(
        &self,
        call_id: &str,
        reply_kind: &str,
        feedback: Option<String>,
        session: Option<&str>,
    ) -> Vec<String> {
        let Some((sid, round_id, tool_name, order)) = self.pending.get(call_id).map(|e| {
            let meta = &e.metadata;
            (
                meta.session_id.clone(),
                meta.round_id.clone(),
                meta.tool_name.clone(),
                meta.order,
            )
        }) else {
            return Vec::new();
        };
        let mut resolved = Vec::new();
        if self.resolve_scoped(call_id, reply_kind, feedback.clone(), session, Some(order)) {
            resolved.push(call_id.to_string());
        } else {
            return resolved;
        }

        let norm_reply = reply_kind.trim().to_ascii_lowercase();
        let canonical_reply = match norm_reply.as_str() {
            "always" => "always",
            "reject" | "deny" | "denied" | "false" => "reject",
            _ => "once",
        };
        let is_always = canonical_reply == "always";

        let mut siblings: Vec<(u64, u64, String, String)> = self
            .pending
            .iter()
            .filter(|e| {
                let meta = &e.value().metadata;
                if meta.session_id != sid {
                    return false;
                }
                let same_round = !round_id.is_empty() && meta.round_id == round_id;
                let same_tool_always = is_always && meta.tool_name.eq_ignore_ascii_case(&tool_name);
                same_round || same_tool_always
            })
            .map(|e| {
                let meta = &e.value().metadata;
                (
                    meta.order,
                    meta.created_at_ms,
                    e.key().clone(),
                    meta.tool_name.clone(),
                )
            })
            .collect();
        siblings.sort_by_key(|(order, created, _, _)| (*order, *created));

        let mut granted_tools: HashSet<String> = HashSet::new();
        if is_always {
            granted_tools.insert(tool_name.to_ascii_lowercase());
        }

        for (order, _, sibling_id, sibling_tool) in siblings {
            let sibling_reply = if is_always {
                if granted_tools.insert(sibling_tool.to_ascii_lowercase()) {
                    "always"
                } else {
                    "once"
                }
            } else {
                canonical_reply
            };
            if self.resolve_scoped(
                &sibling_id,
                sibling_reply,
                feedback.clone(),
                Some(&sid),
                Some(order),
            ) {
                resolved.push(sibling_id);
            }
        }
        resolved
    }

    pub fn cancel_session_pending(&self, session_id: &str, reason: &str) -> usize {
        let ids: Vec<String> = self
            .pending
            .iter()
            .filter(|e| e.value().metadata.session_id == session_id)
            .map(|e| e.key().clone())
            .collect();
        let mut count = 0;
        for id in ids {
            if let Some(waiter) = self.take_waiter(&id, Some(session_id), None) {
                (waiter.publisher)(
                    "permission://event",
                    json!({
                        "event": "cancelled",
                        "requestId": id,
                        "reason": reason,
                    }),
                );
                let _ = waiter.tx.send(ApprovalDecision::Deny(reason.to_string()));
                count += 1;
            }
        }
        count
    }
}

/// `flint_kernel::PermissionPort` implementation backed by [`DaemonPermissionBroker`].
pub struct DaemonPermissionPort {
    session_id: String,
    broker: DaemonPermissionBroker,
    publisher: RawEventPublisher,
    event_bridge: Option<Arc<DaemonEventBridge>>,
    project_id: Option<String>,
}

impl DaemonPermissionPort {
    pub fn new(
        session_id: impl Into<String>,
        broker: DaemonPermissionBroker,
        publisher: RawEventPublisher,
    ) -> Self {
        Self {
            session_id: session_id.into(),
            broker,
            publisher,
            event_bridge: None,
            project_id: None,
        }
    }

    pub fn with_event_bridge(mut self, bridge: Arc<DaemonEventBridge>) -> Self {
        self.event_bridge = Some(bridge);
        self
    }

    pub fn with_project_id(mut self, project_id: impl Into<String>) -> Self {
        let trimmed = project_id.into().trim().to_string();
        self.project_id = (!trimmed.is_empty()).then_some(trimmed);
        self
    }

    fn is_read_only_intents(intents: &[PermissionIntent]) -> bool {
        intents.iter().all(|intent| match intent {
            PermissionIntent::ReadPath { .. } => true,
            PermissionIntent::ExecShell { command, .. } => {
                matches!(classify_command_safety(command), CommandSafety::SafeReadOnly)
            }
            _ => false,
        })
    }

    fn extract_resources(intents: &[PermissionIntent]) -> Vec<String> {
        intents
            .iter()
            .map(|intent| match intent {
                PermissionIntent::ReadPath { path }
                | PermissionIntent::WritePath { path }
                | PermissionIntent::DeletePath { path } => path.clone(),
                PermissionIntent::ExecShell { command, .. } => command.clone(),
                PermissionIntent::Network { target } => target.clone(),
                PermissionIntent::Subagent { preset_id } => format!("subagent:{preset_id}"),
                PermissionIntent::Custom { action, detail } => format!("{action}: {detail}"),
            })
            .collect()
    }
}

#[async_trait]
impl PermissionPort for DaemonPermissionPort {
    async fn authorize(&self, req: PermissionRequest) -> ApprovalDecision {
        let resources = Self::extract_resources(&req.intents);

        let effective_mode = self.broker.effective_mode(&self.session_id, req.policy);
        match effective_mode {
            DaemonPermissionMode::FullAccess => return ApprovalDecision::Allow,
            DaemonPermissionMode::ReadOnly => {
                if Self::is_read_only_intents(&req.intents) {
                    return ApprovalDecision::Allow;
                }
                return ApprovalDecision::Deny(format!(
                    "tool `{}` blocked by read-only permission mode",
                    req.tool_name
                ));
            }
            DaemonPermissionMode::AutoApprove if Self::is_read_only_intents(&req.intents) => {
                return ApprovalDecision::Allow;
            }
            _ => {}
        }

        if let Some(grant_decision) =
            self.broker
                .check_session_grant(&self.session_id, &req.tool_name, &resources)
        {
            return grant_decision;
        }

        let (tx, rx) = oneshot::channel();
        let order = self.broker.order_seq.fetch_add(1, Ordering::Relaxed);
        let round_id = self
            .event_bridge
            .as_ref()
            .and_then(|bridge| bridge.active_round_id())
            .unwrap_or_default();
        let project_id = self
            .project_id
            .clone()
            .or_else(|| {
                self.event_bridge
                    .as_ref()
                    .and_then(|bridge| bridge.active_workspace_id())
            })
            .unwrap_or_default();
        let metadata = PendingPermissionMetadata {
            request_id: req.call_id.clone(),
            call_id: req.call_id.clone(),
            session_id: self.session_id.clone(),
            round_id,
            order,
            tool_call_id: req.call_id.clone(),
            project_id,
            agent_id: "flint-kernel".to_string(),
            action: req.tool_name.clone(),
            tool_name: req.tool_name.clone(),
            description: req.description.clone(),
            resources: resources.clone(),
            intents: req.intents.clone(),
            created_at_ms: now_unix_ms(),
        };
        let registered = self.broker.register_waiter(
            &req.call_id,
            PendingPermissionWaiter {
                tx,
                publisher: Arc::clone(&self.publisher),
                metadata: metadata.clone(),
            },
        );
        if !registered {
            return ApprovalDecision::Deny("permission request ID is already pending".into());
        }
        // Cancellation may drop this future instead of closing its oneshot.
        // An old guard must not retire a later waiter that reused the ID.
        struct Registration<'a>(&'a DaemonPermissionBroker, &'a str, u64);
        impl Drop for Registration<'_> {
            fn drop(&mut self) {
                if let Some(waiter) = self.0.take_waiter(self.1, None, Some(self.2)) {
                    (waiter.publisher)(
                        "permission://event",
                        json!({
                            "event": "cancelled", "requestId": self.1, "reason": "Permission request ended",
                        }),
                    );
                }
            }
        }
        let _registration = Registration(&self.broker, &req.call_id, order);

        // Emit kernel permission events + FlowChat confirmation & canonical permission events.
        let publish = |name: &str, payload: Value| {
            (self.publisher)(name, payload);
        };
        metadata.emit_requested_events(&publish);

        match rx.await {
            Ok(decision) => decision,
            Err(_) => ApprovalDecision::Deny("permission request channel closed".into()),
        }
    }
}

// ============================================================================
// 4. DaemonUserInputBroker + DaemonUserInputPort (flint_kernel::UserInputPort)
// ============================================================================

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct PendingUserQuestionEntry {
    tool_id: String,
    session_id: String,
    questions: Vec<UserQuestionItem>,
    registered_at_ms: u64,
}

struct PendingUserQuestionWaiter {
    tx: oneshot::Sender<Result<UserQuestionResponse, String>>,
    entry: PendingUserQuestionEntry,
}

/// Interactive broker for `flint_kernel::UserInputPort` (`AskUserQuestionTool`).
#[derive(Clone, Default)]
pub struct DaemonUserInputBroker {
    pending: Arc<DashMap<String, PendingUserQuestionWaiter>>,
    revision: Arc<AtomicU64>,
}

impl DaemonUserInputBroker {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn revision(&self) -> u64 {
        self.revision.load(Ordering::Relaxed)
    }

    fn bump_revision(&self) -> u64 {
        self.revision.fetch_add(1, Ordering::Relaxed) + 1
    }

    pub fn pending_questions(&self, session_id: Option<&str>) -> Vec<Value> {
        let filter_sid = session_id.map(str::trim).filter(|s| !s.is_empty());
        let mut list: Vec<PendingUserQuestionEntry> = self
            .pending
            .iter()
            .filter(|e| match filter_sid {
                Some(sid) => e.value().entry.session_id == sid,
                None => true,
            })
            .map(|e| e.value().entry.clone())
            .collect();
        list.sort_by_key(|q| q.registered_at_ms);
        list.into_iter()
            .filter_map(|q| serde_json::to_value(q).ok())
            .collect()
    }

    pub fn submit_answer(
        &self,
        tool_id: &str,
        answers: HashMap<String, Value>,
        cancelled: bool,
    ) -> bool {
        let Some((_, waiter)) = self.pending.remove(tool_id) else {
            return false;
        };
        self.bump_revision();
        waiter
            .tx
            .send(Ok(UserQuestionResponse { answers, cancelled }))
            .is_ok()
    }

    pub fn cancel_session_pending(&self, session_id: &str) -> usize {
        let ids: Vec<String> = self
            .pending
            .iter()
            .filter(|e| e.value().entry.session_id == session_id)
            .map(|e| e.key().clone())
            .collect();
        let mut count = 0;
        for id in ids {
            if let Some((_, waiter)) = self.pending.remove(&id) {
                self.bump_revision();
                let _ = waiter.tx.send(Ok(UserQuestionResponse {
                    answers: HashMap::new(),
                    cancelled: true,
                }));
                count += 1;
            }
        }
        count
    }
}

/// `flint_kernel::UserInputPort` implementation backed by [`DaemonUserInputBroker`].
pub struct DaemonUserInputPort {
    session_id: String,
    broker: DaemonUserInputBroker,
    publisher: RawEventPublisher,
}

impl DaemonUserInputPort {
    pub fn new(
        session_id: impl Into<String>,
        broker: DaemonUserInputBroker,
        publisher: RawEventPublisher,
    ) -> Self {
        Self {
            session_id: session_id.into(),
            broker,
            publisher,
        }
    }
}

#[async_trait]
impl UserInputPort for DaemonUserInputPort {
    async fn ask_user(&self, req: UserQuestionRequest) -> Result<UserQuestionResponse, String> {
        let (tx, rx) = oneshot::channel();
        let entry = PendingUserQuestionEntry {
            tool_id: req.call_id.clone(),
            session_id: self.session_id.clone(),
            questions: req.questions.clone(),
            registered_at_ms: now_unix_ms(),
        };
        self.broker
            .pending
            .insert(req.call_id.clone(), PendingUserQuestionWaiter { tx, entry });
        self.broker.bump_revision();

        let payload = json!({
            "sessionId": self.session_id,
            "session_id": self.session_id,
            "toolId": req.call_id,
            "tool_id": req.call_id,
            "callId": req.call_id,
            "questions": req.questions,
        });
        (self.publisher)("agentic://user-question-required", payload.clone());
        (self.publisher)("backend-event-toolawaitinguserinput", payload.clone());
        (self.publisher)("flint://kernel-user-question", payload);

        match rx.await {
            Ok(result) => result,
            Err(_) => {
                self.broker.pending.remove(&req.call_id);
                self.broker.bump_revision();
                Err("user question channel closed".to_string())
            }
        }
    }
}

// ============================================================================
// 5. DaemonKernelManager & Wire DTOs
// ============================================================================

/// Maps canonical FlowChat `agentType` / `modeId` strings onto `flint-harness` preset IDs.
pub fn map_agent_type_to_preset(agent_type: &str) -> String {
    let trimmed = agent_type.trim();
    let lower = trimmed.to_ascii_lowercase();

    if let Some(slug) = lower
        .strip_prefix("kernel:")
        .or_else(|| lower.strip_prefix("flint:"))
    {
        let clean = slug.trim();
        return if clean.is_empty() {
            "standard".to_string()
        } else {
            clean.to_string()
        };
    }

    match lower.as_str() {
        "" | "standard" | "claw" | "flint" | "builtin" | "kernel" | "agentic" | "chat" => {
            "standard".to_string()
        }
        "freehand" => "freehand".to_string(),
        "code" | "ptc" => "code".to_string(),
        "verify" => "verify".to_string(),
        "research" => "research".to_string(),
        "creator" => "creator".to_string(),
        _ => lower,
    }
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OpenKernelSessionRequest {
    #[serde(alias = "session_id")]
    pub session_id: String,
    #[serde(default, alias = "workspace_path")]
    pub workspace_path: Option<String>,
    #[serde(default, alias = "workspace_id")]
    pub workspace_id: Option<String>,
    #[serde(default, alias = "remote_connection_id")]
    pub remote_connection_id: Option<String>,
    #[serde(default, alias = "preset_id")]
    pub preset_id: Option<String>,
    #[serde(default, alias = "model_id")]
    pub model_id: Option<String>,
    #[serde(
        default,
        alias = "reasoning_effort",
        alias = "reasoningPreset",
        alias = "reasoning_preset"
    )]
    pub reasoning_effort: Option<String>,
    #[serde(default, alias = "service_tier")]
    pub service_tier: Option<String>,
    #[serde(default, alias = "permission_policy")]
    pub permission_policy: Option<String>,
    #[serde(default, alias = "assistant_id")]
    pub assistant_id: Option<String>,
    #[serde(default, alias = "is_assistant_workspace")]
    pub is_assistant_workspace: Option<bool>,
    #[serde(default, alias = "inject_chief_context")]
    pub inject_chief_context: Option<bool>,
    #[serde(default, alias = "legacy_session_dir")]
    pub legacy_session_dir: Option<String>,
}

#[derive(Default)]
struct KernelAssistantContext {
    id: Option<String>,
    root: Option<String>,
    assistant_kind_hint: Option<bool>,
    chief: bool,
}

impl KernelAssistantContext {
    /// A preset captures its Memory2ExtensionConfig at mount time. Return true
    /// when a live session needs that view remounted, even for the same preset.
    fn assistant_cwd(&self, cwd: &Path) -> bool {
        match self.root.as_deref() {
            Some(root) => self.assistant_kind_hint != Some(false) && cwd.starts_with(root),
            None => self.assistant_kind_hint == Some(true),
        }
    }

    fn apply_memory(&self, cfg: &mut KernelConfig) -> bool {
        let mut changed = false;
        for (key, value) in [
            ("assistant_id", self.id.as_ref()),
            ("assistant_root", self.root.as_ref()),
        ] {
            if let Some(value) = value {
                if cfg.metadata.get(key) != Some(value) {
                    cfg.metadata.insert(key.into(), value.clone());
                    changed = true;
                }
            }
        }
        if self.assistant_cwd(&cfg.workdir) {
            changed |= cfg
                .metadata
                .insert("is_assistant_workspace".into(), "true".into())
                .as_deref()
                != Some("true");
        } else if self.root.is_some() {
            changed |= cfg.metadata.remove("is_assistant_workspace").is_some();
        }
        changed
    }
}

/// The four native execution choices carried through admission, sidebar metadata
/// and cold recovery. Model ids are catalog selectors, not deployment names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct NativeExecutionSelection {
    pub preset: String,
    pub model: Option<String>,
    pub reasoning: Option<String>,
    pub tier: Option<String>,
}

#[derive(Default)]
pub(crate) struct SelectionGuard<'a> {
    pub(crate) require_target: bool,
    pub(crate) model: Option<&'a str>,
    pub(crate) deployment: Option<&'a str>,
}

impl<'a> SelectionGuard<'a> {
    fn from_request(req: &'a Value) -> Self {
        Self {
            require_target: false,
            model: value_str(req, &["expectedModelId", "expected_model_id"]),
            deployment: value_str(req, &["expectedDeploymentId", "expected_deployment_id"]),
        }
    }
}

impl NativeExecutionSelection {
    // Legacy concrete selectors are safe without the new binding. A legacy
    // symbolic selector with no binding must not inherit a former slot's effort.
    fn effort_owner(meta: Option<&crate::sessions::SessionMetadata>) -> Option<&str> {
        let meta = meta?;
        meta.custom_metadata
            .as_ref()
            .and_then(|m| m.get("reasoningModelId"))
            .and_then(Value::as_str)
            .or(Some(meta.model_name.as_str()))
    }

    pub(crate) fn from_metadata(meta: Option<&crate::sessions::SessionMetadata>) -> Self {
        let custom = |camel: &str, snake: &str| {
            let data = meta?.custom_metadata.as_ref()?;
            data.get(camel)
                .or_else(|| data.get(snake))?
                .as_str()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
        };
        Self {
            preset: map_agent_type_to_preset(meta.map_or("standard", |m| &m.agent_type)),
            model: meta
                .map(|m| m.model_name.trim())
                .filter(|s| !s.is_empty())
                .map(str::to_owned),
            reasoning: custom("reasoningPreset", "reasoning_preset"),
            tier: custom("serviceTier", "service_tier"),
        }
    }

    pub(crate) fn open_fields(&self) -> OpenKernelSessionRequest {
        OpenKernelSessionRequest {
            preset_id: Some(self.preset.clone()),
            model_id: self.model.clone(),
            reasoning_effort: self.reasoning.clone(),
            service_tier: self.tier.clone(),
            ..Default::default()
        }
    }

    fn applied(session: &KernelSession) -> Self {
        let cfg = session.config();
        Self {
            preset: session.preset_id().to_owned(),
            model: cfg.metadata.get("catalog_model_id").cloned(),
            reasoning: cfg.reasoning_effort.clone(),
            tier: cfg.service_tier.clone(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct KernelSessionSummary {
    pub session_id: String,
    pub preset_id: String,
    pub model: String,
    pub provider: String,
    pub active_leaf_id: Option<String>,
    pub entry_count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SessionModelSelectionState {
    // Different projects may import the same session ID. A live kernel is
    // keyed by ID, so fail closed instead of installing another owner's values.
    #[serde(skip)]
    owner: Option<PathBuf>,
    model_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reasoning_preset: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    service_tier: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    routing_mode: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct SessionPermissionModeResponse {
    mode: Option<DaemonPermissionMode>,
    turn_mode: Option<DaemonPermissionMode>,
    active_turn_id: Option<String>,
}

pub const MAX_IDLE_CACHED_SESSIONS: usize = 32;
const RECENT_REPLAY_JOURNALS: usize = 16;

/// Producers pin their own stream. Only a small reconnect window is pinned
/// beyond those producers (including independently spawned child sessions).
/// Retiring the whole journal frees its buffers AND its cursor tombstone.
/// A new journal gets a new stream_id, so old cursors cannot alias it.
struct KernelJournalDirectory {
    known: HashMap<String, Weak<SessionEventJournal>>,
    recent: BoundedLruMap<String, Arc<SessionEventJournal>>,
}

impl KernelJournalDirectory {
    fn new() -> Self {
        Self {
            known: HashMap::new(),
            recent: BoundedLruMap::new(RECENT_REPLAY_JOURNALS),
        }
    }

    fn lookup(&self, sid: &str) -> Option<Arc<SessionEventJournal>> {
        self.known.get(sid).and_then(Weak::upgrade)
    }

    fn acquire(&mut self, sid: &str) -> Arc<SessionEventJournal> {
        let journal = self.lookup(sid).unwrap_or_else(|| {
            // Sweep weak keys on cold access, never on token delivery.
            self.known.retain(|_, entry| entry.strong_count() != 0);
            let fresh = Arc::new(SessionEventJournal::new());
            self.known.insert(sid.to_owned(), Arc::downgrade(&fresh));
            fresh
        });
        self.recent.insert(sid.to_owned(), Arc::clone(&journal));
        journal
    }

    fn release_cached(&mut self, sid: &str) {
        self.recent.remove(sid);
        if self.lookup(sid).is_none() {
            self.known.remove(sid);
        }
    }
}

/// Descriptor for a host-injected Super-Agent / orchestration tool exposed inside
/// built-in `flint-kernel` sessions (e.g. `super_agent_*`, `memory_*`, `item_*`,
/// `job_*`, `worker_*`).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OrchestrationToolDef {
    pub name: String,
    pub description: String,
    pub input_schema: Value,
    #[serde(default)]
    pub eager: bool,
    #[serde(default)]
    pub concurrency_safe: bool,
}

struct OrchestrationKernelTool {
    def: OrchestrationToolDef,
    invoker: OrchestrationToolInvoker,
}

#[async_trait]
impl KernelTool for OrchestrationKernelTool {
    fn name(&self) -> &str {
        &self.def.name
    }

    fn description(&self) -> String {
        self.def.description.clone()
    }

    fn input_schema(&self) -> Value {
        self.def.input_schema.clone()
    }

    fn exposure(&self) -> ToolExposure {
        if self.def.eager {
            ToolExposure::Eager
        } else {
            ToolExposure::Deferred
        }
    }

    fn concurrency_safe(&self, _input: &Value) -> bool {
        self.def.concurrency_safe
    }

    fn permission_intents(&self, input: &Value, _ctx: &ToolCtx) -> Vec<PermissionIntent> {
        flint_harness::extensions::Memory2Extension::mutation_intent(&self.def.name, input)
            .into_iter().collect()
    }

    async fn execute(
        &self,
        input: Value,
        ctx: &ToolCtx,
        _on_update: ToolUpdateSink,
    ) -> Result<ToolOutput, ToolError> {
        let workdir = Some(ctx.config.workdir.clone());
        let val = (self.invoker)(self.def.name.clone(), input, workdir)
            .await
            .map_err(ToolError::Execution)?;
        let content_for_llm = match &val {
            Value::String(text) => text.clone(),
            other => serde_json::to_string_pretty(other).unwrap_or_else(|_| other.to_string()),
        };
        Ok(ToolOutput {
            content_for_llm,
            structured_result: Some(val),
            ..Default::default()
        })
    }
}

/// Scoped kernel extension injecting live Chief-of-Staff orchestration context
/// (available L1 assistants, active missions/workers summary, and Chief rules)
/// into built-in `flint-kernel` sessions belonging to a Chief / Super-Agent workspace.
struct DaemonChiefContextExtension {
    prompt_fragment: String,
}

#[async_trait]
impl KernelExtension for DaemonChiefContextExtension {
    fn id(&self) -> &str {
        "flint-daemon-chief-context"
    }

    async fn on_mount(&self, ctx: &ExtensionMountCtx<'_>) -> Result<(), String> {
        if !self.prompt_fragment.trim().is_empty() {
            ctx.append_system_prompt(self.prompt_fragment.clone());
        }
        Ok(())
    }
}

/// Host-agnostic daemon manager owning live `flint-kernel` sessions, `HarnessRegistry`,
/// `DaemonModelCatalog`, and interactive permission/question brokers.
pub struct DaemonKernelManager {
    base_dir: PathBuf,
    sessions_root: PathBuf,
    cold_open: [Mutex<()>; 32],
    #[allow(dead_code)]
    config_store: Arc<ConfigStore>,
    workspace_store: Arc<WorkspaceStore>,
    session_store: Arc<SessionStore>,
    catalog: Arc<DaemonModelCatalog>,
    registry: Arc<HarnessRegistry>,
    sessions: DashMap<String, Arc<Mutex<KernelSession>>>,
    queues: DashMap<String, DualInputQueue>,
    bridges: DashMap<String, Arc<DaemonEventBridge>>,
    session_model_selections: DashMap<String, SessionModelSelectionState>,
    session_mode_selections: DashMap<String, String>,
    session_last_used: DashMap<String, u64>,
    access_seq: AtomicU64,
    permission_broker: DaemonPermissionBroker,
    user_input_broker: DaemonUserInputBroker,
    event_journals: Arc<StdMutex<KernelJournalDirectory>>,
    event_bus: Arc<StdMutex<Option<DaemonEventBus>>>,
    token_usage_store: Arc<std::sync::OnceLock<Arc<AiToolsStore>>>,
    extensions_store: StdMutex<Option<Arc<crate::extensions::ExtensionsStore>>>,
    acp_bridge: StdMutex<Option<Arc<crate::acp_bridge::DaemonAcpBridge>>>,
    checkpoint_service: StdMutex<Arc<TurnCheckpointService>>,
    orchestration_hook: StdMutex<Option<(Vec<OrchestrationToolDef>, OrchestrationToolInvoker)>>,
    prompt_suggestion_hook: StdMutex<Option<PromptSuggestionHook>>,
    mcp_tool_scope: ScopeId,
    orchestration_tool_scope: ScopeId,
    chief_context_scope: ScopeId,
}

fn kernel_child_link_payload(info: &flint_harness::extensions::SubagentLinkInfo) -> Value {
    json!({
        "sessionId": info.child_session_id,
        "parentSessionId": info.parent_session_id,
        "parentDialogTurnId": info.parent_turn_id,
        "parentToolCallId": info.parent_tool_call_id,
        "agentType": info.agent_type,
        "modelId": info.model_id,
        "backgroundTaskId": info.background_task_id,
        // Existing consumers used these aliases; FlowChat requires the canonical fields above.
        "childSessionId": info.child_session_id,
        "parentTurnId": info.parent_turn_id,
        "toolCallId": info.parent_tool_call_id,
    })
}

fn kernel_child_bridge(
    link: &flint_harness::extensions::SubagentLinkInfo,
    prompt: &str,
    publisher: RawEventPublisher,
    journal: Arc<SessionEventJournal>,
) -> DaemonEventBridge {
    let bridge =
        DaemonEventBridge::with_publisher_and_journal(&link.child_session_id, publisher, journal)
            .with_subagent_parent(SubagentParentInfo {
                tool_call_id: link.parent_tool_call_id.clone(),
                session_id: link.parent_session_id.clone(),
                dialog_turn_id: link.parent_turn_id.clone(),
            });
    bridge.set_next_turn_metadata(TurnStartMetadata {
        user_input: prompt.to_owned(),
        // Also travels through the replay journal and UI turn persistence,
        // even when a subscriber missed the initial link event.
        user_message_metadata: Some(json!({ "sessionRelationship": link.relationship() })),
        ..Default::default()
    });
    bridge
}

impl DaemonKernelManager {
    pub fn new(
        base_dir: PathBuf,
        config_store: Arc<ConfigStore>,
        workspace_store: Arc<WorkspaceStore>,
        session_store: Arc<SessionStore>,
    ) -> Self {
        let sessions_root = base_dir.join("kernel_sessions");
        let _ = session_store.kernel_sessions_root.set(sessions_root.clone());
        let checkpoint_service = Arc::new(TurnCheckpointService::new(
            base_dir.join("turn_checkpoints"),
        ));
        let catalog = Arc::new(DaemonModelCatalog::new(Arc::clone(&config_store)));
        let event_journals = Arc::new(StdMutex::new(KernelJournalDirectory::new()));
        let event_bus: Arc<StdMutex<Option<DaemonEventBus>>> = Arc::new(StdMutex::new(None));
        let token_usage_store = Arc::new(std::sync::OnceLock::new());
        let child_store = Arc::clone(&token_usage_store);
        let sink_bus = Arc::clone(&event_bus);
        let sink_journals = Arc::clone(&event_journals);
        let child_sink_factory: flint_harness::extensions::ChildEventSinkFactory =
            Arc::new(move |link, prompt| {
                let maybe_bus = sink_bus
                    .lock()
                    .ok()
                    .and_then(|guard| guard.clone());
                if let Some(bus) = maybe_bus {
                    let usage_bus = bus.clone();
                    let publisher: RawEventPublisher = Arc::new(move |name, payload| {
                        bus.emit(name, payload);
                    });
                    let journal = sink_journals.lock().unwrap_or_else(|e| e.into_inner())
                        .acquire(&link.child_session_id);
                    Arc::new(kernel_child_bridge(link, prompt, publisher, journal)
                        .with_usage_store(child_store.get(), usage_bus))
                } else {
                    Arc::new(flint_kernel::NoopEventSink)
                }
            });
        let link_bus = Arc::clone(&event_bus);
        let on_session_linked: flint_harness::extensions::SubagentLinkCallback =
            Arc::new(move |info| {
                if let Some(bus) = link_bus.lock().ok().and_then(|guard| guard.clone()) {
                    bus.emit(
                        "agentic://subagent-session-linked",
                        kernel_child_link_payload(&info),
                    );
                }
            });
        let registry = Arc::new(HarnessRegistry::with_standard_options(
            StandardPresetOptions {
                model_catalog: Some(catalog.clone()),
                spark_manager: None,
                mcp_invoker: None,
                inject_chief_context: false,
                max_subagent_concurrency: 4,
                subagent_child_event_sink_factory: Some(child_sink_factory),
                subagent_on_session_linked: Some(on_session_linked),
            },
        ));
        Self {
            base_dir,
            cold_open: std::array::from_fn(|_| Mutex::new(())),
            sessions_root,
            config_store,
            workspace_store,
            session_store,
            catalog,
            registry,
            sessions: DashMap::new(),
            queues: DashMap::new(),
            bridges: DashMap::new(),
            session_model_selections: DashMap::new(),
            session_mode_selections: DashMap::new(),
            session_last_used: DashMap::new(),
            access_seq: AtomicU64::new(1),
            permission_broker: DaemonPermissionBroker::new(),
            user_input_broker: DaemonUserInputBroker::new(),
            event_journals,
            event_bus,
            token_usage_store,
            extensions_store: StdMutex::new(None),
            acp_bridge: StdMutex::new(None),
            checkpoint_service: StdMutex::new(checkpoint_service),
            orchestration_hook: StdMutex::new(None),
            prompt_suggestion_hook: StdMutex::new(None),
            mcp_tool_scope: ScopeId::new(),
            orchestration_tool_scope: ScopeId::new(),
            chief_context_scope: ScopeId::new(),
        }
    }

    pub fn attach_token_usage_store(&self, store: Arc<AiToolsStore>) {
        self.token_usage_store.get_or_init(|| store);
    }

    pub fn attach_event_bus(&self, events: DaemonEventBus) {
        if let Ok(mut slot) = self.event_bus.lock() {
            *slot = Some(events);
        }
    }

    pub fn checkpoint_service(&self) -> Arc<TurnCheckpointService> {
        self.checkpoint_service
            .lock()
            .map(|guard| Arc::clone(&guard))
            .unwrap_or_else(|poisoned| Arc::clone(&poisoned.into_inner()))
    }

    pub fn attach_checkpoint_service(&self, service: Arc<TurnCheckpointService>) {
        if let Ok(mut slot) = self.checkpoint_service.lock() {
            *slot = service;
        }
    }

    /// Attaches a pluggable Super-Agent / orchestration tool invoker exposing
    /// `super_agent_*` / `memory_*` / `item_*` / `job_*` / `worker_*` tools to
    /// built-in `flint-kernel` sessions.
    pub fn attach_orchestration_invoker(
        &self,
        tool_defs: Vec<OrchestrationToolDef>,
        invoker: OrchestrationToolInvoker,
    ) {
        if let Ok(mut slot) = self.orchestration_hook.lock() {
            *slot = Some((tool_defs, invoker));
        }
    }

    pub fn has_orchestration_invoker(&self) -> bool {
        self.orchestration_hook
            .lock()
            .ok()
            .is_some_and(|slot| slot.is_some())
    }

    pub fn attach_prompt_suggestion_hook(&self, hook: PromptSuggestionHook) {
        if let Ok(mut slot) = self.prompt_suggestion_hook.lock() {
            *slot = Some(hook);
        }
    }

    fn sync_orchestration_tools_into_session(
        hook: &Option<(Vec<OrchestrationToolDef>, OrchestrationToolInvoker)>,
        scope: ScopeId,
        session: &mut KernelSession,
    ) {
        session.tools().unregister_scope(scope);
        let Some((defs, invoker)) = hook.as_ref() else {
            return;
        };
        for def in defs {
            if session.preset_id() == "research"
                && flint_harness::extensions::Memory2Extension::canonical_tool(&def.name).is_some()
            {
                continue;
            }
            if def.name.trim().is_empty() {
                continue;
            }
            session.tools().register(
                scope,
                Arc::new(OrchestrationKernelTool {
                    def: def.clone(),
                    invoker: Arc::clone(invoker),
                }),
            );
        }
    }

    /// Builds live L2 Chief-of-Staff system context (available L1 assistants, active
    /// missions/workers summary, and Chief rules) for Chief / Super-Agent workspaces.
    pub async fn build_chief_system_context(&self) -> Option<String> {
        let mut sections: Vec<String> = Vec::new();

        // 1. Live Super-Agent ledger snapshot (prefer daemon `base_dir`, fallback to product store).
        let db_path = self.base_dir.join("flint_super_agent.db");
        let ledger_prompt = tokio::task::spawn_blocking(move || {
            let store = if db_path.is_file() {
                Some(flint_super_agent::SuperAgentStore::at(&db_path))
            } else {
                None
            }
            .or_else(|| flint_super_agent::SuperAgentStore::product().ok())?;

            let profiles = store.list_assistant_profiles().ok()?;
            let pool_stats = store.global_pool_stats().ok()?;
            let active_missions = store.list_missions(false).ok()?;
            let pending_approvals = store
                .list_approvals(Some(flint_super_agent::ApprovalStatus::Pending))
                .ok()?;
            let active_alerts = store
                .list_alerts(Some(flint_super_agent::ProactiveAlertStatus::Active))
                .ok()?;
            let rendered = flint_super_agent::build_chief_orchestration_prompt(
                &profiles,
                &pool_stats,
                &active_missions,
                &pending_approvals,
                &active_alerts,
            );
            let trimmed = rendered.trim();
            if trimmed.is_empty() {
                None
            } else {
                Some(rendered)
            }
        })
        .await
        .ok()
        .flatten();
        if let Some(prompt) = ledger_prompt {
            sections.push(prompt);
        }

        // 2. Registered L1 assistant roster from `WorkspaceStore`.
        let assistants = self.workspace_store.get_assistant_workspaces().await;
        let l1_lines: Vec<String> = assistants
            .iter()
            .filter(|ws| {
                !ws.tags
                    .iter()
                    .any(|t| t.eq_ignore_ascii_case(flint_super_agent::DEFAULT_CHIEF_ID))
                    && !ws
                        .assistant_id
                        .as_deref()
                        .is_some_and(|a| a.eq_ignore_ascii_case(flint_super_agent::DEFAULT_CHIEF_ID))
            })
            .map(|ws| {
                let id = ws.assistant_id.as_deref().unwrap_or(&ws.id);
                let desc = ws
                    .description
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .unwrap_or("General assistant workspace");
                format!("- `{}` ({id}): {desc}", ws.name)
            })
            .collect();
        if !l1_lines.is_empty() {
            sections.push(format!(
                "### Available L1 Assistants\n{}",
                l1_lines.join("\n")
            ));
        }

        // 3. Core Chief-of-Staff delegation rules.
        sections.push(
            "### Chief-of-Staff Orchestration Rules\n\
             - You are operating in the Chief-of-Staff (L2) workspace. Coordinate work across L1 assistants rather than duplicating specialist effort.\n\
             - Check prior assistant sessions (`super_agent_list_sessions`) before delegating so ongoing threads can be continued when relevant.\n\
             - Use `super_agent_dispatch` for direct delegation, `super_agent_propose_workflow` for multi-step plans needing visual review, and `super_agent_overview` to inspect active missions, workers, and pending approvals."
                .to_string(),
        );

        Some(sections.join("\n\n"))
    }

    /// Emits `agentic://subagent-session-linked` linking a spawned child subagent session
    /// with its parent session and tool call.
    pub fn emit_subagent_session_linked(
        &self,
        events: &DaemonEventBus,
        parent_session_id: &str,
        child_session_id: &str,
        tool_call_id: Option<&str>,
        agent_type: &str,
    ) {
        let parent_dialog_turn_id = self
            .active_turn_id(parent_session_id)
            .unwrap_or_default();
        let subagent_dialog_turn_id = format!("subturn_{child_session_id}");
        let parent_tool_call_id = tool_call_id.unwrap_or("").to_string();
        let agent_type_opt = {
            let trimmed = agent_type.trim();
            (!trimmed.is_empty()).then(|| trimmed.to_string())
        };
        events.emit(
            "agentic://subagent-session-linked",
            json!({
                "sessionId": child_session_id,
                "subagentDialogTurnId": subagent_dialog_turn_id,
                "parentSessionId": parent_session_id,
                "parentDialogTurnId": parent_dialog_turn_id,
                "parentToolCallId": parent_tool_call_id,
                "agentType": agent_type_opt,
                "modelId": Value::Null,
                "focusedReviewDisplayLabel": Value::Null,
                "continuationPolicy": Value::Null,
            }),
        );
    }

    /// Builds a child [`DaemonEventBridge`] bound to a parent session/tool call, emits
    /// `agentic://subagent-session-linked`, and tags all child events with `subagentParentInfo`.
    pub fn build_child_event_bridge(
        &self,
        events: DaemonEventBus,
        parent_session_id: &str,
        child_session_id: &str,
        tool_call_id: Option<&str>,
        agent_type: &str,
    ) -> Arc<DaemonEventBridge> {
        let parent_dialog_turn_id = self
            .active_turn_id(parent_session_id)
            .unwrap_or_default();
        self.emit_subagent_session_linked(
            &events,
            parent_session_id,
            child_session_id,
            tool_call_id,
            agent_type,
        );
        let usage_bus = events.clone();
        let publisher: RawEventPublisher = Arc::new(move |name, payload| {
            events.emit(name, payload);
        });
        let parent_info = SubagentParentInfo {
            tool_call_id: tool_call_id.unwrap_or("").to_string(),
            session_id: parent_session_id.to_string(),
            dialog_turn_id: parent_dialog_turn_id,
        };
        Arc::new(
            DaemonEventBridge::with_publisher_and_journal(
                child_session_id,
                publisher,
                self.journal_for_session(child_session_id),
            )
            .with_subagent_parent(parent_info)
            .with_usage_store(self.token_usage_store.get(), usage_bus),
        )
    }

    /// Builds an [`EventSinkPort`] for a spawned child subagent session (ready to plug
    /// directly into `SubagentExtension`'s child event sink factory).
    pub fn build_child_event_sink(
        &self,
        events: DaemonEventBus,
        parent_session_id: &str,
        child_session_id: &str,
        tool_call_id: Option<&str>,
        agent_type: &str,
    ) -> Arc<dyn EventSinkPort> {
        self.build_child_event_bridge(
            events,
            parent_session_id,
            child_session_id,
            tool_call_id,
            agent_type,
        )
    }

    /// Emits `agentic://session-model-fallback-applied` when a requested/saved model is
    /// unavailable and the kernel falls back to another configured model.
    pub fn emit_session_model_fallback_applied(
        &self,
        events: &DaemonEventBus,
        session_id: &str,
        previous_model_id: &str,
        new_model_id: &str,
        reason: &str,
    ) {
        events.emit(
            "agentic://session-model-fallback-applied",
            json!({
                "sessionId": session_id,
                "previousModelId": previous_model_id,
                "newModelId": new_model_id,
                "reason": reason,
            }),
        );
    }

    /// Emits `agentic://session-reasoning-preset-auto-cleared` when a session's reasoning
    /// preset is cleared because the resolved model does not support it.
    pub fn emit_session_reasoning_preset_auto_cleared(
        &self,
        events: &DaemonEventBus,
        session_id: &str,
        previous_preset_id: &str,
        reason: &str,
    ) {
        events.emit(
            "agentic://session-reasoning-preset-auto-cleared",
            json!({
                "sessionId": session_id,
                "previousPresetId": previous_preset_id,
                "reason": reason,
            }),
        );
    }

    /// Emits `agentic://prompt-suggestion` (carrying `sourceTurnId`, never `turnId`)
    /// when a post-turn follow-up prompt suggestion is produced.
    pub fn emit_prompt_suggestion(
        &self,
        events: &DaemonEventBus,
        session_id: &str,
        source_turn_id: &str,
        suggestion: &str,
    ) {
        let trimmed = suggestion.trim();
        if trimmed.is_empty() {
            return;
        }
        events.emit(
            "agentic://prompt-suggestion",
            json!({
                "sessionId": session_id,
                "sourceTurnId": source_turn_id,
                "suggestion": trimmed,
            }),
        );
    }

    /// Evicts a cached in-memory `KernelSession` (without deleting persisted history or
    /// emitting `SessionDeleted`) so the next access reloads cleanly from disk (e.g. after
    /// turn rewind truncation).
    pub async fn evict_cached_session(&self, session_id: &str) -> bool {
        let sid = session_id.trim();
        if sid.is_empty() {
            return false;
        }
        let existing = self.sessions.remove(sid).map(|(_, sess)| sess);
        if let Some(sess) = existing.as_ref() {
            // Wait for any in-flight short lock to settle cleanly before dropping.
            let _guard = sess.lock().await;
        }
        let removed_queue = self.queues.remove(sid).is_some();
        let removed_bridge = self.bridges.remove(sid).is_some();
        let removed_lru = self.session_last_used.remove(sid).is_some();
        let removed = existing.is_some() || removed_queue || removed_bridge || removed_lru;
        drop(existing);
        self.release_cached_journal(sid);
        removed
    }

    fn journal_for_session(&self, sid: &str) -> Arc<SessionEventJournal> {
        self.event_journals.lock().unwrap_or_else(|e| e.into_inner()).acquire(sid)
    }

    fn release_cached_journal(&self, sid: &str) {
        self.event_journals.lock().unwrap_or_else(|e| e.into_inner()).release_cached(sid);
    }

    pub fn session_event_snapshot(
        &self,
        session_id: &str,
    ) -> openbitfun_agent_runtime::session_event_journal::SessionEventProjectionSnapshot {
        self.journal_for_session(session_id).snapshot(session_id)
    }

    pub fn session_events_since(
        &self,
        session_id: &str,
        stream_id: &str,
        cursor: u64,
    ) -> openbitfun_agent_runtime::session_event_journal::SessionEventBackfill {
        let journal = self.event_journals.lock().unwrap_or_else(|e| e.into_inner()).lookup(session_id);
        journal.map_or(SessionEventBackfill::SnapshotRequired, |j| {
            j.events_since(session_id, stream_id, cursor)
        })
    }

    pub fn attach_extensions_store(&self, extensions: Arc<crate::extensions::ExtensionsStore>) {
        if let Ok(mut slot) = self.extensions_store.lock() {
            *slot = Some(extensions);
        }
    }

    pub fn attach_acp_bridge(&self, bridge: Arc<crate::acp_bridge::DaemonAcpBridge>) {
        if let Ok(mut slot) = self.acp_bridge.lock() {
            *slot = Some(bridge);
        }
    }

    fn sync_acp_session_permission_mode(
        &self,
        session_id: &str,
        mode: Option<DaemonPermissionMode>,
    ) {
        let maybe_bridge = self.acp_bridge.lock().ok().and_then(|slot| slot.clone());
        if let Some(bridge) = maybe_bridge {
            bridge.set_session_permission_mode(
                session_id,
                crate::acp_bridge::map_daemon_permission_mode_to_acp(mode),
            );
        }
    }

    async fn read_persisted_session_permission_mode(
        &self,
        session_id: &str,
        workspace_id: Option<&str>,
        workspace_path: Option<&str>,
        remote_connection_id: Option<&str>,
        remote_ssh_host: Option<&str>,
    ) -> Option<DaemonPermissionMode> {
        let state_path = self
            .session_store
            .resolve_session_state_json_path(
                session_id,
                workspace_id,
                workspace_path,
                remote_connection_id,
                remote_ssh_host,
            )
            .await?;
        let raw = tokio::fs::read_to_string(&state_path).await.ok()?;
        let value: Value = serde_json::from_str(&raw).ok()?;
        let raw_mode = value.pointer("/config/permission_mode")?.as_str()?;
        DaemonPermissionMode::parse(raw_mode)
    }

    async fn persist_session_permission_mode(
        &self,
        session_id: &str,
        workspace_id: Option<&str>,
        workspace_path: Option<&str>,
        remote_connection_id: Option<&str>,
        remote_ssh_host: Option<&str>,
        mode: Option<DaemonPermissionMode>,
    ) -> Result<(), String> {
        let Some(state_path) = self
            .session_store
            .resolve_session_state_json_path(
                session_id,
                workspace_id,
                workspace_path,
                remote_connection_id,
                remote_ssh_host,
            )
            .await
        else {
            return Ok(());
        };

        let mut root = match tokio::fs::read_to_string(&state_path).await {
            Ok(raw) => serde_json::from_str::<Value>(&raw)
                .unwrap_or_else(|_| json!({ "schema_version": 1, "config": {} })),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                if mode.is_none() {
                    return Ok(());
                }
                json!({ "schema_version": 1, "config": {} })
            }
            Err(err) => {
                return Err(format!(
                    "Failed to read session state for permission mode update: {err}"
                ));
            }
        };

        if !root.is_object() {
            root = json!({ "schema_version": 1, "config": {} });
        }
        let root_obj = root.as_object_mut().expect("root is object");
        let config_entry = root_obj
            .entry("config".to_string())
            .or_insert_with(|| json!({}));
        if !config_entry.is_object() {
            *config_entry = json!({});
        }
        let config_obj = config_entry.as_object_mut().expect("config is object");
        match mode {
            Some(value) => {
                config_obj.insert("permission_mode".to_string(), json!(value.as_str()));
            }
            None => {
                config_obj.remove("permission_mode");
            }
        }

        if let Some(parent) = state_path.parent() {
            tokio::fs::create_dir_all(parent)
                .await
                .map_err(|err| format!("Failed to create session state dir: {err}"))?;
        }
        let encoded = serde_json::to_vec_pretty(&root)
            .map_err(|err| format!("Failed to encode session state: {err}"))?;
        let tmp_path = state_path.with_extension(format!("json.tmp.{}", uuid::Uuid::new_v4()));
        tokio::fs::write(&tmp_path, encoded)
            .await
            .map_err(|err| format!("Failed to write temp session state: {err}"))?;
        if let Err(err) = tokio::fs::rename(&tmp_path, &state_path).await {
            let _ = tokio::fs::remove_file(&tmp_path).await;
            return Err(format!("Failed to commit session state: {err}"));
        }
        Ok(())
    }

    async fn default_permission_policy_from_config(&self) -> Option<BashPermissionPolicy> {
        let root = self.config_store.get_all().await;
        let preset = root
            .pointer("/tool_permissions/policy/preset")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())?;
        match preset.to_ascii_lowercase().as_str() {
            "full_access" | "full-access" | "allow" | "auto_allow" | "auto-allow" => {
                Some(BashPermissionPolicy::AutoApprove)
            }
            "auto_approve" | "auto-approve" | "auto" | "smart" => Some(BashPermissionPolicy::Smart),
            "ask" | "always_ask" | "always-ask" => Some(BashPermissionPolicy::AlwaysAsk),
            _ => None,
        }
    }

    async fn sync_mcp_tools_into_session(
        extensions: &Option<Arc<crate::extensions::ExtensionsStore>>,
        scope: ScopeId,
        session: &mut KernelSession,
    ) {
        session.tools().unregister_scope(scope);
        let Some(ext) = extensions.as_ref() else {
            return;
        };
        let tools = ext.collect_kernel_tools().await;
        for tool in tools {
            if session.preset_id() == "research"
                && flint_harness::extensions::Memory2Extension::canonical_tool(tool.name()).is_some()
            {
                continue;
            }
            session.tools().register(scope, tool);
        }
    }

    pub fn sessions_root(&self) -> &Path {
        &self.sessions_root
    }

    pub fn catalog(&self) -> &DaemonModelCatalog {
        self.catalog.as_ref()
    }

    pub fn permission_broker(&self) -> &DaemonPermissionBroker {
        &self.permission_broker
    }

    pub fn user_input_broker(&self) -> &DaemonUserInputBroker {
        &self.user_input_broker
    }

    pub fn has_session(&self, session_id: &str) -> bool {
        self.sessions.contains_key(session_id)
    }

    fn touch_session(&self, session_id: &str) {
        let seq = self.access_seq.fetch_add(1, Ordering::Relaxed);
        self.session_last_used.insert(session_id.to_string(), seq);
    }

    fn has_busy_side_state(&self, session_id: &str) -> bool {
        let queued = self.queues.get(session_id).is_some_and(|q| {
            q.pending_steering_count() > 0 || q.pending_follow_up_count() > 0
        });
        // Match the broker list APIs: trim the filter, and treat an empty filter as "all".
        // Queue and bridge lookups still use the original session key.
        let filter = session_id.trim();
        let matches = |sid: &str| filter.is_empty() || sid == filter;
        queued
            || self.bridges.get(session_id).is_some_and(|bridge| bridge.is_turn_active())
            || self.permission_broker.pending.iter().any(|entry| matches(&entry.metadata.session_id))
            || self.user_input_broker.pending.iter().any(|entry| matches(&entry.entry.session_id))
    }

    pub fn is_session_busy(&self, session_id: &str) -> bool {
        // Track busy state via explicit active/pending turn state and side queues rather than
        // `sess.try_lock().is_err()`. `TurnCompleted` is emitted while `KernelSession`'s mutex
        // is still unwinding, so probing `try_lock()` would race with `ensure_queue_drain_watcher`
        // and strand queued follow-up turns.
        self.has_busy_side_state(session_id)
    }

    /// Closes and evicts all in-memory state for `session_id` (cancelling any active turn
    /// or pending interaction prompts). Returns `true` if any state existed.
    pub fn close_session(&self, session_id: &str) -> bool {
        let sid = session_id.trim();
        if sid.is_empty() {
            return false;
        }
        if let Some(q) = self.queues.get(sid) {
            q.cancel();
        }
        self.permission_broker.clear_active_turn_mode(sid, None);
        self.permission_broker
            .cancel_session_pending(sid, "session closed");
        self.user_input_broker.cancel_session_pending(sid);

        let removed_session = self.sessions.remove(sid).is_some();
        let removed_queue = self.queues.remove(sid).is_some();
        {
            // Detach even a late producer from the deleted stream.
            let mut journals = self.event_journals.lock().unwrap_or_else(|e| e.into_inner());
            journals.recent.remove(sid);
            journals.known.remove(sid);
        }
        let removed_bridge = self.bridges.remove(sid).is_some();
        let removed_model = self.session_model_selections.remove(sid).is_some();
        let removed_mode = self.session_mode_selections.remove(sid).is_some();
        let removed_lru = self.session_last_used.remove(sid).is_some();
        removed_session
            || removed_queue
            || removed_bridge
            || removed_model
            || removed_mode
            || removed_lru
    }

    /// Closes all live in-memory kernel sessions (used on daemon shutdown).
    pub fn shutdown_all(&self) {
        let ids: Vec<String> = self
            .sessions
            .iter()
            .map(|entry| entry.key().clone())
            .collect();
        for sid in ids {
            self.close_session(&sid);
        }
    }

    /// Evicts oldest non-busy sessions until at most `max_idle` idle sessions remain cached.
    pub fn evict_idle_sessions_to_cap(
        &self,
        max_idle: usize,
        keep_session_id: Option<&str>,
    ) -> usize {
        if self.sessions.len() <= max_idle {
            return 0;
        }
        let mut idle_candidates: Vec<(u64, String)> = self
            .sessions
            .iter()
            .filter_map(|entry| {
                let sid = entry.key();
                if keep_session_id.is_some_and(|keep| keep == sid) {
                    return None;
                }
                if Arc::strong_count(entry.value()) > 1 || entry.value().try_lock().is_err() || self.has_busy_side_state(sid) {
                    return None;
                }
                let last_used = self
                    .session_last_used
                    .get(sid)
                    .map(|v| *v.value())
                    .unwrap_or(0);
                Some((last_used, sid.clone()))
            })
            .collect();

        let keep_is_idle = keep_session_id
            .is_some_and(|keep| self.sessions.contains_key(keep) && !self.is_session_busy(keep));
        let total_idle = idle_candidates.len() + usize::from(keep_is_idle);
        if total_idle <= max_idle {
            return 0;
        }

        idle_candidates.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        let excess = total_idle - max_idle;
        let mut evicted = 0usize;
        for (_, sid) in idle_candidates.into_iter().take(excess) {
            let removed = self
                .sessions
                .remove_if(&sid, |_, sess| {
                    Arc::strong_count(sess) == 1 && sess.try_lock().is_ok() && !self.has_busy_side_state(&sid)
                })
                .is_some();
            if removed {
                self.queues.remove(&sid);
                self.bridges.remove(&sid);
                self.session_model_selections.remove(&sid);
                self.session_mode_selections.remove(&sid);
                self.session_last_used.remove(&sid);
                self.release_cached_journal(&sid);
                evicted += 1;
            }
        }
        evicted
    }

    /// An admitted turn can still be waiting behind another executor. The
    /// display-oriented active_turn_id() reports only one of those IDs.
    ///
    /// Linearize the final rename with native admission/start (including all
    /// pending IDs). Keep serialization and file sync outside this section.
    pub(crate) fn while_history_turn_inactive<T>(
        &self,
        sid: &str,
        tid: &str,
        action: impl FnOnce() -> T,
    ) -> Option<T> {
        let busy = self.is_session_busy(sid);
        // An independently spawned child can share the same journal with
        // a subsequently opened top-level bridge. Exclude only the reconnect
        // cache and that exact bridge's reference; any other holder may be a
        // producer that has not published its first event. Reserve the
        // directory through the rename, not through parsing or file sync.
        let commit = |registered: Option<&Arc<SessionEventJournal>>| {
            let journals = self.event_journals.try_lock().ok()?;
            if let Some(journal) = journals.known.get(sid) {
                let cache_ref = usize::from(journals.recent.contains_key(sid));
                let bridge_ref =
                    usize::from(registered.is_some_and(|j| Arc::as_ptr(j) == journal.as_ptr()));
                if journal.strong_count() > cache_ref + bridge_ref {
                    return None;
                }
            }
            Some(action())
        };
        match self.bridges.try_entry(sid.to_owned())? {
            dashmap::mapref::entry::Entry::Occupied(bridge) => {
                let st = bridge.get().state.try_lock().ok()?;
                if st.active_turn_id == tid
                    || st
                        .pending_turns
                        .iter()
                        .any(|p| p.id.as_deref().is_none_or(|id| id == tid))
                    || ((busy || st.turn_started_at.is_some())
                        && st.active_turn_id.is_empty()
                        && st.pending_turns.is_empty())
                {
                    return None;
                }
                commit(bridge.get().journal.as_ref())
            }
            dashmap::mapref::entry::Entry::Vacant(_slot) if !busy => commit(None),
            _ => None,
        }
    }

    pub fn active_turn_id(&self, session_id: &str) -> Option<String> {
        if !self.is_session_busy(session_id) {
            return None;
        }
        self.bridges
            .get(session_id)
            .and_then(|bridge| bridge.active_turn_id())
    }

    pub fn prepare_turn_context(&self, session_id: &str, meta: TurnStartMetadata) {
        if let Some(bridge) = self.bridges.get(session_id) {
            bridge.set_next_turn_metadata(meta);
        }
    }

    pub fn list_presets(&self) -> Vec<HarnessPresetInfo> {
        self.registry.list()
    }

    pub fn list_presets_for_workspace(
        &self,
        workspace_path: Option<&str>,
    ) -> Vec<HarnessPresetInfo> {
        let ws = workspace_path
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(Path::new);
        self.registry.list_for_workspace(ws)
    }

    async fn resolve_workspace_assistant_context(
        &self,
        req: &OpenKernelSessionRequest,
        workspace_id: Option<&str>,
        cwd: &Path,
        launch_root: Option<&Path>,
    ) -> Result<KernelAssistantContext, String> {
        let mut ws = match workspace_id {
            Some(id) => self.workspace_store.find_workspace_any(id).await,
            None => None,
        };
        if ws.is_none() {
            ws = self
                .workspace_store
                .find_workspace_by_path(&cwd.to_string_lossy())
                .await;
        }
        let owner = ws.as_ref().filter(|w| w.workspace_kind == "assistant");
        let id = req
            .assistant_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| {
                ws.as_ref()?
                    .assistant_id
                    .as_deref()
                    .filter(|s| !s.is_empty())
            })
            .or_else(|| owner.map(|w| w.id.as_str()));
        let root = match (launch_root, id) {
            (Some(path), _) => Some(path.to_owned()),
            (None, Some(id)) => {
                let assistant =
                    match owner.filter(|w| w.id == id || w.assistant_id.as_deref() == Some(id)) {
                        Some(w) => w.clone(),
                        None => self
                            .workspace_store
                            .find_assistant_workspace(id)
                            .await
                            .ok_or_else(|| format!("Unknown assistant workspace: {id}"))?,
                    };
                Some(PathBuf::from(assistant.root_path))
            }
            _ => None,
        };
        if let Some(path) = &root {
            if !path.is_absolute() {
                return Err("Assistant root must be an absolute path".into());
            }
            if !tokio::fs::metadata(path).await.is_ok_and(|m| m.is_dir()) {
                return Err("Assistant workspace is unavailable".into());
            }
        }
        let chief = req.inject_chief_context.unwrap_or_else(|| {
            owner.is_some_and(|w| {
                w.tags
                    .iter()
                    .any(|tag| tag.eq_ignore_ascii_case(flint_super_agent::DEFAULT_CHIEF_ID))
                    || w.assistant_id.as_deref().is_some_and(|id| {
                        id.eq_ignore_ascii_case(flint_super_agent::DEFAULT_CHIEF_ID)
                    })
            })
        });
        Ok(KernelAssistantContext {
            id: id.map(str::to_owned),
            root: root.map(|p| p.to_string_lossy().into_owned()),
            assistant_kind_hint: req.is_assistant_workspace,
            chief,
        })
    }

    // Resolve once, before creating a local port or reusing a cached one. A
    // missing connectionId on cold restore is not evidence of local ownership.
    async fn local_execution_root(
        &self,
        req: &OpenKernelSessionRequest,
    ) -> Result<(PathBuf, Option<String>, bool), String> {
        if req.remote_connection_id.is_some() {
            return Err(NATIVE_SSH_UNBOUND.into());
        }

        let meta = self
            .session_store
            .load_session_metadata(
                crate::sessions::SessionScope {
                    workspace_id: req.workspace_id.clone(),
                    workspace_path: req.workspace_path.clone(),
                    ..Default::default()
                },
                &req.session_id,
            )
            .await?;
        let meta = meta.as_ref();
        if meta.is_some_and(|m| m.remote_connection_id.is_some() || m.remote_ssh_host.is_some()) {
            return Err(NATIVE_SSH_UNBOUND.into());
        }
        let id = req
            .workspace_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let requested_path = req
            .workspace_path
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let mut ws = match id {
            Some(id) => self.workspace_store.find_workspace_any(id).await,
            None => None,
        };
        if requested_path.is_none() && ws.is_none() {
            ws = self.workspace_store.get_active().await;
        }
        // Keep the local resolution order: bound worktree, explicit path,
        // workspace id, active workspace, and finally the kernel session directory.
        let path = requested_path.or_else(|| ws.as_ref().map(|w| w.root_path.as_str()));
        let path_owner = match path {
            Some(p) if ws.as_ref().is_none_or(|w| w.root_path != p) => {
                self.workspace_store.find_workspace_by_path(p).await
            }
            _ => None,
        };
        if id.is_some_and(|id| id.starts_with("remote-ws-"))
            || meta
                .and_then(|m| m.workspace_id.as_deref())
                .is_some_and(|id| id.starts_with("remote-ws-"))
            || ws
                .iter()
                .chain(path_owner.iter())
                .any(crate::workspace::WorkspaceInfoDto::has_remote_identity)
        {
            return Err(NATIVE_SSH_UNBOUND.into());
        }
        let bound_root = meta
            .and_then(|m| {
                m.extra
                    .get("executionTarget")
                    .or_else(|| m.custom_metadata.as_ref()?.get("executionTarget"))
            })
            .and_then(|v| value_str(v, &["rootPath", "root_path"]));
        // Both SSH catalogs can contain records absent from the main catalog.
        // They can veto a local port but cannot authorize a remote transport.
        #[derive(Deserialize, Default)]
        #[serde(rename_all = "camelCase")]
        struct Registrations {
            #[serde(default)]
            remote_workspaces: HashMap<String, Value>,
            #[serde(default)]
            entries: Vec<Value>,
            active: Option<Value>,
        }
        fn posix_parts(path: &str) -> Option<Vec<&str>> {
            if !path.starts_with('/') {
                return None;
            }
            let mut parts = Vec::new();
            for part in path.split('/') {
                match part {
                    "" | "." => (),
                    ".." => {
                        parts.pop();
                    }
                    p => parts.push(p),
                }
            }
            Some(parts)
        }
        let id = id.or_else(|| ws.as_ref().map(|w| w.id.as_str()));
        let matches = |key: Option<&str>, row: &Value| {
            if [id, meta.and_then(|m| m.workspace_id.as_deref())]
                .into_iter()
                .flatten()
                .any(|i| key == Some(i) || value_str(row, &["workspaceId", "id"]) == Some(i))
            {
                return true;
            }
            let Some(root) = value_str(row, &["remotePath", "rootPath"]).and_then(posix_parts)
            else {
                return false;
            };
            [
                path,
                bound_root,
                meta.and_then(|m| m.workspace_path.as_deref()),
            ]
            .into_iter()
            .flatten()
            .any(|candidate| {
                // Explicit local id + matching root disambiguates the same POSIX spelling.
                let owned_local = ws.as_ref().is_some_and(|w| {
                    req.workspace_id.as_deref() == Some(&w.id) && candidate == w.root_path
                });
                !owned_local && posix_parts(candidate).is_some_and(|p| p.starts_with(&root))
            })
        };
        if id.is_some() || path.is_some() || bound_root.is_some() || meta.is_some() {
            for name in ["workspace_ext_state.json", "remote_workspaces.json"] {
                let bytes = match tokio::fs::read(self.base_dir.join(name)).await {
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                    res => res.map_err(|e| {
                        format!("Cannot verify SSH workspace ownership in {name}: {e}")
                    })?,
                };
                let records: Registrations = serde_json::from_slice(&bytes)
                    .map_err(|e| format!("Cannot verify SSH workspace ownership in {name}: {e}"))?;
                if records
                    .remote_workspaces
                    .iter()
                    .any(|(key, row)| matches(Some(key), row))
                    || records
                        .active
                        .iter()
                        .chain(&records.entries)
                        .any(|row| matches(None, row))
                {
                    return Err(NATIVE_SSH_UNBOUND.into());
                }
            }
        }
        // Only probe a bound worktree locally once remote ownership is ruled out.
        let root = bound_root.map(Path::new).filter(|p| p.is_dir()).map(Path::to_owned)
            .or_else(|| path.map(PathBuf::from))
            .unwrap_or_else(|| self.sessions_root.join(req.session_id.trim()));
        let owner = req.workspace_id.as_deref().filter(|s| !s.trim().is_empty())
            .or_else(|| meta.and_then(|m| m.workspace_id.as_deref()))
            .or_else(|| path_owner.as_ref().or(ws.as_ref()).map(|w| w.id.as_str()));
        Ok((root, owner.map(str::to_owned), meta.is_some_and(|m| m.is_subagent())))
    }

    fn checked_native_cache(
        &self,
        sid: &str,
        owner: Option<&Path>,
    ) -> Result<Option<SessionModelSelectionState>, String> {
        let cached = self
            .session_model_selections
            .get(sid)
            .map(|s| s.value().clone());
        if let Some((previous, requested)) =
            cached.as_ref().and_then(|s| s.owner.as_deref()).zip(owner)
        {
            if previous != requested {
                return Err("Session is active under a different workspace".into());
            }
        }
        Ok(cached)
    }

    fn cache_applied_selection(
        &self,
        sid: &str,
        owner: Option<PathBuf>,
        id: String,
        cfg: &KernelConfig,
    ) {
        let mut entry = self
            .session_model_selections
            .entry(sid.to_owned())
            .or_insert_with(|| SessionModelSelectionState {
                owner: None,
                model_id: id.clone(),
                reasoning_preset: None,
                service_tier: None,
                routing_mode: None,
            });
        if owner.is_some() {
            entry.owner = owner;
        }
        entry.model_id = id;
        entry.reasoning_preset.clone_from(&cfg.reasoning_effort);
        entry.service_tier.clone_from(&cfg.service_tier);
    }

    async fn checked_session_effort(
        &self,
        sid: &str,
        model: Option<&str>,
        effort: Option<String>,
        events: &DaemonEventBus,
    ) -> Option<String> {
        let id = effort?;
        let Some(model) = model else { return Some(id) };
        let applied = self
            .catalog
            .reasoning_preset_support(model)
            .await
            .canonical(&id);
        if applied.is_none() {
            self.emit_session_reasoning_preset_auto_cleared(
                events,
                sid,
                &id,
                &format!("Reasoning preset `{id}` is not supported by model `{model}`"),
            );
        }
        applied
    }

    /// Resolves `requested_model` directly from `DaemonModelCatalog`, falling back to
    /// the configured default model when the requested model is missing/disabled.
    /// Returns `(resolved, Some(previous_model_id))` when a fallback occurred.
    async fn resolve_model_with_fallback(
        &self,
        requested_model: &str,
    ) -> Result<(ResolvedModelConfig, Option<String>), String> {
        let trimmed = requested_model.trim();
        if let Some(resolved) = self.catalog.resolve_model(trimmed).await {
            return Ok((resolved, None));
        }
        if let Some(default_id) = self.catalog.default_model_id().await {
            if let Some(fallback) = self.catalog.resolve_model(&default_id).await {
                return Ok((fallback, Some(trimmed.to_string())));
            }
        }
        Err(format!("unable to resolve configured model `{trimmed}`"))
    }

    pub async fn open_session(
        &self,
        req: OpenKernelSessionRequest,
        events: DaemonEventBus,
    ) -> Result<KernelSessionSummary, String> {
        self.open_session_inner(req, events, false, None)
            .await
            .map(|(summary, _)| summary)
    }

    pub(crate) async fn open_delegated_session(
        &self,
        req: OpenKernelSessionRequest,
        events: DaemonEventBus,
        assistant_root: Option<&Path>,
    ) -> Result<NativeExecutionSelection, String> {
        self.open_session_inner(req, events, false, assistant_root)
            .await
            .map(|(_, applied)| applied)
    }

    async fn open_session_inner(
        &self,
        mut req: OpenKernelSessionRequest,
        events: DaemonEventBus,
        for_compaction: bool,
        launch_root: Option<&Path>,
    ) -> Result<(KernelSessionSummary, NativeExecutionSelection), String> {
        let session_id = req.session_id.trim().to_string();
        validate_session_id(&session_id)?;

        let has_binding = req.workspace_id.is_some()
            || req.workspace_path.is_some()
            || req.assistant_id.is_some()
            || launch_root.is_some();
        if !self.has_session(&session_id)
            && req.workspace_id.is_none()
            && req.workspace_path.is_none()
        {
            if let Some(id) = &req.assistant_id {
                req.workspace_id = self
                    .workspace_store
                    .find_assistant_workspace(id)
                    .await
                    .map(|ws| ws.id);
            }
        }
        let (workspace_dir, workspace_id, stored_subagent) =
            self.local_execution_root(&req).await?;
        let assistant = self
            .resolve_workspace_assistant_context(
                &req,
                workspace_id.as_deref(),
                &workspace_dir,
                launch_root,
            )
            .await?;

        let preset_id = req
            .preset_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(map_agent_type_to_preset)
            .or_else(|| {
                self.session_mode_selections
                    .get(&session_id)
                    .map(|e| e.value().clone())
            })
            .unwrap_or_else(|| "standard".to_string());

        let requested_reasoning = req
            .reasoning_effort
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let requested_service_tier = req
            .service_tier
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string);

        // Two cold requests must not create independent in-memory writers for one JSONL.
        let cold_guard = if !self.has_session(&session_id) {
            Some(self.selection_gate(&session_id).lock().await)
        } else {
            None
        };
        let (owner, metadata) = self
            .session_store
            .native_selection_record(
                crate::sessions::SessionScope {
                    workspace_id: req.workspace_id.clone(),
                    workspace_path: req.workspace_path.clone(),
                    remote_connection_id: req.remote_connection_id.clone(),
                    ..Default::default()
                },
                &session_id,
            )
            .await?;
        let cached = self.checked_native_cache(&session_id, owner.as_deref())?;
        let saved = NativeExecutionSelection::from_metadata(metadata.as_ref());
        let saved_slot = saved.model.as_deref().filter(|id| {
            matches!(
                id.to_ascii_lowercase().as_str(),
                "primary" | "fast" | "default" | "auto" | "economy"
            )
        });
        // Idempotent open: if already live in memory, optionally hot-swap preset, model, reasoning, or service_tier.
        if let Some(existing) = self.sessions.get(&session_id).map(|e| Arc::clone(e.value())) {
            drop(cold_guard);
            if for_compaction {
                let guard = existing.try_lock().map_err(|_| "Session is busy; cannot compact during another operation")?;
                return Ok((summarize(&session_id, &guard), NativeExecutionSelection::applied(&guard)));
            }
            self.touch_session(&session_id);
            let mut guard = existing.lock().await;
            if let Some(id) = &workspace_id {
                guard.config_mut().metadata.insert("workspace_id".into(), id.clone());
            }
            let memory_changed = has_binding && assistant.apply_memory(guard.config_mut());
            if stored_subagent {
                guard.config_mut().metadata.insert("is_subagent".into(), "true".into());
            }
            if memory_changed || guard.preset_id() != preset_id {
                self.registry.apply_to_session(&mut guard, &preset_id).await?;
            }
            let mut model_key = guard.config().metadata.get("catalog_model_id").cloned();
            let mut effort = guard.config().reasoning_effort.clone();
            if let Some(model_id) = req
                .model_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .or(saved_slot)
            {
                let (resolved, fell_back_from) = self.resolve_model_with_fallback(model_id).await?;
                let id = resolved.id.clone();
                if model_key.as_ref() != Some(&id) || fell_back_from.is_some() {
                    effort = None;
                }
                guard.switch_model(resolved.provider, resolved.model_name.clone());
                resolved.apply_to(guard.config_mut());
                if let Some(prev) = fell_back_from {
                    self.emit_session_model_fallback_applied(
                        &events,
                        &session_id,
                        &prev,
                        &id,
                        &format!(
                            "Configured model `{prev}` is unavailable; fell back to `{id}`"
                        ),
                    );
                }
                model_key = Some(id);
            }
            let effort = requested_reasoning.or(effort);
            let applied = self
                .checked_session_effort(&session_id, model_key.as_deref(), effort, &events)
                .await;
            guard.config_mut().reasoning_effort = applied;
            if let Some(tier) = requested_service_tier {
                guard.config_mut().service_tier = Some(tier);
            }
            if let Some(id) = model_key {
                self.cache_applied_selection(&session_id, owner, id, guard.config());
            }
            let attached_orch = self.orchestration_hook.lock().ok().and_then(|g| g.clone());
            Self::sync_orchestration_tools_into_session(
                &attached_orch,
                self.orchestration_tool_scope,
                &mut guard,
            );
            let prefs = self.config_store.get_path(Some("ai.compaction")).await.ok();
            guard.apply_desktop_compaction(prefs.as_ref(), None)?;
            return Ok((summarize(&session_id, &guard), NativeExecutionSelection::applied(&guard)));
        }

        // A cached Auto (None) is authoritative. Never pair a disk override with
        // the credentials or capabilities of a different deployment.
        let prior_deployment = cached
            .as_ref()
            .map(|s| s.model_id.as_str())
            .or_else(|| NativeExecutionSelection::effort_owner(metadata.as_ref()));
        let prior_effort = cached
            .as_ref()
            .map(|s| s.reasoning_preset.clone())
            .unwrap_or(saved.reasoning);
        let explicit_model = req
            .model_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .or(saved.model)
            .or_else(|| cached.as_ref().map(|s| s.model_id.clone()));

        let mut cfg = KernelConfig {
            workdir: workspace_dir.clone(),
            ..KernelConfig::default()
        };

        let mut resolved_model_id: Option<String> = None;
        if let Some(model_ref) = explicit_model {
            let (resolved, fell_back_from) = self.resolve_model_with_fallback(&model_ref).await?;
            let resolved_id = resolved.id.clone();
            resolved.apply_to(&mut cfg);
            resolved_model_id = Some(resolved_id.clone());
            if let Some(prev) = fell_back_from {
                self.emit_session_model_fallback_applied(
                    &events,
                    &session_id,
                    &prev,
                    &resolved_id,
                    &format!(
                        "Configured model `{prev}` is unavailable; fell back to `{resolved_id}`"
                    ),
                );
            }
        } else if let Some(default_id) = self.catalog.default_model_id().await {
            if let Some(resolved) = self.catalog.resolve_model(&default_id).await {
                resolved_model_id = Some(resolved.id.clone());
                resolved.apply_to(&mut cfg);
            }
        }

        let same_model = prior_deployment == resolved_model_id.as_deref();
        let effort = requested_reasoning.or(if same_model { prior_effort } else { None });
        cfg.reasoning_effort = self
            .checked_session_effort(&session_id, resolved_model_id.as_deref(), effort, &events)
            .await;
        cfg.service_tier = requested_service_tier
            .or_else(|| cached.and_then(|s| s.service_tier))
            .or(saved.tier);
        if let Some(id) = resolved_model_id {
            self.cache_applied_selection(&session_id, owner, id, &cfg);
        }

        if let Some(policy_str) = req.permission_policy.as_deref() {
            if let Some(parsed) = BashPermissionPolicy::parse(policy_str) {
                cfg.permission_policy = parsed;
            }
            if let Some(mode) = DaemonPermissionMode::parse(policy_str) {
                self.permission_broker
                    .set_session_mode(&session_id, Some(mode));
            }
        } else if let Some(default_policy) = self.default_permission_policy_from_config().await {
            cfg.permission_policy = default_policy;
        }
        let effective_inject_chief = assistant.chief;
        assistant.apply_memory(&mut cfg);

        if let Some(id) = workspace_id {
            cfg.metadata.insert("workspace_id".into(), id);
        }
        if stored_subagent {
            cfg.metadata.insert("is_subagent".into(), "true".into());
        }
        if effective_inject_chief {
            cfg.metadata
                .insert("inject_chief_context".into(), "true".into());
        }

        let usage_bus = events.clone();
        let publisher: RawEventPublisher = Arc::new(move |name, payload| {
            events.emit(name, payload);
        });
        let events_bridge = Arc::new(DaemonEventBridge::with_publisher_and_journal(
            &session_id,
            Arc::clone(&publisher),
            self.journal_for_session(&session_id),
        ).with_history_store(&self.session_store).with_usage_store(self.token_usage_store.get(), usage_bus));
        let event_sink: Arc<dyn EventSinkPort> = events_bridge.clone();
        let mut perm_port = DaemonPermissionPort::new(
            &session_id,
            self.permission_broker.clone(),
            Arc::clone(&publisher),
        )
        .with_event_bridge(Arc::clone(&events_bridge));
        if let Some(ws_id) = req
            .workspace_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            perm_port = perm_port.with_project_id(ws_id);
        }
        let permissions: Arc<dyn PermissionPort> = Arc::new(perm_port);
        let user_input: Arc<dyn UserInputPort> = Arc::new(DaemonUserInputPort::new(
            &session_id,
            self.user_input_broker.clone(),
            publisher,
        ));
        let workspace = Arc::new(LocalWorkspacePort::new(&workspace_dir));
        let checkpoints: Arc<dyn CheckpointPort> = Arc::new(
            DaemonCheckpointPort::with_workspace_store(
                self.checkpoint_service(),
                Arc::clone(&self.workspace_store),
                req.workspace_id.clone(),
                workspace_dir.clone(),
                false, // local_execution_root has ruled out SSH ownership
            ),
        );

        let ports = HostPorts {
            workspace,
            permissions,
            user_input: Some(user_input),
            checkpoints,
            events: event_sink,
        };

        let session_dir = self.sessions_root.join(&session_id);
        let workspace_hint = workspace_dir.to_string_lossy().into_owned();

        // One-shot non-destructive lazy import if continuing a legacy session.
        let legacy_dir = match req
            .legacy_session_dir
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(dir) => Some(PathBuf::from(dir)),
            None => self
                .session_store
                .resolve_storage_directory(
                    req.workspace_id.as_deref(),
                    Some(&workspace_hint),
                    Some(&session_id),
                )
                .await
                .ok(),
        };
        let mut auto_allowed = true;
        if let Some(legacy_path) = legacy_dir {
            for (name, state) in [("metadata.json", false), ("state.json", true)] {
                if let Ok(bytes) = tokio::fs::read(legacy_path.join(name)).await {
                    let doc: Value = serde_json::from_slice(&bytes).map_err(|e| format!("Invalid session {name}: {e}"))?;
                    let config = if state { doc.get("config").unwrap_or(&Value::Null) } else { &doc };
                    auto_allowed &= flint_kernel::compaction::session_allows_automatic(config);
                }
            }
            let target_jsonl = session_dir.join("session.jsonl");
            if !target_jsonl.exists() && legacy_path.join("turns").is_dir() {
                let _ = lazy_import_legacy_session_into_tree(
                    &legacy_path,
                    &target_jsonl,
                    &workspace_hint,
                    &preset_id,
                    cfg.provider,
                );
            }
        }

        let mut session = KernelSession::open_with_session_id(
            &session_dir,
            Some(&session_id),
            &preset_id,
            "",
            cfg,
            ports,
        )
        .map_err(|e| format!("failed to open kernel session: {e}"))?;

        self.registry
            .apply_to_session(&mut session, &preset_id)
            .await?;

        let prefs = self.config_store.get_path(Some("ai.compaction")).await.ok();
        session.apply_desktop_compaction(prefs.as_ref(), Some(auto_allowed))?;

        let attached_extensions = self
            .extensions_store
            .lock()
            .ok()
            .and_then(|g| g.clone());
        Self::sync_mcp_tools_into_session(&attached_extensions, self.mcp_tool_scope, &mut session)
            .await;

        let attached_orch = self.orchestration_hook.lock().ok().and_then(|g| g.clone());
        Self::sync_orchestration_tools_into_session(
            &attached_orch,
            self.orchestration_tool_scope,
            &mut session,
        );

        if effective_inject_chief {
            if let Some(chief_prompt) = self.build_chief_system_context().await {
                let _ = session
                    .extensions()
                    .unmount_scope(self.chief_context_scope, session.tools())
                    .await;
                let _ = session
                    .extensions()
                    .mount(
                        self.chief_context_scope,
                        Arc::new(DaemonChiefContextExtension {
                            prompt_fragment: chief_prompt,
                        }),
                        session.tools(),
                        session.session_id(),
                        &session.session_dir().to_path_buf(),
                        session.config(),
                        session.ports(),
                    )
                    .await;
            }
        }

        let summary = (summarize(&session_id, &session), NativeExecutionSelection::applied(&session));
        let queue = session.queue();
        let _ = events_bridge.execution_queue.set(queue.clone());
        self.queues.insert(session_id.clone(), queue);
        self.bridges.insert(session_id.clone(), events_bridge);
        self.sessions
            .insert(session_id.clone(), Arc::new(Mutex::new(session)));
        self.touch_session(&session_id);
        self.evict_idle_sessions_to_cap(MAX_IDLE_CACHED_SESSIONS, Some(&session_id));
        Ok(summary)
    }

    pub fn submit_turn(
        &self,
        session_id: &str,
        user_text: String,
        images: Vec<Value>,
    ) -> Result<(), String> {
        self.submit_turn_with_id(session_id, None, user_text, images)
    }

    pub fn submit_turn_with_id(
        &self,
        session_id: &str,
        turn_id: Option<String>,
        user_text: String,
        images: Vec<Value>,
    ) -> Result<(), String> {
        let sess = self
            .sessions
            .get(session_id)
            .map(|e| Arc::clone(e.value()))
            .ok_or_else(|| format!("kernel session `{session_id}` is not open"))?;
        let queue = self
            .queues
            .get(session_id)
            .map(|e| e.value().clone())
            .ok_or_else(|| format!("kernel session `{session_id}` queue is missing"))?;
        let bridge = self
            .bridges
            .get(session_id)
            .map(|e| Arc::clone(e.value()));
        self.touch_session(session_id);

        // Capture cancel epoch & arm pending turn tracking synchronously BEFORE `tokio::spawn`
        // so:
        // 1. Concurrent queue submits immediately see `is_session_busy() == true` (no double-start).
        // 2. Clicking Stop while waiting on `sess.lock()` or MCP tool sync is never swallowed.
        let turn_id = Some(turn_id.filter(|id| !id.trim().is_empty())
            .unwrap_or_else(|| format!("turn_{}", uuid::Uuid::new_v4().simple())));
        let submitted_cancel_epoch = queue.cancel_epoch();
        let pending_guard = bridge
            .as_ref()
            .map(|b| b.begin_pending_turn(turn_id.as_deref()));

        let broker = self.permission_broker.clone();
        let sid = session_id.to_string();
        let attached_extensions = self
            .extensions_store
            .lock()
            .ok()
            .and_then(|g| g.clone());
        let mcp_scope = self.mcp_tool_scope;
        let attached_orch = self.orchestration_hook.lock().ok().and_then(|g| g.clone());
        let orch_scope = self.orchestration_tool_scope;
        let suggestion_hook = self
            .prompt_suggestion_hook
            .lock()
            .ok()
            .and_then(|g| g.clone());
        let configs = Arc::clone(&self.config_store);
        tokio::spawn(async move {
            let pending_guard = pending_guard;
            let mut guard = sess.lock().await;
            if queue.cancel_epoch() != submitted_cancel_epoch {
                let _ = queue.drain_steering();
                broker.clear_active_turn_mode(&sid, turn_id.as_deref());
                drop(guard);
                drop(pending_guard);
                if let (Some(b), Some(tid)) = (bridge.as_ref(), turn_id.as_deref()) {
                    b.emit_cancelled_before_start(tid);
                }
                return;
            }
            Self::sync_mcp_tools_into_session(&attached_extensions, mcp_scope, &mut guard).await;
            Self::sync_orchestration_tools_into_session(&attached_orch, orch_scope, &mut guard);
            let prefs = configs.get_path(Some("ai.compaction")).await.ok();
            if let Err(error) = guard.apply_desktop_compaction(prefs.as_ref(), None) {
                guard.config_mut().compaction.enabled = false;
                log::warn!("{error}; automatic compaction disabled");
            }
            let outcome = guard
                .submit_turn_with_id_and_cancel_epoch(
                    turn_id.clone(),
                    user_text,
                    images,
                    submitted_cancel_epoch,
                )
                .await;
            broker.clear_active_turn_mode(&sid, turn_id.as_deref());
            drop(guard);
            drop(pending_guard);

            if let (Some(hook), Some(b), flint_kernel::KernelTurnOutcome::Completed(summary)) =
                (suggestion_hook, bridge, outcome)
            {
                let source_turn_id = turn_id.unwrap_or_default();
                if !summary.trim().is_empty() && !source_turn_id.trim().is_empty() {
                    let sid_for_sug = sid.clone();
                    tokio::spawn(async move {
                        if let Some(suggestion) =
                            hook(sid_for_sug.clone(), source_turn_id.clone(), summary).await
                        {
                            let trimmed = suggestion.trim();
                            if !trimmed.is_empty() {
                                b.emit_raw_event(
                                    "agentic://prompt-suggestion",
                                    json!({
                                        "sessionId": sid_for_sug,
                                        "sourceTurnId": source_turn_id,
                                        "suggestion": trimmed,
                                    }),
                                );
                            }
                        }
                    });
                }
            }
        });
        Ok(())
    }

    pub fn steer_turn(
        &self,
        session_id: &str,
        text: String,
        images: Vec<Value>,
    ) -> Result<String, String> {
        let q = self
            .queues
            .get(session_id)
            .ok_or_else(|| format!("kernel session `{session_id}` is not open"))?;
        self.touch_session(session_id);
        Ok(q.push_steering(text, images))
    }

    /// Atomically submit a mid-turn steering directive only while the active turn is still
    /// accepting steering. Returns `Ok(None)` if the turn is already closing or idle.
    pub fn try_steer_turn(
        &self,
        session_id: &str,
        text: String,
        images: Vec<Value>,
    ) -> Result<Option<String>, String> {
        let q = self
            .queues
            .get(session_id)
            .ok_or_else(|| format!("kernel session `{session_id}` is not open"))?;
        self.touch_session(session_id);
        Ok(q.try_push_steering(text, images))
    }

    pub fn queue_follow_up(
        &self,
        session_id: &str,
        text: String,
        images: Vec<Value>,
    ) -> Result<String, String> {
        let q = self
            .queues
            .get(session_id)
            .ok_or_else(|| format!("kernel session `{session_id}` is not open"))?;
        self.touch_session(session_id);
        Ok(q.push_follow_up(text, images))
    }

    pub fn cancel_turn(&self, session_id: &str) -> Result<(), String> {
        let q = self
            .queues
            .get(session_id)
            .ok_or_else(|| format!("kernel session `{session_id}` is not open"))?;
        q.cancel();
        self.permission_broker
            .clear_active_turn_mode(session_id, None);
        self.permission_broker
            .cancel_session_pending(session_id, "cancelled by user");
        self.user_input_broker.cancel_session_pending(session_id);
        Ok(())
    }

    pub fn compact_session(
        &self,
        session_id: &str,
        turn_id: Option<String>,
    ) -> Result<(String, bool), String> {
        let sess = self
            .sessions
            .get(session_id)
            .map(|e| Arc::clone(e.value()))
            .ok_or_else(|| format!("kernel session `{session_id}` is not open"))?;
        self.touch_session(session_id);
        let accepted_turn_id = turn_id
            .filter(|id| !id.trim().is_empty())
            .unwrap_or_else(|| format!("compact_{}", uuid::Uuid::new_v4().simple()));
        if self.active_turn_id(session_id).as_deref() == Some(accepted_turn_id.as_str()) {
            return Ok((accepted_turn_id, false));
        }
        if self.is_session_busy(session_id) {
            return Err("Session is busy; cannot compact during another operation".into());
        }
        let mut guard = sess.try_lock_owned().map_err(|_| "Session is busy; cannot compact during another operation")?;
        if guard.tree().active_branch().iter().any(|e| e.turn_id.as_deref() == Some(&accepted_turn_id)
            && matches!(e.kind, flint_kernel::SessionEntryKind::Compaction { .. })) {
            return Ok((accepted_turn_id, true));
        }
        let epoch = guard.queue().cancel_epoch();
        let task_turn_id = accepted_turn_id.clone();
        let pending = self.bridges.get(session_id).map(|b| b.begin_pending_turn(Some(&task_turn_id)));
        let configs = Arc::clone(&self.config_store);
        tokio::spawn(async move {
            let _pending = pending;
            let prefs = configs.get_path(Some("ai.compaction")).await.ok();
            if let Err(e) = guard.apply_desktop_compaction(prefs.as_ref(), None) { log::warn!("{e}"); }
            // The kernel always publishes terminal events (including a no-op or rejection).
            let _ = guard.compact_with_epoch(task_turn_id, "manual", epoch).await;
        });
        Ok((accepted_turn_id, false))
    }

    pub async fn switch_preset(
        &self,
        session_id: &str,
        preset_id: &str,
    ) -> Result<KernelSessionSummary, String> {
        let normalized = map_agent_type_to_preset(preset_id);
        self.session_mode_selections
            .insert(session_id.to_string(), normalized.clone());

        let sess = self
            .sessions
            .get(session_id)
            .map(|e| Arc::clone(e.value()))
            .ok_or_else(|| format!("kernel session `{session_id}` is not open"))?;
        let mut guard = sess.lock().await;
        self.registry
            .apply_to_session(&mut guard, &normalized)
            .await?;
        let attached_orch = self.orchestration_hook.lock().ok().and_then(|g| g.clone());
        Self::sync_orchestration_tools_into_session(
            &attached_orch,
            self.orchestration_tool_scope,
            &mut guard,
        );
        Ok(summarize(session_id, &guard))
    }

    pub async fn switch_model(
        &self,
        session_id: &str,
        model_id: &str,
    ) -> Result<KernelSessionSummary, String> {
        self.switch_model_with_events(session_id, model_id, None)
            .await
    }

    pub async fn switch_model_with_events(
        &self,
        session_id: &str,
        model_id: &str,
        events: Option<&DaemonEventBus>,
    ) -> Result<KernelSessionSummary, String> {
        let (resolved, fell_back_from) = self.resolve_model_with_fallback(model_id).await?;
        let sess = self
            .sessions
            .get(session_id)
            .map(|e| Arc::clone(e.value()))
            .ok_or_else(|| format!("kernel session `{session_id}` is not open"))?;
        let mut guard = sess.lock().await;
        let prev_reasoning = guard.config().reasoning_effort.clone().or_else(|| {
            self.session_model_selections
                .get(session_id)
                .and_then(|s| s.value().reasoning_preset.clone())
        });
        let resolved_id = resolved.id.clone();
        let provider = resolved.provider;
        let model_name = resolved.model_name.clone();
        resolved.apply_to(guard.config_mut());

        let support = self.catalog.reasoning_preset_support(&resolved_id).await;
        if let Some(prev_preset) = prev_reasoning {
            if !support.supports(&prev_preset) {
                guard.config_mut().reasoning_effort = None;
                if let Some(mut sel) = self.session_model_selections.get_mut(session_id) {
                    sel.reasoning_preset = None;
                }
                if let Some(bus) = events {
                    self.emit_session_reasoning_preset_auto_cleared(
                        bus,
                        session_id,
                        &prev_preset,
                        &format!(
                            "Reasoning preset `{prev_preset}` is not supported by model `{resolved_id}`"
                        ),
                    );
                }
            } else if guard.config().reasoning_effort.is_none() {
                guard.config_mut().reasoning_effort = Some(prev_preset);
            }
        }

        if let (Some(prev_model), Some(bus)) = (fell_back_from, events) {
            self.emit_session_model_fallback_applied(
                bus,
                session_id,
                &prev_model,
                &resolved_id,
                &format!(
                    "Configured model `{prev_model}` is unavailable; fell back to `{resolved_id}`"
                ),
            );
        }

        guard.switch_model(provider, model_name);
        Ok(summarize(session_id, &guard))
    }

    pub async fn get_tree(&self, session_id: &str) -> Result<Vec<TreeNodeSummary>, String> {
        if let Some(sess) = self.sessions.get(session_id).map(|e| Arc::clone(e.value())) {
            self.touch_session(session_id);
            let guard = sess.lock().await;
            return Ok(guard.tree().tree_summary());
        }
        let tree_path = self.sessions_root.join(session_id).join("session.jsonl");
        let summary: Option<Vec<TreeNodeSummary>> = tokio::task::spawn_blocking(move || {
            if tree_path.is_file() {
                let tree = SessionTree::load(&tree_path)
                    .map_err(|e| format!("failed to load session tree: {e}"))?;
                Ok::<Option<Vec<TreeNodeSummary>>, String>(Some(tree.tree_summary()))
            } else {
                Ok(None)
            }
        })
        .await
        .map_err(|e| format!("failed to load session tree task: {e}"))??;
        summary.ok_or_else(|| format!("kernel session `{session_id}` is not open"))
    }

    pub async fn switch_branch(
        &self,
        session_id: &str,
        target_entry_id: &str,
        branch_summary: Option<String>,
    ) -> Result<KernelSessionSummary, String> {
        self.switch_branch_with_events(session_id, target_entry_id, branch_summary, None)
            .await
    }

    /// Switches the active `SessionTree` branch for `session_id`, transparently
    /// rehydrating cold/evicted sessions from `<sessions_root>/<session_id>/session.jsonl`,
    /// persisting branch metadata to disk, and emitting `agentic://session-history-changed`
    /// + `agentic://session-state-changed` so the frontend immediately syncs.
    pub async fn switch_branch_with_events(
        &self,
        session_id: &str,
        target_entry_id: &str,
        branch_summary: Option<String>,
        events: Option<DaemonEventBus>,
    ) -> Result<KernelSessionSummary, String> {
        let sid = session_id.trim();
        validate_session_id(sid)?;
        if self.is_session_busy(sid) {
            return Err("Cannot switch branch while session is busy".to_string());
        }

        // Rehydrate cold/evicted session from persisted `session.jsonl` if not in RAM cache.
        let mut was_cold = false;
        let sess = if let Some(live) = self.sessions.get(sid).map(|e| Arc::clone(e.value())) {
            live
        } else {
            was_cold = true;
            let tree_path = self.sessions_root.join(sid).join("session.jsonl");
            let hydrated_meta = tokio::task::spawn_blocking(move || {
                if !tree_path.is_file() {
                    return Ok::<Option<(Option<String>, Option<String>, Option<String>)>, String>(
                        None,
                    );
                }
                let tree = SessionTree::load(&tree_path)
                    .map_err(|e| format!("failed to load session tree: {e}"))?;
                let mut workspace_hint: Option<String> = None;
                let mut preset_id: Option<String> = None;
                let mut model_id: Option<String> = None;
                for node in tree.active_branch() {
                    match &node.kind {
                        SessionEntryKind::SessionHeader {
                            workspace_hint: ws,
                            preset_id: header_preset,
                            ..
                        } => {
                            if !ws.trim().is_empty() {
                                workspace_hint = Some(ws.clone());
                            }
                            if !header_preset.trim().is_empty() {
                                preset_id = Some(header_preset.clone());
                            }
                        }
                        SessionEntryKind::ModeSwitch { to_preset, .. } => {
                            if !to_preset.trim().is_empty() {
                                preset_id = Some(to_preset.clone());
                            }
                        }
                        SessionEntryKind::ModelSwitch { model_id: mid, .. } => {
                            if !mid.trim().is_empty() {
                                model_id = Some(mid.clone());
                            }
                        }
                        _ => {}
                    }
                }
                Ok(Some((workspace_hint, preset_id, model_id)))
            })
            .await
            .map_err(|e| format!("failed to load session tree task: {e}"))??;

            let Some((workspace_hint, preset_id, disk_model)) = hydrated_meta else {
                return Err(format!("kernel session `{sid}` is not open"));
            };

            let resolvable_model = match disk_model {
                Some(ref mid) if self.catalog.resolve_model(mid).await.is_some() => Some(mid.clone()),
                _ => None,
            };
            let open_bus = events.clone().unwrap_or_else(|| DaemonEventBus::new(16));
            self.open_session(
                OpenKernelSessionRequest {
                    session_id: sid.to_string(),
                    workspace_path: workspace_hint,
                    workspace_id: None,
                    remote_connection_id: None,
                    preset_id,
                    model_id: resolvable_model,
                    reasoning_effort: None,
                    service_tier: None,
                    permission_policy: None,
                    assistant_id: None,
                    is_assistant_workspace: None,
                    inject_chief_context: None,
                    legacy_session_dir: None,
                },
                open_bus,
            )
            .await?;

            self.sessions
                .get(sid)
                .map(|e| Arc::clone(e.value()))
                .ok_or_else(|| format!("failed to rehydrate kernel session `{sid}`"))?
        };

        self.touch_session(sid);
        let summary = {
            let mut guard = sess.lock().await;
            guard
                .switch_branch(target_entry_id, branch_summary)
                .await
                .map_err(|e| e.to_string())?;
            summarize(sid, &guard)
        };

        // Persist updated branch metadata alongside `session.jsonl` (`LeafPointer` is already
        // flushed by `SessionTree::switch_branch`).
        let branch_meta_path = self.sessions_root.join(sid).join(".state").join("branch.json");
        let branch_meta_payload = json!({
            "sessionId": sid,
            "activeLeafId": summary.active_leaf_id,
            "entryCount": summary.entry_count,
            "updatedAtMs": now_unix_ms(),
        });
        let _ = tokio::task::spawn_blocking(move || {
            let _ = atomic_write_json(&branch_meta_path, &branch_meta_payload);
        })
        .await;

        // Ensure UI immediately syncs history & idle state on the active event bus.
        if let Some(bus) = events.as_ref() {
            if !was_cold {
                // On hot sessions whose bridge may belong to a prior bus, ensure caller's bus
                // also receives `agentic://session-history-changed`.
                bus.emit(
                    "agentic://session-history-changed",
                    json!({
                        "sessionId": sid,
                        "settledTurnId": Value::Null,
                    }),
                );
            }
            bus.emit(
                "agentic://session-state-changed",
                json!({
                    "sessionId": sid,
                    "newState": "Idle",
                }),
            );
        } else if let Some(bridge) = self.bridges.get(sid) {
            bridge.emit_raw_event(
                "agentic://session-state-changed",
                json!({
                    "sessionId": sid,
                    "newState": "Idle",
                }),
            );
        }

        Ok(summary)
    }

    pub async fn list_sessions(&self) -> Vec<KernelSessionSummary> {
        let mut results = Vec::new();
        let mut seen = HashSet::new();

        // 1. Live in-memory sessions.
        let live: Vec<(String, Arc<Mutex<KernelSession>>)> = self
            .sessions
            .iter()
            .filter(|entry| !crate::sessions::is_internal_runtime_session_id(entry.key()))
            .map(|entry| (entry.key().clone(), Arc::clone(entry.value())))
            .collect();
        for (sid, sess) in live {
            let guard = sess.lock().await;
            seen.insert(sid.clone());
            results.push(summarize(&sid, &guard));
        }

        // 2. Persisted JSONL sessions on disk not yet opened in memory.
        let sessions_root = self.sessions_root.clone();
        let disk_results = tokio::task::spawn_blocking(move || {
            let mut disk_entries = Vec::new();
            let Ok(entries) = fs::read_dir(&sessions_root) else {
                return disk_entries;
            };
            for ent in entries.flatten() {
                let path = ent.path();
                if !path.is_dir() {
                    continue;
                }
                let Some(sid) = ent.file_name().to_str().map(ToString::to_string) else {
                    continue;
                };
                if seen.contains(&sid) || crate::sessions::is_internal_runtime_session_id(&sid) {
                    continue;
                }
                let jsonl = path.join("session.jsonl");
                if !jsonl.is_file() {
                    continue;
                }
                if let Ok(tree) = SessionTree::load(&jsonl) {
                    let mut preset_id = "standard".to_string();
                    let mut model = String::new();
                    let mut provider = ProviderKind::OpenAiResponses.as_str().to_string();

                    for node in tree.active_branch() {
                        match &node.kind {
                            SessionEntryKind::SessionHeader {
                                preset_id: header_preset,
                                ..
                            } => {
                                preset_id = header_preset.clone();
                            }
                            SessionEntryKind::ModeSwitch { to_preset, .. } => {
                                preset_id = to_preset.clone();
                            }
                            SessionEntryKind::ModelSwitch {
                                provider: p,
                                model_id,
                            } => {
                                provider = p.as_str().to_string();
                                model = model_id.clone();
                            }
                            _ => {}
                        }
                    }

                    seen.insert(sid.clone());
                    disk_entries.push(KernelSessionSummary {
                        session_id: sid,
                        preset_id,
                        model,
                        provider,
                        active_leaf_id: tree.active_leaf_id().map(ToString::to_string),
                        entry_count: tree.len(),
                    });
                }
            }
            disk_entries
        })
        .await
        .unwrap_or_default();

        results.extend(disk_results);
        results.sort_by(|a, b| a.session_id.cmp(&b.session_id));
        results
    }

    fn selection_gate(&self, session_id: &str) -> &Mutex<()> {
        use std::hash::{Hash, Hasher};
        let mut hash = std::hash::DefaultHasher::new();
        session_id.hash(&mut hash);
        &self.cold_open[hash.finish() as usize % self.cold_open.len()]
    }

    pub async fn update_session_model_selection(
        &self,
        session_id: &str,
        model_id: &str,
        reasoning_preset: Option<Option<String>>,
        routing_mode: Option<String>,
    ) -> Result<Value, String> {
        self.update_session_model_selection_with_events(
            session_id,
            model_id,
            reasoning_preset,
            routing_mode,
            None,
        )
        .await
    }

    pub async fn update_session_model_selection_with_events(
        &self,
        session_id: &str,
        model_id: &str,
        reasoning_preset: Option<Option<String>>,
        routing_mode: Option<String>,
        events: Option<&DaemonEventBus>,
    ) -> Result<Value, String> {
        self.update_scoped_model_selection(
            Default::default(),
            session_id,
            model_id,
            Default::default(),
            reasoning_preset,
            routing_mode,
            None,
            events,
        )
        .await
    }

    /// Observe the scoped execution record, not the default for future sessions.
    pub(crate) async fn read_native_model_target(
        &self,
        scope: crate::sessions::SessionScope,
        sid: &str,
    ) -> Result<crate::ai_tools::SessionModelTarget, String> {
        use crate::ai_tools::{ModelPoolBinding, ModelSelection, SessionModelTarget};
        let _guard = self.selection_gate(sid).lock().await;
        let (owner, record) = self.session_store.native_selection_record(scope, sid).await?;
        let cached = self.checked_native_cache(sid, owner.as_deref())?;
        if record.is_none() && cached.is_none() {
            return Err("Session not found in the selected workspace".into());
        }
        let meta = record.as_ref();
        let saved = NativeExecutionSelection::from_metadata(meta);
        let model_ref = saved
            .model
            .or_else(|| cached.as_ref().map(|s| s.model_id.clone()))
            .unwrap_or_else(|| "primary".into());
        let binding = meta
            .and_then(|m| m.custom_metadata.as_ref()?.get("modelPoolBinding"))
            .map(|v| serde_json::from_value::<ModelPoolBinding>(v.clone()))
            .transpose()
            .map_err(|e| e.to_string())?;
        let selection = if let Some(b) = &binding {
            if b.model_id != model_ref {
                return Err("Model pool binding does not match the session deployment".into());
            }
            ModelSelection::Pool {
                pool_id: b.pool_id.clone(),
            }
        } else {
            ModelSelection::Model {
                model_ref: model_ref.clone(),
            }
        };
        let mut reasoning_preset = None;
        let mut reasoning_model_id = None;
        if binding.is_none() {
            let (effort, bound) = if meta.is_some() {
                (
                    saved.reasoning.as_deref(),
                    NativeExecutionSelection::effort_owner(meta),
                )
            } else {
                (
                    cached.as_ref().and_then(|s| s.reasoning_preset.as_deref()),
                    Some(model_ref.as_str()),
                )
            };
            if let (Some(id), Some(bound)) = (effort, bound) {
                if self
                    .catalog
                    .resolve_model(&model_ref)
                    .await
                    .is_some_and(|m| m.id == bound)
                {
                    reasoning_preset = self
                        .catalog
                        .reasoning_preset_support(bound)
                        .await
                        .canonical(id);
                    reasoning_model_id = reasoning_preset.as_ref().map(|_| bound.to_owned());
                }
            }
        }
        Ok(SessionModelTarget {
            session_id: sid.to_owned(),
            selection,
            reasoning_preset,
            reasoning_model_id,
            binding,
        })
    }

    pub(crate) async fn update_scoped_model_selection(
        &self,
        scope: crate::sessions::SessionScope,
        session_id: &str,
        model_id: &str,
        guard: SelectionGuard<'_>,
        reasoning_preset: Option<Option<String>>,
        routing_mode: Option<String>,
        mut pool_binding: Option<crate::ai_tools::ModelPoolBinding>,
        events: Option<&DaemonEventBus>,
    ) -> Result<Value, String> {
        let sid = session_id.trim();
        if sid.is_empty() {
            return Err("sessionId is required".to_string());
        }
        let clean_model = model_id.trim().to_string();
        if clean_model.is_empty() {
            return Err("modelName or modelId is required".to_string());
        }

        // Serialize a selection's check, disk update and live-cache update with
        // other setters (and a cold open) for the same session.
        let _selection_guard = self.selection_gate(sid).lock().await;
        let mut normalized_reasoning = reasoning_preset.as_ref().and_then(|opt| {
            opt.as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string)
        });

        let resolved_model = self.catalog.resolve_model(&clean_model).await;
        let is_alias = matches!(
            clean_model.to_ascii_lowercase().as_str(),
            "auto" | "primary" | "fast" | "default"
        );
        if resolved_model.is_none()
            && !is_alias
            && self.catalog.default_model_id().await.is_some()
        {
            return Err(format!("unable to resolve configured model `{clean_model}`"));
        }

        // Check whether the resulting reasoning preset is supported by the target model;
        // auto-clear it and emit `agentic://session-reasoning-preset-auto-cleared` if not.
        let (owner, metadata) = self
            .session_store
            .native_selection_record(scope.clone(), sid)
            .await?;
        let cached = self.checked_native_cache(sid, owner.as_deref())?;
        let saved = NativeExecutionSelection::from_metadata(metadata.as_ref());
        let prev_model = saved
            .model
            .as_deref()
            .or_else(|| cached.as_ref().map(|s| s.model_id.as_str()));
        let prev_deployment = cached
            .as_ref()
            .map(|s| s.model_id.as_str())
            .or_else(|| NativeExecutionSelection::effort_owner(metadata.as_ref()));
        let prev_reasoning = cached
            .as_ref()
            .map(|s| s.reasoning_preset.clone())
            .unwrap_or(saved.reasoning);
        if guard.require_target && metadata.is_none() && cached.is_none() {
            return Err("Session not found in the selected workspace".into());
        }
        if let Some(expected) = guard.model {
            if metadata
                .as_ref()
                .and_then(|m| m.custom_metadata.as_ref()?.get("modelPoolBinding"))
                .is_some()
            {
                return Err("Session model changed to a model pool".into());
            }
            let previous = prev_model.unwrap_or("primary");
            if previous != expected
                && (guard.deployment.is_some()
                    || !self
                        .catalog
                        .resolve_model(previous)
                        .await
                        .zip(self.catalog.resolve_model(expected).await)
                        .is_some_and(|(old, wanted)| old.id == wanted.id))
            {
                return Err("Session model changed before applying reasoning".into());
            }
        }
        let model_key = resolved_model
            .as_ref()
            .map(|m| m.id.as_str())
            .unwrap_or(&clean_model);
        if guard
            .deployment
            .is_some_and(|expected| resolved_model.as_ref().map(|m| m.id.as_str()) != Some(expected))
        {
            return Err(
                "Draft or session model deployment changed before applying reasoning".into(),
            );
        }
        let switched = prev_deployment.is_some_and(|id| id != model_key);
        if reasoning_preset.is_none() && !switched {
            normalized_reasoning = prev_reasoning;
        }
        let mut auto_cleared_preset = None;
        if let Some(candidate) = normalized_reasoning.as_deref() {
            let support = self.catalog.reasoning_preset_support(model_key).await;
            let canonical = support.canonical(candidate);
            if canonical.is_none() {
                if reasoning_preset.is_some()
                    && support
                        .supported_presets
                        .as_ref()
                        .is_some_and(|list| !list.is_empty())
                {
                    return Err(format!(
                        "Unsupported reasoning preset `{candidate}` for model `{model_key}`"
                    ));
                }
                auto_cleared_preset = Some(candidate.to_owned());
            }
            normalized_reasoning = canonical;
        }
        if let Some(binding) = pool_binding.as_mut() {
            if metadata.is_none() {
                return Err("A pool binding needs a persisted session target".into());
            }
            if resolved_model.as_ref().map(|m| &m.id) != Some(&binding.model_id) {
                return Err("Model pool member is not an available deployment".into());
            }
            binding.generation = metadata
                .as_ref()
                .and_then(|m| {
                    m.custom_metadata
                        .as_ref()?
                        .get("modelPoolBinding")?
                        .get("generation")?
                        .as_u64()
                })
                .unwrap_or(0)
                .saturating_add(1);
        }
        let persist_reasoning_arg = Some(normalized_reasoning.clone());

        // Persist selection to on-disk metadata.json before mutating in-memory
        // caches so un-opened sessions retain model & reasoning changes across restarts.
        let live_only = metadata.is_none()
            && owner.is_some()
            && cached.as_ref().and_then(|s| s.owner.as_ref()) == owner.as_ref()
            && self.has_session(sid);
        if !live_only {
            self.session_store
                .persist_session_model_selection(
                    scope,
                    sid,
                    &clean_model,
                    model_key,
                    persist_reasoning_arg.clone(),
                    routing_mode.clone(),
                    pool_binding.clone(),
                )
                .await?;
        }

        let mut next_state = self
            .session_model_selections
            .get(sid)
            .map(|e| e.value().clone())
            .unwrap_or(SessionModelSelectionState {
                owner: None,
                model_id: clean_model.clone(),
                reasoning_preset: None,
                service_tier: None,
                routing_mode: None,
            });
        if owner.is_some() {
            next_state.owner = owner;
        }
        next_state.model_id = model_key.to_owned();
        if persist_reasoning_arg.is_some() {
            next_state.reasoning_preset = normalized_reasoning.clone();
        }
        if routing_mode.is_some() {
            next_state.routing_mode = routing_mode.clone();
        }
        self.session_model_selections
            .insert(sid.to_string(), next_state.clone());

        if let Some(sess) = self.sessions.get(sid).map(|e| Arc::clone(e.value())) {
            if let Some(resolved) = resolved_model {
                let mut guard = sess.lock().await;
                let provider = resolved.provider;
                let model_name = resolved.model_name.clone();
                guard.switch_model(provider, model_name);
                resolved.apply_to(guard.config_mut());
                guard.config_mut().reasoning_effort = next_state.reasoning_preset.clone();
            } else if persist_reasoning_arg.is_some() {
                let mut guard = sess.lock().await;
                guard.config_mut().reasoning_effort = normalized_reasoning;
            }
        }

        if let (Some(cleared_preset), Some(bus)) = (auto_cleared_preset, events) {
            self.emit_session_reasoning_preset_auto_cleared(
                bus,
                sid,
                &cleared_preset,
                &format!(
                    "Reasoning preset `{cleared_preset}` is not supported by model `{clean_model}`"
                ),
            );
        }

        Ok(json!({
            "success": true,
            "sessionId": sid,
            "modelId": clean_model,
            "modelPoolBinding": pool_binding,
            "reasoningModelId": next_state.reasoning_preset.as_ref().map(|_| &next_state.model_id),
            "reasoningPreset": next_state.reasoning_preset,
            "routingMode": next_state.routing_mode,
        }))
    }

    pub async fn update_session_mode(
        &self,
        session_id: &str,
        mode_id: &str,
    ) -> Result<Value, String> {
        let sid = session_id.trim();
        if sid.is_empty() {
            return Err("sessionId is required".to_string());
        }
        let clean_mode = mode_id.trim();
        if clean_mode.is_empty() {
            return Err("modeId is required".to_string());
        }
        let preset_id = map_agent_type_to_preset(clean_mode);
        self.session_mode_selections
            .insert(sid.to_string(), preset_id.clone());

        if self.has_session(sid) {
            let _ = self.switch_preset(sid, &preset_id).await?;
        }

        Ok(json!({
            "success": true,
            "sessionId": sid,
            "modeId": clean_mode,
            "presetId": preset_id,
        }))
    }

    // Both transports resolve against this manager's waiters, never the
    // legacy Core global or a UI event. Invalid decisions consume no waiter.
    pub(crate) fn answer_permission(&self, req: &Value, batch: bool) -> Result<Value, String> {
        let id = value_str(
            req,
            &[
                "requestId",
                "request_id",
                "callId",
                "call_id",
                "toolCallId",
                "tool_call_id",
            ],
        )
        .ok_or("Missing 'requestId' parameter")?;
        let reply = if let Some(value) = req.get("reply").or_else(|| req.get("decision")) {
            value.as_str().ok_or("Invalid permission reply")?
        } else {
            match value_bool(req, &["allow", "approved"]) {
                Some(true) if value_bool(req, &["always"]) == Some(true) => "always",
                Some(true) => "once",
                Some(false) => "reject",
                None => return Err("Missing 'reply' or 'allow' parameter".into()),
            }
        };
        let session = req
            .get("sessionId")
            .or_else(|| req.get("session_id"))
            .map(|v| {
                v.as_str()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .ok_or("Invalid 'sessionId'")
            })
            .transpose()?;
        let feedback = value_str(req, &["feedback", "reason"]).map(str::to_owned);
        if batch {
            to_json_value(
                self.permission_broker
                    .resolve_batch_scoped(id, reply, feedback, session),
            )
        } else {
            let resolved = self
                .permission_broker
                .resolve_scoped(id, reply, feedback, session, None);
            Ok(json!({ "success": resolved, "resolved": resolved, "requestId": id }))
        }
    }

    pub fn interaction_snapshot(&self, session_id: &str) -> Value {
        let mut questions = self.user_input_broker.pending_questions(Some(session_id));
        let mut seen_tool_ids: HashSet<String> = questions
            .iter()
            .filter_map(|q| q.get("toolId").and_then(Value::as_str).map(ToString::to_string))
            .collect();

        let uim_snap = openbitfun_core::service::host_bridges::user_input_manager::get_user_input_manager()
            .pending_question_snapshot(session_id);
        for q in uim_snap.questions {
            if seen_tool_ids.insert(q.tool_id.clone()) {
                if let Ok(val) = serde_json::to_value(q) {
                    questions.push(val);
                }
            }
        }

        json!({
            "sessionId": session_id,
            "userQuestions": {
                "revision": self.user_input_broker.revision().saturating_add(uim_snap.revision),
                "questions": questions,
            },
            "permissions": self.permission_broker.permission_snapshot(session_id),
        })
    }

    fn permission_mode_response(
        &self,
        session_id: &str,
        requested_turn_id: Option<&str>,
    ) -> SessionPermissionModeResponse {
        let active_turn_id = requested_turn_id
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .filter(|_| self.is_session_busy(session_id))
            .map(ToString::to_string)
            .or_else(|| self.active_turn_id(session_id));
        let turn_mode = active_turn_id
            .as_deref()
            .and_then(|tid| self.permission_broker.active_turn_mode(session_id, tid));
        SessionPermissionModeResponse {
            mode: self.permission_broker.session_mode(session_id),
            turn_mode,
            active_turn_id,
        }
    }
}

fn summarize(session_id: &str, session: &KernelSession) -> KernelSessionSummary {
    KernelSessionSummary {
        session_id: session_id.to_string(),
        preset_id: session.preset_id().to_string(),
        model: session.config().model.clone(),
        provider: session.config().provider.as_str().to_string(),
        active_leaf_id: session.tree().active_leaf_id().map(ToString::to_string),
        entry_count: session.tree().len(),
    }
}

fn infer_image_mime_from_path(path: &Path) -> &'static str {
    match path
        .extension()
        .and_then(|e| e.to_str())
        .map(|s| s.to_ascii_lowercase())
        .as_deref()
    {
        Some("jpg" | "jpeg") => "image/jpeg",
        Some("gif") => "image/gif",
        Some("webp") => "image/webp",
        Some("svg") => "image/svg+xml",
        _ => "image/png",
    }
}

/// Structured callers may send a user message envelope or content blocks.
/// Do not silently discard their text when there is also an attachment.
fn dialog_prompt(req: &Value) -> Result<(String, Vec<Value>), String> {
    let content = ["userInput", "user_input", "message", "text"]
        .iter()
        .find_map(|key| req.get(key))
        .unwrap_or(&Value::Null);
    let text = crate::sessions::readable_user_content(content);
    let mut images = extract_image_parts(req);
    if !content.is_string() && !content.is_null() {
        for block in crate::sessions::user_content_blocks(content) {
            if crate::sessions::user_block_text(block).is_some() {
                continue;
            }
            if matches!(
                block.get("type").and_then(Value::as_str),
                Some("input_image" | "image_url" | "image")
            ) {
                if let Some(url) = value_str(block, &["image_url", "dataUrl", "data_url"])
                    .or_else(|| block.get("image_url").and_then(|v| value_str(v, &["url"])))
                {
                    images.push(json!({ "type": "input_image", "image_url": url }));
                    continue;
                }
                if let (Some(mime), Some(data)) = (
                    block.pointer("/source/media_type").and_then(Value::as_str),
                    block.pointer("/source/data").and_then(Value::as_str),
                ) {
                    if mime.starts_with("image/") && !data.is_empty() {
                        images.push(flint_kernel::transcript::input_image_part_from_base64(
                            mime, data,
                        ));
                        continue;
                    }
                }
            }
            return Err("Unsupported userInput content block".into());
        }
    }
    if text.trim().is_empty() && images.is_empty() {
        return Err("userInput cannot be empty".into());
    }
    Ok((text, images))
}

pub(crate) fn extract_image_parts(req: &Value) -> Vec<Value> {
    let Some(list) = req
        .get("imageContexts")
        .or_else(|| req.get("image_contexts"))
        .or_else(|| req.get("images"))
        .or_else(|| req.get("attachments"))
        .and_then(Value::as_array)
    else {
        return Vec::new();
    };
    list.iter()
        .filter_map(|item| {
            if item.get("type").and_then(Value::as_str).is_some()
                && item.get("image_url").is_some()
            {
                return Some(item.clone());
            }
            let meta = item.get("metadata").filter(|v| v.is_object());
            if let Some(url) = value_str(item, &["data_url", "dataUrl", "image_url", "imageUrl"])
                .or_else(|| {
                    meta.and_then(|m| {
                        value_str(m, &["data_url", "dataUrl", "image_url", "imageUrl"])
                    })
                })
            {
                return Some(json!({
                    "type": "input_image",
                    "image_url": url,
                }));
            }
            let image_path = value_str(item, &["image_path", "imagePath"]).or_else(|| {
                meta.and_then(|m| value_str(m, &["image_path", "imagePath"]))
            })?;
            let path = Path::new(image_path);
            let bytes = fs::read(path).ok()?;
            if let Some(part) = flint_kernel::transcript::input_image_part(&bytes) {
                return Some(part);
            }
            let mime = value_str(item, &["mime_type", "mimeType"])
                .or_else(|| meta.and_then(|m| value_str(m, &["mime_type", "mimeType"])))
                .unwrap_or_else(|| infer_image_mime_from_path(path));
            let b64 = base64::engine::general_purpose::STANDARD.encode(&bytes);
            Some(flint_kernel::transcript::input_image_part_from_base64(
                mime, &b64,
            ))
        })
        .collect()
}

// ============================================================================
// 6. Command Registration (`register_kernel_commands`)
// ============================================================================

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct KernelSubmitTurnRequest {
    #[serde(alias = "session_id")]
    session_id: String,
    text: String,
    #[serde(default)]
    images: Vec<Value>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct KernelSessionIdRequest {
    #[serde(alias = "session_id")]
    session_id: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct KernelSwitchPresetRequest {
    #[serde(alias = "session_id")]
    session_id: String,
    #[serde(alias = "preset_id")]
    preset_id: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct KernelSwitchModelRequest {
    #[serde(alias = "session_id")]
    session_id: String,
    #[serde(alias = "model_id")]
    model_id: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct KernelSwitchBranchRequest {
    #[serde(alias = "session_id")]
    session_id: String,
    #[serde(alias = "target_entry_id")]
    target_entry_id: String,
    #[serde(default, alias = "branch_summary")]
    branch_summary: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct KernelResolvePermissionRequest {
    #[serde(alias = "call_id", alias = "requestId", alias = "request_id")]
    call_id: String,
    allow: bool,
    #[serde(default, alias = "feedback")]
    reason: Option<String>,
}

/// Registers all native `flint_kernel_*` commands and FlowChat dialog execution, streaming,
/// tool confirmation, permission, and session-control commands onto `DaemonRouter`.
pub fn register_kernel_commands(router: &mut DaemonRouter, manager: Arc<DaemonKernelManager>) {
    let owner = Arc::downgrade(&manager);
    router.on_startup_with_router(move |_router, events| {
        if let Some(bridge) = crate::relay_bridge::DaemonRelayBridge::for_event_bus(&events) {
            bridge.attach_native_mailbox(owner.clone());
        }
    });
    // ------------------------------------------------------------------------
    // A. Native `flint_kernel_*` commands (12)
    // ------------------------------------------------------------------------
    {
        let mgr = Arc::clone(&manager);
        router.register("flint_kernel_list_presets", move |params, _events| {
            let mgr = Arc::clone(&mgr);
            async move {
                let req = unwrap_request(&params);
                let workspace_path = value_str(req, &["workspacePath", "workspace_path"]);
                to_json_value(mgr.list_presets_for_workspace(workspace_path))
            }
        });
    }

    {
        let mgr = Arc::clone(&manager);
        router.register("flint_kernel_open_session", move |params, events| {
            let mgr = Arc::clone(&mgr);
            async move {
                let req: OpenKernelSessionRequest = parse_native_admission(&params)?;
                let summary = mgr.open_session(req, events).await?;
                to_json_value(summary)
            }
        });
    }

    {
        let mgr = Arc::clone(&manager);
        router.register("flint_kernel_submit_turn", move |params, _events| {
            let mgr = Arc::clone(&mgr);
            async move {
                let req: KernelSubmitTurnRequest = parse_native_admission(&params)?;
                mgr.submit_turn(&req.session_id, req.text, req.images)?;
                Ok(Value::Null)
            }
        });
    }

    {
        let mgr = Arc::clone(&manager);
        router.register("flint_kernel_steer_turn", move |params, _events| {
            let mgr = Arc::clone(&mgr);
            async move {
                let req: KernelSubmitTurnRequest = parse_native_admission(&params)?;
                let steering_id = mgr.steer_turn(&req.session_id, req.text, req.images)?;
                Ok(Value::String(steering_id))
            }
        });
    }

    {
        let mgr = Arc::clone(&manager);
        router.register("flint_kernel_queue_follow_up", move |params, _events| {
            let mgr = Arc::clone(&mgr);
            async move {
                let req: KernelSubmitTurnRequest = parse_native_admission(&params)?;
                let follow_up_id = mgr.queue_follow_up(&req.session_id, req.text, req.images)?;
                Ok(Value::String(follow_up_id))
            }
        });
    }

    {
        let mgr = Arc::clone(&manager);
        router.register("flint_kernel_cancel_turn", move |params, _events| {
            let mgr = Arc::clone(&mgr);
            async move {
                let req: KernelSessionIdRequest = parse_request(&params)?;
                mgr.cancel_turn(&req.session_id)?;
                Ok(Value::Null)
            }
        });
    }

    {
        let mgr = Arc::clone(&manager);
        router.register("flint_kernel_switch_preset", move |params, _events| {
            let mgr = Arc::clone(&mgr);
            async move {
                let req: KernelSwitchPresetRequest = parse_request(&params)?;
                let summary = mgr.switch_preset(&req.session_id, &req.preset_id).await?;
                to_json_value(summary)
            }
        });
    }

    {
        let mgr = Arc::clone(&manager);
        router.register("flint_kernel_switch_model", move |params, events| {
            let mgr = Arc::clone(&mgr);
            async move {
                let req: KernelSwitchModelRequest = parse_request(&params)?;
                let summary = mgr
                    .switch_model_with_events(&req.session_id, &req.model_id, Some(&events))
                    .await?;
                to_json_value(summary)
            }
        });
    }

    {
        let mgr = Arc::clone(&manager);
        router.register("flint_kernel_get_tree", move |params, _events| {
            let mgr = Arc::clone(&mgr);
            async move {
                let req: KernelSessionIdRequest = parse_request(&params)?;
                let nodes = mgr.get_tree(&req.session_id).await?;
                to_json_value(nodes)
            }
        });
    }

    {
        let mgr = Arc::clone(&manager);
        router.register("flint_kernel_switch_branch", move |params, events| {
            let mgr = Arc::clone(&mgr);
            async move {
                let req: KernelSwitchBranchRequest = parse_native_admission(&params)?;
                let summary = mgr
                    .switch_branch_with_events(
                        &req.session_id,
                        &req.target_entry_id,
                        req.branch_summary,
                        Some(events),
                    )
                    .await?;
                to_json_value(summary)
            }
        });
    }

    {
        let mgr = Arc::clone(&manager);
        router.register("flint_kernel_resolve_permission", move |params, _events| {
            let mgr = Arc::clone(&mgr);
            async move {
                let req: KernelResolvePermissionRequest = parse_request(&params)?;
                let resolved = mgr
                    .permission_broker
                    .resolve(&req.call_id, req.allow, req.reason);
                Ok(Value::Bool(resolved))
            }
        });
    }

    {
        let mgr = Arc::clone(&manager);
        router.register("flint_kernel_list_sessions", move |_params, _events| {
            let mgr = Arc::clone(&mgr);
            async move {
                let sessions = mgr.list_sessions().await;
                to_json_value(sessions)
            }
        });
    }

    // ------------------------------------------------------------------------
    // B. FlowChat Dialog Execution & Turn Control
    // ------------------------------------------------------------------------
    {
        let mgr = Arc::clone(&manager);
        router.register("start_dialog_turn", move |params, events| {
            let mgr = Arc::clone(&mgr);
            async move {
                let req = unwrap_request(&params);
                require_native_local_scope(req)?;
                let session_id = value_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?
                    .to_string();
                validate_session_id(&session_id)?;
                if session_id.starts_with("acp:")
                    || value_str(req, &["agentType", "agent_type"])
                        .is_some_and(|agent| agent.starts_with("acp:"))
                {
                    return Err(format!(
                        "Session '{session_id}' is an ACP session and must not be dispatched to built-in start_dialog_turn"
                    ));
                }

                let (user_input, images) = dialog_prompt(req)?;

                // Prefer explicit execution root (`workspacePath`, e.g. worktree)
                // over project ownership root (`projectWorkspacePath`).
                let workspace_path = value_str(
                    req,
                    &[
                        "workspacePath",
                        "workspace_path",
                        "projectWorkspacePath",
                        "project_workspace_path",
                    ],
                )
                .map(ToString::to_string);
                let workspace_id =
                    value_str(req, &["workspaceId", "workspace_id"]).map(ToString::to_string);
                let remote_connection_id =
                    value_str(req, &["remoteConnectionId", "remote_connection_id"])
                        .map(ToString::to_string);
                let original_user_input = req.get("originalUserInput").or_else(|| req.get("original_user_input"))
                    .map(crate::sessions::readable_user_content).filter(|s| !s.trim().is_empty());
                let mut user_message_metadata = req
                    .get("userMessageMetadata")
                    .or_else(|| req.get("user_message_metadata"))
                    .filter(|m| m.is_object())
                    .cloned();
                if !images.is_empty() {
                    let meta = user_message_metadata.get_or_insert_with(|| json!({}));
                    if !meta["images"].as_array().is_some_and(|a| !a.is_empty()) {
                        meta["images"] = Value::Array(images.iter().filter_map(|p| {
                            let url = p["image_url"].as_str().or_else(|| p.pointer("/image_url/url")?.as_str())?;
                            Some(json!({ "data_url": url }))
                        }).collect());
                    }
                }

                let preset_override = user_message_metadata
                    .as_ref()
                    .and_then(|m| value_str(m, &["kernelPreset", "kernel_preset"]))
                    .map(ToString::to_string)
                    .or_else(|| {
                        value_str(req, &["presetId", "preset_id", "agentType", "agent_type"])
                            .map(map_agent_type_to_preset)
                    });

                let model_id = value_str(req, &["modelId", "model_id", "modelName", "model_name"])
                    .map(ToString::to_string);
                let turn_id = value_str(req, &["turnId", "turn_id"]).map(ToString::to_string);

                // Resolve the catalog identity once, at kernel admission (including hot reopen).
                let assistant_id = value_str(req, &["assistantId", "assistant_id"]).map(str::to_owned);
                let is_assistant_workspace = value_bool(req, &["isAssistantWorkspace", "is_assistant_workspace"]);
                let inject_chief_context = value_bool(req, &["injectChiefContext", "inject_chief_context"]);

                let open_req = OpenKernelSessionRequest {
                    session_id: session_id.clone(),
                    workspace_path: workspace_path.clone(),
                    workspace_id: workspace_id.clone(),
                    remote_connection_id: remote_connection_id.clone(),
                    preset_id: preset_override,
                    model_id,
                    reasoning_effort: None,
                    service_tier: None,
                    permission_policy: None,
                    assistant_id,
                    is_assistant_workspace,
                    inject_chief_context,
                    legacy_session_dir: None,
                };
                mgr.open_session(open_req, events).await?;

                mgr.prepare_turn_context(
                    &session_id,
                    TurnStartMetadata {
                        user_input: user_input.clone(),
                        original_user_input,
                        user_message_metadata,
                        workspace_path,
                        workspace_id,
                        remote_connection_id,
                    },
                );
                mgr.submit_turn_with_id(&session_id, turn_id, user_input, images)?;

                Ok(json!({
                    "success": true,
                    "message": "Dialog turn started (flint-kernel)",
                }))
            }
        });
    }

    for command in ["cancel_dialog_turn", "interrupt_dialog_turn"] {
        let mgr = Arc::clone(&manager);
        router.register(command, move |params, _events| {
            let mgr = Arc::clone(&mgr);
            async move {
                let req = unwrap_request(&params);
                let sid = value_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?;
                let turn = value_str(
                    req,
                    &["dialogTurnId", "dialog_turn_id", "turnId", "turn_id"],
                )
                .filter(|s| !s.trim().is_empty())
                .ok_or("Missing dialogTurnId; use cancel_session for a session-wide stop")?;
                let status = if let Some(bridge) = mgr.bridges.get(sid) {
                    bridge.cancel_if_current(turn, || {
                        mgr.permission_broker
                            .clear_active_turn_mode(sid, Some(turn));
                        mgr.permission_broker
                            .cancel_session_pending(sid, "cancelled by user");
                        mgr.user_input_broker.cancel_session_pending(sid);
                    })
                } else if let Some(acp) = mgr.session_store.get_acp_bridge() {
                    acp.cancel_dialog_turn(sid, turn).await?
                } else {
                    DialogCancelStatus::AlreadySettled
                };
                // A synthetic Idle or terminal event for a retired turn can race
                // a new admission. Only the owning executor emits lifecycle events.
                Ok(json!({"status": status, "dialogTurnId": turn}))
            }
        });
    }

    {
        let mgr = Arc::clone(&manager);
        router.register("cancel_session", move |params, _events| {
            let mgr = Arc::clone(&mgr);
            async move {
                let req = unwrap_request(&params);
                let session_id = value_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?;
                let mut active_turn_id = mgr.active_turn_id(session_id);
                let mut was_busy = mgr.is_session_busy(session_id);
                if mgr.has_session(session_id) {
                    let _ = mgr.cancel_turn(session_id);
                } else {
                    if let Some(acp_bridge) = mgr.session_store.get_acp_bridge() {
                        if active_turn_id.is_none() {
                            active_turn_id = acp_bridge
                                .acp_execution_snapshot(session_id)
                                .and_then(|snap| snap.projection.active_turn_id);
                        }
                        if acp_bridge.cancel_session(session_id).await.unwrap_or(false) {
                            was_busy = true;
                        }
                    }
                    mgr.permission_broker
                        .cancel_session_pending(session_id, "cancelled by user");
                    mgr.user_input_broker.cancel_session_pending(session_id);
                }
                Ok(json!({
                    "cancelled": was_busy,
                    "dialogTurnId": active_turn_id,
                }))
            }
        });
    }

    {
        let mgr = Arc::clone(&manager);
        router.register("steer_dialog_turn", move |params, _events| {
            let mgr = Arc::clone(&mgr);
            async move {
                let req = unwrap_request(&params);
                require_native_local_scope(req)?;
                let session_id = value_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?;
                let content = req
                    .get("content")
                    .or_else(|| req.get("text"))
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let images = extract_image_parts(req);
                if content.trim().is_empty() && images.is_empty() {
                    return Err("Steering content cannot be empty".to_string());
                }
                let steering_id = mgr.steer_turn(session_id, content, images)?;
                Ok(json!({
                    "success": true,
                    "steeringId": steering_id,
                }))
            }
        });
    }

    {
        let mgr = Arc::clone(&manager);
        router.register("compact_session", move |params, events| {
            let mgr = Arc::clone(&mgr);
            async move {
                let req = unwrap_request(&params);
                require_native_local_scope(req)?;
                let session_id = value_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?
                    .to_string();
                let turn_id = value_str(req, &["turnId", "turn_id"]).map(ToString::to_string);
                if !mgr.has_session(&session_id) {
                    let meta = mgr.session_store.load_session_metadata(crate::sessions::SessionScope::from_value(req), &session_id).await?;
                    if crate::chat_ai::is_acp_session_id_prefix(&session_id) || meta.as_ref().is_some_and(|m| crate::chat_ai::is_acp_session_metadata(&session_id, m)) {
                        return Err("Native compaction is not supported for an external ACP session".into());
                    }
                    let open_req = OpenKernelSessionRequest {
                        session_id: session_id.clone(),
                        workspace_path: value_str(req, &["workspacePath", "workspace_path"])
                            .map(ToString::to_string)
                            .or_else(|| meta.as_ref().and_then(|m| m.project_workspace_path.clone().or_else(|| m.workspace_path.clone()))),
                        workspace_id: value_str(req, &["workspaceId", "workspace_id"])
                            .map(ToString::to_string).or_else(|| meta.as_ref()?.workspace_id.clone()),
                        remote_connection_id: value_str(
                            req,
                            &["remoteConnectionId", "remote_connection_id"],
                        )
                        .map(ToString::to_string).or_else(|| meta.as_ref()?.remote_connection_id.clone()),
                        ..NativeExecutionSelection::from_metadata(meta.as_ref()).open_fields()
                    };
                    mgr.open_session_inner(open_req, events, true, None).await?;
                }
                let (accepted_turn_id, already_applied) = mgr.compact_session(&session_id, turn_id)?;
                Ok(json!({
                    "success": true,
                    "message": if already_applied { "Compaction already applied" } else { "Compaction accepted" },
                    "alreadyApplied": already_applied,
                    "turnId": accepted_turn_id,
                }))
            }
        });
    }

    {
        let mgr = Arc::clone(&manager);
        router.register("ensure_coordinator_session", move |params, events| {
            let mgr = Arc::clone(&mgr);
            async move {
                let req = unwrap_request(&params);
                require_native_local_scope(req)?;
                let session_id = value_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?
                    .to_string();
                let open_req = OpenKernelSessionRequest {
                    session_id,
                    workspace_path: value_str(req, &["workspacePath", "workspace_path"])
                        .map(ToString::to_string),
                    workspace_id: value_str(req, &["workspaceId", "workspace_id"])
                        .map(ToString::to_string),
                    remote_connection_id: value_str(
                        req,
                        &["remoteConnectionId", "remote_connection_id"],
                    )
                    .map(ToString::to_string),
                    preset_id: value_str(req, &["presetId", "preset_id", "agentType", "agent_type"])
                        .map(map_agent_type_to_preset),
                    model_id: value_str(req, &["modelId", "model_id", "modelName", "model_name"])
                        .map(ToString::to_string),
                    reasoning_effort: value_str(
                        req,
                        &[
                            "reasoningEffort",
                            "reasoning_effort",
                            "reasoningPreset",
                            "reasoning_preset",
                        ],
                    )
                    .map(ToString::to_string),
                    service_tier: value_str(req, &["serviceTier", "service_tier"])
                        .map(ToString::to_string),
                    permission_policy: None,
                    assistant_id: value_str(req, &["assistantId", "assistant_id"])
                        .map(str::to_owned),
                    is_assistant_workspace: None,
                    inject_chief_context: None,
                    legacy_session_dir: None,
                };
                let summary = mgr.open_session(open_req, events).await?;
                to_json_value(summary)
            }
        });
    }

    // ------------------------------------------------------------------------
    // C. Tool Confirmation, Permissions & Interactive User Questions
    // ------------------------------------------------------------------------
    {
        let mgr = Arc::clone(&manager);
        router.register("confirm_tool_execution", move |params, _events| {
            let mgr = Arc::clone(&mgr);
            async move {
                let req = unwrap_request(&params);
                let call_id = value_str(
                    req,
                    &[
                        "toolCallId",
                        "tool_call_id",
                        "callId",
                        "call_id",
                        "requestId",
                        "request_id",
                        "toolId",
                        "tool_id",
                    ],
                )
                .ok_or_else(|| "Missing 'toolCallId' / 'callId' / 'requestId' parameter".to_string())?;
                let always = value_bool(req, &["always", "remember"]).unwrap_or(false);
                let reply = if always { "always" } else { "once" };
                let resolved = mgr.permission_broker.resolve_with_reply(call_id, reply, None);
                Ok(json!({
                    "success": resolved,
                    "resolved": resolved,
                    "requestId": call_id,
                }))
            }
        });
    }

    {
        let mgr = Arc::clone(&manager);
        router.register("reject_tool_execution", move |params, _events| {
            let mgr = Arc::clone(&mgr);
            async move {
                let req = unwrap_request(&params);
                let call_id = value_str(
                    req,
                    &[
                        "toolCallId",
                        "tool_call_id",
                        "callId",
                        "call_id",
                        "requestId",
                        "request_id",
                        "toolId",
                        "tool_id",
                    ],
                )
                .ok_or_else(|| "Missing 'toolCallId' / 'callId' / 'requestId' parameter".to_string())?;
                let reason = value_str(req, &["reason", "feedback"]).map(ToString::to_string);
                let resolved = mgr.permission_broker.resolve(call_id, false, reason);
                Ok(json!({
                    "success": resolved,
                    "resolved": resolved,
                    "requestId": call_id,
                }))
            }
        });
    }

    for cmd in ["submit_user_answer", "submit_user_answers"] {
        let mgr = Arc::clone(&manager);
        router.register(cmd, move |params, _events| {
            let mgr = Arc::clone(&mgr);
            async move {
                let req = unwrap_request(&params);
                let tool_id = value_str(
                    req,
                    &["toolId", "tool_id", "callId", "call_id", "requestId", "request_id"],
                )
                .ok_or_else(|| "Missing 'toolId' parameter".to_string())?;
                let cancelled = value_bool(req, &["cancelled"]).unwrap_or(false);
                let raw_answers = req.get("answers").cloned().unwrap_or_else(|| json!({}));
                let answers: HashMap<String, Value> = raw_answers
                    .as_object()
                    .map(|m| m.iter().map(|(k, v)| (k.clone(), v.clone())).collect())
                    .unwrap_or_default();
                let mut resolved = mgr
                    .user_input_broker
                    .submit_answer(tool_id, answers, cancelled);
                if !resolved {
                    let uim = openbitfun_core::service::host_bridges::user_input_manager::get_user_input_manager();
                    resolved = if cancelled {
                        if let Some(sid) = value_str(req, &["sessionId", "session_id"]) {
                            uim.cancel_for_session(sid, tool_id).is_ok() || uim.cancel(tool_id)
                        } else {
                            uim.cancel(tool_id)
                        }
                    } else {
                        uim.send_answer(tool_id, raw_answers).is_ok()
                    };
                }
                Ok(json!({
                    "success": resolved,
                    "resolved": resolved,
                    "toolId": tool_id,
                }))
            }
        });
    }

    for cmd in [
        "respond_to_permission_request",
        "respond_permission",
        "respond_permission_batch",
    ] {
        let mgr = Arc::clone(&manager);
        router.register(cmd, move |params, _events| {
            let mgr = Arc::clone(&mgr);
            async move {
                mgr.answer_permission(unwrap_request(&params), cmd == "respond_permission_batch")
            }
        });
    }

    for cmd in [
        "get_pending_permission_requests",
        "list_pending_permission_requests",
    ] {
        let mgr = Arc::clone(&manager);
        router.register(cmd, move |params, _events| {
            let mgr = Arc::clone(&mgr);
            async move {
                let req = unwrap_request(&params);
                let session_id = value_str(req, &["sessionId", "session_id"]);
                let list = mgr.permission_broker.pending_requests(session_id);
                Ok(Value::Array(list))
            }
        });
    }

    {
        let mgr = Arc::clone(&manager);
        router.register("subscribe_permission_requests", move |params, events| {
            let mgr = Arc::clone(&mgr);
            async move {
                let req = unwrap_request(&params);
                let session_id = value_str(req, &["sessionId", "session_id"]);
                mgr.permission_broker.replay_pending(session_id, &events);
                Ok(Value::Null)
            }
        });
    }

    for cmd in [
        "get_session_interaction_snapshot",
        "get_session_interaction_mailbox",
    ] {
        let mgr = Arc::clone(&manager);
        router.register(cmd, move |params, _events| {
            let mgr = Arc::clone(&mgr);
            async move {
                let req = unwrap_request(&params);
                let session_id = value_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?;
                Ok(mgr.interaction_snapshot(session_id))
            }
        });
    }

    // ------------------------------------------------------------------------
    // D. Session Model, Mode & Permission Policy Controls
    // ------------------------------------------------------------------------
    {
        let mgr = Arc::clone(&manager);
        router.register("update_session_model", move |params, events| {
            let mgr = Arc::clone(&mgr);
            async move {
                let req = unwrap_request(&params);
                let session_id = value_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?;
                let model_name = value_str(req, &["modelName", "model_name", "modelId", "model_id"])
                    .ok_or_else(|| "Missing 'modelName' parameter".to_string())?;
                let reasoning_preset = req
                    .get("reasoningPreset")
                    .or_else(|| req.get("reasoning_preset"))
                    .map(|v| v.as_str().map(ToString::to_string));
                let routing_mode =
                    value_str(req, &["routingMode", "routing_mode"]).map(ToString::to_string);
                mgr.update_scoped_model_selection(
                    crate::sessions::SessionScope::from_value(req),
                    session_id,
                    model_name,
                    SelectionGuard::from_request(req),
                    reasoning_preset,
                    routing_mode,
                    None,
                    Some(&events),
                )
                .await
            }
        });
    }

    {
        let mgr = Arc::clone(&manager);
        router.register("update_session_model_selection", move |params, events| {
            let mgr = Arc::clone(&mgr);
            async move {
                let req = unwrap_request(&params);
                let session_id = value_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?;
                let sel_obj = req.get("selection").filter(|v| v.is_object()).unwrap_or(req);
                let model_id =
                    value_str(sel_obj, &["modelId", "model_id", "modelName", "model_name"])
                        .or_else(|| {
                            value_str(req, &["modelId", "model_id", "modelName", "model_name"])
                        })
                        .ok_or_else(|| "Missing 'modelId' parameter".to_string())?;
                let reasoning_preset = sel_obj
                    .get("reasoningPreset")
                    .or_else(|| sel_obj.get("reasoning_preset"))
                    .or_else(|| req.get("reasoningPreset"))
                    .or_else(|| req.get("reasoning_preset"))
                    .map(|v| v.as_str().map(ToString::to_string));
                let routing_mode = value_str(sel_obj, &["routingMode", "routing_mode"])
                    .or_else(|| value_str(req, &["routingMode", "routing_mode"]))
                    .map(ToString::to_string);
                mgr.update_scoped_model_selection(
                    crate::sessions::SessionScope::from_value(req),
                    session_id,
                    model_id,
                    SelectionGuard::from_request(req),
                    reasoning_preset,
                    routing_mode,
                    None,
                    Some(&events),
                )
                .await
            }
        });
    }

    {
        let mgr = Arc::clone(&manager);
        router.register("update_session_mode", move |params, _events| {
            let mgr = Arc::clone(&mgr);
            async move {
                let req = unwrap_request(&params);
                let session_id = value_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?;
                let mode_id =
                    value_str(req, &["modeId", "mode_id", "presetId", "preset_id", "agentType"])
                        .ok_or_else(|| "Missing 'modeId' parameter".to_string())?;
                mgr.update_session_mode(session_id, mode_id).await
            }
        });
    }

    for cmd in ["set_session_permission_mode", "update_session_permission_mode"] {
        let mgr = Arc::clone(&manager);
        router.register(cmd, move |params, _events| {
            let mgr = Arc::clone(&mgr);
            async move {
                let req = unwrap_request(&params);
                let session_id = value_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?;
                let raw_mode = req.get("mode").and_then(Value::as_str).map(str::trim);
                let mode = match raw_mode {
                    None | Some("") => None,
                    Some(v) => Some(
                        DaemonPermissionMode::parse(v)
                            .ok_or_else(|| format!("unsupported permission mode: {v}"))?,
                    ),
                };
                mgr.permission_broker.set_session_mode(session_id, mode);
                mgr.sync_acp_session_permission_mode(session_id, mode);

                let workspace_id = value_str(req, &["workspaceId", "workspace_id"]);
                let workspace_path = value_str(req, &["workspacePath", "workspace_path"]);
                let remote_connection_id =
                    value_str(req, &["remoteConnectionId", "remote_connection_id"]);
                let remote_ssh_host = value_str(req, &["remoteSshHost", "remote_ssh_host"]);
                mgr.persist_session_permission_mode(
                    session_id,
                    workspace_id,
                    workspace_path,
                    remote_connection_id,
                    remote_ssh_host,
                    mode,
                )
                .await?;

                let turn_id = value_str(req, &["turnId", "turn_id"]);
                if let Some(tid) = turn_id {
                    mgr.permission_broker
                        .clear_active_turn_mode(session_id, Some(tid));
                    if let Some(bridge) = mgr.acp_bridge.lock().ok().and_then(|slot| slot.clone()) {
                        bridge.set_user_turn_mode(session_id, tid, None);
                    }
                }
                to_json_value(mgr.permission_mode_response(session_id, turn_id))
            }
        });
    }

    {
        let mgr = Arc::clone(&manager);
        router.register("update_active_turn_permission_mode", move |params, _events| {
            let mgr = Arc::clone(&mgr);
            async move {
                let req = unwrap_request(&params);
                let session_id = value_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?;
                let turn_id = value_str(req, &["turnId", "turn_id"])
                    .ok_or_else(|| "Missing 'turnId' parameter".to_string())?;
                let raw_mode = req.get("mode").and_then(Value::as_str).map(str::trim);
                let mode = match raw_mode {
                    None | Some("") => None,
                    Some(v) => Some(
                        DaemonPermissionMode::parse(v)
                            .ok_or_else(|| format!("unsupported permission mode: {v}"))?,
                    ),
                };
                mgr.permission_broker
                    .set_active_turn_mode(session_id, turn_id, mode);
                if let Some(bridge) = mgr.acp_bridge.lock().ok().and_then(|slot| slot.clone()) {
                    bridge.set_user_turn_mode(session_id, turn_id, crate::acp_bridge::map_daemon_permission_mode_to_acp(mode));
                }
                to_json_value(SessionPermissionModeResponse {
                    mode: mgr.permission_broker.session_mode(session_id),
                    turn_mode: mgr.permission_broker.active_turn_mode(session_id, turn_id),
                    active_turn_id: Some(turn_id.to_string()),
                })
            }
        });
    }

    {
        let mgr = Arc::clone(&manager);
        router.register("get_session_permission_mode", move |params, _events| {
            let mgr = Arc::clone(&mgr);
            async move {
                let req = unwrap_request(&params);
                let session_id = value_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?;
                let turn_id = value_str(req, &["turnId", "turn_id"]);
                let workspace_id = value_str(req, &["workspaceId", "workspace_id"]);
                let workspace_path = value_str(req, &["workspacePath", "workspace_path"]);
                let remote_connection_id =
                    value_str(req, &["remoteConnectionId", "remote_connection_id"]);
                let remote_ssh_host = value_str(req, &["remoteSshHost", "remote_ssh_host"]);

                let effective_mode = match mgr.permission_broker.session_mode(session_id) {
                    Some(mode) => Some(mode),
                    None => {
                        let persisted = mgr
                            .read_persisted_session_permission_mode(
                                session_id,
                                workspace_id,
                                workspace_path,
                                remote_connection_id,
                                remote_ssh_host,
                            )
                            .await;
                        if let Some(mode) = persisted {
                            mgr.permission_broker.set_session_mode(session_id, Some(mode));
                        }
                        persisted
                    }
                };
                if let Some(mode) = effective_mode {
                    mgr.sync_acp_session_permission_mode(session_id, Some(mode));
                }

                to_json_value(mgr.permission_mode_response(session_id, turn_id))
            }
        });
    }

    {
        let mgr = Arc::clone(&manager);
        router.register("grant_session_permission", move |params, _events| {
            let mgr = Arc::clone(&mgr);
            async move {
                let req = unwrap_request(&params);
                let session_id = value_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?;
                let tool_name =
                    value_str(req, &["toolName", "tool_name", "action", "tool"]).unwrap_or("*");
                let resource_pattern = value_str(
                    req,
                    &["resourcePattern", "resource_pattern", "pattern", "resource"],
                )
                .map(ToString::to_string);
                let allow = value_bool(req, &["allow"]).unwrap_or(true);
                let grant = mgr.permission_broker.grant_permission(
                    session_id,
                    tool_name,
                    resource_pattern,
                    allow,
                );
                to_json_value(grant)
            }
        });
    }

    {
        let mgr = Arc::clone(&manager);
        router.register("revoke_session_permission", move |params, _events| {
            let mgr = Arc::clone(&mgr);
            async move {
                let req = unwrap_request(&params);
                let session_id = value_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?;
                let grant_id = value_str(req, &["grantId", "grant_id", "id"]);
                let tool_name = value_str(req, &["toolName", "tool_name", "action", "tool"]);
                let resource_pattern = value_str(
                    req,
                    &["resourcePattern", "resource_pattern", "pattern", "resource"],
                );
                let revoked = mgr.permission_broker.revoke_permission(
                    session_id,
                    grant_id,
                    tool_name,
                    resource_pattern,
                );
                Ok(json!({
                    "sessionId": session_id,
                    "revoked": revoked,
                }))
            }
        });
    }

    {
        let mgr = Arc::clone(&manager);
        router.register("list_session_permissions", move |params, _events| {
            let mgr = Arc::clone(&mgr);
            async move {
                let req = unwrap_request(&params);
                let session_id = value_str(req, &["sessionId", "session_id"])
                    .ok_or_else(|| "Missing 'sessionId' parameter".to_string())?;
                let mode = mgr.permission_broker.session_mode(session_id);
                let grants = mgr.permission_broker.list_grants(session_id);
                Ok(json!({
                    "sessionId": session_id,
                    "mode": mode,
                    "grants": grants,
                }))
            }
        });
    }
}

// ============================================================================
// 7. Unit Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use crate::system::AccountIdentityStore;

    fn make_temp_base(label: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "flint-daemon-kernel-{label}-{}-{}",
            std::process::id(),
            uuid::Uuid::new_v4().simple()
        ));
        let _ = fs::create_dir_all(&dir);
        dir
    }

    async fn seed_test_config(config_store: &ConfigStore, events: &DaemonEventBus) {
        let ai_cfg = json!({
            "models": [
                {
                    "id": "gpt-primary",
                    "name": "GPT Primary",
                    "provider": "openai-responses",
                    "model_name": "gpt-5.4",
                    "base_url": "https://api.openai.com/v1",
                    "api_key": "sk-test-openai",
                    "enabled": true,
                    "context_window": 200000,
                    "max_tokens": 8192,
                    "reasoning": { "default_preset": "high" }
                },
                {
                    "id": "claude-sonnet",
                    "name": "Claude Sonnet",
                    "provider": "anthropic",
                    "model_name": "claude-sonnet-4-5",
                    "base_url": "https://api.anthropic.com",
                    "api_key": "sk-test-anthropic",
                    "enabled": true,
                    "context_window": 200000
                },
                {
                    "id": "gemini-pro",
                    "name": "Gemini Pro",
                    "provider": "gemini",
                    "model_name": "gemini-2.5-pro",
                    "base_url": "https://generativelanguage.googleapis.com/v1beta",
                    "api_key": "sk-test-gemini",
                    "enabled": true
                },
                {
                    "id": "disabled-model",
                    "name": "Disabled",
                    "provider": "openai",
                    "model_name": "gpt-disabled",
                    "enabled": false
                }
            ],
            "default_models": {
                "primary": "gpt-primary",
                "fast": "claude-sonnet"
            },
            "providers": {
                "deepseek": {
                    "provider": "openai-chat",
                    "base_url": "https://api.deepseek.com/v1",
                    "api_key": "sk-test-deepseek"
                }
            },
            "proxy": {
                "enabled": true,
                "url": "http://127.0.0.1:7890",
                "username": "alice"
            }
        });
        config_store.set_path("ai", ai_cfg, events).await.unwrap();
    }

    fn build_test_manager(base: &Path) -> (Arc<ConfigStore>, Arc<DaemonKernelManager>) {
        let config_store = Arc::new(ConfigStore::new(base.join("config").join("app.json")));
        let workspace_store = Arc::new(WorkspaceStore::new(base.join("workspaces.json")));
        let session_store = Arc::new(SessionStore::new(base.join("sessions")));
        let manager = Arc::new(DaemonKernelManager::new(
            base.to_path_buf(),
            Arc::clone(&config_store),
            workspace_store,
            session_store,
        ));
        (config_store, manager)
    }

    #[tokio::test]
    async fn presets_discovery_returns_builtin_presets() {
        let base = make_temp_base("presets");
        let (_cfg, manager) = build_test_manager(&base);
        let mut router = DaemonRouter::new();
        register_kernel_commands(&mut router, manager);
        let events = DaemonEventBus::new(32);

        let resp = router
            .dispatch("flint_kernel_list_presets", json!({}), events)
            .await;
        assert!(resp.error.is_none(), "unexpected error: {:?}", resp.error);
        let presets: Vec<HarnessPresetInfo> =
            serde_json::from_value(resp.result.unwrap()).unwrap();
        let ids: Vec<&str> = presets.iter().map(|p| p.id.as_str()).collect();
        assert!(ids.contains(&"standard"));
        assert!(ids.contains(&"freehand"));
        assert!(ids.contains(&"code"));
        assert!(ids.contains(&"verify"));
        assert!(ids.contains(&"research"));
        assert!(ids.contains(&"creator"));

        let _ = fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn model_catalog_resolves_models_defaults_providers_and_proxy_from_config() {
        let base = make_temp_base("catalog");
        let config_store = Arc::new(ConfigStore::new(base.join("config").join("app.json")));
        let events = DaemonEventBus::new(32);
        seed_test_config(&config_store, &events).await;

        let catalog = DaemonModelCatalog::new(Arc::clone(&config_store));

        let listed = catalog.list_models().await;
        assert_eq!(listed.len(), 3, "disabled model must be filtered out");
        assert_eq!(
            catalog.default_model_id().await.as_deref(),
            Some("gpt-primary")
        );

        let primary = catalog.resolve_model("primary").await.unwrap();
        assert_eq!(primary.id, "gpt-primary");
        assert_eq!(primary.provider, ProviderKind::OpenAiResponses);
        assert_eq!(primary.api_key.as_deref(), Some("sk-test-openai"));
        assert_eq!(primary.default_reasoning_effort.as_deref(), Some("high"));
        assert_eq!(primary.proxy_url.as_deref(), Some("http://127.0.0.1:7890"));
        assert_eq!(primary.proxy_username.as_deref(), Some("alice"));

        let fast = catalog.resolve_model("fast").await.unwrap();
        assert_eq!(fast.id, "claude-sonnet");
        assert_eq!(fast.provider, ProviderKind::Anthropic);

        let gemini = catalog.resolve_model("gemini-2.5-pro").await.unwrap();
        assert_eq!(gemini.provider, ProviderKind::GeminiNative);

        let provider_model = catalog.resolve_model("deepseek/deepseek-reasoner").await.unwrap();
        assert_eq!(provider_model.provider, ProviderKind::OpenAiChat);
        assert_eq!(provider_model.model_name, "deepseek-reasoner");
        assert_eq!(provider_model.api_base, "https://api.deepseek.com/v1");
        assert_eq!(provider_model.api_key.as_deref(), Some("sk-test-deepseek"));

        assert!(catalog.resolve_model("disabled-model").await.is_none());
        assert!(catalog.resolve_model("nonexistent-model").await.is_none());

        assert_eq!(
            ProviderKind::from_catalog_provider("responses"),
            Some(ProviderKind::OpenAiResponses)
        );
        assert_eq!(
            ProviderKind::from_catalog_provider("claude"),
            Some(ProviderKind::Anthropic)
        );
        assert_eq!(
            ProviderKind::from_catalog_provider("google"),
            Some(ProviderKind::GeminiNative)
        );
        assert_eq!(
            ProviderKind::from_catalog_provider("openai"),
            Some(ProviderKind::OpenAiChat)
        );

        let _ = fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn kernel_session_lifecycle_open_tree_switch_preset_model_branch_and_list() {
        let base = make_temp_base("session-lifecycle");
        let workdir = base.join("repo");
        fs::create_dir_all(&workdir).unwrap();
        let (config_store, manager) = build_test_manager(&base);
        let events = DaemonEventBus::new(64);
        seed_test_config(&config_store, &events).await;

        let mut rx = events.subscribe();
        let mut router = DaemonRouter::new();
        register_kernel_commands(&mut router, Arc::clone(&manager));

        // 1. Open session
        let open_resp = router
            .dispatch(
                "flint_kernel_open_session",
                json!({
                    "request": {
                        "sessionId": "sess-alpha",
                        "workspacePath": workdir.to_string_lossy(),
                        "presetId": "standard",
                        "modelId": "gpt-primary"
                    }
                }),
                events.clone(),
            )
            .await;
        assert!(open_resp.error.is_none(), "{:?}", open_resp.error);
        let summary: KernelSessionSummary =
            serde_json::from_value(open_resp.result.unwrap()).unwrap();
        assert_eq!(summary.session_id, "sess-alpha");
        assert_eq!(summary.preset_id, "standard");
        assert_eq!(summary.model, "gpt-5.4");
        assert_eq!(summary.provider, "openai-responses");
        assert!(base
            .join("kernel_sessions")
            .join("sess-alpha")
            .join("session.jsonl")
            .is_file());

        // 2. Inspect tree
        let tree_resp = router
            .dispatch(
                "flint_kernel_get_tree",
                json!({ "request": { "sessionId": "sess-alpha" } }),
                events.clone(),
            )
            .await;
        assert!(tree_resp.error.is_none(), "{:?}", tree_resp.error);
        let tree_nodes: Vec<TreeNodeSummary> =
            serde_json::from_value(tree_resp.result.unwrap()).unwrap();
        assert!(!tree_nodes.is_empty());
        let root_id = tree_nodes[0].id.clone();

        // 3. Switch preset -> freehand
        let preset_resp = router
            .dispatch(
                "flint_kernel_switch_preset",
                json!({ "request": { "sessionId": "sess-alpha", "presetId": "freehand" } }),
                events.clone(),
            )
            .await;
        assert!(preset_resp.error.is_none(), "{:?}", preset_resp.error);
        let preset_summary: KernelSessionSummary =
            serde_json::from_value(preset_resp.result.unwrap()).unwrap();
        assert_eq!(preset_summary.preset_id, "freehand");

        // 4. Switch model -> claude-sonnet
        let model_resp = router
            .dispatch(
                "flint_kernel_switch_model",
                json!({ "request": { "sessionId": "sess-alpha", "modelId": "claude-sonnet" } }),
                events.clone(),
            )
            .await;
        assert!(model_resp.error.is_none(), "{:?}", model_resp.error);
        let model_summary: KernelSessionSummary =
            serde_json::from_value(model_resp.result.unwrap()).unwrap();
        assert_eq!(model_summary.model, "claude-sonnet-4-5");
        assert_eq!(model_summary.provider, "anthropic");

        // 5. Switch branch back to root
        let branch_resp = router
            .dispatch(
                "flint_kernel_switch_branch",
                json!({
                    "request": {
                        "sessionId": "sess-alpha",
                        "targetEntryId": root_id,
                        "branchSummary": "rewind test"
                    }
                }),
                events.clone(),
            )
            .await;
        assert!(branch_resp.error.is_none(), "{:?}", branch_resp.error);

        // 6. Steer, follow-up, cancel
        let steer_resp = router
            .dispatch(
                "flint_kernel_steer_turn",
                json!({ "request": { "sessionId": "sess-alpha", "text": "focus on tests" } }),
                events.clone(),
            )
            .await;
        assert!(steer_resp.error.is_none());
        assert!(steer_resp.result.unwrap().as_str().is_some_and(|s| !s.is_empty()));

        let followup_resp = router
            .dispatch(
                "flint_kernel_queue_follow_up",
                json!({ "request": { "sessionId": "sess-alpha", "text": "then summarize" } }),
                events.clone(),
            )
            .await;
        assert!(followup_resp.error.is_none());

        let cancel_resp = router
            .dispatch(
                "flint_kernel_cancel_turn",
                json!({ "request": { "sessionId": "sess-alpha" } }),
                events.clone(),
            )
            .await;
        assert!(cancel_resp.error.is_none());

        // 7. List sessions (live)
        let list_resp = router
            .dispatch("flint_kernel_list_sessions", json!({}), events.clone())
            .await;
        assert!(list_resp.error.is_none());
        let listed: Vec<KernelSessionSummary> =
            serde_json::from_value(list_resp.result.unwrap()).unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].session_id, "sess-alpha");

        // 8. List sessions on a cold manager reads persisted JSONL from disk
        let (_cfg2, cold_manager) = build_test_manager(&base);
        let cold_listed = cold_manager.list_sessions().await;
        assert_eq!(cold_listed.len(), 1);
        assert_eq!(cold_listed[0].session_id, "sess-alpha");
        assert!(cold_listed[0].entry_count >= 2);

        // 9. Verify mode-switched and branch-switched events arrived on DaemonEventBus
        let mut emitted_names = Vec::new();
        while let Ok(env) = rx.try_recv() {
            emitted_names.push(env.event);
        }
        assert!(emitted_names.contains(&"flint-kernel://mode-switched".to_string()));
        assert!(emitted_names.contains(&"flint-kernel://branch-switched".to_string()));

        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn event_bridge_translates_kernel_events_into_agentic_payloads_on_bus() {
        let bus = DaemonEventBus::new(64);
        let mut rx = bus.subscribe();
        let bridge = DaemonEventBridge::new("sess-bridge", bus);

        bridge.set_next_turn_metadata(TurnStartMetadata {
            user_input: "hello kernel".to_string(),
            workspace_path: Some("/repo".to_string()),
            workspace_id: Some("ws-1".to_string()),
            ..Default::default()
        });

        bridge.emit(KernelEvent::TurnStarted {
            manual_compaction: false,
            session_id: "sess-bridge".into(),
            turn_id: "turn-1".into(),
            turn_index: 1,
        });
        bridge.emit(KernelEvent::ModelRoundStarted {
            turn_id: "turn-1".into(),
            round_index: 1,
            model: "claude-sonnet-4-5".into(),
            provider: ProviderKind::Anthropic,
        });
        bridge.emit(KernelEvent::Stream(StreamEvent::ReasoningDelta(
            "thinking...".into(),
        )));
        bridge.emit(KernelEvent::Stream(StreamEvent::ReasoningPartDone));
        bridge.emit(KernelEvent::Stream(StreamEvent::TextDelta("answer".into())));
        bridge.emit(KernelEvent::ToolStarted {
            call_id: "call-1".into(),
            tool_name: "Read".into(),
            effective_tool_name: None,
            input: json!({ "path": "README.md" }),
            description: "Read README.md".into(),
        });
        bridge.emit(KernelEvent::ToolProgress {
            call_id: "call-1".into(),
            tool_name: "Read".into(),
            message: "reading".into(),
            percentage: Some(50.0),
        });
        bridge.emit(KernelEvent::ToolStreamChunk {
            call_id: "call-1".into(),
            tool_name: "Read".into(),
            data: json!({ "chunk": "line1" }),
        });
        bridge.emit(KernelEvent::ToolCompleted {
            call_id: "call-1".into(),
            tool_name: "Read".into(),
            effective_tool_name: None,
            duration_ms: 15,
            result_text: "ok".into(),
            structured_result: None,
            output_path: None,
            blocked: false,
            is_error: false,
        });
        bridge.emit(KernelEvent::UsageUpdated {
            model_config_id: Some("cfg-bridge".into()),
            reported_total_tokens: Some(125),
            cached_tokens_available: true,
            cache_write_tokens: 3,
            is_subagent: false,
            input_tokens: 100,
            cached_tokens: 40,
            output_tokens: 25,
            reasoning_tokens: 10,
            context_tokens: 125,
            context_window: Some(200_000),
            compression_threshold: Some(160_000),
            total_cost_usd: 0.001,
            cost_known: true,
        });
        bridge.emit(KernelEvent::SteeringInjected {
            steering_id: "steer-1".into(),
            text: "adjust plan".into(),
        });
        bridge.emit(KernelEvent::CompactionStarted {
            compression_id: "cmp-a".into(), context_window: 200_000,
            tokens_before: 180_000,
            reason: "auto".into(),
        });
        bridge.emit(KernelEvent::CompactionCompleted {
            tokens_before: 180_000,
            tokens_after_est: 40_000, summary: "summary".into(), count: 1,
            receipt: flint_kernel::session_tree::CompactionReceipt {
                id: "cmp-a".into(), trigger: "threshold".into(), turn_index: 0, context_window: 200_000,
                tokens_after: 40_000, summary_source: "model".into(), duration_ms: 1,
            },
        });
        bridge.emit(KernelEvent::BranchSwitched {
            new_leaf_id: "e_leaf".into(),
        });
        bridge.emit(KernelEvent::ModeSwitched {
            from_preset: "standard".into(),
            to_preset: "code".into(),
        });
        bridge.emit(KernelEvent::TurnCompleted {
            session_id: "sess-bridge".into(),
            turn_id: "turn-1".into(),
            status: "completed".into(),
            summary: "answer".into(),
        });

        let mut received = Vec::new();
        while let Ok(env) = rx.try_recv() {
            received.push(env);
        }
        let names: Vec<&str> = received.iter().map(|e| e.event.as_str()).collect();
        assert_eq!(
            names,
            vec![
                "agentic://dialog-turn-started",
                "agentic://session-state-changed",
                "agentic://model-round-started",
                "agentic://text-chunk",
                "agentic://text-chunk",
                "agentic://text-chunk",
                "agentic://tool-event",
                "agentic://tool-event",
                "agentic://tool-event",
                "agentic://tool-event",
                "agentic://token-usage-updated",
                "agentic://user-steering-injected",
                "agentic://context-compression-started",
                "agentic://context-compression-completed",
                "flint-kernel://branch-switched",
                "agentic://session-history-changed",
                "flint-kernel://mode-switched",
                "agentic://model-round-completed",
                "agentic://dialog-turn-completed",
                "agentic://session-state-changed",
                "agentic://session-history-changed",
            ]
        );
        assert_eq!(received[0].payload["userInput"], "hello kernel");
        assert_eq!(received[1].payload["newState"], "Processing");
        assert_eq!(received[3].payload["contentType"], "thinking");
        assert_eq!(received[4].payload["isThinkingEnd"], true);
        assert_eq!(received[5].payload["text"], "answer");
        assert_eq!(received[6].payload["toolEvent"]["event_type"], "Started");
        assert_eq!(received[9].payload["toolEvent"]["event_type"], "Completed");
        let cmp_started_id = received[12].payload["compressionId"]
            .as_str()
            .expect("compressionId on started");
        assert_eq!(
            received[13].payload["compressionId"].as_str(),
            Some(cmp_started_id)
        );
        assert_eq!(received[15].payload["settledTurnId"], Value::Null);
        assert_eq!(received[18].payload["success"], true);
        assert_eq!(received[18].payload["finishReason"], "complete");
        assert_eq!(received[19].payload["newState"], "Idle");
        assert_eq!(received[20].payload["settledTurnId"], "turn-1");
    }

    #[tokio::test]
    async fn permission_broker_interactive_allow_deny_grants_and_user_input() {
        let base = make_temp_base("permissions");
        let (_cfg, manager) = build_test_manager(&base);
        let events = DaemonEventBus::new(64);
        let mut rx = events.subscribe();

        let mut router = DaemonRouter::new();
        register_kernel_commands(&mut router, Arc::clone(&manager));

        let publisher: RawEventPublisher = {
            let bus = events.clone();
            Arc::new(move |name, payload| bus.emit(name, payload))
        };
        let port = Arc::new(DaemonPermissionPort::new(
            "sess-perm",
            manager.permission_broker().clone(),
            Arc::clone(&publisher),
        ));

        // 1. Interactive allow via `confirm_tool_execution`
        let p1 = Arc::clone(&port);
        let auth_task = tokio::spawn(async move {
            p1.authorize(PermissionRequest {
                call_id: "call-allow".into(),
                tool_name: "ExecCommand".into(),
                description: "Run build".into(),
                intents: vec![PermissionIntent::ExecShell {
                    command: "rm -rf target".into(),
                    workdir: "/repo".into(),
                }],
                policy: BashPermissionPolicy::AlwaysAsk,
            })
            .await
        });

        tokio::task::yield_now().await;
        let pending_resp = router
            .dispatch(
                "get_pending_permission_requests",
                json!({ "request": { "sessionId": "sess-perm" } }),
                events.clone(),
            )
            .await;
        assert!(pending_resp.error.is_none());
        let pending_list = pending_resp.result.unwrap();
        assert_eq!(pending_list.as_array().unwrap().len(), 1);
        assert_eq!(pending_list[0]["requestId"], "call-allow");

        let confirm_resp = router
            .dispatch(
                "confirm_tool_execution",
                json!({ "request": { "toolCallId": "call-allow" } }),
                events.clone(),
            )
            .await;
        assert!(confirm_resp.error.is_none());
        assert_eq!(confirm_resp.result.unwrap()["resolved"], true);
        assert_eq!(auth_task.await.unwrap(), ApprovalDecision::Allow);

        // Verify expected permission events were emitted
        let mut event_names = HashSet::new();
        while let Ok(env) = rx.try_recv() {
            event_names.insert(env.event);
        }
        assert!(event_names.contains("flint://kernel-permission-requested"));
        assert!(event_names.contains("agentic://tool-confirmation-required"));
        assert!(event_names.contains("permission://event"));

        // 2. Interactive deny via `reject_tool_execution`
        let p2 = Arc::clone(&port);
        let deny_task = tokio::spawn(async move {
            p2.authorize(PermissionRequest {
                call_id: "call-deny".into(),
                tool_name: "Write".into(),
                description: "Overwrite file".into(),
                intents: vec![PermissionIntent::WritePath {
                    path: "Cargo.toml".into(),
                }],
                policy: BashPermissionPolicy::AlwaysAsk,
            })
            .await
        });
        tokio::task::yield_now().await;
        let reject_resp = router
            .dispatch(
                "reject_tool_execution",
                json!({ "request": { "callId": "call-deny", "reason": "unsafe" } }),
                events.clone(),
            )
            .await;
        assert!(reject_resp.error.is_none());
        assert_eq!(
            deny_task.await.unwrap(),
            ApprovalDecision::Deny("unsafe".to_string())
        );

        // 2b. Interactive resolve via `flint_kernel_resolve_permission`
        let p2b = Arc::clone(&port);
        let kernel_resolve_task = tokio::spawn(async move {
            p2b.authorize(PermissionRequest {
                call_id: "call-kernel-resolve".into(),
                tool_name: "Delete".into(),
                description: "Delete temp file".into(),
                intents: vec![PermissionIntent::DeletePath {
                    path: "tmp.log".into(),
                }],
                policy: BashPermissionPolicy::AlwaysAsk,
            })
            .await
        });
        tokio::task::yield_now().await;
        let kres_resp = router
            .dispatch(
                "flint_kernel_resolve_permission",
                json!({
                    "request": {
                        "callId": "call-kernel-resolve",
                        "allow": true
                    }
                }),
                events.clone(),
            )
            .await;
        assert!(kres_resp.error.is_none());
        assert_eq!(kres_resp.result, Some(Value::Bool(true)));
        assert_eq!(kernel_resolve_task.await.unwrap(), ApprovalDecision::Allow);

        // 3. Interactive `respond_to_permission_request` with reply = "always" creates grant
        let p3 = Arc::clone(&port);
        let always_task = tokio::spawn(async move {
            p3.authorize(PermissionRequest {
                call_id: "call-always".into(),
                tool_name: "Edit".into(),
                description: "Edit file".into(),
                intents: vec![PermissionIntent::WritePath {
                    path: "src/main.rs".into(),
                }],
                policy: BashPermissionPolicy::AlwaysAsk,
            })
            .await
        });
        tokio::task::yield_now().await;
        let resp_always = router
            .dispatch(
                "respond_to_permission_request",
                json!({ "request": { "requestId": "call-always", "reply": "always" } }),
                events.clone(),
            )
            .await;
        assert!(resp_always.error.is_none());
        assert_eq!(always_task.await.unwrap(), ApprovalDecision::Allow);

        // Subsequent Edit call auto-allows without blocking thanks to the session grant!
        let auto_decision = port
            .authorize(PermissionRequest {
                call_id: "call-auto-via-grant".into(),
                tool_name: "Edit".into(),
                description: "Edit another file".into(),
                intents: vec![PermissionIntent::WritePath {
                    path: "src/lib.rs".into(),
                }],
                policy: BashPermissionPolicy::AlwaysAsk,
            })
            .await;
        assert_eq!(auto_decision, ApprovalDecision::Allow);

        // 4. List, grant, revoke, and set_session_permission_mode
        let list_grants = router
            .dispatch(
                "list_session_permissions",
                json!({ "request": { "sessionId": "sess-perm" } }),
                events.clone(),
            )
            .await;
        assert_eq!(list_grants.result.unwrap()["grants"].as_array().unwrap().len(), 1);

        let revoke_resp = router
            .dispatch(
                "revoke_session_permission",
                json!({ "request": { "sessionId": "sess-perm", "toolName": "Edit" } }),
                events.clone(),
            )
            .await;
        assert_eq!(revoke_resp.result.unwrap()["revoked"], 1);

        let mode_resp = router
            .dispatch(
                "set_session_permission_mode",
                json!({ "request": { "sessionId": "sess-perm", "mode": "read_only" } }),
                events.clone(),
            )
            .await;
        assert_eq!(mode_resp.result.unwrap()["mode"], "read_only");

        let blocked_in_ro = port
            .authorize(PermissionRequest {
                call_id: "call-ro-write".into(),
                tool_name: "Write".into(),
                description: "Write in read-only".into(),
                intents: vec![PermissionIntent::WritePath {
                    path: "foo.txt".into(),
                }],
                policy: BashPermissionPolicy::AutoApprove,
            })
            .await;
        assert!(matches!(blocked_in_ro, ApprovalDecision::Deny(_)));

        // 5. Interactive UserInputPort + submit_user_answer + interaction snapshot
        let user_port = Arc::new(DaemonUserInputPort::new(
            "sess-perm",
            manager.user_input_broker().clone(),
            publisher,
        ));
        let u1 = Arc::clone(&user_port);
        let q_task = tokio::spawn(async move {
            u1.ask_user(UserQuestionRequest {
                call_id: "q-1".into(),
                questions: vec![UserQuestionItem {
                    question: "Proceed?".into(),
                    options: Vec::new(),
                    multi_select: false,
                }],
            })
            .await
        });
        tokio::task::yield_now().await;

        let snap = router
            .dispatch(
                "get_session_interaction_snapshot",
                json!({ "request": { "sessionId": "sess-perm" } }),
                events.clone(),
            )
            .await;
        assert_eq!(
            snap.result.unwrap()["userQuestions"]["questions"]
                .as_array()
                .unwrap()
                .len(),
            1
        );

        let ans_resp = router
            .dispatch(
                "submit_user_answer",
                json!({
                    "request": {
                        "toolId": "q-1",
                        "answers": { "0": "yes" }
                    }
                }),
                events.clone(),
            )
            .await;
        assert!(ans_resp.error.is_none());
        let q_out = q_task.await.unwrap().unwrap();
        assert!(!q_out.cancelled);
        assert_eq!(q_out.answers.get("0"), Some(&json!("yes")));

        let _ = fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn flowchat_session_model_mode_and_control_commands_work() {
        let base = make_temp_base("flowchat-controls");
        let workdir = base.join("ws");
        fs::create_dir_all(&workdir).unwrap();
        let (config_store, manager) = build_test_manager(&base);
        let events = DaemonEventBus::new(32);
        seed_test_config(&config_store, &events).await;

        let mut router = DaemonRouter::new();
        register_kernel_commands(&mut router, Arc::clone(&manager));

        // Pre-configure with an advertised ID; budget-based catalogs need not
        // contain the literal "medium". The ACK and the open must agree.
        let preset = manager
            .catalog
            .reasoning_preset_support("claude-sonnet")
            .await
            .supported_presets
            .unwrap()
            .into_iter()
            .find(|id| id != "off")
            .expect("advertised effort");
        let m1 = router
            .dispatch(
                "update_session_model_selection",
                json!({
                    "request": {
                        "sessionId": "sess-fc",
                        "selection": {
                            "modelId": "claude-sonnet",
                            "reasoningPreset": preset
                        }
                    }
                }),
                events.clone(),
            )
            .await;
        assert!(m1.error.is_none(), "{:?}", m1.error);
        assert_eq!(m1.result.unwrap()["reasoningPreset"], preset);

        let mode1 = router
            .dispatch(
                "update_session_mode",
                json!({ "request": { "sessionId": "sess-fc", "modeId": "research" } }),
                events.clone(),
            )
            .await;
        assert!(mode1.error.is_none(), "{:?}", mode1.error);

        // Open via ensure_coordinator_session -> picks up pre-configured model & mode!
        let ensured = router
            .dispatch(
                "ensure_coordinator_session",
                json!({
                    "request": {
                        "sessionId": "sess-fc",
                        "workspacePath": workdir.to_string_lossy()
                    }
                }),
                events.clone(),
            )
            .await;
        assert!(ensured.error.is_none(), "{:?}", ensured.error);
        let summary: KernelSessionSummary =
            serde_json::from_value(ensured.result.unwrap()).unwrap();
        assert_eq!(summary.preset_id, "research");
        assert_eq!(summary.model, "claude-sonnet-4-5");
        assert_eq!(summary.provider, "anthropic");

        let session = Arc::clone(manager.sessions.get("sess-fc").unwrap().value());
        assert_eq!(
            session.lock().await.config().reasoning_effort.as_deref(),
            Some(preset.as_str())
        );

        // Hot-swap model via update_session_model
        let m2 = router
            .dispatch(
                "update_session_model",
                json!({
                    "request": {
                        "sessionId": "sess-fc",
                        "modelName": "gemini-pro"
                    }
                }),
                events.clone(),
            )
            .await;
        assert!(m2.error.is_none(), "{:?}", m2.error);

        // Steer & cancel via FlowChat commands
        let steer = router
            .dispatch(
                "steer_dialog_turn",
                json!({
                    "request": {
                        "sessionId": "sess-fc",
                        "dialogTurnId": "t-1",
                        "content": "switch approach"
                    }
                }),
                events.clone(),
            )
            .await;
        assert!(steer.error.is_none(), "{:?}", steer.error);
        assert_eq!(steer.result.unwrap()["success"], true);

        let cancel = router
            .dispatch(
                "cancel_dialog_turn",
                json!({ "request": { "sessionId": "sess-fc", "dialogTurnId": "t-1" } }),
                events.clone(),
            )
            .await;
        assert!(cancel.error.is_none(), "{:?}", cancel.error);

        let interrupt = router
            .dispatch(
                "interrupt_dialog_turn",
                json!({ "request": { "sessionId": "sess-fc", "dialogTurnId": "t-1" } }),
                events.clone(),
            )
            .await;
        assert!(interrupt.error.is_none(), "{:?}", interrupt.error);

        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn zero_command_collisions_with_all_other_daemon_packs() {
        let base = make_temp_base("no-collisions");
        let config_store = Arc::new(ConfigStore::new(base.join("config").join("app.json")));
        let workspace_store = Arc::new(WorkspaceStore::new(base.join("workspaces.json")));
        let session_store = Arc::new(SessionStore::new(base.join("sessions")));
        let identity_store = Arc::new(AccountIdentityStore::new(
            base.join("account_identity.json"),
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
        crate::sessions::register_session_commands(&mut existing_router, Arc::clone(&session_store));
        crate::system::register_system_commands(&mut existing_router, identity_store);
        crate::terminal::register_terminal_commands(
            &mut existing_router,
            Arc::new(crate::terminal::TerminalManager::new()),
        );
        crate::extensions::register_extension_commands(
            &mut existing_router,
            Arc::new(crate::extensions::ExtensionsStore::new(
                base.clone(),
                Arc::clone(&config_store),
            )),
        );
        crate::flint_native::register_flint_native_commands(
            &mut existing_router,
            Arc::new(crate::flint_native::FlintNativeStore::new(base.clone())),
        );
        crate::ai_tools::register_ai_tools_commands(
            &mut existing_router,
            Arc::new(crate::ai_tools::AiToolsStore::new(
                base.clone(),
                Arc::clone(&config_store),
            )),
        );

        let manager = Arc::new(DaemonKernelManager::new(
            base.clone(),
            config_store,
            workspace_store,
            session_store,
        ));
        let mut kernel_router = DaemonRouter::new();
        register_kernel_commands(&mut kernel_router, manager);

        let existing: HashSet<String> = existing_router
            .registered_commands()
            .into_iter()
            .collect();
        let kernel_cmds: HashSet<String> = kernel_router
            .registered_commands()
            .into_iter()
            .collect();

        let collisions: Vec<String> = existing.intersection(&kernel_cmds).cloned().collect();
        assert!(
            collisions.is_empty(),
            "kernel.rs registered colliding commands: {collisions:?}"
        );
        assert_eq!(kernel_cmds.len(), 41);

        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn retired_streams_require_snapshot_but_live_producers_keep_their_cursor() {
        let mut journals = KernelJournalDirectory::new();
        let live = journals.acquire("child");
        let retired = journals.acquire("retired").snapshot("retired").stream_id;
        for i in 0..3 * RECENT_REPLAY_JOURNALS {
            journals.acquire(&format!("short-{i}"));
        }
        assert!(Arc::ptr_eq(&live, &journals.acquire("child")));
        assert!(journals.lookup("retired").is_none());
        assert!(journals.known.len() <= RECENT_REPLAY_JOURNALS + 2);
        let fresh = journals.acquire("retired");
        assert_ne!(fresh.snapshot("retired").stream_id, retired);
        assert!(matches!(fresh.events_since("retired", &retired, 0), SessionEventBackfill::SnapshotRequired));
    }

    #[tokio::test]
    async fn kernel_close_session_and_idle_lru_eviction_preserve_busy_sessions() {
        let base = make_temp_base("lru-evict");
        let workdir = base.join("ws");
        fs::create_dir_all(&workdir).unwrap();
        let (config_store, manager) = build_test_manager(&base);
        let events = DaemonEventBus::new(64);
        seed_test_config(&config_store, &events).await;

        // Open 35 sessions: session-00 will be made busy by holding a steering queue item,
        // so session-01 and session-02 (the oldest idle ones) must be evicted when cap=32 hits.
        for idx in 0..35 {
            let sid = format!("sess-lru-{idx:02}");
            manager
                .open_session(
                    OpenKernelSessionRequest {
                        session_id: sid.clone(),
                        workspace_path: Some(workdir.to_string_lossy().into_owned()),
                        ..Default::default()
                    },
                    events.clone(),
                )
                .await
                .unwrap();

            manager.bridges.get(&sid).unwrap().emit_raw_event("agentic://text-chunk", json!({
                "sessionId": sid, "turnId": "turn", "roundId": "round", "text": "streamed"
            }));
            if idx == 0 {
                manager
                    .steer_turn(&sid, "keep-busy".to_string(), Vec::new())
                    .unwrap();
            }
        }

        // Busy session-00 must NEVER be evicted.
        assert!(manager.has_session("sess-lru-00"));
        assert!(manager.is_session_busy("sess-lru-00"));
        // Oldest non-busy sessions (01, 02) were evicted to keep idle count <= 32.
        assert!(!manager.has_session("sess-lru-01"));
        assert!(!manager.has_session("sess-lru-02"));
        assert!(manager.has_session("sess-lru-03"));
        assert!(manager.has_session("sess-lru-34"));
        assert_eq!(manager.sessions.len(), MAX_IDLE_CACHED_SESSIONS + 1);

        assert!(!manager.session_event_snapshot("sess-lru-00").events.is_empty());
        assert!(manager.event_journals.lock().unwrap().lookup("sess-lru-01").is_none());
        assert!(manager.session_event_snapshot("sess-lru-01").events.is_empty());

        // `list_sessions` still discovers evicted sessions persisted on disk via spawn_blocking.
        let listed = manager.list_sessions().await;
        assert_eq!(listed.len(), 35);

        // `close_session` evicts all in-memory maps for a session (even a busy one).
        assert!(manager.close_session("sess-lru-00"));
        assert!(!manager.has_session("sess-lru-00"));
        assert!(!manager.queues.contains_key("sess-lru-00"));
        assert!(!manager.bridges.contains_key("sess-lru-00"));
        assert!(!manager.close_session("sess-lru-00"));

        let _ = fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn kernel_rpc_permissions_mailbox_compact_cancel_and_subscribe_replay() {
        let base = make_temp_base("rpc-perm-replay");
        let workdir = base.join("ws");
        fs::create_dir_all(&workdir).unwrap();
        let (config_store, manager) = build_test_manager(&base);
        let events = DaemonEventBus::new(128);
        seed_test_config(&config_store, &events).await;

        let mut router = DaemonRouter::new();
        register_kernel_commands(&mut router, Arc::clone(&manager));

        // Open a session so compact_session & cancel_session can operate on it.
        let opened = router
            .dispatch(
                "flint_kernel_open_session",
                json!({
                    "request": {
                        "sessionId": "sess-k",
                        "workspacePath": workdir.to_string_lossy()
                    }
                }),
                events.clone(),
            )
            .await;
        assert!(opened.error.is_none());

        // `update_session_permission_mode`
        let mode_resp = router
            .dispatch(
                "update_session_permission_mode",
                json!({ "request": { "sessionId": "sess-k", "mode": "ask" } }),
                events.clone(),
            )
            .await;
        assert!(mode_resp.error.is_none());
        assert_eq!(mode_resp.result.unwrap()["mode"], "ask");

        // `grant_session_permission`
        let grant_resp = router
            .dispatch(
                "grant_session_permission",
                json!({
                    "request": {
                        "sessionId": "sess-k",
                        "toolName": "Read",
                        "resourcePattern": "README.md",
                        "allow": true
                    }
                }),
                events.clone(),
            )
            .await;
        assert!(grant_resp.error.is_none());
        assert_eq!(grant_resp.result.unwrap()["toolName"], "Read");

        // Spawn two pending permission requests + one user question.
        let perm_bus = events.clone();
        let port = DaemonPermissionPort::new(
            "sess-k",
            manager.permission_broker().clone(),
            Arc::new(move |ev, payload| perm_bus.emit(ev, payload)),
        );
        let perm_bus_other = events.clone();
        let other_port = DaemonPermissionPort::new(
            "sess-other",
            manager.permission_broker().clone(),
            Arc::new(move |ev, payload| perm_bus_other.emit(ev, payload)),
        );

        let p1 = tokio::spawn({
            let port = Arc::new(port);
            let port_a = Arc::clone(&port);
            async move {
                port_a
                    .authorize(PermissionRequest {
                        call_id: "call-b1".to_string(),
                        tool_name: "Bash".to_string(),
                        description: "run cmd 1".to_string(),
                        intents: vec![PermissionIntent::ExecShell {
                            command: "echo 1".to_string(),
                            workdir: ".".to_string(),
                        }],
                        policy: BashPermissionPolicy::AlwaysAsk,
                    })
                    .await
            }
        });
        let p2 = tokio::spawn(async move {
            other_port
                .authorize(PermissionRequest {
                    call_id: "call-other".to_string(),
                    tool_name: "Write".to_string(),
                    description: "write other".to_string(),
                    intents: vec![PermissionIntent::WritePath {
                        path: "x.txt".to_string(),
                    }],
                    policy: BashPermissionPolicy::AlwaysAsk,
                })
                .await
        });

        let u_bus = events.clone();
        let user_port = DaemonUserInputPort::new(
            "sess-k",
            manager.user_input_broker().clone(),
            Arc::new(move |ev, payload| u_bus.emit(ev, payload)),
        );
        let q_task = tokio::spawn(async move {
            user_port
                .ask_user(UserQuestionRequest {
                    call_id: "q-replay".to_string(),
                    questions: vec![UserQuestionItem {
                        question: "Proceed?".to_string(),
                        options: Vec::new(),
                        multi_select: false,
                    }],
                })
                .await
        });

        // Wait briefly for all three waiters to register.
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;

        // `list_pending_permission_requests`
        let list_pending = router
            .dispatch(
                "list_pending_permission_requests",
                json!({ "request": { "sessionId": "sess-k" } }),
                events.clone(),
            )
            .await;
        assert_eq!(list_pending.result.unwrap().as_array().unwrap().len(), 1);

        // `get_session_interaction_mailbox`
        let mailbox = router
            .dispatch(
                "get_session_interaction_mailbox",
                json!({ "request": { "sessionId": "sess-k" } }),
                events.clone(),
            )
            .await
            .result
            .unwrap();
        assert_eq!(mailbox["permissions"]["requests"].as_array().unwrap().len(), 1);
        assert_eq!(mailbox["userQuestions"]["questions"].as_array().unwrap().len(), 1);
        assert!(manager.is_session_busy("  sess-other ")); // Permission only.
        assert!(!manager.is_session_busy("  missing "));

        // New subscriber reconnects after prompts were already issued -> `subscribe_permission_requests`
        // replays pending requests over the event bus.
        let mut reconnect_rx = events.subscribe();
        let sub_resp = router
            .dispatch(
                "subscribe_permission_requests",
                json!({ "request": { "sessionId": "sess-k" } }),
                events.clone(),
            )
            .await;
        assert!(sub_resp.error.is_none());
        assert_eq!(sub_resp.result, Some(Value::Null));

        let mut replayed = Vec::new();
        while let Ok(env) = reconnect_rx.try_recv() {
            replayed.push(env);
        }
        assert!(replayed.iter().any(|e| {
            e.event == "flint://kernel-permission-requested" && e.payload["callId"] == "call-b1"
        }));
        assert!(!replayed
            .iter()
            .any(|e| e.payload["callId"] == "call-other"));

        // `respond_permission` & `respond_permission_batch` & `submit_user_answers`
        let resp_one = router
            .dispatch(
                "respond_permission",
                json!({ "request": { "requestId": "call-b1", "allow": true } }),
                events.clone(),
            )
            .await;
        assert_eq!(resp_one.result.unwrap()["resolved"], true);
        assert!(matches!(p1.await.unwrap(), ApprovalDecision::Allow));

        let resp_batch = router
            .dispatch(
                "respond_permission_batch",
                json!({ "request": { "requestId": "call-other", "reply": "once" } }),
                events.clone(),
            )
            .await;
        let batch_ids: Vec<String> = serde_json::from_value(resp_batch.result.unwrap()).unwrap();
        assert_eq!(batch_ids, vec!["call-other"]);
        assert!(matches!(p2.await.unwrap(), ApprovalDecision::Allow));
        assert!(manager.is_session_busy(" sess-k ")); // Question only.
        assert!(manager.is_session_busy(" "));

        let ans = router
            .dispatch(
                "submit_user_answers",
                json!({ "request": { "toolId": "q-replay", "answers": { "0": "yes" } } }),
                events.clone(),
            )
            .await;
        assert_eq!(ans.result.unwrap()["resolved"], true);
        assert!(!q_task.await.unwrap().unwrap().cancelled);
        assert!(!manager.is_session_busy(" "));

        // `compact_session` & `cancel_session`
        let compact = router
            .dispatch(
                "compact_session",
                json!({ "request": { "sessionId": "sess-k" } }),
                events.clone(),
            )
            .await;
        assert!(compact.error.is_none(), "{:?}", compact.error);
        assert_eq!(compact.result.unwrap()["success"], true);

        let cancel = router
            .dispatch(
                "cancel_session",
                json!({ "request": { "sessionId": "sess-k" } }),
                events,
            )
            .await;
        assert!(cancel.error.is_none());
        assert!(cancel.result.unwrap().get("cancelled").is_some());

        let _ = fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn ssh_remote_session_refuses_local_workspace_execution() {
        let base = std::env::temp_dir().join(format!(
            "flint-daemon-kernel-ssh-guard-{}-{}",
            std::process::id(),
            uuid::Uuid::new_v4().simple()
        ));
        let config_store = Arc::new(ConfigStore::new(base.join("app.json")));
        let ws_store = Arc::new(WorkspaceStore::new(base.join("ws.json")));
        let session_store = Arc::new(SessionStore::new(base.join("sessions")));
        let manager = Arc::new(DaemonKernelManager::new(
            base.clone(),
            config_store,
            ws_store,
            session_store,
        ));
        let events = DaemonEventBus::new(8);

        let err = manager
            .open_session(
                OpenKernelSessionRequest {
                    session_id: "sess-ssh-1".to_string(),
                    workspace_path: Some("/home/dev/remote-repo".to_string()),
                    workspace_id: None,
                    remote_connection_id: Some("ssh-dev@devbox-01".to_string()),
                    preset_id: None,
                    model_id: None,
                    reasoning_effort: None,
                    service_tier: None,
                    permission_policy: None,
                    assistant_id: None,
                    is_assistant_workspace: None,
                    inject_chief_context: None,
                    legacy_session_dir: None,
                },
                events,
            )
            .await
            .expect_err("SSH remote session must not execute against LocalWorkspacePort");
        assert!(err.contains("refusing local execution"));

        // open_remote_workspace need not create a main WorkspaceStore record.
        // Losing connectionId at restore, or supplying a different id with the
        // same root, must not convert that remote workspace into a local port.
        fs::create_dir_all(&base).unwrap();
        fs::write(base.join("workspace_ext_state.json"), json!({
            "remoteWorkspaces":{"remote-1":{"id":"remote-1","rootPath":"/srv/project","connectionId":"ssh-a"}}
        }).to_string()).unwrap();
        for (id, root) in [
            (Some("remote-1"), None),
            (Some("wrong-id"), Some("/srv/project")),
            (None, Some("/srv/project/child")),
        ] {
            let req = OpenKernelSessionRequest {
                session_id: "lost-connection-id".into(),
                workspace_id: id.map(str::to_owned),
                workspace_path: root.map(str::to_owned),
                ..Default::default()
            };
            let err = manager
                .open_session(req, DaemonEventBus::new(4))
                .await
                .unwrap_err();
            assert!(err.contains("refusing local execution"), "{err}");
        }
        assert!(!manager.has_session("lost-connection-id"));
        fs::remove_file(base.join("workspace_ext_state.json")).unwrap();
        fs::write(base.join("remote_workspaces.json"), json!({
            "entries":[{"workspaceId":"legacy-id","remotePath":"/other","connectionId":"disconnected"}]
        }).to_string()).unwrap();
        let err = manager
            .open_session(
                OpenKernelSessionRequest {
                    session_id: "legacy-offline".into(),
                    workspace_id: Some("legacy-id".into()),
                    ..Default::default()
                },
                DaemonEventBus::new(4),
            )
            .await
            .unwrap_err();
        assert!(err.contains("refusing local execution"));
        assert!(!manager.has_session("legacy-offline"));

        // Check the wire boundary, too: the narrower native DTOs do not have
        // a remoteSshHost field. These must reject before opening/reusing a port.
        let mut router = DaemonRouter::new();
        register_kernel_commands(&mut router, manager.clone());
        for cmd in [
            "flint_kernel_open_session",
            "flint_kernel_submit_turn",
            "flint_kernel_queue_follow_up",
            "flint_kernel_steer_turn",
            "start_dialog_turn",
            "steer_dialog_turn",
            "compact_session",
            "ensure_coordinator_session",
        ] {
            let result = router
                .dispatch(
                    cmd,
                    json!({"request":{"sessionId":"only-ssh-host","remoteSshHost":"test.invalid",
                    "userInput":"hello","text":"hello"}}),
                    DaemonEventBus::new(4),
                )
                .await;
            assert!(
                result
                    .error
                    .unwrap()
                    .message
                    .contains("refusing local execution"),
                "{cmd}"
            );
        }
        assert!(!manager.has_session("only-ssh-host"));

        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn event_bridge_enforces_canonical_session_id_and_zero_based_turn_index() {
        let captured: Arc<StdMutex<Vec<(String, Value)>>> = Arc::new(StdMutex::new(Vec::new()));
        let captured_clone = Arc::clone(&captured);
        let publisher: RawEventPublisher = Arc::new(move |name, payload| {
            captured_clone
                .lock()
                .unwrap()
                .push((name.to_string(), payload));
        });
        let bridge = DaemonEventBridge::with_publisher("flowchat-session-canonical", publisher);
        bridge.set_next_turn_metadata(TurnStartMetadata {
            user_input: "hello".to_string(),
            original_user_input: Some("hello".to_string()),
            user_message_metadata: None,
            workspace_path: None,
            workspace_id: None,
            remote_connection_id: None,
        });
        bridge.emit(KernelEvent::TurnStarted {
            manual_compaction: false,
            session_id: "internal-random-uuid-that-must-not-leak".to_string(),
            turn_id: "dialog_custom_turn_1".to_string(),
            turn_index: 1,
        });
        bridge.emit(KernelEvent::ModelRoundStarted {
            turn_id: "dialog_custom_turn_1".to_string(),
            round_index: 1,
            model: "deepseek-v4.1-flash".to_string(),
            provider: ProviderKind::OpenAiChat,
        });
        bridge.emit(KernelEvent::TurnCompleted {
            session_id: "internal-random-uuid-that-must-not-leak".to_string(),
            turn_id: "dialog_custom_turn_1".to_string(),
            status: "completed".to_string(),
            summary: "ok".to_string(),
        });

        let events = captured.lock().unwrap();
        assert_eq!(events.len(), 7);
        assert_eq!(events[0].0, "agentic://dialog-turn-started");
        assert_eq!(events[0].1["sessionId"], "flowchat-session-canonical");
        assert_eq!(events[0].1["turnId"], "dialog_custom_turn_1");
        assert_eq!(events[0].1["turnIndex"], 0);
        assert_eq!(events[1].0, "agentic://session-state-changed");
        assert_eq!(events[1].1["newState"], "Processing");
        assert_eq!(events[2].0, "agentic://model-round-started");
        assert_eq!(events[2].1["sessionId"], "flowchat-session-canonical");
        assert_eq!(events[3].0, "agentic://model-round-completed");
        assert_eq!(events[3].1["sessionId"], "flowchat-session-canonical");
        assert_eq!(events[4].0, "agentic://dialog-turn-completed");
        assert_eq!(events[4].1["sessionId"], "flowchat-session-canonical");
        assert_eq!(events[4].1["turnId"], "dialog_custom_turn_1");
        assert_eq!(events[4].1["finishReason"], "complete");
        assert_eq!(events[4].1["finalText"], "ok");
        assert_eq!(events[5].0, "agentic://session-state-changed");
        assert_eq!(events[5].1["newState"], "Idle");
        assert_eq!(events[6].0, "agentic://session-history-changed");
        assert_eq!(events[6].1["settledTurnId"], "dialog_custom_turn_1");
        assert_eq!(bridge.active_turn_id(), None);
    }

    #[test]
    fn deferred_tool_wrapping_exec_cmd_mirror_retry_and_journal_backfill() {
        let captured: Arc<StdMutex<Vec<(String, Value)>>> = Arc::new(StdMutex::new(Vec::new()));
        let captured_clone = Arc::clone(&captured);
        let publisher: RawEventPublisher = Arc::new(move |name, payload| {
            captured_clone
                .lock()
                .unwrap()
                .push((name.to_string(), payload));
        });
        let journal = Arc::new(
            openbitfun_agent_runtime::session_event_journal::SessionEventJournal::new(),
        );
        let bridge = DaemonEventBridge::with_publisher_and_journal(
            "sess-journal",
            publisher,
            Arc::clone(&journal),
        );

        bridge.emit(KernelEvent::TurnStarted {
            manual_compaction: false,
            session_id: "sess-journal".into(),
            turn_id: "t-1".into(),
            turn_index: 1,
        });
        bridge.emit(KernelEvent::ModelRoundStarted {
            turn_id: "t-1".into(),
            round_index: 1,
            model: "claude-sonnet-4-5".into(),
            provider: ProviderKind::Anthropic,
        });
        bridge.emit(KernelEvent::Retry {
            reason: "429 Too Many Requests".into(),
            status: Some(429),
            wait_s: 1.5,
            attempt: 1,
            max_retries: Some(3),
            layer: "request".into(),
        });
        bridge.emit(KernelEvent::Stream(StreamEvent::ReasoningDelta(
            "checking".into(),
        )));
        bridge.emit(KernelEvent::Stream(StreamEvent::ReasoningPartDone));
        bridge.emit(KernelEvent::ToolStarted {
            call_id: "c-exec".into(),
            tool_name: "ExecCommand".into(),
            effective_tool_name: None,
            input: json!({ "command": "ls -la", "description": "List files" }),
            description: "List files".into(),
        });
        bridge.emit(KernelEvent::ToolCompleted {
            call_id: "c-exec".into(),
            tool_name: "ExecCommand".into(),
            effective_tool_name: None,
            duration_ms: 42,
            result_text: "exit 1".into(),
            structured_result: None,
            output_path: None,
            blocked: false,
            is_error: true,
        });
        bridge.emit(KernelEvent::ToolStarted {
            call_id: "c-def".into(),
            tool_name: "CallDeferredTool".into(),
            effective_tool_name: Some("mcp__github__search".into()),
            input: json!({ "query": "flint" }),
            description: "Search GitHub".into(),
        });
        bridge.emit(KernelEvent::ToolProgress {
            call_id: "c-def".into(),
            tool_name: "mcp__github__search".into(),
            message: "searching".into(),
            percentage: Some(50.0),
        });
        bridge.emit(KernelEvent::ToolCompleted {
            call_id: "c-def".into(),
            tool_name: "CallDeferredTool".into(),
            effective_tool_name: Some("mcp__github__search".into()),
            duration_ms: 10,
            result_text: "[permission denied] user declined".into(),
            structured_result: None,
            output_path: None,
            blocked: true,
            is_error: true,
        });

        let events = captured.lock().unwrap();
        let retry_ev = events
            .iter()
            .find(|(n, _)| n == "agentic://model-round-attempt-superseded")
            .expect("Retry must map to model-round-attempt-superseded");
        assert_eq!(retry_ev.1["diagnostic"]["attemptIndex"], 1);
        assert_eq!(retry_ev.1["diagnostic"]["category"], "rate_limit");

        let exec_started = events
            .iter()
            .find(|(n, p)| n == "agentic://tool-event" && p["toolEvent"]["tool_id"] == "c-exec" && p["toolEvent"]["event_type"] == "Started")
            .unwrap();
        assert_eq!(exec_started.1["toolEvent"]["params"]["cmd"], "ls -la");

        let exec_failed = events
            .iter()
            .find(|(n, p)| n == "agentic://tool-event" && p["toolEvent"]["tool_id"] == "c-exec" && p["toolEvent"]["event_type"] == "Failed")
            .unwrap();
        assert_eq!(exec_failed.1["toolEvent"]["duration_ms"], 42);

        let def_started = events
            .iter()
            .find(|(n, p)| n == "agentic://tool-event" && p["toolEvent"]["tool_id"] == "c-def" && p["toolEvent"]["event_type"] == "Started")
            .unwrap();
        assert_eq!(def_started.1["toolEvent"]["tool_name"], "CallDeferredTool");
        assert_eq!(
            def_started.1["toolEvent"]["params"]["tool_name"],
            "mcp__github__search"
        );
        assert_eq!(def_started.1["toolEvent"]["params"]["args"]["query"], "flint");

        let def_progress = events
            .iter()
            .find(|(n, p)| n == "agentic://tool-event" && p["toolEvent"]["tool_id"] == "c-def" && p["toolEvent"]["event_type"] == "Progress")
            .unwrap();
        assert_eq!(def_progress.1["toolEvent"]["tool_name"], "CallDeferredTool");
        assert_eq!(
            def_progress.1["toolEvent"]["effective_tool_name"],
            "mcp__github__search"
        );

        let def_rejected = events
            .iter()
            .find(|(n, p)| n == "agentic://tool-event" && p["toolEvent"]["tool_id"] == "c-def" && p["toolEvent"]["event_type"] == "Rejected")
            .unwrap();
        assert_eq!(
            def_rejected.1["toolEvent"]["reason"],
            "[permission denied] user declined"
        );

        // Journal snapshot must preserve ThinkingChunk & ToolEvent for mid-turn reattach.
        let snap = journal.snapshot("sess-journal");
        assert!(snap
            .events
            .iter()
            .any(|e| matches!(e, openbitfun_events::AgenticEvent::ThinkingChunk { .. })));
        assert!(snap
            .events
            .iter()
            .any(|e| matches!(e, openbitfun_events::AgenticEvent::ToolEvent { .. })));
    }

    #[tokio::test]
    async fn permission_port_wires_round_id_and_resolve_batch_handles_all_replies() {
        let events = DaemonEventBus::new(64);
        let publisher: RawEventPublisher = {
            let bus = events.clone();
            Arc::new(move |name, payload| bus.emit(name, payload))
        };
        let bridge = Arc::new(DaemonEventBridge::with_publisher(
            "sess-batch",
            Arc::clone(&publisher),
        ));
        bridge.emit(KernelEvent::TurnStarted {
            manual_compaction: false,
            session_id: "sess-batch".into(),
            turn_id: "t-batch".into(),
            turn_index: 1,
        });
        bridge.emit(KernelEvent::ModelRoundStarted {
            turn_id: "t-batch".into(),
            round_index: 1,
            model: "gpt-5".into(),
            provider: ProviderKind::OpenAiResponses,
        });

        let broker = DaemonPermissionBroker::new();
        let port = Arc::new(
            DaemonPermissionPort::new("sess-batch", broker.clone(), publisher)
                .with_event_bridge(Arc::clone(&bridge))
                .with_project_id("ws-proj-1"),
        );

        let p1 = {
            let port = Arc::clone(&port);
            tokio::spawn(async move {
                port.authorize(PermissionRequest {
                    call_id: "b-1".into(),
                    tool_name: "Write".into(),
                    description: "write a".into(),
                    intents: vec![PermissionIntent::WritePath { path: "a.rs".into() }],
                    policy: BashPermissionPolicy::AlwaysAsk,
                })
                .await
            })
        };
        let p2 = {
            let port = Arc::clone(&port);
            tokio::spawn(async move {
                port.authorize(PermissionRequest {
                    call_id: "b-2".into(),
                    tool_name: "ExecCommand".into(),
                    description: "run test".into(),
                    intents: vec![PermissionIntent::ExecShell {
                        command: "cargo test".into(),
                        workdir: ".".into(),
                    }],
                    policy: BashPermissionPolicy::AlwaysAsk,
                })
                .await
            })
        };

        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        let pending = broker.pending_requests(Some("sess-batch"));
        assert_eq!(pending.len(), 2);
        assert_eq!(pending[0]["roundId"], "t-batch_r1");
        assert_eq!(pending[0]["projectId"], "ws-proj-1");

        // Batch "reject" resolves both requests in the same (session_id, round_id) batch!
        let resolved_ids = broker.resolve_batch("b-1", "reject", Some("nope".into()));
        assert_eq!(resolved_ids, vec!["b-1", "b-2"]);
        assert_eq!(p1.await.unwrap(), ApprovalDecision::Deny("nope".into()));
        assert_eq!(p2.await.unwrap(), ApprovalDecision::Deny("nope".into()));
    }

    #[tokio::test]
    async fn user_input_manager_fallback_and_snake_case_waiting_event_work() {
        let base = make_temp_base("uim-fallback");
        let (_cfg, manager) = build_test_manager(&base);
        let events = DaemonEventBus::new(32);
        let mut rx = events.subscribe();
        let mut router = DaemonRouter::new();
        register_kernel_commands(&mut router, Arc::clone(&manager));

        // 1. DaemonUserInputPort emits snake_case `session_id` and `tool_id` on waiting event.
        let bus_clone = events.clone();
        let uport = Arc::new(DaemonUserInputPort::new(
            "sess-snake",
            manager.user_input_broker().clone(),
            Arc::new(move |ev, payload| bus_clone.emit(ev, payload)),
        ));
        let uport_c = Arc::clone(&uport);
        let ask_task = tokio::spawn(async move {
            uport_c
                .ask_user(UserQuestionRequest {
                    call_id: "q-snake".into(),
                    questions: vec![],
                })
                .await
        });
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        let mut saw_snake = false;
        while let Ok(env) = rx.try_recv() {
            if env.event == "backend-event-toolawaitinguserinput" {
                assert_eq!(env.payload["session_id"], "sess-snake");
                assert_eq!(env.payload["tool_id"], "q-snake");
                saw_snake = true;
            }
        }
        assert!(saw_snake);
        manager.user_input_broker().cancel_session_pending("sess-snake");
        let _ = ask_task.await;

        // 2. Fallback to global `get_user_input_manager()` for ACP elicitations.
        let uim = openbitfun_core::service::host_bridges::user_input_manager::get_user_input_manager();
        let (tx, rx_ans) = oneshot::channel();
        let tool_id = format!("acp-elicit-{}", uuid::Uuid::new_v4().simple());
        let session_id = format!("sess-acp-{}", uuid::Uuid::new_v4().simple());
        let _reg = uim.register_question(
            openbitfun_core::service::host_bridges::user_input_manager::PendingUserQuestion::new(
                tool_id.clone(),
                session_id.clone(),
                Some("turn-acp".into()),
                None,
                json!({ "questions": [] }),
            ),
            tx,
        );
        let snap = manager.interaction_snapshot(&session_id);
        assert_eq!(snap["userQuestions"]["questions"].as_array().unwrap().len(), 1);

        let submit_resp = router
            .dispatch(
                "submit_user_answer",
                json!({
                    "request": {
                        "sessionId": session_id,
                        "toolId": tool_id,
                        "answers": { "choice": "A" }
                    }
                }),
                events.clone(),
            )
            .await;
        assert!(submit_resp.error.is_none());
        assert_eq!(submit_resp.result.unwrap()["resolved"], true);
        let received = rx_ans.await.unwrap();
        assert_eq!(received.answers["choice"], "A");

        let _ = fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn native_delegation_selection_roundtrips_through_tier_only_reuse_and_cold_compact() {
        use crate::flint_native::{
            persist_new_session_record, persist_reused_native_selection, resolve_native_selection,
        };
        use flint_super_agent::WorkerMandate;
        let base = make_temp_base("delegation-config");
        let (cfg, mgr) = build_test_manager(&base);
        let events = DaemonEventBus::new(64);
        seed_test_config(&cfg, &events).await;
        let sid = "native-selection-roundtrip";
        let root = base.join("repo");
        fs::create_dir_all(&root).unwrap();
        let ws = root.to_str().unwrap();
        let scope = crate::sessions::SessionScope {
            workspace_path: Some(ws.into()),
            ..Default::default()
        };
        let fields = |selection: &NativeExecutionSelection| OpenKernelSessionRequest {
            session_id: sid.into(),
            workspace_path: Some(ws.into()),
            ..selection.open_fields()
        };
        let new = WorkerMandate {
            readonly: true,
            model_id: Some("gpt-primary".into()),
            ..Default::default()
        };
        let selected = resolve_native_selection(None, &new);
        let applied = mgr
            .open_delegated_session(fields(&selected), events.clone(), None)
            .await
            .unwrap();
        assert_eq!(applied.preset, "research");
        assert_eq!(applied.model.as_deref(), Some("gpt-primary"));
        let mut rx = events.subscribe();
        persist_new_session_record(
            &mgr.session_store,
            &events,
            sid,
            "fixture",
            &applied.preset,
            applied.model.as_deref(),
            applied.reasoning.as_deref(),
            applied.tier.as_deref(),
            None,
            Some(ws),
            None,
            None,
            None,
            None,
        )
        .await
        .unwrap();
        assert_eq!(rx.try_recv().unwrap().payload["agentType"], "research");
        let meta = mgr
            .session_store
            .load_session_metadata(scope.clone(), sid)
            .await
            .unwrap()
            .unwrap();
        let tier_only = WorkerMandate {
            service_tier: Some("priority".into()),
            ..Default::default()
        };
        let requested = resolve_native_selection(Some(&meta), &tier_only);
        assert_eq!(requested.preset, applied.preset);
        assert_eq!(requested.reasoning, applied.reasoning);
        let applied = mgr
            .open_delegated_session(fields(&requested), events.clone(), None)
            .await
            .unwrap();
        assert_eq!(applied.tier.as_deref(), Some("priority"));
        persist_reused_native_selection(
            &mgr.session_store,
            &events,
            None,
            Some(ws),
            sid,
            &applied,
        )
        .await
        .unwrap();
        assert_eq!(rx.try_recv().unwrap().payload["serviceTier"], "priority");
        drop(mgr);

        // New manager and SessionStore, not just a cold JSON serde helper.
        let (_, cold) = build_test_manager(&base);
        let reloaded = cold
            .session_store
            .load_session_metadata(scope, sid)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            NativeExecutionSelection::from_metadata(Some(&reloaded)),
            applied
        );
        let mut router = DaemonRouter::new();
        register_kernel_commands(&mut router, cold.clone());
        let result = router
            .dispatch(
                "compact_session",
                json!({"sessionId":sid, "workspacePath":ws, "turnId":"cmp-test"}),
                events,
            )
            .await;
        assert!(result.error.is_none(), "{:?}", result.error);
        let session = cold.sessions.get(sid).unwrap().value().clone();
        assert_eq!(
            NativeExecutionSelection::applied(&*session.lock().await),
            applied
        );
        let _ = fs::remove_dir_all(base);
    }

    #[tokio::test]
    async fn new_turn_repairs_only_orphans_not_active_or_admitted_turns() {
        let base = make_temp_base("turn-history-owner");
        let (_, mgr) = build_test_manager(&base);
        let sid = "same-session";
        let events = DaemonEventBus::new(32);
        let mut router = DaemonRouter::new();
        crate::sessions::register_session_commands_with_kernel(
            &mut router,
            mgr.session_store.clone(),
            Some(mgr.clone()),
        );
        let bridge = Arc::new(
            DaemonEventBridge::new(sid, events.clone()).with_history_store(&mgr.session_store),
        );
        mgr.bridges.insert(sid.into(), bridge.clone());

        let save = |tid: &str, i| {
            router.dispatch("save_session_turn", json!({"turnData":{
            "sessionId":sid,"turnId":tid,"turnIndex":i,"status":"inprogress",
            "modelRounds":[{"status":"streaming","toolItems":[{"toolName":"ExecCommand","status":"running"}]}]
        }}), events.clone())
        };
        assert!(save("old", 0).await.error.is_none());
        bridge.emit(KernelEvent::TurnStarted {
            session_id: sid.into(),
            turn_id: "live".into(),
            turn_index: 2,
            manual_compaction: false,
        });
        // No UI read or subsequent save: the producer start itself closes the old head.
        let old_path = mgr
            .session_store
            .root_dir()
            .join("workspaces/default")
            .join(sid)
            .join("turns/turn-0000.json");
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let doc: Value =
                    serde_json::from_slice(&tokio::fs::read(&old_path).await.unwrap()).unwrap();
                if doc["status"] == "cancelled" {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        let pending = bridge.begin_pending_turn(Some("admitted"));
        for (i, tid) in ["live", "admitted", "next"].iter().enumerate() {
            let response = save(tid, i + 1).await;
            assert!(response.error.is_none(), "{:?}", response.error);
        }
        let load = || {
            router.dispatch(
                "load_session_turns",
                json!({"sessionId":sid}),
                events.clone(),
            )
        };
        let rows = load().await.result.unwrap();
        assert_eq!(rows[0]["status"], "cancelled");
        assert_eq!(
            rows[0]["modelRounds"][0]["toolItems"][0]["status"],
            "cancelled"
        );
        for i in 1..4 {
            assert_eq!(rows[i]["status"], "inprogress");
            assert_eq!(
                rows[i]["modelRounds"][0]["toolItems"][0]["status"],
                "running"
            );
        }
        // A late save for the old index is not a new active execution.
        assert!(save("old", 0).await.error.is_none());
        assert_eq!(load().await.result.unwrap()[0]["status"], "cancelled");
        drop(pending);
        bridge.emit(KernelEvent::TurnCompleted {
            session_id: sid.into(),
            turn_id: "live".into(),
            status: "completed".into(),
            summary: String::new(),
        });
        let rows = load().await.result.unwrap();
        assert_eq!(rows[1]["status"], "cancelled");
        assert_eq!(rows[2]["status"], "cancelled");
        let _ = fs::remove_dir_all(base);
    }

    #[test]
    fn history_repair_defers_to_a_child_before_first_event_even_with_an_idle_bridge() {
        let base = make_temp_base("history-child-producer");
        let (_, mgr) = build_test_manager(&base);
        let sid = "child-history";
        let child =
            mgr.build_child_event_bridge(DaemonEventBus::new(8), "parent", sid, None, "worker");
        let guarded = || mgr.while_history_turn_inactive(sid, "turn", || ());
        assert_eq!(guarded(), None);
        let observer = Arc::new(DaemonEventBridge::with_publisher_and_journal(
            sid,
            Arc::new(|_, _| {}),
            mgr.journal_for_session(sid),
        ));
        mgr.bridges.insert(sid.into(), observer);
        assert_eq!(guarded(), None);
        drop(child);
        assert_eq!(guarded(), Some(()));
        drop(mgr);
        let _ = fs::remove_dir_all(base);
    }

    #[tokio::test]
    async fn stale_cancel_and_interrupt_cannot_signal_another_turn_or_its_mailbox() {
        let base = make_temp_base("turn-id-cancel");
        let (_cfg, mgr) = build_test_manager(&base);
        let events = DaemonEventBus::new(64);
        let mut router = DaemonRouter::new();
        register_kernel_commands(&mut router, mgr.clone());
        let sid = "cancel-generations";
        mgr.open_session(
            OpenKernelSessionRequest {
                session_id: sid.into(),
                ..Default::default()
            },
            events.clone(),
        )
        .await
        .unwrap();
        let bridge = mgr.bridges.get(sid).unwrap().value().clone();
        let q = bridge.execution_queue.get().unwrap();
        let epoch = q.cancel_epoch();
        let started = |turn: &str| {
            bridge.emit(KernelEvent::TurnStarted {
                session_id: sid.into(),
                turn_id: turn.into(),
                turn_index: 1,
                manual_compaction: false,
            })
        };
        let settle = |turn: &str| {
            bridge.emit(KernelEvent::TurnCompleted {
                session_id: sid.into(),
                turn_id: turn.into(),
                status: "completed".into(),
                summary: "".into(),
            })
        };
        let _a = bridge.begin_pending_turn(Some("a"));
        started("a");
        let _b = bridge.begin_pending_turn(Some("b"));
        settle("a");
        let live = q.reset_cancel_since(epoch);
        mgr.permission_broker
            .set_active_turn_mode(sid, "b", Some(DaemonPermissionMode::ReadOnly));
        let req = |id: &str| json!({"sessionId":sid, "dialogTurnId":id});
        for pending in [true, false] {
            if !pending {
                started("b");
            }
            for command in ["cancel_dialog_turn", "interrupt_dialog_turn"] {
                let mut rx = events.subscribe();
                let resp = router.dispatch(command, req("a"), events.clone()).await;
                assert_eq!(resp.result.unwrap()["status"], "stale_turn");
                assert!(!live.is_cancelled());
                assert_eq!(q.cancel_epoch(), epoch);
                assert!(rx.try_recv().is_err());
                assert_eq!(
                    mgr.permission_broker.active_turn_mode(sid, "b"),
                    Some(DaemonPermissionMode::ReadOnly)
                );
            }
        }
        let resp = router
            .dispatch("cancel_dialog_turn", req("b"), events.clone())
            .await;
        assert_eq!(resp.result.unwrap()["status"], "cancelled");
        assert!(live.is_cancelled());
        settle("b");

        let _c = bridge.begin_pending_turn(Some("c"));
        let resp = router
            .dispatch("interrupt_dialog_turn", req("c"), events.clone())
            .await;
        assert_eq!(resp.result.unwrap()["status"], "cancelled");
        let next = q.reset_cancel_since(epoch);
        started("c");
        assert!(
            next.is_cancelled(),
            "a matching stop during startup must not be lost"
        );
        settle("c");
        let resp = router
            .dispatch("cancel_dialog_turn", req("b"), events)
            .await;
        assert_eq!(resp.result.unwrap()["status"], "already_settled");
        let _ = fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn extract_image_parts_reads_metadata_and_interrupt_never_emits_malformed_event() {
        let base = make_temp_base("img-and-interrupt");
        let png_path = base.join("tiny.png");
        // Valid 8-byte PNG header bytes so magic-byte sniffing detects `image/png`.
        let png_bytes: &[u8] = &[0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A, 0, 0, 0, 0];
        fs::write(&png_path, png_bytes).unwrap();

        let extracted = extract_image_parts(&json!({
            "attachments": [
                {
                    "id": "att-1",
                    "metadata": { "dataUrl": "data:image/png;base64,AAAA" }
                },
                {
                    "id": "att-2",
                    "metadata": { "imagePath": png_path.to_string_lossy() }
                }
            ]
        }));
        assert_eq!(extracted.len(), 2);
        assert_eq!(extracted[0]["image_url"], "data:image/png;base64,AAAA");
        assert!(extracted[1]["image_url"]
            .as_str()
            .is_some_and(|u| u.starts_with("data:image/png;base64,")));

        // An already settled turn is acknowledged without synthetic lifecycle events.
        let (_cfg, manager) = build_test_manager(&base);
        let events = DaemonEventBus::new(32);
        let mut rx = events.subscribe();
        let mut router = DaemonRouter::new();
        register_kernel_commands(&mut router, Arc::clone(&manager));

        let resp = router
            .dispatch(
                "interrupt_dialog_turn",
                json!({ "request": { "sessionId": "sess-idle", "dialogTurnId": "t-idle" } }),
                events.clone(),
            )
            .await;
        assert!(resp.error.is_none());
        let mut emitted = Vec::new();
        while let Ok(env) = rx.try_recv() {
            emitted.push(env.event);
        }
        assert!(!emitted.contains(&"agentic://dialog-turn-interrupted".to_string()));
        assert_eq!(resp.result.unwrap()["status"], "already_settled");
        assert!(emitted.is_empty());

        let _ = fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn memory2_kernel_admission_binds_assistant_id_on_cold_and_hot_project_sessions() {
        let base = make_temp_base("memory2-kernel-scope");
        let (_, manager) = build_test_manager(&base);
        let ws = manager
            .workspace_store
            .create_assistant_workspace(Some("Fixture assistant"), None, None)
            .await
            .unwrap();
        let project = base.join("project");
        fs::create_dir_all(&project).unwrap();
        let events = DaemonEventBus::new(32);
        let id_only = OpenKernelSessionRequest {
            session_id: "assistant-only".into(),
            assistant_id: Some(ws.id.clone()),
            ..Default::default()
        };
        manager.open_session(id_only, events.clone()).await.unwrap();
        {
            let live = manager
                .sessions
                .get("assistant-only")
                .unwrap()
                .value()
                .clone();
            let guard = live.lock().await;
            assert_eq!(guard.config().metadata["assistant_root"], ws.root_path);
            assert_eq!(guard.config().workdir, Path::new(&ws.root_path));
        }
        let req = OpenKernelSessionRequest {
            session_id: "hot-project".into(),
            workspace_path: Some(project.to_string_lossy().into_owned()),
            ..Default::default()
        };
        manager
            .open_session(req.clone(), events.clone())
            .await
            .unwrap();
        manager
            .open_session(
                OpenKernelSessionRequest {
                    assistant_id: Some(ws.id.clone()),
                    ..req
                },
                events,
            )
            .await
            .unwrap();
        {
            let live = manager.sessions.get("hot-project").unwrap().value().clone();
            let guard = live.lock().await;
            assert_eq!(guard.config().metadata["assistant_root"], ws.root_path);
            assert_ne!(
                guard
                    .config()
                    .metadata
                    .get("is_assistant_workspace")
                    .map(String::as_str),
                Some("true")
            );
            assert_eq!(guard.config().workdir, project);
        }
        fs::rename(&ws.root_path, base.join("offline-persona")).unwrap();
        let offline = OpenKernelSessionRequest {
            session_id: "offline-persona".into(),
            assistant_id: Some(ws.id.clone()),
            workspace_path: Some(project.to_string_lossy().into_owned()),
            ..Default::default()
        };
        assert!(matches!(
            manager.open_session(offline, DaemonEventBus::new(8)).await,
            Err(err) if err.contains("Assistant workspace is unavailable")
        ));
        assert!(!Path::new(&ws.root_path).exists());
        manager.shutdown_all();
        let _ = fs::remove_dir_all(base);
    }

    #[tokio::test]
    async fn resolve_workspace_assistant_context_detects_chief_workspace() {
        let base = make_temp_base("chief-ctx");
        let chief_dir = base.join("chief-ws");
        fs::create_dir_all(&chief_dir).unwrap();
        let ws_path = base.join("workspaces.json");
        fs::write(
            &ws_path,
            serde_json::to_string_pretty(&json!({
                "format_version": 1,
                "product_id": "flint",
                "workspaces": {
                    "ws-chief-1": {
                        "id": "ws-chief-1",
                        "name": "Chief",
                        "rootPath": chief_dir.to_string_lossy(),
                        "workspaceType": "Other",
                        "workspaceKind": "assistant",
                        "isAvailable": true,
                        "assistantId": "flint-chief",
                        "openedAt": "2026-01-01T00:00:00Z",
                        "lastAccessed": "2026-01-01T00:00:00Z",
                        "tags": ["flint-chief"]
                    }
                }
            }))
            .unwrap(),
        )
        .unwrap();

        let config_store = Arc::new(ConfigStore::new(base.join("config").join("app.json")));
        let workspace_store = Arc::new(WorkspaceStore::new(ws_path));
        let session_store = Arc::new(SessionStore::new(base.join("sessions")));
        let manager = DaemonKernelManager::new(
            base.clone(),
            config_store,
            workspace_store,
            session_store,
        );

        let ctx = manager.resolve_workspace_assistant_context(
            &OpenKernelSessionRequest::default(), Some("ws-chief-1"), &chief_dir, None,
        ).await.unwrap();
        assert_eq!(ctx.id.as_deref(), Some("flint-chief"));
        assert_eq!(ctx.root.as_deref().map(Path::new), Some(chief_dir.as_path()));
        assert!(ctx.assistant_cwd(&chief_dir) && ctx.chief);

        let _ = fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn cold_session_switch_branch_rehydrates_persists_and_emits_sync_events() {
        let base = make_temp_base("cold-branch-switch");
        let workdir = base.join("repo");
        fs::create_dir_all(&workdir).unwrap();
        let (config_store, manager) = build_test_manager(&base);
        let events = DaemonEventBus::new(64);
        seed_test_config(&config_store, &events).await;

        let mut router = DaemonRouter::new();
        register_kernel_commands(&mut router, Arc::clone(&manager));

        // 1. Open session and create tree nodes (header + mode switch + model switch).
        let open_resp = router
            .dispatch(
                "flint_kernel_open_session",
                json!({
                    "request": {
                        "sessionId": "sess-cold-branch",
                        "workspacePath": workdir.to_string_lossy(),
                        "presetId": "standard",
                        "modelId": "gpt-primary"
                    }
                }),
                events.clone(),
            )
            .await;
        assert!(open_resp.error.is_none(), "{:?}", open_resp.error);

        let _ = router
            .dispatch(
                "flint_kernel_switch_preset",
                json!({ "request": { "sessionId": "sess-cold-branch", "presetId": "freehand" } }),
                events.clone(),
            )
            .await;

        let tree_resp = router
            .dispatch(
                "flint_kernel_get_tree",
                json!({ "request": { "sessionId": "sess-cold-branch" } }),
                events.clone(),
            )
            .await;
        let nodes: Vec<TreeNodeSummary> =
            serde_json::from_value(tree_resp.result.unwrap()).unwrap();
        assert!(nodes.len() >= 2);
        let root_id = nodes[0].id.clone();

        // 2. Evict from hot RAM cache so the session is completely cold.
        assert!(manager.evict_cached_session("sess-cold-branch").await);
        assert!(!manager.has_session("sess-cold-branch"));

        // 3. Switch branch on the cold session -> must rehydrate cleanly and emit sync events!
        let mut rx = events.subscribe();
        let branch_resp = router
            .dispatch(
                "flint_kernel_switch_branch",
                json!({
                    "request": {
                        "sessionId": "sess-cold-branch",
                        "targetEntryId": root_id,
                        "branchSummary": "cold rehydrate rewind"
                    }
                }),
                events.clone(),
            )
            .await;
        assert!(branch_resp.error.is_none(), "{:?}", branch_resp.error);
        let summary: KernelSessionSummary =
            serde_json::from_value(branch_resp.result.unwrap()).unwrap();
        assert_eq!(summary.session_id, "sess-cold-branch");
        assert!(manager.has_session("sess-cold-branch"));
        assert!(base
            .join("kernel_sessions")
            .join("sess-cold-branch")
            .join(".state")
            .join("branch.json")
            .is_file());

        let mut emitted = Vec::new();
        while let Ok(env) = rx.try_recv() {
            emitted.push((env.event, env.payload));
        }
        assert!(emitted
            .iter()
            .any(|(ev, p)| ev == "flint-kernel://branch-switched" && p["sessionId"] == "sess-cold-branch"));
        assert!(emitted.iter().any(|(ev, p)| {
            ev == "agentic://session-history-changed"
                && p["sessionId"] == "sess-cold-branch"
                && p["settledTurnId"].is_null()
        }));
        assert!(emitted.iter().any(|(ev, p)| {
            ev == "agentic://session-state-changed"
                && p["sessionId"] == "sess-cold-branch"
                && p["newState"] == "Idle"
        }));

        let _ = fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn model_fallback_and_reasoning_preset_auto_clear_emit_runtime_events() {
        let base = make_temp_base("fallback-and-reasoning");
        let workdir = base.join("ws");
        fs::create_dir_all(&workdir).unwrap();
        let (config_store, manager) = build_test_manager(&base);
        let events = DaemonEventBus::new(64);

        let ai_cfg = json!({
            "models": [
                {
                    "id": "gpt-primary",
                    "name": "GPT Primary",
                    "provider": "openai-responses",
                    "model_name": "gpt-5.4",
                    "base_url": "https://api.openai.com/v1",
                    "api_key": "sk-test",
                    "enabled": true,
                    "supported_reasoning_efforts": ["low", "medium", "high"],
                    "reasoning": { "default_preset": "high" }
                },
                {
                    "id": "fast-no-reasoning",
                    "name": "Fast Plain",
                    "provider": "openai-chat",
                    "model_name": "gpt-4o-mini",
                    "base_url": "https://api.openai.com/v1",
                    "api_key": "sk-test",
                    "enabled": true,
                    "reasoning": { "enabled": false }
                }
            ],
            "default_models": {
                "primary": "gpt-primary"
            }
        });
        config_store.set_path("ai", ai_cfg, &events).await.unwrap();

        let mut router = DaemonRouter::new();
        register_kernel_commands(&mut router, Arc::clone(&manager));
        let mut rx = events.subscribe();

        // 1. Opening a session with a removed/unavailable model falls back to `gpt-primary`
        //    and emits `agentic://session-model-fallback-applied`.
        let open_resp = router
            .dispatch(
                "flint_kernel_open_session",
                json!({
                    "request": {
                        "sessionId": "sess-fb",
                        "workspacePath": workdir.to_string_lossy(),
                        "modelId": "removed-legacy-model"
                    }
                }),
                events.clone(),
            )
            .await;
        assert!(open_resp.error.is_none(), "{:?}", open_resp.error);
        let summary: KernelSessionSummary =
            serde_json::from_value(open_resp.result.unwrap()).unwrap();
        assert_eq!(summary.model, "gpt-5.4");

        let mut saw_fallback = false;
        while let Ok(env) = rx.try_recv() {
            if env.event == "agentic://session-model-fallback-applied" {
                assert_eq!(env.payload["sessionId"], "sess-fb");
                assert_eq!(env.payload["previousModelId"], "removed-legacy-model");
                assert_eq!(env.payload["newModelId"], "gpt-primary");
                saw_fallback = true;
            }
        }
        assert!(saw_fallback, "expected agentic://session-model-fallback-applied");

        // 2. Switching to a model with `reasoning.enabled = false` while `high` is active
        //    auto-clears the reasoning preset and emits `agentic://session-reasoning-preset-auto-cleared`.
        let sel_resp = router
            .dispatch(
                "update_session_model_selection",
                json!({
                    "request": {
                        "sessionId": "sess-fb",
                        "selection": {
                            "modelId": "fast-no-reasoning",
                            "reasoningPreset": "high"
                        }
                    }
                }),
                events.clone(),
            )
            .await;
        assert!(sel_resp.error.is_none(), "{:?}", sel_resp.error);
        assert!(sel_resp.result.unwrap()["reasoningPreset"].is_null());

        let mut saw_auto_cleared = false;
        while let Ok(env) = rx.try_recv() {
            if env.event == "agentic://session-reasoning-preset-auto-cleared" {
                assert_eq!(env.payload["sessionId"], "sess-fb");
                assert_eq!(env.payload["previousPresetId"], "high");
                saw_auto_cleared = true;
            }
        }
        assert!(
            saw_auto_cleared,
            "expected agentic://session-reasoning-preset-auto-cleared"
        );

        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn catalog_child_link_and_first_turn_carry_the_actual_identity_and_prompt() {
        let link = flint_harness::extensions::SubagentLinkInfo {
            parent_session_id: "parent".into(),
            parent_turn_id: "turn".into(),
            parent_tool_call_id: "call".into(),
            child_session_id: "child".into(),
            agent_type: "Explore".into(),
            model_id: "model".into(),
            background_task_id: None,
        };
        let linked = kernel_child_link_payload(&link);
        assert_eq!(linked["sessionId"], "child");
        assert_eq!(linked["parentSessionId"], "parent");
        assert_eq!(linked["parentDialogTurnId"], "turn");
        assert_eq!(linked["parentToolCallId"], "call");
        let bus = DaemonEventBus::new(8);
        let mut rx = bus.subscribe();
        let bridge = kernel_child_bridge(
            &link,
            "Check rendering",
            Arc::new(move |event, payload| {
                bus.emit(event, payload);
            }),
            Arc::new(SessionEventJournal::new()),
        );
        bridge.emit(KernelEvent::TurnStarted {
            manual_compaction: false,
            session_id: "child".into(),
            turn_id: "child-turn".into(),
            turn_index: 1,
        });
        let started = rx.try_recv().unwrap();
        assert_eq!(started.event, "agentic://dialog-turn-started");
        assert_eq!(started.payload["userInput"], "Check rendering");
        assert_eq!(
            started.payload["userMessageMetadata"]["sessionRelationship"],
            link.relationship()
        );
        assert_eq!(started.payload["subagentParentInfo"]["toolCallId"], "call");
        assert_eq!(
            started.payload["subagentParentInfo"]["dialogTurnId"],
            "turn"
        );
    }

    #[test]
    fn catalog_structured_user_prompt_preserves_text_and_image_parts() {
        let image = json!({"type":"image_url", "image_url":{"url":"data:image/png;base64,AA=="}});
        let (text, images) = dialog_prompt(&json!({"message":{"role":"user", "content":[
            image, {"type":"input_text", "text":"Read the diagram"}, {"type":"text", "text":"and compare"}
        ]}})).unwrap();
        assert_eq!(text, "Read the diagram\nand compare");
        assert_eq!(
            images,
            [json!({"type":"input_image","image_url":"data:image/png;base64,AA=="})]
        );
        assert!(dialog_prompt(&json!({"userInput":[{"type":"image"}]})).is_err());
        assert!(dialog_prompt(
            &json!({"userInput":[{"type":"tool_result","text":"not user text"}]})
        )
        .is_err());
    }

    #[test]
    fn exec_command_emits_background_command_lifecycle_and_subagent_and_prompt_suggestion_work() {
        let base = make_temp_base("runtime-events");
        let (_cfg, manager) = build_test_manager(&base);
        let events = DaemonEventBus::new(64);
        let mut rx = events.subscribe();

        // 1. ExecCommand tool start + completion emit `backend-event-backgroundcommandlifecycle`.
        let bridge = DaemonEventBridge::new("sess-exec-bg", events.clone());
        bridge.emit(KernelEvent::TurnStarted {
            manual_compaction: false,
            session_id: "sess-exec-bg".into(),
            turn_id: "t-exec".into(),
            turn_index: 1,
        });
        bridge.emit(KernelEvent::ModelRoundStarted {
            turn_id: "t-exec".into(),
            round_index: 1,
            model: "gpt-5.4".into(),
            provider: ProviderKind::OpenAiResponses,
        });
        bridge.emit(KernelEvent::ToolStarted {
            call_id: "call-cmd-1".into(),
            tool_name: "ExecCommand".into(),
            effective_tool_name: None,
            input: json!({ "command": "cargo test", "workdir": "/repo" }),
            description: "Run tests".into(),
        });
        bridge.emit(KernelEvent::ToolCompleted {
            call_id: "call-cmd-1".into(),
            tool_name: "ExecCommand".into(),
            effective_tool_name: None,
            duration_ms: 120,
            result_text: "ok".into(),
            structured_result: Some(json!({ "exit_code": 0, "output": "ok" })),
            output_path: None,
            blocked: false,
            is_error: false,
        });

        // 2. Child subagent event sink emits `agentic://subagent-session-linked` and tags events.
        let child_sink = manager.build_child_event_sink(
            events.clone(),
            "sess-exec-bg",
            "sub_explore_1",
            Some("call-spawn-1"),
            "Explore",
        );
        child_sink.emit(KernelEvent::TurnStarted {
            manual_compaction: false,
            session_id: "sub_explore_1".into(),
            turn_id: "subturn-1".into(),
            turn_index: 1,
        });

        // 3. Prompt suggestion helper emits `agentic://prompt-suggestion` with `sourceTurnId`.
        manager.emit_prompt_suggestion(
            &events,
            "sess-exec-bg",
            "t-exec",
            "Run the integration suite next?",
        );

        let mut received = Vec::new();
        while let Ok(env) = rx.try_recv() {
            received.push(env);
        }

        let bg_events: Vec<&Value> = received
            .iter()
            .filter(|e| e.event == "backend-event-backgroundcommandlifecycle")
            .map(|e| &e.payload)
            .collect();
        assert_eq!(bg_events.len(), 2);
        assert_eq!(bg_events[0]["status"], "running");
        assert_eq!(bg_events[0]["command"], "cargo test");
        assert_eq!(bg_events[0]["agent_session_id"], "sess-exec-bg");
        assert_eq!(bg_events[1]["status"], "completed");
        assert_eq!(bg_events[1]["exit_code"], 0);
        assert_eq!(bg_events[0]["exec_session_id"], bg_events[1]["exec_session_id"]);

        let linked = received
            .iter()
            .find(|e| e.event == "agentic://subagent-session-linked")
            .expect("subagent-session-linked must be emitted");
        assert_eq!(linked.payload["parentSessionId"], "sess-exec-bg");
        assert_eq!(linked.payload["sessionId"], "sub_explore_1");
        assert_eq!(linked.payload["parentToolCallId"], "call-spawn-1");
        assert_eq!(linked.payload["agentType"], "Explore");

        let child_started = received
            .iter()
            .find(|e| {
                e.event == "agentic://dialog-turn-started"
                    && e.payload["sessionId"] == "sub_explore_1"
            })
            .expect("child dialog-turn-started must be emitted");
        assert_eq!(
            child_started.payload["subagentParentInfo"]["sessionId"],
            "sess-exec-bg"
        );
        assert_eq!(
            child_started.payload["subagentParentInfo"]["toolCallId"],
            "call-spawn-1"
        );

        let sug = received
            .iter()
            .find(|e| e.event == "agentic://prompt-suggestion")
            .expect("prompt-suggestion must be emitted");
        assert_eq!(sug.payload["sessionId"], "sess-exec-bg");
        assert_eq!(sug.payload["sourceTurnId"], "t-exec");
        assert_eq!(sug.payload["suggestion"], "Run the integration suite next?");

        let _ = fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn chief_context_and_orchestration_tool_invoker_wire_into_kernel_sessions() {
        let base = make_temp_base("chief-orch");
        let chief_dir = base.join("chief-ws");
        let coder_dir = base.join("coder-ws");
        fs::create_dir_all(&chief_dir).unwrap();
        fs::create_dir_all(&coder_dir).unwrap();
        let ws_path = base.join("workspaces.json");
        fs::write(
            &ws_path,
            serde_json::to_string_pretty(&json!({
                "format_version": 1,
                "product_id": "flint",
                "workspaces": {
                    "ws-chief": {
                        "id": "ws-chief",
                        "name": "Chief",
                        "rootPath": chief_dir.to_string_lossy(),
                        "workspaceType": "Other",
                        "workspaceKind": "assistant",
                        "isAvailable": true,
                        "assistantId": "flint-chief",
                        "openedAt": "2026-01-01T00:00:00Z",
                        "lastAccessed": "2026-01-01T00:00:00Z",
                        "tags": ["flint-chief"]
                    },
                    "ws-coder": {
                        "id": "ws-coder",
                        "name": "Coder",
                        "rootPath": coder_dir.to_string_lossy(),
                        "workspaceType": "Other",
                        "workspaceKind": "assistant",
                        "isAvailable": true,
                        "assistantId": "assistant-coder",
                        "description": "Rust and TypeScript implementation specialist",
                        "openedAt": "2026-01-01T00:00:00Z",
                        "lastAccessed": "2026-01-01T00:00:00Z",
                        "tags": []
                    }
                }
            }))
            .unwrap(),
        )
        .unwrap();

        let config_store = Arc::new(ConfigStore::new(base.join("config").join("app.json")));
        let workspace_store = Arc::new(WorkspaceStore::new(ws_path));
        let session_store = Arc::new(SessionStore::new(base.join("sessions")));
        let manager = Arc::new(DaemonKernelManager::new(
            base.clone(),
            Arc::clone(&config_store),
            workspace_store,
            session_store,
        ));
        let events = DaemonEventBus::new(32);
        seed_test_config(&config_store, &events).await;

        let invoker: OrchestrationToolInvoker = Arc::new(|name, args, workdir| {
            Box::pin(async move {
                Ok(json!({
                    "invoked": name,
                    "args": args,
                    "hasWorkdir": workdir.is_some(),
                }))
            })
        });
        manager.attach_orchestration_invoker(
            vec![OrchestrationToolDef {
                name: "super_agent_dispatch".to_string(),
                description: "Dispatch a mission to an L1 assistant.".to_string(),
                input_schema: json!({ "type": "object" }),
                eager: false,
                concurrency_safe: false,
            }],
            invoker,
        );
        assert!(manager.has_orchestration_invoker());

        manager
            .open_session(
                OpenKernelSessionRequest {
                    session_id: "sess-chief-1".to_string(),
                    workspace_path: Some(chief_dir.to_string_lossy().into_owned()),
                    workspace_id: Some("ws-chief".to_string()),
                    remote_connection_id: None,
                    preset_id: Some("standard".to_string()),
                    model_id: Some("gpt-primary".to_string()),
                    reasoning_effort: None,
                    service_tier: None,
                    permission_policy: None,
                    assistant_id: None,
                    is_assistant_workspace: None,
                    inject_chief_context: None,
                    legacy_session_dir: None,
                },
                events,
            )
            .await
            .unwrap();

        let sess = manager
            .sessions
            .get("sess-chief-1")
            .map(|e| Arc::clone(e.value()))
            .unwrap();
        let guard = sess.lock().await;
        let rendered_prompt = guard.extensions().render_system_prompt("BASE");
        assert!(rendered_prompt.contains("Chief-of-Staff Orchestration Rules"));
        assert!(rendered_prompt.contains("Coder"));
        assert!(rendered_prompt.contains("assistant-coder"));

        let tool = guard
            .tools()
            .get("super_agent_dispatch")
            .expect("orchestration tool must be mounted");
        assert_eq!(tool.exposure(), ToolExposure::Deferred);
        let ctx = ToolCtx {
            session_id: guard.session_id().to_string(),
            session_dir: guard.session_dir().to_path_buf(),
            turn_id: "t1".to_string(),
            call_id: "c1".to_string(),
            config: Arc::new(guard.config().clone()),
            ports: guard.ports().clone(),
            cancel: tokio_util::sync::CancellationToken::new(),
        };
        let output = tool
            .execute(
                json!({ "leadAssistantId": "Coder", "title": "Fix bug" }),
                &ctx,
                flint_kernel::noop_update_sink(),
            )
            .await
            .unwrap();
        assert!(!output.is_error);
        let structured = output.structured_result.unwrap();
        assert_eq!(structured["invoked"], "super_agent_dispatch");
        assert_eq!(structured["hasWorkdir"], true);

        let _ = fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn permission_mode_syncs_to_acp_bridge_and_persists_state_json() {
        let base = make_temp_base("acp-perm-sync");
        let workdir = base.join("ws");
        fs::create_dir_all(&workdir).unwrap();
        let roots = crate::config::FlintStorageRoots::from_test_root(base.clone());
        let config_store = Arc::new(ConfigStore::new(base.join("config").join("app.json")));
        let workspace_store = Arc::new(WorkspaceStore::with_roots(roots.clone()));
        let session_store = Arc::new(SessionStore::with_roots(
            roots.clone(),
            Some(Arc::clone(&workspace_store)),
        ));
        let acp_bridge = Arc::new(crate::acp_bridge::DaemonAcpBridge::with_roots(roots));
        let manager = Arc::new(DaemonKernelManager::new(
            base.clone(),
            config_store,
            workspace_store,
            session_store,
        ));
        manager.attach_acp_bridge(Arc::clone(&acp_bridge));

        let mut router = DaemonRouter::new();
        register_kernel_commands(&mut router, Arc::clone(&manager));
        let events = DaemonEventBus::new(16);

        let sid = "acp_freehand_perm_sync_1";
        let ws_path_str = workdir.to_string_lossy().into_owned();

        // 1. Selecting `auto_approve` syncs `AllowOnce` to `DaemonAcpBridge` and persists `state.json`.
        let updated = router
            .dispatch(
                "update_session_permission_mode",
                json!({
                    "request": {
                        "sessionId": sid,
                        "mode": "auto_approve",
                        "workspacePath": ws_path_str,
                    }
                }),
                events.clone(),
            )
            .await
            .result
            .expect("update_session_permission_mode auto_approve result");
        assert_eq!(updated["mode"], "auto_approve");
        assert_eq!(
            acp_bridge.cached_session_permission_mode(sid),
            Some(openbitfun_acp::client::AcpClientPermissionMode::AllowOnce)
        );

        // 2. Switching to `ask` maps to `AcpClientPermissionMode::Ask`.
        let ask_resp = router
            .dispatch(
                "update_session_permission_mode",
                json!({
                    "request": {
                        "sessionId": sid,
                        "mode": "ask",
                        "workspacePath": ws_path_str,
                    }
                }),
                events.clone(),
            )
            .await
            .result
            .expect("update_session_permission_mode ask result");
        assert_eq!(ask_resp["mode"], "ask");
        assert_eq!(
            acp_bridge.cached_session_permission_mode(sid),
            Some(openbitfun_acp::client::AcpClientPermissionMode::Ask)
        );

        // 2b. Switching to `read_only` maps to `AcpClientPermissionMode::ReadOnly`.
        let ro_resp = router
            .dispatch(
                "update_session_permission_mode",
                json!({
                    "request": {
                        "sessionId": sid,
                        "mode": "read_only",
                        "workspacePath": ws_path_str,
                    }
                }),
                events.clone(),
            )
            .await
            .result
            .expect("update_session_permission_mode read_only result");
        assert_eq!(ro_resp["mode"], "read_only");
        assert_eq!(
            acp_bridge.cached_session_permission_mode(sid),
            Some(openbitfun_acp::client::AcpClientPermissionMode::ReadOnly)
        );

        // 3. Re-setting `full_access`, then simulating a daemon restart (clearing in-memory caches)
        //    verifies `get_session_permission_mode` reloads `state.json` and re-syncs ACP.
        let full_resp = router
            .dispatch(
                "update_session_permission_mode",
                json!({
                    "request": {
                        "sessionId": sid,
                        "mode": "full_access",
                        "workspacePath": ws_path_str,
                    }
                }),
                events.clone(),
            )
            .await
            .result
            .expect("update_session_permission_mode full_access result");
        assert_eq!(full_resp["mode"], "full_access");
        manager.permission_broker.set_session_mode(sid, None);
        acp_bridge.set_session_permission_mode(sid, None);
        assert_eq!(acp_bridge.cached_session_permission_mode(sid), None);

        let reloaded = router
            .dispatch(
                "get_session_permission_mode",
                json!({
                    "request": {
                        "sessionId": sid,
                        "workspacePath": ws_path_str,
                    }
                }),
                events.clone(),
            )
            .await
            .result
            .expect("get_session_permission_mode result");
        assert_eq!(reloaded["mode"], "full_access");
        assert_eq!(
            acp_bridge.cached_session_permission_mode(sid),
            Some(openbitfun_acp::client::AcpClientPermissionMode::AllowOnce)
        );

        let _ = fs::remove_dir_all(&base);
    }

    // ModelSelector -> update_session_model -> live Standard session -> local HTTP.
    // Capture actual serialized bodies, never a trace or a mutable config struct.
    #[tokio::test]
    async fn standard_session_effort_reaches_http_and_auto_restores_model_defaults() {
        use axum::{routing::post, Json, Router};
        let base = make_temp_base("standard-wire");
        let (store, manager) = build_test_manager(&base);
        let events = DaemonEventBus::new(64);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let captured = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = Arc::clone(&captured);
        let app = Router::new().fallback(post(move |Json(body): Json<Value>| {
            let reply = if body.get("input").is_some() {
                json!({"status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"ok"}]}]})
            } else if body.get("contents").is_some() {
                json!({"candidates":[{"content":{"parts":[{"text":"ok"}]},"finishReason":"STOP"}]})
            } else if body.get("system").is_some() {
                json!({"content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn"})
            } else {
                json!({"choices":[{"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]})
            };
            seen.lock().unwrap().push(body);
            async move { Json(reply) }
        }));
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let mut router = DaemonRouter::new();
        register_kernel_commands(&mut router, Arc::clone(&manager));

        let cases = [
            (
                "openai-chat",
                "gpt-6.2-astra-2",
                "/reasoning_effort",
                json!({"reasoning_effort":"medium"}),
                json!("low"),
                json!("max"),
                json!("medium"),
            ),
            (
                "gateway",
                "gpt-6-astra-cf",
                "/reasoning/effort",
                json!({"reasoning":{"summary":null}}),
                json!("low"),
                json!("max"),
                json!("high"),
            ),
            (
                "anthropic",
                "claude-3-7-sonnet-local",
                "/thinking/budget_tokens",
                json!({"thinking":{"type":"enabled","budget_tokens":1400}}),
                json!(1024),
                json!(8191),
                json!(1400),
            ),
            (
                "gemini-native",
                "gemini-2.5-flash-local",
                "/generationConfig/thinkingConfig/thinkingBudget",
                json!({"generationConfig":{"thinkingConfig":{"thinkingBudget":256}}}),
                json!(512),
                json!(8192),
                json!(256),
            ),
            (
                "anthropic",
                "claude-3-7-sonnet-uncapped",
                "/thinking/budget_tokens",
                json!({}),
                json!(1024),
                json!(63999),
                Value::Null,
            ),
            (
                "gemini_native",
                "gemini-2.5-flash-uncapped",
                "/generationConfig/thinkingConfig/thinkingBudget",
                json!({}),
                json!(512),
                json!(24576),
                Value::Null,
            ),
            (
                "nvidia",
                "unlisted-chat-route",
                "/reasoning_effort",
                json!({}),
                json!("low"),
                json!("max"),
                Value::Null,
            ),
        ];
        let models: Vec<_> = cases
            .iter()
            .enumerate()
            .map(|(i, (provider, name, _, extra, ..))| {
                let mut model = json!({"id":format!("model-{i}"),"provider":provider,"model_name":name,
                    "base_url":endpoint,"api_key":"local-only","max_tokens":8192,
                    "reasoning":{"catalog":{"source":"auto"},"presets":[]},
                    "custom_request_body":extra.to_string(),"custom_request_body_mode":"merge"});
                if *provider == "gateway" {
                    model["request_url"] = json!(format!("{endpoint}/deployments/test/responses?api-version=test"));
                    model["reasoning"]["default_preset"] = json!("high");
                }
                if name.ends_with("-uncapped") {
                    model.as_object_mut().unwrap().remove("max_tokens");
                    if *provider == "anthropic" {
                        model["context_window"] = json!(500_000);
                    }
                }
                model
            })
            .collect();
        let ai = json!({"models":models,"providers":{"gateway":{"protocol":"openrouter","base_url":endpoint,"api_key":"local-only"}},
            "default_models":{"primary":"model-0"}});
        store.set_path("ai", ai.clone(), &events).await.unwrap();
        let sid = "standard-wire";
        let mut rx = events.subscribe();
        // Same session throughout: exercise both cold and hot model selection.
        for (i, (_, model, path, _, low, max, auto)) in cases.iter().enumerate() {
            let model_id = format!("model-{i}");
            for (step, (id, expected)) in [
                (Value::Null, auto),
                (json!("low"), low),
                (json!("MAX"), max),
                (Value::Null, auto),
            ]
            .into_iter()
            .enumerate()
            {
                let update = router
                    .dispatch(
                        "update_session_model",
                        json!({"request":{
                            "sessionId":sid,"modelName":model_id,"reasoningPreset":id
                        }}),
                        events.clone(),
                    )
                    .await;
                assert!(update.error.is_none(), "{:?}", update.error);
                let turn_id = format!("turn-{i}-{step}");
                let start = router
                    .dispatch(
                        "start_dialog_turn",
                        json!({"request":{
                            "sessionId":sid,"workspacePath":base,"modelId":model_id,
                            "turnId":turn_id,"agentType":"Standard","userInput":"Wire check"
                        }}),
                        events.clone(),
                    )
                    .await;
                assert!(start.error.is_none(), "{:?}", start.error);
                tokio::time::timeout(std::time::Duration::from_secs(10), async {
                    loop {
                        let event = rx.recv().await.unwrap();
                        if event.payload["turnId"] == turn_id {
                            assert_ne!(
                                event.event, "agentic://dialog-turn-failed",
                                "{}",
                                event.payload
                            );
                            if event.event == "agentic://dialog-turn-completed" {
                                assert_eq!(event.payload["finishReason"], "complete");
                                break;
                            }
                        }
                    }
                })
                .await
                .expect("Standard turn did not complete");
                let bodies = captured.lock().unwrap();
                assert_eq!(bodies.len(), i * 4 + step + 1, "one HTTP request per turn");
                let body = bodies.last().unwrap();
                if expected.is_null() {
                    assert!(
                        body.pointer(path).is_none(),
                        "{model}: Auto must omit {path}"
                    );
                } else {
                    assert_eq!(body.pointer(path), Some(expected), "{model}: {id}");
                }
                if *model == "gpt-6-astra-cf" {
                    assert_eq!(body.pointer("/reasoning/summary"), Some(&Value::Null));
                    assert!(body.get("reasoning_effort").is_none());
                }
                if *model == "claude-3-7-sonnet-uncapped" {
                    assert_eq!(body["max_tokens"], 64000);
                }
                if *model == "gemini-2.5-flash-uncapped" {
                    assert!(body.pointer("/generationConfig/maxOutputTokens").is_none());
                }
                if body.get("contents").is_none() {
                    assert_eq!(body["model"], json!(model));
                }
            }
        }
        assert_eq!(
            store.get_all().await["ai"],
            ai,
            "session controls must not rewrite model defaults"
        );
        server.abort();
        let _ = fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn open_session_applies_explicit_reasoning_effort_and_service_tier_with_empty_auto_presets() {
        let base = make_temp_base("open-reasoning-tier");
        let workdir = base.join("ws");
        fs::create_dir_all(&workdir).unwrap();
        let (config_store, manager) = build_test_manager(&base);
        let events = DaemonEventBus::new(64);

        let ai_cfg = json!({
            "models": [
                {
                    "id": "gpt-6.2-astra-2",
                    "name": "GPT",
                    "model_name": "gpt-6.2-astra",
                    "provider": "openai",
                    "base_url": "https://gateway.example.com/v1",
                    "api_key": "sk-test",
                    "enabled": true,
                    "reasoning": {
                        "catalog": { "source": "auto" },
                        "presets": []
                    }
                }
            ],
            "default_models": {
                "primary": "gpt-6.2-astra-2"
            }
        });
        config_store.set_path("ai", ai_cfg, &events).await.unwrap();

        let summary = manager
            .open_session(
                OpenKernelSessionRequest {
                    session_id: "sess-delegated-max".to_string(),
                    workspace_path: Some(workdir.to_string_lossy().into_owned()),
                    model_id: Some("gpt-6.2-astra-2".to_string()),
                    reasoning_effort: Some("MAX".to_string()),
                    service_tier: Some("priority".to_string()),
                    ..Default::default()
                },
                events.clone(),
            )
            .await
            .expect("open_session with reasoning_effort + service_tier");
        assert_eq!(summary.model, "gpt-6.2-astra");

        {
            let sess = manager.sessions.get("sess-delegated-max").unwrap();
            let guard = sess.value().lock().await;
            assert_eq!(guard.config().reasoning_effort.as_deref(), Some("max"));
            assert_eq!(guard.config().service_tier.as_deref(), Some("priority"));
        }

        // Re-opening an already-live session hot-swaps reasoning_effort & service_tier.
        manager
            .open_session(
                OpenKernelSessionRequest {
                    session_id: "sess-delegated-max".to_string(),
                    workspace_path: Some(workdir.to_string_lossy().into_owned()),
                    reasoning_effort: Some("high".to_string()),
                    service_tier: Some("flex".to_string()),
                    ..Default::default()
                },
                events.clone(),
            )
            .await
            .expect("hot-swap open_session reasoning + tier");

        {
            let sess = manager.sessions.get("sess-delegated-max").unwrap();
            let guard = sess.value().lock().await;
            assert_eq!(guard.config().reasoning_effort.as_deref(), Some("high"));
            assert_eq!(guard.config().service_tier.as_deref(), Some("flex"));
        }

        let _ = fs::remove_dir_all(&base);
    }
}

#[cfg(test)]
#[path = "compaction_rpc_tests.rs"]
mod compaction_rpc_tests;
