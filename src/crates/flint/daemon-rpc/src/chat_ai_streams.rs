//! Real execution backends for `chat_ai.rs` Lane 3 capabilities:
//! 1. `/btw` ephemeral side-question streaming via `flint-kernel` + `DaemonEventBridge`
//! 2. In-editor AI streaming (`editor_ai_stream` / `editor_ai_cancel`) via `flint-kernel` providers
//! 3. Multi-ACP Channel Sync real HTTP discovery, auth/status connection probe, and redacted diff preview
//! 4. Git commit message LLM generation via `flint-kernel` with graceful heuristic fallback
//! 5. Real runtime health and statistics probes for `get_health_status` / `get_statistics`

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use flint_kernel::config::{FreehandConfig, ProviderKind};
use flint_kernel::providers::{Provider, ProviderError, SendContext, StreamEvent};
use flint_kernel::{
    AutoApprovePermissionPort, DualInputQueue, HostPorts, KernelConfig, KernelSession,
    LocalWorkspacePort, ModelCatalogPort, NoopCheckpointPort, ResolvedModelConfig,
    SessionEntryKind, SessionTree,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use tokio::process::Command;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::config::ConfigStore;
use crate::kernel::{DaemonEventBridge, DaemonModelCatalog, TurnStartMetadata};
use crate::DaemonEventBus;

pub(crate) const BTW_SYSTEM_PROMPT: &str = "You are answering a quick, read-only /btw side question based on the inherited conversation context. Answer directly and concisely without running tools or modifying files.";

pub(crate) const EDITOR_AI_SYSTEM_PROMPT: &str = "You are an in-editor AI writing assistant.\n\
Follow the user's prompt exactly.\n\
- Return only the requested document content.\n\
- Do not add wrapper text or explanations unless the prompt explicitly asks for them.\n\
- Do not call tools.\n";

const COMMIT_SYSTEM_PROMPT: &str = "You are a concise Git commit message generator. Output ONLY a single valid JSON object with keys: commit_type (one of feat|fix|docs|style|refactor|perf|test|chore|ci|revert), scope (string or null), title (concise summary without prefix), body (string or null), footer (string or null), confidence (number 0.0-1.0). Do not wrap in commentary.";

const MAX_COMMIT_DIFF_CHARS: usize = 20_000;
const COMMIT_LLM_TIMEOUT: Duration = Duration::from_secs(30);

const CHANNEL_DEFAULT_FETCH_TIMEOUT: Duration = Duration::from_secs(20);
const CHANNEL_DEFAULT_TEST_TIMEOUT: Duration = Duration::from_secs(2);
const CHANNEL_MAX_TIMEOUT_MS: u64 = 60_000;

/// Ensures the workspace-owned rustls/ring crypto provider is installed before any TLS HTTP call.
pub(crate) fn ensure_tls_crypto_provider() {
    openbitfun_core::service::remote_connect::ensure_rustls_crypto_provider();
    flint_host_paths::ensure_ring_crypto_provider();
}

// ============================================================================
// 1. `/btw` Ephemeral Side-Question Kernel Streaming
// ============================================================================

/// Live cancellation & queue handle for an in-flight `/btw` side question.
#[derive(Clone)]
pub(crate) struct ActiveBtwHandle {
    pub(crate) child_session_id: String,
    pub(crate) queue: Option<DualInputQueue>,
    pub(crate) cancel: CancellationToken,
}

impl std::fmt::Debug for ActiveBtwHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ActiveBtwHandle")
            .field("child_session_id", &self.child_session_id)
            .field("has_queue", &self.queue.is_some())
            .field("cancelled", &self.cancel.is_cancelled())
            .finish()
    }
}

impl ActiveBtwHandle {
    pub(crate) fn cancel_now(&self) {
        self.cancel.cancel();
        if let Some(ref queue) = self.queue {
            queue.cancel();
        }
    }
}

/// Converts optional `imageContexts` / `image_contexts` payloads into kernel Responses-style
/// `input_image` parts.
pub(crate) fn extract_btw_image_parts(req: &Value) -> Vec<Value> {
    let Some(arr) = req
        .get("imageContexts")
        .or_else(|| req.get("image_contexts"))
        .and_then(Value::as_array)
    else {
        return Vec::new();
    };
    let mut parts = Vec::new();
    for item in arr {
        if let Some(url) = item
            .get("dataUrl")
            .or_else(|| item.get("data_url"))
            .or_else(|| item.get("image_url"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            parts.push(json!({
                "type": "input_image",
                "image_url": url
            }));
            continue;
        }
        let mime = item
            .get("mimeType")
            .or_else(|| item.get("mime_type"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("image/png");
        if let Some(b64) = item
            .get("base64Data")
            .or_else(|| item.get("base64_data"))
            .or_else(|| item.get("data"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let data_url = if b64.starts_with("data:") {
                b64.to_string()
            } else {
                format!("data:{mime};base64,{b64}")
            };
            parts.push(json!({
                "type": "input_image",
                "image_url": data_url
            }));
        }
    }
    parts
}

/// Loads the parent session's active branch from `<sessions_root>/<parent_session_id>/session.jsonl`
/// if present on disk.
pub(crate) fn load_parent_seed_entries(
    sessions_root: &Path,
    parent_session_id: &str,
) -> Vec<SessionEntryKind> {
    let trimmed = parent_session_id.trim();
    if trimmed.is_empty() {
        return Vec::new();
    }
    let tree_path = sessions_root.join(trimmed).join("session.jsonl");
    if !tree_path.is_file() {
        return Vec::new();
    }
    match SessionTree::load(&tree_path) {
        Ok(tree) => tree
            .active_branch()
            .into_iter()
            .map(|entry| entry.kind.clone())
            .collect(),
        Err(err) => {
            log::warn!(
                "Failed to load parent session tree for /btw (session_id={trimmed}): {err}"
            );
            Vec::new()
        }
    }
}

/// Extracts `(target_model_ref, optional_reasoning_preset)` from a `BtwAskStreamRequest` JSON object.
pub(crate) fn extract_btw_model_request(
    req: &Value,
    parent_model_name: Option<&str>,
) -> (String, Option<String>) {
    let target_obj = req
        .get("initialModelTarget")
        .or_else(|| req.get("initial_model_target"));
    let target_model_ref = target_obj
        .and_then(|t| t.get("selection"))
        .and_then(|sel| {
            let kind = sel.get("kind").and_then(Value::as_str).unwrap_or("");
            if kind == "model" {
                sel.get("model_ref")
                    .or_else(|| sel.get("modelRef"))
                    .and_then(Value::as_str)
            } else if kind == "pool" {
                sel.get("pool_id")
                    .or_else(|| sel.get("poolId"))
                    .and_then(Value::as_str)
            } else {
                None
            }
        })
        .map(str::trim)
        .filter(|s| !s.is_empty());

    let selection_obj = req
        .get("initialModelSelection")
        .or_else(|| req.get("initial_model_selection"));
    let selection_model_id = selection_obj
        .and_then(|s| {
            s.get("modelId")
                .or_else(|| s.get("model_id"))
                .and_then(Value::as_str)
        })
        .map(str::trim)
        .filter(|s| !s.is_empty());

    let direct_model_id = req
        .get("modelId")
        .or_else(|| req.get("model_id"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());

    let parent_fallback = parent_model_name
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("auto"));

    let chosen_model = target_model_ref
        .or(selection_model_id)
        .or(direct_model_id)
        .or(parent_fallback)
        .unwrap_or("primary")
        .to_string();

    let reasoning_preset = target_obj
        .and_then(|t| {
            t.get("reasoningPreset")
                .or_else(|| t.get("reasoning_preset"))
                .and_then(Value::as_str)
        })
        .or_else(|| {
            selection_obj.and_then(|s| {
                s.get("reasoningPreset")
                    .or_else(|| s.get("reasoning_preset"))
                    .and_then(Value::as_str)
            })
        })
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned);

    (chosen_model, reasoning_preset)
}

/// Builds a `flint_kernel::KernelConfig` (`FreehandConfig`) from a resolved model catalog entry.
pub(crate) fn build_kernel_config_from_resolved(
    resolved: &ResolvedModelConfig,
    workdir: PathBuf,
    reasoning_override: Option<String>,
    max_output_tokens_override: Option<u32>,
) -> KernelConfig {
    let mut cfg = KernelConfig::default();
    resolved.clone().apply_to(&mut cfg);
    cfg.max_output_tokens = max_output_tokens_override.or(cfg.max_output_tokens);
    cfg.reasoning_effort = reasoning_override.or(cfg.reasoning_effort);
    cfg.workdir = workdir;
    cfg.compaction.enabled = false;
    cfg
}

/// Resolves a model using the attached kernel manager's catalog when available, or a fresh
/// `DaemonModelCatalog` backed directly by `config_store`.
pub(crate) async fn resolve_catalog_model(
    config_store: &Arc<ConfigStore>,
    kernel_manager: Option<&Arc<crate::kernel::DaemonKernelManager>>,
    preferred_refs: &[&str],
) -> Option<ResolvedModelConfig> {
    if let Some(km) = kernel_manager {
        for model_ref in preferred_refs {
            let trimmed = model_ref.trim();
            if trimmed.is_empty() {
                continue;
            }
            if let Some(resolved) = km.catalog().resolve_model(trimmed).await {
                return Some(resolved);
            }
        }
        return None;
    }

    let catalog = DaemonModelCatalog::new(Arc::clone(config_store));
    for model_ref in preferred_refs {
        let trimmed = model_ref.trim();
        if trimmed.is_empty() {
            continue;
        }
        if let Some(resolved) = catalog.resolve_model(trimmed).await {
            return Some(resolved);
        }
    }
    None
}

pub(crate) struct BtwPreparedRun {
    pub(crate) session: KernelSession,
    pub(crate) queue: DualInputQueue,
    pub(crate) model_target: Value,
}

/// Prepares an ephemeral `flint-kernel` `/btw` session wired to `DaemonEventBridge`.
pub(crate) fn prepare_ephemeral_btw_session(
    child_session_id: &str,
    question: &str,
    user_message_metadata: Option<Value>,
    workdir: PathBuf,
    seed_entries: Vec<SessionEntryKind>,
    resolved: &ResolvedModelConfig,
    reasoning_override: Option<String>,
    events: DaemonEventBus,
) -> Result<BtwPreparedRun, String> {
    ensure_tls_crypto_provider();

    let effective_reasoning = reasoning_override
        .clone()
        .or_else(|| resolved.default_reasoning_effort.clone());
    let cfg = build_kernel_config_from_resolved(
        resolved,
        workdir.clone(),
        reasoning_override,
        None,
    );

    let bridge = Arc::new(DaemonEventBridge::new(child_session_id, events));
    bridge.set_next_turn_metadata(TurnStartMetadata {
        user_input: question.to_string(),
        original_user_input: Some(question.to_string()),
        user_message_metadata,
        workspace_path: Some(workdir.to_string_lossy().into_owned()),
        ..Default::default()
    });

    let ports = HostPorts {
        workspace: Arc::new(LocalWorkspacePort::new(&workdir)),
        permissions: Arc::new(AutoApprovePermissionPort),
        user_input: None,
        checkpoints: Arc::new(NoopCheckpointPort),
        events: bridge,
    };

    let session = KernelSession::open_ephemeral(
        child_session_id.to_string(),
        "btw",
        BTW_SYSTEM_PROMPT,
        cfg,
        ports,
        seed_entries,
    )
    .map_err(|err| format!("failed to open ephemeral /btw kernel session: {err}"))?;

    let queue = session.queue();
    let model_target = json!({
        "sessionId": child_session_id,
        "selection": {
            "kind": "model",
            "model_ref": resolved.id
        },
        "reasoningPreset": effective_reasoning
    });

    Ok(BtwPreparedRun {
        session,
        queue,
        model_target,
    })
}

// ============================================================================
// 2. Editor AI Real Streaming (`editor-ai://text-chunk`, `completed`, `error`)
// ============================================================================

/// Executes a single ephemeral in-editor AI streaming completion directly against `flint-kernel`'s
/// native 4-protocol provider engine, emitting `editor-ai://text-chunk`, `editor-ai://completed`,
/// or `editor-ai://error` events matching `src/apps/desktop/src/api/editor_ai_api.rs` and
/// `EditorAiAPI.ts`.
pub(crate) async fn run_editor_ai_stream_once(
    request_id: String,
    prompt: String,
    resolved: ResolvedModelConfig,
    workdir: PathBuf,
    cancel: CancellationToken,
    events: DaemonEventBus,
) {
    ensure_tls_crypto_provider();

    let mut cfg: FreehandConfig =
        build_kernel_config_from_resolved(&resolved, workdir, None, None);
    cfg.stream = true;
    cfg.parallel_tool_calls = false;

    let provider = Provider::new(cfg.provider);
    let user_item = provider.user_message(&[json!({
        "type": "input_text",
        "text": prompt
    })]);
    let items = [user_item];
    let tools: [Value; 0] = [];
    let mut request_ends = Vec::new();
    let mut no_stream_options = false;
    let mut unsupported_reasoning_fields = HashSet::new();

    let mut full_text = String::new();
    let session_tag = format!("editor-ai-{request_id}");
    let api_key_ref = cfg.api_key.as_deref();
    let send_result = {
        let mut before_send = |_info: &flint_kernel::providers::OutgoingRequestInfo<'_>| {};
        let mut on_stream = |evt: StreamEvent| {
            if cancel.is_cancelled() {
                return;
            }
            if let StreamEvent::TextDelta(text) = evt {
                if text.is_empty() {
                    return;
                }
                full_text.push_str(&text);
                events.emit(
                    "editor-ai://text-chunk",
                    json!({
                        "requestId": request_id,
                        "text": text
                    }),
                );
            }
        };
        let mut send_ctx = SendContext {
            cfg: &cfg,
            prompt: EDITOR_AI_SYSTEM_PROMPT,
            items: &items,
            tools: &tools,
            session_id: &session_tag,
            api_key: api_key_ref,
            request_ends: &mut request_ends,
            no_stream_options: &mut no_stream_options,
            unsupported_reasoning_fields: &mut unsupported_reasoning_fields,
            cancel: cancel.clone(),
            before_send: &mut before_send,
            on_stream: &mut on_stream,
        };
        provider.send(&mut send_ctx).await
    };

    match send_result {
        Ok(resp) => {
            if cancel.is_cancelled() {
                return;
            }
            if full_text.is_empty() {
                let (_, _, digested) = provider.digest(&resp, false);
                if !digested.is_empty() {
                    full_text = digested.clone();
                    events.emit(
                        "editor-ai://text-chunk",
                        json!({
                            "requestId": request_id,
                            "text": digested
                        }),
                    );
                }
            }
            let finish_reason = resp
                .stop_reason
                .clone()
                .or_else(|| Some(resp.status.as_str().to_string()));
            events.emit(
                "editor-ai://completed",
                json!({
                    "requestId": request_id,
                    "fullText": full_text.trim(),
                    "finishReason": finish_reason
                }),
            );
        }
        Err(ProviderError::Cancelled) => {}
        Err(err) => {
            if !cancel.is_cancelled() {
                events.emit(
                    "editor-ai://error",
                    json!({
                        "requestId": request_id,
                        "error": format!("AI call failed: {err}")
                    }),
                );
            }
        }
    }
}

// ============================================================================
// 3. Multi-ACP Channel Sync: Real HTTP Discovery, Auth Probe & Redacted Preview
// ============================================================================

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ChannelSyncProtocol {
    OpenAiCompatible,
    AnthropicCompatible,
    Deepseek,
    Gemini,
}

impl ChannelSyncProtocol {
    pub(crate) fn parse(raw: &str) -> Result<Self, String> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "openai-compatible" | "openai" => Ok(Self::OpenAiCompatible),
            "anthropic-compatible" | "anthropic" => Ok(Self::AnthropicCompatible),
            "deepseek" => Ok(Self::Deepseek),
            "gemini" => Ok(Self::Gemini),
            other => Err(format!(
                "unsupported_protocol: Unsupported channel protocol '{other}'"
            )),
        }
    }

    pub(crate) fn as_wire(self) -> &'static str {
        match self {
            Self::OpenAiCompatible => "openai-compatible",
            Self::AnthropicCompatible => "anthropic-compatible",
            Self::Deepseek => "deepseek",
            Self::Gemini => "gemini",
        }
    }

    pub(crate) fn flint_provider(self) -> &'static str {
        match self {
            Self::OpenAiCompatible => "openai",
            Self::AnthropicCompatible => "anthropic",
            Self::Deepseek => "deepseek",
            Self::Gemini => "gemini",
        }
    }

    pub(crate) fn omp_api(self) -> &'static str {
        match self {
            Self::OpenAiCompatible | Self::Deepseek => "openai-completions",
            Self::AnthropicCompatible => "anthropic-messages",
            Self::Gemini => "google-generative-ai",
        }
    }

    pub(crate) fn opencode_npm(self) -> &'static str {
        match self {
            Self::OpenAiCompatible | Self::Deepseek => "@ai-sdk/openai-compatible",
            Self::AnthropicCompatible => "@ai-sdk/anthropic",
            Self::Gemini => "@ai-sdk/google",
        }
    }

    pub(crate) fn needs_openai_bridge(self) -> bool {
        matches!(self, Self::AnthropicCompatible | Self::Gemini)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct RemoteChannelModel {
    pub(crate) id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) display_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) owned_by: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) context_window: Option<u32>,
}

impl RemoteChannelModel {
    pub(crate) fn label(&self) -> &str {
        self.display_name.as_deref().unwrap_or(&self.id)
    }
}

#[derive(Debug, Clone)]
pub(crate) struct ChannelSyncPaths {
    pub(crate) home_dir: PathBuf,
    pub(crate) config_dir: PathBuf,
    pub(crate) flint_config_path: PathBuf,
}

impl ChannelSyncPaths {
    pub(crate) fn from_env(flint_config_path: &Path) -> Self {
        let home_dir = std::env::var_os("USERPROFILE")
            .or_else(|| std::env::var_os("HOME"))
            .map(PathBuf::from)
            .unwrap_or_else(std::env::temp_dir);
        let config_dir = if cfg!(windows) {
            std::env::var_os("APPDATA")
                .map(PathBuf::from)
                .unwrap_or_else(|| home_dir.join(".config"))
        } else {
            std::env::var_os("XDG_CONFIG_HOME")
                .map(PathBuf::from)
                .unwrap_or_else(|| home_dir.join(".config"))
        };
        Self {
            home_dir,
            config_dir,
            flint_config_path: flint_config_path.to_path_buf(),
        }
    }

    pub(crate) fn omp_path(&self) -> PathBuf {
        self.home_dir.join(".omp").join("agent").join("models.yml")
    }

    pub(crate) fn codex_path(&self) -> PathBuf {
        self.home_dir.join(".codex").join("config.toml")
    }

    pub(crate) fn opencode_path(&self) -> PathBuf {
        if cfg!(windows) {
            self.config_dir.join("opencode").join("opencode.json")
        } else {
            self.home_dir
                .join(".config")
                .join("opencode")
                .join("opencode.json")
        }
    }

    pub(crate) fn claude_code_path(&self, provider_id: &str) -> PathBuf {
        self.home_dir
            .join(".flint")
            .join("acp-profiles")
            .join("claude-code")
            .join(provider_id)
            .join("settings.json")
    }
}

pub(crate) fn mask_secret(secret: &str) -> String {
    let secret = secret.trim();
    if secret.is_empty() {
        return String::new();
    }
    let chars: Vec<char> = secret.chars().collect();
    if chars.len() <= 8 {
        return "\u{2022}\u{2022}\u{2022}\u{2022}".to_string();
    }
    let head: String = chars[..2].iter().collect();
    let tail: String = chars[chars.len() - 2..].iter().collect();
    format!("{head}\u{2022}\u{2022}\u{2022}\u{2022}{tail}")
}

/// Redacts explicit known secrets plus generic credential patterns (`Authorization`, `Bearer`,
/// `api_key`/`apiKey`/`ANTHROPIC_AUTH_TOKEN`/`token`/`secret`/`password`, query keys, `sk-*`, `ghp_*`).
pub(crate) fn redact_secrets(content: &str, known_secrets: &[&str]) -> String {
    const DOTS: &str = "\u{2022}\u{2022}\u{2022}\u{2022}";
    let mut out = content.to_string();
    for secret in known_secrets {
        let s = secret.trim();
        if s.len() >= 4 {
            out = out.replace(s, &mask_secret(s));
        }
    }

    // Line-level key/value and header redaction (covers JSON, YAML, TOML, HTTP headers).
    let mut redacted_lines = Vec::new();
    for line in out.split_inclusive('\n') {
        let (body, nl) = if let Some(stripped) = line.strip_suffix('\n') {
            (stripped, "\n")
        } else {
            (line, "")
        };
        let mut cur = redact_line_key_value(body, DOTS);
        cur = redact_query_params(&cur, DOTS);
        cur = redact_bearer_tokens(&cur, DOTS);
        cur = redact_prefixed_tokens(&cur, "sk-", 8, DOTS);
        cur = redact_prefixed_tokens(&cur, "ghp_", 16, DOTS);
        redacted_lines.push(format!("{cur}{nl}"));
    }
    redacted_lines.concat()
}

fn is_sensitive_key(raw_key: &str) -> bool {
    let key = raw_key
        .trim()
        .trim_matches('"')
        .trim_matches('\'')
        .to_ascii_lowercase();
    matches!(
        key.as_str(),
        "api_key"
            | "apikey"
            | "api-key"
            | "auth_token"
            | "authtoken"
            | "auth-token"
            | "access_token"
            | "accesstoken"
            | "access-token"
            | "refresh_token"
            | "refreshtoken"
            | "refresh-token"
            | "token"
            | "secret"
            | "password"
            | "authorization"
            | "experimental_bearer_token"
            | "anthropic_auth_token"
            | "x-api-key"
            | "x-goog-api-key"
    )
}

fn redact_line_key_value(line: &str, dots: &str) -> String {
    let sep_pos = line
        .find(':')
        .into_iter()
        .chain(line.find('='))
        .min();
    let Some(pos) = sep_pos else {
        return line.to_string();
    };
    let key_part = &line[..pos];
    let sep = &line[pos..pos + 1];
    let rest = &line[pos + 1..];

    // Guard against URLs like `https://...` where `:` is part of scheme.
    if sep == ":" && rest.starts_with("//") {
        return line.to_string();
    }
    if !is_sensitive_key(key_part) {
        return line.to_string();
    }

    let leading_ws_len = rest.len() - rest.trim_start().len();
    let leading_ws = &rest[..leading_ws_len];
    let val_and_trail = &rest[leading_ws_len..];
    if val_and_trail.is_empty() {
        return line.to_string();
    }

    // Preserve JSON/TOML/YAML quotes & trailing commas/braces.
    let (val_token, trailing) = if let Some(after_open) = val_and_trail.strip_prefix('"') {
        if let Some(close_idx) = after_open.find('"') {
            let inner = &after_open[..close_idx];
            if inner.is_empty() || inner == "$" || inner.contains('\u{2022}') {
                return line.to_string();
            }
            return format!(
                "{key_part}{sep}{leading_ws}\"{dots}\"{}",
                &after_open[close_idx + 1..]
            );
        }
        (val_and_trail, "")
    } else if let Some(after_open) = val_and_trail.strip_prefix('\'') {
        if let Some(close_idx) = after_open.find('\'') {
            let inner = &after_open[..close_idx];
            if inner.is_empty() || inner == "$" || inner.contains('\u{2022}') {
                return line.to_string();
            }
            return format!(
                "{key_part}{sep}{leading_ws}'{dots}'{}",
                &after_open[close_idx + 1..]
            );
        }
        (val_and_trail, "")
    } else {
        let end = val_and_trail
            .find(|c: char| matches!(c, ',' | '}' | '#' | '&'))
            .unwrap_or(val_and_trail.len());
        (&val_and_trail[..end], &val_and_trail[end..])
    };

    let trimmed = val_token.trim();
    if trimmed.is_empty() || trimmed == "$" || trimmed.contains('\u{2022}') || trimmed == "null" {
        return line.to_string();
    }
    // Preserve `Bearer ` prefix on Authorization headers.
    let lower = trimmed.to_ascii_lowercase();
    for auth_scheme in ["bearer ", "basic ", "token "] {
        if lower.starts_with(auth_scheme) {
            let prefix = &trimmed[..auth_scheme.len()];
            return format!("{key_part}{sep}{leading_ws}{prefix}{dots}{trailing}");
        }
    }
    format!("{key_part}{sep}{leading_ws}{dots}{trailing}")
}

fn redact_query_params(input: &str, dots: &str) -> String {
    let mut out = input.to_string();
    for needle in ["?key=", "&key=", "?api_key=", "&api_key=", "?token=", "&token=", "?access_token=", "&access_token="] {
        let mut cursor = 0usize;
        while let Some(rel) = out[cursor..].to_ascii_lowercase().find(needle) {
            let val_start = cursor + rel + needle.len();
            let val_end = out[val_start..]
                .find(|c: char| c == '&' || c.is_whitespace() || c == '"' || c == '\'')
                .map(|off| val_start + off)
                .unwrap_or(out.len());
            if val_end > val_start && !out[val_start..val_end].contains('\u{2022}') {
                out.replace_range(val_start..val_end, dots);
                cursor = val_start + dots.len();
            } else {
                cursor = val_end;
            }
        }
    }
    out
}

fn redact_bearer_tokens(input: &str, dots: &str) -> String {
    let mut out = input.to_string();
    let mut cursor = 0usize;
    while let Some(rel) = out[cursor..].to_ascii_lowercase().find("bearer ") {
        let tok_start = cursor + rel + "bearer ".len();
        let tok_end = out[tok_start..]
            .find(|c: char| c.is_whitespace() || matches!(c, '"' | '\'' | ',' | '}'))
            .map(|off| tok_start + off)
            .unwrap_or(out.len());
        if tok_end > tok_start && !out[tok_start..tok_end].contains('\u{2022}') {
            out.replace_range(tok_start..tok_end, dots);
            cursor = tok_start + dots.len();
        } else {
            cursor = tok_end;
        }
    }
    out
}

fn redact_prefixed_tokens(input: &str, prefix: &str, min_tail_len: usize, dots: &str) -> String {
    let mut out = input.to_string();
    let mut cursor = 0usize;
    while let Some(rel) = out[cursor..].find(prefix) {
        let start = cursor + rel;
        let tail_start = start + prefix.len();
        let tail_end = out[tail_start..]
            .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_' || c == '-'))
            .map(|off| tail_start + off)
            .unwrap_or(out.len());
        let tail_len = tail_end - tail_start;
        if tail_len >= min_tail_len {
            let replacement = format!("{prefix}{dots}");
            out.replace_range(start..tail_end, &replacement);
            cursor = start + replacement.len();
        } else {
            cursor = tail_end.max(start + 1);
        }
    }
    out
}

pub(crate) fn normalize_channel_base_url(raw: &str) -> String {
    let mut value = raw.trim().to_string();
    while value.len() > 1 && value.ends_with('/') {
        value.pop();
    }
    value
}

pub(crate) fn is_valid_channel_base_url(raw: &str) -> bool {
    let value = raw.trim();
    if value.is_empty() || value.chars().any(char::is_whitespace) {
        return false;
    }
    let rest = if let Some(rest) = value.strip_prefix("https://") {
        rest
    } else if let Some(rest) = value.strip_prefix("http://") {
        rest
    } else {
        return false;
    };
    let authority = rest.split('/').next().unwrap_or("");
    !authority.is_empty() && !authority.starts_with(':')
}

fn trim_endpoint_suffix(raw: &str) -> &str {
    let mut base = raw.trim();
    while base.len() > 1 && base.ends_with('/') {
        base = &base[..base.len() - 1];
    }
    for suffix in ["/chat/completions", "/completions", "/models", "/messages"] {
        if let Some(stripped) = base.strip_suffix(suffix) {
            if !stripped.is_empty() {
                return stripped;
            }
        }
    }
    base
}

pub(crate) fn channel_models_endpoint(
    protocol: ChannelSyncProtocol,
    base_url: &str,
) -> Result<String, String> {
    let base = trim_endpoint_suffix(base_url);
    if base.is_empty() || !is_valid_channel_base_url(base) {
        return Err("invalid_channel: base URL must be an absolute http(s) URL".to_string());
    }
    match protocol {
        ChannelSyncProtocol::OpenAiCompatible | ChannelSyncProtocol::Deepseek => {
            Ok(format!("{base}/models"))
        }
        ChannelSyncProtocol::AnthropicCompatible => {
            if base.ends_with("/v1") {
                Ok(format!("{base}/models"))
            } else {
                Ok(format!("{base}/v1/models"))
            }
        }
        ChannelSyncProtocol::Gemini => {
            if base.ends_with("/v1") || base.ends_with("/v1beta") {
                Ok(format!("{base}/models"))
            } else {
                Ok(format!("{base}/v1beta/models"))
            }
        }
    }
}

pub(crate) fn channel_cache_key(
    protocol: ChannelSyncProtocol,
    base_url: &str,
    api_key: &str,
) -> String {
    let mut hasher = Sha256::new();
    hasher.update(protocol.as_wire().as_bytes());
    hasher.update(b"\n");
    hasher.update(normalize_channel_base_url(base_url).as_bytes());
    hasher.update(b"\n");
    hasher.update(api_key.as_bytes());
    hex::encode(hasher.finalize())
}

pub(crate) fn derive_channel_provider_id(name: &str, explicit: &str) -> String {
    let explicit = explicit.trim();
    if !explicit.is_empty() {
        let slug = slugify_provider(explicit);
        if !slug.is_empty() {
            return slug;
        }
    }
    let slug = slugify_provider(name);
    if !slug.is_empty() {
        return slug;
    }
    let mut hash: i32 = 0;
    for ch in name.trim().chars() {
        hash = hash
            .wrapping_shl(5)
            .wrapping_sub(hash)
            .wrapping_add(ch as i32);
    }
    let hash = (hash as i64).abs();
    format!("channel-{}", base36_str(hash, 6))
}

fn slugify_provider(value: &str) -> String {
    let mut out = String::new();
    let mut prev_dash = false;
    for ch in value.trim().chars() {
        if ch.is_ascii_alphanumeric() {
            out.push(ch.to_ascii_lowercase());
            prev_dash = false;
        } else if !prev_dash && !out.is_empty() {
            out.push('-');
            prev_dash = true;
        }
    }
    while out.ends_with('-') {
        out.pop();
    }
    out
}

fn base36_str(mut value: i64, max_len: usize) -> String {
    const DIGITS: &[u8; 36] = b"0123456789abcdefghijklmnopqrstuvwxyz";
    if value <= 0 {
        return "0".to_string();
    }
    let mut buf = Vec::new();
    while value > 0 {
        buf.push(DIGITS[(value % 36) as usize]);
        value /= 36;
    }
    buf.reverse();
    let mut out: String = buf.into_iter().map(char::from).collect();
    if out.len() > max_len {
        out.truncate(max_len);
    }
    out
}

/// Parses an OpenAI / Anthropic / Gemini `/models` response body into deduplicated models.
pub(crate) fn parse_remote_model_list(value: &Value) -> Option<Vec<RemoteChannelModel>> {
    let array = value
        .get("data")
        .and_then(Value::as_array)
        .or_else(|| value.get("models").and_then(Value::as_array))?;
    let mut models: Vec<RemoteChannelModel> = Vec::new();
    for entry in array {
        let raw_id = entry
            .get("id")
            .and_then(Value::as_str)
            .or_else(|| entry.get("name").and_then(Value::as_str))
            .or_else(|| entry.as_str());
        let Some(raw_id) = raw_id else { continue };
        let id = raw_id
            .strip_prefix("models/")
            .unwrap_or(raw_id)
            .trim()
            .to_string();
        if id.is_empty() || models.iter().any(|m| m.id == id) {
            continue;
        }
        let display_name = entry
            .get("display_name")
            .or_else(|| entry.get("displayName"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .map(ToOwned::to_owned);
        let owned_by = entry
            .get("owned_by")
            .or_else(|| entry.get("ownedBy"))
            .and_then(Value::as_str)
            .map(ToOwned::to_owned);
        let context_window = [
            entry.get("max_model_len").and_then(Value::as_u64),
            entry.get("context_length").and_then(Value::as_u64),
            entry.get("contextLength").and_then(Value::as_u64),
            entry.get("max_context_length").and_then(Value::as_u64),
            entry.get("context_window").and_then(Value::as_u64),
            entry.get("contextWindow").and_then(Value::as_u64),
            entry.get("inputTokenLimit").and_then(Value::as_u64),
            entry.get("input_token_limit").and_then(Value::as_u64),
            entry.get("max_input_tokens").and_then(Value::as_u64),
            entry
                .get("limits")
                .and_then(|l| l.get("context"))
                .and_then(Value::as_u64),
            entry
                .get("limit")
                .and_then(|l| l.get("context"))
                .and_then(Value::as_u64),
            entry
                .get("top_provider")
                .and_then(|tp| tp.get("context_length"))
                .and_then(Value::as_u64),
        ]
        .into_iter()
        .flatten()
        .find(|&v| v > 0)
        .and_then(|v| u32::try_from(v).ok());
        models.push(RemoteChannelModel {
            id,
            display_name,
            owned_by,
            context_window,
        });
    }
    Some(models)
}

#[derive(Debug, Clone)]
pub(crate) struct ChannelProbeFailure {
    pub(crate) code: String,
    pub(crate) status: Option<u16>,
    pub(crate) message: String,
}

fn status_error_code(status: u16) -> &'static str {
    match status {
        401 | 403 => "unauthorized",
        404 => "not_found",
        408 => "request_timeout",
        409 => "conflict",
        429 => "rate_limited",
        500..=599 => "server_error",
        _ => "http_error",
    }
}

fn provider_error_message(body: &str, proxy: Option<&DiscoveryProxySettings>) -> Option<String> {
    let value: Value = serde_json::from_str(body).ok()?;
    let text = value
        .get("error")
        .and_then(|e| e.get("message"))
        .and_then(Value::as_str)
        .or_else(|| value.get("error").and_then(Value::as_str))
        .or_else(|| value.get("message").and_then(Value::as_str))?;
    // Check the decoded, untruncated message: truncation could split an echoed credential.
    if proxy.is_some_and(|p| p.may_expose_credentials(text)) {
        return None;
    }
    let trimmed: String = text.chars().take(300).collect();
    if trimmed.trim().is_empty() {
        None
    } else {
        Some(trimmed)
    }
}

fn channel_timeout(timeout_ms: Option<u64>, default: Duration) -> Duration {
    match timeout_ms {
        Some(ms) if ms > 0 => Duration::from_millis(ms.min(CHANNEL_MAX_TIMEOUT_MS)),
        _ => default,
    }
}

fn build_channel_http_client(
    proxy: &DiscoveryProxySettings,
    loopback: bool,
) -> Result<reqwest::Client, String> {
    ensure_tls_crypto_provider();
    let builder = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(2))
        .user_agent(concat!("FlintChannelSync/", env!("CARGO_PKG_VERSION")));
    let builder = if loopback {
        builder.no_proxy()
    } else {
        apply_configured_proxy(builder, proxy)?
    };
    builder
        .build()
        .map_err(|err| redact_secrets(&err.without_url().to_string(), &[]))
}

fn validate_channel_probe_inputs(base_url: &str, api_key: &str) -> Result<(), ChannelProbeFailure> {
    if !is_valid_channel_base_url(base_url) {
        return Err(ChannelProbeFailure {
            code: "invalid_channel".to_string(),
            status: None,
            message: "base URL must be an absolute http(s) URL".to_string(),
        });
    }
    if api_key.trim().is_empty() || api_key.chars().any(char::is_whitespace) {
        return Err(ChannelProbeFailure {
            code: "invalid_channel".to_string(),
            status: None,
            message: "API key is required and must not contain whitespace".to_string(),
        });
    }
    Ok(())
}

async fn request_channel_models_http(
    store: &ConfigStore,
    protocol: ChannelSyncProtocol,
    base_url: &str,
    api_key: &str,
    timeout: Duration,
) -> Result<Vec<RemoteChannelModel>, ChannelProbeFailure> {
    validate_channel_probe_inputs(base_url, api_key)?;
    let endpoint = channel_models_endpoint(protocol, &normalize_channel_base_url(base_url))
        .map_err(|msg| ChannelProbeFailure {
            code: "invalid_channel".to_string(),
            status: None,
            message: msg,
        })?;
    let proxy = parse_proxy_from_config_root(&store.get_all().await);
    let loopback = flint_kernel::providers::is_loopback_url(&endpoint);
    let client =
        build_channel_http_client(&proxy, loopback).map_err(|message| ChannelProbeFailure {
            code: "io_error".to_string(),
            status: None,
            message,
        })?;
    let started = Instant::now();

    let mut req_builder = client.get(&endpoint).header("accept", "application/json");
    req_builder = match protocol {
        ChannelSyncProtocol::AnthropicCompatible => req_builder
            .header("x-api-key", api_key)
            .header("anthropic-version", "2023-06-01"),
        ChannelSyncProtocol::Gemini => req_builder.header("x-goog-api-key", api_key),
        ChannelSyncProtocol::OpenAiCompatible | ChannelSyncProtocol::Deepseek => {
            req_builder.header("authorization", format!("Bearer {api_key}"))
        }
    };

    let budget = tokio::time::timeout(timeout, async {
        let resp = req_builder.send().await?;
        let status = resp.status();
        let body = resp.text().await?;
        Ok::<_, reqwest::Error>((status, body))
    })
    .await;

    let (status, body) = match budget {
        Err(_) => {
            return Err(ChannelProbeFailure {
                code: "request_timeout".to_string(),
                status: None,
                message: format!(
                    "request timed out after {} ms",
                    started.elapsed().as_millis() as u64
                ),
            });
        }
        Ok(Err(err)) => {
            let code = if err.is_timeout() {
                "request_timeout"
            } else if err.is_connect() {
                "connect_failed"
            } else {
                "request_failed"
            };
            let lead = if err.is_timeout() {
                format!(
                    "request timed out after {} ms",
                    started.elapsed().as_millis() as u64
                )
            } else {
                format!(
                    "request failed after {} ms",
                    started.elapsed().as_millis() as u64
                )
            };
            let err = if !loopback && proxy.url.is_some() {
                err.without_url()
            } else {
                err
            };
            let detail = redact_secrets(&err.to_string(), &[api_key]);
            return Err(ChannelProbeFailure {
                code: code.to_string(),
                status: err.status().map(|s| s.as_u16()),
                message: format!("{lead}: {detail}"),
            });
        }
        Ok(Ok(pair)) => pair,
    };

    if !status.is_success() {
        let detail = provider_error_message(&body, (!loopback).then_some(&proxy));
        let code = status_error_code(status.as_u16());
        let raw_msg = match detail {
            Some(d) => format!("HTTP {}: {}", status.as_u16(), d),
            None => format!(
                "HTTP {} from {}",
                status.as_u16(),
                redact_secrets(&endpoint, &[api_key])
            ),
        };
        return Err(ChannelProbeFailure {
            code: code.to_string(),
            status: Some(status.as_u16()),
            message: redact_secrets(&raw_msg, &[api_key]),
        });
    }

    let value: Value = serde_json::from_str(&body).map_err(|_| ChannelProbeFailure {
        code: "json_parse_failed".to_string(),
        status: Some(status.as_u16()),
        message: "model listing is not valid JSON".to_string(),
    })?;

    parse_remote_model_list(&value).ok_or_else(|| ChannelProbeFailure {
        code: "json_parse_failed".to_string(),
        status: Some(status.as_u16()),
        message: "model listing payload has no models array".to_string(),
    })
}

/// Real HTTP model discovery for `flint_channel_sync_fetch_models`.
pub(crate) async fn http_fetch_channel_models(
    store: &ConfigStore,
    protocol_raw: &str,
    base_url: &str,
    api_key: &str,
    timeout_ms: Option<u64>,
) -> Result<(ChannelSyncProtocol, Vec<RemoteChannelModel>), String> {
    let protocol = ChannelSyncProtocol::parse(protocol_raw)?;
    let timeout = channel_timeout(timeout_ms, CHANNEL_DEFAULT_FETCH_TIMEOUT);
    let models = request_channel_models_http(store, protocol, base_url, api_key, timeout)
        .await
        .map_err(|f| format!("{}: {}", f.code, f.message))?;
    Ok((protocol, models))
}

/// Real HTTP status + auth + JSON payload verification for `flint_channel_sync_test_connection`.
pub(crate) async fn http_test_channel_connection(
    store: &ConfigStore,
    protocol_raw: &str,
    base_url: &str,
    api_key: &str,
    timeout_ms: Option<u64>,
) -> Value {
    let started = Instant::now();
    let protocol = match ChannelSyncProtocol::parse(protocol_raw) {
        Ok(p) => p,
        Err(msg) => {
            return json!({
                "ok": false,
                "latencyMs": started.elapsed().as_millis() as u64,
                "errorCode": "unsupported_protocol",
                "message": msg
            });
        }
    };
    let timeout = channel_timeout(timeout_ms, CHANNEL_DEFAULT_TEST_TIMEOUT);
    match request_channel_models_http(store, protocol, base_url, api_key, timeout).await {
        Ok(models) => {
            let message = if models.is_empty() {
                "connection succeeded but no models were listed".to_string()
            } else {
                format!("{} models available", models.len())
            };
            json!({
                "ok": true,
                "latencyMs": started.elapsed().as_millis() as u64,
                "status": 200,
                "message": message
            })
        }
        Err(failure) => {
            let mut out = json!({
                "ok": false,
                "latencyMs": started.elapsed().as_millis() as u64,
                "errorCode": failure.code,
                "message": failure.message
            });
            if let Some(status) = failure.status {
                out["status"] = json!(status);
            }
            out
        }
    }
}

/// Resolves all 5 channel sync targets with real filesystem availability checks.
pub(crate) fn resolve_channel_sync_targets_for_paths(
    paths: &ChannelSyncPaths,
    provider_id: Option<&str>,
) -> Vec<Value> {
    let mut out = Vec::with_capacity(5);
    // 1. Flint built-in registry
    out.push(json!({
        "id": "flint",
        "filePath": paths.flint_config_path.to_string_lossy(),
        "format": "flint-config",
        "available": true,
        "availability": "ready",
        "detail": "managed by Flint"
    }));

    // 2-4. File-based ACP clients
    let file_specs: [(&str, PathBuf, &str, bool); 3] = [
        ("omp", paths.omp_path(), "yaml", false),
        ("codex", paths.codex_path(), "toml", false),
        ("opencode", paths.opencode_path(), "json", false),
    ];
    for (id, path, format, creates_parent) in file_specs {
        out.push(probe_file_target_status(id, &path, format, creates_parent));
    }

    // 5. Claude Code isolated profile
    if let Some(pid) = provider_id.map(str::trim).filter(|s| !s.is_empty()) {
        let path = paths.claude_code_path(pid);
        out.push(probe_file_target_status("claude-code", &path, "json", true));
    } else {
        out.push(json!({
            "id": "claude-code",
            "filePath": Value::Null,
            "format": "json",
            "available": true,
            "availability": "ready",
            "detail": "path is resolved from the channel name"
        }));
    }
    out
}

fn probe_file_target_status(
    id: &str,
    path: &Path,
    format: &str,
    creates_parent: bool,
) -> Value {
    let display_path = path.to_string_lossy().to_string();
    let parent_ready = path.parent().is_some_and(Path::is_dir);
    if !parent_ready && !creates_parent {
        return json!({
            "id": id,
            "filePath": display_path,
            "format": format,
            "available": false,
            "availability": "missing-parent",
            "detail": "parent directory does not exist"
        });
    }
    let (available, availability, detail): (bool, &str, Option<&str>) = match fs::File::open(path) {
        Ok(_) => (true, "ready", None),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            (true, "ready", Some("file will be created"))
        }
        Err(_) => (
            false,
            "unreadable",
            Some("configuration file is not readable"),
        ),
    };
    let mut obj = json!({
        "id": id,
        "filePath": display_path,
        "format": format,
        "available": available,
        "availability": availability
    });
    if let Some(d) = detail {
        obj["detail"] = Value::String(d.to_string());
    }
    obj
}

fn read_existing_target_file(path: &Path) -> Result<Option<String>, String> {
    match fs::read_to_string(path) {
        Ok(content) => Ok(Some(content)),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(_) => Err(format!("io_error: cannot read {}", path.to_string_lossy())),
    }
}

fn merge_json_objects(base: &mut Map<String, Value>, patch: Map<String, Value>) {
    for (k, v) in patch {
        let merge_obj = matches!(base.get(&k), Some(Value::Object(_)));
        match v {
            Value::Object(patch_obj) if merge_obj => {
                if let Some(Value::Object(base_obj)) = base.get_mut(&k) {
                    merge_json_objects(base_obj, patch_obj);
                }
            }
            other => {
                base.insert(k, other);
            }
        }
    }
}

fn parse_existing_json_object(existing: Option<&str>, label: &str) -> Result<Map<String, Value>, String> {
    let Some(text) = existing else {
        return Ok(Map::new());
    };
    if text.trim().is_empty() {
        return Ok(Map::new());
    }
    let val: Value = serde_json::from_str(text)
        .map_err(|_| format!("json_parse_failed: existing {label} is not valid JSON"))?;
    val.as_object()
        .cloned()
        .ok_or_else(|| format!("json_parse_failed: existing {label} root must be an object"))
}

fn to_pretty_json_trailing_nl(obj: Map<String, Value>) -> String {
    let mut s = serde_json::to_string_pretty(&Value::Object(obj)).unwrap_or_else(|_| "{}".into());
    s.push('\n');
    s
}

fn generate_opencode_merged(
    existing: Option<&str>,
    provider_id: &str,
    channel_name: &str,
    protocol: ChannelSyncProtocol,
    base_url: &str,
    api_key: &str,
    models: &[RemoteChannelModel],
) -> Result<(String, Vec<&'static str>), String> {
    let mut root = parse_existing_json_object(existing, "opencode config")?;
    let mut model_map = Map::new();
    for m in models {
        let mut entry = Map::new();
        entry.insert("name".to_string(), Value::String(m.label().to_string()));
        if let Some(ctx) = m.context_window {
            entry.insert("limit".to_string(), json!({ "context": ctx, "output": ctx / 2 }));
        }
        model_map.insert(m.id.clone(), Value::Object(entry));
    }

    let mut options = Map::new();
    options.insert("baseURL".to_string(), Value::String(base_url.to_string()));
    options.insert("apiKey".to_string(), Value::String(api_key.to_string()));

    let mut entry = Map::new();
    entry.insert(
        "npm".to_string(),
        Value::String(protocol.opencode_npm().to_string()),
    );
    entry.insert("name".to_string(), Value::String(channel_name.to_string()));
    entry.insert("options".to_string(), Value::Object(options));
    entry.insert("models".to_string(), Value::Object(model_map));

    if !root.contains_key("provider") {
        root.insert("provider".to_string(), Value::Object(Map::new()));
    }
    let provider_root = root
        .get_mut("provider")
        .and_then(Value::as_object_mut)
        .ok_or_else(|| "json_parse_failed: existing opencode provider must be an object".to_string())?;
    let mut merged = match provider_root.get(provider_id) {
        Some(Value::Object(existing_entry)) => existing_entry.clone(),
        Some(_) => {
            return Err(
                "json_parse_failed: existing opencode provider entry must be an object".to_string(),
            )
        }
        None => Map::new(),
    };
    merge_json_objects(&mut merged, entry);
    provider_root.insert(provider_id.to_string(), Value::Object(merged));

    Ok((to_pretty_json_trailing_nl(root), Vec::new()))
}

fn generate_claude_code_merged(
    existing: Option<&str>,
    protocol: ChannelSyncProtocol,
    base_url: &str,
    api_key: &str,
    models: &[RemoteChannelModel],
) -> Result<(String, Vec<&'static str>), String> {
    let mut root = parse_existing_json_object(existing, "Claude Code settings")?;
    let first = models
        .first()
        .ok_or_else(|| "invalid_channel: select at least one model".to_string())?;
    let fast = models.get(1).unwrap_or(first);

    let mut env = match root.get("env") {
        Some(Value::Object(existing_env)) => existing_env.clone(),
        Some(_) => {
            return Err("json_parse_failed: existing Claude Code env must be an object".to_string())
        }
        None => Map::new(),
    };
    let mut patch = Map::new();
    patch.insert(
        "ANTHROPIC_BASE_URL".to_string(),
        Value::String(base_url.to_string()),
    );
    patch.insert(
        "ANTHROPIC_AUTH_TOKEN".to_string(),
        Value::String(api_key.to_string()),
    );
    patch.insert(
        "ANTHROPIC_MODEL".to_string(),
        Value::String(first.id.clone()),
    );
    patch.insert(
        "ANTHROPIC_SMALL_FAST_MODEL".to_string(),
        Value::String(fast.id.clone()),
    );
    merge_json_objects(&mut env, patch);
    root.insert("env".to_string(), Value::Object(env));
    root.insert("model".to_string(), Value::String(first.id.clone()));

    let mut warnings = vec!["claude_profile_uses_config_dir"];
    if protocol != ChannelSyncProtocol::AnthropicCompatible {
        warnings.push("protocol_needs_openai_bridge");
    }
    Ok((to_pretty_json_trailing_nl(root), warnings))
}

fn codex_env_key(provider_id: &str) -> String {
    let mut key = String::from("FLINT_");
    for ch in provider_id.chars() {
        if ch.is_ascii_alphanumeric() {
            key.push(ch.to_ascii_uppercase());
        } else {
            key.push('_');
        }
    }
    key.push_str("_API_KEY");
    key
}

fn codex_escape(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for ch in value.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            other => out.push(other),
        }
    }
    out
}

fn strip_toml_comment(line: &str) -> &str {
    let mut in_basic = false;
    let mut in_literal = false;
    let mut prev = '\0';
    for (idx, ch) in line.char_indices() {
        match ch {
            '"' if !in_literal && prev != '\\' => in_basic = !in_basic,
            '\'' if !in_basic => in_literal = !in_literal,
            '#' if !in_basic && !in_literal => return &line[..idx],
            _ => {}
        }
        prev = ch;
    }
    line
}

fn toml_table_name(line: &str) -> Option<(String, bool)> {
    let trimmed = strip_toml_comment(line).trim();
    if let Some(rest) = trimmed.strip_prefix("[[") {
        return rest
            .strip_suffix("]]")
            .map(|n| (n.trim().to_string(), true));
    }
    if let Some(rest) = trimmed.strip_prefix('[') {
        return rest
            .strip_suffix(']')
            .map(|n| (n.trim().to_string(), false));
    }
    None
}

fn normalize_toml_table_name(name: &str) -> String {
    name.split('.')
        .map(|part| part.trim().trim_matches('"').trim_matches('\'').to_string())
        .collect::<Vec<_>>()
        .join(".")
}

fn toml_assignment_key(line: &str) -> Option<&str> {
    let (key, _) = line.split_once('=')?;
    let key = key.trim().trim_matches('"').trim_matches('\'');
    (!key.is_empty()).then_some(key)
}

fn generate_codex_merged(
    existing: &str,
    provider_id: &str,
    channel_name: &str,
    protocol: ChannelSyncProtocol,
    base_url: &str,
    models: &[RemoteChannelModel],
) -> Result<(String, Vec<&'static str>), String> {
    if !existing.trim().is_empty() {
        let mut seen = HashSet::new();
        for (idx, raw) in existing.lines().enumerate() {
            let line = strip_toml_comment(raw).trim();
            if line.is_empty() {
                continue;
            }
            if let Some((name, is_array)) = toml_table_name(line) {
                let norm = normalize_toml_table_name(&name);
                if !is_array && !seen.insert(norm) {
                    return Err(format!(
                        "toml_parse_failed: duplicate table definition at line {}",
                        idx + 1
                    ));
                }
            }
        }
    }

    let table_name = format!("model_providers.{provider_id}");
    let mut warnings = Vec::new();
    if protocol.needs_openai_bridge() {
        warnings.push("protocol_needs_openai_bridge");
    }
    warnings.push("codex_env_key_required");

    let mut kept = Vec::new();
    let mut seen_table = false;
    let mut skipping_target = false;
    for line in existing.lines() {
        if let Some((name, is_array)) = toml_table_name(line) {
            seen_table = true;
            let norm = normalize_toml_table_name(&name);
            if !is_array && norm == table_name {
                skipping_target = true;
                continue;
            }
            skipping_target = false;
            kept.push(line.to_string());
            continue;
        }
        if skipping_target {
            continue;
        }
        if !seen_table {
            if let Some(key) = toml_assignment_key(line.trim()) {
                if key == "model" || key == "model_provider" {
                    continue;
                }
            }
        }
        kept.push(line.to_string());
    }

    let first_non_empty = kept
        .iter()
        .position(|l| !l.trim().is_empty())
        .unwrap_or(kept.len());
    let last_non_empty = kept
        .iter()
        .rposition(|l| !l.trim().is_empty())
        .map(|i| i + 1)
        .unwrap_or(first_non_empty);
    let kept = &kept[first_non_empty..last_non_empty];

    let model_id = models
        .first()
        .map(|m| m.id.as_str())
        .ok_or_else(|| "invalid_channel: select at least one model".to_string())?;
    let env_key = codex_env_key(provider_id);
    let block = [
        format!("model = \"{}\"", codex_escape(model_id)),
        format!("model_provider = \"{}\"", codex_escape(provider_id)),
        String::new(),
        format!("[{table_name}]"),
        format!("name = \"{}\"", codex_escape(channel_name)),
        format!("base_url = \"{}\"", codex_escape(base_url)),
        "wire_api = \"chat\"".to_string(),
        format!("env_key = \"{env_key}\""),
    ];

    let mut content = String::new();
    for line in &block {
        content.push_str(line);
        content.push('\n');
    }
    if !kept.is_empty() {
        content.push('\n');
        content.push_str(&kept.join("\n"));
        content.push('\n');
    }
    Ok((content, warnings))
}

fn yaml_quote(value: &str) -> String {
    let escaped = value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
        .replace('\r', "\\r");
    format!("\"{escaped}\"")
}

fn render_omp_provider_block(
    provider_id: &str,
    channel_name: &str,
    protocol: ChannelSyncProtocol,
    base_url: &str,
    api_key: &str,
    models: &[RemoteChannelModel],
) -> Vec<String> {
    let mut lines = vec![
        format!("  {provider_id}:"),
        format!("    name: {}", yaml_quote(channel_name)),
        format!("    baseUrl: {}", yaml_quote(base_url)),
        format!("    apiKey: {}", yaml_quote(api_key)),
        format!("    api: {}", protocol.omp_api()),
        "    models:".to_string(),
    ];
    for m in models {
        lines.push(format!("      - id: {}", yaml_quote(&m.id)));
        lines.push(format!("        name: {}", yaml_quote(m.label())));
    }
    lines
}

fn generate_omp_merged(
    existing: &str,
    provider_id: &str,
    channel_name: &str,
    protocol: ChannelSyncProtocol,
    base_url: &str,
    api_key: &str,
    models: &[RemoteChannelModel],
) -> Result<(String, Vec<&'static str>), String> {
    let new_block =
        render_omp_provider_block(provider_id, channel_name, protocol, base_url, api_key, models);
    if existing.trim().is_empty() {
        let mut out = String::from("providers:\n");
        out.push_str(&new_block.join("\n"));
        out.push('\n');
        return Ok((out, Vec::new()));
    }

    let mut out_lines: Vec<String> = Vec::new();
    let mut in_providers = false;
    let mut skipping_target = false;
    let mut inserted = false;
    let target_header = format!("{provider_id}:");

    for line in existing.lines() {
        let indent = line.len() - line.trim_start_matches(' ').len();
        let trimmed = line.trim();

        if !trimmed.is_empty() && !trimmed.starts_with('#') && indent == 0 {
            if in_providers && !inserted {
                out_lines.extend(new_block.clone());
                inserted = true;
            }
            skipping_target = false;
            in_providers = trimmed == "providers:";
            out_lines.push(line.to_string());
            continue;
        }

        if in_providers {
            if !trimmed.is_empty() && !trimmed.starts_with('#') && indent == 2 {
                if trimmed == target_header || trimmed == format!("\"{provider_id}\":") {
                    skipping_target = true;
                    if !inserted {
                        out_lines.extend(new_block.clone());
                        inserted = true;
                    }
                    continue;
                } else {
                    skipping_target = false;
                }
            }
            if skipping_target {
                continue;
            }
        }
        out_lines.push(line.to_string());
    }

    if !inserted {
        if !in_providers {
            out_lines.push("providers:".to_string());
        }
        out_lines.extend(new_block);
    }

    let mut content = out_lines.join("\n");
    if !content.ends_with('\n') {
        content.push('\n');
    }
    Ok((content, Vec::new()))
}

pub(crate) const DEFAULT_FLINT_CONTEXT_WINDOW_TOKENS: u32 = 200_000;
pub(crate) const DETECTED_MAX_CONTEXT_METADATA_KEY: &str = "detected_max_context_window";

pub(crate) fn default_flint_context_window(detected_max: Option<u32>) -> u32 {
    match detected_max {
        Some(v) if v > 0 => v.min(DEFAULT_FLINT_CONTEXT_WINDOW_TOKENS),
        _ => DEFAULT_FLINT_CONTEXT_WINDOW_TOKENS,
    }
}

fn build_flint_registry_snapshot_json(
    provider_id: &str,
    channel_id: &str,
    channel_name: &str,
    protocol: ChannelSyncProtocol,
    base_url: &str,
    models: &[RemoteChannelModel],
) -> String {
    let entries: Vec<Value> = models
        .iter()
        .map(|m| {
            let detected_max = m.context_window.filter(|&v| v > 0);
            let mut metadata = Map::new();
            metadata.insert("flint_channel_id".to_string(), json!(channel_id));
            metadata.insert("flint_provider_id".to_string(), json!(provider_id));
            if let Some(max_ctx) = detected_max {
                metadata.insert(
                    DETECTED_MAX_CONTEXT_METADATA_KEY.to_string(),
                    json!(max_ctx),
                );
            }
            json!({
                "id": format!("{provider_id}:{}", m.id),
                "name": format!("{channel_name} / {}", m.label()),
                "provider": protocol.flint_provider(),
                "model_name": m.id,
                "base_url": base_url,
                "api_key": "",
                "context_window": default_flint_context_window(detected_max),
                "enabled": true,
                "category": "general_chat",
                "capabilities": ["text_chat"],
                "metadata": Value::Object(metadata)
            })
        })
        .collect();
    let payload = json!({
        "providerId": provider_id,
        "channel": {
            "id": channel_id,
            "name": channel_name,
            "protocol": protocol.as_wire(),
            "baseUrl": base_url
        },
        "models": entries
    });
    let mut s = serde_json::to_string_pretty(&payload).unwrap_or_else(|_| "{}".into());
    s.push('\n');
    s
}

fn build_flint_existing_before(
    existing_config_models: &[Value],
    provider_id: &str,
    channel_id: &str,
) -> String {
    let matched: Vec<Value> = existing_config_models
        .iter()
        .filter(|m| {
            let meta_pid = m
                .get("metadata")
                .and_then(|meta| meta.get("flint_provider_id"))
                .and_then(Value::as_str);
            let id_match = m
                .get("id")
                .and_then(Value::as_str)
                .is_some_and(|id| {
                    id.starts_with(&format!("{provider_id}:"))
                        || id.starts_with(&format!("{channel_id}:"))
                        || id.starts_with(&format!("flint-{provider_id}-"))
                });
            meta_pid == Some(provider_id) || meta_pid == Some(channel_id) || id_match
        })
        .cloned()
        .collect();
    if matched.is_empty() {
        return String::new();
    }
    let mut s = serde_json::to_string_pretty(&json!({
        "providerId": provider_id,
        "models": matched
    }))
    .unwrap_or_default();
    if !s.is_empty() {
        s.push('\n');
    }
    s
}

/// Generates real redacted before/after previews for `flint_channel_sync_preview`.
pub(crate) fn preview_channel_sync_for_paths(
    paths: &ChannelSyncPaths,
    existing_flint_models: &[Value],
    channel_id: &str,
    channel_name: &str,
    protocol: ChannelSyncProtocol,
    base_url: &str,
    api_key: &str,
    models: &[RemoteChannelModel],
    requested_targets: &[String],
) -> Result<Vec<Value>, String> {
    let provider_id = derive_channel_provider_id(channel_name, channel_id);
    let norm_base = normalize_channel_base_url(base_url);
    let secrets: [&str; 1] = [api_key];

    let mut previews = Vec::with_capacity(requested_targets.len());
    for target_id in requested_targets {
        match target_id.as_str() {
            "flint" => {
                let before =
                    build_flint_existing_before(existing_flint_models, &provider_id, channel_id);
                let after = build_flint_registry_snapshot_json(
                    &provider_id,
                    channel_id,
                    channel_name,
                    protocol,
                    &norm_base,
                    models,
                );
                let redacted_before = redact_secrets(&before, &secrets);
                let redacted_after = redact_secrets(&after, &secrets);
                previews.push(json!({
                    "targetId": "flint",
                    "filePath": paths.flint_config_path.to_string_lossy(),
                    "format": "flint-config",
                    "changed": !models.is_empty() && redacted_before != redacted_after,
                    "redactedBefore": redacted_before,
                    "redactedAfter": redacted_after,
                    "warnings": []
                }));
            }
            "omp" => {
                let path = paths.omp_path();
                let existing = read_existing_target_file(&path)?;
                let before = existing.clone().unwrap_or_default();
                let (after, warnings) = generate_omp_merged(
                    &before,
                    &provider_id,
                    channel_name,
                    protocol,
                    &norm_base,
                    api_key,
                    models,
                )?;
                previews.push(json!({
                    "targetId": "omp",
                    "filePath": path.to_string_lossy(),
                    "format": "yaml",
                    "changed": after != before,
                    "redactedBefore": redact_secrets(&before, &secrets),
                    "redactedAfter": redact_secrets(&after, &secrets),
                    "warnings": warnings
                }));
            }
            "codex" => {
                let path = paths.codex_path();
                let existing = read_existing_target_file(&path)?;
                let before = existing.clone().unwrap_or_default();
                let (after, warnings) = generate_codex_merged(
                    &before,
                    &provider_id,
                    channel_name,
                    protocol,
                    &norm_base,
                    models,
                )?;
                previews.push(json!({
                    "targetId": "codex",
                    "filePath": path.to_string_lossy(),
                    "format": "toml",
                    "changed": after != before,
                    "redactedBefore": redact_secrets(&before, &secrets),
                    "redactedAfter": redact_secrets(&after, &secrets),
                    "warnings": warnings
                }));
            }
            "opencode" => {
                let path = paths.opencode_path();
                let existing = read_existing_target_file(&path)?;
                let before = existing.clone().unwrap_or_default();
                let (after, warnings) = generate_opencode_merged(
                    existing.as_deref(),
                    &provider_id,
                    channel_name,
                    protocol,
                    &norm_base,
                    api_key,
                    models,
                )?;
                previews.push(json!({
                    "targetId": "opencode",
                    "filePath": path.to_string_lossy(),
                    "format": "json",
                    "changed": after != before,
                    "redactedBefore": redact_secrets(&before, &secrets),
                    "redactedAfter": redact_secrets(&after, &secrets),
                    "warnings": warnings
                }));
            }
            "claude-code" => {
                let path = paths.claude_code_path(&provider_id);
                let existing = read_existing_target_file(&path)?;
                let before = existing.clone().unwrap_or_default();
                let (after, warnings) = generate_claude_code_merged(
                    existing.as_deref(),
                    protocol,
                    &norm_base,
                    api_key,
                    models,
                )?;
                previews.push(json!({
                    "targetId": "claude-code",
                    "filePath": path.to_string_lossy(),
                    "format": "json",
                    "changed": after != before,
                    "redactedBefore": redact_secrets(&before, &secrets),
                    "redactedAfter": redact_secrets(&after, &secrets),
                    "warnings": warnings
                }));
            }
            other => {
                return Err(format!(
                    "invalid_target: Unsupported channel sync target '{other}'"
                ));
            }
        }
    }
    Ok(previews)
}

// ============================================================================
// 4. Git Commit Message LLM Generation (`flint-kernel` + Heuristic Fallback)
// ============================================================================

#[derive(Debug, Deserialize)]
struct AiCommitJsonPayload {
    #[serde(default)]
    commit_type: String,
    #[serde(default)]
    scope: Option<String>,
    #[serde(default)]
    title: String,
    #[serde(default)]
    body: Option<String>,
    #[serde(default)]
    footer: Option<String>,
    #[serde(default)]
    confidence: Option<f32>,
}

#[derive(Debug, Clone)]
pub(crate) struct LlmCommitResult {
    pub(crate) title: String,
    pub(crate) body: Option<String>,
    pub(crate) footer: Option<String>,
    pub(crate) full_message: String,
    pub(crate) commit_type: &'static str,
    pub(crate) scope: Option<String>,
    pub(crate) confidence: f64,
}

fn normalize_commit_type_wire(raw: &str) -> (&'static str, &'static str) {
    match raw.trim().to_ascii_lowercase().as_str() {
        "feat" | "feature" => ("Feat", "feat"),
        "fix" | "bugfix" => ("Fix", "fix"),
        "docs" | "doc" => ("Docs", "docs"),
        "style" => ("Style", "style"),
        "refactor" => ("Refactor", "refactor"),
        "perf" => ("Perf", "perf"),
        "test" | "tests" => ("Test", "test"),
        "ci" => ("CI", "ci"),
        "revert" => ("Revert", "revert"),
        _ => ("Chore", "chore"),
    }
}

pub(crate) fn extract_json_object(raw: &str) -> Option<&str> {
    let trimmed = raw.trim();
    let stripped = trimmed
        .strip_prefix("```json")
        .or_else(|| trimmed.strip_prefix("```"))
        .map(|s| s.trim().strip_suffix("```").unwrap_or(s).trim())
        .unwrap_or(trimmed);
    let start = stripped.find('{')?;
    let end = stripped.rfind('}')?;
    (end > start).then_some(&stripped[start..=end])
}

async fn run_git_capture(repo_path: &Path, args: &[&str]) -> Option<String> {
    let mut cmd = Command::new("git");
    cmd.args(args).current_dir(repo_path);
    #[cfg(target_os = "windows")]
    cmd.creation_flags(0x0800_0000);
    let output = cmd.output().await.ok()?;
    if !output.status.success() {
        return None;
    }
    Some(String::from_utf8_lossy(&output.stdout).into_owned())
}

async fn collect_git_diff_snippet(repo_path: &Path) -> String {
    let staged = run_git_capture(repo_path, &["diff", "--cached", "--unified=2"])
        .await
        .unwrap_or_default();
    let diff_text = if !staged.trim().is_empty() {
        staged
    } else {
        run_git_capture(repo_path, &["diff", "--unified=2"])
            .await
            .unwrap_or_default()
    };

    if diff_text.len() > MAX_COMMIT_DIFF_CHARS {
        let mut end = MAX_COMMIT_DIFF_CHARS;
        while !diff_text.is_char_boundary(end) && end > 0 {
            end -= 1;
        }
        format!(
            "{}\n... [diff truncated, {} total bytes]",
            &diff_text[..end],
            diff_text.len()
        )
    } else {
        diff_text
    }
}

pub(crate) fn format_llm_commit_payload(
    raw_text: &str,
    format: &str,
    language: &str,
    include_body: bool,
    max_title_len: usize,
    files_changed: usize,
) -> Option<LlmCommitResult> {
    let json_slice = extract_json_object(raw_text)?;
    let parsed: AiCommitJsonPayload = serde_json::from_str(json_slice).ok()?;
    let (commit_type, prefix) = normalize_commit_type_wire(&parsed.commit_type);

    let scope = parsed
        .scope
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let body = if include_body {
        parsed
            .body
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
    } else {
        None
    };
    let footer = parsed
        .footer
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

    let clean_title = parsed
        .title
        .trim()
        .lines()
        .next()
        .unwrap_or("")
        .trim()
        .to_string();
    let raw_title = if clean_title.is_empty() {
        if language.eq_ignore_ascii_case("chinese") {
            format!("更新 {files_changed} 个文件")
        } else {
            format!("update {files_changed} files")
        }
    } else {
        clean_title
    };

    let header = if format.eq_ignore_ascii_case("simple") {
        raw_title
    } else if raw_title.starts_with(&format!("{prefix}:"))
        || raw_title.starts_with(&format!("{prefix}("))
    {
        raw_title
    } else if let Some(ref sc) = scope {
        format!("{prefix}({sc}): {raw_title}")
    } else {
        format!("{prefix}: {raw_title}")
    };

    let bounded_title: String = if max_title_len > 0 && header.chars().count() > max_title_len {
        header.chars().take(max_title_len).collect()
    } else {
        header
    };

    let mut full = bounded_title.clone();
    if let Some(ref b) = body {
        full.push_str("\n\n");
        full.push_str(b);
    }
    if let Some(ref f) = footer {
        full.push_str("\n\n");
        full.push_str(f);
    }

    let confidence = f64::from(parsed.confidence.unwrap_or(0.85).clamp(0.0, 1.0));
    Some(LlmCommitResult {
        title: bounded_title,
        body,
        footer,
        full_message: full,
        commit_type,
        scope,
        confidence,
    })
}

/// Attempts to generate a Git commit message via an ephemeral `flint-kernel` session using
/// `"fast"` (with fallback to `"primary"`). Returns `None` if no model is configured or if the
/// model call fails/times out/returns invalid JSON, allowing the caller to fall back cleanly.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn try_generate_commit_message_with_llm(
    config_store: &Arc<ConfigStore>,
    kernel_manager: Option<&Arc<crate::kernel::DaemonKernelManager>>,
    repo_path: &Path,
    file_changes: &[Value],
    total_additions: u64,
    total_deletions: u64,
    options: Option<&Value>,
) -> Option<LlmCommitResult> {
    if file_changes.is_empty() {
        return None;
    }
    let resolved = resolve_catalog_model(config_store, kernel_manager, &["fast", "primary"]).await?;
    ensure_tls_crypto_provider();

    let format = options
        .and_then(|o| o.get("format").and_then(Value::as_str))
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("Conventional");
    let language = options
        .and_then(|o| o.get("language").and_then(Value::as_str))
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("Chinese");
    let include_body = options
        .and_then(|o| {
            o.get("includeBody")
                .or_else(|| o.get("include_body"))
                .and_then(Value::as_bool)
        })
        .unwrap_or(true);
    let max_title_len = options
        .and_then(|o| {
            o.get("maxTitleLength")
                .or_else(|| o.get("max_title_length"))
                .and_then(Value::as_u64)
        })
        .and_then(|v| usize::try_from(v).ok())
        .unwrap_or(72)
        .clamp(24, 120);

    let diff_text = collect_git_diff_snippet(repo_path).await;
    let files_list = file_changes
        .iter()
        .take(40)
        .map(|fc| {
            let ct = fc
                .get("changeType")
                .and_then(Value::as_str)
                .unwrap_or("Modified");
            let p = fc.get("path").and_then(Value::as_str).unwrap_or("file");
            let add = fc.get("additions").and_then(Value::as_u64).unwrap_or(0);
            let del = fc.get("deletions").and_then(Value::as_u64).unwrap_or(0);
            format!("- {ct} {p} (+{add}/-{del})")
        })
        .collect::<Vec<_>>()
        .join("\n");

    let lang_hint = if language.eq_ignore_ascii_case("chinese") {
        "Chinese (简体中文)"
    } else {
        "English"
    };
    let user_prompt = format!(
        "Generate a commit message in {lang_hint}.\nFormat: {format}\nMax title length: {max_title_len}\nInclude body: {include_body}\n\nChanged files ({}, +{total_additions} / -{total_deletions}):\n{files_list}\n\nDiff:\n{diff_text}",
        file_changes.len()
    );

    let mut cfg: FreehandConfig =
        build_kernel_config_from_resolved(&resolved, repo_path.to_path_buf(), None, Some(1024));
    cfg.stream = true;
    cfg.parallel_tool_calls = false;

    let provider = Provider::new(cfg.provider);
    let user_item = provider.user_message(&[json!({
        "type": "input_text",
        "text": user_prompt
    })]);
    let items = [user_item];
    let tools: [Value; 0] = [];
    let mut request_ends = Vec::new();
    let mut no_stream_options = false;
    let mut unsupported_reasoning_fields = HashSet::new();
    let cancel = CancellationToken::new();
    let session_tag = format!("commit-msg-{}", Uuid::new_v4());
    let api_key_ref = cfg.api_key.as_deref();

    let mut raw_text = String::new();
    let send_result = {
        let mut before_send = |_info: &flint_kernel::providers::OutgoingRequestInfo<'_>| {};
        let mut on_stream = |evt: StreamEvent| {
            if let StreamEvent::TextDelta(text) = evt {
                raw_text.push_str(&text);
            }
        };
        let mut send_ctx = SendContext {
            cfg: &cfg,
            prompt: COMMIT_SYSTEM_PROMPT,
            items: &items,
            tools: &tools,
            session_id: &session_tag,
            api_key: api_key_ref,
            request_ends: &mut request_ends,
            no_stream_options: &mut no_stream_options,
            unsupported_reasoning_fields: &mut unsupported_reasoning_fields,
            cancel: cancel.clone(),
            before_send: &mut before_send,
            on_stream: &mut on_stream,
        };
        tokio::time::timeout(COMMIT_LLM_TIMEOUT, provider.send(&mut send_ctx)).await
    };

    let resp = match send_result {
        Ok(Ok(resp)) => resp,
        Ok(Err(err)) => {
            log::warn!("Commit message LLM generation failed ({err}); falling back to heuristic");
            return None;
        }
        Err(_) => {
            log::warn!("Commit message LLM generation timed out; falling back to heuristic");
            return None;
        }
    };

    if raw_text.trim().is_empty() {
        let (_, _, digested) = provider.digest(&resp, false);
        raw_text = digested;
    }

    format_llm_commit_payload(
        &raw_text,
        format,
        language,
        include_body,
        max_title_len,
        file_changes.len(),
    )
}

// ============================================================================
// 5. Real Daemon Health & Runtime Statistics Probes
// ============================================================================

/// Checks that `path` is either an existing readable directory OR does not exist yet while its
/// nearest existing ancestor is a directory (so on-demand creation can succeed).
fn probe_dir_or_creatable_ancestor(path: &Path) -> bool {
    if path.exists() {
        return path.is_dir() && fs::read_dir(path).is_ok();
    }
    let mut cur = path.parent();
    while let Some(ancestor) = cur {
        if ancestor.exists() {
            return ancestor.is_dir();
        }
        cur = ancestor.parent();
    }
    false
}

/// Counts persisted sessions (directories containing `metadata.json` or `session.jsonl`) under
/// `root` up to a bounded depth so health/stats probes stay fast.
fn count_persisted_session_dirs(root: &Path, max_depth: usize) -> usize {
    if !root.is_dir() {
        return 0;
    }
    let mut count = 0usize;
    let mut stack = vec![(root.to_path_buf(), 0usize)];
    let mut visited = 0usize;
    const MAX_NODES: usize = 2048;

    while let Some((dir, depth)) = stack.pop() {
        if visited >= MAX_NODES {
            break;
        }
        visited += 1;

        if depth > 0 && (dir.join("metadata.json").is_file() || dir.join("session.jsonl").is_file())
        {
            count += 1;
            continue;
        }
        if depth >= max_depth {
            continue;
        }
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                stack.push((path, depth + 1));
            }
        }
    }
    count
}

#[derive(Debug, Clone)]
pub(crate) struct RuntimeProbeSnapshot {
    pub(crate) ai_initialized: bool,
    pub(crate) configured_models: usize,
    pub(crate) enabled_models: usize,
    pub(crate) config_file_exists: bool,
    pub(crate) config_readable: bool,
    pub(crate) filesystem_ready: bool,
    pub(crate) sessions_root_ready: bool,
    pub(crate) search_tools_ready: bool,
    pub(crate) kernel_attached: bool,
    pub(crate) extensions_attached: bool,
    pub(crate) persisted_sessions: usize,
    pub(crate) kernel_sessions: usize,
    pub(crate) active_btw_requests: usize,
    pub(crate) active_editor_ai_requests: usize,
    pub(crate) active_dialog_queues: usize,
    pub(crate) active_workers: usize,
    pub(crate) background_commands: usize,
    pub(crate) sessions_created_counter: u64,
    pub(crate) messages_processed_counter: u64,
    pub(crate) tools_executed_counter: u64,
    pub(crate) client_refresh_epoch: u64,
    pub(crate) uptime_seconds: u64,
}

pub(crate) async fn probe_config_and_storage(
    config_store: &ConfigStore,
    base_dir: &Path,
    sessions_root: &Path,
    projects_root: Option<&Path>,
    kernel_sessions_root: &Path,
) -> (usize, usize, bool, bool, bool, bool, bool, usize, usize) {
    let config_root = config_store.get_all().await;
    let models = config_root
        .get("ai")
        .and_then(|ai| ai.get("models"))
        .and_then(Value::as_array);
    let configured_models = models.map_or(0, Vec::len);
    let enabled_models = models.map_or(0, |arr| {
        arr.iter()
            .filter(|m| m.get("enabled").and_then(Value::as_bool).unwrap_or(true))
            .count()
    });

    let config_path = config_store.path().to_path_buf();
    let base_owned = base_dir.to_path_buf();
    let sessions_owned = sessions_root.to_path_buf();
    let projects_owned = projects_root.map(Path::to_path_buf);
    let kernel_sessions_owned = kernel_sessions_root.to_path_buf();
    let config_in_memory_ok = config_root.is_object();

    let (
        config_file_exists,
        config_readable,
        filesystem_ready,
        sessions_root_ready,
        persisted_sessions,
        kernel_sessions,
    ) = tokio::task::spawn_blocking(move || {
        let config_file_exists = config_path.exists();
        let config_readable = if config_file_exists {
            config_path.is_file()
                && fs::read_to_string(&config_path)
                    .ok()
                    .and_then(|raw| serde_json::from_str::<Value>(&raw).ok())
                    .is_some_and(|v| v.is_object())
        } else {
            config_in_memory_ok && probe_dir_or_creatable_ancestor(&config_path)
        };

        let filesystem_ready = base_owned.is_dir() && fs::read_dir(&base_owned).is_ok();
        let sessions_ok = probe_dir_or_creatable_ancestor(&sessions_owned);
        let projects_ok = projects_owned
            .as_deref()
            .map_or(true, probe_dir_or_creatable_ancestor);
        let kernel_root_ok = probe_dir_or_creatable_ancestor(&kernel_sessions_owned);
        let sessions_root_ready = sessions_ok && projects_ok && kernel_root_ok;

        let mut persisted_sessions = count_persisted_session_dirs(&sessions_owned, 4);
        if let Some(ref proj) = projects_owned {
            if proj != &sessions_owned {
                persisted_sessions += count_persisted_session_dirs(proj, 4);
            }
        }
        let kernel_sessions = count_persisted_session_dirs(&kernel_sessions_owned, 2);

        (
            config_file_exists,
            config_readable,
            filesystem_ready,
            sessions_root_ready,
            persisted_sessions,
            kernel_sessions,
        )
    })
    .await
    .unwrap_or((false, false, false, false, 0, 0));

    let search_tools_ready = filesystem_ready
        && flint_harness::find_builtin_tool("Grep").is_some()
        && flint_harness::find_builtin_tool("Glob").is_some();

    (
        configured_models,
        enabled_models,
        config_file_exists,
        config_readable,
        filesystem_ready,
        sessions_root_ready,
        search_tools_ready,
        persisted_sessions,
        kernel_sessions,
    )
}

pub(crate) fn build_health_status_response(snap: &RuntimeProbeSnapshot) -> Value {
    let ai_client_ready = snap.ai_initialized || snap.enabled_models > 0;
    let mut services = BTreeMap::new();
    services.insert("ai_client", ai_client_ready);
    services.insert("workspace_service", snap.sessions_root_ready);
    services.insert("config_service", snap.config_readable);
    services.insert("filesystem_service", snap.filesystem_ready);
    services.insert("workspace_search_service", snap.search_tools_ready);
    services.insert("daemon_rpc", snap.filesystem_ready && snap.config_readable);

    let all_healthy = services.values().all(|&v| v);
    let degraded_services: Vec<&str> = services
        .iter()
        .filter_map(|(&k, &v)| (!v).then_some(k))
        .collect();
    let status = if all_healthy { "healthy" } else { "degraded" };
    let message = if all_healthy {
        "All services are running normally".to_string()
    } else {
        format!(
            "Degraded services: {}",
            degraded_services.join(", ")
        )
    };

    json!({
        "status": status,
        "message": message,
        "services": services,
        "uptime_seconds": snap.uptime_seconds,
        "details": {
            "aiInitialized": snap.ai_initialized,
            "configuredModels": snap.configured_models,
            "enabledModels": snap.enabled_models,
            "configFileExists": snap.config_file_exists,
            "configReadable": snap.config_readable,
            "kernelAttached": snap.kernel_attached,
            "extensionsAttached": snap.extensions_attached,
            "persistedSessions": snap.persisted_sessions,
            "kernelSessions": snap.kernel_sessions,
            "activeBtwRequests": snap.active_btw_requests,
            "activeEditorAiRequests": snap.active_editor_ai_requests,
            "activeDialogQueues": snap.active_dialog_queues,
            "activeWorkers": snap.active_workers,
            "backgroundCommands": snap.background_commands
        }
    })
}

pub(crate) fn build_statistics_response(snap: &RuntimeProbeSnapshot) -> Value {
    let discovered_sessions = (snap.persisted_sessions + snap.kernel_sessions) as u64;
    let sessions_created = snap.sessions_created_counter.max(discovered_sessions);
    json!({
        "sessions_created": sessions_created,
        "messages_processed": snap.messages_processed_counter,
        "tools_executed": snap.tools_executed_counter,
        "uptime_seconds": snap.uptime_seconds,
        "persisted_sessions": snap.persisted_sessions,
        "kernel_sessions": snap.kernel_sessions,
        "configured_models": snap.configured_models,
        "enabled_models": snap.enabled_models,
        "active_btw_requests": snap.active_btw_requests,
        "active_editor_ai_requests": snap.active_editor_ai_requests,
        "active_dialog_queues": snap.active_dialog_queues,
        "active_workers": snap.active_workers,
        "background_commands": snap.background_commands,
        "client_refresh_epoch": snap.client_refresh_epoch
    })
}

// ============================================================================
// 6. Real Remote Model Discovery & Real AI Connection Check
// ============================================================================

const REMOTE_DISCOVERY_TIMEOUT: Duration = Duration::from_secs(25);
const AI_CONNECTION_TEST_TIMEOUT: Duration = Duration::from_secs(25);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ModelDiscoveryProtocol {
    OpenAiChat,
    OpenAiResponses,
    Anthropic,
    Gemini,
}

impl ModelDiscoveryProtocol {
    fn from_provider_str(raw: &str) -> Self {
        match raw.trim().to_ascii_lowercase().as_str() {
            "anthropic" | "claude" | "anthropic-messages" | "anthropic_messages" => Self::Anthropic,
            "gemini" | "google" | "gemini-native" | "gemini_native" => Self::Gemini,
            "responses" | "response" | "openai-responses" | "openai_responses" | "codex" => {
                Self::OpenAiResponses
            }
            _ => Self::OpenAiChat,
        }
    }

    fn to_provider_kind(self) -> ProviderKind {
        match self {
            Self::OpenAiChat => ProviderKind::OpenAiChat,
            Self::OpenAiResponses => ProviderKind::OpenAiResponses,
            Self::Anthropic => ProviderKind::Anthropic,
            Self::Gemini => ProviderKind::GeminiNative,
        }
    }

    fn default_base_url(self) -> &'static str {
        match self {
            Self::OpenAiChat | Self::OpenAiResponses => "https://api.openai.com/v1",
            Self::Anthropic => "https://api.anthropic.com",
            Self::Gemini => "https://generativelanguage.googleapis.com/v1beta",
        }
    }

    fn default_api_key_env(self) -> &'static str {
        match self {
            Self::OpenAiChat | Self::OpenAiResponses => "OPENAI_API_KEY",
            Self::Anthropic => "ANTHROPIC_API_KEY",
            Self::Gemini => "GEMINI_API_KEY",
        }
    }
}

#[derive(Debug, Clone, Default)]
struct DiscoveryProxySettings {
    url: Option<String>,
    username: Option<String>,
    password: Option<String>,
}

impl DiscoveryProxySettings {
    fn may_expose_credentials(&self, diagnostic: &str) -> bool {
        use base64::{engine::general_purpose::STANDARD, Engine as _};

        // Inline userinfo may be reflected verbatim, percent-decoded or as a Basic token.
        // Don't return untrusted proxy diagnostics in that case.
        if self.url.as_deref().is_some_and(|url| url.contains('@')) {
            return true;
        }
        let Some(username) = self.username.as_deref() else {
            return false;
        };
        let password = self.password.as_deref().unwrap_or("");
        diagnostic.contains(username)
            || (!password.is_empty() && diagnostic.contains(password))
            || diagnostic.contains(&STANDARD.encode(format!("{username}:{password}")))
    }
}

#[derive(Debug, Clone)]
struct ResolvedRemoteConfig {
    provider_raw: String,
    protocol: ModelDiscoveryProtocol,
    base_url: String,
    request_url: Option<String>,
    model_name: Option<String>,
    api_key: Option<String>,
    custom_headers: HashMap<String, String>,
    replace_headers: bool,
    skip_ssl_verify: bool,
    proxy: DiscoveryProxySettings,
}

fn value_non_empty_str<'a>(obj: &'a Value, keys: &[&str]) -> Option<&'a str> {
    for key in keys {
        if let Some(s) = obj
            .get(*key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return Some(s);
        }
    }
    None
}

fn parse_proxy_from_config_root(root: &Value) -> DiscoveryProxySettings {
    let Some(proxy) = root
        .get("ai")
        .and_then(|ai| ai.get("proxy"))
        .filter(|v| v.is_object())
    else {
        return DiscoveryProxySettings::default();
    };
    let enabled = proxy
        .get("enabled")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    if !enabled {
        return DiscoveryProxySettings::default();
    }
    let Some(url) = value_non_empty_str(proxy, &["url", "proxyUrl", "proxy_url"]) else {
        return DiscoveryProxySettings::default();
    };
    DiscoveryProxySettings {
        url: Some(url.to_string()),
        username: value_non_empty_str(proxy, &["username", "user"]).map(ToOwned::to_owned),
        password: proxy
            .get("password")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned),
    }
}

fn parse_custom_headers_map(config: &Value) -> HashMap<String, String> {
    let Some(obj) = config
        .get("custom_headers")
        .or_else(|| config.get("customHeaders"))
        .and_then(Value::as_object)
    else {
        return HashMap::new();
    };
    obj.iter()
        .filter_map(|(k, v)| {
            let key = k.trim();
            let val = v.as_str()?.trim();
            if key.is_empty() {
                None
            } else {
                Some((key.to_string(), val.to_string()))
            }
        })
        .collect()
}

fn find_saved_model_entry<'a>(root: &'a Value, config: &Value) -> Option<&'a Value> {
    let target_id = value_non_empty_str(config, &["id", "modelId", "model_id"])?;
    root.get("ai")
        .and_then(|ai| ai.get("models"))
        .and_then(Value::as_array)?
        .iter()
        .find(|entry| {
            value_non_empty_str(entry, &["id", "modelId", "model_id"])
                .is_some_and(|id| id == target_id)
        })
}

async fn resolve_remote_config(
    config_store: &ConfigStore,
    config: &Value,
) -> ResolvedRemoteConfig {
    let root = config_store.get_all().await;
    let saved = find_saved_model_entry(&root, config);

    let provider_raw = value_non_empty_str(config, &["provider", "format"])
        .or_else(|| saved.and_then(|s| value_non_empty_str(s, &["provider", "format"])))
        .unwrap_or("openai")
        .to_string();
    let protocol = ModelDiscoveryProtocol::from_provider_str(&provider_raw);

    let base_url = value_non_empty_str(config, &["base_url", "baseUrl", "api_base", "apiBase"])
        .or_else(|| {
            saved.and_then(|s| value_non_empty_str(s, &["base_url", "baseUrl", "api_base"]))
        })
        .unwrap_or_else(|| protocol.default_base_url())
        .to_string();

    let request_url = value_non_empty_str(config, &["request_url", "requestUrl"])
        .or_else(|| saved.and_then(|s| value_non_empty_str(s, &["request_url", "requestUrl"])))
        .map(ToOwned::to_owned);

    let model_name = value_non_empty_str(config, &["model_name", "modelName", "model"])
        .or_else(|| saved.and_then(|s| value_non_empty_str(s, &["model_name", "modelName"])))
        .map(ToOwned::to_owned);

    let api_key = value_non_empty_str(config, &["api_key", "apiKey"])
        .map(ToOwned::to_owned)
        .or_else(|| {
            saved
                .and_then(|s| value_non_empty_str(s, &["api_key", "apiKey"]))
                .map(ToOwned::to_owned)
        })
        .or_else(|| {
            let env_name = value_non_empty_str(config, &["api_key_env", "apiKeyEnv"])
                .or_else(|| saved.and_then(|s| value_non_empty_str(s, &["api_key_env"])))
                .unwrap_or_else(|| protocol.default_api_key_env());
            std::env::var(env_name)
                .ok()
                .map(|v| v.trim().to_string())
                .filter(|v| !v.is_empty())
        });

    let mut custom_headers = saved.map(parse_custom_headers_map).unwrap_or_default();
    custom_headers.extend(parse_custom_headers_map(config));

    let replace_headers = value_non_empty_str(config, &["custom_headers_mode", "customHeadersMode"])
        .or_else(|| {
            saved.and_then(|s| {
                value_non_empty_str(s, &["custom_headers_mode", "customHeadersMode"])
            })
        })
        .is_some_and(|mode| mode.eq_ignore_ascii_case("replace"));

    let skip_ssl_verify = config
        .get("skip_ssl_verify")
        .or_else(|| config.get("skipSslVerify"))
        .and_then(Value::as_bool)
        .or_else(|| {
            saved.and_then(|s| {
                s.get("skip_ssl_verify")
                    .or_else(|| s.get("skipSslVerify"))
                    .and_then(Value::as_bool)
            })
        })
        .unwrap_or(false);

    let proxy = parse_proxy_from_config_root(&root);

    ResolvedRemoteConfig {
        provider_raw,
        protocol,
        base_url,
        request_url,
        model_name,
        api_key,
        custom_headers,
        replace_headers,
        skip_ssl_verify,
        proxy,
    }
}

fn normalize_base_url_for_discovery(base_url: &str) -> String {
    base_url
        .trim()
        .trim_end_matches('#')
        .trim_end_matches('/')
        .to_string()
}

fn resolve_openai_models_url(base_url: &str) -> String {
    let mut base = normalize_base_url_for_discovery(base_url);
    let lower = base.to_ascii_lowercase();
    for suffix in ["/chat/completions", "/responses", "/models"] {
        if lower.ends_with(suffix) {
            base.truncate(base.len() - suffix.len());
            break;
        }
    }
    if base.is_empty() {
        "models".to_string()
    } else {
        format!("{base}/models")
    }
}

fn resolve_anthropic_models_url(base_url: &str) -> String {
    let base = normalize_base_url_for_discovery(base_url);
    let lower = base.to_ascii_lowercase();
    if lower.ends_with("/v1/messages") {
        let stripped = &base[..base.len() - "/v1/messages".len()];
        format!("{stripped}/v1/models")
    } else if lower.ends_with("/v1/models") {
        base
    } else if lower.ends_with("/v1") {
        format!("{base}/models")
    } else {
        format!("{base}/v1/models")
    }
}

fn resolve_gemini_models_url(base_url: &str) -> String {
    let mut base = normalize_base_url_for_discovery(base_url);
    if let Some(idx) = base.to_ascii_lowercase().find("/v1beta") {
        base.truncate(idx);
    } else if let Some(idx) = base.to_ascii_lowercase().find("/models/") {
        base.truncate(idx);
    } else if base.to_ascii_lowercase().ends_with("/models") {
        let new_len = base.len() - "/models".len();
        base.truncate(new_len);
    }
    let base = base.trim_end_matches('/');
    format!("{base}/v1beta/models")
}

fn resolve_models_discovery_url(protocol: ModelDiscoveryProtocol, base_url: &str) -> String {
    match protocol {
        ModelDiscoveryProtocol::OpenAiChat | ModelDiscoveryProtocol::OpenAiResponses => {
            resolve_openai_models_url(base_url)
        }
        ModelDiscoveryProtocol::Anthropic => resolve_anthropic_models_url(base_url),
        ModelDiscoveryProtocol::Gemini => resolve_gemini_models_url(base_url),
    }
}

fn apply_configured_proxy(
    builder: reqwest::ClientBuilder,
    proxy: &DiscoveryProxySettings,
) -> Result<reqwest::ClientBuilder, String> {
    let Some(url) = proxy.url.as_deref() else {
        return Ok(builder);
    };
    // The URL itself can contain credentials. Never include it in a diagnostic.
    let mut configured = reqwest::Proxy::all(url).map_err(|_| "Invalid proxy URL".to_string())?;
    if let Some(username) = proxy.username.as_deref() {
        configured = configured.basic_auth(username, proxy.password.as_deref().unwrap_or(""));
    }
    Ok(builder.proxy(configured))
}

fn build_discovery_http_client(
    skip_ssl_verify: bool,
    proxy: &DiscoveryProxySettings,
    timeout: Duration,
) -> Result<reqwest::Client, String> {
    ensure_tls_crypto_provider();
    let mut builder = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(10))
        .timeout(timeout)
        .user_agent(concat!("Flint/", env!("CARGO_PKG_VERSION")));
    if skip_ssl_verify {
        builder = builder.danger_accept_invalid_certs(true);
    }
    apply_configured_proxy(builder, proxy)?
        .build()
        .map_err(|err| format!("Failed to initialize HTTP client: {}", err.without_url()))
}

fn apply_discovery_request_headers(
    mut builder: reqwest::RequestBuilder,
    resolved: &ResolvedRemoteConfig,
) -> reqwest::RequestBuilder {
    if !resolved.replace_headers {
        builder = builder.header("accept", "application/json");
        if let Some(key) = resolved.api_key.as_deref().filter(|k| !k.is_empty()) {
            builder = match resolved.protocol {
                ModelDiscoveryProtocol::OpenAiChat | ModelDiscoveryProtocol::OpenAiResponses => {
                    builder.header("authorization", format!("Bearer {key}"))
                }
                ModelDiscoveryProtocol::Anthropic => builder
                    .header("x-api-key", key)
                    .header("anthropic-version", "2023-06-01"),
                ModelDiscoveryProtocol::Gemini => builder.header("x-goog-api-key", key),
            };
        } else if resolved.protocol == ModelDiscoveryProtocol::Anthropic {
            builder = builder.header("anthropic-version", "2023-06-01");
        }
    }
    for (k, v) in &resolved.custom_headers {
        builder = builder.header(k.as_str(), v.as_str());
    }
    builder
}

fn is_embedding_model_marker(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    ["embedding", "embed", "rerank", "bge-", "text-embedding"]
        .iter()
        .any(|marker| lower.contains(marker))
}

fn extract_entry_context_window(entry: &Value) -> Option<u32> {
    let candidates = [
        entry.get("max_model_len").and_then(Value::as_u64),
        entry.get("context_length").and_then(Value::as_u64),
        entry.get("contextLength").and_then(Value::as_u64),
        entry.get("max_context_length").and_then(Value::as_u64),
        entry.get("context_window").and_then(Value::as_u64),
        entry.get("contextWindow").and_then(Value::as_u64),
        entry.get("inputTokenLimit").and_then(Value::as_u64),
        entry.get("input_token_limit").and_then(Value::as_u64),
        entry.get("max_input_tokens").and_then(Value::as_u64),
        entry
            .get("limits")
            .and_then(|l| l.get("context"))
            .and_then(Value::as_u64),
        entry
            .get("limit")
            .and_then(|l| l.get("context"))
            .and_then(Value::as_u64),
        entry
            .get("top_provider")
            .and_then(|tp| tp.get("context_length"))
            .and_then(Value::as_u64),
    ];
    candidates
        .into_iter()
        .flatten()
        .find(|&v| v > 0)
        .and_then(|v| u32::try_from(v).ok())
}

fn extract_entry_reasoning_efforts(entry: &Value) -> Option<Vec<String>> {
    let arr = entry
        .get("supported_reasoning_efforts")
        .or_else(|| entry.get("reasoning_efforts"))
        .or_else(|| entry.get("thinking_levels"))
        .and_then(Value::as_array)?;
    let mut out = Vec::new();
    for item in arr {
        let Some(s) = item.as_str().map(str::trim).filter(|s| !s.is_empty()) else {
            continue;
        };
        let norm = s.to_ascii_lowercase();
        if !out.contains(&norm) {
            out.push(norm);
        }
    }
    if out.is_empty() {
        None
    } else {
        Some(out)
    }
}

fn push_remote_model_json(
    out: &mut Vec<Value>,
    seen: &mut HashSet<String>,
    id: String,
    display_name: Option<String>,
    context_window: Option<u32>,
    supported_reasoning_efforts: Option<Vec<String>>,
    is_embedding: Option<bool>,
) {
    let trimmed = id.trim().to_string();
    if trimmed.is_empty() || !seen.insert(trimmed.clone()) {
        return;
    }
    let clean_display = display_name
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty() && s != &trimmed);
    let mut obj = Map::new();
    obj.insert("id".to_string(), Value::String(trimmed));
    if let Some(dn) = clean_display {
        obj.insert("display_name".to_string(), Value::String(dn));
    }
    if let Some(cw) = context_window {
        obj.insert("context_window".to_string(), Value::from(cw));
    }
    if let Some(efforts) = supported_reasoning_efforts {
        obj.insert("supported_reasoning_efforts".to_string(), json!(efforts));
    }
    if let Some(emb) = is_embedding {
        obj.insert("is_embedding".to_string(), Value::Bool(emb));
    }
    out.push(Value::Object(obj));
}

fn parse_codex_chatgpt_models_payload(value: &Value) -> Result<Vec<Value>, String> {
    let Some(entries) = value.get("models").and_then(Value::as_array) else {
        return Err("Codex model listing payload has no 'models' array".to_string());
    };
    let mut rows: Vec<(i64, String, Option<String>)> = Vec::new();
    for entry in entries {
        let Some(slug) = entry
            .get("slug")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            continue;
        };
        let hidden = entry
            .get("visibility")
            .and_then(Value::as_str)
            .is_some_and(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "hide" | "hidden"));
        if hidden {
            continue;
        }
        let priority = entry
            .get("priority")
            .and_then(Value::as_i64)
            .unwrap_or(10_000);
        let display_name = entry
            .get("display_name")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned);
        rows.push((priority, slug.to_string(), display_name));
    }
    rows.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    for (_, slug, display_name) in rows {
        push_remote_model_json(&mut out, &mut seen, slug, display_name, None, None, None);
    }
    Ok(out)
}

fn parse_gemini_models_payload(value: &Value) -> Result<Vec<Value>, String> {
    let Some(entries) = value.get("models").and_then(Value::as_array) else {
        return Err("Gemini model listing payload has no 'models' array".to_string());
    };
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    for entry in entries {
        if let Some(methods) = entry
            .get("supportedGenerationMethods")
            .and_then(Value::as_array)
        {
            if !methods.is_empty()
                && !methods
                    .iter()
                    .any(|m| m.as_str() == Some("generateContent"))
            {
                continue;
            }
        }
        let Some(raw_name) = entry
            .get("name")
            .or_else(|| entry.get("id"))
            .and_then(Value::as_str)
        else {
            continue;
        };
        let id = raw_name
            .trim()
            .strip_prefix("models/")
            .unwrap_or(raw_name.trim())
            .to_string();
        let display_name = entry
            .get("displayName")
            .or_else(|| entry.get("display_name"))
            .and_then(Value::as_str)
            .map(ToOwned::to_owned);
        let context_window = extract_entry_context_window(entry);
        let is_embedding = if is_embedding_model_marker(&id) {
            Some(true)
        } else {
            None
        };
        push_remote_model_json(
            &mut out,
            &mut seen,
            id,
            display_name,
            context_window,
            None,
            is_embedding,
        );
    }
    Ok(out)
}

fn parse_standard_models_payload(value: &Value) -> Result<Vec<Value>, String> {
    let array = value
        .get("data")
        .and_then(Value::as_array)
        .or_else(|| value.get("models").and_then(Value::as_array))
        .or_else(|| value.as_array())
        .ok_or_else(|| "Model listing response does not contain a 'data' or 'models' array".to_string())?;

    let mut out = Vec::new();
    let mut seen = HashSet::new();
    for entry in array {
        let Some(raw_id) = entry
            .get("id")
            .and_then(Value::as_str)
            .or_else(|| entry.get("slug").and_then(Value::as_str))
            .or_else(|| entry.get("name").and_then(Value::as_str))
            .or_else(|| entry.as_str())
        else {
            continue;
        };
        let id = raw_id
            .trim()
            .strip_prefix("models/")
            .unwrap_or(raw_id.trim())
            .to_string();
        let display_name = entry
            .get("display_name")
            .or_else(|| entry.get("displayName"))
            .or_else(|| entry.get("name"))
            .and_then(Value::as_str)
            .map(ToOwned::to_owned);
        let context_window = extract_entry_context_window(entry);
        let supported_reasoning_efforts = extract_entry_reasoning_efforts(entry);
        let is_embedding = if is_embedding_model_marker(&id)
            || entry
                .get("root")
                .and_then(Value::as_str)
                .is_some_and(is_embedding_model_marker)
            || entry
                .get("type")
                .and_then(Value::as_str)
                .is_some_and(is_embedding_model_marker)
        {
            Some(true)
        } else {
            None
        };
        push_remote_model_json(
            &mut out,
            &mut seen,
            id,
            display_name,
            context_window,
            supported_reasoning_efforts,
            is_embedding,
        );
    }
    Ok(out)
}

async fn send_models_get_request(
    client: &reqwest::Client,
    url: &str,
    resolved: &ResolvedRemoteConfig,
) -> Result<(reqwest::StatusCode, String), String> {
    let secrets: Vec<&str> = resolved.api_key.as_deref().into_iter().collect();
    let req = apply_discovery_request_headers(client.get(url), resolved);
    let resp = req.send().await.map_err(|err| {
        let detail = redact_secrets(&err.to_string(), &secrets);
        format!("Failed to fetch models from {}: {detail}", redact_secrets(url, &secrets))
    })?;
    let status = resp.status();
    let body = resp.text().await.map_err(|err| {
        let detail = redact_secrets(&err.to_string(), &secrets);
        format!("Failed to read model listing response: {detail}")
    })?;
    Ok((status, body))
}

/// Real HTTP remote model discovery for `list_ai_models_by_config` (Tauri `AIClient::list_models` parity).
pub(crate) async fn http_list_ai_models_by_config(
    config_store: &ConfigStore,
    config: &Value,
) -> Result<Vec<Value>, String> {
    let resolved = resolve_remote_config(config_store, config).await;
    let normalized_base = normalize_base_url_for_discovery(&resolved.base_url);
    let parsed_base = reqwest::Url::parse(&normalized_base)
        .map_err(|_| format!("Invalid API base URL: '{}'", resolved.base_url))?;
    if !matches!(parsed_base.scheme(), "http" | "https") || parsed_base.host_str().is_none() {
        return Err(format!(
            "API base URL must be an absolute http(s) URL: '{}'",
            resolved.base_url
        ));
    }

    let mut url = resolve_models_discovery_url(resolved.protocol, &normalized_base);
    let is_codex_backend = url.contains("chatgpt.com/backend-api/codex");
    if is_codex_backend {
        let sep = if url.contains('?') { '&' } else { '?' };
        url = format!("{url}{sep}client_version=1.0.0");
    }

    let client = build_discovery_http_client(
        resolved.skip_ssl_verify,
        &resolved.proxy,
        REMOTE_DISCOVERY_TIMEOUT,
    )?;

    let (mut status, mut body) = send_models_get_request(&client, &url, &resolved).await?;

    // If an OpenAI-compatible user entered a bare origin (e.g. `https://api.example.com`
    // without `/v1`) and `/models` returned 404, try `/v1/models` once as a convenience fallback.
    if status == reqwest::StatusCode::NOT_FOUND
        && matches!(
            resolved.protocol,
            ModelDiscoveryProtocol::OpenAiChat | ModelDiscoveryProtocol::OpenAiResponses
        )
        && !is_codex_backend
        && matches!(parsed_base.path(), "" | "/")
    {
        let fallback_url = format!("{normalized_base}/v1/models");
        if let Ok((fb_status, fb_body)) =
            send_models_get_request(&client, &fallback_url, &resolved).await
        {
            if fb_status.is_success() {
                status = fb_status;
                body = fb_body;
                url = fallback_url;
            }
        }
    }

    let secrets: Vec<&str> = resolved.api_key.as_deref().into_iter().collect();
    if !status.is_success() {
        let detail = provider_error_message(&body, Some(&resolved.proxy));
        let raw_msg = match detail {
            Some(msg) => format!("Failed to list models: HTTP {} ({msg})", status.as_u16()),
            None => format!(
                "Failed to list models: HTTP {} from {}",
                status.as_u16(),
                redact_secrets(&url, &secrets)
            ),
        };
        return Err(redact_secrets(&raw_msg, &secrets));
    }

    let payload: Value = serde_json::from_str(&body)
        .map_err(|_| "Failed to list models: response body is not valid JSON".to_string())?;

    if is_codex_backend {
        parse_codex_chatgpt_models_payload(&payload)
    } else if resolved.protocol == ModelDiscoveryProtocol::Gemini {
        parse_gemini_models_payload(&payload)
    } else {
        parse_standard_models_payload(&payload)
    }
}

fn classify_connection_error_message_code(error_msg: &str) -> Option<&'static str> {
    let msg = error_msg.to_ascii_lowercase();
    let tls_keywords = [
        "certificate",
        "cert",
        "tls",
        "ssl",
        "rustls",
        "native-tls",
        "handshake",
        "unknownissuer",
        "unknown issuer",
        "invalid peer certificate",
        "peer certificate",
        "certificate verify",
        "certificate verification",
        "invalid certificate",
        "self signed",
        "self-signed",
        "webpki",
    ];
    if tls_keywords.iter().any(|kw| msg.contains(kw)) {
        return Some("tls_or_certificate_issue");
    }

    let proxy_keywords = ["proxy", "tunnel", "connect tunnel", "http connect"];
    if proxy_keywords.iter().any(|kw| msg.contains(kw)) {
        return Some("proxy_issue");
    }

    let network_keywords = [
        "connection failed",
        "error sending request",
        "dns",
        "network",
        "connection refused",
        "connection reset",
        "connection closed",
        "timed out",
        "timeout",
        "econnreset",
        "econnrefused",
        "etimedout",
    ];
    if network_keywords.iter().any(|kw| msg.contains(kw)) {
        return Some("network_issue");
    }
    None
}

fn has_custom_auth_header(headers: &HashMap<String, String>) -> bool {
    headers.keys().any(|k| {
        let lower = k.to_ascii_lowercase();
        matches!(
            lower.as_str(),
            "authorization" | "x-api-key" | "api-key" | "x-goog-api-key"
        )
    })
}

/// Real HTTP/LLM verification for `test_ai_connection` and `test_ai_config_connection`.
pub(crate) async fn http_test_ai_connection(config_store: &ConfigStore, config: &Value) -> Value {
    let started = Instant::now();
    let resolved = resolve_remote_config(config_store, config).await;
    let normalized_base = normalize_base_url_for_discovery(&resolved.base_url);

    let parsed_url = match reqwest::Url::parse(&normalized_base) {
        Ok(u) if matches!(u.scheme(), "http" | "https") && u.host_str().is_some() => u,
        _ => {
            return json!({
                "success": false,
                "response_time_ms": started.elapsed().as_millis() as u64,
                "model_response": Value::Null,
                "message_code": "invalid_url",
                "error_details": format!("Invalid base URL: '{}'", resolved.base_url)
            });
        }
    };

    let host = parsed_url.host_str().unwrap_or("");
    let is_local = matches!(host, "localhost" | "127.0.0.1" | "::1" | "[::1]");
    if resolved.api_key.is_none() && !is_local && !has_custom_auth_header(&resolved.custom_headers) {
        return json!({
            "success": false,
            "response_time_ms": started.elapsed().as_millis() as u64,
            "model_response": Value::Null,
            "message_code": "missing_api_key",
            "error_details": format!(
                "API key is required for provider '{}' at '{}'",
                resolved.provider_raw, resolved.base_url
            )
        });
    }

    let model_name = resolved
        .model_name
        .as_deref()
        .map(str::trim)
        .filter(|m| !m.is_empty() && !m.eq_ignore_ascii_case("default"))
        .map(ToOwned::to_owned);

    // If no specific model name was supplied, verify HTTP reachability & auth against `/models`.
    let Some(model_name) = model_name else {
        return match http_list_ai_models_by_config(config_store, config).await {
            Ok(models) => json!({
                "success": true,
                "response_time_ms": started.elapsed().as_millis() as u64,
                "model_response": format!("Connected ({} models available)", models.len()),
                "message_code": Value::Null,
                "error_details": Value::Null
            }),
            Err(err) => {
                let code = classify_connection_error_message_code(&err);
                json!({
                    "success": false,
                    "response_time_ms": started.elapsed().as_millis() as u64,
                    "model_response": Value::Null,
                    "message_code": code,
                    "error_details": err
                })
            }
        };
    };

    ensure_tls_crypto_provider();
    let mut cfg = FreehandConfig::default();
    cfg.provider = resolved.protocol.to_provider_kind();
    cfg.model = model_name;
    cfg.api_base = normalized_base;
    cfg.request_url = resolved.request_url.clone();
    cfg.api_key = resolved.api_key.clone();
    cfg.custom_headers = resolved.custom_headers.clone();
    cfg.skip_ssl_verify = resolved.skip_ssl_verify;
    cfg.proxy_url = resolved.proxy.url.clone();
    cfg.proxy_username = resolved.proxy.username.clone();
    cfg.proxy_password = resolved.proxy.password.clone();
    cfg.max_output_tokens = Some(32);
    cfg.stream = true;
    cfg.parallel_tool_calls = false;
    cfg.compaction.enabled = false;

    let provider = Provider::new(cfg.provider);
    let user_item = provider.user_message(&[json!({
        "type": "input_text",
        "text": "Reply with OK."
    })]);
    let items = [user_item];
    let tools: [Value; 0] = [];
    let mut request_ends = Vec::new();
    let mut no_stream_options = false;
    let mut unsupported_reasoning_fields = HashSet::new();
    let cancel = CancellationToken::new();
    let session_tag = format!("conn-test-{}", Uuid::new_v4());
    let api_key_ref = cfg.api_key.as_deref();
    let secrets: Vec<&str> = cfg.api_key.as_deref().into_iter().collect();

    let mut raw_text = String::new();
    let send_result = {
        let mut before_send = |_info: &flint_kernel::providers::OutgoingRequestInfo<'_>| {};
        let mut on_stream = |evt: StreamEvent| {
            if let StreamEvent::TextDelta(text) = evt {
                raw_text.push_str(&text);
            }
        };
        let mut send_ctx = SendContext {
            cfg: &cfg,
            prompt: "You are a connectivity probe. Reply briefly with OK.",
            items: &items,
            tools: &tools,
            session_id: &session_tag,
            api_key: api_key_ref,
            request_ends: &mut request_ends,
            no_stream_options: &mut no_stream_options,
            unsupported_reasoning_fields: &mut unsupported_reasoning_fields,
            cancel: cancel.clone(),
            before_send: &mut before_send,
            on_stream: &mut on_stream,
        };
        tokio::time::timeout(AI_CONNECTION_TEST_TIMEOUT, provider.send(&mut send_ctx)).await
    };

    let elapsed_ms = started.elapsed().as_millis() as u64;
    match send_result {
        Ok(Ok(resp)) => {
            if raw_text.trim().is_empty() {
                let (_, _, digested) = provider.digest(&resp, false);
                raw_text = digested;
            }
            let reply = raw_text.trim();
            json!({
                "success": true,
                "response_time_ms": elapsed_ms,
                "model_response": if reply.is_empty() { "OK".to_string() } else { reply.to_string() },
                "message_code": Value::Null,
                "error_details": Value::Null
            })
        }
        Ok(Err(err)) => {
            let redacted = redact_secrets(&err.to_string(), &secrets);
            let code = classify_connection_error_message_code(&redacted);
            json!({
                "success": false,
                "response_time_ms": elapsed_ms,
                "model_response": Value::Null,
                "message_code": code,
                "error_details": redacted
            })
        }
        Err(_) => {
            let msg = format!("Connection test timed out after {elapsed_ms} ms");
            json!({
                "success": false,
                "response_time_ms": elapsed_ms,
                "model_response": Value::Null,
                "message_code": "network_issue",
                "error_details": msg
            })
        }
    }
}

#[cfg(test)]
mod channel_proxy_tests {
    use super::*;
    use crate::{chat_ai::register_chat_ai_commands, sessions::SessionStore, DaemonRouter};
    use axum::http::{HeaderMap, StatusCode, Uri};
    use axum::{Json, Router};
    use base64::{engine::general_purpose::STANDARD, Engine as _};
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[tokio::test]
    async fn channel_sync_fetch_and_test_use_app_proxy_but_bypass_loopback() {
        const USER: &str = "fixture-user";
        const PASSWORD: &str = "fixture-password";
        const REMOTE: &str = "http://channel-sync.invalid/v1";

        let hits = Arc::new(AtomicUsize::new(0));
        let seen = Arc::clone(&hits);
        let token = STANDARD.encode(format!("{USER}:{PASSWORD}"));
        let expected_auth = format!("Basic {token}");
        let app = Router::new().fallback(move |uri: Uri, headers: HeaderMap| {
            let auth = headers
                .get("proxy-authorization")
                .and_then(|v| v.to_str().ok());
            let (status, body) = if uri.authority().is_none() {
                // Origin-form request to the loopback model server, not to the proxy.
                assert!(auth.is_none());
                (StatusCode::OK, json!({ "data": ["direct-model"] }))
            } else {
                assert_eq!(uri.scheme_str(), Some("http"));
                assert_eq!(uri.host(), Some("channel-sync.invalid"));
                assert!(auth == Some(expected_auth.as_str()));
                seen.fetch_add(1, Ordering::Relaxed);
                match uri.path() {
                    "/v1/models" => (StatusCode::OK, json!({ "data": ["proxied-model"] })),
                    "/denied/models" => (
                        StatusCode::PROXY_AUTHENTICATION_REQUIRED,
                        json!({ "error": { "message": format!("Rejected {expected_auth}") } }),
                    ),
                    _ => (StatusCode::NOT_FOUND, Value::Null),
                }
            };
            async move { (status, Json(body)) }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let root = std::env::temp_dir().join(format!("flint-channel-proxy-{}", Uuid::new_v4()));
        let store = Arc::new(ConfigStore::new(root.join("config.json")));
        let events = DaemonEventBus::new(8);
        let mut router = DaemonRouter::new();
        register_chat_ai_commands(
            &mut router,
            Arc::clone(&store),
            Arc::new(SessionStore::new(root.join("sessions"))),
        );
        store
            .set_path(
                "ai.proxy",
                json!({ "enabled": true, "url": proxy_url, "username": USER, "password": PASSWORD }),
                &events,
            )
            .await
            .unwrap();

        let call = |method: &'static str, base: &str| {
            router.dispatch(
                method,
                json!({ "request": { "protocol": "openai-compatible", "baseUrl": base,
                    "apiKey": "channel-fixture", "timeoutMs": 3000 } }),
                events.clone(),
            )
        };
        let fetch = "flint_channel_sync_fetch_models";
        let probe = "flint_channel_sync_test_connection";
        let models = call(fetch, REMOTE).await.result.unwrap();
        assert_eq!(models["models"][0]["id"], "proxied-model");
        let result = call(probe, REMOTE).await.result.unwrap();
        assert_eq!(result["ok"], true);
        assert_eq!(hits.load(Ordering::Relaxed), 2);

        let direct = call(fetch, &format!("{proxy_url}/v1"))
            .await
            .result
            .unwrap();
        assert_eq!(direct["models"][0]["id"], "direct-model");
        assert_eq!(hits.load(Ordering::Relaxed), 2);

        let denied = call(probe, "http://channel-sync.invalid/denied")
            .await
            .result
            .unwrap();
        assert_eq!(denied["status"], 407);
        assert_eq!(denied["errorCode"], "http_error");
        let message = denied["message"].as_str().unwrap();
        assert!(
            !message.contains(USER) && !message.contains(PASSWORD) && !message.contains(&token)
        );
        server.abort();
        fs::remove_dir_all(root).unwrap();
    }
}
