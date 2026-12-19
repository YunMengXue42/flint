use crate::client::utils::{dedupe_remote_models, normalize_base_url_for_discovery};
use crate::client::AIClient;
use crate::providers::reasoning::{
    self, normalize_dashscope_reasoning_effort, normalize_deepseek_reasoning_effort,
    normalize_glm_52_reasoning_effort, normalize_glm_53_reasoning_effort,
    normalize_siliconflow_reasoning_effort, resolve_reasoning_rule, ReasoningApiFormat,
    ReasoningRule,
};
use crate::providers::shared;
use crate::types::{
    ReasoningPresetAction, ReasoningPresetDescriptor, RemoteModelInfo, ToolDefinition,
};
use anyhow::{anyhow, Context, Result};
use reqwest::RequestBuilder;
use serde::Deserialize;

#[derive(Debug, Deserialize)]
struct OpenAIModelsResponse {
    data: Vec<OpenAIModelEntry>,
}

#[derive(Debug, Deserialize, Default)]
struct OpenAIModelLimits {
    #[serde(default)]
    context: Option<u64>,
}

#[derive(Debug, Deserialize, Default)]
struct OpenAITopProvider {
    #[serde(default)]
    context_length: Option<u64>,
}

#[derive(Debug, Deserialize)]
struct OpenAIModelEntry {
    id: String,
    #[serde(default)]
    display_name: Option<String>,
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    root: Option<String>,
    #[serde(default, rename = "type")]
    model_type: Option<String>,
    #[serde(default)]
    max_model_len: Option<u64>,
    #[serde(default)]
    context_length: Option<u64>,
    #[serde(default, rename = "contextLength")]
    context_length_camel: Option<u64>,
    #[serde(default)]
    max_context_length: Option<u64>,
    #[serde(default)]
    context_window: Option<u64>,
    #[serde(default, rename = "contextWindow")]
    context_window_camel: Option<u64>,
    #[serde(default)]
    input_token_limit: Option<u64>,
    #[serde(default, rename = "inputTokenLimit")]
    input_token_limit_camel: Option<u64>,
    #[serde(default)]
    max_input_tokens: Option<u64>,
    #[serde(default)]
    limits: Option<OpenAIModelLimits>,
    #[serde(default)]
    limit: Option<OpenAIModelLimits>,
    #[serde(default)]
    top_provider: Option<OpenAITopProvider>,
    #[serde(default)]
    supported_reasoning_efforts: Option<Vec<String>>,
    #[serde(default)]
    reasoning_efforts: Option<Vec<String>>,
    #[serde(default)]
    thinking_levels: Option<Vec<String>>,
}

impl OpenAIModelEntry {
    fn resolved_context_window(&self) -> Option<u32> {
        [
            self.max_model_len,
            self.context_length,
            self.context_length_camel,
            self.max_context_length,
            self.context_window,
            self.context_window_camel,
            self.input_token_limit,
            self.input_token_limit_camel,
            self.max_input_tokens,
            self.limits.as_ref().and_then(|l| l.context),
            self.limit.as_ref().and_then(|l| l.context),
            self.top_provider.as_ref().and_then(|tp| tp.context_length),
        ]
        .into_iter()
        .flatten()
        .find(|&value| value > 0)
        .and_then(|value| u32::try_from(value).ok())
    }

    fn resolved_supported_reasoning_efforts(&self) -> Option<Vec<String>> {
        let raw = self
            .supported_reasoning_efforts
            .as_ref()
            .or(self.reasoning_efforts.as_ref())
            .or(self.thinking_levels.as_ref())?;
        Some(super::probe::normalize_reasoning_efforts(raw.iter()))
    }

    fn resolved_is_embedding(&self) -> Option<bool> {
        let is_marker = |text: &str| {
            let lower = text.to_ascii_lowercase();
            ["embedding", "embed", "rerank", "bge-", "text-embedding"]
                .iter()
                .any(|marker| lower.contains(marker))
        };
        if is_marker(&self.id)
            || self.root.as_deref().is_some_and(is_marker)
            || self.model_type.as_deref().is_some_and(is_marker)
        {
            Some(true)
        } else {
            None
        }
    }

    fn into_remote_model_info(self) -> RemoteModelInfo {
        let context_window = self.resolved_context_window();
        let supported_reasoning_efforts = self.resolved_supported_reasoning_efforts();
        let is_embedding = self.resolved_is_embedding();
        let display_name = self
            .display_name
            .or(self.name)
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty() && value != &self.id);
        RemoteModelInfo {
            routing: None,
            id: self.id,
            display_name,
            context_window,
            supported_reasoning_efforts,
            is_embedding,
        }
    }
}

pub(crate) fn apply_headers(client: &AIClient, builder: RequestBuilder) -> RequestBuilder {
    shared::apply_header_policy(client, builder, |builder| {
        builder
            .header("Content-Type", "application/json")
            .header("Authorization", format!("Bearer {}", client.config.api_key))
    })
}

fn clear_chat_template_enable_thinking(request_body: &mut serde_json::Value) {
    if let Some(body) = request_body.as_object_mut() {
        let remove_parent = if let Some(kwargs) = body
            .get_mut("chat_template_kwargs")
            .and_then(serde_json::Value::as_object_mut)
        {
            kwargs.remove("enable_thinking");
            kwargs.is_empty()
        } else {
            false
        };
        if remove_parent {
            body.remove("chat_template_kwargs");
        }
    }
}

fn apply_explicit_reasoning_off_strategy(
    request_body: &mut serde_json::Value,
    strategy: &str,
) -> Option<bool> {
    match strategy.trim().to_ascii_lowercase().as_str() {
        "reasoning_effort_none" => {
            if let Some(body) = request_body.as_object_mut() {
                body.remove("thinking");
                body.remove("enable_thinking");
            }
            clear_chat_template_enable_thinking(request_body);
            request_body["reasoning_effort"] = serde_json::json!("none");
            Some(true)
        }
        "chat_template_kwargs_disable" => {
            if let Some(body) = request_body.as_object_mut() {
                body.remove("reasoning_effort");
                body.remove("thinking");
                body.remove("enable_thinking");
                let kwargs = body
                    .entry("chat_template_kwargs")
                    .or_insert_with(|| serde_json::json!({}));
                if !kwargs.is_object() {
                    *kwargs = serde_json::json!({});
                }
                if let Some(obj) = kwargs.as_object_mut() {
                    obj.insert("enable_thinking".to_string(), serde_json::json!(false));
                }
            }
            Some(true)
        }
        "thinking_disabled" => {
            if let Some(body) = request_body.as_object_mut() {
                body.remove("reasoning_effort");
                body.remove("enable_thinking");
            }
            clear_chat_template_enable_thinking(request_body);
            request_body["thinking"] = serde_json::json!({ "type": "disabled" });
            Some(true)
        }
        "omit" => {
            if let Some(body) = request_body.as_object_mut() {
                body.remove("reasoning_effort");
                body.remove("thinking");
                body.remove("enable_thinking");
            }
            clear_chat_template_enable_thinking(request_body);
            Some(true)
        }
        _ => None,
    }
}

pub(crate) fn compile_chat_reasoning_action(
    preset: &ReasoningPresetDescriptor,
    action: &ReasoningPresetAction,
    request_body: &mut serde_json::Value,
    url: &str,
    configured_model: &str,
    reasoning_off_strategy: Option<&str>,
) -> Result<bool> {
    let execution_provider = preset.execution_provider.as_deref().unwrap_or("openai");
    let execution_model = preset
        .execution_model
        .as_deref()
        .unwrap_or(configured_model)
        .trim()
        .to_ascii_lowercase();
    let is_generic_reasoning = shared::is_generic_reasoning_preset(preset);

    // Explicit per-model persisted off strategy takes precedence over all fallback heuristics.
    if let ReasoningPresetAction::Toggle { enabled: false } = action {
        if let Some(strategy) = reasoning_off_strategy {
            if let Some(handled) = apply_explicit_reasoning_off_strategy(request_body, strategy) {
                return Ok(handled);
            }
        }
    }

    // Generic / probed OpenAI-compatible presets must send exact effort values and
    // standard OpenAI/vLLM off semantics without vendor-specific clamping.
    if is_generic_reasoning {
        match action {
            ReasoningPresetAction::Toggle { enabled: false } => {
                if reasoning::apply_openai_compatible_toggle(request_body, false, url) {
                    request_body
                        .as_object_mut()
                        .map(|body| body.remove("reasoning_effort"));
                    return Ok(true);
                }
                if let Some(body) = request_body.as_object_mut() {
                    body.remove("thinking");
                    body.remove("enable_thinking");
                }
                clear_chat_template_enable_thinking(request_body);
                request_body["reasoning_effort"] = serde_json::json!("none");
                return Ok(true);
            }
            ReasoningPresetAction::Toggle { enabled: true } => {
                if !reasoning::apply_openai_compatible_toggle(request_body, true, url) {
                    request_body["thinking"] = serde_json::json!({ "type": "enabled" });
                }
                return Ok(true);
            }
            ReasoningPresetAction::Effort { value } => {
                clear_chat_template_enable_thinking(request_body);
                return reasoning::compile_format_fallback(
                    ReasoningApiFormat::OpenAiChat,
                    &ReasoningPresetAction::Effort {
                        value: value.clone(),
                    },
                    request_body,
                    None,
                );
            }
            _ => {}
        }
    }

    let rule = resolve_reasoning_rule(
        ReasoningApiFormat::OpenAiChat,
        execution_provider,
        url,
        &execution_model,
    );
    let is_deepseek_reasoning_target = matches!(rule, ReasoningRule::DeepSeek { .. });
    let is_glm_reasoning_target = matches!(rule, ReasoningRule::Glm52 | ReasoningRule::Glm53);

    match action {
        ReasoningPresetAction::Toggle { enabled } if is_deepseek_reasoning_target => {
            request_body["thinking"] = serde_json::json!({
                "type": if *enabled { "enabled" } else { "disabled" }
            });
            if !enabled {
                request_body
                    .as_object_mut()
                    .map(|body| body.remove("reasoning_effort"));
            }
            Ok(true)
        }
        ReasoningPresetAction::Effort { value } if is_deepseek_reasoning_target => {
            let normalized = normalize_deepseek_reasoning_effort(&execution_model, value)
                .ok_or_else(|| {
                    anyhow!(
                        "DeepSeek reasoning effort '{}' is unsupported for model '{}'",
                        value,
                        execution_model
                    )
                })?;
            request_body["thinking"] = serde_json::json!({ "type": "enabled" });
            request_body["reasoning_effort"] = serde_json::json!(normalized);
            Ok(true)
        }
        ReasoningPresetAction::Toggle { enabled } if is_glm_reasoning_target => {
            if matches!(rule, ReasoningRule::Glm53) && !enabled {
                request_body["thinking"] = serde_json::json!({ "type": "enabled" });
                return Ok(true);
            }
            request_body["thinking"] = serde_json::json!({
                "type": if *enabled { "enabled" } else { "disabled" }
            });
            if !enabled {
                request_body
                    .as_object_mut()
                    .map(|body| body.remove("reasoning_effort"));
            }
            Ok(true)
        }
        ReasoningPresetAction::Effort { value } if is_glm_reasoning_target => {
            let normalized = match rule {
                ReasoningRule::Glm52 => normalize_glm_52_reasoning_effort(value),
                ReasoningRule::Glm53 => normalize_glm_53_reasoning_effort(value),
                _ => None,
            }
            .ok_or_else(|| anyhow!("GLM reasoning effort '{}' is unsupported", value))?;
            request_body["thinking"] = serde_json::json!({ "type": "enabled" });
            request_body["reasoning_effort"] = serde_json::json!(normalized);
            Ok(true)
        }
        ReasoningPresetAction::Toggle { enabled }
            if matches!(rule, ReasoningRule::DashScope { .. })
                || matches!(rule, ReasoningRule::SiliconFlow { .. }) =>
        {
            if matches!(rule, ReasoningRule::DashScope { forced: true, .. }) && !enabled {
                return Ok(true);
            }
            if !reasoning::apply_openai_compatible_toggle(request_body, *enabled, url) {
                request_body["enable_thinking"] = serde_json::json!(*enabled);
            }
            if !enabled {
                request_body
                    .as_object_mut()
                    .map(|body| body.remove("reasoning_effort"));
            }
            Ok(true)
        }
        ReasoningPresetAction::Effort { value }
            if matches!(rule, ReasoningRule::DashScope { effort: true, .. })
                || matches!(rule, ReasoningRule::SiliconFlow { effort: true }) =>
        {
            let normalized = match rule {
                ReasoningRule::DashScope { .. } => {
                    normalize_dashscope_reasoning_effort(&execution_model, value)
                }
                ReasoningRule::SiliconFlow { .. } => normalize_siliconflow_reasoning_effort(value),
                _ => None,
            }
            .ok_or_else(|| anyhow!("Reasoning effort '{}' is unsupported", value))?;
            request_body["enable_thinking"] = serde_json::json!(true);
            request_body["reasoning_effort"] = serde_json::json!(normalized);
            request_body
                .as_object_mut()
                .map(|body| body.remove("thinking_budget"));
            Ok(true)
        }
        ReasoningPresetAction::BudgetTokens { value }
            if matches!(
                rule,
                ReasoningRule::DashScope { .. } | ReasoningRule::SiliconFlow { .. }
            ) =>
        {
            if !reasoning::apply_openai_compatible_budget(request_body, *value, url) {
                request_body["enable_thinking"] = serde_json::json!(true);
                request_body["thinking_budget"] = serde_json::json!(*value);
            }
            Ok(true)
        }
        ReasoningPresetAction::Toggle { enabled } => {
            if reasoning::apply_openai_compatible_toggle(request_body, *enabled, url) {
                Ok(true)
            } else {
                reasoning::compile_format_fallback(
                    ReasoningApiFormat::OpenAiChat,
                    &ReasoningPresetAction::Toggle { enabled: *enabled },
                    request_body,
                    None,
                )
            }
        }
        ReasoningPresetAction::Effort { value } => reasoning::compile_format_fallback(
            ReasoningApiFormat::OpenAiChat,
            &ReasoningPresetAction::Effort {
                value: value.clone(),
            },
            request_body,
            None,
        ),
        ReasoningPresetAction::BudgetTokens { value } => reasoning::compile_format_fallback(
            ReasoningApiFormat::OpenAiChat,
            &ReasoningPresetAction::BudgetTokens { value: *value },
            request_body,
            None,
        ),
        ReasoningPresetAction::RequestPatch { .. } => {
            unreachable!("patches are compiled by shared code")
        }
    }
}

pub(crate) fn resolve_models_url(client: &AIClient) -> String {
    let mut base = normalize_base_url_for_discovery(&client.config.base_url);

    for suffix in ["/chat/completions", "/responses", "/models"] {
        if base.ends_with(suffix) {
            base.truncate(base.len() - suffix.len());
            break;
        }
    }

    if base.is_empty() {
        return "models".to_string();
    }

    format!("{}/models", base)
}

pub(crate) async fn list_models(client: &AIClient) -> Result<Vec<RemoteModelInfo>> {
    let url = resolve_models_url(client);

    // Codex CLI's ChatGPT backend (`chatgpt.com/backend-api/codex`) hosts a
    // private, non-OpenAI-shaped `/models` endpoint that returns
    // `{ "models": [{ "slug": "...", "display_name": "..." }, ...] }`. Detect
    // and route it through a dedicated parser instead of the public OpenAI
    // schema (which would yield zero models because of the envelope mismatch).
    if url.contains("chatgpt.com/backend-api/codex") {
        return list_codex_chatgpt_models(client, &url).await;
    }

    let response = apply_headers(client, client.client.get(&url))
        .send()
        .await?
        .error_for_status()?;

    let payload: OpenAIModelsResponse = response.json().await?;
    Ok(dedupe_remote_models(
        payload
            .data
            .into_iter()
            .map(OpenAIModelEntry::into_remote_model_info)
            .collect(),
    ))
}

#[derive(Debug, Deserialize)]
struct CodexBackendModelsResponse {
    #[serde(default)]
    models: Vec<CodexBackendModelEntry>,
}

#[derive(Debug, Deserialize)]
struct CodexBackendModelEntry {
    slug: String,
    #[serde(default)]
    display_name: Option<String>,
    /// Codex backend marks deprecated/internal slugs with `visibility = "hide"`.
    /// We only surface entries the CLI itself shows (`list`).
    #[serde(default)]
    visibility: Option<String>,
    #[serde(default)]
    priority: Option<i64>,
}

fn codex_models_from_entries(mut entries: Vec<CodexBackendModelEntry>) -> Vec<RemoteModelInfo> {
    entries.retain(|model| {
        !model.slug.trim().is_empty()
            && !model.visibility.as_deref().is_some_and(|value| {
                matches!(
                    value.trim().to_ascii_lowercase().as_str(),
                    "hide" | "hidden"
                )
            })
    });
    entries.sort_by(|a, b| {
        a.priority
            .unwrap_or(10_000)
            .cmp(&b.priority.unwrap_or(10_000))
            .then_with(|| a.slug.cmp(&b.slug))
    });
    dedupe_remote_models(
        entries
            .into_iter()
            .map(|model| RemoteModelInfo {
                routing: None,
                id: model.slug,
                display_name: model.display_name,
                context_window: None,
                supported_reasoning_efforts: None,
                is_embedding: None,
            })
            .collect(),
    )
}

/// `chatgpt.com/backend-api/codex/models` returns each model's
/// `minimal_client_version`, and only emits entries whose minimum is satisfied
/// by the `client_version` query param. Hermes-agent uses `client_version=1.0.0`
/// for discovery, which avoids accidentally hiding newer models when the local
/// CLI binary is old or unavailable.
fn codex_models_url(base_models_url: &str) -> String {
    let separator = if base_models_url.contains('?') {
        '&'
    } else {
        '?'
    };
    format!("{base_models_url}{separator}client_version=1.0.0")
}

async fn list_codex_chatgpt_models(
    client: &AIClient,
    base_models_url: &str,
) -> Result<Vec<RemoteModelInfo>> {
    let url = codex_models_url(base_models_url);

    let response = apply_headers(client, client.client.get(&url))
        .send()
        .await
        .context("fetch Codex subscription models")?
        .error_for_status()
        .context("Codex subscription model discovery failed")?;
    let payload: CodexBackendModelsResponse = response
        .json()
        .await
        .context("parse Codex subscription models")?;
    let models = codex_models_from_entries(payload.models);
    if models.is_empty() {
        return Err(anyhow!("Codex returned no visible models for this account"));
    }
    Ok(models)
}

pub(crate) fn extract_tool_name(tool: &serde_json::Value) -> String {
    tool.get("function")
        .and_then(|function| function.get("name"))
        .and_then(|name| name.as_str())
        .or_else(|| tool.get("name").and_then(|name| name.as_str()))
        .unwrap_or("unknown")
        .to_string()
}

pub(crate) fn attach_tools(
    request_body: &mut serde_json::Value,
    tools: Option<Vec<serde_json::Value>>,
    target: &str,
) {
    match tools {
        Some(tools) if !tools.is_empty() => {
            let tool_names = tools.iter().map(extract_tool_name).collect::<Vec<_>>();
            shared::log_tool_names(target, tool_names);
            request_body["tools"] = serde_json::Value::Array(tools);
            let has_tool_choice = request_body
                .get("tool_choice")
                .is_some_and(|value| !value.is_null());
            if !has_tool_choice {
                request_body["tool_choice"] = serde_json::Value::String("auto".to_string());
            }
        }
        _ => {
            if request_body
                .as_object_mut()
                .and_then(|object| object.remove("tool_choice"))
                .is_some()
            {
                log::debug!(
                    target: target,
                    "Removed tool_choice from OpenAI request because no tools are attached"
                );
            }
        }
    }
}

pub(crate) fn convert_tools_flat(
    tools: Option<Vec<ToolDefinition>>,
) -> Option<Vec<serde_json::Value>> {
    tools.map(|defs| {
        defs.into_iter()
            .map(|tool| {
                serde_json::json!({
                    "type": "function",
                    "name": tool.name,
                    "description": tool.description,
                    "parameters": tool.parameters,
                    "strict": false,
                })
            })
            .collect()
    })
}

#[cfg(test)]
mod tests {
    use super::attach_tools;
    use crate::providers::reasoning::{
        codex_subscription_model_allowed, is_known_codex_reasoning_model,
    };
    use serde_json::json;

    #[test]
    fn live_codex_catalog_keeps_subscription_only_and_new_models() {
        let payload: super::CodexBackendModelsResponse = serde_json::from_value(json!({
            "models": [
                {"slug": "gpt-5.3-codex-spark", "supported_in_api": false, "priority": 1,
                 "display_name": "GPT-5.3 Codex Spark", "visibility": "list"},
                {"slug": "future-subscription-model", "priority": 2},
                {"slug": "gpt-5.5-pro", "priority": 3},
                {"slug": "internal", "visibility": "hidden"},
                {"slug": "  "},
                {"slug": "gpt-5.3-codex-spark", "priority": 8}
            ]
        }))
        .unwrap();
        let models = super::codex_models_from_entries(payload.models);
        assert_eq!(
            models
                .iter()
                .map(|model| model.id.as_str())
                .collect::<Vec<_>>(),
            [
                "gpt-5.3-codex-spark",
                "future-subscription-model",
                "gpt-5.5-pro"
            ]
        );
        assert_eq!(
            models[0].display_name.as_deref(),
            Some("GPT-5.3 Codex Spark")
        );
    }

    #[test]
    fn attach_tools_removes_tool_choice_without_tools() {
        let mut request_body = json!({
            "model": "test-model",
            "messages": [],
            "stream": true,
            "tool_choice": "none"
        });

        attach_tools(&mut request_body, None, "test");

        assert!(request_body.get("tools").is_none());
        assert!(request_body.get("tool_choice").is_none());
    }

    #[test]
    fn codex_subscription_models_match_opencode_and_allow_future_variants() {
        for model in [
            "gpt-5.5",
            "gpt-5.3-codex-spark",
            "gpt-5.4",
            "gpt-5.4-mini",
            "gpt-5.6-sol",
            "gpt-6.0-codex",
        ] {
            assert!(codex_subscription_model_allowed(model), "{model}");
        }
        for model in ["gpt-5.5-pro", "gpt-5.6", "gpt-5.4-pro", "o3"] {
            assert!(!codex_subscription_model_allowed(model), "{model}");
        }

        assert!(is_known_codex_reasoning_model("GPT-5.5"));
        assert!(is_known_codex_reasoning_model("gpt-5-codex"));
        assert!(is_known_codex_reasoning_model("gpt-5.5-proxy"));
        assert!(!is_known_codex_reasoning_model("gpt-5.5-pro"));
    }

    #[test]
    fn attach_tools_removes_tool_choice_for_empty_tools() {
        let mut request_body = json!({
            "model": "test-model",
            "messages": [],
            "stream": true,
            "tool_choice": "none"
        });

        attach_tools(&mut request_body, Some(vec![]), "test");

        assert!(request_body.get("tools").is_none());
        assert!(request_body.get("tool_choice").is_none());
    }

    #[test]
    fn attach_tools_preserves_explicit_tool_choice_with_tools() {
        let mut request_body = json!({
            "model": "test-model",
            "messages": [],
            "stream": true,
            "tool_choice": "none"
        });

        attach_tools(
            &mut request_body,
            Some(vec![json!({
                "type": "function",
                "function": {
                    "name": "example",
                    "description": "Example tool",
                    "parameters": { "type": "object" }
                }
            })]),
            "test",
        );

        assert_eq!(request_body["tool_choice"], json!("none"));
        assert_eq!(
            request_body["tools"][0]["function"]["name"],
            json!("example")
        );
    }

    #[test]
    fn openai_models_entry_parses_context_window_efforts_and_embedding_flags() {
        let payload: super::OpenAIModelsResponse = serde_json::from_value(json!({
            "data": [
                {
                    "id": "deepseek-v4.1-flash",
                    "max_model_len": 131072,
                    "supported_reasoning_efforts": ["max", "low", "none", "xhigh", "high"]
                },
                {
                    "id": "openrouter/qwen-3.8-27b",
                    "context_length": 65536,
                    "top_provider": { "context_length": 32768 },
                    "reasoning_efforts": ["xhigh", "medium", "low"]
                },
                {
                    "id": "nested-limit-model",
                    "limits": { "context": 262144 },
                    "thinking_levels": ["minimal", "high"]
                },
                {
                    "id": "text-embedding-3-large",
                    "max_model_len": 8192
                },
                {
                    "id": "BAAI/bge-reranker-v2-m3",
                    "context_window": 8192
                },
                {
                    "id": "custom-vector-model",
                    "type": "embedding",
                    "max_model_len": 0,
                    "top_provider": { "context_length": 4096 }
                }
            ]
        }))
        .unwrap();

        let models: Vec<_> = payload
            .data
            .into_iter()
            .map(super::OpenAIModelEntry::into_remote_model_info)
            .collect();

        assert_eq!(models[0].id, "deepseek-v4.1-flash");
        assert_eq!(models[0].context_window, Some(131_072));
        assert_eq!(
            models[0].supported_reasoning_efforts.as_deref(),
            Some(
                &[
                    "none".to_string(),
                    "low".to_string(),
                    "high".to_string(),
                    "xhigh".to_string(),
                    "max".to_string(),
                ][..]
            )
        );
        assert_eq!(models[0].is_embedding, None);

        assert_eq!(models[1].context_window, Some(65_536));
        assert_eq!(
            models[1].supported_reasoning_efforts.as_deref(),
            Some(&["low".to_string(), "medium".to_string(), "xhigh".to_string()][..])
        );

        assert_eq!(models[2].context_window, Some(262_144));
        assert_eq!(
            models[2].supported_reasoning_efforts.as_deref(),
            Some(&["minimal".to_string(), "high".to_string()][..])
        );

        assert_eq!(models[3].is_embedding, Some(true));
        assert_eq!(models[3].context_window, Some(8_192));
        assert_eq!(models[4].is_embedding, Some(true));
        assert_eq!(models[4].context_window, Some(8_192));
        // Zero max_model_len is skipped in favor of first non-zero value
        assert_eq!(models[5].is_embedding, Some(true));
        assert_eq!(models[5].context_window, Some(4_096));
    }

    #[test]
    fn compile_chat_reasoning_action_handles_all_efforts_and_off_strategies() {
        let make_preset = |id: &str, action: crate::types::ReasoningPresetAction| {
            crate::types::ReasoningPresetDescriptor {
                id: id.to_string(),
                label: id.to_string(),
                order: 0,
                actions: vec![action],
                source: openbitfun_core_types::ReasoningPresetSource::ModelConfig,
                effective_effort: None,
                execution_provider: Some(
                    crate::providers::shared::GENERIC_REASONING_PROVIDER_ID.to_string(),
                ),
                execution_model: Some("deepseek-v4.1-flash".to_string()),
            }
        };

        // Every effort level compiles verbatim without vendor clamping on custom gateways
        for effort in ["minimal", "low", "medium", "high", "xhigh", "max"] {
            let mut body = json!({
                "thinking": { "type": "disabled" },
                "enable_thinking": false,
                "chat_template_kwargs": { "enable_thinking": false }
            });
            let preset = make_preset(
                effort,
                crate::types::ReasoningPresetAction::Effort {
                    value: effort.to_string(),
                },
            );
            assert!(super::compile_chat_reasoning_action(
                &preset,
                &preset.actions[0],
                &mut body,
                "http://localhost:8000/v1/chat/completions",
                "deepseek-v4.1-flash",
                None,
            )
            .unwrap());
            assert_eq!(body["reasoning_effort"], effort);
            assert!(body.get("thinking").is_none());
            assert!(body.get("enable_thinking").is_none());
            assert!(body.get("chat_template_kwargs").is_none());
        }

        // Default generic off -> reasoning_effort: "none"
        let off_preset = make_preset(
            "off",
            crate::types::ReasoningPresetAction::Toggle { enabled: false },
        );
        let mut default_off = json!({ "thinking": { "type": "enabled" } });
        super::compile_chat_reasoning_action(
            &off_preset,
            &off_preset.actions[0],
            &mut default_off,
            "http://localhost:8000/v1/chat/completions",
            "qwen-3.8-27b",
            None,
        )
        .unwrap();
        assert_eq!(default_off["reasoning_effort"], "none");
        assert!(default_off.get("thinking").is_none());

        // Explicit chat_template_kwargs_disable strategy
        let mut ctk_off = json!({ "reasoning_effort": "high", "thinking": { "type": "enabled" } });
        super::compile_chat_reasoning_action(
            &off_preset,
            &off_preset.actions[0],
            &mut ctk_off,
            "http://localhost:8000/v1/chat/completions",
            "qwen-3.8-27b",
            Some("chat_template_kwargs_disable"),
        )
        .unwrap();
        assert_eq!(ctk_off["chat_template_kwargs"]["enable_thinking"], false);
        assert!(ctk_off.get("reasoning_effort").is_none());
        assert!(ctk_off.get("thinking").is_none());

        // Explicit thinking_disabled strategy
        let mut thinking_off = json!({ "reasoning_effort": "high" });
        super::compile_chat_reasoning_action(
            &off_preset,
            &off_preset.actions[0],
            &mut thinking_off,
            "http://localhost:8000/v1/chat/completions",
            "deepseek-v4.1-flash",
            Some("thinking_disabled"),
        )
        .unwrap();
        assert_eq!(thinking_off["thinking"]["type"], "disabled");
        assert!(thinking_off.get("reasoning_effort").is_none());

        // Explicit omit strategy
        let mut omit_off = json!({
            "reasoning_effort": "high",
            "thinking": { "type": "enabled" },
            "chat_template_kwargs": { "enable_thinking": true }
        });
        super::compile_chat_reasoning_action(
            &off_preset,
            &off_preset.actions[0],
            &mut omit_off,
            "http://localhost:8000/v1/chat/completions",
            "gemma-4",
            Some("omit"),
        )
        .unwrap();
        assert!(omit_off.get("reasoning_effort").is_none());
        assert!(omit_off.get("thinking").is_none());
        assert!(omit_off.get("chat_template_kwargs").is_none());
    }

    #[test]
    fn openai_model_entry_extracts_extended_context_window_fields() {
        let payload: super::OpenAIModelsResponse = serde_json::from_str(
            r#"{
                "data": [
                    {"id": "camel-cw", "contextWindow": 1000000},
                    {"id": "camel-input", "inputTokenLimit": 1048576},
                    {"id": "snake-input", "input_token_limit": 262144},
                    {"id": "max-input", "max_input_tokens": 500000},
                    {"id": "camel-len", "contextLength": 128000}
                ]
            }"#,
        )
        .expect("parse openai models response");

        assert_eq!(payload.data[0].resolved_context_window(), Some(1_000_000));
        assert_eq!(payload.data[1].resolved_context_window(), Some(1_048_576));
        assert_eq!(payload.data[2].resolved_context_window(), Some(262_144));
        assert_eq!(payload.data[3].resolved_context_window(), Some(500_000));
        assert_eq!(payload.data[4].resolved_context_window(), Some(128_000));
    }
}
