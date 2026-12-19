use crate::client::utils::{dedupe_remote_models, normalize_base_url_for_discovery};
use crate::client::AIClient;
use crate::types::RemoteModelInfo;
use anyhow::Result;
use serde::Deserialize;

use super::request::apply_headers;

#[derive(Debug, Deserialize)]
struct AnthropicModelsResponse {
    data: Vec<AnthropicModelEntry>,
}

#[derive(Debug, Deserialize)]
struct AnthropicModelEntry {
    id: String,
    #[serde(default)]
    display_name: Option<String>,
    #[serde(default)]
    max_input_tokens: Option<u64>,
    #[serde(default)]
    context_window: Option<u64>,
    #[serde(default, rename = "contextWindow")]
    context_window_camel: Option<u64>,
    #[serde(default)]
    context_length: Option<u64>,
    #[serde(default, rename = "contextLength")]
    context_length_camel: Option<u64>,
    #[serde(default)]
    max_model_len: Option<u64>,
    #[serde(default)]
    input_token_limit: Option<u64>,
    #[serde(default, rename = "inputTokenLimit")]
    input_token_limit_camel: Option<u64>,
}

impl AnthropicModelEntry {
    fn resolved_context_window(&self) -> Option<u32> {
        [
            self.max_input_tokens,
            self.context_window,
            self.context_window_camel,
            self.context_length,
            self.context_length_camel,
            self.max_model_len,
            self.input_token_limit,
            self.input_token_limit_camel,
        ]
        .into_iter()
        .flatten()
        .find(|&value| value > 0)
        .and_then(|value| u32::try_from(value).ok())
    }
}

pub(crate) fn resolve_models_url(client: &AIClient) -> String {
    let mut base = normalize_base_url_for_discovery(&client.config.base_url);

    if base.ends_with("/v1/messages") {
        base.truncate(base.len() - "/v1/messages".len());
        return format!("{}/v1/models", base);
    }

    if base.ends_with("/v1/models") {
        return base;
    }

    if base.ends_with("/v1") {
        return format!("{}/models", base);
    }

    if base.is_empty() {
        return "v1/models".to_string();
    }

    format!("{}/v1/models", base)
}

pub(crate) async fn list_models(client: &AIClient) -> Result<Vec<RemoteModelInfo>> {
    let url = resolve_models_url(client);
    let response = apply_headers(client, client.client.get(&url), &url)
        .send()
        .await?
        .error_for_status()?;

    let payload: AnthropicModelsResponse = response.json().await?;
    Ok(dedupe_remote_models(
        payload
            .data
            .into_iter()
            .map(|model| {
                let context_window = model.resolved_context_window();
                RemoteModelInfo {
                    routing: None,
                    id: model.id,
                    display_name: model.display_name,
                    context_window,
                    supported_reasoning_efforts: None,
                    is_embedding: None,
                }
            })
            .collect(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extracts_context_window_from_anthropic_model_entries() {
        let payload: AnthropicModelsResponse = serde_json::from_str(
            r#"{
                "data": [
                    {"id": "claude-sonnet-4-6", "display_name": "Claude Sonnet 4.6", "max_input_tokens": 1000000},
                    {"id": "proxy-claude", "context_window": 200000},
                    {"id": "minimal-claude"}
                ]
            }"#,
        )
        .expect("parse anthropic models");

        assert_eq!(payload.data[0].resolved_context_window(), Some(1_000_000));
        assert_eq!(payload.data[1].resolved_context_window(), Some(200_000));
        assert_eq!(payload.data[2].resolved_context_window(), None);
    }
}
