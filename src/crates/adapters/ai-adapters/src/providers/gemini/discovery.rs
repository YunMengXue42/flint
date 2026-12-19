use crate::client::utils::dedupe_remote_models;
use crate::client::AIClient;
use crate::types::RemoteModelInfo;
use anyhow::Result;
use log::debug;
use serde::Deserialize;

use super::request::{apply_headers, gemini_base_url};

#[derive(Debug, Deserialize)]
struct GeminiModelsResponse {
    #[serde(default)]
    models: Vec<GeminiModelEntry>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct GeminiModelEntry {
    name: String,
    #[serde(default)]
    display_name: Option<String>,
    #[serde(default, alias = "input_token_limit")]
    input_token_limit: Option<u64>,
    #[serde(default, alias = "context_window")]
    context_window: Option<u64>,
    #[serde(default, alias = "context_length")]
    context_length: Option<u64>,
    #[serde(default, alias = "max_model_len")]
    max_model_len: Option<u64>,
    #[serde(default, deserialize_with = "deserialize_null_as_default")]
    supported_generation_methods: Vec<String>,
}

impl GeminiModelEntry {
    fn resolved_context_window(&self) -> Option<u32> {
        [
            self.input_token_limit,
            self.context_window,
            self.context_length,
            self.max_model_len,
        ]
        .into_iter()
        .flatten()
        .find(|&value| value > 0)
        .and_then(|value| u32::try_from(value).ok())
    }
}

fn deserialize_null_as_default<'de, D, T>(deserializer: D) -> std::result::Result<T, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Default + serde::Deserialize<'de>,
{
    Option::<T>::deserialize(deserializer).map(|value| value.unwrap_or_default())
}

pub(crate) fn resolve_models_url(client: &AIClient) -> String {
    let base = gemini_base_url(&client.config.base_url);
    format!("{}/v1beta/models", base)
}

pub(crate) async fn list_models(client: &AIClient) -> Result<Vec<RemoteModelInfo>> {
    let url = resolve_models_url(client);
    debug!("Gemini models list URL: {}", url);

    let response = apply_headers(client, client.client.get(&url), &url)
        .send()
        .await?
        .error_for_status()?;

    let payload: GeminiModelsResponse = response.json().await?;
    Ok(dedupe_remote_models(
        payload
            .models
            .into_iter()
            .filter(|model| {
                model.supported_generation_methods.is_empty()
                    || model
                        .supported_generation_methods
                        .iter()
                        .any(|method| method == "generateContent")
            })
            .map(|model| {
                let context_window = model.resolved_context_window();
                let id = model
                    .name
                    .strip_prefix("models/")
                    .unwrap_or(&model.name)
                    .to_string();
                RemoteModelInfo {
                    routing: None,
                    id,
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
    fn extracts_input_token_limit_from_gemini_model_entries() {
        let payload: GeminiModelsResponse = serde_json::from_str(
            r#"{
                "models": [
                    {
                        "name": "models/gemini-2.5-pro",
                        "displayName": "Gemini 2.5 Pro",
                        "inputTokenLimit": 1048576,
                        "supportedGenerationMethods": ["generateContent"]
                    },
                    {
                        "name": "models/gemini-legacy",
                        "input_token_limit": 128000,
                        "supportedGenerationMethods": ["generateContent"]
                    }
                ]
            }"#,
        )
        .expect("parse gemini models");

        assert_eq!(payload.models[0].resolved_context_window(), Some(1_048_576));
        assert_eq!(payload.models[1].resolved_context_window(), Some(128_000));
    }
}
