//! Desktop Tauri commands for Multi-ACP Channel Sync.

use std::collections::HashMap;
use std::sync::Arc;

use openbitfun_core::flint_channel_sync::{
    ApplyRequest, ApplyResponse, ChannelSyncService, ConnectionTestResult, FetchModelsRequest,
    FetchModelsResponse, FlintModelConfigPatch, ListTargetsRequest, ListTargetsResponse,
    PreviewRequest, PreviewResponse,
};
use openbitfun_core::service::config::types::{AIModelConfig, ModelCapability, ModelCategory};
use tauri::State;

use crate::api::AppState;

fn merge_metadata(
    existing: Option<serde_json::Value>,
    patch: Option<serde_json::Value>,
) -> Option<serde_json::Value> {
    match (existing, patch) {
        (Some(serde_json::Value::Object(mut base)), Some(serde_json::Value::Object(incoming))) => {
            for (key, value) in incoming {
                base.insert(key, value);
            }
            Some(serde_json::Value::Object(base))
        }
        (_, Some(incoming)) => Some(incoming),
        (existing, None) => existing,
    }
}

fn into_ai_model_config(patch: FlintModelConfigPatch, api_key: String) -> AIModelConfig {
    let category = serde_json::from_value(serde_json::Value::String(patch.category))
        .unwrap_or(ModelCategory::GeneralChat);
    let capabilities: Vec<ModelCapability> = patch
        .capabilities
        .into_iter()
        .filter_map(|cap| serde_json::from_value(serde_json::Value::String(cap)).ok())
        .collect();
    AIModelConfig {
        id: patch.id,
        name: patch.name,
        provider: patch.provider,
        model_name: patch.model_name,
        base_url: patch.base_url,
        api_key,
        context_window: patch.context_window,
        enabled: patch.enabled,
        category,
        capabilities: if capabilities.is_empty() {
            vec![ModelCapability::TextChat]
        } else {
            capabilities
        },
        metadata: patch.metadata,
        ..AIModelConfig::default()
    }
}

fn merge_flint_model_patch(
    existing: Option<&AIModelConfig>,
    patch: FlintModelConfigPatch,
    api_key: String,
) -> AIModelConfig {
    if let Some(current) = existing {
        let mut updated = current.clone();
        updated.name = patch.name;
        updated.provider = patch.provider;
        updated.model_name = patch.model_name;
        updated.base_url = patch.base_url;
        updated.api_key = api_key;
        // Preserve user-customized context window when re-syncing an existing model.
        updated.context_window = current
            .context_window
            .filter(|&value| value > 0)
            .or(patch.context_window);
        updated.metadata = merge_metadata(current.metadata.clone(), patch.metadata);
        updated
    } else {
        into_ai_model_config(patch, api_key)
    }
}

#[tauri::command]
pub async fn flint_channel_sync_list_targets(
    service: State<'_, Arc<ChannelSyncService>>,
    request: ListTargetsRequest,
) -> Result<ListTargetsResponse, String> {
    Ok(ListTargetsResponse {
        targets: service.list_targets(request.channel.as_ref()),
    })
}

#[tauri::command]
pub async fn flint_channel_sync_fetch_models(
    service: State<'_, Arc<ChannelSyncService>>,
    request: FetchModelsRequest,
) -> Result<FetchModelsResponse, String> {
    let models = service
        .fetch_models(request)
        .await
        .map_err(|error| error.to_string())?;
    Ok(FetchModelsResponse { models })
}

#[tauri::command]
pub async fn flint_channel_sync_test_connection(
    service: State<'_, Arc<ChannelSyncService>>,
    request: openbitfun_core::flint_channel_sync::TestConnectionRequest,
) -> Result<ConnectionTestResult, String> {
    Ok(service.test_connection(request).await)
}

#[tauri::command]
pub async fn flint_channel_sync_preview(
    service: State<'_, Arc<ChannelSyncService>>,
    request: PreviewRequest,
) -> Result<PreviewResponse, String> {
    service
        .preview(request)
        .await
        .map_err(|error| error.to_string())
}

#[tauri::command]
pub async fn flint_channel_sync_apply(
    state: State<'_, AppState>,
    service: State<'_, Arc<ChannelSyncService>>,
    request: ApplyRequest,
) -> Result<ApplyResponse, String> {
    let secret = request.channel.api_key.expose().to_string();
    let mut response = service
        .apply(request)
        .await
        .map_err(|error| error.to_string())?;

    if let Some(patch) = response.flint_patch.take() {
        let existing_models = state
            .config_service
            .get_ai_models()
            .await
            .map_err(|error| error.to_string())?;
        let registered: HashMap<String, AIModelConfig> = existing_models
            .into_iter()
            .filter(|model| {
                model
                    .metadata
                    .as_ref()
                    .and_then(|meta| meta.get("flint_provider_id"))
                    .and_then(|value| value.as_str())
                    == Some(patch.provider_id.as_str())
            })
            .map(|model| (model.id.clone(), model))
            .collect();

        for model_patch in patch.models {
            let model_id = model_patch.id.clone();
            let existing = registered.get(&model_id);
            let model = merge_flint_model_patch(existing, model_patch, secret.clone());
            if existing.is_some() {
                state
                    .config_service
                    .update_ai_model(&model_id, model)
                    .await
                    .map_err(|error| error.to_string())?;
            } else {
                state
                    .config_service
                    .add_ai_model(model)
                    .await
                    .map_err(|error| error.to_string())?;
            }
        }
    }

    Ok(response)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn resync_preserves_user_customized_context_window_and_updates_detected_max() {
        let existing = AIModelConfig {
            id: "flint-acme-gpt-5".to_string(),
            name: "Old Name".to_string(),
            provider: "openai".to_string(),
            model_name: "gpt-5".to_string(),
            base_url: "https://old.example/v1".to_string(),
            api_key: "old-key".to_string(),
            context_window: Some(512_000),
            max_tokens: Some(32_000),
            enabled: false,
            metadata: Some(json!({
                "flint_provider_id": "acme",
                "user_tags": ["preferred"],
            })),
            ..AIModelConfig::default()
        };

        let patch = FlintModelConfigPatch {
            id: "flint-acme-gpt-5".to_string(),
            name: "GPT 5".to_string(),
            provider: "openai".to_string(),
            model_name: "gpt-5".to_string(),
            base_url: "https://new.example/v1".to_string(),
            api_key: String::new(),
            context_window: Some(200_000),
            enabled: true,
            category: "general_chat".to_string(),
            capabilities: vec!["text_chat".to_string()],
            metadata: Some(json!({
                "flint_channel_id": "acme",
                "flint_provider_id": "acme",
                "detected_max_context_window": 1_050_000,
            })),
        };

        let merged = merge_flint_model_patch(Some(&existing), patch, "new-key".to_string());
        assert_eq!(merged.context_window, Some(512_000));
        assert_eq!(merged.max_tokens, Some(32_000));
        assert!(!merged.enabled);
        assert_eq!(merged.base_url, "https://new.example/v1");
        assert_eq!(merged.api_key, "new-key");
        assert_eq!(
            merged
                .metadata
                .as_ref()
                .and_then(|meta| meta.get("detected_max_context_window"))
                .and_then(|v| v.as_u64()),
            Some(1_050_000)
        );
        assert_eq!(
            merged
                .metadata
                .as_ref()
                .and_then(|meta| meta.get("user_tags")),
            Some(&json!(["preferred"]))
        );
    }
}
