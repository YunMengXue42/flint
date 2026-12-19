//! Async `/v1/models` probing for every channel protocol.
//!
//! The probe deliberately uses `response.text()` plus `serde_json` instead of
//! `response.json()`: the workspace `reqwest` build does not guarantee the
//! `json` feature, and a custom decode keeps error messages redaction-safe.

use std::time::{Duration, Instant};

use serde_json::Value;

use super::types::{
    error_codes, redact_secrets, sanitize_external_error, ChannelDraft, ChannelProtocol,
    ChannelSyncError, ConnectionTestResult, RemoteModelInfo, SecretString,
};

/// Fetch timeout used when the caller does not ask for one.
pub const DEFAULT_FETCH_TIMEOUT: Duration = Duration::from_secs(20);
/// Connectivity test budget used by the renderer (2 s).
pub const DEFAULT_TEST_TIMEOUT: Duration = Duration::from_secs(2);
/// Hard ceiling for any probe, matching the 60 s apply budget.
pub const MAX_TIMEOUT_MS: u64 = 60_000;

/// Structured probe failure, already redacted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProbeFailure {
    pub code: String,
    pub status: Option<u16>,
    pub message: String,
}

impl ProbeFailure {
    fn new(code: impl Into<String>, status: Option<u16>, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            status,
            message: message.into(),
        }
    }
}

/// Build a timeout from an optional millisecond request field.
pub fn timeout_from_ms(ms: Option<u64>, default: Duration) -> Duration {
    match ms {
        Some(value) if value > 0 => Duration::from_millis(value.min(MAX_TIMEOUT_MS)),
        _ => default,
    }
}

/// HTTP client shared by model fetch and connectivity tests.
pub struct ChannelProbe {
    client: reqwest::Client,
}

impl ChannelProbe {
    pub fn new() -> Result<Self, ChannelSyncError> {
        flint_host_paths::ensure_ring_crypto_provider();
        let client = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(2))
            .user_agent(concat!("FlintChannelSync/", env!("CARGO_PKG_VERSION")))
            .build()
            .map_err(|err| ChannelSyncError::io_error(sanitize_external_error(&err.to_string())))?;
        Ok(Self { client })
    }

    /// Fetch the model list, mapping transport failures to `ChannelSyncError`.
    pub async fn fetch_models(
        &self,
        channel: &ChannelDraft,
        timeout: Duration,
    ) -> Result<Vec<RemoteModelInfo>, ChannelSyncError> {
        channel.validate()?;
        let limit = clamp_timeout(timeout);
        self.request_models(channel, limit)
            .await
            .map_err(|failure| ChannelSyncError::new(failure.code, failure.message))
    }

    /// Latency and connectivity probe used by `flint_channel_sync_test_connection`.
    pub async fn test_connection(
        &self,
        channel: &ChannelDraft,
        timeout: Duration,
    ) -> ConnectionTestResult {
        if let Err(err) = channel.validate() {
            return ConnectionTestResult::failure(
                0,
                None,
                err.code().to_string(),
                err.message().to_string(),
            );
        }
        let started = Instant::now();
        let limit = clamp_timeout(timeout);
        match self.request_models(channel, limit).await {
            Ok(models) => {
                let message = if models.is_empty() {
                    "connection succeeded but no models were listed".to_string()
                } else {
                    format!("{} models available", models.len())
                };
                ConnectionTestResult {
                    ok: true,
                    latency_ms: elapsed_ms(started),
                    status: Some(200),
                    error_code: None,
                    message: Some(message),
                }
            }
            Err(failure) => ConnectionTestResult {
                ok: false,
                latency_ms: elapsed_ms(started),
                status: failure.status,
                error_code: Some(failure.code),
                message: Some(failure.message),
            },
        }
    }

    async fn request_models(
        &self,
        channel: &ChannelDraft,
        timeout: Duration,
    ) -> Result<Vec<RemoteModelInfo>, ProbeFailure> {
        let endpoint = models_endpoint(channel.protocol, &channel.normalized_base_url())
            .map_err(|err| ProbeFailure::new(err.code(), None, err.message().to_string()))?;
        let started = Instant::now();
        let request = self.authorized(
            self.client.get(endpoint.clone()),
            channel.protocol,
            &channel.api_key,
        );

        let budget = tokio::time::timeout(timeout, async {
            let response = request.send().await?;
            let status = response.status();
            let body = response.text().await?;
            Ok::<_, reqwest::Error>((status, body))
        })
        .await;

        let (status, body) = match budget {
            Err(_) => {
                return Err(ProbeFailure::new(
                    "request_timeout",
                    None,
                    format!("request timed out after {} ms", elapsed_ms(started)),
                ))
            }
            Ok(Err(err)) => return Err(self.classify_transport_error(err, channel, started)),
            Ok(Ok(pair)) => pair,
        };

        if !status.is_success() {
            let detail = provider_error_message(&body);
            let code = status_error_code(status.as_u16());
            let message = match detail {
                Some(detail) => format!("HTTP {}: {}", status.as_u16(), detail),
                None => format!(
                    "HTTP {} from {}",
                    status.as_u16(),
                    redact_secrets(&endpoint, &[channel.api_key.expose()])
                ),
            };
            return Err(ProbeFailure::new(
                code,
                Some(status.as_u16()),
                redact_secrets(&message, &[channel.api_key.expose()]),
            ));
        }

        let value: Value = serde_json::from_str(&body).map_err(|_| {
            ProbeFailure::new(
                error_codes::JSON_PARSE_FAILED,
                Some(status.as_u16()),
                "model listing is not valid JSON",
            )
        })?;
        parse_model_list(&value).ok_or_else(|| {
            ProbeFailure::new(
                error_codes::JSON_PARSE_FAILED,
                Some(status.as_u16()),
                "model listing payload has no models array",
            )
        })
    }

    fn authorized(
        &self,
        builder: reqwest::RequestBuilder,
        protocol: ChannelProtocol,
        api_key: &SecretString,
    ) -> reqwest::RequestBuilder {
        let builder = match protocol {
            ChannelProtocol::AnthropicCompatible => builder
                .header("x-api-key", api_key.expose())
                .header("anthropic-version", "2023-06-01"),
            ChannelProtocol::Gemini => builder.header("x-goog-api-key", api_key.expose()),
            ChannelProtocol::OpenAiCompatible | ChannelProtocol::Deepseek => {
                builder.header("authorization", format!("Bearer {}", api_key.expose()))
            }
        };
        builder.header("accept", "application/json")
    }

    fn classify_transport_error(
        &self,
        err: reqwest::Error,
        channel: &ChannelDraft,
        started: Instant,
    ) -> ProbeFailure {
        let code = if err.is_timeout() {
            "request_timeout"
        } else if err.is_connect() {
            "connect_failed"
        } else {
            "request_failed"
        };
        let lead = if err.is_timeout() {
            format!("request timed out after {} ms", elapsed_ms(started))
        } else {
            format!("request failed after {} ms", elapsed_ms(started))
        };
        let detail = redact_secrets(
            &sanitize_external_error(&err.to_string()),
            &[channel.api_key.expose()],
        );
        ProbeFailure::new(
            code,
            err.status().map(|status| status.as_u16()),
            format!("{lead}: {detail}"),
        )
    }
}

fn clamp_timeout(timeout: Duration) -> Duration {
    if timeout.is_zero() {
        DEFAULT_FETCH_TIMEOUT
    } else {
        timeout.min(Duration::from_millis(MAX_TIMEOUT_MS))
    }
}

fn elapsed_ms(started: Instant) -> u64 {
    started.elapsed().as_millis().min(u128::from(u64::MAX)) as u64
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

/// Extract a provider error message without trusting its shape.
fn provider_error_message(body: &str) -> Option<String> {
    let value: Value = serde_json::from_str(body).ok()?;
    let text = value
        .get("error")
        .and_then(|error| error.get("message"))
        .and_then(Value::as_str)
        .or_else(|| value.get("error").and_then(Value::as_str))
        .or_else(|| value.get("message").and_then(Value::as_str))?;
    let trimmed: String = text.chars().take(300).collect();
    if trimmed.trim().is_empty() {
        None
    } else {
        Some(trimmed)
    }
}

/// Normalise the base URL and append the protocol-specific model listing path.
pub fn models_endpoint(
    protocol: ChannelProtocol,
    base_url: &str,
) -> Result<String, ChannelSyncError> {
    let base = trim_endpoint_suffix(base_url);
    if base.is_empty() {
        return Err(ChannelSyncError::invalid_channel("base URL is required"));
    }
    match protocol {
        ChannelProtocol::OpenAiCompatible | ChannelProtocol::Deepseek => {
            Ok(format!("{base}/models"))
        }
        ChannelProtocol::AnthropicCompatible => {
            if base.ends_with("/v1") {
                Ok(format!("{base}/models"))
            } else {
                Ok(format!("{base}/v1/models"))
            }
        }
        ChannelProtocol::Gemini => {
            if base.ends_with("/v1") || base.ends_with("/v1beta") {
                Ok(format!("{base}/models"))
            } else {
                Ok(format!("{base}/v1beta/models"))
            }
        }
    }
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

/// Parse an OpenAI/Anthropic/Gemini model listing into a de-duplicated list.
///
/// Returns `None` when the payload has neither a `data` nor a `models` array,
/// so callers can surface the shared `json_parse_failed` code.
pub fn parse_model_list(value: &Value) -> Option<Vec<RemoteModelInfo>> {
    let array = value
        .get("data")
        .and_then(Value::as_array)
        .or_else(|| value.get("models").and_then(Value::as_array))?;
    let mut models: Vec<RemoteModelInfo> = Vec::new();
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
        if id.is_empty() || models.iter().any(|model| model.id == id) {
            continue;
        }
        let display_name = entry
            .get("display_name")
            .or_else(|| entry.get("displayName"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_string);
        let owned_by = entry
            .get("owned_by")
            .or_else(|| entry.get("ownedBy"))
            .and_then(Value::as_str)
            .map(str::to_string);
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
                .and_then(|limit| limit.get("context"))
                .and_then(Value::as_u64),
            entry
                .get("limit")
                .and_then(|limit| limit.get("context"))
                .and_then(Value::as_u64),
            entry
                .get("top_provider")
                .and_then(|provider| provider.get("context_length"))
                .and_then(Value::as_u64),
        ]
        .into_iter()
        .flatten()
        .find(|&value| value > 0)
        .and_then(|value| u32::try_from(value).ok());
        models.push(RemoteModelInfo {
            id,
            display_name,
            owned_by,
            context_window,
        });
    }
    Some(models)
}

#[cfg(test)]
mod unit_tests {
    use super::*;

    #[test]
    fn builds_protocol_endpoints() {
        assert_eq!(
            models_endpoint(ChannelProtocol::OpenAiCompatible, "https://api.test/v1/").unwrap(),
            "https://api.test/v1/models"
        );
        assert_eq!(
            models_endpoint(ChannelProtocol::AnthropicCompatible, "https://api.test").unwrap(),
            "https://api.test/v1/models"
        );
        assert_eq!(
            models_endpoint(ChannelProtocol::AnthropicCompatible, "https://api.test/v1").unwrap(),
            "https://api.test/v1/models"
        );
        assert_eq!(
            models_endpoint(ChannelProtocol::Gemini, "https://api.test/v1beta").unwrap(),
            "https://api.test/v1beta/models"
        );
        assert_eq!(
            models_endpoint(ChannelProtocol::Deepseek, "https://api.test/v1/models").unwrap(),
            "https://api.test/v1/models"
        );
    }

    #[test]
    fn parses_openai_and_gemini_payloads() {
        let payload: Value = serde_json::from_str(
            r#"{"data":[{"id":"a","owned_by":"x"},{"id":"a"},{"id":"b","context_window":32000}]}"#,
        )
        .unwrap();
        let models = parse_model_list(&payload).unwrap();
        assert_eq!(models.len(), 2);
        assert_eq!(models[0].id, "a");
        assert_eq!(models[1].context_window, Some(32000));

        let gemini: Value = serde_json::from_str(
            r#"{"models":[{"name":"models/gemini-pro","displayName":"Gemini Pro","inputTokenLimit":128000}]}"#,
        )
        .unwrap();
        let models = parse_model_list(&gemini).unwrap();
        assert_eq!(models[0].id, "gemini-pro");
        assert_eq!(models[0].display_name.as_deref(), Some("Gemini Pro"));
        assert_eq!(models[0].context_window, Some(128000));

        let extended: Value = serde_json::from_str(
            r#"{"data":[
                {"id":"vllm-long","max_model_len":1048576},
                {"id":"snake-input","input_token_limit":262144},
                {"id":"anthropic-proxy","max_input_tokens":1000000},
                {"id":"openrouter-style","top_provider":{"context_length":1050000}}
            ]}"#,
        )
        .unwrap();
        let models = parse_model_list(&extended).unwrap();
        assert_eq!(models[0].context_window, Some(1_048_576));
        assert_eq!(models[1].context_window, Some(262_144));
        assert_eq!(models[2].context_window, Some(1_000_000));
        assert_eq!(models[3].context_window, Some(1_050_000));
    }

    #[test]
    fn rejects_unknown_payload_shapes() {
        let payload: Value = serde_json::from_str(r#"{"object":"list"}"#).unwrap();
        assert!(parse_model_list(&payload).is_none());
    }

    #[test]
    fn timeout_is_clamped_and_defaulted() {
        assert_eq!(
            timeout_from_ms(None, DEFAULT_TEST_TIMEOUT),
            DEFAULT_TEST_TIMEOUT
        );
        assert_eq!(
            timeout_from_ms(Some(0), DEFAULT_TEST_TIMEOUT),
            DEFAULT_TEST_TIMEOUT
        );
        assert_eq!(
            timeout_from_ms(Some(999_999), DEFAULT_TEST_TIMEOUT),
            Duration::from_millis(MAX_TIMEOUT_MS)
        );
    }
}
