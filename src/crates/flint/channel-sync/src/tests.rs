//! Adapter and service tests.
//!
//! These tests never touch the network and never write outside a temp dir.
//! The service is exercised through [`ChannelSyncService::plan`], which shares
//! the preview planning code path with the async command.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use super::adapters::{
    write_config_atomic, write_config_atomic_using, AcpProviderConfigAdapter, ChannelSyncService,
    ClaudeCodeProfileAdapter, CodexConfigAdapter, FlintRegistryAdapter, OmpModelsAdapter,
    OpenCodeConfigAdapter,
};
use super::types::*;

fn channel() -> ChannelDraft {
    ChannelDraft {
        id: "acme".to_string(),
        name: "Acme Gateway".to_string(),
        protocol: ChannelProtocol::OpenAiCompatible,
        base_url: "https://api.acme.test/v1".to_string(),
        api_key: SecretString::new("sk-test-secret-value"),
    }
}

fn models() -> Vec<RemoteModelInfo> {
    vec![
        RemoteModelInfo {
            id: "gpt-x".to_string(),
            display_name: Some("GPT X".to_string()),
            owned_by: Some("acme".to_string()),
            context_window: Some(128_000),
        },
        RemoteModelInfo {
            id: "gpt-small".to_string(),
            display_name: None,
            owned_by: None,
            context_window: None,
        },
    ]
}

fn project_file(dir: &Path, name: &str) -> PathBuf {
    dir.join(name)
}

fn bak_files(dir: &Path) -> Vec<PathBuf> {
    fs::read_dir(dir)
        .expect("read temp dir")
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .map(|name| name.ends_with(".bak"))
                .unwrap_or(false)
        })
        .collect()
}

fn temp_files(dir: &Path) -> Vec<PathBuf> {
    fs::read_dir(dir)
        .expect("read temp dir")
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .map(|name| name.ends_with(".tmp"))
                .unwrap_or(false)
        })
        .collect()
}

fn yaml_at<'a>(value: &'a serde_yaml::Value, path: &[&str]) -> Option<&'a serde_yaml::Value> {
    let mut current = value;
    for key in path {
        let key = serde_yaml::Value::String((*key).to_string());
        current = current.as_mapping()?.get(&key)?;
    }
    Some(current)
}

#[test]
fn atomic_write_restores_target_when_replace_fails() {
    let dir = tempfile::tempdir().expect("temp dir");
    let path = project_file(dir.path(), "models.yml");
    fs::write(&path, "old: true\n").expect("seed file");

    let result = write_config_atomic_using(&path, "new: true\n", false, |_from, _to| {
        Err(io::Error::new(
            io::ErrorKind::Other,
            "injected rename failure",
        ))
    });

    assert!(result.is_err());
    assert_eq!(
        fs::read_to_string(&path).expect("target still readable"),
        "old: true\n"
    );
    assert!(
        bak_files(dir.path()).is_empty(),
        "failed apply must remove its backup"
    );
    assert!(
        temp_files(dir.path()).is_empty(),
        "failed apply must remove its temp file"
    );
}

#[test]
fn atomic_write_keeps_previous_bytes_in_backup() {
    let dir = tempfile::tempdir().expect("temp dir");
    let path = project_file(dir.path(), "models.yml");
    fs::write(&path, "old: true\n").expect("seed file");

    let backup = write_config_atomic(&path, "new: true\n", false)
        .expect("atomic write succeeds")
        .expect("existing file produces a backup");

    assert_eq!(fs::read_to_string(&path).expect("new body"), "new: true\n");
    assert_eq!(
        fs::read_to_string(&backup).expect("backup body"),
        "old: true\n"
    );
    assert!(backup.to_string_lossy().ends_with(".bak"));
    assert!(temp_files(dir.path()).is_empty());
}

#[test]
fn omp_preserves_unrelated_sections_and_replaces_owned_provider() {
    let dir = tempfile::tempdir().expect("temp dir");
    let existing =
        "model: keep-me\nproviders:\n  other:\n    apiKey: other-key\n  acme:\n    apiKey: stale\n";
    let adapter = OmpModelsAdapter::new(project_file(dir.path(), "models.yml"));

    let generated = adapter
        .generate(Some(existing), &channel(), &models())
        .expect("yaml merge succeeds");
    let parsed: serde_yaml::Value = serde_yaml::from_str(&generated.content).expect("valid yaml");

    assert_eq!(
        yaml_at(&parsed, &["model"]).and_then(serde_yaml::Value::as_str),
        Some("keep-me")
    );
    assert_eq!(
        yaml_at(&parsed, &["providers", "other", "apiKey"]).and_then(serde_yaml::Value::as_str),
        Some("other-key")
    );
    assert_eq!(
        yaml_at(&parsed, &["providers", "acme", "apiKey"]).and_then(serde_yaml::Value::as_str),
        Some("sk-test-secret-value")
    );
    assert_eq!(
        yaml_at(&parsed, &["providers", "acme", "api"]).and_then(serde_yaml::Value::as_str),
        Some("openai-completions")
    );
    let listed = yaml_at(&parsed, &["providers", "acme", "models"])
        .and_then(serde_yaml::Value::as_sequence)
        .expect("models list");
    assert_eq!(listed.len(), 2);
    assert!(!generated.content.contains("stale"));
}

#[test]
fn codex_replaces_managed_block_and_keeps_the_rest() {
    let dir = tempfile::tempdir().expect("temp dir");
    let existing = concat!(
        "model = \"old-model\"\n",
        "model_provider = \"other\"\n",
        "approval_policy = \"never\"\n",
        "\n",
        "[model_providers.other]\n",
        "name = \"Other\"\n",
        "base_url = \"https://other.test/v1\"\n",
        "\n",
        "[model_providers.acme]\n",
        "name = \"Stale\"\n",
        "base_url = \"https://stale.test/v1\"\n",
    );
    let adapter = CodexConfigAdapter::new(project_file(dir.path(), "config.toml"));

    let generated = adapter
        .generate(Some(existing), &channel(), &models())
        .expect("line merge succeeds");
    let content = &generated.content;

    assert!(content.contains("model = \"gpt-x\""));
    assert!(content.contains("model_provider = \"acme\""));
    assert!(content.contains("[model_providers.acme]"));
    assert!(content.contains("env_key = \"FLINT_ACME_API_KEY\""));
    assert!(content.contains("wire_api = \"chat\""));
    assert!(content.contains("[model_providers.other]"));
    assert!(content.contains("approval_policy = \"never\""));
    assert!(!content.contains("old-model"));
    assert!(!content.contains("stale.test"));
    assert_eq!(content.matches("[model_providers.acme]").count(), 1);
    assert!(content.starts_with("model = "));
}

#[test]
fn codex_rejects_duplicate_tables_in_existing_file() {
    let dir = tempfile::tempdir().expect("temp dir");
    let adapter = CodexConfigAdapter::new(project_file(dir.path(), "config.toml"));
    let duplicate = "[broken]\nkey = 1\n\n[broken]\nkey = 2\n";

    let err = adapter
        .generate(Some(duplicate), &channel(), &models())
        .expect_err("duplicate tables are rejected");

    assert_eq!(err.code(), error_codes::TOML_PARSE_FAILED);
    assert!(err.message().contains("line 4"));
}

#[test]
fn opencode_deep_merges_without_dropping_user_keys() {
    let dir = tempfile::tempdir().expect("temp dir");
    let existing = r#"{
  "$schema": "https://opencode.ai/config.json",
  "theme": "dark",
  "provider": {
    "other": { "npm": "@ai-sdk/openai", "name": "Other" }
  }
}"#;
    let adapter = OpenCodeConfigAdapter::new(project_file(dir.path(), "opencode.json"));

    let generated = adapter
        .generate(Some(existing), &channel(), &models())
        .expect("json merge succeeds");
    let parsed: serde_json::Value = serde_json::from_str(&generated.content).expect("valid json");

    assert_eq!(parsed["theme"], "dark");
    assert_eq!(parsed["provider"]["other"]["name"], "Other");
    assert_eq!(
        parsed["provider"]["acme"]["npm"],
        "@ai-sdk/openai-compatible"
    );
    assert_eq!(parsed["provider"]["acme"]["name"], "Acme Gateway");
    assert_eq!(
        parsed["provider"]["acme"]["options"]["baseURL"],
        "https://api.acme.test/v1"
    );
    assert_eq!(
        parsed["provider"]["acme"]["models"]["gpt-x"]["name"],
        "GPT X"
    );
    assert_eq!(
        parsed["provider"]["acme"]["models"]["gpt-x"]["limit"]["context"],
        128_000
    );
}

#[test]
fn claude_profile_merges_env_and_keeps_permissions() {
    let dir = tempfile::tempdir().expect("temp dir");
    let existing = r#"{
  "permissions": { "allow": ["Bash"] },
  "env": { "KEEP_ME": "1" }
}"#;
    let adapter = ClaudeCodeProfileAdapter::new(dir.path().to_path_buf());
    let path = adapter
        .file_path(&channel())
        .expect("claude profile is file based");
    assert_eq!(path, dir.path().join("acme").join("settings.json"));

    let generated = adapter
        .generate(Some(existing), &channel(), &models())
        .expect("json merge succeeds");
    let parsed: serde_json::Value = serde_json::from_str(&generated.content).expect("valid json");

    assert_eq!(parsed["permissions"]["allow"][0], "Bash");
    assert_eq!(parsed["env"]["KEEP_ME"], "1");
    assert_eq!(
        parsed["env"]["ANTHROPIC_BASE_URL"],
        "https://api.acme.test/v1"
    );
    assert_eq!(parsed["env"]["ANTHROPIC_MODEL"], "gpt-x");
    assert_eq!(parsed["env"]["ANTHROPIC_SMALL_FAST_MODEL"], "gpt-small");
    assert_eq!(parsed["model"], "gpt-x");
    assert!(generated
        .warnings
        .contains(&ConfigWarning::ClaudeProfileUsesConfigDir));
    assert!(generated
        .warnings
        .contains(&ConfigWarning::ProtocolNeedsOpenaiBridge));
}

#[test]
fn flint_patch_is_key_free_and_stable() {
    let adapter = FlintRegistryAdapter::new();
    let generated = adapter
        .generate(None, &channel(), &models())
        .expect("patch renders");
    assert!(!generated.content.contains("sk-test-secret-value"));

    let patch: FlintRegistryPatch =
        serde_json::from_str(&generated.content).expect("patch round-trips");
    assert_eq!(patch.provider_id, "acme");
    assert_eq!(patch.channel.id, "acme");
    assert_eq!(patch.channel.base_url, "https://api.acme.test/v1");
    assert_eq!(patch.models.len(), 2);
    assert_eq!(patch.models[0].id, "flint-acme-gpt-x");
    assert!(patch.models.iter().all(|model| model.api_key.is_empty()));
    assert_eq!(patch.models[0].provider, "openai");
    assert_eq!(patch.models[0].context_window, Some(128_000));
    assert_eq!(
        patch.models[0]
            .metadata
            .as_ref()
            .and_then(|meta| meta.get("detected_max_context_window"))
            .and_then(|value| value.as_u64()),
        Some(128_000)
    );
    assert_eq!(patch.models[1].context_window, Some(200_000));
    assert_eq!(
        patch.models[1]
            .metadata
            .as_ref()
            .and_then(|meta| meta.get("detected_max_context_window")),
        None
    );
}

#[test]
fn flint_patch_defaults_large_context_models_to_200k_while_recording_detected_max() {
    let adapter = FlintRegistryAdapter::new();
    let long_models = vec![
        RemoteModelInfo {
            id: "gpt-long".to_string(),
            display_name: Some("GPT Long".to_string()),
            owned_by: Some("acme".to_string()),
            context_window: Some(1_050_000),
        },
        RemoteModelInfo {
            id: "small-64k".to_string(),
            display_name: None,
            owned_by: None,
            context_window: Some(64_000),
        },
    ];
    let generated = adapter
        .generate(None, &channel(), &long_models)
        .expect("patch renders");
    let patch: FlintRegistryPatch =
        serde_json::from_str(&generated.content).expect("patch round-trips");

    assert_eq!(patch.models[0].context_window, Some(200_000));
    assert_eq!(
        patch.models[0]
            .metadata
            .as_ref()
            .and_then(|meta| meta.get("detected_max_context_window"))
            .and_then(|value| value.as_u64()),
        Some(1_050_000)
    );
    assert_eq!(patch.models[1].context_window, Some(64_000));
    assert_eq!(
        patch.models[1]
            .metadata
            .as_ref()
            .and_then(|meta| meta.get("detected_max_context_window"))
            .and_then(|value| value.as_u64()),
        Some(64_000)
    );
}

#[test]
fn preview_redacts_the_secret_and_reports_change_state() {
    let dir = tempfile::tempdir().expect("temp dir");
    let path = project_file(dir.path(), "models.yml");
    let service =
        ChannelSyncService::with_adapters(vec![Box::new(OmpModelsAdapter::new(path.clone()))])
            .expect("service builds");

    let first = service
        .plan(&channel(), &models(), &[TargetId::Omp])
        .expect("preview succeeds");
    assert_eq!(first.len(), 1);
    assert!(first[0].changed);
    assert!(!first[0].redacted_after.contains("sk-test-secret-value"));
    assert!(first[0].redacted_after.contains('\u{2022}'));
    assert_eq!(first[0].redacted_before, "");
    assert_eq!(
        first[0].file_path.as_deref(),
        Some(path.to_string_lossy().as_ref())
    );

    let adapter = OmpModelsAdapter::new(path.clone());
    adapter
        .apply(&channel(), &models())
        .expect("apply writes the file");

    let second = service
        .plan(&channel(), &models(), &[TargetId::Omp])
        .expect("second preview succeeds");
    assert!(!second[0].changed, "identical regenerate reports no change");
    assert!(!second[0].redacted_after.contains("sk-test-secret-value"));
}

#[test]
fn target_status_reports_missing_parent_unless_created() {
    let dir = tempfile::tempdir().expect("temp dir");
    let missing = dir.path().join("absent").join("config.toml");
    let codex = CodexConfigAdapter::new(missing.clone());
    let status = codex.status(&channel());
    assert_eq!(status.availability, SyncAvailability::MissingParent);
    assert!(!status.available);

    let claude = ClaudeCodeProfileAdapter::new(dir.path().join("absent-root"));
    let status = claude.status(&channel());
    assert_eq!(status.availability, SyncAvailability::Ready);
    assert_eq!(
        status.file_path,
        Some(
            dir.path()
                .join("absent-root")
                .join("acme")
                .join("settings.json")
                .to_string_lossy()
                .to_string()
        )
    );
}

#[test]
fn provider_id_and_hash_are_deterministic() {
    let channel = channel();
    assert_eq!(channel.provider_id(), "acme");
    let hash_one = preview_hash(
        &channel.provider_id(),
        &["gpt-x".to_string()],
        &[(TargetId::Codex, "content".to_string())],
    );
    let hash_two = preview_hash(
        &channel.provider_id(),
        &["gpt-x".to_string()],
        &[(TargetId::Codex, "content".to_string())],
    );
    assert_eq!(hash_one, hash_two);
    assert_eq!(hash_one.len(), 64);
}
