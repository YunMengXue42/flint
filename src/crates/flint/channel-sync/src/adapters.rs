//! Per-ACP-client configuration adapters and the channel sync service.
//!
//! Every file target follows the same contract:
//!
//! 1. report availability without creating anything,
//! 2. read the existing text (missing file == empty text),
//! 3. generate the merged content,
//! 4. write it through [`write_config_atomic`].
//!
//! Apply never truncates the previous file: the new body is written and
//! fsynced to a sibling temp file, the previous bytes go to a timestamped
//! `.bak`, and only then is the temp file renamed over the target. A failure
//! before the rename removes the temp file and the backup, leaving the target
//! byte-identical.

use std::collections::{HashMap, HashSet};
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard};
use std::time::Duration;

use chrono::Utc;
use serde_json::{json, Map, Value};
use uuid::Uuid;

use super::probe::{timeout_from_ms, ChannelProbe, DEFAULT_FETCH_TIMEOUT, DEFAULT_TEST_TIMEOUT};
use super::types::*;

/// One external ACP client configuration format.
pub trait AcpProviderConfigAdapter: Send + Sync {
    fn target_id(&self) -> TargetId;
    fn format(&self) -> SyncFormat;
    fn strategy(&self) -> SyncStrategy;

    /// Resolved on-disk file; `None` for targets that are not file based.
    fn file_path(&self, channel: &ChannelDraft) -> Option<PathBuf>;

    /// Whether apply may create the parent directory tree.
    fn creates_parent_dirs(&self) -> bool {
        false
    }

    /// Availability without touching the filesystem beyond metadata checks.
    fn status(&self, channel: &ChannelDraft) -> SyncTargetStatus {
        let Some(path) = self.file_path(channel) else {
            return SyncTargetStatus {
                id: self.target_id(),
                file_path: None,
                format: self.format(),
                available: false,
                availability: SyncAvailability::Unsupported,
                detail: Some("target is not available on this host".to_string()),
            };
        };
        let display_path = path.to_string_lossy().to_string();
        let parent_ready = path.parent().map(Path::is_dir).unwrap_or(false);
        if !parent_ready && !self.creates_parent_dirs() {
            return SyncTargetStatus {
                id: self.target_id(),
                file_path: Some(display_path),
                format: self.format(),
                available: false,
                availability: SyncAvailability::MissingParent,
                detail: Some("parent directory does not exist".to_string()),
            };
        }
        let (available, availability, detail) = match fs::File::open(&path) {
            Ok(_) => (true, SyncAvailability::Ready, None),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => (
                true,
                SyncAvailability::Ready,
                Some("file will be created".to_string()),
            ),
            Err(_) => (
                false,
                SyncAvailability::Unreadable,
                Some("configuration file is not readable".to_string()),
            ),
        };
        SyncTargetStatus {
            id: self.target_id(),
            file_path: Some(display_path),
            format: self.format(),
            available,
            availability,
            detail,
        }
    }

    /// Status when the caller has no channel yet (`flint_channel_sync_list_targets`
    /// receives `{}`); targets whose path does not depend on the channel keep
    /// their real probe.
    fn status_unbound(&self) -> SyncTargetStatus {
        let placeholder = ChannelDraft::probe(
            ChannelProtocol::OpenAiCompatible,
            "https://channel.invalid",
            SecretString::new("unbound"),
        );
        self.status(&placeholder)
    }

    /// Existing text; a missing file is `Ok(None)`.
    fn read(&self, channel: &ChannelDraft) -> Result<Option<String>, ChannelSyncError> {
        let Some(path) = self.file_path(channel) else {
            return Ok(None);
        };
        match fs::read_to_string(&path) {
            Ok(content) => Ok(Some(content)),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(_) => Err(ChannelSyncError::io_error(format!(
                "cannot read {}",
                path.to_string_lossy()
            ))),
        }
    }

    fn generate(
        &self,
        existing: Option<&str>,
        channel: &ChannelDraft,
        models: &[RemoteModelInfo],
    ) -> Result<GeneratedConfig, ChannelSyncError>;

    /// Default apply: backup, atomic replace, report whether bytes changed.
    fn apply(
        &self,
        channel: &ChannelDraft,
        models: &[RemoteModelInfo],
    ) -> Result<ApplyOutcome, ChannelSyncError> {
        let path = self.file_path(channel).ok_or_else(|| {
            ChannelSyncError::invalid_target(format!(
                "{} has no configuration file",
                self.target_id()
            ))
        })?;
        let existing = self.read(channel)?;
        let generated = self.generate(existing.as_deref(), channel, models)?;
        if existing.as_deref() == Some(generated.content.as_str()) {
            return Ok(ApplyOutcome {
                target_id: self.target_id(),
                file_path: Some(path),
                backup_path: None,
                changed: false,
                registry: None,
            });
        }
        let backup = write_config_atomic(&path, &generated.content, self.creates_parent_dirs())?;
        Ok(ApplyOutcome {
            target_id: self.target_id(),
            file_path: Some(path),
            backup_path: backup,
            changed: true,
            registry: None,
        })
    }
}

/// Home and config roots resolved once per host.
#[derive(Debug, Clone)]
pub struct AdapterPaths {
    pub home: PathBuf,
    pub config_dir: PathBuf,
}

impl AdapterPaths {
    pub fn resolve() -> Result<Self, ChannelSyncError> {
        let home = dirs::home_dir()
            .ok_or_else(|| ChannelSyncError::io_error("cannot resolve the user home directory"))?;
        let config_dir = dirs::config_dir().unwrap_or_else(|| home.join(".config"));
        Ok(Self { home, config_dir })
    }

    pub fn new(home: PathBuf, config_dir: PathBuf) -> Self {
        Self { home, config_dir }
    }

    /// OpenCode uses `~/.config/opencode` on every non-Windows platform.
    pub fn opencode_config(&self) -> PathBuf {
        if cfg!(windows) {
            self.config_dir.join("opencode").join("opencode.json")
        } else {
            self.home
                .join(".config")
                .join("opencode")
                .join("opencode.json")
        }
    }
}

/// Register every supported target in `SYNC_TARGET_IDS` order.
pub fn standard_adapters(paths: &AdapterPaths) -> Vec<Box<dyn AcpProviderConfigAdapter>> {
    vec![
        Box::new(FlintRegistryAdapter::new()),
        Box::new(OmpModelsAdapter::new(
            paths.home.join(".omp").join("agent").join("models.yml"),
        )),
        Box::new(CodexConfigAdapter::new(
            paths.home.join(".codex").join("config.toml"),
        )),
        Box::new(OpenCodeConfigAdapter::new(paths.opencode_config())),
        Box::new(ClaudeCodeProfileAdapter::new(
            paths
                .home
                .join(".flint")
                .join("acp-profiles")
                .join("claude-code"),
        )),
    ]
}

/// Write `content` atomically, keeping the previous bytes in a sibling `.bak`.
///
/// Returns the backup path when the target existed.
pub fn write_config_atomic(
    path: &Path,
    content: &str,
    create_parent: bool,
) -> Result<Option<PathBuf>, ChannelSyncError> {
    write_config_atomic_using(path, content, create_parent, |from, to| {
        fs::rename(from, to)
    })
}

pub(crate) fn write_config_atomic_using<F>(
    path: &Path,
    content: &str,
    create_parent: bool,
    replace: F,
) -> Result<Option<PathBuf>, ChannelSyncError>
where
    F: FnOnce(&Path, &Path) -> std::io::Result<()>,
{
    let parent = path
        .parent()
        .ok_or_else(|| ChannelSyncError::invalid_target("target path has no parent directory"))?;
    if !parent.is_dir() {
        if !create_parent {
            return Err(ChannelSyncError::io_error(format!(
                "parent directory does not exist: {}",
                parent.to_string_lossy()
            )));
        }
        fs::create_dir_all(parent).map_err(|_| {
            ChannelSyncError::io_error(format!(
                "cannot create directory {}",
                parent.to_string_lossy()
            ))
        })?;
    }
    let file_name = path
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| ChannelSyncError::invalid_target("target path has no file name"))?
        .to_string();

    let existing = match fs::read(path) {
        Ok(bytes) => Some(bytes),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => None,
        Err(_) => {
            return Err(ChannelSyncError::io_error(format!(
                "cannot read {}",
                path.to_string_lossy()
            )))
        }
    };

    let mut backup_path: Option<PathBuf> = None;
    if let Some(bytes) = existing.as_deref() {
        let stamp = Utc::now().format("%Y%m%dT%H%M%S%.3fZ");
        let backup = parent.join(format!("{file_name}.{stamp}.{}.bak", short_uuid()));
        let backup_result = (|| -> std::io::Result<()> {
            let mut file = fs::File::create(&backup)?;
            file.write_all(bytes)?;
            file.sync_all()
        })();
        if backup_result.is_err() {
            let _ = fs::remove_file(&backup);
            return Err(ChannelSyncError::io_error(format!(
                "cannot create backup next to {}",
                path.to_string_lossy()
            )));
        }
        backup_path = Some(backup);
    }

    let temp = parent.join(format!(".{file_name}.{}.tmp", short_uuid()));
    let write_result = (|| -> std::io::Result<()> {
        let mut file = fs::File::create(&temp)?;
        file.write_all(content.as_bytes())?;
        file.sync_all()
    })();
    if write_result.is_err() {
        let _ = fs::remove_file(&temp);
        if let Some(backup) = backup_path.as_deref() {
            let _ = fs::remove_file(backup);
        }
        return Err(ChannelSyncError::io_error(format!(
            "cannot write {}",
            path.to_string_lossy()
        )));
    }

    if replace(&temp, path).is_err() {
        let _ = fs::remove_file(&temp);
        if let Some(backup) = backup_path.as_deref() {
            let _ = fs::remove_file(backup);
        }
        return Err(ChannelSyncError::io_error(format!(
            "cannot replace {}",
            path.to_string_lossy()
        )));
    }

    Ok(backup_path)
}

fn short_uuid() -> String {
    Uuid::new_v4()
        .simple()
        .to_string()
        .chars()
        .take(8)
        .collect()
}

fn protocol_warnings(protocol: ChannelProtocol) -> Vec<ConfigWarning> {
    if protocol.needs_openai_bridge() {
        vec![ConfigWarning::ProtocolNeedsOpenaiBridge]
    } else {
        Vec::new()
    }
}

fn yaml_error_message(err: &serde_yaml::Error) -> String {
    match err.location() {
        Some(location) => format!("YAML is not valid at line {}", location.line()),
        None => "YAML is not valid".to_string(),
    }
}

fn parse_json_object(
    existing: Option<&str>,
    label: &str,
) -> Result<Map<String, Value>, ChannelSyncError> {
    let Some(text) = existing else {
        return Ok(Map::new());
    };
    if text.trim().is_empty() {
        return Ok(Map::new());
    }
    let value: Value = serde_json::from_str(text).map_err(|_| {
        ChannelSyncError::json_parse_failed(format!("existing {label} is not valid JSON"))
    })?;
    value.as_object().cloned().ok_or_else(|| {
        ChannelSyncError::json_parse_failed(format!("existing {label} root must be an object"))
    })
}

fn to_pretty_json(root: Map<String, Value>) -> String {
    let mut content =
        serde_json::to_string_pretty(&Value::Object(root)).unwrap_or_else(|_| "{}".to_string());
    content.push('\n');
    content
}

/// Deep-merge `patch` into `base`: objects merge, everything else replaces.
fn merge_json(base: &mut Map<String, Value>, patch: Map<String, Value>) {
    for (key, value) in patch {
        let merge_into_object = matches!(base.get(&key), Some(Value::Object(_)));
        match value {
            Value::Object(patch_object) if merge_into_object => {
                if let Some(Value::Object(base_object)) = base.get_mut(&key) {
                    merge_json(base_object, patch_object);
                }
            }
            Value::Object(patch_object) => {
                base.insert(key, Value::Object(patch_object));
            }
            other => {
                base.insert(key, other);
            }
        }
    }
}

fn claude_needs_bridge(protocol: ChannelProtocol) -> bool {
    protocol != ChannelProtocol::AnthropicCompatible
}

/// `~/.omp/agent/models.yml`.
pub struct OmpModelsAdapter {
    path: PathBuf,
}

impl OmpModelsAdapter {
    pub fn new(path: PathBuf) -> Self {
        Self { path }
    }
}

impl AcpProviderConfigAdapter for OmpModelsAdapter {
    fn target_id(&self) -> TargetId {
        TargetId::Omp
    }

    fn format(&self) -> SyncFormat {
        SyncFormat::Yaml
    }

    fn strategy(&self) -> SyncStrategy {
        SyncStrategy::YamlMerge
    }

    fn file_path(&self, _channel: &ChannelDraft) -> Option<PathBuf> {
        Some(self.path.clone())
    }

    fn generate(
        &self,
        existing: Option<&str>,
        channel: &ChannelDraft,
        models: &[RemoteModelInfo],
    ) -> Result<GeneratedConfig, ChannelSyncError> {
        generate_omp_models(existing.unwrap_or(""), channel, models)
    }
}

fn insert_yaml_string(mapping: &mut serde_yaml::Mapping, key: &str, value: &str) {
    mapping.insert(
        serde_yaml::Value::String(key.to_string()),
        serde_yaml::Value::String(value.to_string()),
    );
}

fn generate_omp_models(
    existing: &str,
    channel: &ChannelDraft,
    models: &[RemoteModelInfo],
) -> Result<GeneratedConfig, ChannelSyncError> {
    let mut root: serde_yaml::Value = if existing.trim().is_empty() {
        serde_yaml::Value::Mapping(serde_yaml::Mapping::new())
    } else {
        serde_yaml::from_str(existing)
            .map_err(|err| ChannelSyncError::yaml_parse_failed(yaml_error_message(&err)))?
    };

    let provider_id = channel.provider_id();
    let root_mapping = root
        .as_mapping_mut()
        .ok_or_else(|| ChannelSyncError::yaml_parse_failed("models file root must be a mapping"))?;
    let providers_key = serde_yaml::Value::String("providers".to_string());
    if !root_mapping.contains_key(&providers_key) {
        root_mapping.insert(
            providers_key.clone(),
            serde_yaml::Value::Mapping(serde_yaml::Mapping::new()),
        );
    }
    let providers = root_mapping
        .get_mut(&providers_key)
        .and_then(serde_yaml::Value::as_mapping_mut)
        .ok_or_else(|| ChannelSyncError::yaml_parse_failed("providers must be a mapping"))?;

    let provider_key = serde_yaml::Value::String(provider_id.clone());
    if !providers.contains_key(&provider_key) {
        providers.insert(
            provider_key.clone(),
            serde_yaml::Value::Mapping(serde_yaml::Mapping::new()),
        );
    }
    let provider = providers
        .get_mut(&provider_key)
        .and_then(serde_yaml::Value::as_mapping_mut)
        .ok_or_else(|| ChannelSyncError::yaml_parse_failed("providers entry must be a mapping"))?;

    insert_yaml_string(provider, "name", &channel.name);
    insert_yaml_string(provider, "baseUrl", &channel.normalized_base_url());
    insert_yaml_string(provider, "apiKey", channel.api_key.expose());
    insert_yaml_string(provider, "api", channel.protocol.omp_api());

    let mut model_list = Vec::with_capacity(models.len());
    for model in models {
        let mut entry = serde_yaml::Mapping::new();
        insert_yaml_string(&mut entry, "id", &model.id);
        insert_yaml_string(&mut entry, "name", model.label());
        model_list.push(serde_yaml::Value::Mapping(entry));
    }
    provider.insert(
        serde_yaml::Value::String("models".to_string()),
        serde_yaml::Value::Sequence(model_list),
    );

    let mut content = serde_yaml::to_string(&root)
        .map_err(|err| ChannelSyncError::yaml_parse_failed(yaml_error_message(&err)))?;
    if !content.ends_with('\n') {
        content.push('\n');
    }
    Ok(GeneratedConfig {
        content,
        warnings: Vec::new(),
    })
}

/// `~/.codex/config.toml`.
pub struct CodexConfigAdapter {
    path: PathBuf,
}

impl CodexConfigAdapter {
    pub fn new(path: PathBuf) -> Self {
        Self { path }
    }
}

impl AcpProviderConfigAdapter for CodexConfigAdapter {
    fn target_id(&self) -> TargetId {
        TargetId::Codex
    }

    fn format(&self) -> SyncFormat {
        SyncFormat::Toml
    }

    fn strategy(&self) -> SyncStrategy {
        SyncStrategy::TomlLineMerge
    }

    fn file_path(&self, _channel: &ChannelDraft) -> Option<PathBuf> {
        Some(self.path.clone())
    }

    fn generate(
        &self,
        existing: Option<&str>,
        channel: &ChannelDraft,
        models: &[RemoteModelInfo],
    ) -> Result<GeneratedConfig, ChannelSyncError> {
        generate_codex_config(existing.unwrap_or(""), channel, models)
    }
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

/// Best-effort structural check: reject content TOML itself rejects anyway.
fn validate_toml(content: &str) -> Result<(), ChannelSyncError> {
    let mut tables: HashSet<String> = HashSet::new();
    for (index, raw) in content.lines().enumerate() {
        let line = strip_toml_comment(raw).trim();
        if line.is_empty() {
            continue;
        }
        if let Some((name, is_array)) = toml_table_name(line) {
            let normalised = normalise_toml_table_name(&name);
            if !is_array && !tables.insert(normalised) {
                return Err(ChannelSyncError::toml_parse_failed(format!(
                    "duplicate table definition at line {}",
                    index + 1
                )));
            }
        }
    }
    Ok(())
}

fn strip_toml_comment(line: &str) -> &str {
    let mut in_basic = false;
    let mut in_literal = false;
    let mut previous = '\0';
    for (index, ch) in line.char_indices() {
        match ch {
            '"' if !in_literal && previous != '\\' => in_basic = !in_basic,
            '\'' if !in_basic => in_literal = !in_literal,
            '#' if !in_basic && !in_literal => return &line[..index],
            _ => {}
        }
        previous = ch;
    }
    line
}

fn toml_table_name(line: &str) -> Option<(String, bool)> {
    let trimmed = strip_toml_comment(line).trim();
    if let Some(rest) = trimmed.strip_prefix("[[") {
        return rest
            .strip_suffix("]]")
            .map(|name| (name.trim().to_string(), true));
    }
    if let Some(rest) = trimmed.strip_prefix('[') {
        return rest
            .strip_suffix(']')
            .map(|name| (name.trim().to_string(), false));
    }
    None
}

fn normalise_toml_table_name(name: &str) -> String {
    name.split('.')
        .map(|part| part.trim().trim_matches('"').trim_matches('\'').to_string())
        .collect::<Vec<_>>()
        .join(".")
}

fn toml_assignment_key(line: &str) -> Option<&str> {
    let (key, _) = line.split_once('=')?;
    let key = key.trim().trim_matches('"').trim_matches('\'');
    if key.is_empty() {
        None
    } else {
        Some(key)
    }
}

fn generate_codex_config(
    existing: &str,
    channel: &ChannelDraft,
    models: &[RemoteModelInfo],
) -> Result<GeneratedConfig, ChannelSyncError> {
    if !existing.trim().is_empty() {
        validate_toml(existing)?;
    }

    let provider_id = channel.provider_id();
    let table_name = format!("model_providers.{provider_id}");
    let mut warnings = protocol_warnings(channel.protocol);
    warnings.push(ConfigWarning::CodexEnvKeyRequired);

    let mut kept: Vec<String> = Vec::new();
    let mut seen_table = false;
    let mut skipping_target = false;
    for line in existing.lines() {
        if let Some((name, is_array)) = toml_table_name(line) {
            seen_table = true;
            let normalised = normalise_toml_table_name(&name);
            if !is_array && normalised == table_name {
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
        .position(|line| !line.trim().is_empty())
        .unwrap_or(kept.len());
    let last_non_empty = kept
        .iter()
        .rposition(|line| !line.trim().is_empty())
        .map(|index| index + 1)
        .unwrap_or(first_non_empty);
    let kept = &kept[first_non_empty..last_non_empty];

    let model_id = models
        .first()
        .map(|model| model.id.as_str())
        .ok_or_else(|| ChannelSyncError::invalid_channel("select at least one model"))?;
    let env_key = codex_env_key(&provider_id);
    let block = [
        format!("model = \"{}\"", codex_escape(model_id)),
        format!("model_provider = \"{}\"", codex_escape(&provider_id)),
        String::new(),
        format!("[{table_name}]"),
        format!("name = \"{}\"", codex_escape(&channel.name)),
        format!(
            "base_url = \"{}\"",
            codex_escape(&channel.normalized_base_url())
        ),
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

    Ok(GeneratedConfig { content, warnings })
}

/// `~/.config/opencode/opencode.json`.
pub struct OpenCodeConfigAdapter {
    path: PathBuf,
}

impl OpenCodeConfigAdapter {
    pub fn new(path: PathBuf) -> Self {
        Self { path }
    }
}

impl AcpProviderConfigAdapter for OpenCodeConfigAdapter {
    fn target_id(&self) -> TargetId {
        TargetId::Opencode
    }

    fn format(&self) -> SyncFormat {
        SyncFormat::Json
    }

    fn strategy(&self) -> SyncStrategy {
        SyncStrategy::JsonDeepMerge
    }

    fn file_path(&self, _channel: &ChannelDraft) -> Option<PathBuf> {
        Some(self.path.clone())
    }

    fn generate(
        &self,
        existing: Option<&str>,
        channel: &ChannelDraft,
        models: &[RemoteModelInfo],
    ) -> Result<GeneratedConfig, ChannelSyncError> {
        generate_opencode_config(existing, channel, models)
    }
}

fn generate_opencode_config(
    existing: Option<&str>,
    channel: &ChannelDraft,
    models: &[RemoteModelInfo],
) -> Result<GeneratedConfig, ChannelSyncError> {
    let mut root = parse_json_object(existing, "opencode config")?;
    let provider_id = channel.provider_id();

    let mut model_map = Map::new();
    for model in models {
        let mut entry = Map::new();
        entry.insert("name".to_string(), Value::String(model.label().to_string()));
        if let Some(context) = model.context_window {
            entry.insert(
                "limit".to_string(),
                json!({ "context": context, "output": context / 2 }),
            );
        }
        model_map.insert(model.id.clone(), Value::Object(entry));
    }

    let mut options = Map::new();
    options.insert(
        "baseURL".to_string(),
        Value::String(channel.normalized_base_url()),
    );
    options.insert(
        "apiKey".to_string(),
        Value::String(channel.api_key.expose().to_string()),
    );

    let mut entry = Map::new();
    entry.insert(
        "npm".to_string(),
        Value::String(channel.protocol.opencode_npm().to_string()),
    );
    entry.insert("name".to_string(), Value::String(channel.name.clone()));
    entry.insert("options".to_string(), Value::Object(options));
    entry.insert("models".to_string(), Value::Object(model_map));

    if !root.contains_key("provider") {
        root.insert("provider".to_string(), Value::Object(Map::new()));
    }
    let provider_root = root
        .get_mut("provider")
        .and_then(Value::as_object_mut)
        .ok_or_else(|| {
            ChannelSyncError::json_parse_failed("existing opencode provider must be an object")
        })?;
    let mut merged = match provider_root.get(&provider_id) {
        Some(Value::Object(existing_entry)) => existing_entry.clone(),
        Some(_) => {
            return Err(ChannelSyncError::json_parse_failed(
                "existing opencode provider entry must be an object",
            ))
        }
        None => Map::new(),
    };
    merge_json(&mut merged, entry);
    provider_root.insert(provider_id, Value::Object(merged));

    Ok(GeneratedConfig {
        content: to_pretty_json(root),
        warnings: Vec::new(),
    })
}

/// `~/.flint/acp-profiles/claude-code/<provider>/settings.json`.
pub struct ClaudeCodeProfileAdapter {
    root: PathBuf,
}

impl ClaudeCodeProfileAdapter {
    pub fn new(root: PathBuf) -> Self {
        Self { root }
    }
}

impl AcpProviderConfigAdapter for ClaudeCodeProfileAdapter {
    fn target_id(&self) -> TargetId {
        TargetId::ClaudeCode
    }

    fn format(&self) -> SyncFormat {
        SyncFormat::Json
    }

    fn strategy(&self) -> SyncStrategy {
        SyncStrategy::JsonDeepMerge
    }

    fn file_path(&self, channel: &ChannelDraft) -> Option<PathBuf> {
        Some(self.root.join(channel.provider_id()).join("settings.json"))
    }

    fn creates_parent_dirs(&self) -> bool {
        true
    }

    fn status_unbound(&self) -> SyncTargetStatus {
        SyncTargetStatus {
            id: TargetId::ClaudeCode,
            file_path: None,
            format: SyncFormat::Json,
            available: true,
            availability: SyncAvailability::Ready,
            detail: Some("path is resolved from the channel name".to_string()),
        }
    }

    fn generate(
        &self,
        existing: Option<&str>,
        channel: &ChannelDraft,
        models: &[RemoteModelInfo],
    ) -> Result<GeneratedConfig, ChannelSyncError> {
        generate_claude_settings(existing, channel, models)
    }
}

fn generate_claude_settings(
    existing: Option<&str>,
    channel: &ChannelDraft,
    models: &[RemoteModelInfo],
) -> Result<GeneratedConfig, ChannelSyncError> {
    let mut root = parse_json_object(existing, "Claude Code settings")?;
    let first = models
        .first()
        .ok_or_else(|| ChannelSyncError::invalid_channel("select at least one model"))?;

    let mut env = match root.get("env") {
        Some(Value::Object(existing_env)) => existing_env.clone(),
        Some(_) => {
            return Err(ChannelSyncError::json_parse_failed(
                "existing Claude Code env must be an object",
            ))
        }
        None => Map::new(),
    };
    let mut patch = Map::new();
    patch.insert(
        "ANTHROPIC_BASE_URL".to_string(),
        Value::String(channel.normalized_base_url()),
    );
    patch.insert(
        "ANTHROPIC_AUTH_TOKEN".to_string(),
        Value::String(channel.api_key.expose().to_string()),
    );
    patch.insert(
        "ANTHROPIC_MODEL".to_string(),
        Value::String(first.id.clone()),
    );
    let fast = models.get(1).unwrap_or(first);
    patch.insert(
        "ANTHROPIC_SMALL_FAST_MODEL".to_string(),
        Value::String(fast.id.clone()),
    );
    merge_json(&mut env, patch);
    root.insert("env".to_string(), Value::Object(env));
    root.insert("model".to_string(), Value::String(first.id.clone()));

    let mut warnings = vec![ConfigWarning::ClaudeProfileUsesConfigDir];
    if claude_needs_bridge(channel.protocol) {
        warnings.push(ConfigWarning::ProtocolNeedsOpenaiBridge);
    }
    Ok(GeneratedConfig {
        content: to_pretty_json(root),
        warnings,
    })
}

/// Flint's own model registry; no file, the host applies the typed patch.
#[derive(Debug, Default, Clone, Copy)]
pub struct FlintRegistryAdapter;

impl FlintRegistryAdapter {
    pub fn new() -> Self {
        Self
    }
}

impl AcpProviderConfigAdapter for FlintRegistryAdapter {
    fn target_id(&self) -> TargetId {
        TargetId::Flint
    }

    fn format(&self) -> SyncFormat {
        SyncFormat::FlintConfig
    }

    fn strategy(&self) -> SyncStrategy {
        SyncStrategy::FlintConfig
    }

    fn file_path(&self, _channel: &ChannelDraft) -> Option<PathBuf> {
        None
    }

    fn status(&self, _channel: &ChannelDraft) -> SyncTargetStatus {
        SyncTargetStatus {
            id: TargetId::Flint,
            file_path: None,
            format: SyncFormat::FlintConfig,
            available: true,
            availability: SyncAvailability::Ready,
            detail: Some("managed by Flint".to_string()),
        }
    }

    fn read(&self, _channel: &ChannelDraft) -> Result<Option<String>, ChannelSyncError> {
        Ok(None)
    }

    fn generate(
        &self,
        _existing: Option<&str>,
        channel: &ChannelDraft,
        models: &[RemoteModelInfo],
    ) -> Result<GeneratedConfig, ChannelSyncError> {
        let patch = build_flint_patch(channel, models);
        let mut content = serde_json::to_string_pretty(&patch).map_err(|_| {
            ChannelSyncError::json_parse_failed("cannot serialize the Flint registry patch")
        })?;
        content.push('\n');
        Ok(GeneratedConfig {
            content,
            warnings: Vec::new(),
        })
    }

    fn apply(
        &self,
        channel: &ChannelDraft,
        models: &[RemoteModelInfo],
    ) -> Result<ApplyOutcome, ChannelSyncError> {
        Ok(ApplyOutcome {
            target_id: TargetId::Flint,
            file_path: None,
            backup_path: None,
            changed: !models.is_empty(),
            registry: Some(build_flint_patch(channel, models)),
        })
    }
}

fn build_flint_patch(channel: &ChannelDraft, models: &[RemoteModelInfo]) -> FlintRegistryPatch {
    let provider_id = channel.provider_id();
    FlintRegistryPatch {
        provider_id: provider_id.clone(),
        channel: FlintChannelIdentity {
            id: channel.id.clone(),
            name: channel.name.clone(),
            protocol: channel.protocol,
            base_url: channel.normalized_base_url(),
        },
        models: models
            .iter()
            .map(|model| flint_model_config(&provider_id, channel, model))
            .collect(),
    }
}

/// Default context window assigned to newly synced Flint models.
///
/// Models with larger detected limits (e.g. 1M) still start at 200K so users
/// opt into higher cost/latency explicitly, while smaller models stay capped at
/// their detected maximum.
pub const DEFAULT_FLINT_CONTEXT_WINDOW_TOKENS: u32 = 200_000;

/// Metadata key storing the provider-reported maximum context window on a Flint
/// model config so settings UI can show it and allow upward customization.
pub const DETECTED_MAX_CONTEXT_METADATA_KEY: &str = "detected_max_context_window";

pub fn default_flint_context_window(detected_max: Option<u32>) -> u32 {
    match detected_max {
        Some(value) if value > 0 => value.min(DEFAULT_FLINT_CONTEXT_WINDOW_TOKENS),
        _ => DEFAULT_FLINT_CONTEXT_WINDOW_TOKENS,
    }
}

fn flint_model_config(
    provider_id: &str,
    channel: &ChannelDraft,
    model: &RemoteModelInfo,
) -> FlintModelConfigPatch {
    let detected_max = model.context_window.filter(|&value| value > 0);
    let mut metadata = serde_json::Map::new();
    metadata.insert("flint_channel_id".to_string(), json!(channel.id));
    metadata.insert("flint_provider_id".to_string(), json!(provider_id));
    if let Some(max_context) = detected_max {
        metadata.insert(
            DETECTED_MAX_CONTEXT_METADATA_KEY.to_string(),
            json!(max_context),
        );
    }

    FlintModelConfigPatch {
        id: model_registry_id(provider_id, &model.id),
        name: model.label().to_string(),
        provider: channel.protocol.flint_provider().to_string(),
        model_name: model.id.clone(),
        base_url: channel.normalized_base_url(),
        // The desktop command injects the request secret before persisting.
        api_key: String::new(),
        context_window: Some(default_flint_context_window(detected_max)),
        enabled: true,
        category: "general_chat".to_string(),
        capabilities: vec!["text_chat".to_string()],
        metadata: Some(Value::Object(metadata)),
    }
}

fn model_registry_id(provider_id: &str, model_id: &str) -> String {
    let mut sanitized = String::with_capacity(model_id.len());
    for ch in model_id.chars() {
        if ch.is_ascii_alphanumeric() || ch == '.' || ch == '_' || ch == '-' {
            sanitized.push(ch);
        } else {
            sanitized.push('-');
        }
    }
    if sanitized.is_empty() {
        sanitized.push_str("model");
    }
    format!("flint-{provider_id}-{sanitized}")
}

struct PlanEntry {
    preview: PreviewTargetResult,
    raw_after: String,
}

/// Facade used by the desktop Tauri commands.
pub struct ChannelSyncService {
    adapters: Vec<Box<dyn AcpProviderConfigAdapter>>,
    probe: ChannelProbe,
    models_cache: Mutex<HashMap<String, Vec<RemoteModelInfo>>>,
}

impl ChannelSyncService {
    pub fn new() -> Result<Self, ChannelSyncError> {
        let paths = AdapterPaths::resolve()?;
        Self::with_adapters(standard_adapters(&paths))
    }

    pub fn with_adapters(
        adapters: Vec<Box<dyn AcpProviderConfigAdapter>>,
    ) -> Result<Self, ChannelSyncError> {
        if adapters.is_empty() {
            return Err(ChannelSyncError::invalid_target(
                "no channel sync targets are registered",
            ));
        }
        Ok(Self {
            adapters,
            probe: ChannelProbe::new()?,
            models_cache: Mutex::new(HashMap::new()),
        })
    }

    pub fn list_targets(&self, channel: Option<&ChannelDraft>) -> Vec<SyncTargetStatus> {
        self.adapters
            .iter()
            .map(|adapter| match channel {
                Some(channel) => adapter.status(channel),
                None => adapter.status_unbound(),
            })
            .collect()
    }

    pub fn adapter(&self, target: TargetId) -> Option<&dyn AcpProviderConfigAdapter> {
        self.adapters
            .iter()
            .find(|adapter| adapter.target_id() == target)
            .map(|adapter| adapter.as_ref())
    }

    pub async fn fetch_models(
        &self,
        request: FetchModelsRequest,
    ) -> Result<Vec<RemoteModelInfo>, ChannelSyncError> {
        let channel = request.channel_draft();
        channel.validate()?;
        let timeout = timeout_from_ms(request.timeout_ms, DEFAULT_FETCH_TIMEOUT);
        let models = self.probe.fetch_models(&channel, timeout).await?;
        self.store_models(&channel, &models);
        Ok(models)
    }

    pub async fn test_connection(&self, request: TestConnectionRequest) -> ConnectionTestResult {
        // `model_id` describes the chat model the UI selected; connectivity is
        // proven against the channel's model listing, which is cheap and safe.
        let timeout = timeout_from_ms(request.timeout_ms, DEFAULT_TEST_TIMEOUT);
        let channel = request.channel_draft();
        self.probe.test_connection(&channel, timeout).await
    }

    pub async fn preview(
        &self,
        request: PreviewRequest,
    ) -> Result<PreviewResponse, ChannelSyncError> {
        let models = self
            .resolve_models(
                &request.channel,
                &request.selected_model_ids,
                request.models,
                DEFAULT_FETCH_TIMEOUT,
            )
            .await?;
        let entries = self.plan_entries(&request.channel, &models, &request.targets)?;
        Ok(PreviewResponse {
            targets: entries.into_iter().map(|entry| entry.preview).collect(),
        })
    }

    /// Synchronous planning used by preview and by host-side tests.
    pub fn plan(
        &self,
        channel: &ChannelDraft,
        models: &[RemoteModelInfo],
        targets: &[TargetId],
    ) -> Result<Vec<PreviewTargetResult>, ChannelSyncError> {
        Ok(self
            .plan_entries(channel, models, targets)?
            .into_iter()
            .map(|entry| entry.preview)
            .collect())
    }

    pub async fn apply(&self, request: ApplyRequest) -> Result<ApplyResponse, ChannelSyncError> {
        let models = self
            .resolve_models(
                &request.channel,
                &request.selected_model_ids,
                request.models,
                DEFAULT_FETCH_TIMEOUT,
            )
            .await?;
        let entries = self.plan_entries(&request.channel, &models, &request.targets)?;

        if let Some(expected) = request.expected_preview_hash.as_deref() {
            let contents: Vec<(TargetId, String)> = entries
                .iter()
                .map(|entry| (entry.preview.target_id, entry.raw_after.clone()))
                .collect();
            let actual = preview_hash(
                &request.channel.provider_id(),
                &request.selected_model_ids,
                &contents,
            );
            if actual != expected.trim() {
                let message = ChannelSyncError::stale_preview().message().to_string();
                return Ok(ApplyResponse {
                    applied: Vec::new(),
                    partial_failures: entries
                        .iter()
                        .map(|entry| ApplyPartialFailure {
                            target_id: entry.preview.target_id,
                            error_code: error_codes::STALE_PREVIEW.to_string(),
                            message: message.clone(),
                        })
                        .collect(),
                    flint_patch: None,
                });
            }
        }

        let mut response = ApplyResponse::default();
        for entry in entries {
            let target_id = entry.preview.target_id;
            let Some(adapter) = self.adapter(target_id) else {
                response.partial_failures.push(ApplyPartialFailure {
                    target_id,
                    error_code: error_codes::INVALID_TARGET.to_string(),
                    message: format!("{target_id} is not registered"),
                });
                continue;
            };
            match adapter.apply(&request.channel, &models) {
                Ok(outcome) => {
                    let ApplyOutcome {
                        file_path,
                        backup_path,
                        changed,
                        registry,
                        ..
                    } = outcome;
                    if let Some(registry) = registry {
                        response.flint_patch = Some(registry);
                    }
                    if changed {
                        response.applied.push(ApplyTargetResult {
                            target_id,
                            file_path: file_path
                                .as_ref()
                                .map(|path| path.to_string_lossy().to_string()),
                            backup_path: backup_path
                                .as_ref()
                                .map(|path| path.to_string_lossy().to_string()),
                        });
                    }
                }
                Err(err) => response.partial_failures.push(ApplyPartialFailure {
                    target_id,
                    error_code: err.code().to_string(),
                    message: err.message().to_string(),
                }),
            }
        }
        Ok(response)
    }

    fn plan_entries(
        &self,
        channel: &ChannelDraft,
        models: &[RemoteModelInfo],
        targets: &[TargetId],
    ) -> Result<Vec<PlanEntry>, ChannelSyncError> {
        channel.validate()?;
        if models.is_empty() {
            return Err(ChannelSyncError::invalid_channel(
                "select at least one model",
            ));
        }
        if targets.is_empty() {
            return Err(ChannelSyncError::invalid_target(
                "select at least one sync target",
            ));
        }
        let secret: &[&str] = &[channel.api_key.expose()];
        let mut entries = Vec::with_capacity(targets.len());
        for target in targets {
            let adapter = self.adapter(*target).ok_or_else(|| {
                ChannelSyncError::invalid_target(format!("{target} is not registered"))
            })?;
            let existing = adapter.read(channel)?;
            let before = existing.clone().unwrap_or_default();
            let generated = adapter.generate(existing.as_deref(), channel, models)?;
            entries.push(PlanEntry {
                preview: PreviewTargetResult {
                    target_id: *target,
                    file_path: adapter
                        .file_path(channel)
                        .map(|path| path.to_string_lossy().to_string()),
                    format: adapter.format(),
                    changed: generated.content != before,
                    backup_path: None,
                    redacted_before: redact_secrets(&before, secret),
                    redacted_after: redact_secrets(&generated.content, secret),
                    warnings: generated.warnings,
                },
                raw_after: generated.content,
            });
        }
        Ok(entries)
    }

    async fn resolve_models(
        &self,
        channel: &ChannelDraft,
        selected_ids: &[String],
        provided: Vec<RemoteModelInfo>,
        timeout: Duration,
    ) -> Result<Vec<RemoteModelInfo>, ChannelSyncError> {
        channel.validate()?;
        if selected_ids.is_empty() {
            return Err(ChannelSyncError::invalid_channel(
                "select at least one model",
            ));
        }
        let mut available = if provided.is_empty() {
            self.cached_models(channel)
        } else {
            provided
        };
        if available.is_empty() {
            let fetched = self.probe.fetch_models(channel, timeout).await?;
            self.store_models(channel, &fetched);
            available = fetched;
        }

        let mut selected: Vec<RemoteModelInfo> = Vec::with_capacity(selected_ids.len());
        for requested in selected_ids {
            let found = available
                .iter()
                .find(|model| &model.id == requested)
                .or_else(|| {
                    available
                        .iter()
                        .find(|model| model.id.eq_ignore_ascii_case(requested))
                })
                .ok_or_else(|| {
                    ChannelSyncError::invalid_channel(format!(
                        "model '{requested}' is not advertised by this channel"
                    ))
                })?;
            if !selected.iter().any(|model| model.id == found.id) {
                selected.push(found.clone());
            }
        }
        Ok(selected)
    }

    fn store_models(&self, channel: &ChannelDraft, models: &[RemoteModelInfo]) {
        self.cache().insert(channel.cache_key(), models.to_vec());
    }

    fn cached_models(&self, channel: &ChannelDraft) -> Vec<RemoteModelInfo> {
        self.cache()
            .get(&channel.cache_key())
            .cloned()
            .unwrap_or_default()
    }

    fn cache(&self) -> MutexGuard<'_, HashMap<String, Vec<RemoteModelInfo>>> {
        self.models_cache
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}
