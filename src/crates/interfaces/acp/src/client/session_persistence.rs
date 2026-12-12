use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use dashmap::DashMap;
use openbitfun_core::infrastructure::PathManager;
use openbitfun_core::service::session::{
    naming::{clear_default_title, is_default_title},
    refresh_session_metadata_from_turns, try_refresh_session_metadata_for_saved_turn,
    CoreSessionStorePort, DialogTurnData, DialogTurnKind, SessionMetadata, SessionMetadataStore,
    SessionMetadataStoreError, SessionStorageLayout, SessionTurnCatalog, SessionTurnCatalogEntry,
    SessionWriteLock, SessionWriteLockError, StoredDialogTurnFile, SESSION_PROVIDER_ACP,
    SESSION_PROVIDER_METADATA_KEY, SESSION_TURN_CATALOG_SCHEMA_VERSION,
};
use openbitfun_core::service::WorkspaceRuntimeService;
use openbitfun_core::util::errors::{OpenBitFunError, OpenBitFunResult};
use openbitfun_core_types::{validate_session_id, SessionExecutionTarget};
use openbitfun_services_core::json_store::{JsonFileStore, JsonFileStoreError};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::sync::Mutex;

use super::history_seed::format_seeded_history_context;

// Persistence reads these back to tell an externally projected Session from a
// Runtime-owned one, so both sides share one definition. It reaches this crate
// through the Session module it already reads metadata types from, because the
// ACP client owns no direct dependency on the core contracts.
pub(super) const CUSTOM_METADATA_PROVIDER_KEY: &str = SESSION_PROVIDER_METADATA_KEY;
pub(super) const CUSTOM_METADATA_PROVIDER_VALUE: &str = SESSION_PROVIDER_ACP;
pub(super) const CUSTOM_METADATA_CLIENT_ID_KEY: &str = "acpClientId";
pub(super) const CUSTOM_METADATA_REMOTE_SESSION_ID_KEY: &str = "acpRemoteSessionId";
pub(super) const SELECTION_UNCONFIRMED: &str = "acpSelectionUnconfirmed";
const RESTORE_REQUIRED_KEY: &str = "acpRestoreRequired";
pub(super) const PENDING_TURN_KEY: &str = "acpPendingTurn";
const REPAIR_ATTEMPT_KEY: &str = "acpHistoryRepairAttempt";
pub(super) const UNSENT_FINISH_REASON: &str = "acp_not_sent";
pub(super) const CUSTOM_METADATA_RESUME_STRATEGY_KEY: &str = "acpResumeStrategy";
pub(super) const CUSTOM_METADATA_LAST_RESUME_ERROR_KEY: &str = "acpLastResumeError";
pub(super) const CUSTOM_METADATA_PROFILE_DIR_KEY: &str = "acpProfileDir";
pub(super) const CUSTOM_METADATA_DEFAULT_MODEL_ID_KEY: &str = "acpDefaultModelId";
pub(super) const CUSTOM_METADATA_DEFAULT_REASONING_PRESET_KEY: &str = "acpDefaultReasoningPreset";
pub(super) const CUSTOM_METADATA_ANTIGRAVITY_ACCOUNT_ID_KEY: &str = "acpAntigravityAccountId";
pub(super) const CUSTOM_METADATA_SEED_HISTORY_CONTEXT_PENDING_KEY: &str =
    "acpSeedHistoryContextPending";

pub(super) fn read_launch_overrides(
    custom: &Value,
) -> (Option<String>, Option<String>, Option<String>, Option<String>) {
    let read_opt = |key: &str| {
        custom
            .get(key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .map(ToOwned::to_owned)
    };
    (
        read_opt(CUSTOM_METADATA_PROFILE_DIR_KEY),
        openbitfun_core::service::session::acp_model_id_from_custom_metadata(Some(custom)),
        read_thought_level_from_custom_metadata(custom),
        read_opt(CUSTOM_METADATA_ANTIGRAVITY_ACCOUNT_ID_KEY),
    )
}

pub(super) fn read_thought_level_from_custom_metadata(custom: &Value) -> Option<String> {
    if let Some(snapshot) = custom.get("acpSessionOptions").filter(|s| !s.is_null()) {
        // Once an agent has published its own options, never resurrect a draft
        // override for a different model or a value the agent didn't advertise.
        let options = serde_json::from_value(snapshot.clone()).ok()?;
        return super::manager::confirmed_thought(&options);
    }
    custom.get(CUSTOM_METADATA_DEFAULT_REASONING_PRESET_KEY)
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .map(ToOwned::to_owned)
}

pub(super) fn read_seed_history_context_pending(custom: &Value) -> bool {
    custom
        .get(CUSTOM_METADATA_SEED_HISTORY_CONTEXT_PENDING_KEY)
        .and_then(Value::as_bool)
        .unwrap_or(false)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateAcpFlowSessionRecordResponse {
    pub session_id: String,
    pub session_name: String,
    pub agent_type: String,
}

#[derive(Debug, Default)]
pub struct AcpFlowSessionBinding {
    pub project_workspace_id: Option<String>,
    pub project_workspace_path: Option<String>,
    pub execution_target: Option<SessionExecutionTarget>,
}

const SESSION_REVERT_SCHEMA_VERSION: u32 = 1;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct AcpRevertMarker {
    schema_version: u32,
    boundary_turn: usize,
}

/// Zero-`openbitfun-core/agent-runtime` disk persistence for ACP sessions.
///
/// Shares the exact same on-disk layout (`metadata.json`, `turns/turn-NNNN.json`,
/// `turn-catalog.json`, `session-revert.json`, and `SessionWriteLock`) as the
/// core persistence layer via `SessionStorageLayout`, `SessionMetadataStore`,
/// and `JsonFileStore`.
pub(super) struct AcpSessionStore {
    path_manager: Arc<PathManager>,
    runtime_service: WorkspaceRuntimeService,
    session_locks: DashMap<PathBuf, Arc<Mutex<()>>>,
}

impl AcpSessionStore {
    pub(super) fn new(path_manager: Arc<PathManager>) -> OpenBitFunResult<Self> {
        let runtime_service = WorkspaceRuntimeService::new(path_manager.clone());
        Ok(Self {
            path_manager,
            runtime_service,
            session_locks: DashMap::new(),
        })
    }

    #[cfg(test)]
    pub(super) fn path_manager(&self) -> &Arc<PathManager> {
        &self.path_manager
    }

    fn validate_session_id(session_id: &str) -> OpenBitFunResult<()> {
        validate_session_id(session_id)
            .map_err(|err| OpenBitFunError::Validation(format!("Invalid session ID: {err}")))
    }

    fn is_resolved_sessions_dir(&self, path: &Path) -> bool {
        CoreSessionStorePort::is_resolved_sessions_dir(self.path_manager.as_ref(), path)
    }

    fn project_sessions_dir(&self, workspace_path: &Path) -> PathBuf {
        if self.is_resolved_sessions_dir(workspace_path) {
            return workspace_path.to_path_buf();
        }
        self.path_manager.project_sessions_dir(workspace_path)
    }

    fn session_layout(&self, workspace_path: &Path) -> SessionStorageLayout {
        SessionStorageLayout::new(self.project_sessions_dir(workspace_path))
    }

    fn session_metadata_store(&self, workspace_path: &Path) -> SessionMetadataStore {
        SessionMetadataStore::new(self.project_sessions_dir(workspace_path))
    }

    fn session_revert_path(&self, workspace_path: &Path, session_id: &str) -> PathBuf {
        self.session_layout(workspace_path)
            .session_dir(session_id)
            .join("session-revert.json")
    }

    fn metadata_store_error(error: SessionMetadataStoreError) -> OpenBitFunError {
        if error.is_deserialization() {
            OpenBitFunError::Deserialization(error.to_string())
        } else if error.is_serialization() {
            OpenBitFunError::serialization(error.to_string())
        } else {
            OpenBitFunError::io(error.to_string())
        }
    }

    fn json_store_error(error: JsonFileStoreError) -> OpenBitFunError {
        if error.is_deserialization() {
            OpenBitFunError::Deserialization(error.to_string())
        } else if error.is_serialization() {
            OpenBitFunError::serialization(error.to_string())
        } else {
            OpenBitFunError::io(error.to_string())
        }
    }

    fn write_lock_error(session_id: &str, error: SessionWriteLockError) -> OpenBitFunError {
        match error {
            SessionWriteLockError::InUse => OpenBitFunError::SessionInUse {
                session_id: session_id.to_string(),
            },
            other => OpenBitFunError::Session(format!(
                "Failed to protect Session writes: session_id={session_id}, code={}, error={other}",
                other.code()
            )),
        }
    }

    fn lock_session_write_operation(
        &self,
        workspace_path: &Path,
        session_id: &str,
    ) -> OpenBitFunResult<SessionWriteLock> {
        let sessions_dir = self.project_sessions_dir(workspace_path);
        SessionWriteLock::try_acquire_for_operation(&sessions_dir, session_id)
            .map_err(|error| Self::write_lock_error(session_id, error))
    }

    fn get_session_persistence_lock(
        &self,
        workspace_path: &Path,
        session_id: &str,
    ) -> Arc<Mutex<()>> {
        let key = self.session_layout(workspace_path).session_dir(session_id);
        self.session_locks
            .entry(key)
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .value()
            .clone()
    }

    async fn ensure_runtime_for_write(&self, workspace_path: &Path) -> OpenBitFunResult<()> {
        if self.is_resolved_sessions_dir(workspace_path) {
            return Ok(());
        }
        self.runtime_service
            .ensure_local_workspace_runtime(workspace_path)
            .await
            .map(|_| ())
    }

    fn now_unix_ms() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64
    }

    async fn read_json_optional<T: serde::de::DeserializeOwned>(
        path: &Path,
    ) -> OpenBitFunResult<Option<T>> {
        JsonFileStore
            .read_optional(path)
            .await
            .map_err(Self::json_store_error)
    }

    async fn write_json_atomic<T: serde::Serialize>(
        path: &Path,
        value: &T,
    ) -> OpenBitFunResult<()> {
        JsonFileStore
            .write_atomic_strict(path, value)
            .await
            .map_err(Self::json_store_error)
    }

    fn turn_catalog_entry(turn: &DialogTurnData, ordinal: usize) -> SessionTurnCatalogEntry {
        const MAX_PREVIEW_CHARS: usize = 160;
        let trimmed = turn.user_message.content.trim();
        let (preview, preview_truncated) = if trimmed.is_empty() {
            (None, false)
        } else {
            let mut chars = trimmed.chars();
            let prefix: String = chars.by_ref().take(MAX_PREVIEW_CHARS).collect();
            let truncated = chars.next().is_some();
            (Some(prefix), truncated)
        };
        SessionTurnCatalogEntry {
            ordinal,
            storage_turn_index: turn.turn_index,
            turn_id: Some(turn.turn_id.clone()),
            preview,
            preview_truncated,
            capsule_preview: None,
        }
    }

    fn catalog_revision(session_id: &str, indices: &[usize]) -> String {
        let mut out = format!("v1:{session_id}:");
        for (pos, idx) in indices.iter().enumerate() {
            if pos > 0 {
                out.push(',');
            }
            out.push_str(&idx.to_string());
        }
        out
    }

    fn complete_turn_catalog_indices(
        observed_indices: impl IntoIterator<Item = usize>,
        visible_total_turn_count: usize,
    ) -> Vec<usize> {
        let mut set: BTreeSet<usize> = observed_indices.into_iter().collect();
        for index in 0..visible_total_turn_count {
            set.insert(index);
        }
        set.into_iter().collect()
    }

    pub(super) async fn create_session_metadata_if_absent(
        &self,
        workspace_path: &Path,
        metadata: &SessionMetadata,
    ) -> OpenBitFunResult<bool> {
        Self::validate_session_id(&metadata.session_id)?;
        let _session_write =
            self.lock_session_write_operation(workspace_path, &metadata.session_id)?;
        self.ensure_runtime_for_write(workspace_path).await?;
        let lock = self.get_session_persistence_lock(workspace_path, &metadata.session_id);
        let _guard = lock.lock().await;
        if self
            .load_session_metadata(workspace_path, &metadata.session_id)
            .await?
            .is_some()
        {
            return Ok(false);
        }
        self.session_metadata_store(workspace_path)
            .save_metadata(metadata)
            .await
            .map_err(Self::metadata_store_error)?;
        Ok(true)
    }

    pub(super) async fn update_session_metadata_if_present(
        &self,
        workspace_path: &Path,
        session_id: &str,
        update: impl FnOnce(&mut SessionMetadata) -> OpenBitFunResult<()>,
    ) -> OpenBitFunResult<bool> {
        Self::validate_session_id(session_id)?;
        let _session_write = self.lock_session_write_operation(workspace_path, session_id)?;
        self.ensure_runtime_for_write(workspace_path).await?;
        let lock = self.get_session_persistence_lock(workspace_path, session_id);
        let _guard = lock.lock().await;
        let Some(mut metadata) = self.load_session_metadata(workspace_path, session_id).await?
        else {
            return Ok(false);
        };
        update(&mut metadata)?;
        self.session_metadata_store(workspace_path)
            .save_metadata(&metadata)
            .await
            .map_err(Self::metadata_store_error)?;
        Ok(true)
    }

    pub(super) async fn load_session_metadata(
        &self,
        workspace_path: &Path,
        session_id: &str,
    ) -> OpenBitFunResult<Option<SessionMetadata>> {
        Self::validate_session_id(session_id)?;
        self.session_metadata_store(workspace_path)
            .load_metadata(session_id)
            .await
            .map_err(Self::metadata_store_error)
    }

    pub(super) async fn delete_session(
        &self,
        workspace_path: &Path,
        session_id: &str,
    ) -> OpenBitFunResult<()> {
        Self::validate_session_id(session_id)?;
        let _session_write = self.lock_session_write_operation(workspace_path, session_id)?;
        let lock = self.get_session_persistence_lock(workspace_path, session_id);
        let _guard = lock.lock().await;
        self.session_metadata_store(workspace_path)
            .delete_session_dir_and_index(session_id)
            .await
            .map_err(Self::metadata_store_error)?;
        Ok(())
    }

    async fn list_indexed_turn_paths(
        &self,
        workspace_path: &Path,
        session_id: &str,
    ) -> OpenBitFunResult<Vec<(usize, PathBuf)>> {
        self.session_layout(workspace_path)
            .list_indexed_turn_paths(session_id)
            .await
            .map_err(|error| OpenBitFunError::io(format!("Failed to list dialog turn files: {error}")))
    }

    pub(super) async fn load_dialog_turn(
        &self,
        workspace_path: &Path,
        session_id: &str,
        turn_index: usize,
    ) -> OpenBitFunResult<Option<DialogTurnData>> {
        Self::validate_session_id(session_id)?;
        let path = self
            .session_layout(workspace_path)
            .turn_path(session_id, turn_index);
        Ok(Self::read_json_optional::<StoredDialogTurnFile>(&path)
            .await?
            .map(|file| file.turn))
    }

    pub(super) async fn max_stored_turn_index(
        &self,
        workspace_path: &Path,
        session_id: &str,
    ) -> OpenBitFunResult<Option<usize>> {
        Self::validate_session_id(session_id)?;
        Ok(self
            .list_indexed_turn_paths(workspace_path, session_id)
            .await?
            .last()
            .map(|(index, _)| *index))
    }

    pub(super) async fn load_session_turns(
        &self,
        workspace_path: &Path,
        session_id: &str,
    ) -> OpenBitFunResult<Vec<DialogTurnData>> {
        Self::validate_session_id(session_id)?;
        let indexed_paths = self
            .list_indexed_turn_paths(workspace_path, session_id)
            .await?;
        let mut turns = Vec::with_capacity(indexed_paths.len());
        for (_, path) in indexed_paths {
            if let Some(file) = Self::read_json_optional::<StoredDialogTurnFile>(&path).await? {
                turns.push(file.turn);
            }
        }
        Ok(turns)
    }

    pub(super) async fn load_visible_session_turns(
        &self,
        workspace_path: &Path,
        session_id: &str,
    ) -> OpenBitFunResult<Vec<DialogTurnData>> {
        Self::validate_session_id(session_id)?;
        let _session_write = match self.lock_session_write_operation(workspace_path, session_id) {
            Ok(lock) => Some(lock),
            Err(OpenBitFunError::SessionInUse { .. }) => None,
            Err(error) => return Err(error),
        };
        let revert_path = self.session_revert_path(workspace_path, session_id);
        let boundary_turn = Self::read_json_optional::<AcpRevertMarker>(&revert_path)
            .await?
            .map(|marker| marker.boundary_turn);
        let mut turns = self.load_session_turns(workspace_path, session_id).await?;
        if let Some(boundary_turn) = boundary_turn {
            turns.retain(|turn| turn.turn_index < boundary_turn);
        }
        Ok(turns)
    }

    async fn read_turn_catalog_cache(
        &self,
        workspace_path: &Path,
        session_id: &str,
    ) -> Option<SessionTurnCatalog> {
        let path = self
            .session_layout(workspace_path)
            .turn_catalog_path(session_id);
        match Self::read_json_optional::<SessionTurnCatalog>(&path).await {
            Ok(Some(catalog))
                if catalog.schema_version == SESSION_TURN_CATALOG_SCHEMA_VERSION
                    && catalog.session_id == session_id =>
            {
                Some(catalog)
            }
            _ => None,
        }
    }

    pub(super) async fn load_session_turn_catalog(
        &self,
        workspace_path: &Path,
        session_id: &str,
        loaded_turns: &[DialogTurnData],
        visible_total_turn_count: usize,
    ) -> OpenBitFunResult<SessionTurnCatalog> {
        Self::validate_session_id(session_id)?;
        let _session_write = self.lock_session_write_operation(workspace_path, session_id)?;
        let lock = self.get_session_persistence_lock(workspace_path, session_id);
        let _guard = lock.lock().await;

        let cached = self.read_turn_catalog_cache(workspace_path, session_id).await;
        let cached_by_index: BTreeMap<usize, SessionTurnCatalogEntry> = cached
            .as_ref()
            .map(|catalog| {
                catalog
                    .entries
                    .iter()
                    .cloned()
                    .map(|entry| (entry.storage_turn_index, entry))
                    .collect()
            })
            .unwrap_or_default();
        let loaded_by_index: BTreeMap<usize, &DialogTurnData> = loaded_turns
            .iter()
            .map(|turn| (turn.turn_index, turn))
            .collect();

        let (projected_indices, can_persist) = match self
            .list_indexed_turn_paths(workspace_path, session_id)
            .await
        {
            Ok(paths) => {
                let persisted_indices: Vec<usize> = paths
                    .iter()
                    .map(|(index, _)| *index)
                    .collect::<BTreeSet<_>>()
                    .into_iter()
                    .collect();
                let projected = Self::complete_turn_catalog_indices(
                    persisted_indices
                        .iter()
                        .copied()
                        .chain(loaded_turns.iter().map(|turn| turn.turn_index)),
                    visible_total_turn_count,
                );
                let can_persist = projected == persisted_indices;
                (projected, can_persist)
            }
            Err(_) => (
                Self::complete_turn_catalog_indices(
                    loaded_turns.iter().map(|turn| turn.turn_index),
                    visible_total_turn_count,
                ),
                false,
            ),
        };

        let mut complete = true;
        let mut entries = Vec::with_capacity(projected_indices.len());
        for (ordinal, storage_turn_index) in projected_indices.iter().copied().enumerate() {
            let entry = if let Some(turn) = loaded_by_index.get(&storage_turn_index) {
                Self::turn_catalog_entry(turn, ordinal)
            } else if let Some(existing) = cached_by_index.get(&storage_turn_index) {
                let mut reused = existing.clone();
                reused.ordinal = ordinal;
                if reused.turn_id.is_none() {
                    complete = false;
                }
                reused
            } else {
                complete = false;
                SessionTurnCatalogEntry {
                    ordinal,
                    storage_turn_index,
                    turn_id: None,
                    preview: None,
                    preview_truncated: false,
                    capsule_preview: None,
                }
            };
            entries.push(entry);
        }

        let catalog = SessionTurnCatalog {
            schema_version: SESSION_TURN_CATALOG_SCHEMA_VERSION,
            session_id: session_id.to_string(),
            revision: Self::catalog_revision(session_id, &projected_indices),
            total_turn_count: entries.len(),
            complete,
            entries,
        };

        if can_persist && !loaded_turns.is_empty() && cached.as_ref() != Some(&catalog) {
            let path = self
                .session_layout(workspace_path)
                .turn_catalog_path(session_id);
            let _ = Self::write_json_atomic(&path, &catalog).await;
        }

        Ok(catalog)
    }

    async fn persist_turn_catalog_after_save(
        &self,
        workspace_path: &Path,
        turn: &DialogTurnData,
    ) -> OpenBitFunResult<()> {
        let cached = self
            .read_turn_catalog_cache(workspace_path, &turn.session_id)
            .await;
        let cached_by_index: BTreeMap<usize, SessionTurnCatalogEntry> = cached
            .as_ref()
            .map(|catalog| {
                catalog
                    .entries
                    .iter()
                    .cloned()
                    .map(|entry| (entry.storage_turn_index, entry))
                    .collect()
            })
            .unwrap_or_default();
        let paths = self
            .list_indexed_turn_paths(workspace_path, &turn.session_id)
            .await?;
        let physical_indices: Vec<usize> = paths
            .iter()
            .map(|(index, _)| *index)
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();

        let mut complete = true;
        let mut entries = Vec::with_capacity(physical_indices.len());
        for (ordinal, storage_turn_index) in physical_indices.iter().copied().enumerate() {
            let entry = if storage_turn_index == turn.turn_index {
                Self::turn_catalog_entry(turn, ordinal)
            } else if let Some(existing) = cached_by_index.get(&storage_turn_index) {
                let mut reused = existing.clone();
                reused.ordinal = ordinal;
                if reused.turn_id.is_none() {
                    complete = false;
                }
                reused
            } else {
                complete = false;
                SessionTurnCatalogEntry {
                    ordinal,
                    storage_turn_index,
                    turn_id: None,
                    preview: None,
                    preview_truncated: false,
                    capsule_preview: None,
                }
            };
            entries.push(entry);
        }

        let catalog = SessionTurnCatalog {
            schema_version: SESSION_TURN_CATALOG_SCHEMA_VERSION,
            session_id: turn.session_id.clone(),
            revision: Self::catalog_revision(&turn.session_id, &physical_indices),
            total_turn_count: entries.len(),
            complete,
            entries,
        };
        let path = self
            .session_layout(workspace_path)
            .turn_catalog_path(&turn.session_id);
        Self::write_json_atomic(&path, &catalog).await
    }

    pub(super) async fn save_dialog_turn(
        &self,
        workspace_path: &Path,
        turn: &DialogTurnData,
    ) -> OpenBitFunResult<()> {
        self.write_dialog_turn(workspace_path, turn, false).await
    }

    #[cfg(test)]
    pub(super) async fn save_external_view_checkpoint(
        &self,
        workspace_path: &Path,
        turn: &DialogTurnData,
    ) -> OpenBitFunResult<()> {
        self.write_dialog_turn(workspace_path, turn, true).await
    }

    async fn write_dialog_turn(
        &self,
        workspace_path: &Path,
        turn: &DialogTurnData,
        observer: bool,
    ) -> OpenBitFunResult<()> {
        Self::validate_session_id(&turn.session_id)?;
        let _session_write =
            self.lock_session_write_operation(workspace_path, &turn.session_id)?;
        self.ensure_runtime_for_write(workspace_path).await?;
        let lock = self.get_session_persistence_lock(workspace_path, &turn.session_id);
        let _guard = lock.lock().await;

        let mut metadata = self
            .load_session_metadata(workspace_path, &turn.session_id)
            .await?
            .ok_or_else(|| {
                OpenBitFunError::NotFound(format!("Session metadata not found: {}", turn.session_id))
            })?;
        if observer
            && turn.kind == DialogTurnKind::UserDialog
            && metadata
                .custom_metadata
                .as_ref()
                .and_then(|m| m.get("acpRuntimeFromTurn"))
                .and_then(|v| v.as_u64())
                .is_some_and(|first| turn.turn_index as u64 >= first)
        {
            return Ok(());
        }

        let layout = self.session_layout(workspace_path);
        layout
            .ensure_turns_dir(&turn.session_id)
            .await
            .map_err(|error| OpenBitFunError::io(error.to_string()))?;

        let turn_path = layout.turn_path(&turn.session_id, turn.turn_index);
        let previous_turn = match self
            .load_dialog_turn(workspace_path, &turn.session_id, turn.turn_index)
            .await
        {
            Ok(loaded) => loaded,
            Err(error) if turn_path.exists() => {
                // Refuse to overwrite an existing unreadable turn file so corrupted/locked
                // history is never silently destroyed by a new write at the same index.
                return Err(error);
            }
            Err(_) => None,
        };
        let previous_turn_load_failed = previous_turn.is_none() && turn_path.exists();

        if let Some(revert) = Self::read_json_optional::<AcpRevertMarker>(
            &self.session_revert_path(workspace_path, &turn.session_id),
        )
        .await?
        {
            if revert.schema_version != SESSION_REVERT_SCHEMA_VERSION {
                return Err(OpenBitFunError::Deserialization(format!(
                    "Unsupported Session revert schema version: session_id={}, version={}",
                    turn.session_id, revert.schema_version
                )));
            }
            if turn.turn_index >= revert.boundary_turn {
                return Err(OpenBitFunError::Validation(format!(
                    "Cannot persist a Turn over the staged Session suffix: session_id={}, turn_index={}, boundary_turn={}",
                    turn.session_id, turn.turn_index, revert.boundary_turn
                )));
            }
        }

        let file = StoredDialogTurnFile::new(turn.clone());
        Self::write_json_atomic(&layout.turn_path(&turn.session_id, turn.turn_index), &file)
            .await?;

        if let Err(error) = self
            .persist_turn_catalog_after_save(workspace_path, turn)
            .await
        {
            log::warn!(
                "Failed to refresh derived ACP turn catalog after turn save: session_id={} turn_index={} error={}",
                turn.session_id,
                turn.turn_index,
                error
            );
        }

        let last_active_at = turn.end_time.unwrap_or_else(Self::now_unix_ms);
        let workspace_path_text = workspace_path.to_string_lossy();
        if previous_turn_load_failed
            || !try_refresh_session_metadata_for_saved_turn(
                &mut metadata,
                workspace_path_text.as_ref(),
                previous_turn.as_ref(),
                turn,
                last_active_at,
            )
        {
            let turns = self
                .load_session_turns(workspace_path, &turn.session_id)
                .await?;
            refresh_session_metadata_from_turns(
                &mut metadata,
                workspace_path_text.as_ref(),
                &turns,
                last_active_at,
            );
        }

        self.session_metadata_store(workspace_path)
            .save_metadata(&metadata)
            .await
            .map_err(Self::metadata_store_error)?;
        Ok(())
    }
}

pub(super) struct AcpSessionPersistence {
    pub(super) manager: AcpSessionStore,
}

impl AcpSessionPersistence {
    pub(super) fn new(path_manager: Arc<PathManager>) -> OpenBitFunResult<Self> {
        Ok(Self {
            manager: AcpSessionStore::new(path_manager)?,
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn create_flow_session_record(
        &self,
        session_storage_path: &Path,
        workspace_id: &str,
        workspace_path: &str,
        client_id: &str,
        reserved_session_id: Option<&str>,
        session_name: Option<String>,
        profile_dir: Option<&str>,
        model_id: Option<&str>,
        reasoning_preset: Option<&str>,
        binding: AcpFlowSessionBinding,
    ) -> OpenBitFunResult<CreateAcpFlowSessionRecordResponse> {
        let session_id = reserved_session_id.map_or_else(
            || format!("acp_{client_id}_{}", uuid::Uuid::new_v4()),
            str::to_owned,
        );
        let agent_type = format!("acp:{}", client_id);
        let session_name = session_name
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(|| format!("{} ACP", client_id));

        let mut metadata = SessionMetadata::new(
            session_id.clone(),
            session_name.clone(),
            agent_type.clone(),
            "primary".to_string(),
        );
        metadata.workspace_id = Some(workspace_id.to_string());
        metadata.workspace_path = Some(workspace_path.to_string());
        metadata.project_workspace_id = binding.project_workspace_id;
        metadata.project_workspace_path = binding.project_workspace_path;
        metadata.execution_target = binding.execution_target;
        let mut custom = serde_json::Map::from_iter([
            ("kind".to_string(), json!("normal")),
            (
                CUSTOM_METADATA_PROVIDER_KEY.to_string(),
                json!(CUSTOM_METADATA_PROVIDER_VALUE),
            ),
            (CUSTOM_METADATA_CLIENT_ID_KEY.to_string(), json!(client_id)),
            (
                CUSTOM_METADATA_REMOTE_SESSION_ID_KEY.to_string(),
                Value::Null,
            ),
            (CUSTOM_METADATA_RESUME_STRATEGY_KEY.to_string(), Value::Null),
            (
                CUSTOM_METADATA_LAST_RESUME_ERROR_KEY.to_string(),
                Value::Null,
            ),
        ]);
        if let Some(dir) = profile_dir.map(str::trim).filter(|v| !v.is_empty()) {
            custom.insert(CUSTOM_METADATA_PROFILE_DIR_KEY.to_string(), json!(dir));
        }
        if let Some(model) = model_id.map(str::trim).filter(|v| !v.is_empty()) {
            custom.insert(
                CUSTOM_METADATA_DEFAULT_MODEL_ID_KEY.to_string(),
                json!(model),
            );
        }
        if let Some(preset) = reasoning_preset {
            custom.insert(CUSTOM_METADATA_DEFAULT_REASONING_PRESET_KEY.into(), json!(preset));
        }
        metadata.custom_metadata = Some(Value::Object(custom));

        if !self
            .manager
            .create_session_metadata_if_absent(session_storage_path, &metadata)
            .await?
        {
            return Err(OpenBitFunError::Validation(format!(
                "ACP flow session ID already exists: {}",
                session_id
            )));
        }

        Ok(CreateAcpFlowSessionRecordResponse {
            session_id,
            session_name,
            agent_type,
        })
    }

    pub(super) async fn delete_flow_session_record(
        &self,
        session_storage_path: &Path,
        openbitfun_session_id: &str,
    ) -> OpenBitFunResult<()> {
        self.manager
            .delete_session(session_storage_path, openbitfun_session_id)
            .await
    }

    pub(super) async fn prepare_dialog_turn(
        &self,
        path: &Path,
        session: &str,
        turn: &str,
        client: &str,
        input: &str,
        original_input: &str,
        user_metadata: Option<Value>,
    ) -> OpenBitFunResult<Option<(DialogTurnData, bool)>> {
        let record = self
            .manager
            .load_session_metadata(path, session)
            .await?
            .ok_or_else(|| {
                OpenBitFunError::NotFound(format!("ACP session record not found: {session}"))
            })?;
        let catalog = self
            .manager
            .load_session_turn_catalog(path, session, &[], record.turn_count)
            .await?;
        let first_owned = record
            .custom_metadata
            .as_ref()
            .and_then(|v| v.get("acpRuntimeFromTurn"))
            .and_then(Value::as_u64);
        let (index, existing) = self
            .free_turn_position(path, session, &catalog, turn)
            .await?;
        if existing {
            let previous = self
                .manager
                .load_dialog_turn(path, session, index)
                .await?
                .ok_or_else(|| {
                    OpenBitFunError::NotFound(format!("ACP turn record not found: {turn}"))
                })?;
            if previous.user_message.content != original_input {
                return Err(OpenBitFunError::validation(
                    "ACP turn id was already used with different input",
                ));
            }
            if first_owned.is_some_and(|first| index as u64 >= first)
                || previous.status != openbitfun_core::service::session::TurnStatus::InProgress
            {
                return Ok(None);
            }
        }
        let mut user_metadata = user_metadata;
        if input != original_input {
            let mut fields = match user_metadata.take() {
                Some(Value::Object(fields)) => fields,
                _ => serde_json::Map::new(),
            };
            fields.insert(super::transcript::PROMPT_TEXT_KEY.into(), input.into());
            user_metadata = Some(fields.into());
        }
        let data = super::transcript::start_turn(
            session,
            turn,
            index,
            client,
            original_input,
            user_metadata,
        );
        // A replay may append older turns. Accept the input durably now and
        // assign its final disk position after the agent restores the prefix.
        let pending = Self::has_history_gap(&record);
        let image_only = original_input.trim().is_empty()
            && data
                .user_message
                .metadata
                .as_ref()
                .and_then(|value| value.get("images"))
                .and_then(Value::as_array)
                .is_some_and(|images| !images.is_empty());
        if first_owned.is_none()
            || pending
            || (index == 0 && image_only && is_default_title(&record))
        {
            self.update_binding(path, session, true, |metadata| {
                if index == 0 && image_only && is_default_title(metadata) {
                    metadata.session_name = "[Image]".into();
                    clear_default_title(metadata, false);
                }
                let fields = custom_fields(metadata);
                fields.entry("acpRuntimeFromTurn").or_insert(json!(index));
                if pending {
                    fields.insert(PENDING_TURN_KEY.into(), serde_json::to_value(&data)?);
                    fields.insert("acpHistoryGap".into(), true.into());
                }
                Ok(())
            })
            .await?;
        }
        if !pending {
            self.manager.save_dialog_turn(path, &data).await?;
        }
        Ok(Some((data, pending)))
    }

    /// A crash after the turn write and before clearing the receipt reuses the same index.
    pub(super) async fn place_pending_turn(
        &self,
        path: &Path,
        data: &mut DialogTurnData,
    ) -> OpenBitFunResult<()> {
        let session = &data.session_id;
        let record = self
            .manager
            .load_session_metadata(path, session)
            .await?
            .ok_or_else(|| {
                OpenBitFunError::NotFound(format!("ACP session record not found: {session}"))
            })?;
        let catalog = self
            .manager
            .load_session_turn_catalog(path, session, &[], record.turn_count)
            .await?;
        data.turn_index = self
            .free_turn_position(path, session, &catalog, &data.turn_id)
            .await?
            .0;
        if data.status != openbitfun_core::service::session::TurnStatus::InProgress {
            data.finish_reason = Some(UNSENT_FINISH_REASON.into());
        }
        self.commit_dialog_turn(path, data).await?;
        self.update_binding(path, session, true, |metadata| {
            custom_fields(metadata).remove(PENDING_TURN_KEY);
            Ok(())
        })
        .await
    }

    /// The catalog is truncated to the metadata turn count, which can lag behind
    /// the turn files after an interrupted write. Place a new turn after every
    /// stored file so it never takes a position that holds a different turn, and
    /// recognize a file that already stores this same turn.
    pub(super) async fn free_turn_position(
        &self,
        path: &Path,
        session: &str,
        catalog: &SessionTurnCatalog,
        turn_id: &str,
    ) -> OpenBitFunResult<(usize, bool)> {
        let (next, existing) = turn_position(catalog, turn_id);
        if existing {
            return Ok((next, true));
        }
        // A derived catalog entry without a turn id is a placeholder for a file it
        // has not read yet, and the retried turn can be any of them. Read those
        // files once and fold them back into the catalog, so the next lookup is
        // served by the complete catalog.
        let mut found = None;
        let mut read = Vec::new();
        for entry in catalog
            .entries
            .iter()
            .filter(|entry| entry.turn_id.is_none())
        {
            if let Some(stored) = self
                .manager
                .load_dialog_turn(path, session, entry.storage_turn_index)
                .await?
            {
                if stored.turn_id == turn_id {
                    found = Some(entry.storage_turn_index);
                }
                read.push(stored);
            }
        }
        if !read.is_empty() {
            if let Err(error) = self
                .manager
                .load_session_turn_catalog(path, session, &read, catalog.entries.len())
                .await
            {
                log::warn!(
                    "Failed to refresh the derived ACP turn catalog: session_id={session} error={error}"
                );
            }
        }
        if let Some(index) = found {
            return Ok((index, true));
        }
        let Some(stored_max) = self.manager.max_stored_turn_index(path, session).await? else {
            return Ok((next, false));
        };
        // Normally the catalog already covers every file and this range is empty.
        for index in next..=stored_max {
            if let Some(stored) = self.manager.load_dialog_turn(path, session, index).await? {
                if stored.turn_id == turn_id {
                    return Ok((index, true));
                }
            }
        }
        Ok((next.max(stored_max + 1), false))
    }

    /// First position after every stored turn file, at or after `from`.
    pub(super) async fn next_free_index(
        &self,
        path: &Path,
        session: &str,
        from: usize,
    ) -> OpenBitFunResult<usize> {
        Ok(self
            .manager
            .max_stored_turn_index(path, session)
            .await?
            .map_or(from, |stored_max| from.max(stored_max + 1)))
    }

    pub(super) async fn commit_dialog_turn(
        &self,
        path: &Path,
        data: &openbitfun_core::service::session::DialogTurnData,
    ) -> OpenBitFunResult<()> {
        if matches!(
            data.finish_reason.as_deref(),
            Some("acp_outcome_unknown" | "interrupted_by_restart")
        ) {
            self.update_binding(path, &data.session_id, true, |metadata| {
                custom_fields(metadata).insert("acpHistoryGap".into(), Value::Bool(true));
                Ok(())
            })
            .await?;
        }
        self.manager.save_dialog_turn(path, data).await
    }

    pub(super) fn has_history_gap(record: &SessionMetadata) -> bool {
        let custom = record.custom_metadata.as_ref().unwrap_or(&Value::Null);
        custom["acpHistoryGap"] == true
            || (record.turn_count == 0
                && (record.message_count > 0 || record.last_turn.is_some())
                && read_remote_binding(custom).0.is_some())
    }

    pub(super) async fn history_repaired(
        &self,
        path: &Path,
        session: &str,
    ) -> OpenBitFunResult<()> {
        self.update_binding(path, session, false, |metadata| {
            let fields = custom_fields(metadata);
            fields.remove("acpHistoryGap");
            fields.remove(REPAIR_ATTEMPT_KEY);
            Ok(())
        })
        .await
    }

    /// A replay that could not repair the gap would fail the same way again while
    /// the local history and the agent session stay the same. Remember the local
    /// state it was tried against so only a change retries the full replay.
    pub(super) fn repair_already_attempted(record: &SessionMetadata) -> bool {
        record
            .custom_metadata
            .as_ref()
            .and_then(|custom| custom.get(REPAIR_ATTEMPT_KEY))
            .and_then(Value::as_str)
            .is_some_and(|attempted| attempted == repair_fingerprint(record))
    }

    pub(super) async fn record_repair_attempt(
        &self,
        path: &Path,
        session: &str,
    ) -> OpenBitFunResult<()> {
        self.update_binding(path, session, false, |metadata| {
            let fingerprint = repair_fingerprint(metadata);
            custom_fields(metadata).insert(REPAIR_ATTEMPT_KEY.into(), fingerprint.into());
            Ok(())
        })
        .await
    }

    pub(super) async fn saved_options(
        &self,
        path: &Path,
        session: &str,
    ) -> OpenBitFunResult<super::AcpSessionOptions> {
        let metadata = self.manager.load_session_metadata(path, session).await?;
        let mut options = super::AcpSessionOptions::before_first_snapshot();
        if let Some(record) = metadata {
            if let Some(saved) = record
                .custom_metadata
                .as_ref()
                .and_then(|v| v.get("acpSessionOptions"))
            {
                options = serde_json::from_value(saved.clone())
                    .map_err(|error| OpenBitFunError::Deserialization(error.to_string()))?;
            }
            options.selection_unconfirmed = record.custom_metadata.as_ref()
                .and_then(|custom| custom.get(SELECTION_UNCONFIRMED))
                .and_then(Value::as_bool).unwrap_or(false);
            if options.current_model_id.is_none()
                && !record.model_name.is_empty()
                && record.model_name != "primary"
            {
                options.current_model_id = Some(record.model_name);
            }
        }
        Ok(options)
    }

    pub(super) async fn begin_selection(&self, path: &Path, session: &str) -> OpenBitFunResult<()> {
        self.update_binding(path, session, true, |metadata| {
            custom_fields(metadata).insert(SELECTION_UNCONFIRMED.into(), Value::Bool(true));
            Ok(())
        }).await
    }

    pub(super) async fn save_options(
        &self,
        path: &Path,
        session: &str,
        options: &super::AcpSessionOptions,
    ) -> OpenBitFunResult<()> {
        self.store_options(path, session, options, false).await
    }

    pub(super) async fn store_options(
        &self,
        path: &Path,
        session: &str,
        options: &super::AcpSessionOptions,
        confirmed_write: bool,
    ) -> OpenBitFunResult<()> {
        let snapshot = serde_json::to_value(options)
            .map_err(|err| OpenBitFunError::service(err.to_string()))?;
        self.update_binding(path, session, confirmed_write, |metadata| {
            let fields = custom_fields(metadata);
            if confirmed_write {
                fields.remove(SELECTION_UNCONFIRMED);
            } else if fields.get(SELECTION_UNCONFIRMED) == Some(&Value::Bool(true)) {
                // An observation is not the receipt for an outstanding selection.
                return Ok(());
            }
            if let Some(model_id) = &options.current_model_id {
                metadata.model_name.clone_from(model_id);
            }
            custom_fields(metadata).insert("acpSessionOptions".into(), snapshot);
            Ok(())
        })
        .await
    }

    #[cfg(test)]
    pub(super) async fn remote_session_binding(
        &self,
        session_storage_path: &Path,
        openbitfun_session_id: &str,
    ) -> OpenBitFunResult<(Option<String>, bool)> {
        let Some(metadata) = self
            .manager
            .load_session_metadata(session_storage_path, openbitfun_session_id)
            .await?
        else {
            return Ok((None, false));
        };

        Ok(read_remote_binding(
            metadata.custom_metadata.as_ref().unwrap_or(&Value::Null),
        ))
    }

    pub(super) async fn require_restore(
        &self,
        session_storage_path: &Path,
        openbitfun_session_id: &str,
        remote_session_id: &str,
    ) -> OpenBitFunResult<()> {
        self.update_binding(
            session_storage_path,
            openbitfun_session_id,
            true,
            |metadata| {
                let custom = custom_fields(metadata);
                write_remote_binding(custom, remote_session_id, true);
                metadata.touch();
                Ok(())
            },
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn update_remote_session_state(
        &self,
        session_storage_path: &Path,
        openbitfun_session_id: &str,
        remote_session_id: &str,
        resume_strategy: &str,
        last_resume_error: Option<String>,
        antigravity_account_id: Option<&str>,
        seed_history_context_pending: Option<bool>,
        require_record: bool,
    ) -> OpenBitFunResult<()> {
        self.update_binding(
            session_storage_path,
            openbitfun_session_id,
            require_record,
            |metadata| {
                let custom = custom_fields(metadata);
                custom.insert(
                    CUSTOM_METADATA_PROVIDER_KEY.into(),
                    json!(CUSTOM_METADATA_PROVIDER_VALUE),
                );
                write_remote_binding(custom, remote_session_id, false);
                custom.insert(
                    CUSTOM_METADATA_RESUME_STRATEGY_KEY.into(),
                    json!(resume_strategy),
                );
                custom.insert(
                    CUSTOM_METADATA_LAST_RESUME_ERROR_KEY.into(),
                    last_resume_error.map(Value::String).unwrap_or(Value::Null),
                );
                if let Some(account_id) = antigravity_account_id
                    .map(str::trim)
                    .filter(|id| !id.is_empty())
                {
                    custom.insert(
                        CUSTOM_METADATA_ANTIGRAVITY_ACCOUNT_ID_KEY.into(),
                        json!(account_id),
                    );
                }
                if let Some(pending) = seed_history_context_pending {
                    if pending {
                        custom.insert(
                            CUSTOM_METADATA_SEED_HISTORY_CONTEXT_PENDING_KEY.into(),
                            json!(true),
                        );
                    } else {
                        custom.remove(CUSTOM_METADATA_SEED_HISTORY_CONTEXT_PENDING_KEY);
                    }
                }
                metadata.touch();
                Ok(())
            },
        )
        .await
    }

    pub(super) async fn build_pending_history_seed_context(
        &self,
        session_storage_path: &Path,
        openbitfun_session_id: &str,
    ) -> OpenBitFunResult<Option<String>> {
        let Some(record) = self
            .manager
            .load_session_metadata(session_storage_path, openbitfun_session_id)
            .await?
        else {
            return Ok(None);
        };
        if !record
            .custom_metadata
            .as_ref()
            .is_some_and(read_seed_history_context_pending)
        {
            return Ok(None);
        }
        let turns = self
            .manager
            .load_session_turns(session_storage_path, openbitfun_session_id)
            .await?;
        Ok(format_seeded_history_context(&turns))
    }

    pub(super) async fn mark_seed_history_context_pending(
        &self,
        session_storage_path: &Path,
        openbitfun_session_id: &str,
    ) -> OpenBitFunResult<()> {
        self.update_binding(session_storage_path, openbitfun_session_id, false, |metadata| {
            custom_fields(metadata).insert(
                CUSTOM_METADATA_SEED_HISTORY_CONTEXT_PENDING_KEY.into(),
                json!(true),
            );
            Ok(())
        })
        .await
    }

    pub(super) async fn clear_seed_history_context_pending(
        &self,
        session_storage_path: &Path,
        openbitfun_session_id: &str,
    ) -> OpenBitFunResult<()> {
        self.update_binding(session_storage_path, openbitfun_session_id, false, |metadata| {
            if let Some(Value::Object(fields)) = metadata.custom_metadata.as_mut() {
                fields.remove(CUSTOM_METADATA_SEED_HISTORY_CONTEXT_PENDING_KEY);
            }
            Ok(())
        })
        .await
    }

    /// Rebind a persisted Antigravity ACP session to a newly selected account.
    /// Clears the old account's remote session ID and recovery markers, preserves
    /// the selected model and thinking level, and marks history seeding pending
    /// when prior turns exist so the new account continues seamlessly.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn prepare_account_rebind(
        &self,
        session_storage_path: &Path,
        openbitfun_session_id: &str,
        target_account_id: &str,
        preserved_model_id: Option<&str>,
        preserved_reasoning_preset: Option<&str>,
        seed_history_context_pending: bool,
    ) -> OpenBitFunResult<()> {
        self.update_binding(
            session_storage_path,
            openbitfun_session_id,
            false,
            |metadata| {
                let custom = custom_fields(metadata);
                custom.insert(
                    CUSTOM_METADATA_ANTIGRAVITY_ACCOUNT_ID_KEY.into(),
                    json!(target_account_id),
                );
                custom.insert(CUSTOM_METADATA_REMOTE_SESSION_ID_KEY.into(), Value::Null);
                custom.remove(RESTORE_REQUIRED_KEY);
                custom.remove("acpHistoryGap");
                custom.remove(REPAIR_ATTEMPT_KEY);
                custom.insert(CUSTOM_METADATA_LAST_RESUME_ERROR_KEY.into(), Value::Null);
                if let Some(model_id) = preserved_model_id
                    .map(str::trim)
                    .filter(|value| !value.is_empty())
                {
                    custom.insert(
                        CUSTOM_METADATA_DEFAULT_MODEL_ID_KEY.into(),
                        json!(model_id),
                    );
                }
                if let Some(preset) = preserved_reasoning_preset
                    .map(str::trim)
                    .filter(|value| !value.is_empty())
                {
                    custom.insert(
                        CUSTOM_METADATA_DEFAULT_REASONING_PRESET_KEY.into(),
                        json!(preset),
                    );
                }
                if seed_history_context_pending {
                    custom.insert(
                        CUSTOM_METADATA_SEED_HISTORY_CONTEXT_PENDING_KEY.into(),
                        json!(true),
                    );
                }
                metadata.touch();
                Ok(())
            },
        )
        .await
    }

    pub(super) async fn update_fallback_launch_selection(
        &self,
        session_storage_path: &Path,
        openbitfun_session_id: &str,
        fallback_model_id: Option<&str>,
        clear_reasoning_preset: bool,
    ) -> OpenBitFunResult<()> {
        let model_id = fallback_model_id
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(ToOwned::to_owned);
        if model_id.is_none() && !clear_reasoning_preset {
            return Ok(());
        }
        self.update_binding(
            session_storage_path,
            openbitfun_session_id,
            false,
            |metadata| {
                if let Some(model) = &model_id {
                    metadata.model_name.clone_from(model);
                }
                let custom = custom_fields(metadata);
                if let Some(model) = &model_id {
                    custom.insert(CUSTOM_METADATA_DEFAULT_MODEL_ID_KEY.into(), json!(model));
                }
                if clear_reasoning_preset {
                    custom.remove(CUSTOM_METADATA_DEFAULT_REASONING_PRESET_KEY);
                    custom.remove("acpThoughtLevel");
                }
                metadata.touch();
                Ok(())
            },
        )
        .await
    }

    async fn update_binding(
        &self,
        session_storage_path: &Path,
        openbitfun_session_id: &str,
        require_record: bool,
        update: impl FnOnce(&mut SessionMetadata) -> OpenBitFunResult<()>,
    ) -> OpenBitFunResult<()> {
        let updated = self
            .manager
            .update_session_metadata_if_present(session_storage_path, openbitfun_session_id, update)
            .await?;
        if require_record && !updated {
            return Err(OpenBitFunError::NotFound(format!(
                "ACP session record not found: {openbitfun_session_id}"
            )));
        }
        Ok(())
    }
}

fn repair_fingerprint(record: &SessionMetadata) -> String {
    let custom = record.custom_metadata.as_ref().unwrap_or(&Value::Null);
    format!(
        "{}|{}|{}|{}",
        read_remote_binding(custom).0.unwrap_or_default(),
        record.turn_count,
        record
            .last_turn
            .as_ref()
            .map_or("", |turn| turn.turn_id.as_str()),
        custom
            .get(PENDING_TURN_KEY)
            .and_then(|pending| pending.get("turnId"))
            .and_then(Value::as_str)
            .unwrap_or_default(),
    )
}

fn custom_fields(metadata: &mut SessionMetadata) -> &mut serde_json::Map<String, Value> {
    let custom = metadata.custom_metadata.get_or_insert(Value::Null);
    if let Value::Object(fields) = custom {
        return fields;
    }
    let mut fields = serde_json::Map::new();
    if !custom.is_null() {
        fields.insert("acpLegacyCustomMetadata".into(), custom.take());
    }
    *custom = Value::Object(fields);
    custom.as_object_mut().expect("initialized an object")
}

fn turn_position(catalog: &SessionTurnCatalog, turn_id: &str) -> (usize, bool) {
    match catalog
        .entries
        .iter()
        .find(|entry| entry.turn_id.as_deref() == Some(turn_id))
    {
        Some(entry) => (entry.storage_turn_index, true),
        None => (
            catalog
                .entries
                .last()
                .map_or(0, |entry| entry.storage_turn_index + 1),
            false,
        ),
    }
}

pub(super) fn read_remote_binding(custom: &Value) -> (Option<String>, bool) {
    let id = custom
        .get(CUSTOM_METADATA_REMOTE_SESSION_ID_KEY)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(ToString::to_string);
    (id, custom[RESTORE_REQUIRED_KEY] == true)
}

fn write_remote_binding(
    fields: &mut serde_json::Map<String, Value>,
    remote_id: &str,
    require_restore: bool,
) {
    fields.insert(
        CUSTOM_METADATA_REMOTE_SESSION_ID_KEY.into(),
        json!(remote_id),
    );
    if require_restore {
        fields.insert(RESTORE_REQUIRED_KEY.into(), json!(true));
    } else {
        fields.remove(RESTORE_REQUIRED_KEY);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(windows)]
    #[tokio::test]
    async fn turn_replace_conflict_preserves_the_saved_turn() -> OpenBitFunResult<()> {
        use std::os::windows::fs::OpenOptionsExt;
        let root = tempfile::tempdir()?;
        let store = AcpSessionStore::new(Arc::new(PathManager::with_user_root_for_tests(
            root.path().join("user"),
        )))?;
        let meta = SessionMetadata::new(
            "chat".into(),
            "chat".into(),
            "acp:test".into(),
            "primary".into(),
        );
        store
            .create_session_metadata_if_absent(root.path(), &meta)
            .await?;
        let mut turn =
            crate::client::transcript::start_turn("chat", "t1", 0, "test", "original", None);
        store.save_dialog_turn(root.path(), &turn).await?;
        let path = store.session_layout(root.path()).turn_path("chat", 0);
        let before = std::fs::read(&path)?;
        let _reader = std::fs::OpenOptions::new()
            .read(true)
            .share_mode(3)
            .open(&path)?;
        turn.user_message.content = "new".into();
        store
            .save_dialog_turn(root.path(), &turn)
            .await
            .expect_err("must not overwrite in place");
        assert_eq!(std::fs::read(&path)?, before);
        Ok(())
    }

    #[test]
    fn a_repair_marker_only_holds_for_the_local_state_it_was_recorded_against() {
        let mut saved =
            SessionMetadata::new("s".into(), "chat".into(), "acp:x".into(), "primary".into());
        saved.custom_metadata =
            Some(json!({"acpRemoteSessionId": "remote", "acpHistoryGap": true}));
        assert!(!AcpSessionPersistence::repair_already_attempted(&saved));
        saved.custom_metadata.as_mut().unwrap()[REPAIR_ATTEMPT_KEY] = json!(3);
        assert!(!AcpSessionPersistence::repair_already_attempted(&saved));
        let marker = repair_fingerprint(&saved);
        saved.custom_metadata.as_mut().unwrap()[REPAIR_ATTEMPT_KEY] = json!(marker);
        assert!(AcpSessionPersistence::repair_already_attempted(&saved));
        saved.turn_count += 1;
        assert!(!AcpSessionPersistence::repair_already_attempted(&saved));
        saved.turn_count -= 1;
        saved.custom_metadata.as_mut().unwrap()["acpRemoteSessionId"] = json!("another");
        assert!(!AcpSessionPersistence::repair_already_attempted(&saved));
        saved.custom_metadata.as_mut().unwrap()["acpRemoteSessionId"] = json!("remote");
        saved.custom_metadata.as_mut().unwrap()[PENDING_TURN_KEY] = json!({"turnId": "pending"});
        assert!(!AcpSessionPersistence::repair_already_attempted(&saved));
    }

    #[test]
    fn reads_thought_level_from_session_options_or_default_preset() {
        let from_options = json!({
            "acpSessionOptions": {
                "configOptions": [
                    { "id": "effort-ID", "name":"Effort", "category": "thought_level", "type": "select", "currentValue": "ExactCase", "options": [{"value":"ExactCase","name":"High"}] }
                ]
            },
            "acpDefaultReasoningPreset": "medium"
        });
        assert_eq!(
            read_thought_level_from_custom_metadata(&from_options).as_deref(),
            Some("ExactCase")
        );
        let mut unsupported = from_options.clone();
        unsupported["acpSessionOptions"]["configOptions"][0]["currentValue"] = json!("exactcase");
        assert_eq!(read_thought_level_from_custom_metadata(&unsupported), None);
        unsupported["acpSessionOptions"]["configOptions"] = json!([]);
        assert_eq!(read_thought_level_from_custom_metadata(&unsupported), None);
        let fallback = json!({
            "acpDefaultReasoningPreset": "low"
        });
        assert_eq!(
            read_thought_level_from_custom_metadata(&fallback).as_deref(),
            Some("low")
        );
    }

    #[test]
    fn seeded_history_skips_in_progress_turns_and_summarizes_failed_tool_turns() {
        use openbitfun_core::service::session::{
            ModelRoundData, ToolCallData, ToolItemData, TurnStatus, UserMessageData,
        };

        let mut failed_turn = DialogTurnData::new(
            "t1".into(),
            0,
            "s1".into(),
            UserMessageData {
                id: "u1".into(),
                content: "Why doesn't antigravity show diffs?".into(),
                timestamp: 1,
                metadata: None,
            },
        );
        failed_turn.status = TurnStatus::Error;
        failed_turn.error = Some("Individual quota reached.".into());
        failed_turn.model_rounds.push(ModelRoundData {
            id: "r1".into(),
            turn_id: "t1".into(),
            round_index: 0,
            round_group_id: None,
            timestamp: 1,
            start_time: 1,
            end_time: None,
            duration_ms: None,
            text_items: Vec::new(),
            tool_items: vec![ToolItemData {
                id: "tc1".into(),
                tool_name: "read_file".into(),
                tool_call: ToolCallData {
                    id: "tc1".into(),
                    input: Value::Null,
                },
                tool_result: None,
                ai_intent: None,
                start_time: 1,
                end_time: None,
                duration_ms: None,
                queue_wait_ms: None,
                preflight_ms: None,
                confirmation_wait_ms: None,
                execution_ms: None,
                order_index: Some(0),
                is_subagent_item: None,
                parent_task_tool_id: None,
                subagent_session_id: None,
                subagent_dialog_turn_id: None,
                attempt_id: None,
                attempt_index: None,
                subagent_model_id: None,
                subagent_model_display_name: None,
                status: None,
                interruption_reason: None,
            }],
            thinking_items: Vec::new(),
            provider_id: None,
            model_config_id: None,
            effective_model_name: None,
            routing: None,
            first_chunk_ms: None,
            first_visible_output_ms: None,
            stream_duration_ms: None,
            ttft_ms: None,
            attempt_count: None,
            attempt_diagnostics: Vec::new(),
            failure_category: None,
            token_details: None,
            status: "failed".into(),
        });

        let in_progress_turn = DialogTurnData::new(
            "t2".into(),
            1,
            "s1".into(),
            UserMessageData {
                id: "u2".into(),
                content: "继续".into(),
                timestamp: 2,
                metadata: None,
            },
        );

        let seeded = format_seeded_history_context(&[failed_turn, in_progress_turn])
            .expect("should format prior failed turn");
        assert!(seeded.contains("Why doesn't antigravity show diffs?"));
        assert!(seeded.contains("ran 1 tool call(s) (read_file)"));
        assert!(seeded.contains("Individual quota reached."));
        assert!(!seeded.contains("继续"));
    }
}
