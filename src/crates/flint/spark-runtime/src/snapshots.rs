//! Source micro-version snapshots for a Spark.
//!
//! Snapshots cover source files only. `spark.db`, credentials, caches, and
//! user-data directories are excluded so rollback can never resurrect or
//! overwrite personal data. Content-addressed blobs deduplicate revisions; the
//! index stores at most 50 versions. Rollback first captures a safety snapshot
//! of the current source, then restores the target and removes files that did
//! not exist in it.

use super::types::{is_safe_spark_relative_path, is_user_data_path, validate_spark_id};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

pub const SNAPSHOT_SCHEMA_VERSION: u32 = 1;
pub const MAX_SNAPSHOT_VERSIONS: usize = 50;

#[derive(Debug, Clone)]
pub struct SparkSnapshotLimits {
    pub max_files: usize,
    pub max_file_bytes: u64,
    pub max_total_bytes: u64,
}

impl Default for SparkSnapshotLimits {
    fn default() -> Self {
        Self {
            max_files: 2048,
            max_file_bytes: 8 * 1024 * 1024,
            max_total_bytes: 32 * 1024 * 1024,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SparkSnapshotFile {
    pub path: String,
    pub sha256: String,
    pub bytes: u64,
    pub mode: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SparkSnapshotVersion {
    pub version_id: String,
    pub spark_id: String,
    pub revision: u32,
    pub reason: String,
    pub content_hash: String,
    pub created_at_ms: u64,
    pub files: Vec<SparkSnapshotFile>,
    #[serde(default)]
    pub omitted: Vec<String>,
    pub total_bytes: u64,
}

impl SparkSnapshotVersion {
    pub fn summary(&self) -> SparkSnapshotSummary {
        SparkSnapshotSummary {
            version_id: self.version_id.clone(),
            spark_id: self.spark_id.clone(),
            revision: self.revision,
            reason: self.reason.clone(),
            content_hash: self.content_hash.clone(),
            created_at_ms: self.created_at_ms,
            file_count: self.files.len(),
            total_bytes: self.total_bytes,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SparkSnapshotSummary {
    pub version_id: String,
    pub spark_id: String,
    pub revision: u32,
    pub reason: String,
    pub content_hash: String,
    pub created_at_ms: u64,
    pub file_count: usize,
    pub total_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SparkSnapshotIndex {
    pub schema_version: u32,
    pub spark_id: String,
    #[serde(default)]
    pub versions: Vec<SparkSnapshotVersion>,
}

impl SparkSnapshotIndex {
    fn empty(spark_id: &str) -> Self {
        Self {
            schema_version: SNAPSHOT_SCHEMA_VERSION,
            spark_id: spark_id.to_string(),
            versions: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SparkRollbackResult {
    pub spark_id: String,
    pub target_version_id: String,
    pub safety_version_id: String,
    pub restored_files: Vec<String>,
    pub removed_files: Vec<String>,
}

#[derive(Debug, thiserror::Error)]
pub enum SparkSnapshotError {
    #[error("invalid spark id: {0}")]
    InvalidSparkId(String),

    #[error("spark snapshot io failed for {path}: {source}")]
    Io {
        path: String,
        #[source]
        source: std::io::Error,
    },

    #[error("spark snapshot json failed: {0}")]
    Json(#[from] serde_json::Error),

    #[error("spark snapshot version {version_id} was not found")]
    NotFound { version_id: String },

    #[error("spark source path is unsafe: {0}")]
    InvalidPath(String),

    #[error("spark snapshot is corrupt at {path}: {reason}")]
    Corrupt { path: String, reason: String },

    #[error("spark snapshot schema {found} is newer than {supported}")]
    UnsupportedSchema { found: u32, supported: u32 },

    #[error("spark source exceeds the {limit}-byte snapshot limit")]
    SizeLimit { limit: u64 },

    #[error("spark source exceeds the {limit}-file snapshot limit")]
    TooManyFiles { limit: usize },

    #[error("spark snapshot lock is poisoned")]
    LockPoisoned,
}

pub struct SparkSnapshotStore {
    root: PathBuf,
    limits: SparkSnapshotLimits,
    lock: Mutex<()>,
}

impl SparkSnapshotStore {
    pub fn new(sparks_dir: PathBuf) -> Self {
        Self::with_limits(sparks_dir, SparkSnapshotLimits::default())
    }

    pub fn with_limits(sparks_dir: PathBuf, limits: SparkSnapshotLimits) -> Self {
        Self {
            root: sparks_dir,
            limits,
            lock: Mutex::new(()),
        }
    }

    pub fn list(&self, spark_id: &str) -> Result<Vec<SparkSnapshotSummary>, SparkSnapshotError> {
        let _guard = self
            .lock
            .lock()
            .map_err(|_| SparkSnapshotError::LockPoisoned)?;
        let index = self.read_index(spark_id)?;
        Ok(index
            .versions
            .iter()
            .rev()
            .map(SparkSnapshotVersion::summary)
            .collect())
    }

    pub fn latest(
        &self,
        spark_id: &str,
    ) -> Result<Option<SparkSnapshotVersion>, SparkSnapshotError> {
        let _guard = self
            .lock
            .lock()
            .map_err(|_| SparkSnapshotError::LockPoisoned)?;
        Ok(self.read_index(spark_id)?.versions.last().cloned())
    }

    pub fn capture(
        &self,
        spark_id: &str,
        source_dir: &Path,
        reason: &str,
    ) -> Result<SparkSnapshotVersion, SparkSnapshotError> {
        if !validate_spark_id(spark_id) {
            return Err(SparkSnapshotError::InvalidSparkId(spark_id.to_string()));
        }
        let source_dir = self.spark_source_dir(spark_id, source_dir)?;
        let _guard = self
            .lock
            .lock()
            .map_err(|_| SparkSnapshotError::LockPoisoned)?;
        let mut omitted = Vec::new();
        let collected = collect_source(&source_dir, &source_dir, &self.limits, &mut omitted)?;

        let mut index = self.read_index(spark_id)?;
        validate_snapshot_names(collected.iter().map(|file| file.path.as_str()))?;
        let content_hash = content_hash(&collected);
        let revision = index
            .versions
            .last()
            .map(|version| version.revision.saturating_add(1))
            .unwrap_or(1);
        let version_id = format!("v{revision:04}-{}", &content_hash[..8]);
        let spark_dir = self.spark_dir(spark_id)?;
        let (blobs_dir, _) = inspect_snapshot_entry(&spark_dir, "snapshot-blobs")?;
        ensure_real_directory(&blobs_dir)?;
        for file in &collected {
            let (blob_path, meta) = inspect_snapshot_entry(&blobs_dir, &file.sha256)?;
            if let Some(meta) = meta {
                if !meta.is_file() {
                    return Err(SparkSnapshotError::InvalidPath(blob_path.display().to_string()));
                }
                continue;
            }
            write_snapshot_bytes(&blob_path, &file.bytes)?;
        }
        if let Some(latest) = index.versions.last() {
            if latest.content_hash == content_hash {
                return Ok(latest.clone());
            }
        }
        let total_bytes = collected.iter().map(|file| file.bytes.len() as u64).sum();
        let version = SparkSnapshotVersion {
            version_id,
            spark_id: spark_id.to_string(),
            revision,
            reason: reason.to_string(),
            content_hash,
            created_at_ms: super::types::now_ms(),
            files: collected
                .into_iter()
                .map(|file| SparkSnapshotFile {
                    path: file.path,
                    sha256: file.sha256,
                    bytes: file.bytes.len() as u64,
                    mode: file.mode,
                })
                .collect(),
            omitted,
            total_bytes,
        };
        index.versions.push(version.clone());
        if index.versions.len() > MAX_SNAPSHOT_VERSIONS {
            let excess = index.versions.len() - MAX_SNAPSHOT_VERSIONS;
            index.versions.drain(0..excess);
        }
        self.write_index(&index)?;
        Ok(version)
    }

    pub fn rollback(
        &self,
        spark_id: &str,
        version_id: &str,
        source_dir: &Path,
    ) -> Result<SparkRollbackResult, SparkSnapshotError> {
        if !validate_spark_id(spark_id) {
            return Err(SparkSnapshotError::InvalidSparkId(spark_id.to_string()));
        }
        let source_dir = self.spark_source_dir(spark_id, source_dir)?;
        let target = {
            let _guard = self
                .lock
                .lock()
                .map_err(|_| SparkSnapshotError::LockPoisoned)?;
            let index = self.read_index(spark_id)?;
            index
                .versions
                .iter()
                .find(|version| version.version_id == version_id)
                .cloned()
                .ok_or_else(|| SparkSnapshotError::NotFound {
                    version_id: version_id.to_string(),
                })?
        };
        // Capture before taking the index lock; `capture` owns the lock. The
        // target is cloned first because the safety capture may evict the
        // oldest entry when the history cap is full; that clone and its blobs
        // remain complete, so the restore can still proceed.
        let safety = self.capture(spark_id, &source_dir, "pre-rollback")?;

        let _guard = self
            .lock
            .lock()
            .map_err(|_| SparkSnapshotError::LockPoisoned)?;
        let mut omitted = Vec::new();
        let current = collect_source(&source_dir, &source_dir, &self.limits, &mut omitted)?;
        if target.files.len() > self.limits.max_files {
            return Err(SparkSnapshotError::TooManyFiles {
                limit: self.limits.max_files,
            });
        }
        let target_bytes = target.files.iter().try_fold(0u64, |total, file| {
            total
                .checked_add(file.bytes)
                .ok_or(SparkSnapshotError::SizeLimit {
                    limit: self.limits.max_total_bytes,
                })
        })?;
        if target_bytes > self.limits.max_total_bytes {
            return Err(SparkSnapshotError::SizeLimit {
                limit: self.limits.max_total_bytes,
            });
        }
        let (blobs_dir, _) = inspect_snapshot_entry(&self.spark_dir(spark_id)?, "snapshot-blobs")?;
        require_real_directory(&blobs_dir)?;

        // Verify every target blob before deleting anything. A missing or
        // corrupt blob must not leave a partially removed workspace.
        let mut payloads = Vec::with_capacity(target.files.len());
        for file in &target.files {
            if excluded_source_path(&file.path) {
                return Err(SparkSnapshotError::InvalidPath(format!(
                    "snapshot cannot restore user data: {}",
                    file.path
                )));
            }
            if file.mode & 0o170000 != 0o100000 {
                return Err(SparkSnapshotError::InvalidPath(format!(
                    "snapshot file mode is not a regular file: {}",
                    file.path
                )));
            }
            if file.sha256.len() != 64
                || !file
                    .sha256
                    .chars()
                    .all(|character| character.is_ascii_hexdigit())
            {
                return Err(SparkSnapshotError::Corrupt {
                    path: file.path.clone(),
                    reason: "snapshot blob digest is not a SHA-256 hex string".to_string(),
                });
            }
            let (blob_path, meta) = inspect_snapshot_entry(&blobs_dir, &file.sha256)?;
            let blob_metadata = meta.filter(|m| m.is_file()).ok_or_else(|| SparkSnapshotError::Corrupt {
                path: blob_path.display().to_string(),
                reason: "snapshot blob is not a regular file".to_string(),
            })?;
            if blob_metadata.len() != file.bytes || blob_metadata.len() > self.limits.max_file_bytes
            {
                return Err(SparkSnapshotError::Corrupt {
                    path: blob_path.display().to_string(),
                    reason: "blob size does not match the snapshot record".to_string(),
                });
            }
            let bytes = fs::read(&blob_path).map_err(|source| SparkSnapshotError::Io {
                path: blob_path.display().to_string(),
                source,
            })?;
            if bytes.len() as u64 != file.bytes || sha256_hex(&bytes) != file.sha256 {
                return Err(SparkSnapshotError::Corrupt {
                    path: blob_path.display().to_string(),
                    reason: "blob content does not match its digest".to_string(),
                });
            }
            payloads.push((file.path.clone(), bytes, file.mode));
        }

        let omitted_in_target: std::collections::HashSet<&str> =
            target.omitted.iter().map(String::as_str).collect();
        let (restored_files, removed_files) = restore_snapshot_files(
            &source_dir,
            current
                .into_iter()
                .map(|file| file.path)
                .filter(|path| !omitted_in_target.contains(path.as_str())),
            payloads,
            excluded_source_path,
        )?;

        Ok(SparkRollbackResult {
            spark_id: spark_id.to_string(),
            target_version_id: target.version_id,
            safety_version_id: safety.version_id,
            restored_files,
            removed_files,
        })
    }

    fn spark_dir(&self, spark_id: &str) -> Result<PathBuf, SparkSnapshotError> {
        if !validate_spark_id(spark_id) {
            return Err(SparkSnapshotError::InvalidSparkId(spark_id.to_string()));
        }
        let (root, _) = inspect_snapshot_path(&self.root)?;
        let expected = root.join(spark_id);
        let (path, meta) = inspect_snapshot_path(&expected)?;
        if path != expected || meta.is_some_and(|m| !m.is_dir()) {
            return Err(SparkSnapshotError::InvalidPath(expected.display().to_string()));
        }
        Ok(path)
    }

    fn spark_source_dir(
        &self,
        spark_id: &str,
        source_dir: &Path,
    ) -> Result<PathBuf, SparkSnapshotError> {
        let spark_dir = self.spark_dir(spark_id)?;
        let (source, meta) = inspect_snapshot_path(source_dir)?;
        if source != spark_dir || !meta.is_some_and(|m| m.is_dir()) {
            return Err(SparkSnapshotError::InvalidPath(source_dir.display().to_string()));
        }
        Ok(source)
    }

    fn index_path(&self, spark_id: &str) -> Result<PathBuf, SparkSnapshotError> {
        // Listing a Spark without any history still returns an empty index.
        let expected = self.spark_dir(spark_id)?.join("snapshots").join("index.json");
        let (path, meta) = inspect_snapshot_path(&expected)?;
        if path != expected || meta.is_some_and(|m| !m.is_file()) {
            return Err(SparkSnapshotError::InvalidPath(expected.display().to_string()));
        }
        Ok(path)
    }

    fn read_index(&self, spark_id: &str) -> Result<SparkSnapshotIndex, SparkSnapshotError> {
        let path = self.index_path(spark_id)?;
        let text = match fs::read_to_string(&path) {
            Ok(text) => text,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(SparkSnapshotIndex::empty(spark_id))
            }
            Err(source) => {
                return Err(SparkSnapshotError::Io {
                    path: path.display().to_string(),
                    source,
                })
            }
        };
        match serde_json::from_str::<SparkSnapshotIndex>(&text) {
            Ok(index) => {
                if index.schema_version > SNAPSHOT_SCHEMA_VERSION {
                    return Err(SparkSnapshotError::UnsupportedSchema {
                        found: index.schema_version,
                        supported: SNAPSHOT_SCHEMA_VERSION,
                    });
                }
                if index.spark_id != spark_id {
                    return Err(SparkSnapshotError::Corrupt {
                        path: path.display().to_string(),
                        reason: format!(
                            "snapshot index belongs to spark {} instead of {spark_id}",
                            index.spark_id
                        ),
                    });
                }
                if let Some(version) = index
                    .versions
                    .iter()
                    .find(|version| version.spark_id != spark_id)
                {
                    return Err(SparkSnapshotError::Corrupt {
                        path: path.display().to_string(),
                        reason: format!(
                            "snapshot {} belongs to spark {}",
                            version.version_id, version.spark_id
                        ),
                    });
                }
                Ok(index)
            }
            Err(source) => {
                let corrupt = path.with_file_name(format!(
                    "index.corrupt-{}-{}.json",
                    super::types::now_ms(),
                    uuid::Uuid::new_v4()
                ));
                fs::rename(&path, &corrupt).map_err(|rename_source| {
                    SparkSnapshotError::Corrupt {
                        path: path.display().to_string(),
                        reason: format!(
                            "index is unreadable ({source}) and could not be quarantined ({rename_source})"
                        ),
                    }
                })?;
                Ok(SparkSnapshotIndex::empty(spark_id))
            }
        }
    }

    fn write_index(&self, index: &SparkSnapshotIndex) -> Result<(), SparkSnapshotError> {
        let path = self.index_path(&index.spark_id)?;
        let bytes = serde_json::to_vec_pretty(index)?;
        write_snapshot_bytes(&path, &bytes)
    }
}

struct CollectedFile {
    path: String,
    sha256: String,
    bytes: Vec<u8>,
    mode: u32,
}

fn collect_source(
    root: &Path,
    directory: &Path,
    limits: &SparkSnapshotLimits,
    omitted: &mut Vec<String>,
) -> Result<Vec<CollectedFile>, SparkSnapshotError> {
    let mut files = Vec::new();
    let mut total_bytes = 0u64;
    collect_directory(
        root,
        directory,
        limits,
        omitted,
        &mut files,
        &mut total_bytes,
    )?;
    files.sort_by(|left, right| left.path.cmp(&right.path));
    Ok(files)
}

fn collect_directory(
    root: &Path,
    directory: &Path,
    limits: &SparkSnapshotLimits,
    omitted: &mut Vec<String>,
    files: &mut Vec<CollectedFile>,
    total_bytes: &mut u64,
) -> Result<(), SparkSnapshotError> {
    require_real_directory(directory)?;
    let entries = fs::read_dir(directory).map_err(|source| SparkSnapshotError::Io {
        path: directory.display().to_string(),
        source,
    })?;
    let mut entries: Vec<_> = entries
        .collect::<Result<Vec<_>, std::io::Error>>()
        .map_err(|source| SparkSnapshotError::Io {
            path: directory.display().to_string(),
            source,
        })?;
    entries.sort_by_key(|entry| entry.file_name());
    for entry in entries {
        let path = entry.path();
        let relative_path = match path.strip_prefix(root) {
            Ok(relative) => relative,
            Err(_) => continue,
        };
        let Some(relative) = relative_path.to_str() else {
            omitted.push(relative_path.to_string_lossy().replace('\\', "/"));
            continue;
        };
        // Convert only native separators, never a literal backslash on Unix.
        let relative = relative.replace(std::path::MAIN_SEPARATOR, "/");
        if excluded_source_path(&relative) {
            continue;
        }
        if !is_safe_spark_relative_path(&relative) {
            omitted.push(relative);
            continue;
        }
        let metadata = fs::symlink_metadata(&path).map_err(|source| snapshot_io(&path, source))?;
        if snapshot_is_link(&metadata) || !(metadata.is_file() || metadata.is_dir()) {
            omitted.push(relative);
            continue;
        }
        let (path, _) = inspect_snapshot_entry(root, &relative)?;
        if metadata.is_dir() {
            collect_directory(root, &path, limits, omitted, files, total_bytes)?;
            continue;
        }
        if files.len() >= limits.max_files {
            omitted.push(relative);
            continue;
        }
        if metadata.len() > limits.max_file_bytes {
            omitted.push(relative);
            continue;
        }
        if total_bytes.saturating_add(metadata.len()) > limits.max_total_bytes {
            omitted.push(relative);
            continue;
        }
        let bytes = fs::read(&path).map_err(|source| SparkSnapshotError::Io {
            path: path.display().to_string(),
            source,
        })?;
        let actual_bytes = bytes.len() as u64;
        if actual_bytes > limits.max_file_bytes
            || total_bytes.saturating_add(actual_bytes) > limits.max_total_bytes
        {
            omitted.push(relative);
            continue;
        }
        *total_bytes = total_bytes.saturating_add(actual_bytes);
        files.push(CollectedFile {
            path: relative,
            sha256: sha256_hex(&bytes),
            mode: file_mode(&metadata),
            bytes,
        });
    }
    Ok(())
}

fn content_hash(files: &[CollectedFile]) -> String {
    let mut hasher = Sha256::new();
    for file in files {
        hasher.update(file.path.as_bytes());
        hasher.update(b"\0");
        hasher.update(file.sha256.as_bytes());
        hasher.update(b"\0");
        hasher.update(file.mode.to_le_bytes());
        hasher.update(b"\n");
    }
    hex::encode(hasher.finalize())
}

fn sha256_hex(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hex::encode(hasher.finalize())
}

fn file_mode(metadata: &fs::Metadata) -> u32 {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if metadata.permissions().mode() & 0o111 != 0 {
            return 0o100755;
        }
    }
    let _ = metadata;
    0o100644
}

fn checked_join(root: &Path, relative: &str) -> Result<PathBuf, SparkSnapshotError> {
    if !is_safe_spark_relative_path(relative) {
        return Err(SparkSnapshotError::InvalidPath(relative.to_string()));
    }
    let mut path = root.to_path_buf();
    for component in relative.split('/') {
        path.push(component);
    }
    Ok(path)
}

/// A junction (or another reparse point) need not report a symlink file type.
pub fn snapshot_is_link(metadata: &fs::Metadata) -> bool {
    #[cfg(windows)]
    {
        const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0400;
        std::os::windows::fs::MetadataExt::file_attributes(metadata) & FILE_ATTRIBUTE_REPARSE_POINT
            != 0
    }
    #[cfg(not(windows))]
    {
        metadata.file_type().is_symlink()
    }
}

/// Inspect the original chain *before* canonicalizing: canonicalizing first
/// would erase links in the configured boundary, the Spark root or a parent.
/// For a not-yet-created destination resolve its nearest existing ancestor.
pub fn inspect_snapshot_path(
    path: &Path,
) -> Result<(PathBuf, Option<fs::Metadata>), SparkSnapshotError> {
    let invalid = |path: &Path| SparkSnapshotError::InvalidPath(path.display().to_string());
    let io = |path: &Path, source| SparkSnapshotError::Io {
        path: path.display().to_string(),
        source,
    };
    if path.as_os_str().is_empty()
        || path.components().any(|c| c == std::path::Component::ParentDir)
    {
        return Err(invalid(path));
    }
    let absolute = std::path::absolute(path).map_err(|err| io(path, err))?;
    // Strip trailing separators: on Unix lstat("link/") follows the link.
    let absolute: PathBuf = absolute.components().collect();
    let chain: Vec<_> = absolute.ancestors().collect();
    for part in chain.into_iter().rev() {
        match fs::symlink_metadata(part) {
            Ok(meta) => {
                if snapshot_is_link(&meta)
                    || !(meta.is_dir() || (part == absolute && meta.is_file()))
                {
                    return Err(invalid(part));
                }
                if part == absolute {
                    return Ok((part.canonicalize().map_err(|err| io(part, err))?, Some(meta)));
                }
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                let parent = part.parent().ok_or_else(|| invalid(part))?;
                let base = parent.canonicalize().map_err(|err| io(parent, err))?;
                let tail = absolute.strip_prefix(parent).map_err(|_| invalid(part))?;
                return Ok((base.join(tail), None));
            }
            Err(err) => return Err(io(part, err)),
        }
    }
    Err(invalid(path))
}

/// Check a portable relative name under an already verified canonical root.
/// Require the exact expected path, not a string prefix or a filesystem alias
/// (e.g. an 8.3 alias of an excluded directory on Windows).
pub fn inspect_snapshot_entry(
    root: &Path,
    relative: &str,
) -> Result<(PathBuf, Option<fs::Metadata>), SparkSnapshotError> {
    let expected = checked_join(root, relative)?;
    let (actual, meta) = inspect_snapshot_path(&expected)?;
    if actual != expected {
        return Err(SparkSnapshotError::InvalidPath(expected.display().to_string()));
    }
    if meta.is_none() {
        // A missing descendant is allowed, a vanished/replaced root is not.
        require_real_directory(root)?;
    }
    Ok((actual, meta))
}

fn snapshot_io(path: &Path, source: std::io::Error) -> SparkSnapshotError {
    SparkSnapshotError::Io { path: path.display().to_string(), source }
}

fn require_real_directory(path: &Path) -> Result<(), SparkSnapshotError> {
    if !inspect_snapshot_path(path)?.1.is_some_and(|meta| meta.is_dir()) {
        return Err(SparkSnapshotError::InvalidPath(path.display().to_string()));
    }
    Ok(())
}

fn ensure_real_directory(path: &Path) -> Result<(), SparkSnapshotError> {
    let (path, meta) = inspect_snapshot_path(path)?;
    if meta.is_none() {
        let parent = path.parent().ok_or_else(|| SparkSnapshotError::InvalidPath(path.display().to_string()))?;
        ensure_real_directory(parent)?;
        match fs::create_dir(&path) {
            Ok(()) => {}
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(err) => return Err(snapshot_io(&path, err)),
        }
    }
    require_real_directory(&path)
}

fn excluded_source_path(rel: &str) -> bool {
    is_user_data_path(rel) || rel.match_indices('/').any(|(end, _)| is_user_data_path(&rel[..end]))
}

/// Reject case aliases, duplicates and a file that is also a directory.
pub fn validate_snapshot_names<'a>(paths: impl Iterator<Item = &'a str>) -> Result<(), SparkSnapshotError> {
    let mut names = std::collections::BTreeMap::new();
    for rel in paths {
        if !is_safe_spark_relative_path(rel) {
            return Err(SparkSnapshotError::InvalidPath(rel.to_string()));
        }
        for end in rel.match_indices('/').map(|(i, _)| i).chain(std::iter::once(rel.len())) {
            let name = &rel[..end];
            let directory = end != rel.len();
            if let Some(previous) = names.insert(name.to_lowercase(), (name, directory)) {
                if !directory || previous != (name, true) {
                    return Err(SparkSnapshotError::Corrupt {
                        path: rel.to_string(),
                        reason: "conflicting snapshot paths".to_string(),
                    });
                }
            }
        }
    }
    Ok(())
}

// Find only directories which must give way to a target file. Check each
// entry, including empty/omitted directories; never recursively delete a tree.
fn plan_directory_removal(
    root: &Path,
    rel: &str,
    removals: &BTreeSet<String>,
    directories: &mut Vec<String>,
    excluded: &impl Fn(&str) -> bool,
) -> Result<(), SparkSnapshotError> {
    let (dir, meta) = inspect_snapshot_entry(root, rel)?;
    if !meta.is_some_and(|m| m.is_dir()) {
        return Err(SparkSnapshotError::InvalidPath(rel.to_string()));
    }
    for entry in fs::read_dir(&dir).map_err(|e| snapshot_io(&dir, e))? {
        let entry = entry.map_err(|e| snapshot_io(&dir, e))?;
        let name = entry.file_name().into_string().map_err(|_| SparkSnapshotError::InvalidPath(rel.to_string()))?;
        let child = format!("{rel}/{name}");
        let (_, meta) = inspect_snapshot_entry(root, &child)?;
        if excluded(&child) {
            return Err(SparkSnapshotError::InvalidPath(child));
        }
        match meta {
            Some(m) if m.is_dir() => plan_directory_removal(root, &child, removals, directories, excluded)?,
            Some(m) if m.is_file() && removals.contains(&child) => {}
            _ => return Err(SparkSnapshotError::InvalidPath(child)),
        }
    }
    directories.push(rel.to_owned()); // children before parents
    Ok(())
}

/// Both callers supply verified payloads. Nothing is removed until every
/// restore destination and deletion candidate has passed preflight.
pub fn restore_snapshot_files(
    root: &Path,
    current: impl Iterator<Item = String>,
    payloads: Vec<(String, Vec<u8>, u32)>,
    excluded: impl Fn(&str) -> bool,
) -> Result<(Vec<String>, Vec<String>), SparkSnapshotError> {
    require_real_directory(root)?;
    validate_snapshot_names(payloads.iter().map(|(p, _, _)| p.as_str()))?;
    let current: BTreeSet<_> = current.collect();
    validate_snapshot_names(current.iter().map(String::as_str))?;
    let targets = payloads.iter().map(|(p, _, _)| p.clone()).collect();
    let removals: BTreeSet<_> = current.difference(&targets).cloned().collect();
    let mut directories = Vec::new();
    let check_removal = |rel: &str| {
        let (path, meta) = inspect_snapshot_entry(root, rel)?;
        if excluded(rel) || !meta.is_some_and(|m| m.is_file()) {
            return Err(SparkSnapshotError::InvalidPath(rel.to_owned()));
        }
        Ok(path)
    };
    for rel in &removals {
        check_removal(rel)?;
    }
    for (rel, _, _) in &payloads {
        if excluded(rel) {
            return Err(SparkSnapshotError::InvalidPath(rel.clone()));
        }
        for end in rel.match_indices('/').map(|(i, _)| i).chain(std::iter::once(rel.len())) {
            let prefix = &rel[..end];
            let (_, meta) = inspect_snapshot_entry(root, prefix)?;
            let Some(meta) = meta else { break };
            if end == rel.len() {
                if meta.is_dir() {
                    plan_directory_removal(root, rel, &removals, &mut directories, &excluded)?;
                } else if !current.contains(rel) {
                    // Not in the safety snapshot (e.g. omitted by size limits).
                    return Err(SparkSnapshotError::InvalidPath(rel.clone()));
                }
            } else if !meta.is_dir() {
                if !removals.contains(prefix) {
                    return Err(SparkSnapshotError::InvalidPath(prefix.to_owned()));
                }
                break; // a recorded file will give way to a directory
            }
        }
    }

    for rel in &removals {
        let path = check_removal(rel)?;
        fs::remove_file(&path).map_err(|e| snapshot_io(&path, e))?;
    }
    for rel in directories {
        let (path, _) = inspect_snapshot_entry(root, &rel)?;
        fs::remove_dir(&path).map_err(|e| snapshot_io(&path, e))?;
    }
    // Best-effort cleanup of other now-empty parents; never recurse.
    for rel in &removals {
        for (end, _) in rel.rmatch_indices('/') {
            let (path, meta) = inspect_snapshot_entry(root, &rel[..end])?;
            if meta.is_some_and(|m| m.is_dir()) && fs::remove_dir(&path).is_err() {
                break;
            }
        }
    }
    let mut restored = Vec::with_capacity(payloads.len());
    for (rel, bytes, mode) in payloads {
        let (path, _) = inspect_snapshot_entry(root, &rel)?;
        write_snapshot_bytes_with_mode(&path, &bytes, Some(mode))?;
        restored.push(rel);
    }
    Ok((restored, removals.into_iter().collect()))
}

/// Publish via an exclusively created sibling and rename, never by writing
/// through an existing leaf (which could also be a hard link).
pub fn write_snapshot_bytes(path: &Path, bytes: &[u8]) -> Result<(), SparkSnapshotError> {
    write_snapshot_bytes_with_mode(path, bytes, None)
}

fn write_snapshot_bytes_with_mode(
    path: &Path,
    bytes: &[u8],
    mode: Option<u32>,
) -> Result<(), SparkSnapshotError> {
    let io = |p: &Path, source| SparkSnapshotError::Io {
        path: p.display().to_string(),
        source,
    };
    let (dest, meta) = inspect_snapshot_path(path)?;
    if meta.is_some_and(|m| !m.is_file()) {
        return Err(SparkSnapshotError::InvalidPath(dest.display().to_string()));
    }
    let parent = dest.parent().ok_or_else(|| SparkSnapshotError::InvalidPath(dest.display().to_string()))?;
    ensure_real_directory(parent)?;
    let temp = parent.join(format!(".flint-snapshot-{}.tmp", uuid::Uuid::new_v4()));
    let mut handle = fs::File::create_new(&temp).map_err(|e| io(&temp, e))?;
    let result = (|| {
        std::io::Write::write_all(&mut handle, bytes).map_err(|e| io(&temp, e))?;
        #[cfg(unix)]
        if let Some(mode) = mode {
            let permissions = if mode & 0o111 != 0 { 0o755 } else { 0o644 };
            handle.set_permissions(std::os::unix::fs::PermissionsExt::from_mode(permissions))
                .map_err(|e| io(&temp, e))?;
        }
        #[cfg(not(unix))]
        let _ = mode;
        drop(handle);
        let (checked, meta) = inspect_snapshot_path(path)?;
        if checked != dest || meta.is_some_and(|m| !m.is_file()) {
            return Err(SparkSnapshotError::InvalidPath(dest.display().to_string()));
        }
        fs::rename(&temp, &dest).map_err(|e| io(&dest, e))
    })();
    if result.is_err() && inspect_snapshot_path(&temp).is_ok_and(|(p, _)| p == temp) {
        let _ = fs::remove_file(&temp);
    }
    result
}

#[cfg(all(test, any(unix, windows)))]
mod link_tests {
    use super::*;

    fn link_dir(target: &Path, link: &Path) {
        #[cfg(unix)]
        std::os::unix::fs::symlink(target, link).unwrap();
        #[cfg(windows)]
        {
            use std::os::windows::process::CommandExt;
            let output = std::process::Command::new("powershell.exe")
                .creation_flags(0x0800_0000) // CREATE_NO_WINDOW
                .args(["-NoProfile", "-NonInteractive", "-Command",
                    "New-Item -ItemType Junction -Path $env:TEST_LINK -Target $env:TEST_TARGET -ErrorAction Stop | Out-Null"])
                .env("TEST_LINK", link).env("TEST_TARGET", target).output().unwrap();
            assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
        }
    }

    fn unlink_dir(path: &Path) {
        #[cfg(unix)]
        fs::remove_file(path).unwrap();
        #[cfg(windows)]
        fs::remove_dir(path).unwrap();
    }

    #[test]
    fn runtime_capture_and_rollback_check_roots_index_and_objects() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("sparks");
        let spark = root.join("demo");
        let outside = tmp.path().join("outside");
        fs::create_dir_all(&spark).unwrap();
        fs::create_dir(&outside).unwrap();
        fs::write(outside.join("sentinel"), b"untouched").unwrap();
        fs::write(spark.join("app"), b"first").unwrap();
        link_dir(&outside, &spark.join("mounted"));
        let store = SparkSnapshotStore::new(root.clone());
        let version = store.capture("demo", &spark, "capture").unwrap();
        assert_eq!(version.files.len(), 1);
        assert_eq!(version.files[0].path, "app");
        assert_eq!(version.omitted, ["mounted"]);
        fs::write(spark.join("a-extra"), b"keep").unwrap();
        fs::write(spark.join("app"), b"second").unwrap();

        // Move real, valid state aside and point a junction/symlink at it.
        // A check that only rejects missing/corrupt data would succeed here.
        for dir in ["snapshots", "snapshot-blobs"] {
            let original = spark.join(dir);
            let backup = outside.join(dir);
            fs::rename(&original, &backup).unwrap();
            let before = fs::read_dir(&backup).unwrap().count();
            let index_before = fs::read(backup.join("index.json")).ok();
            link_dir(&backup, &original);
            if dir == "snapshots" {
                assert!(store.list("demo").is_err());
            }
            assert!(store.capture("demo", &spark, "linked state").is_err());
            assert!(store.rollback("demo", &version.version_id, &spark).is_err());
            assert_eq!(fs::read(spark.join("a-extra")).unwrap(), b"keep");
            assert_eq!(fs::read(spark.join("app")).unwrap(), b"second");
            assert_eq!(fs::read_dir(&backup).unwrap().count(), before);
            assert_eq!(fs::read(backup.join("index.json")).ok(), index_before);
            unlink_dir(&original);
            fs::rename(backup, original).unwrap();
        }
        let alias = tmp.path().join("root-alias");
        link_dir(&root, &alias);
        let alias_store = SparkSnapshotStore::new(alias.clone());
        assert!(alias_store.capture("demo", &alias.join("demo"), "root").is_err());
        assert!(store.rollback("demo", &version.version_id, &alias.join("demo")).is_err());
        unlink_dir(&alias);
        unlink_dir(&spark.join("mounted"));
        assert_eq!(fs::read(outside.join("sentinel")).unwrap(), b"untouched");
        assert_eq!(fs::read_dir(&outside).unwrap().count(), 1);
    }

    #[test]
    fn stale_deletion_candidate_is_rejected_before_any_mutation() {
        let tmp = tempfile::tempdir().unwrap();
        let spark = tmp.path().join("demo");
        let outside = tmp.path().join("outside");
        fs::create_dir(&spark).unwrap();
        fs::create_dir(&outside).unwrap();
        fs::write(outside.join("victim"), b"outside").unwrap();
        fs::write(spark.join("a"), b"first candidate").unwrap();
        fs::write(spark.join("app"), b"live").unwrap();
        // Simulate the directory becoming a link after collection.
        link_dir(&outside, &spark.join("z"));
        let root = spark.canonicalize().unwrap();
        let current = ["a", "app", "z/victim"].into_iter().map(str::to_owned);
        let payloads = vec![("app".into(), b"restore".to_vec(), 0o100644)];
        assert!(restore_snapshot_files(&root, current, payloads, excluded_source_path).is_err());
        assert_eq!(fs::read(spark.join("a")).unwrap(), b"first candidate");
        assert_eq!(fs::read(spark.join("app")).unwrap(), b"live");
        assert_eq!(fs::read(outside.join("victim")).unwrap(), b"outside");
        unlink_dir(&spark.join("z"));
    }
}
