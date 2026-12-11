//! Host-routed filesystem IO, metadata, tree, and search JSON-RPC commands.
//!
//! Matches the exact wire contracts of `WorkspaceAPI.ts`, `tauri-commands.ts`,
//! `desktop::api::commands`, `desktop::api::path_target`, and
//! `desktop::api::clipboard_file_api`. Local-only operations reject SSH targets.

use crate::config::unwrap_request;
use crate::DaemonRouter;
use serde::Serialize;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::UNIX_EPOCH;

static ATOMIC_TMP_SEQ: AtomicU64 = AtomicU64::new(0);
static LOCAL_FILE_WRITE_LOCKS: OnceLock<Mutex<HashMap<PathBuf, Arc<Mutex<()>>>>> = OnceLock::new();

fn local_write_guard(path: &Path) -> Arc<Mutex<()>> {
    let key = path.canonicalize().unwrap_or_else(|_| path.to_path_buf());
    let locks = LOCAL_FILE_WRITE_LOCKS.get_or_init(|| Mutex::new(HashMap::new()));
    let mut guard = locks.lock().unwrap_or_else(|e| e.into_inner());
    Arc::clone(
        guard
            .entry(key)
            .or_insert_with(|| Arc::new(Mutex::new(()))),
    )
}

const DEFAULT_TREE_MAX_DEPTH: usize = 8;
const HARD_MAX_TREE_DEPTH: usize = 50;
const MAX_TREE_NODES: usize = 20_000;

const DEFAULT_FILENAME_SEARCH_RESULTS: usize = 512;
const DEFAULT_CONTENT_SEARCH_RESULTS: usize = 1_000;
const HARD_MAX_SEARCH_RESULTS: usize = 2_000;

const MAX_CONTENT_SEARCH_FILE_BYTES: u64 = 2 * 1024 * 1024;
const BINARY_PROBE_BYTES: usize = 8 * 1024;
const MAX_MATCHED_LINE_CHARS: usize = 500;
const MAX_PREVIEW_CHARS: usize = 250;
const MAX_PREVIEW_BEFORE_CHARS: usize = 26;
const MAX_REGEX_STEPS: usize = 50_000;

const TREE_SKIPPED_NAMES: &[&str] = &[".git", ".svn", ".hg", ".DS_Store", "Thumbs.db"];

const SEARCH_SKIPPED_DIRS: &[&str] = &[
    ".git",
    ".svn",
    ".hg",
    "node_modules",
    "target",
    ".turbo",
    ".vite",
];

const BINARY_EXTENSIONS: &[&str] = &[
    "png", "jpg", "jpeg", "gif", "bmp", "ico", "webp", "avif", "tiff", "pdf", "zip", "tar", "gz",
    "tgz", "bz2", "xz", "7z", "rar", "exe", "dll", "so", "dylib", "bin", "wasm", "o", "obj", "a",
    "lib", "rlib", "class", "jar", "pyc", "pyo", "mp3", "mp4", "mov", "avi", "mkv", "wav", "flac",
    "ogg", "ttf", "otf", "woff", "woff2", "eot", "sqlite", "sqlite3", "db", "lockb", "dmg", "pkg",
    "deb", "rpm",
];

type ActiveSearches = Arc<Mutex<HashMap<String, Arc<AtomicBool>>>>;

/// Wire-compatible `FileMetadata` DTO matching `WorkspaceAPI.ts` and
/// `desktop::api::path_target::LocalFileMetadata`.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct FileMetadataDto {
    pub path: String,
    pub modified: u64,
    pub size: u64,
    pub is_file: bool,
    pub is_dir: bool,
    pub is_symlink: bool,
    pub is_remote: bool,
}

/// Wire-compatible recursive `ExplorerNodeDto` matching `tauri-commands.ts`,
/// `workspace.rs`, and `desktop::api::commands::file_tree_node_to_json`.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct FileTreeNodeDto {
    pub path: String,
    pub name: String,
    pub is_directory: bool,
    pub size: Option<u64>,
    pub extension: Option<String>,
    pub last_modified: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub children: Option<Vec<FileTreeNodeDto>>,
}

/// Wire-compatible `FileSearchResult` DTO matching `tauri-commands.ts` and
/// `desktop::api::commands::serialize_search_result`.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct FileSearchResultDto {
    pub path: String,
    pub name: String,
    pub is_directory: bool,
    pub match_type: &'static str,
    pub line_number: Option<usize>,
    pub matched_content: Option<String>,
    pub preview_before: Option<String>,
    pub preview_inside: Option<String>,
    pub preview_after: Option<String>,
}

/// Wire-compatible `FileSearchResponse` DTO matching `tauri-commands.ts` and
/// `desktop::api::commands::SearchCommandResponse`.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct FileSearchResponseDto {
    pub results: Vec<FileSearchResultDto>,
    pub limit: usize,
    pub truncated: bool,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct PasteFilesResponseDto {
    success_count: usize,
    directory_count: usize,
    failed_files: Vec<PasteFailedFileDto>,
}

#[derive(Debug, Clone, Serialize)]
struct PasteFailedFileDto {
    path: String,
    error: String,
}

struct SearchOptions {
    pattern: String,
    case_sensitive: bool,
    use_regex: bool,
    whole_word: bool,
    include_directories: bool,
    limit: usize,
    cancel_flag: Option<Arc<AtomicBool>>,
}

struct SearchOutcome {
    results: Vec<FileSearchResultDto>,
    truncated: bool,
}

struct SearchCancelGuard {
    registry: ActiveSearches,
    search_id: Option<String>,
}

impl Drop for SearchCancelGuard {
    fn drop(&mut self) {
        let Some(search_id) = self.search_id.as_deref() else {
            return;
        };
        if let Ok(mut guard) = self.registry.lock() {
            guard.remove(search_id);
        }
    }
}

fn register_active_search(
    registry: &ActiveSearches,
    search_id: Option<String>,
) -> (Option<Arc<AtomicBool>>, SearchCancelGuard) {
    let cleaned = search_id.filter(|id| !id.trim().is_empty());
    let flag = cleaned.as_ref().map(|id| {
        let cancel = Arc::new(AtomicBool::new(false));
        if let Ok(mut guard) = registry.lock() {
            if let Some(prev) = guard.insert(id.clone(), Arc::clone(&cancel)) {
                prev.store(true, Ordering::Relaxed);
            }
        }
        cancel
    });
    (
        flag,
        SearchCancelGuard {
            registry: Arc::clone(registry),
            search_id: cleaned,
        },
    )
}

fn cancel_active_search(registry: &ActiveSearches, search_id: &str) {
    if let Ok(mut guard) = registry.lock() {
        if let Some(flag) = guard.remove(search_id) {
            flag.store(true, Ordering::Relaxed);
        }
    }
}

fn is_cancelled(flag: &Option<Arc<AtomicBool>>) -> bool {
    flag.as_ref()
        .is_some_and(|atomic| atomic.load(Ordering::Relaxed))
}

fn get_str<'a>(req: &'a Value, keys: &[&str]) -> Option<&'a str> {
    for key in keys {
        if let Some(value) = req.get(*key).and_then(Value::as_str) {
            return Some(value);
        }
    }
    None
}

fn get_non_empty_str<'a>(req: &'a Value, keys: &[&str]) -> Option<&'a str> {
    get_str(req, keys).map(str::trim).filter(|s| !s.is_empty())
}

fn get_bool(req: &Value, keys: &[&str], default: bool) -> bool {
    for key in keys {
        if let Some(value) = req.get(*key).and_then(Value::as_bool) {
            return value;
        }
    }
    default
}

fn get_usize(req: &Value, keys: &[&str]) -> Option<usize> {
    for key in keys {
        if let Some(value) = req.get(*key).and_then(Value::as_u64) {
            return usize::try_from(value).ok();
        }
    }
    None
}

fn resolve_search_limit(requested: Option<usize>, fallback: usize) -> usize {
    requested
        .unwrap_or(fallback)
        .clamp(1, HARD_MAX_SEARCH_RESULTS)
}

/// Strips Windows extended-length verbatim prefix (`\\?\`) for clean JSON paths.
fn strip_windows_verbatim_prefix(path: PathBuf) -> String {
    let raw = path.to_string_lossy().into_owned();
    #[cfg(target_os = "windows")]
    {
        if let Some(rest) = raw.strip_prefix(r"\\?\UNC\") {
            return format!(r"\\{rest}");
        }
        if let Some(rest) = raw.strip_prefix(r"\\?\") {
            return rest.to_string();
        }
    }
    raw
}

// open_remote_workspace stores daemon SSH registrations separately from the
// Tauri-compatible workspace catalog. Neither an absolute path nor CWD is an owner.
#[derive(Clone, Debug, PartialEq, Eq)]
enum FileHost {
    Local,
    Ssh(String),
}

#[derive(Debug, PartialEq, Eq)]
struct FileScope {
    host: FileHost,
    root: Option<String>,
}

const WORKSPACE_ID: &[&str] = &["workspaceId", "workspace_id"];
const WORKSPACE_PATH: &[&str] = &["workspacePath", "workspace_path"];
const CONNECTION_ID: &[&str] = &[
    "connectionId",
    "connection_id",
    "remoteConnectionId",
    "remote_connection_id",
];
const FILE_PATH: &[&str] = &["path", "filePath", "file_path", "dirPath", "dir_path"];
const OLD_PATH: &[&str] = &["oldPath", "old_path", "from", "sourcePath", "source_path"];
const NEW_PATH: &[&str] = &[
    "newPath",
    "new_path",
    "to",
    "destinationPath",
    "destination_path",
];

fn identity_field<'a>(sources: &[&'a Value], keys: &[&str]) -> Result<Option<&'a str>, String> {
    consistent_identity(sources, keys, false)
}

fn consistent_identity<'a>(
    sources: &[&'a Value],
    keys: &[&str],
    nullable: bool,
) -> Result<Option<&'a str>, String> {
    let mut found = None;
    for source in sources {
        for key in keys {
            if let Some(value) = source.get(key) {
                if nullable && value.is_null() {
                    continue;
                } // optional persisted DTO field, not a wire assertion
                let id = value
                    .as_str()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| format!("Missing or invalid '{key}' identity"))?;
                if found.replace(id).is_some_and(|previous| previous != id) {
                    return Err(format!("Conflicting '{}' identities", keys[0]));
                }
            }
        }
    }
    Ok(found)
}

fn workspace_path(req: &Value) -> Result<Option<&str>, String> {
    let mut root = None;
    for key in WORKSPACE_PATH {
        if let Some(value) = req.get(*key) {
            let path = value.as_str().ok_or("Invalid workspace path")?.trim();
            if !path.is_empty() && root.replace(path).is_some_and(|other| other != path) {
                return Err("Conflicting workspace paths".into());
            }
        }
    }
    Ok(root)
}

fn file_request(mut params: Value) -> Result<Value, String> {
    if !params.is_object() {
        return Err("Invalid file request".into());
    }
    if let Some(inner) = params.get_mut("request") {
        let mut req = inner.take();
        if !req.is_object() || req.get("request").is_some() {
            return Err("Invalid nested file request".into());
        }
        // Never unwrap away a legacy adapter's outer ownership assertions.
        for key in WORKSPACE_ID
            .iter()
            .chain(WORKSPACE_PATH)
            .chain(CONNECTION_ID)
            .chain(&[
                "remote",
                "isRemote",
                "remoteSshHost",
                "remote_ssh_host",
                "controllerLocal",
            ])
        {
            if let Some(value) = params.get(*key) {
                if req.get(*key).is_some_and(|v| v != value) {
                    return Err(format!("Conflicting outer and inner '{key}'"));
                }
                req[*key] = value.clone();
            }
        }
        return Ok(req);
    }
    Ok(params)
}

type WorkspaceRecords = serde_json::Map<String, Value>;

async fn read_records(path: &Path, field: &str) -> Result<WorkspaceRecords, String> {
    let bytes = match tokio::fs::read(path).await {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(WorkspaceRecords::new()),
        Err(e) => return Err(format!("Cannot verify workspace ownership: {e}")),
    };
    let mut value: Value = serde_json::from_slice(&bytes).map_err(|e| {
        format!(
            "Cannot verify workspace ownership in '{}': {e}",
            path.display()
        )
    })?;
    match value
        .as_object_mut()
        .ok_or("Invalid workspace catalog")?
        .remove(field)
    {
        Some(Value::Object(records)) => Ok(records),
        None if field == "remoteWorkspaces" => Ok(WorkspaceRecords::new()), // pre-SSH ext state
        _ => Err(format!("Invalid workspace catalog field '{field}'")),
    }
}

// Lexical keys are only for matching registrations; never canonicalize/stat a
// possible SSH operand on the controller. Keep POSIX case and separators.
fn ownership_key(path: &str, local: bool) -> String {
    let path = if cfg!(windows) && local {
        path.replace('\\', "/").to_lowercase()
    } else {
        path.to_owned()
    };
    let mut parts = Vec::new();
    for part in path.split('/') {
        match part {
            "" | "." => (),
            ".." if parts.last().is_some_and(|last| *last != "..") => {
                parts.pop();
            }
            ".." if parts.is_empty() && path.starts_with('/') => (),
            _ => parts.push(part),
        }
    }
    format!(
        "{}{}",
        if path.starts_with('/') { "/" } else { "" },
        parts.join("/")
    )
}

fn in_registered_root(path: &str, root: &str) -> bool {
    path == root
        || path
            .strip_prefix(root.trim_end_matches('/'))
            .is_some_and(|tail| tail.starts_with('/'))
}

struct FileCatalog {
    main: WorkspaceRecords,
    remote: WorkspaceRecords,
    live: Vec<Value>,
}

impl FileCatalog {
    fn entries(&self) -> impl Iterator<Item = (&str, &Value, bool)> {
        self.main
            .iter()
            .map(|(id, ws)| (id.as_str(), ws, false))
            .chain(self.remote.iter().map(|(id, ws)| (id.as_str(), ws, true)))
            .chain(
                self.live
                    .iter()
                    .map(|ws| (ws["id"].as_str().unwrap_or(""), ws, true)),
            )
    }

    fn claims_ssh(ws: &Value, remote_table: bool) -> bool {
        remote_table
            || get_str(ws, &["workspaceKind", "workspace_kind"]) == Some("remote")
            || get_str(ws, &["workspaceType", "workspace_type"]) == Some("remoteProject")
            || matches!(ws.get("remote"), Some(Value::Bool(true) | Value::Object(_)))
            || ws["isRemote"] == true
            || [ws, &ws["metadata"], &ws["remote"]].iter().any(|source| {
                CONNECTION_ID
                    .iter()
                    .any(|key| source.get(*key).is_some_and(|value| !value.is_null()))
                    || get_non_empty_str(source, &["sshHost", "ssh_host"])
                        .is_some_and(|host| host != "localhost")
            })
    }

    fn scope(id: &str, ws: &Value, remote_table: bool) -> Result<FileScope, String> {
        let root = get_non_empty_str(ws, &["rootPath", "root_path"])
            .ok_or_else(|| format!("Workspace '{id}' has no root"))?;
        let conn = consistent_identity(&[ws, &ws["metadata"], &ws["remote"]], CONNECTION_ID, true)?;
        let kind = identity_field(&[ws], &["workspaceKind", "workspace_kind"])?;
        let remote = Self::claims_ssh(ws, remote_table);
        let host = if remote {
            if kind.is_some_and(|kind| kind != "remote")
                || ws["remote"] == false
                || ws["isRemote"] == false
            {
                return Err(format!(
                    "Conflicting local and SSH ownership for workspace '{id}'"
                ));
            }
            if !root.starts_with('/') {
                return Err(format!("Invalid SSH root for workspace '{id}'"));
            }
            FileHost::Ssh(
                conn.ok_or_else(|| format!("Remote workspace '{id}' has no connection ID"))?
                    .into(),
            )
        } else {
            if !matches!(kind, None | Some("normal" | "assistant"))
                || !Path::new(root).is_absolute()
            {
                return Err(format!("Invalid local workspace '{id}'"));
            }
            FileHost::Local
        };
        Ok(FileScope {
            host,
            root: Some(root.into()),
        })
    }

    fn by_id(&self, id: &str) -> Result<FileScope, String> {
        let mut found = None;
        for (record_id, ws, ssh) in self.entries() {
            if record_id == id {
                let scope = Self::scope(id, ws, ssh)?;
                if found.as_ref().is_some_and(|previous| previous != &scope) {
                    return Err(format!("Conflicting workspace registrations for '{id}'"));
                }
                found = Some(scope);
            }
        }
        found.ok_or_else(|| format!("Unknown workspace ID '{id}'"))
    }

    fn by_path(
        &self,
        path: &str,
        preferred: Option<&FileHost>,
    ) -> Result<Option<FileHost>, String> {
        let mut matches = Vec::new();
        for (id, ws, ssh) in self.entries() {
            let root = get_non_empty_str(ws, &["rootPath", "root_path"])
                .ok_or("Invalid registered workspace root")?;
            let local = !Self::claims_ssh(ws, ssh);
            let key = ownership_key(path, local);
            let root = ownership_key(root, local);
            if in_registered_root(&key, &root) {
                matches.push((root.len(), id, ws, ssh));
            }
        }
        let Some(best) = matches.iter().map(|m| m.0).max() else {
            return Ok(None);
        };
        let mut hosts = Vec::new();
        for (_, id, ws, ssh) in matches.into_iter().filter(|m| m.0 == best) {
            let host = Self::scope(id, ws, ssh)?.host;
            if !hosts.contains(&host) {
                hosts.push(host);
            }
        }
        if let Some(expected) = preferred {
            if !hosts.contains(expected) {
                return Err("Requested host conflicts with registered workspace".into());
            }
            return Ok(Some(expected.clone()));
        }
        if hosts.len() != 1 {
            return Err(
                "Ambiguous filesystem host: supply a workspace ID or SSH connection".into(),
            );
        }
        Ok(hosts.pop())
    }

    fn resolve(&self, req: &Value) -> Result<FileScope, String> {
        let id = identity_field(&[req, &req["remote"]], WORKSPACE_ID)?;
        let root = workspace_path(req)?;
        let conn = identity_field(&[req, &req["remote"]], CONNECTION_ID)?;
        let mut wants_remote = match req.get("remote") {
            None => None,
            Some(Value::Object(_)) => Some(true),
            Some(Value::Bool(b)) => Some(*b),
            _ => return Err("Invalid remote filesystem identity".into()),
        };
        for flag in [
            req.get("isRemote")
                .map(|v| v.as_bool().ok_or("Invalid isRemote flag"))
                .transpose()?,
            (req["controllerLocal"] == true).then_some(false),
            conn.map(|_| true),
            get_non_empty_str(req, &["remoteSshHost", "remote_ssh_host"])
                .filter(|h| *h != "localhost")
                .map(|_| true),
        ]
        .into_iter()
        .flatten()
        {
            if wants_remote
                .replace(flag)
                .is_some_and(|previous| previous != flag)
            {
                return Err("Conflicting local and SSH identity".into());
            }
        }
        let explicit = conn
            .map(|c| FileHost::Ssh(c.into()))
            .or_else(|| (wants_remote == Some(false)).then_some(FileHost::Local));
        let scope = if let Some(id) = id {
            let scope = self.by_id(id)?;
            let local = scope.host == FileHost::Local;
            if let (Some(root), Some(registered)) = (root, scope.root.as_deref()) {
                if ownership_key(root, local) != ownership_key(registered, local) {
                    return Err("Workspace ID and workspace path conflict".into());
                }
            }
            // An ID disambiguates identical roots on different machines. An
            // operand outside that root cannot borrow a conflicting registration.
            let owned = scope
                .root
                .as_deref()
                .ok_or("Registered workspace has no root")?;
            let key = ownership_key(owned, local);
            for path in file_operands(req) {
                let probe = if path.starts_with('/') || Path::new(path).is_absolute() {
                    path.to_owned()
                } else {
                    format!("{}/{path}", owned.trim_end_matches('/'))
                };
                if !in_registered_root(&ownership_key(&probe, local), &key) {
                    self.by_path(&probe, Some(&scope.host))?;
                }
            }
            scope
        } else {
            let registered_root = root
                .map(|r| self.by_path(r, explicit.as_ref()))
                .transpose()?
                .flatten();
            let mut host = registered_root.clone().or(explicit.clone());
            if host.is_none()
                && file_operands(req)
                    .chain(root)
                    .any(|p| p.split('/').any(|c| c == ".."))
            {
                return Err("Unscoped parent-relative operand requires a filesystem owner".into());
            }
            // An explicit device-level connection owns even paths outside an
            // opened workspace (e.g. createProject). Without that assertion,
            // check every operand, including both endpoints of a rename/copy.
            if conn.is_none() || registered_root.is_some() {
                for path in file_operands(req) {
                    let probe = if path.starts_with('/') || Path::new(path).is_absolute() {
                        path.to_owned()
                    } else if let Some(root) = root {
                        format!("{}/{path}", root.trim_end_matches('/'))
                    } else {
                        continue;
                    };
                    let registered =
                        self.by_path(&probe, registered_root.as_ref().or(explicit.as_ref()))?;
                    let next = registered
                        .or(registered_root.clone())
                        .unwrap_or(FileHost::Local);
                    if host.replace(next.clone()).is_some_and(|h| h != next) {
                        return Err("Operands belong to different filesystem hosts".into());
                    }
                }
            }
            FileScope {
                host: host.unwrap_or(FileHost::Local),
                root: root.map(str::to_owned),
            }
        };
        if explicit.as_ref().is_some_and(|h| h != &scope.host)
            || wants_remote.is_some_and(|remote| remote != matches!(scope.host, FileHost::Ssh(_)))
        {
            return Err("Missing or conflicting SSH workspace connection".into());
        }
        Ok(scope)
    }
}

fn file_operands(req: &Value) -> impl Iterator<Item = &str> {
    FILE_PATH
        .iter()
        .chain(OLD_PATH)
        .chain(NEW_PATH)
        .chain(&[
            "rootPath",
            "root_path",
            "src",
            "dst",
            "destPath",
            "dest_path",
            "targetPath",
            "target_path",
            "targetDirectory",
            "target_directory",
        ])
        .filter_map(|key| req.get(*key).and_then(Value::as_str))
        .chain(
            req.get("sourcePaths")
                .or_else(|| req.get("source_paths"))
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter_map(Value::as_str),
        )
        .map(str::trim)
}

fn resolve_operand_path(raw: &str, workspace_path: Option<&str>) -> Result<PathBuf, String> {
    let candidate = Path::new(raw);
    if candidate.is_absolute() {
        return Ok(candidate.to_owned());
    }
    if raw.trim().is_empty()
        || candidate.has_root()
        || matches!(
            candidate.components().next(),
            Some(std::path::Component::Prefix(_))
        )
    {
        return Err("Invalid local file path".into());
    }
    let root = workspace_path
        .map(Path::new)
        .filter(|root| root.is_absolute())
        .ok_or("Relative file path requires an absolute workspace root")?;
    Ok(root.join(candidate))
}

fn resolve_request_path(
    req: &Value,
    path_keys: &[&str],
    label: &str,
) -> Result<(String, PathBuf), String> {
    let path =
        get_non_empty_str(req, path_keys).ok_or_else(|| format!("Missing '{label}' parameter"))?;
    Ok((
        path.into(),
        resolve_operand_path(path, get_non_empty_str(req, WORKSPACE_PATH))?,
    ))
}

fn resolve_search_root(req: &Value) -> Result<PathBuf, String> {
    let root = get_non_empty_str(
        req,
        &[
            "rootPath",
            "root_path",
            "workspacePath",
            "workspace_path",
            "path",
        ],
    )
    .ok_or("Missing 'rootPath' parameter")?;
    resolve_operand_path(root, get_non_empty_str(req, WORKSPACE_PATH))
}

fn ssh_path(req: &Value, keys: &[&str], root: Option<&str>) -> Result<String, String> {
    let path =
        get_non_empty_str(req, keys).ok_or_else(|| format!("Missing '{}' parameter", keys[0]))?;
    if path.contains('\0')
        || (!path.starts_with('/')
            && (path.starts_with('\\')
                || path.as_bytes().get(1) == Some(&b':')
                || path.contains("://")))
    {
        return Err("Expected a POSIX path for SSH file operation".into());
    }
    if path.starts_with('/') {
        return Ok(path.to_owned());
    }
    let root = root
        .filter(|r| r.starts_with('/'))
        .ok_or("Relative SSH path requires an absolute remote root")?;
    Ok(format!("{}/{path}", root.trim_end_matches('/')))
}

#[derive(Debug, PartialEq, Eq)]
enum SshFileOp {
    Read {
        path: String,
        base64: bool,
    },
    Write {
        path: String,
        content: String,
        exclusive: bool,
    },
    Mkdir(String),
    RemoveFile(String),
    RemoveDir {
        path: String,
        recursive: bool,
    },
    Rename {
        from: String,
        to: String,
    },
    Exists(String),
    Metadata(String),
    List {
        path: String,
        page: Option<(usize, usize)>,
    },
}

impl SshFileOp {
    fn from_request(name: &str, req: &Value, root: Option<&str>) -> Result<Self, String> {
        let path = || ssh_path(req, FILE_PATH, root);
        Ok(match name {
            "read_file_content" => Self::Read {
                path: path()?,
                base64: req["encoding"] == "base64",
            },
            "write_file_content" | "create_file" => Self::Write {
                path: path()?,
                content: if name == "create_file" {
                    get_str(req, &["content"]).unwrap_or("")
                } else {
                    get_str(req, &["content"]).ok_or("Missing 'content' parameter")?
                }
                .into(),
                exclusive: name == "create_file" && !get_bool(req, &["overwrite"], false),
            },
            "create_directory" => Self::Mkdir(path()?),
            "delete_file" => Self::RemoveFile(path()?),
            "delete_directory" => Self::RemoveDir {
                path: path()?,
                recursive: get_bool(req, &["recursive"], false),
            },
            "rename_file" => Self::Rename {
                from: ssh_path(req, OLD_PATH, root)?,
                to: ssh_path(req, NEW_PATH, root)?,
            },
            "check_file_exists" | "check_path_exists" => Self::Exists(path()?),
            "get_file_metadata" => Self::Metadata(path()?),
            "list_directory_children"
            | "get_directory_children"
            | "explorer_get_children"
            | "get_directory_children_paginated" => Self::List {
                path: path()?,
                page: (name == "get_directory_children_paginated").then(|| {
                    (
                        get_usize(req, &["offset"]).unwrap_or(0),
                        get_usize(req, &["limit"]).unwrap_or(100),
                    )
                }),
            },
            _ => return Err(format!("'{name}' is not supported for SSH workspaces")),
        })
    }
}

#[async_trait::async_trait]
trait SshFiles: Send + Sync {
    async fn execute(&self, id: &str, op: SshFileOp) -> anyhow::Result<Value>;
}

struct ConnectedSshFiles;

#[async_trait::async_trait]
impl SshFiles for ConnectedSshFiles {
    async fn execute(&self, id: &str, op: SshFileOp) -> anyhow::Result<Value> {
        use anyhow::{anyhow, ensure};
        use tokio::io::AsyncWriteExt;

        // The legacy daemon SSH status RPC is not an authenticated transport.
        // Do not create/reconnect a manager, consult a local mirror, or issue
        // a local command if the runtime has no live provider for this ID.
        let state = openbitfun_core::service::remote_ssh::get_remote_workspace_manager()
            .ok_or_else(|| anyhow!("No active SSH file service for connection '{id}'"))?;
        let manager = state
            .get_ssh_manager()
            .await
            .ok_or_else(|| anyhow!("SSH manager is unavailable"))?;
        ensure!(
            manager.is_connected(id).await,
            "SSH connection '{id}' is not connected"
        );
        let service = state
            .get_file_service()
            .await
            .ok_or_else(|| anyhow!("SSH file service is unavailable"))?;
        match op {
            SshFileOp::Read { path, base64 } => {
                return Ok(encode_file_bytes(
                    service.read_file(id, &path).await?,
                    base64,
                )?)
            }
            SshFileOp::Write {
                path,
                content,
                exclusive,
            } => {
                if let Some((parent, _)) = path.rsplit_once('/').filter(|(p, _)| !p.is_empty()) {
                    service.create_dir_all(id, parent).await?;
                }
                if exclusive {
                    let mut writer = service.open_write_new(id, &path).await?;
                    writer.write_all(content.as_bytes()).await?;
                    writer.shutdown().await?;
                } else {
                    service
                        .write_workspace_file(id, &path, content.as_bytes())
                        .await?;
                }
            }
            SshFileOp::Mkdir(path) => service.create_dir_all(id, &path).await?,
            SshFileOp::RemoveFile(path) => service.remove_file(id, &path).await?,
            SshFileOp::RemoveDir { path, recursive } => {
                if recursive {
                    service.remove_dir_all(id, &path).await?;
                } else {
                    service.remove_dir(id, &path).await?;
                }
            }
            SshFileOp::Rename { from, to } => {
                if let Some((parent, _)) = to.rsplit_once('/').filter(|(p, _)| !p.is_empty()) {
                    service.create_dir_all(id, parent).await?;
                }
                service.rename(id, &from, &to).await?;
            }
            SshFileOp::Exists(path) => return Ok(Value::Bool(service.exists(id, &path).await?)),
            SshFileOp::List { path, page } => {
                let mut rows: Vec<_> = service
                    .read_dir(id, &path)
                    .await?
                    .into_iter()
                    .map(|entry| {
                        let extension = if entry.is_dir {
                            None
                        } else {
                            entry
                                .name
                                .rsplit_once('.')
                                .filter(|(stem, _)| !stem.is_empty())
                                .map(|(_, ext)| ext.into())
                        };
                        crate::workspace::ExplorerNodeDto {
                            path: entry.path,
                            name: entry.name,
                            is_directory: entry.is_dir,
                            size: entry.size,
                            extension,
                            last_modified: entry.modified.map(|ms| ms / 1000),
                        }
                    })
                    .collect();
                rows.sort_by(|a, b| {
                    b.is_directory
                        .cmp(&a.is_directory)
                        .then_with(|| {
                            a.name
                                .to_ascii_lowercase()
                                .cmp(&b.name.to_ascii_lowercase())
                        })
                        .then_with(|| a.name.cmp(&b.name))
                });
                if let Some((offset, limit)) = page {
                    let total = rows.len();
                    return Ok(
                        serde_json::json!({"children":rows.into_iter().skip(offset).take(limit).collect::<Vec<_>>(),
                        "total":total,"hasMore":total>offset.saturating_add(limit),"offset":offset,"limit":limit}),
                    );
                }
                return Ok(serde_json::to_value(rows)?);
            }
            SshFileOp::Metadata(path) => {
                let entry = service
                    .symlink_stat(id, &path)
                    .await?
                    .ok_or_else(|| anyhow!("Remote file does not exist: {path}"))?;
                let target = if entry.is_symlink {
                    service.stat(id, &path).await?
                } else {
                    None
                };
                let target = target.as_ref().unwrap_or(&entry);
                return Ok(serde_json::to_value(FileMetadataDto {
                    path,
                    modified: target.modified.unwrap_or(0),
                    size: target.size.unwrap_or(0),
                    is_file: target.is_file,
                    is_dir: target.is_dir,
                    is_symlink: entry.is_symlink,
                    is_remote: true,
                })?);
            }
        }
        Ok(Value::Null)
    }
}

struct FileRouting {
    catalog: PathBuf,
    ext: PathBuf,
    ssh: Arc<dyn SshFiles>,
    legacy_workspace: std::sync::OnceLock<crate::CommandHandler>,
}

impl FileRouting {
    async fn ownership(
        &self,
        req: &Value,
        events: &crate::DaemonEventBus,
    ) -> Result<FileScope, String> {
        let (main, remote) = tokio::try_join!(
            read_records(&self.catalog, "workspaces"),
            read_records(&self.ext, "remoteWorkspaces")
        )?;
        let mut catalog = FileCatalog {
            main,
            remote,
            live: Vec::new(),
        };
        let id = identity_field(&[req, &req["remote"]], WORKSPACE_ID)?;
        let root = workspace_path(req)?;
        if id.is_none()
            && root.is_none()
            && identity_field(&[req, &req["remote"]], CONNECTION_ID)?.is_some()
        {
            return catalog.resolve(req);
        }
        let probes: std::collections::BTreeSet<_> = root
            .into_iter()
            .chain(file_operands(req))
            .filter_map(|path| {
                if path.starts_with('/') {
                    Some(ownership_key(path, false))
                } else {
                    root.filter(|r| r.starts_with('/'))
                        .map(|r| ownership_key(&format!("{r}/{path}"), false))
                }
            })
            .collect();
        if id.is_some() || !probes.is_empty() {
            // A legacy open SSH workspace can predate project registration.
            // Its metadata is an ownership claim, never permission to use a
            // local mirror or proof that a transport is connected.
            if let Some(info) = self.legacy_workspace.get() {
                let ws = info(serde_json::json!({}), events.clone()).await?;
                if !ws.is_null() {
                    let root = get_non_empty_str(&ws, &["remotePath"])
                        .ok_or("Invalid active SSH workspace root")?;
                    catalog.live.push(serde_json::json!({"id":ws["workspaceId"],"rootPath":root,"connectionId":ws["connectionId"]}));
                }
            }
        }
        if id.is_none() && !probes.is_empty() {
            if let Some(state) =
                openbitfun_core::service::remote_ssh::get_remote_workspace_manager()
            {
                if state.has_any().await {
                    let preferred = identity_field(&[req, &req["remote"]], CONNECTION_ID)?;
                    for path in probes {
                        if !state.is_remote_path(&path).await {
                            continue;
                        }
                        let entry = state.lookup_connection(&path, preferred).await.ok_or(
                            "Ambiguous live SSH workspace; provide a workspace ID and connection",
                        )?;
                        catalog.live.push(serde_json::json!({"rootPath":entry.remote_root,"connectionId":entry.connection_id}));
                    }
                }
            }
        }
        catalog.resolve(req)
    }

    fn register<F, Fut>(self: &Arc<Self>, router: &mut DaemonRouter, name: &'static str, local: F)
    where
        F: Fn(Value, crate::DaemonEventBus) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<Value, String>> + Send + 'static,
    {
        let routing = Arc::clone(self);
        let local = Arc::new(local);
        router.register(name, move |params, events| {
            let routing = Arc::clone(&routing);
            let local = Arc::clone(&local);
            async move {
                let mut req = file_request(params)?;
                // This one device-browser API documents "" as explicitly local.
                // Mutations and workspace IDs never accept a blank connection.
                if name == "get_directory_children" && req["remoteConnectionId"] == "" {
                    if req
                        .get("remote")
                        .is_some_and(|v| v.as_bool() != Some(false))
                    {
                        return Err("Conflicting directory host".into());
                    }
                    req.as_object_mut()
                        .ok_or("Invalid directory request")?
                        .remove("remoteConnectionId");
                    req["remote"] = Value::Bool(false);
                }
                let scope = routing.ownership(&req, &events).await?;
                match scope.host {
                    FileHost::Local => {
                        if let Some(root) = scope.root {
                            if !Path::new(&root).is_absolute() {
                                return Err("Invalid local workspace root".into());
                            }
                            req["workspacePath"] = Value::String(root);
                        }
                        local(req, events).await
                    }
                    FileHost::Ssh(id) => {
                        let op = SshFileOp::from_request(name, &req, scope.root.as_deref())?;
                        routing
                            .ssh
                            .execute(&id, op)
                            .await
                            .map_err(|err| format!("SSH '{id}': {err}"))
                    }
                }
            }
        });
    }
}

fn encode_file_bytes(bytes: Vec<u8>, base64: bool) -> Result<Value, std::string::FromUtf8Error> {
    use base64::Engine;
    Ok(Value::String(if base64 {
        base64::engine::general_purpose::STANDARD.encode(bytes)
    } else {
        String::from_utf8(bytes)?
    }))
}

fn ensure_parent_dir(path: &Path) -> Result<(), String> {
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        fs::create_dir_all(parent).map_err(|err| {
            format!("Failed to create parent directory '{}': {err}", parent.display())
        })?;
    }
    Ok(())
}

/// Atomically writes exact bytes to `path` via a unique sibling temp file + rename.
fn atomic_write_bytes(path: &Path, bytes: &[u8]) -> Result<(), String> {
    if path.is_dir() {
        return Err(format!(
            "Path is a directory, not a file: '{}'",
            path.display()
        ));
    }

    let parent = path
        .parent()
        .filter(|dir| !dir.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent)
        .map_err(|err| format!("Failed to create directory '{}': {err}", parent.display()))?;

    let existing_perms = fs::metadata(path).ok().map(|m| m.permissions());

    let file_name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("file");
    let seq = ATOMIC_TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp_name = format!(".{file_name}.tmp.{}.{seq}", std::process::id());
    let tmp_path = parent.join(tmp_name);

    let write_res = (|| -> std::io::Result<()> {
        let mut opts = OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let mut file = opts.open(&tmp_path)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        Ok(())
    })();

    if let Err(err) = write_res {
        let _ = fs::remove_file(&tmp_path);
        return Err(format!(
            "Failed to write temporary file '{}': {err}",
            tmp_path.display()
        ));
    }

    if let Some(perms) = existing_perms {
        #[cfg(unix)]
        {
            let _ = fs::set_permissions(&tmp_path, perms);
        }
        #[cfg(not(unix))]
        let _ = perms;
    }

    if let Err(err) = fs::rename(&tmp_path, path) {
        let _ = fs::remove_file(&tmp_path);
        return Err(format!(
            "Failed to atomically replace '{}': {err}",
            path.display()
        ));
    }

    Ok(())
}

fn atomic_write_bytes_checked(
    path: &Path,
    bytes: &[u8],
    expected_hash: Option<&str>,
) -> Result<(), String> {
    let lock = local_write_guard(path);
    let _write_guard = lock.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(expected) = expected_hash {
        match fs::read(path) {
            Ok(existing) => {
                if expected.is_empty() {
                    return Err(
                        "FILE_CONFLICT: File already exists; refresh before replacing it".into(),
                    );
                }
                let actual = format!("{:x}", Sha256::digest(&existing));
                if actual != expected {
                    return Err(
                        "FILE_CONFLICT: File changed after it was read; refresh before saving"
                            .into(),
                    );
                }
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                if !expected.is_empty() {
                    return Err("FILE_CONFLICT: File was removed after it was read".into());
                }
            }
            Err(err) => {
                return Err(format!(
                    "Failed to inspect '{}' before writing: {err}",
                    path.display()
                ));
            }
        }
    }
    atomic_write_bytes(path, bytes)
}

fn is_symlink_metadata(link_metadata: &fs::Metadata) -> bool {
    if link_metadata.file_type().is_symlink() {
        return true;
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0400;
        link_metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0
    }
    #[cfg(not(windows))]
    {
        false
    }
}

fn stat_file_metadata_sync(
    requested_path: &str,
    resolved_path: &Path,
) -> Result<FileMetadataDto, String> {
    let link_metadata = fs::symlink_metadata(resolved_path).map_err(|err| {
        format!(
            "Failed to inspect file '{}': {err}",
            resolved_path.display()
        )
    })?;
    let metadata = fs::metadata(resolved_path)
        .map_err(|err| format!("Failed to stat file '{}': {err}", resolved_path.display()))?;

    let modified = metadata
        .modified()
        .unwrap_or(UNIX_EPOCH)
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64;

    Ok(FileMetadataDto {
        path: requested_path.to_string(),
        modified,
        size: metadata.len(),
        is_file: metadata.is_file(),
        is_dir: metadata.is_dir(),
        is_symlink: is_symlink_metadata(&link_metadata),
        is_remote: false,
    })
}

fn sort_tree_nodes(nodes: &mut [FileTreeNodeDto]) {
    nodes.sort_by(|a, b| {
        b.is_directory
            .cmp(&a.is_directory)
            .then_with(|| a.name.to_ascii_lowercase().cmp(&b.name.to_ascii_lowercase()))
            .then_with(|| a.name.cmp(&b.name))
    });
}

fn metadata_unix_secs(metadata: &fs::Metadata) -> Option<u64> {
    metadata
        .modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| d.as_secs())
}

fn build_tree_children_sync(
    dir_path: &Path,
    depth: usize,
    max_depth: usize,
    visited_nodes: &mut usize,
) -> Result<Vec<FileTreeNodeDto>, String> {
    let entries = fs::read_dir(dir_path)
        .map_err(|err| format!("Failed to read directory '{}': {err}", dir_path.display()))?;

    let mut nodes = Vec::new();
    for entry in entries {
        if *visited_nodes >= MAX_TREE_NODES {
            break;
        }
        let Ok(entry) = entry else {
            continue;
        };
        let name = entry.file_name().to_string_lossy().into_owned();
        if TREE_SKIPPED_NAMES.contains(&name.as_str()) {
            continue;
        }

        let entry_path = entry.path();
        let link_meta = fs::symlink_metadata(&entry_path).ok();
        let is_symlink = link_meta.as_ref().is_some_and(is_symlink_metadata);
        let meta = fs::metadata(&entry_path).ok();
        let is_directory = meta
            .as_ref()
            .map(fs::Metadata::is_dir)
            .unwrap_or_else(|| matches!(entry.file_type(), Ok(ft) if ft.is_dir()));

        let size = if is_directory {
            None
        } else {
            meta.as_ref().map(fs::Metadata::len)
        };
        let extension = if is_directory {
            None
        } else {
            entry_path
                .extension()
                .and_then(|ext| ext.to_str())
                .map(str::to_string)
        };
        let last_modified = meta.as_ref().and_then(metadata_unix_secs);

        *visited_nodes += 1;

        let children = if is_directory && !is_symlink && depth < max_depth {
            build_tree_children_sync(&entry_path, depth + 1, max_depth, visited_nodes).ok()
        } else {
            None
        };

        nodes.push(FileTreeNodeDto {
            path: strip_windows_verbatim_prefix(entry_path),
            name,
            is_directory,
            size,
            extension,
            last_modified,
            children,
        });
    }

    sort_tree_nodes(&mut nodes);
    Ok(nodes)
}

fn build_file_tree_sync(
    root_path: &Path,
    max_depth: usize,
) -> Result<Vec<FileTreeNodeDto>, String> {
    if !root_path.exists() {
        return Err(format!(
            "Directory does not exist: '{}'",
            root_path.display()
        ));
    }
    if !root_path.is_dir() {
        return Err(format!(
            "Path is not a directory: '{}'",
            root_path.display()
        ));
    }

    let root_meta = fs::metadata(root_path).ok();
    let display_path = strip_windows_verbatim_prefix(root_path.to_path_buf());
    let root_name = root_path
        .file_name()
        .and_then(|n| n.to_str())
        .filter(|n| !n.is_empty())
        .unwrap_or(&display_path)
        .to_string();

    let mut visited_nodes = 0usize;
    let children = if max_depth == 0 {
        Vec::new()
    } else {
        build_tree_children_sync(root_path, 1, max_depth, &mut visited_nodes)?
    };

    Ok(vec![FileTreeNodeDto {
        path: display_path,
        name: root_name,
        is_directory: true,
        size: None,
        extension: None,
        last_modified: root_meta.as_ref().and_then(metadata_unix_secs),
        children: Some(children),
    }])
}

fn ensure_not_copying_into_self(src_path: &Path, dst_path: &Path) -> Result<(), String> {
    let canonical_source = fs::canonicalize(src_path).map_err(|err| {
        format!(
            "Failed to resolve source directory '{}': {err}",
            src_path.display()
        )
    })?;
    let dst_parent = dst_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let canonical_parent = fs::canonicalize(dst_parent).map_err(|err| {
        format!(
            "Failed to resolve destination directory '{}': {err}",
            dst_parent.display()
        )
    })?;
    let resolved_dst = if dst_path.exists() {
        fs::canonicalize(dst_path).map_err(|err| {
            format!(
                "Failed to resolve destination '{}': {err}",
                dst_path.display()
            )
        })?
    } else {
        canonical_parent.join(
            dst_path
                .file_name()
                .ok_or_else(|| "Destination path has no file name".to_string())?,
        )
    };

    if resolved_dst == canonical_source || resolved_dst.starts_with(&canonical_source) {
        return Err("Cannot copy a directory into itself".to_string());
    }
    Ok(())
}

fn copy_directory_recursive(source: &Path, target: &Path) -> Result<(), String> {
    fs::create_dir_all(target)
        .map_err(|err| format!("Failed to create directory '{}': {err}", target.display()))?;

    let entries = fs::read_dir(source)
        .map_err(|err| format!("Failed to read directory '{}': {err}", source.display()))?;
    for entry in entries {
        let entry =
            entry.map_err(|err| format!("Failed to read directory entry: {err}"))?;
        let src_entry = entry.path();
        let dst_entry = target.join(entry.file_name());
        let meta = fs::symlink_metadata(&src_entry).map_err(|err| {
            format!("Failed to inspect '{}': {err}", src_entry.display())
        })?;
        if meta.is_dir() {
            copy_directory_recursive(&src_entry, &dst_entry)?;
        } else {
            fs::copy(&src_entry, &dst_entry).map_err(|err| {
                format!(
                    "Failed to copy '{}' to '{}': {err}",
                    src_entry.display(),
                    dst_entry.display()
                )
            })?;
        }
    }
    Ok(())
}

fn copy_path_sync(src_path: &Path, dst_path: &Path) -> Result<(), String> {
    let src_meta = fs::metadata(src_path)
        .map_err(|err| format!("Failed to inspect source '{}': {err}", src_path.display()))?;
    ensure_parent_dir(dst_path)?;

    if src_meta.is_dir() {
        ensure_not_copying_into_self(src_path, dst_path)?;
        copy_directory_recursive(src_path, dst_path)?;
    } else {
        fs::copy(src_path, dst_path).map_err(|err| {
            format!(
                "Failed to copy '{}' to '{}': {err}",
                src_path.display(),
                dst_path.display()
            )
        })?;
    }
    Ok(())
}

fn generate_unique_path(path: &Path) -> PathBuf {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let stem = path.file_stem().and_then(|s| s.to_str()).unwrap_or("");
    let extension = path.extension().and_then(|s| s.to_str());

    let mut counter = 1usize;
    loop {
        let candidate_name = match extension {
            Some(ext) => format!("{stem} ({counter}).{ext}"),
            None => format!("{stem} ({counter})"),
        };
        let candidate = parent.join(candidate_name);
        if !candidate.exists() {
            return candidate;
        }
        counter += 1;
    }
}

fn paste_files_sync(
    source_paths: Vec<PathBuf>,
    target_dir: &Path,
    is_cut: bool,
) -> Result<PasteFilesResponseDto, String> {
    if !target_dir.exists() {
        return Err(format!(
            "Target directory does not exist: '{}'",
            target_dir.display()
        ));
    }
    if !target_dir.is_dir() {
        return Err(format!(
            "Target path is not a directory: '{}'",
            target_dir.display()
        ));
    }

    let mut success_count = 0usize;
    let mut directory_count = 0usize;
    let mut failed_files = Vec::new();

    for source in source_paths {
        let source_display = strip_windows_verbatim_prefix(source.clone());
        if !source.exists() {
            failed_files.push(PasteFailedFileDto {
                path: source_display,
                error: "Source file does not exist".to_string(),
            });
            continue;
        }
        let Some(file_name) = source.file_name() else {
            failed_files.push(PasteFailedFileDto {
                path: source_display,
                error: "Failed to determine file name".to_string(),
            });
            continue;
        };

        let raw_target = target_dir.join(file_name);
        let final_target = if raw_target.exists() {
            generate_unique_path(&raw_target)
        } else {
            raw_target
        };

        let is_dir = source.is_dir();
        let op_result = if is_dir {
            ensure_not_copying_into_self(&source, &final_target)
                .and_then(|()| copy_directory_recursive(&source, &final_target))
        } else {
            fs::copy(&source, &final_target)
                .map(|_| ())
                .map_err(|err| err.to_string())
        };

        match op_result {
            Ok(()) => {
                success_count += 1;
                if is_dir {
                    directory_count += 1;
                }
                if is_cut {
                    let _ = if is_dir {
                        fs::remove_dir_all(&source)
                    } else {
                        fs::remove_file(&source)
                    };
                }
            }
            Err(err) => {
                failed_files.push(PasteFailedFileDto {
                    path: source_display,
                    error: err,
                });
            }
        }
    }

    Ok(PasteFilesResponseDto {
        success_count,
        directory_count,
        failed_files,
    })
}

// ---------------------------------------------------------------------------
// Pattern matching & preview generation (zero external regex dependency)
// ---------------------------------------------------------------------------

fn is_word_char(ch: char) -> bool {
    ch.is_alphanumeric() || ch == '_'
}

fn has_word_boundaries(text: &str, start: usize, end: usize) -> bool {
    let left_ok = !text[..start].chars().next_back().is_some_and(is_word_char);
    let right_ok = !text[end..].chars().next().is_some_and(is_word_char);
    left_ok && right_ok
}

enum SearchMatcher {
    Literal {
        pattern: String,
        lower_chars: Vec<char>,
        ascii_lower: Option<String>,
        case_sensitive: bool,
        whole_word: bool,
    },
    Regex {
        branches: Vec<RegexBranch>,
        case_sensitive: bool,
        whole_word: bool,
    },
}

struct RegexBranch {
    anchor_start: bool,
    anchor_end: bool,
    tokens: Vec<RegexToken>,
}

struct RegexToken {
    atom: RegexAtom,
    quantifier: RegexQuantifier,
}

#[derive(Clone, Copy)]
enum RegexQuantifier {
    Once,
    ZeroOrMore,
    OneOrMore,
    Optional,
}

enum RegexAtom {
    Any,
    Literal(char),
    Digit,
    Word,
    Whitespace,
    WordBoundary,
    CharClass {
        negated: bool,
        chars: Vec<char>,
        ranges: Vec<(char, char)>,
    },
}

impl RegexAtom {
    fn matches_char(&self, ch: char, case_sensitive: bool) -> bool {
        match self {
            Self::Any => ch != '\n' && ch != '\r',
            Self::Literal(expected) => chars_match(ch, *expected, case_sensitive),
            Self::Digit => ch.is_ascii_digit(),
            Self::Word => is_word_char(ch),
            Self::Whitespace => ch.is_whitespace(),
            Self::WordBoundary => false,
            Self::CharClass {
                negated,
                chars,
                ranges,
            } => {
                let matched = chars.iter().any(|c| chars_match(ch, *c, case_sensitive))
                    || ranges.iter().any(|(lo, hi)| {
                        if case_sensitive {
                            ch >= *lo && ch <= *hi
                        } else {
                            let c = ch.to_ascii_lowercase();
                            c >= lo.to_ascii_lowercase() && c <= hi.to_ascii_lowercase()
                        }
                    });
                if *negated { !matched } else { matched }
            }
        }
    }
}

fn chars_match(a: char, b: char, case_sensitive: bool) -> bool {
    if case_sensitive {
        a == b
    } else if a.is_ascii() && b.is_ascii() {
        a.eq_ignore_ascii_case(&b)
    } else {
        a.to_lowercase().eq(b.to_lowercase())
    }
}

fn split_regex_branches(pattern: &str) -> Vec<String> {
    let mut branches = Vec::new();
    let mut current = String::new();
    let mut escaped = false;
    let mut in_class = false;

    for ch in pattern.chars() {
        if escaped {
            current.push(ch);
            escaped = false;
            continue;
        }
        match ch {
            '\\' => {
                current.push(ch);
                escaped = true;
            }
            '[' => {
                in_class = true;
                current.push(ch);
            }
            ']' if in_class => {
                in_class = false;
                current.push(ch);
            }
            '|' if !in_class => {
                branches.push(std::mem::take(&mut current));
            }
            _ => current.push(ch),
        }
    }
    branches.push(current);
    branches
}

fn parse_regex_branch(raw: &str) -> Result<RegexBranch, String> {
    let chars: Vec<char> = raw.chars().collect();
    let mut idx = 0usize;
    let mut anchor_start = false;
    let mut anchor_end = false;

    if chars.first() == Some(&'^') {
        anchor_start = true;
        idx += 1;
    }

    let mut end_limit = chars.len();
    if end_limit > idx && chars[end_limit - 1] == '$' {
        // Count trailing backslashes before `$` to see if it is escaped.
        let mut bs = 0usize;
        let mut check = end_limit - 1;
        while check > idx && chars[check - 1] == '\\' {
            bs += 1;
            check -= 1;
        }
        if bs % 2 == 0 {
            anchor_end = true;
            end_limit -= 1;
        }
    }

    let mut tokens = Vec::new();
    while idx < end_limit {
        let ch = chars[idx];
        let atom = match ch {
            '.' => {
                idx += 1;
                RegexAtom::Any
            }
            '\\' => {
                idx += 1;
                if idx >= end_limit {
                    return Err("Trailing backslash in regex pattern".to_string());
                }
                let esc = chars[idx];
                idx += 1;
                match esc {
                    'd' => RegexAtom::Digit,
                    'w' => RegexAtom::Word,
                    's' => RegexAtom::Whitespace,
                    'b' => RegexAtom::WordBoundary,
                    'n' => RegexAtom::Literal('\n'),
                    'r' => RegexAtom::Literal('\r'),
                    't' => RegexAtom::Literal('\t'),
                    other => RegexAtom::Literal(other),
                }
            }
            '[' => {
                idx += 1;
                let mut negated = false;
                if idx < end_limit && chars[idx] == '^' {
                    negated = true;
                    idx += 1;
                }
                let mut class_chars = Vec::new();
                let mut ranges = Vec::new();
                let mut closed = false;
                while idx < end_limit {
                    if chars[idx] == ']' && (!class_chars.is_empty() || !ranges.is_empty()) {
                        idx += 1;
                        closed = true;
                        break;
                    }
                    let c = if chars[idx] == '\\' && idx + 1 < end_limit {
                        idx += 1;
                        let escaped_c = chars[idx];
                        idx += 1;
                        escaped_c
                    } else {
                        let normal_c = chars[idx];
                        idx += 1;
                        normal_c
                    };
                    if idx + 1 < end_limit && chars[idx] == '-' && chars[idx + 1] != ']' {
                        idx += 1; // consume '-'
                        let hi = if chars[idx] == '\\' && idx + 1 < end_limit {
                            idx += 1;
                            let escaped_hi = chars[idx];
                            idx += 1;
                            escaped_hi
                        } else {
                            let normal_hi = chars[idx];
                            idx += 1;
                            normal_hi
                        };
                        ranges.push((c, hi));
                    } else {
                        class_chars.push(c);
                    }
                }
                if !closed {
                    return Err("Unclosed character class '[' in regex pattern".to_string());
                }
                RegexAtom::CharClass {
                    negated,
                    chars: class_chars,
                    ranges,
                }
            }
            '*' | '+' | '?' => {
                return Err(format!("Dangling quantifier '{ch}' in regex pattern"));
            }
            other => {
                idx += 1;
                RegexAtom::Literal(other)
            }
        };

        let quantifier = if idx < end_limit && !matches!(atom, RegexAtom::WordBoundary) {
            match chars[idx] {
                '*' => {
                    idx += 1;
                    RegexQuantifier::ZeroOrMore
                }
                '+' => {
                    idx += 1;
                    RegexQuantifier::OneOrMore
                }
                '?' => {
                    idx += 1;
                    RegexQuantifier::Optional
                }
                _ => RegexQuantifier::Once,
            }
        } else {
            RegexQuantifier::Once
        };

        tokens.push(RegexToken { atom, quantifier });
    }

    Ok(RegexBranch {
        anchor_start,
        anchor_end,
        tokens,
    })
}

fn is_word_boundary_at(chars: &[char], pos: usize) -> bool {
    let left_is_word = pos > 0 && is_word_char(chars[pos - 1]);
    let right_is_word = pos < chars.len() && is_word_char(chars[pos]);
    left_is_word != right_is_word
}

impl RegexBranch {
    fn match_tokens(
        &self,
        t_idx: usize,
        chars: &[char],
        c_idx: usize,
        case_sensitive: bool,
        steps: &mut usize,
    ) -> Option<usize> {
        if *steps >= MAX_REGEX_STEPS {
            return None;
        }
        *steps += 1;

        if t_idx == self.tokens.len() {
            if !self.anchor_end || c_idx == chars.len() {
                return Some(c_idx);
            }
            return None;
        }

        let token = &self.tokens[t_idx];
        if matches!(token.atom, RegexAtom::WordBoundary) {
            if is_word_boundary_at(chars, c_idx) {
                return self.match_tokens(t_idx + 1, chars, c_idx, case_sensitive, steps);
            }
            return None;
        }

        match token.quantifier {
            RegexQuantifier::Once => {
                if c_idx < chars.len() && token.atom.matches_char(chars[c_idx], case_sensitive) {
                    self.match_tokens(t_idx + 1, chars, c_idx + 1, case_sensitive, steps)
                } else {
                    None
                }
            }
            RegexQuantifier::Optional => {
                if c_idx < chars.len() && token.atom.matches_char(chars[c_idx], case_sensitive) {
                    if let Some(end) =
                        self.match_tokens(t_idx + 1, chars, c_idx + 1, case_sensitive, steps)
                    {
                        return Some(end);
                    }
                }
                self.match_tokens(t_idx + 1, chars, c_idx, case_sensitive, steps)
            }
            RegexQuantifier::ZeroOrMore | RegexQuantifier::OneOrMore => {
                let min_count = usize::from(matches!(token.quantifier, RegexQuantifier::OneOrMore));
                let mut max_end = c_idx;
                while max_end < chars.len()
                    && token.atom.matches_char(chars[max_end], case_sensitive)
                {
                    max_end += 1;
                }
                if max_end - c_idx < min_count {
                    return None;
                }
                for try_pos in (c_idx + min_count..=max_end).rev() {
                    if let Some(end) =
                        self.match_tokens(t_idx + 1, chars, try_pos, case_sensitive, steps)
                    {
                        return Some(end);
                    }
                    if *steps >= MAX_REGEX_STEPS {
                        return None;
                    }
                }
                None
            }
        }
    }
}

pub(crate) fn compile_search_matcher(
    pattern: &str, case_sensitive: bool, use_regex: bool, whole_word: bool,
) -> Result<impl Fn(&str) -> Option<(usize, usize)>, String> {
    let matcher = SearchMatcher::compile(pattern, case_sensitive, use_regex, whole_word)?;
    Ok(move |text: &str| matcher.find(text))
}

impl SearchMatcher {
    fn compile(
        pattern: &str,
        case_sensitive: bool,
        use_regex: bool,
        whole_word: bool,
    ) -> Result<Self, String> {
        if use_regex {
            let raw_branches = split_regex_branches(pattern);
            let mut branches = Vec::with_capacity(raw_branches.len());
            for raw in raw_branches {
                branches.push(parse_regex_branch(&raw)?);
            }
            Ok(Self::Regex {
                branches,
                case_sensitive,
                whole_word,
            })
        } else {
            let ascii_lower = if !case_sensitive && pattern.is_ascii() {
                Some(pattern.to_ascii_lowercase())
            } else {
                None
            };
            let lower_chars = if !case_sensitive {
                pattern.chars().flat_map(char::to_lowercase).collect()
            } else {
                Vec::new()
            };
            Ok(Self::Literal {
                pattern: pattern.to_string(),
                lower_chars,
                ascii_lower,
                case_sensitive,
                whole_word,
            })
        }
    }

    /// Returns `(byte_start, byte_end)` of the first match in `haystack`.
    fn find(&self, haystack: &str) -> Option<(usize, usize)> {
        match self {
            Self::Literal {
                pattern,
                lower_chars,
                ascii_lower,
                case_sensitive,
                whole_word,
            } => {
                if pattern.is_empty() {
                    return None;
                }
                if *case_sensitive {
                    let mut offset = 0usize;
                    while let Some(pos) = haystack[offset..].find(pattern.as_str()) {
                        let start = offset + pos;
                        let end = start + pattern.len();
                        if !*whole_word || has_word_boundaries(haystack, start, end) {
                            return Some((start, end));
                        }
                        let step = haystack[start..].chars().next().map_or(1, char::len_utf8);
                        offset = start + step;
                    }
                    return None;
                }

                // Fast path: both haystack and pattern are ASCII -> byte offsets stay 1-to-1.
                if let Some(needle) = ascii_lower.as_deref() {
                    if haystack.is_ascii() {
                        let lower_haystack = haystack.to_ascii_lowercase();
                        let mut offset = 0usize;
                        while let Some(pos) = lower_haystack[offset..].find(needle) {
                            let start = offset + pos;
                            let end = start + needle.len();
                            if !*whole_word || has_word_boundaries(haystack, start, end) {
                                return Some((start, end));
                            }
                            offset = start + 1;
                        }
                        return None;
                    }
                }

                // General Unicode case-insensitive match preserving exact original byte slices.
                let hay_indices: Vec<(usize, char)> = haystack.char_indices().collect();
                if lower_chars.is_empty() {
                    return None;
                }
                for start_char_idx in 0..hay_indices.len() {
                    let mut matched_len = 0usize;
                    let mut hay_cursor = start_char_idx;
                    let mut ok = true;

                    while matched_len < lower_chars.len() {
                        if hay_cursor >= hay_indices.len() {
                            ok = false;
                            break;
                        }
                        let (_, ch) = hay_indices[hay_cursor];
                        for lc in ch.to_lowercase() {
                            if matched_len >= lower_chars.len() || lower_chars[matched_len] != lc {
                                ok = false;
                                break;
                            }
                            matched_len += 1;
                        }
                        if !ok {
                            break;
                        }
                        hay_cursor += 1;
                    }

                    if ok && matched_len == lower_chars.len() {
                        let byte_start = hay_indices[start_char_idx].0;
                        let byte_end = if hay_cursor < hay_indices.len() {
                            hay_indices[hay_cursor].0
                        } else {
                            haystack.len()
                        };
                        if !*whole_word || has_word_boundaries(haystack, byte_start, byte_end) {
                            return Some((byte_start, byte_end));
                        }
                    }
                }
                None
            }
            Self::Regex {
                branches,
                case_sensitive,
                whole_word,
            } => {
                let char_positions: Vec<(usize, char)> = haystack.char_indices().collect();
                let chars: Vec<char> = char_positions.iter().map(|(_, c)| *c).collect();
                let mut steps = 0usize;

                for branch in branches {
                    let max_start = if branch.anchor_start { 0 } else { chars.len() };
                    for start_idx in 0..=max_start {
                        if let Some(end_idx) =
                            branch.match_tokens(0, &chars, start_idx, *case_sensitive, &mut steps)
                        {
                            let byte_start = char_positions
                                .get(start_idx)
                                .map_or(haystack.len(), |(b, _)| *b);
                            let byte_end = char_positions
                                .get(end_idx)
                                .map_or(haystack.len(), |(b, _)| *b);
                            if !*whole_word || has_word_boundaries(haystack, byte_start, byte_end) {
                                return Some((byte_start, byte_end));
                            }
                        }
                        if steps >= MAX_REGEX_STEPS {
                            break;
                        }
                    }
                }
                None
            }
        }
    }
}

fn take_first_chars(text: &str, max_chars: usize) -> String {
    if max_chars == 0 {
        return String::new();
    }
    let mut end_index = text.len();
    for (count, (byte_index, _)) in text.char_indices().enumerate() {
        if count == max_chars {
            end_index = byte_index;
            break;
        }
    }
    text[..end_index].to_string()
}

fn left_truncate_with_ellipsis(text: &str, max_chars: usize) -> String {
    let total_chars = text.chars().count();
    if total_chars <= max_chars {
        return text.to_string();
    }
    if max_chars <= 3 {
        return ".".repeat(max_chars);
    }
    let keep = max_chars - 3;
    let skip = total_chars - keep;
    let start_byte = text
        .char_indices()
        .nth(skip)
        .map_or(text.len(), |(idx, _)| idx);
    format!("...{}", &text[start_byte..])
}

fn build_line_preview(line: &str, start: usize, end: usize) -> (String, String, String) {
    let before = left_truncate_with_ellipsis(&line[..start], MAX_PREVIEW_BEFORE_CHARS);
    let mut remaining = MAX_PREVIEW_CHARS.saturating_sub(before.chars().count());
    let matched_slice = &line[start..end];
    let mut inside = take_first_chars(matched_slice, remaining);
    remaining = remaining.saturating_sub(inside.chars().count());
    let after = take_first_chars(&line[end..], remaining);
    if inside.is_empty() && !matched_slice.is_empty() {
        inside = take_first_chars(matched_slice, MAX_PREVIEW_CHARS);
    }
    (before, inside, after)
}

fn is_skipped_search_dir(name: &str) -> bool {
    SEARCH_SKIPPED_DIRS.contains(&name)
}

fn is_binary_extension(path: &Path) -> bool {
    path.extension()
        .and_then(|ext| ext.to_str())
        .is_some_and(|ext| {
            let lower = ext.to_ascii_lowercase();
            BINARY_EXTENSIONS.contains(&lower.as_str())
        })
}

fn read_searchable_text_file(path: &Path) -> Option<String> {
    if is_binary_extension(path) {
        return None;
    }
    let metadata = fs::metadata(path).ok()?;
    if !metadata.is_file() || metadata.len() == 0 || metadata.len() > MAX_CONTENT_SEARCH_FILE_BYTES
    {
        return None;
    }

    let mut file = File::open(path).ok()?;
    let probe_len = (metadata.len() as usize).min(BINARY_PROBE_BYTES);
    let mut buf = vec![0u8; probe_len];
    let n = file.read(&mut buf).ok()?;
    buf.truncate(n);
    if buf.contains(&0) {
        return None;
    }

    if (n as u64) < metadata.len() {
        let remaining_cap = MAX_CONTENT_SEARCH_FILE_BYTES.saturating_sub(n as u64);
        let mut rest = Vec::with_capacity((metadata.len() as usize).saturating_sub(n));
        file.take(remaining_cap + 1).read_to_end(&mut rest).ok()?;
        if (rest.len() as u64) > remaining_cap || rest.contains(&0) {
            return None;
        }
        buf.extend_from_slice(&rest);
    }

    String::from_utf8(buf).ok()
}

fn validate_search_root(root: &Path) -> Result<(), String> {
    if !root.exists() {
        return Err(format!(
            "Search root does not exist: '{}'",
            root.display()
        ));
    }
    if !root.is_dir() {
        return Err(format!(
            "Search root is not a directory: '{}'",
            root.display()
        ));
    }
    Ok(())
}

fn sorted_dir_entries(dir: &Path) -> Vec<(String, PathBuf)> {
    let Ok(read_dir) = fs::read_dir(dir) else {
        return Vec::new();
    };
    let mut items: Vec<(String, PathBuf)> = read_dir
        .filter_map(Result::ok)
        .map(|entry| {
            (
                entry.file_name().to_string_lossy().into_owned(),
                entry.path(),
            )
        })
        .collect();
    items.sort_by(|a, b| {
        a.0.to_ascii_lowercase()
            .cmp(&b.0.to_ascii_lowercase())
            .then_with(|| a.0.cmp(&b.0))
    });
    items
}

fn search_filenames_sync(root: &Path, options: &SearchOptions) -> Result<SearchOutcome, String> {
    validate_search_root(root)?;
    if options.pattern.is_empty() {
        return Ok(SearchOutcome {
            results: Vec::new(),
            truncated: false,
        });
    }

    let matcher = SearchMatcher::compile(
        &options.pattern,
        options.case_sensitive,
        options.use_regex,
        options.whole_word,
    )?;

    let mut results = Vec::new();
    let mut truncated = false;
    let mut stack = vec![root.to_path_buf()];

    while let Some(dir) = stack.pop() {
        if is_cancelled(&options.cancel_flag) {
            break;
        }
        let entries = sorted_dir_entries(&dir);
        let mut subdirs = Vec::new();

        for (name, entry_path) in entries {
            if is_cancelled(&options.cancel_flag) {
                break;
            }
            let Ok(link_meta) = fs::symlink_metadata(&entry_path) else {
                continue;
            };
            let is_symlink = is_symlink_metadata(&link_meta);
            let is_dir = if is_symlink {
                matches!(fs::metadata(&entry_path), Ok(m) if m.is_dir())
            } else {
                link_meta.is_dir()
            };

            if is_dir && is_skipped_search_dir(&name) {
                continue;
            }

            let should_check = !is_dir || options.include_directories;
            if should_check {
                let matched = if !options.use_regex && options.pattern.contains('/') {
                    let rel = entry_path
                        .strip_prefix(root)
                        .ok()
                        .map(|p| p.to_string_lossy().replace('\\', "/"))
                        .unwrap_or_else(|| name.clone());
                    matcher.find(&rel).is_some()
                } else {
                    matcher.find(&name).is_some()
                };
                if matched {
                    if results.len() >= options.limit {
                        truncated = true;
                        break;
                    }
                    results.push(FileSearchResultDto {
                        path: strip_windows_verbatim_prefix(entry_path.clone()),
                        name: name.clone(),
                        is_directory: is_dir,
                        match_type: "fileName",
                        line_number: None,
                        matched_content: None,
                        preview_before: None,
                        preview_inside: None,
                        preview_after: None,
                    });
                }
            }

            if is_dir && !is_symlink {
                subdirs.push(entry_path);
            }
        }

        if truncated {
            break;
        }
        // Push in reverse so pop() visits subdirectories in alphabetical order.
        for subdir in subdirs.into_iter().rev() {
            stack.push(subdir);
        }
    }

    Ok(SearchOutcome { results, truncated })
}

fn search_file_contents_sync(root: &Path, options: &SearchOptions) -> Result<SearchOutcome, String> {
    validate_search_root(root)?;
    if options.pattern.is_empty() {
        return Ok(SearchOutcome {
            results: Vec::new(),
            truncated: false,
        });
    }

    let matcher = SearchMatcher::compile(
        &options.pattern,
        options.case_sensitive,
        options.use_regex,
        options.whole_word,
    )?;

    let mut results = Vec::new();
    let mut truncated = false;
    let mut stack = vec![root.to_path_buf()];

    while let Some(dir) = stack.pop() {
        if is_cancelled(&options.cancel_flag) || truncated {
            break;
        }
        let entries = sorted_dir_entries(&dir);
        let mut subdirs = Vec::new();

        for (name, entry_path) in entries {
            if is_cancelled(&options.cancel_flag) || truncated {
                break;
            }
            let Ok(link_meta) = fs::symlink_metadata(&entry_path) else {
                continue;
            };
            let is_symlink = is_symlink_metadata(&link_meta);
            let is_dir = if is_symlink {
                matches!(fs::metadata(&entry_path), Ok(m) if m.is_dir())
            } else {
                link_meta.is_dir()
            };

            if is_dir {
                if !is_skipped_search_dir(&name) && !is_symlink {
                    subdirs.push(entry_path);
                }
                continue;
            }

            let Some(text) = read_searchable_text_file(&entry_path) else {
                continue;
            };

            let display_path = strip_windows_verbatim_prefix(entry_path);
            for (line_idx, raw_line) in text.lines().enumerate() {
                if is_cancelled(&options.cancel_flag) {
                    break;
                }
                let line = raw_line.trim_end_matches('\r');
                if let Some((start, end)) = matcher.find(line) {
                    if results.len() >= options.limit {
                        truncated = true;
                        break;
                    }
                    let (before, inside, after) = build_line_preview(line, start, end);
                    results.push(FileSearchResultDto {
                        path: display_path.clone(),
                        name: name.clone(),
                        is_directory: false,
                        match_type: "content",
                        line_number: Some(line_idx + 1),
                        matched_content: Some(take_first_chars(line, MAX_MATCHED_LINE_CHARS)),
                        preview_before: Some(before),
                        preview_inside: Some(inside),
                        preview_after: Some(after),
                    });
                }
            }
        }

        if truncated {
            break;
        }
        for subdir in subdirs.into_iter().rev() {
            stack.push(subdir);
        }
    }

    Ok(SearchOutcome { results, truncated })
}

// ---------------------------------------------------------------------------
// Command registration
// ---------------------------------------------------------------------------

/// Registers local filesystem mutation, metadata, tree, and search JSON-RPC
/// commands on `router`:
/// - Mutation: `write_file_content`, `create_file`, `create_directory`,
///   `delete_file`, `delete_directory`, `rename_file`, `copy_file`,
///   `export_local_file_to_path`, `paste_files`
/// - Metadata & Tree: `get_file_metadata`, `check_file_exists`,
///   `get_file_tree`, `explorer_get_file_tree`
/// - Search: `search_files`, `search_filenames`, `search_files_by_name`,
///   `search_file_contents`, `search_files_content`, `cancel_search`
pub fn register_filesystem_commands(router: &mut DaemonRouter) {
    register_filesystem_commands_with_infra_ext(router, None);
}

pub fn register_filesystem_commands_with_infra_ext(
    router: &mut DaemonRouter,
    infra_ext_store: Option<Arc<crate::infra_ext::InfraExtStore>>,
) {
    let roots = infra_ext_store
        .as_ref()
        .map(|s| crate::config::FlintStorageRoots::from_user_root(s.base_dir().to_owned()))
        .unwrap_or_else(crate::config::FlintStorageRoots::from_env);
    register_filesystem_at(router, &roots, infra_ext_store, Arc::new(ConnectedSshFiles));
}

/// The upload and streaming search adapters are local-only. Resolve ownership
/// using the same live and persisted catalogs as the non-streaming commands;
/// a remote root is not a directory to open on the controller.
pub(crate) fn guard_local_workspace_io(
    router: &mut DaemonRouter,
    workspaces: Arc<crate::workspace::WorkspaceStore>,
    ext: PathBuf,
) {
    let routing = Arc::new(FileRouting {
        catalog: workspaces.catalog_path().to_owned(),
        ext,
        ssh: Arc::new(ConnectedSshFiles),
        legacy_workspace: Default::default(),
    });
    let live = routing.clone();
    router.on_startup_with_router(move |router, _| {
        if let Some(handler) = router.handlers.get("remote_get_workspace_info") {
            let _ = live.legacy_workspace.set(handler.clone());
        }
    });
    for name in ["workspace_file_upload", "start_search_filenames_stream", "start_search_file_contents_stream"] {
        let local = router.handlers.get(name).expect("registered workspace adapter").clone();
        let routing = routing.clone();
        let workspaces = workspaces.clone();
        router.register(name, move |params, events| {
            let (routing, local, workspaces) = (routing.clone(), local.clone(), workspaces.clone());
            async move {
                let mut req = file_request(params)?;
                let uses_active = if name == "workspace_file_upload" {
                    req.get("transferId").is_none()
                        && matches!(get_str(&req, &["action","operation"]).unwrap_or("single"), "begin" | "single")
                } else {
                    get_non_empty_str(&req, &["rootPath","root_path","path"]).is_none()
                };
                if uses_active && identity_field(&[&req], WORKSPACE_ID)?.is_none() && workspace_path(&req)?.is_none() {
                    req["workspaceId"] = Value::String(workspaces.get_active().await.ok_or("No active workspace")?.id);
                }
                if routing.ownership(&req, &events).await?.host != FileHost::Local {
                    return Err(format!("'{name}' requires a remote workspace provider for SSH paths"));
                }
                local(req, events).await
            }
        });
    }
}

fn register_filesystem_at(
    router: &mut DaemonRouter,
    roots: &crate::config::FlintStorageRoots,
    infra_ext_store: Option<Arc<crate::infra_ext::InfraExtStore>>,
    ssh: Arc<dyn SshFiles>,
) {
    let active_searches: ActiveSearches = Arc::new(Mutex::new(HashMap::new()));

    let routing = Arc::new(FileRouting {
        catalog: roots.workspace_data_file(),
        ext: roots.user_root.join("workspace_ext_state.json"),
        ssh,
        legacy_workspace: Default::default(),
    });
    let live = routing.clone();
    router.on_startup_with_router(move |router, _| {
        if let Some(info) = router.handlers.get("remote_get_workspace_info") {
            let _ = live.legacy_workspace.set(info.clone());
        }
    });

    // Keep the workspace pack's local directory DTOs and ordering, but don't
    // let those older path resolvers reinterpret an SSH or unowned operand.
    for name in [
        "list_directory_children",
        "get_directory_children",
        "explorer_get_children",
        "get_directory_children_paginated",
    ] {
        if let Some(local) = router.handlers.get(name).cloned() {
            routing.register(router, name, move |mut req, events| {
                let local = local.clone();
                async move {
                    let (_, path) = resolve_request_path(&req, &["path"], "path")?;
                    req["path"] = Value::String(path.to_string_lossy().into_owned());
                    local(req, events).await
                }
            });
        }
    }

    // Supersedes the earlier workspace pack's unscoped read handler.
    routing.register(router, "read_file_content", |req, _events| async move {
        let (_, path) = resolve_request_path(&req, FILE_PATH, "filePath")?;
        let bytes = tokio::fs::read(&path)
            .await
            .map_err(|e| format!("Failed to read file '{}': {e}", path.display()))?;
        encode_file_bytes(bytes, req["encoding"] == "base64").map_err(|e| e.to_string())
    });

    // --- File write & mutation ---

    routing.register(router, "write_file_content", |params, _events| async move {
        let req = &params;
        let (_raw, resolved) =
            resolve_request_path(req, &["filePath", "file_path", "path"], "filePath")?;
        let content = get_str(req, &["content"])
            .ok_or_else(|| "Missing 'content' parameter".to_string())?
            .to_string();
        let expected_hash =
            get_str(req, &["expectedHash", "expected_hash"]).map(str::to_string);

        tokio::task::spawn_blocking(move || {
            atomic_write_bytes_checked(&resolved, content.as_bytes(), expected_hash.as_deref())
        })
        .await
        .map_err(|err| format!("Write file task failed: {err}"))??;
        Ok(Value::Null)
    });

    routing.register(router, "create_file", |params, _events| async move {
        let req = &params;
        let (_raw, resolved) =
            resolve_request_path(req, &["path", "filePath", "file_path"], "path")?;
        let content = get_str(req, &["content"]).unwrap_or("").to_string();
        let overwrite = get_bool(req, &["overwrite"], false);

        tokio::task::spawn_blocking(move || {
            if resolved.is_dir() {
                return Err(format!(
                    "Path already exists and is a directory: '{}'",
                    resolved.display()
                ));
            }
            if overwrite {
                return atomic_write_bytes(&resolved, content.as_bytes());
            }
            if resolved.exists() {
                return Err(format!("File already exists: '{}'", resolved.display()));
            }
            ensure_parent_dir(&resolved)?;
            let mut file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&resolved)
                .map_err(|err| format!("Failed to create file '{}': {err}", resolved.display()))?;
            if !content.is_empty() {
                file.write_all(content.as_bytes()).map_err(|err| {
                    format!("Failed to write initial content to '{}': {err}", resolved.display())
                })?;
            }
            file.sync_all()
                .map_err(|err| format!("Failed to sync file '{}': {err}", resolved.display()))?;
            Ok(())
        })
        .await
        .map_err(|err| format!("Create file task failed: {err}"))??;
        Ok(Value::Null)
    });

    routing.register(router, "create_directory", |params, _events| async move {
        let req = &params;
        let (_raw, resolved) = resolve_request_path(req, &["path", "dirPath", "dir_path"], "path")?;

        tokio::task::spawn_blocking(move || {
            if resolved.exists() && !resolved.is_dir() {
                return Err(format!(
                    "Path already exists and is not a directory: '{}'",
                    resolved.display()
                ));
            }
            fs::create_dir_all(&resolved).map_err(|err| {
                format!("Failed to create directory '{}': {err}", resolved.display())
            })
        })
        .await
        .map_err(|err| format!("Create directory task failed: {err}"))??;
        Ok(Value::Null)
    });

    routing.register(router, "delete_file", |params, _events| async move {
        let req = &params;
        let (_raw, resolved) =
            resolve_request_path(req, &["path", "filePath", "file_path"], "path")?;

        tokio::task::spawn_blocking(move || {
            let meta = fs::symlink_metadata(&resolved).map_err(|err| {
                if err.kind() == std::io::ErrorKind::NotFound {
                    format!("File does not exist: '{}'", resolved.display())
                } else {
                    format!("Failed to inspect file '{}': {err}", resolved.display())
                }
            })?;
            if meta.is_dir() {
                return Err(format!(
                    "Path is a directory; use delete_directory: '{}'",
                    resolved.display()
                ));
            }
            fs::remove_file(&resolved)
                .map_err(|err| format!("Failed to delete file '{}': {err}", resolved.display()))
        })
        .await
        .map_err(|err| format!("Delete file task failed: {err}"))??;
        Ok(Value::Null)
    });

    routing.register(router, "delete_directory", |params, _events| async move {
        let req = &params;
        let (_raw, resolved) = resolve_request_path(req, &["path", "dirPath", "dir_path"], "path")?;
        let recursive = get_bool(req, &["recursive"], false);

        tokio::task::spawn_blocking(move || {
            if !resolved.exists() {
                return Err(format!(
                    "Directory does not exist: '{}'",
                    resolved.display()
                ));
            }
            if !resolved.is_dir() {
                return Err(format!(
                    "Path is not a directory: '{}'",
                    resolved.display()
                ));
            }
            if recursive {
                fs::remove_dir_all(&resolved)
            } else {
                fs::remove_dir(&resolved)
            }
            .map_err(|err| format!("Failed to delete directory '{}': {err}", resolved.display()))
        })
        .await
        .map_err(|err| format!("Delete directory task failed: {err}"))??;
        Ok(Value::Null)
    });

    routing.register(router, "rename_file", |params, _events| async move {
        let req = &params;
        let (_old_raw, old_path) = resolve_request_path(
            req,
            &["oldPath", "old_path", "from", "sourcePath", "source_path"],
            "oldPath",
        )?;
        let (_new_raw, new_path) = resolve_request_path(
            req,
            &[
                "newPath",
                "new_path",
                "to",
                "destinationPath",
                "destination_path",
            ],
            "newPath",
        )?;

        tokio::task::spawn_blocking(move || {
            if fs::symlink_metadata(&old_path).is_err() {
                return Err(format!(
                    "Source path does not exist: '{}'",
                    old_path.display()
                ));
            }
            ensure_parent_dir(&new_path)?;
            fs::rename(&old_path, &new_path).map_err(|err| {
                format!(
                    "Failed to rename '{}' to '{}': {err}",
                    old_path.display(),
                    new_path.display()
                )
            })
        })
        .await
        .map_err(|err| format!("Rename file task failed: {err}"))??;
        Ok(Value::Null)
    });

    for cmd in ["copy_file", "export_local_file_to_path"] {
        routing.register(router, cmd, |params, _events| async move {
            let req = &params;
            let (_src_raw, src_path) = resolve_request_path(
                req,
                &["sourcePath", "source_path", "from", "src"],
                "sourcePath",
            )?;
            let (_dst_raw, dst_path) = resolve_request_path(
                req,
                &[
                    "destinationPath",
                    "destination_path",
                    "destPath",
                    "dest_path",
                    "targetPath",
                    "target_path",
                    "to",
                    "dst",
                ],
                "destinationPath",
            )?;

            tokio::task::spawn_blocking(move || copy_path_sync(&src_path, &dst_path))
                .await
                .map_err(|err| format!("Copy file task failed: {err}"))??;
            Ok(Value::Null)
        });
    }

    routing.register(router, "paste_files", |params, _events| async move {
        let req = &params;
        let workspace_path = get_non_empty_str(req, &["workspacePath", "workspace_path"]);
        let raw_sources = req
            .get("sourcePaths")
            .or_else(|| req.get("source_paths"))
            .and_then(Value::as_array)
            .ok_or_else(|| "Missing 'sourcePaths' array parameter".to_string())?;
        let mut source_paths = Vec::with_capacity(raw_sources.len());
        for item in raw_sources {
            let s = item
                .as_str()
                .ok_or_else(|| "All entries in 'sourcePaths' must be strings".to_string())?;
            source_paths.push(resolve_operand_path(s, workspace_path)?);
        }
        let (_raw_target, target_dir) = resolve_request_path(
            req,
            &["targetDirectory", "target_directory"],
            "targetDirectory",
        )?;
        let is_cut = get_bool(req, &["isCut", "is_cut"], false);

        let response =
            tokio::task::spawn_blocking(move || paste_files_sync(source_paths, &target_dir, is_cut))
                .await
                .map_err(|err| format!("Paste files task failed: {err}"))??;
        serde_json::to_value(response)
            .map_err(|err| format!("Failed to serialize paste response: {err}"))
    });

    // --- File metadata, existence & tree ---

    routing.register(router, "get_file_metadata", |params, _events| async move {
        let req = &params;
        let (raw_path, resolved) =
            resolve_request_path(req, &["path", "filePath", "file_path"], "path")?;

        let metadata =
            tokio::task::spawn_blocking(move || stat_file_metadata_sync(&raw_path, &resolved))
                .await
                .map_err(|err| format!("File metadata task failed: {err}"))??;
        serde_json::to_value(metadata)
            .map_err(|err| format!("Failed to serialize file metadata: {err}"))
    });

    for cmd in ["check_file_exists", "check_path_exists"] {
        routing.register(router, cmd, |params, _events| async move {
            let req = &params;
            let (_raw, resolved) =
                resolve_request_path(req, &["path", "filePath", "file_path"], "path")?;

            let exists = tokio::task::spawn_blocking(move || resolved.exists())
                .await
                .map_err(|err| format!("Check file exists task failed: {err}"))?;
            Ok(Value::Bool(exists))
        });
    }

    for cmd in ["get_file_tree", "explorer_get_file_tree"] {
        routing.register(router, cmd, |params, _events| async move {
            let req = &params;
            let root = if req.get("path").is_some() {
                resolve_request_path(req, &["path"], "path")?.1
            } else {
                resolve_search_root(req)?
            };
            let max_depth = get_usize(req, &["maxDepth", "max_depth"])
                .unwrap_or(DEFAULT_TREE_MAX_DEPTH)
                .min(HARD_MAX_TREE_DEPTH);

            let tree =
                tokio::task::spawn_blocking(move || build_file_tree_sync(&root, max_depth))
                    .await
                    .map_err(|err| format!("Build file tree task failed: {err}"))??;
            serde_json::to_value(tree)
                .map_err(|err| format!("Failed to serialize file tree: {err}"))
        });
    }

    // --- Search ---

    for cmd in ["search_filenames", "search_files_by_name"] {
        let registry = Arc::clone(&active_searches);
        routing.register(router, cmd, move |params, _events| {
            let registry = Arc::clone(&registry);
            async move {
                let req = &params;
                let root = resolve_search_root(req)?;
                let pattern = get_str(req, &["pattern", "query"])
                    .ok_or_else(|| "Missing 'pattern' parameter".to_string())?
                    .to_string();
                let limit = resolve_search_limit(
                    get_usize(req, &["maxResults", "max_results", "limit"]),
                    DEFAULT_FILENAME_SEARCH_RESULTS,
                );
                let search_id =
                    get_non_empty_str(req, &["searchId", "search_id"]).map(str::to_string);
                let (cancel_flag, _guard) = register_active_search(&registry, search_id);
                let options = SearchOptions {
                    pattern,
                    case_sensitive: get_bool(req, &["caseSensitive", "case_sensitive"], false),
                    use_regex: get_bool(req, &["useRegex", "use_regex"], false),
                    whole_word: get_bool(req, &["wholeWord", "whole_word"], false),
                    include_directories: get_bool(
                        req,
                        &["includeDirectories", "include_directories"],
                        true,
                    ),
                    limit,
                    cancel_flag,
                };

                let outcome =
                    tokio::task::spawn_blocking(move || search_filenames_sync(&root, &options))
                        .await
                        .map_err(|err| format!("Filename search task failed: {err}"))??;

                serde_json::to_value(FileSearchResponseDto {
                    results: outcome.results,
                    limit,
                    truncated: outcome.truncated,
                })
                .map_err(|err| format!("Failed to serialize filename search results: {err}"))
            }
        });
    }

    for cmd in ["search_file_contents", "search_files_content"] {
        let registry = Arc::clone(&active_searches);
        routing.register(router, cmd, move |params, _events| {
            let registry = Arc::clone(&registry);
            async move {
                let req = &params;
                let root = resolve_search_root(req)?;
                let pattern = get_str(req, &["pattern", "query"])
                    .ok_or_else(|| "Missing 'pattern' parameter".to_string())?
                    .to_string();
                let limit = resolve_search_limit(
                    get_usize(req, &["maxResults", "max_results", "limit"]),
                    DEFAULT_CONTENT_SEARCH_RESULTS,
                );
                let search_id =
                    get_non_empty_str(req, &["searchId", "search_id"]).map(str::to_string);
                let (cancel_flag, _guard) = register_active_search(&registry, search_id);
                let options = SearchOptions {
                    pattern,
                    case_sensitive: get_bool(req, &["caseSensitive", "case_sensitive"], false),
                    use_regex: get_bool(req, &["useRegex", "use_regex"], false),
                    whole_word: get_bool(req, &["wholeWord", "whole_word"], false),
                    include_directories: false,
                    limit,
                    cancel_flag,
                };

                let outcome =
                    tokio::task::spawn_blocking(move || search_file_contents_sync(&root, &options))
                        .await
                        .map_err(|err| format!("Content search task failed: {err}"))??;

                serde_json::to_value(FileSearchResponseDto {
                    results: outcome.results,
                    limit,
                    truncated: outcome.truncated,
                })
                .map_err(|err| format!("Failed to serialize content search results: {err}"))
            }
        });
    }

    {
        let registry = Arc::clone(&active_searches);
        routing.register(router, "search_files", move |params, _events| {
            let registry = Arc::clone(&registry);
            async move {
                let req = &params;
                let root = resolve_search_root(req)?;
                let pattern = get_str(req, &["pattern", "query"])
                    .ok_or_else(|| "Missing 'pattern' parameter".to_string())?
                    .to_string();
                let search_content = get_bool(req, &["searchContent", "search_content"], true);
                let case_sensitive = get_bool(req, &["caseSensitive", "case_sensitive"], false);
                let use_regex = get_bool(req, &["useRegex", "use_regex"], false);
                let whole_word = get_bool(req, &["wholeWord", "whole_word"], false);
                let include_directories =
                    get_bool(req, &["includeDirectories", "include_directories"], true);
                let limit = resolve_search_limit(
                    get_usize(req, &["maxResults", "max_results", "limit"]),
                    if search_content {
                        DEFAULT_CONTENT_SEARCH_RESULTS
                    } else {
                        DEFAULT_FILENAME_SEARCH_RESULTS
                    },
                );
                let search_id =
                    get_non_empty_str(req, &["searchId", "search_id"]).map(str::to_string);
                let (cancel_flag, _guard) = register_active_search(&registry, search_id);

                let results = tokio::task::spawn_blocking(move || -> Result<Vec<FileSearchResultDto>, String> {
                    let filename_opts = SearchOptions {
                        pattern: pattern.clone(),
                        case_sensitive,
                        use_regex,
                        whole_word,
                        include_directories,
                        limit,
                        cancel_flag: cancel_flag.clone(),
                    };
                    let mut combined = search_filenames_sync(&root, &filename_opts)?.results;
                    if search_content && combined.len() < limit && !is_cancelled(&cancel_flag) {
                        let remaining = limit - combined.len();
                        let content_opts = SearchOptions {
                            pattern,
                            case_sensitive,
                            use_regex,
                            whole_word,
                            include_directories: false,
                            limit: remaining,
                            cancel_flag,
                        };
                        let mut content_matches =
                            search_file_contents_sync(&root, &content_opts)?.results;
                        combined.append(&mut content_matches);
                    }
                    Ok(combined)
                })
                .await
                .map_err(|err| format!("File search task failed: {err}"))??;

                serde_json::to_value(results)
                    .map_err(|err| format!("Failed to serialize search results: {err}"))
            }
        });
    }

    {
        let registry = Arc::clone(&active_searches);
        let infra_ext = infra_ext_store.clone();
        router.register("cancel_search", move |params, _events| {
            let registry = Arc::clone(&registry);
            let infra_ext = infra_ext.clone();
            async move {
                let req = unwrap_request(&params);
                if let Some(search_id) = get_non_empty_str(req, &["searchId", "search_id"]) {
                    cancel_active_search(&registry, search_id);
                    if let Some(store) = &infra_ext {
                        let _ = store.cancel_search_stream(search_id).await;
                    }
                }
                Ok(Value::Null)
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::DaemonEventBus;
    use std::sync::atomic::AtomicUsize;

    static TEST_SEQ: AtomicUsize = AtomicUsize::new(0);

    struct TempDirGuard {
        path: PathBuf,
    }

    impl TempDirGuard {
        fn new(label: &str) -> Self {
            let seq = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "flint-daemon-rpc-fs-{label}-{}-{seq}",
                std::process::id()
            ));
            let _ = fs::remove_dir_all(&path);
            fs::create_dir_all(&path).expect("create temp test directory");
            Self { path }
        }

        fn path(&self) -> &Path {
            &self.path
        }
    }

    impl Drop for TempDirGuard {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.path);
        }
    }

    fn setup_router(root: &Path) -> (DaemonRouter, DaemonEventBus) {
        let mut router = DaemonRouter::new();
        register_filesystem_at(
            &mut router,
            &crate::config::FlintStorageRoots::from_test_root(root.to_owned()),
            None,
            Arc::new(ConnectedSshFiles),
        );
        let events = DaemonEventBus::new(16);
        (router, events)
    }

    /// Use the POSIX spelling of a temporary controller file as the remote
    /// operand (including on Windows). Never change process CWD or user catalogs.
    fn remote_spelling(path: &Path) -> String {
        let raw = path.to_string_lossy().replace('\\', "/");
        if cfg!(windows) && raw.as_bytes().get(1) == Some(&b':') {
            raw[2..].into()
        } else {
            raw
        }
    }

    fn write_catalogs(root: &Path, main: Value, remote: Value) {
        fs::create_dir_all(root.join("data")).unwrap();
        fs::write(
            root.join("data/workspace_data.json"),
            serde_json::json!({"workspaces": main}).to_string(),
        )
        .unwrap();
        fs::write(
            root.join("workspace_ext_state.json"),
            serde_json::json!({"remoteWorkspaces":remote}).to_string(),
        )
        .unwrap();
    }

    #[tokio::test]
    async fn file_owner_rejections_never_touch_controller_operands() {
        use serde_json::json;
        let temp = TempDirGuard::new("host-boundary");
        let root = temp.path();
        let file = root.join("same.plan.md");
        let dir = root.join("must-not-exist");
        let renamed = root.join("must-not-be-renamed");
        fs::write(&file, "controller").unwrap();
        write_catalogs(
            root,
            json!({
                "local": {"rootPath":root,"workspaceKind":"normal"},
                "remote-missing": {"rootPath":"/offline","workspaceKind":"remote"}
            }),
            json!({"remote-id":{"rootPath":"/project","connectionId":"ssh-a","workspaceKind":"remote"}}),
        );
        let (router, events) = setup_router(root);

        for owner in [
            json!({"workspaceId":"unknown","workspacePath":root}),
            json!({"workspaceId":""}),
            json!({"workspaceId":"remote-missing"}),
            json!({"connectionId":"disconnected"}),
            json!({"remote":true}),
            json!({"remote":{}}),
            json!({"remoteConnectionId":""}),
            json!({"workspaceId":"local","connectionId":"ssh-a"}),
            json!({"workspaceId":"remote-id","remote":false}),
            json!({"workspaceId":"remote-id","connectionId":"ssh-b"}),
            json!({"workspaceId":"remote-id","workspacePath":root}),
            json!({"remoteConnectionId":"ssh-a","remote":{"connectionId":"ssh-b"}}),
        ] {
            for (method, mut req) in [
                ("read_file_content", json!({"filePath":file})),
                (
                    "write_file_content",
                    json!({"filePath":file,"content":"remote"}),
                ),
                ("create_directory", json!({"path":dir})),
                ("create_file", json!({"path":dir})),
                ("delete_file", json!({"path":file})),
                ("rename_file", json!({"oldPath":file,"newPath":renamed})),
                ("check_path_exists", json!({"path":file})),
            ] {
                req.as_object_mut()
                    .unwrap()
                    .extend(owner.as_object().unwrap().clone());
                let r = router
                    .dispatch(method, json!({"request": req}), events.clone())
                    .await;
                assert!(r.error.is_some(), "{method} accepted {owner}");
                assert_eq!(fs::read_to_string(&file).unwrap(), "controller");
                assert!(!dir.exists() && !renamed.exists());
            }
        }
        // An outer connection may not be dropped by unwrap_request.
        assert!(router
            .dispatch(
                "write_file_content",
                json!({"connectionId":"ssh-a","request":{
            "workspaceId":"local","filePath":file,"content":"bad"}}),
                events.clone()
            )
            .await
            .error
            .is_some());
        // Relative unowned paths are rejected, not looked up in process CWD.
        let e = router
            .dispatch(
                "write_file_content",
                json!({"path":"absent-owner.plan.md","content":"bad"}),
                events,
            )
            .await
            .error
            .unwrap();
        assert!(e.message.contains("absolute workspace root"));
        assert_eq!(fs::read_to_string(&file).unwrap(), "controller");
    }

    #[tokio::test]
    async fn registered_and_explicit_ssh_operations_use_the_remote_service_only() {
        use serde_json::json;
        let temp = TempDirGuard::new("remote-dispatch");
        let root = temp.path();
        let remote_root = remote_spelling(root);
        let sentinel = root.join("same.plan.md");
        fs::write(&sentinel, "controller").unwrap();
        write_catalogs(
            root,
            json!({"persisted":{
                "rootPath":remote_root,"workspaceKind":"remote","metadata":{"connectionId":"ssh-a"}
            }}),
            json!({"opened":{"rootPath":remote_root,"connectionId":"ssh-a"}}),
        );
        #[derive(Default)]
        struct RecordingSsh {
            calls: Mutex<Vec<SshFileOp>>,
            files: Mutex<HashMap<String, String>>,
            dirs: Mutex<Vec<String>>,
        }
        #[async_trait::async_trait]
        impl SshFiles for RecordingSsh {
            async fn execute(&self, id: &str, op: SshFileOp) -> anyhow::Result<Value> {
                anyhow::ensure!(id == "ssh-a", "wrong SSH connection");
                let mut files = self.files.lock().unwrap();
                let result = match &op {
                    SshFileOp::Read { path, .. } => json!(files
                        .get(path)
                        .ok_or_else(|| anyhow::anyhow!("missing remote file"))?),
                    SshFileOp::Write {
                        path,
                        content,
                        exclusive,
                    } => {
                        anyhow::ensure!(
                            !exclusive || !files.contains_key(path),
                            "remote file exists"
                        );
                        files.insert(path.clone(), content.clone());
                        Value::Null
                    }
                    SshFileOp::Mkdir(path) => {
                        self.dirs.lock().unwrap().push(path.clone());
                        Value::Null
                    }
                    SshFileOp::Rename { from, to } => {
                        let content = files
                            .remove(from)
                            .ok_or_else(|| anyhow::anyhow!("missing rename source"))?;
                        files.insert(to.clone(), content);
                        Value::Null
                    }
                    SshFileOp::RemoveFile(path) => {
                        anyhow::ensure!(files.remove(path).is_some(), "missing remote file");
                        Value::Null
                    }
                    _ => anyhow::bail!("unexpected remote op"),
                };
                self.calls.lock().unwrap().push(op);
                Ok(result)
            }
        }
        let service = Arc::new(RecordingSsh::default());
        service
            .files
            .lock()
            .unwrap()
            .insert(format!("{remote_root}/same.plan.md"), "ssh contents".into());
        let mut router = DaemonRouter::new();
        register_filesystem_at(
            &mut router,
            &crate::config::FlintStorageRoots::from_test_root(root.to_owned()),
            None,
            service.clone(),
        );
        let events = DaemonEventBus::new(16);
        let path = format!("{remote_root}/same.plan.md");
        let dest = format!("{remote_root}/renamed.plan.md");
        let dir = format!("{remote_root}/new-dir");
        for (name, request, expected) in [
            (
                "read_file_content",
                json!({"workspace_id":"persisted","path":"same.plan.md"}),
                json!("ssh contents"),
            ),
            (
                "write_file_content",
                json!({"workspaceId":"opened","filePath":"same.plan.md","content":"new"}),
                Value::Null,
            ),
            (
                "create_directory",
                json!({"connectionId":"ssh-a","path":dir}),
                Value::Null,
            ),
            (
                "rename_file",
                json!({"remote":{"connectionId":"ssh-a"},"oldPath":path,"newPath":dest}),
                Value::Null,
            ),
            ("read_file_content", json!({"path":dest}), json!("new")),
            ("delete_file", json!({"path":dest}), Value::Null),
        ] {
            let r = router
                .dispatch(name, json!({"request":request}), events.clone())
                .await;
            assert!(r.error.is_none(), "{name}: {:?}", r.error);
            assert_eq!(r.result, Some(expected));
        }
        assert!(service.files.lock().unwrap().is_empty());
        assert_eq!(*service.dirs.lock().unwrap(), vec![dir.clone()]);
        assert_eq!(
            *service.calls.lock().unwrap(),
            vec![
                SshFileOp::Read {
                    path: path.clone(),
                    base64: false
                },
                SshFileOp::Write {
                    path: path.clone(),
                    content: "new".into(),
                    exclusive: false
                },
                SshFileOp::Mkdir(dir.clone()),
                SshFileOp::Rename {
                    from: path.clone(),
                    to: dest.clone()
                },
                SshFileOp::Read {
                    path: dest.clone(),
                    base64: false
                },
                SshFileOp::RemoveFile(dest),
            ]
        );
        assert_eq!(fs::read_to_string(&sentinel).unwrap(), "controller");
        assert!(!root.join("new-dir").exists() && !root.join("renamed.plan.md").exists());
        // Two hosts can register the same POSIX pathname. Neither a path-only
        // request nor a conflict between the catalogs can choose a host.
        write_catalogs(
            root,
            json!({"clash":{"rootPath":root,"workspaceKind":"normal"}}),
            json!({"clash":{"rootPath":remote_root,"connectionId":"ssh-a"},"other":{"rootPath":remote_root,"connectionId":"ssh-b"}}),
        );
        for req in [
            json!({"path":path}),
            json!({"workspaceId":"clash","path":path}),
        ] {
            assert!(router
                .dispatch("delete_file", req, events.clone())
                .await
                .error
                .is_some());
        }
        assert_eq!(fs::read_to_string(&sentinel).unwrap(), "controller");
    }

    #[tokio::test]
    async fn path_only_claims_and_unreadable_catalogs_never_degrade_to_local() {
        use serde_json::json;
        let temp = TempDirGuard::new("active-owner");
        let root = temp.path();
        let remote = remote_spelling(&root.join("ssh"));
        fs::create_dir(root.join("ssh")).unwrap();
        let sentinel = root.join("ssh/same.txt");
        fs::write(&sentinel, "controller").unwrap();
        let path = format!("{remote}/same.txt");
        let (mut router, events) = setup_router(root);
        router.register("remote_get_workspace_info", move |_,_| {
            let root=remote.clone();
            async move { Ok(json!({"workspaceId":"legacy-ssh","remotePath":root,"connectionId":"not-connected"})) }
        });
        let router = Arc::new(router);
        DaemonRouter::run_startup_hooks_with_router(&router, events.clone());
        for req in [
            json!({"path":path}),
            json!({"path":format!("  {path}  ")}),
            json!({"workspaceId":"legacy-ssh","path":path}),
            json!({"remote":false,"path":path}),
        ] {
            assert!(router
                .dispatch("delete_file", req, events.clone())
                .await
                .error
                .is_some());
        }
        let mixed = router
            .dispatch(
                "copy_file",
                json!({"sourcePath":path,"destinationPath":root.join("outside")}),
                events.clone(),
            )
            .await;
        assert!(mixed.error.is_some());
        assert!(!root.join("outside").exists());
        write_catalogs(
            root,
            json!({"local":{"rootPath":root,"workspaceKind":"normal"}}),
            json!({}),
        );
        let good = router
            .dispatch(
                "write_file_content",
                json!({"workspaceId":"local","filePath":"local.txt","content":"ok"}),
                events.clone(),
            )
            .await;
        assert!(good.error.is_none(), "{:?}", good.error);
        assert_eq!(fs::read(root.join("local.txt")).unwrap(), b"ok");
        fs::write(root.join("workspace_ext_state.json"), "{").unwrap();
        assert!(router
            .dispatch("delete_file", json!({"path":sentinel}), events)
            .await
            .error
            .is_some());
        assert_eq!(fs::read(&sentinel).unwrap(), b"controller");
    }

    #[tokio::test]
    async fn workspace_directory_reads_cannot_bypass_the_file_owner_guard() {
        use serde_json::json;
        let temp = TempDirGuard::new("directory-owner");
        fs::write(temp.path().join("controller-only.txt"), "controller").unwrap();
        let roots = crate::config::FlintStorageRoots::from_test_root(temp.path().to_owned());
        let mut router = DaemonRouter::new();
        crate::workspace::register_workspace_commands(
            &mut router,
            Arc::new(crate::workspace::WorkspaceStore::with_roots(roots.clone())),
        );
        register_filesystem_at(&mut router, &roots, None, Arc::new(ConnectedSshFiles));
        let events = DaemonEventBus::new(16);
        for cmd in [
            "list_directory_children",
            "get_directory_children",
            "explorer_get_children",
            "get_directory_children_paginated",
        ] {
            for req in [
                json!({"workspaceId":"unknown","path":temp.path()}),
                json!({"remote":true,"path":temp.path()}),
            ] {
                assert!(router
                    .dispatch(cmd, json!({"request":req}), events.clone())
                    .await
                    .error
                    .is_some());
            }
        }
        let local = router
            .dispatch(
                "get_directory_children",
                json!({"path":temp.path(),"remoteConnectionId":""}),
                events,
            )
            .await;
        assert!(local.error.is_none(), "{:?}", local.error);
        assert!(local
            .result
            .unwrap()
            .as_array()
            .unwrap()
            .iter()
            .any(|entry| entry["name"] == "controller-only.txt"));
    }

    #[tokio::test]
    async fn disconnected_ssh_profile_cannot_authorize_filesystem_io() {
        use serde_json::json;
        let temp = TempDirGuard::new("offline-connection");
        let roots = crate::config::FlintStorageRoots::from_test_root(temp.path().to_owned());
        let config = Arc::new(crate::config::ConfigStore::new(
            temp.path().join("config.json"),
        ));
        let (mut router, events) = setup_router(temp.path());
        crate::remote_spark_voice::register_remote_spark_voice_commands(
            &mut router,
            Arc::new(crate::remote_spark_voice::RemoteSparkVoiceStore::with_roots(roots, config)),
        );
        let router = Arc::new(router);
        DaemonRouter::run_startup_hooks_with_router(&router, events.clone());
        // This loopback fixture closes without ever performing an SSH handshake.
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let port = listener.local_addr().unwrap().port();
        let peer = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                drop(socket);
            }
        });
        let attempt = router.dispatch("ssh_connect", json!({"config":{"id":"offline","name":"offline","host":"127.0.0.1",
            "port":port,"username":"fixture","auth":{"type":"None"},"options":{"connectTimeoutSecs":1,"authTimeoutSecs":1,
            "authAttempts":1,"connectAttempts":1}}}), events.clone()).await;
        let id = attempt
            .result
            .as_ref()
            .and_then(|v| v["connectionId"].as_str())
            .unwrap_or("offline");
        let status = router
            .dispatch(
                "ssh_is_connected",
                json!({"connectionId":id}),
                events.clone(),
            )
            .await
            .result;
        let dir = temp.path().join("do-not-create");
        let response = router
            .dispatch(
                "create_directory",
                json!({"path":remote_spelling(&dir),"connectionId":id}),
                events,
            )
            .await;
        peer.abort();
        assert!(
            response.error.is_some(),
            "no SSH handshake but mkdir reported success (connected={status:?})"
        );
        assert!(!dir.exists());
    }

    #[tokio::test]
    async fn write_create_rename_copy_paste_and_delete_roundtrip() {
        let temp = TempDirGuard::new("mutations");
        let root = temp.path();
        let (router, events) = setup_router(root);

        // 1. write_file_content auto-creates nested parent dirs and writes exact bytes.
        let nested_file = root.join("nested").join("deep").join("hello.txt");
        let write_resp = router
            .dispatch(
                "write_file_content",
                serde_json::json!({
                    "request": {
                        "workspacePath": root.to_string_lossy(),
                        "filePath": nested_file.to_string_lossy(),
                        "content": "line-1\nline-2"
                    }
                }),
                events.clone(),
            )
            .await;
        assert!(write_resp.error.is_none(), "error: {:?}", write_resp.error);
        assert_eq!(write_resp.result, Some(Value::Null));
        assert_eq!(fs::read_to_string(&nested_file).unwrap(), "line-1\nline-2");

        // Overwriting via flat params replaces content atomically.
        let overwrite_resp = router
            .dispatch(
                "write_file_content",
                serde_json::json!({
                    "file_path": nested_file.to_string_lossy(),
                    "content": "updated-content"
                }),
                events.clone(),
            )
            .await;
        assert!(overwrite_resp.error.is_none());
        assert_eq!(
            fs::read_to_string(&nested_file).unwrap(),
            "updated-content"
        );

        // 2. create_file creates a new empty file and rejects duplicates.
        let created_file = root.join("sub").join("empty.rs");
        let create_resp = router
            .dispatch(
                "create_file",
                serde_json::json!({ "request": { "path": created_file.to_string_lossy() } }),
                events.clone(),
            )
            .await;
        assert!(create_resp.error.is_none());
        assert!(created_file.is_file());
        assert_eq!(fs::read_to_string(&created_file).unwrap(), "");

        let dup_resp = router
            .dispatch(
                "create_file",
                serde_json::json!({ "request": { "path": created_file.to_string_lossy() } }),
                events.clone(),
            )
            .await;
        assert!(dup_resp.error.is_some());

        // 3. create_directory creates nested directories.
        let new_dir = root.join("alpha").join("beta");
        let mkdir_resp = router
            .dispatch(
                "create_directory",
                serde_json::json!({ "request": { "path": new_dir.to_string_lossy() } }),
                events.clone(),
            )
            .await;
        assert!(mkdir_resp.error.is_none());
        assert!(new_dir.is_dir());

        // 4. rename_file moves file to a new directory (auto-creating parent).
        let renamed_file = root.join("moved").join("renamed.txt");
        let rename_resp = router
            .dispatch(
                "rename_file",
                serde_json::json!({
                    "request": {
                        "oldPath": nested_file.to_string_lossy(),
                        "newPath": renamed_file.to_string_lossy()
                    }
                }),
                events.clone(),
            )
            .await;
        assert!(rename_resp.error.is_none());
        assert!(!nested_file.exists());
        assert_eq!(
            fs::read_to_string(&renamed_file).unwrap(),
            "updated-content"
        );

        // 5. copy_file & export_local_file_to_path copy files and directories.
        let copied_file = root.join("copied").join("clone.txt");
        let copy_resp = router
            .dispatch(
                "copy_file",
                serde_json::json!({
                    "request": {
                        "sourcePath": renamed_file.to_string_lossy(),
                        "destinationPath": copied_file.to_string_lossy()
                    }
                }),
                events.clone(),
            )
            .await;
        assert!(copy_resp.error.is_none());
        assert_eq!(fs::read_to_string(&copied_file).unwrap(), "updated-content");

        // Self-copy directory guard returns error.
        let self_copy = router
            .dispatch(
                "export_local_file_to_path",
                serde_json::json!({
                    "request": {
                        "sourcePath": root.join("alpha").to_string_lossy(),
                        "destinationPath": root.join("alpha").join("beta").join("loop").to_string_lossy()
                    }
                }),
                events.clone(),
            )
            .await;
        assert!(self_copy.error.is_some());

        // 6. paste_files copies and auto-renames collisions.
        let paste_target = root.join("pasted");
        fs::create_dir_all(&paste_target).unwrap();
        let paste_1 = router
            .dispatch(
                "paste_files",
                serde_json::json!({
                    "request": {
                        "sourcePaths": [copied_file.to_string_lossy()],
                        "targetDirectory": paste_target.to_string_lossy(),
                        "isCut": false
                    }
                }),
                events.clone(),
            )
            .await;
        assert_eq!(paste_1.result.as_ref().unwrap()["successCount"], 1);
        assert!(paste_target.join("clone.txt").is_file());

        let paste_2 = router
            .dispatch(
                "paste_files",
                serde_json::json!({
                    "request": {
                        "sourcePaths": [copied_file.to_string_lossy()],
                        "targetDirectory": paste_target.to_string_lossy(),
                        "isCut": true
                    }
                }),
                events.clone(),
            )
            .await;
        assert_eq!(paste_2.result.as_ref().unwrap()["successCount"], 1);
        assert!(paste_target.join("clone (1).txt").is_file());
        assert!(!copied_file.exists());

        // 7. delete_file deletes a file and refuses directories.
        let del_dir_as_file = router
            .dispatch(
                "delete_file",
                serde_json::json!({ "request": { "path": paste_target.to_string_lossy() } }),
                events.clone(),
            )
            .await;
        assert!(del_dir_as_file.error.is_some());

        let del_file = router
            .dispatch(
                "delete_file",
                serde_json::json!({ "request": { "path": renamed_file.to_string_lossy() } }),
                events.clone(),
            )
            .await;
        assert!(del_file.error.is_none());
        assert!(!renamed_file.exists());

        // 8. delete_directory non-recursive fails on non-empty dir; recursive succeeds.
        let del_non_empty = router
            .dispatch(
                "delete_directory",
                serde_json::json!({
                    "request": { "path": paste_target.to_string_lossy(), "recursive": false }
                }),
                events.clone(),
            )
            .await;
        assert!(del_non_empty.error.is_some());

        let del_recursive = router
            .dispatch(
                "delete_directory",
                serde_json::json!({
                    "request": { "path": paste_target.to_string_lossy(), "recursive": true }
                }),
                events,
            )
            .await;
        assert!(del_recursive.error.is_none());
        assert!(!paste_target.exists());
    }

    #[tokio::test]
    async fn metadata_exists_and_file_tree_match_frontend_contracts() {
        let temp = TempDirGuard::new("meta-tree");
        let root = temp.path();
        fs::create_dir_all(root.join(".git")).unwrap();
        fs::write(root.join(".git").join("HEAD"), "ref: refs/heads/main\n").unwrap();
        fs::create_dir_all(root.join("src").join("nested")).unwrap();
        fs::write(root.join("README.md"), "# Flint\n").unwrap();
        fs::write(root.join("src").join("lib.rs"), "pub fn ok() {}\n").unwrap();
        fs::write(root.join("src").join("nested").join("deep.txt"), "deep").unwrap();

        let (router, events) = setup_router(root);

        // check_file_exists
        let exists_yes = router
            .dispatch(
                "check_file_exists",
                serde_json::json!({
                    "request": {
                        "workspacePath": root.to_string_lossy(),
                        "path": "README.md"
                    }
                }),
                events.clone(),
            )
            .await;
        assert_eq!(exists_yes.result, Some(Value::Bool(true)));

        let exists_no = router
            .dispatch(
                "check_file_exists",
                serde_json::json!({ "path": root.join("missing.md").to_string_lossy() }),
                events.clone(),
            )
            .await;
        assert_eq!(exists_no.result, Some(Value::Bool(false)));

        // get_file_metadata
        let readme_path = root.join("README.md");
        let meta_resp = router
            .dispatch(
                "get_file_metadata",
                serde_json::json!({ "request": { "path": readme_path.to_string_lossy() } }),
                events.clone(),
            )
            .await;
        assert!(meta_resp.error.is_none());
        let meta = meta_resp.result.unwrap();
        assert_eq!(meta["isFile"], true);
        assert_eq!(meta["isDir"], false);
        assert_eq!(meta["isSymlink"], false);
        assert_eq!(meta["isRemote"], false);
        assert_eq!(meta["size"], 8);
        assert!(meta["modified"].as_u64().unwrap() > 0);

        // Missing file metadata returns error.
        let missing_meta = router
            .dispatch(
                "get_file_metadata",
                serde_json::json!({ "path": root.join("nope.txt").to_string_lossy() }),
                events.clone(),
            )
            .await;
        assert!(missing_meta.error.is_some());

        // get_file_tree returns [rootNode] with dirs first, skips .git, respects maxDepth.
        let tree_resp = router
            .dispatch(
                "get_file_tree",
                serde_json::json!({
                    "request": { "path": root.to_string_lossy(), "maxDepth": 2 }
                }),
                events.clone(),
            )
            .await;
        assert!(tree_resp.error.is_none());
        let arr = tree_resp.result.unwrap();
        let roots = arr.as_array().unwrap();
        assert_eq!(roots.len(), 1);
        assert_eq!(roots[0]["isDirectory"], true);
        let root_children = roots[0]["children"].as_array().unwrap();
        // .git is skipped; `src` comes before `README.md`.
        assert_eq!(root_children.len(), 2);
        assert_eq!(root_children[0]["name"], "src");
        assert_eq!(root_children[0]["isDirectory"], true);
        assert_eq!(root_children[1]["name"], "README.md");
        assert_eq!(root_children[1]["extension"], "md");

        let src_children = root_children[0]["children"].as_array().unwrap();
        assert_eq!(src_children[0]["name"], "nested");
        // Depth 2 caps nested directory's children.
        assert!(src_children[0].get("children").is_none());
        assert_eq!(src_children[1]["name"], "lib.rs");

        // explorer_get_file_tree alias works identically.
        let alias_resp = router
            .dispatch(
                "explorer_get_file_tree",
                serde_json::json!({ "path": root.to_string_lossy(), "max_depth": 1 }),
                events,
            )
            .await;
        assert!(alias_resp.error.is_none());
        let alias_root = &alias_resp.result.unwrap()[0];
        assert!(alias_root["children"][0].get("children").is_none());
    }

    #[tokio::test]
    async fn search_filenames_content_combined_caps_and_exclusions() {
        let temp = TempDirGuard::new("search");
        let root = temp.path();

        // Ignored directories must never be searched.
        for ignored in [".git", "node_modules", "target", ".turbo", ".vite"] {
            fs::create_dir_all(root.join(ignored)).unwrap();
            fs::write(
                root.join(ignored).join("NeedleIgnored.txt"),
                "NeedleToken inside ignored dir\n",
            )
            .unwrap();
        }

        // Binary & oversized files must be skipped safely during content search.
        fs::write(root.join("binary.bin"), b"\x00\x01NeedleToken\x00").unwrap();
        fs::write(root.join("raw_nul.txt"), b"hello\x00NeedleToken").unwrap();
        {
            let big = File::create(root.join("oversized.txt")).unwrap();
            big.set_len(MAX_CONTENT_SEARCH_FILE_BYTES + 1024).unwrap();
        }

        // Real project files.
        fs::create_dir_all(root.join("src")).unwrap();
        fs::write(
            root.join("src").join("NeedleService.rs"),
            "fn alpha() {}\nlet x = NeedleToken;\nlet y = needletoken_extra;\nlet z = \"你好 NeedleToken 世界\";\n",
        )
        .unwrap();
        fs::write(
            root.join("src").join("other.rs"),
            "const NEEDLETOKEN: &str = \"NeedleToken\";\n",
        )
        .unwrap();

        let (router, events) = setup_router(root);

        // 1. Filename search (case-insensitive) skips ignored dirs.
        let name_resp = router
            .dispatch(
                "search_filenames",
                serde_json::json!({
                    "request": {
                        "rootPath": root.to_string_lossy(),
                        "pattern": "needle",
                        "caseSensitive": false
                    }
                }),
                events.clone(),
            )
            .await;
        assert!(name_resp.error.is_none());
        let name_val = name_resp.result.unwrap();
        let name_results = name_val["results"].as_array().unwrap();
        assert_eq!(name_results.len(), 1);
        assert_eq!(name_results[0]["name"], "NeedleService.rs");
        assert_eq!(name_results[0]["matchType"], "fileName");
        assert_eq!(name_val["truncated"], false);

        // Alias `search_files_by_name` with caseSensitive=true.
        let name_case_miss = router
            .dispatch(
                "search_files_by_name",
                serde_json::json!({
                    "root_path": root.to_string_lossy(),
                    "pattern": "needle",
                    "case_sensitive": true
                }),
                events.clone(),
            )
            .await;
        assert_eq!(
            name_case_miss.result.unwrap()["results"]
                .as_array()
                .unwrap()
                .len(),
            0
        );

        // 2. Content search respects caseSensitive, wholeWord, skips binary/oversized/ignored dirs.
        let content_resp = router
            .dispatch(
                "search_file_contents",
                serde_json::json!({
                    "request": {
                        "rootPath": root.to_string_lossy(),
                        "pattern": "NeedleToken",
                        "caseSensitive": true,
                        "wholeWord": true
                    }
                }),
                events.clone(),
            )
            .await;
        assert!(content_resp.error.is_none());
        let content_val = content_resp.result.unwrap();
        let content_results = content_val["results"].as_array().unwrap();
        // Matches line 2 & line 4 in NeedleService.rs, and line 1 in other.rs.
        assert_eq!(content_results.len(), 3);
        assert_eq!(content_results[0]["matchType"], "content");
        assert_eq!(content_results[0]["lineNumber"], 2);
        assert_eq!(content_results[0]["previewInside"], "NeedleToken");
        assert_eq!(content_results[1]["lineNumber"], 4);
        assert_eq!(content_results[1]["previewInside"], "NeedleToken");

        // 3. Result cap sets `truncated: true`.
        let capped_resp = router
            .dispatch(
                "search_files_content",
                serde_json::json!({
                    "request": {
                        "rootPath": root.to_string_lossy(),
                        "pattern": "needletoken",
                        "caseSensitive": false,
                        "maxResults": 2
                    }
                }),
                events.clone(),
            )
            .await;
        let capped_val = capped_resp.result.unwrap();
        assert_eq!(capped_val["results"].as_array().unwrap().len(), 2);
        assert_eq!(capped_val["limit"], 2);
        assert_eq!(capped_val["truncated"], true);

        // 4. Regex content search supports anchors, alternation, and character classes.
        let regex_resp = router
            .dispatch(
                "search_file_contents",
                serde_json::json!({
                    "request": {
                        "rootPath": root.to_string_lossy(),
                        "pattern": "^const [A-Z]+:",
                        "caseSensitive": true,
                        "useRegex": true
                    }
                }),
                events.clone(),
            )
            .await;
        assert!(regex_resp.error.is_none());
        let regex_results = regex_resp.result.unwrap()["results"]
            .as_array()
            .unwrap()
            .clone();
        assert_eq!(regex_results.len(), 1);
        assert_eq!(regex_results[0]["name"], "other.rs");
        assert_eq!(regex_results[0]["previewInside"], "const NEEDLETOKEN:");

        // 5. Combined `search_files` returns flat array (filename + content matches).
        let combined_resp = router
            .dispatch(
                "search_files",
                serde_json::json!({
                    "request": {
                        "rootPath": root.to_string_lossy(),
                        "pattern": "Needle",
                        "searchContent": true,
                        "caseSensitive": false
                    }
                }),
                events.clone(),
            )
            .await;
        assert!(combined_resp.error.is_none());
        let combined = combined_resp.result.unwrap();
        let combined_arr = combined.as_array().unwrap();
        assert!(combined_arr.iter().any(|r| r["matchType"] == "fileName"));
        assert!(combined_arr.iter().any(|r| r["matchType"] == "content"));

        // 6. cancel_search succeeds cleanly even for unknown IDs.
        let cancel_resp = router
            .dispatch(
                "cancel_search",
                serde_json::json!({ "request": { "searchId": "search-123" } }),
                events.clone(),
            )
            .await;
        assert_eq!(cancel_resp.result, Some(Value::Null));

        // 7. Invalid root returns descriptive error.
        let missing_root = router
            .dispatch(
                "search_filenames",
                serde_json::json!({
                    "request": {
                        "rootPath": root.join("does-not-exist").to_string_lossy(),
                        "pattern": "x"
                    }
                }),
                events,
            )
            .await;
        assert!(missing_root.error.is_some());
    }

    #[test]
    fn atomic_write_bytes_checked_enforces_expected_hash_cas() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("notes.review.json");

        // Creating with expectedHash="" succeeds when absent, conflicts once created.
        atomic_write_bytes_checked(&target, b"v1", Some("")).unwrap();
        let err_exists = atomic_write_bytes_checked(&target, b"v2", Some("")).unwrap_err();
        assert!(err_exists.contains("FILE_CONFLICT"));

        // Matching SHA-256 succeeds; stale SHA-256 conflicts and preserves v2.
        let v1_hash = format!("{:x}", Sha256::digest(b"v1"));
        atomic_write_bytes_checked(&target, b"v2", Some(&v1_hash)).unwrap();
        let err_stale = atomic_write_bytes_checked(&target, b"v3", Some(&v1_hash)).unwrap_err();
        assert!(err_stale.contains("FILE_CONFLICT"));
        assert_eq!(fs::read(&target).unwrap(), b"v2");

        // Non-empty expectedHash on a deleted file conflicts.
        let missing = dir.path().join("removed.review.json");
        let err_removed =
            atomic_write_bytes_checked(&missing, b"v1", Some(&v1_hash)).unwrap_err();
        assert!(err_removed.contains("FILE_CONFLICT"));
    }
}
